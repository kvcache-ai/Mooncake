// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "gather_read.h"
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <cstdlib>
#include <future>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include "store_rpc_client_io_context.h"
#include "transfer_task.h"
#include "types.h"
namespace mooncake::store {
bool ForceReadViaWrite() {
    const char* value = std::getenv("MC_STORE_READ_VIA_WRITE");
    if (!value) return false;
    const std::string_view enabled(value);
    return !enabled.empty() && enabled != "0" && enabled != "false" &&
           enabled != "off";
}

std::string OwnerPushProtocol() {
    static const std::string protocol = [] {
        const char* value = std::getenv("MC_STORE_OWNER_PUSH_PROTOCOL");
        if (!value || !*value) return std::string("rdma");
        return std::string(value);
    }();
    return protocol;
}

bool IsOwnerPushProtocol(const std::string& protocol) {
    // MC_STORE_OWNER_PUSH_PROTOCOL extends the classic RDMA name so a custom
    // transport can opt in without renaming the Store protocol.
    return !protocol.empty() &&
           (protocol == "rdma" || protocol == OwnerPushProtocol());
}

bool ForceReadViaWriteStrict() {
    const char* value = std::getenv("MC_STORE_READ_VIA_WRITE_STRICT");
    if (!value) return false;
    const std::string_view enabled(value);
    return !enabled.empty() && enabled != "0" && enabled != "false" &&
           enabled != "off";
}

namespace {
// Total time a lost control connection may spend fencing remote writes before
// the caller is released. The destination stays retained until the owner
// answers, so reporting failure early is safe; blocking forever is not.
std::chrono::milliseconds OwnerPushFenceBudget() {
    static const auto budget = [] {
        const char* value = std::getenv("MC_STORE_OWNER_PUSH_FENCE_MS");
        const auto parsed = value ? std::strtoll(value, nullptr, 10) : 0;
        return std::chrono::milliseconds(parsed > 0 ? parsed : 15000);
    }();
    return budget;
}
}  // namespace

std::chrono::milliseconds OwnerPushExecTimeout() {
    static const auto timeout = [] {
        const char* value = std::getenv("MC_STORE_OWNER_PUSH_EXEC_MS");
        const auto parsed = value ? std::strtoll(value, nullptr, 10) : 0;
        return std::chrono::milliseconds(parsed > 0 ? parsed : 30000);
    }();
    return timeout;
}

std::vector<GatherReadPlan> PlanGatherReads(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    const std::vector<std::string>& endpoints) {
    std::vector<GatherReadPlan> plans;
    const bool force_write_read = ForceReadViaWrite();
    const char* enabled = std::getenv("MC_STORE_GATHER_READ");
    if ((!force_write_read && enabled && std::string_view(enabled) == "0") ||
        endpoints.size() != transfers.size())
        return plans;
    using Key = std::pair<std::string, uintptr_t>;
    std::map<Key, std::vector<size_t>> groups;
    for (size_t i = 0; i < transfers.size(); ++i)
        if (!endpoints[i].empty())
            groups[{endpoints[i],
                    reinterpret_cast<uintptr_t>(transfers[i].local_buffer)}]
                .push_back(i);
    for (const auto& [key, indices] : groups) {
        size_t count = 0;
        for (size_t i : indices) {
            if (transfers[i].lengths.size() > 131072 - count) {
                count = 131073;
                break;
            }
            count += transfers[i].lengths.size();
        }
        if (count > 131072) continue;
        if (!force_write_read && count < 256) continue;
        struct Fragment {
            uint64_t target, source, bytes;
        };
        std::vector<Fragment> fragments;
        fragments.reserve(count);
        bool valid = true;
        for (size_t i : indices) {
            const auto& t = transfers[i];
            if (t.opcode != TransferRequest::READ ||
                t.lengths.size() != t.local_offsets.size() ||
                t.lengths.size() != t.remote_offsets.size() ||
                !t.local_buffer ||
                t.lengths.size() > 131072 - fragments.size()) {
                valid = false;
                break;
            }
            for (size_t k = 0; k < t.lengths.size(); ++k) {
                auto n = t.lengths[k];
                if (!n || (!force_write_read && n > 1024) ||
                    t.local_offsets[k] > t.local_capacity ||
                    n > t.local_capacity - t.local_offsets[k] ||
                    t.remote_offsets[k] > t.remote_size ||
                    n > t.remote_size - t.remote_offsets[k] ||
                    t.remote_base_offset > UINT64_MAX - t.remote_offsets[k] ||
                    t.remote_base_offset + t.remote_offsets[k] >
                        UINT64_MAX - n ||
                    key.second > UINT64_MAX - t.local_offsets[k] ||
                    key.second + t.local_offsets[k] > UINT64_MAX - n) {
                    valid = false;
                    break;
                }
                fragments.push_back({key.second + t.local_offsets[k],
                                     t.remote_base_offset + t.remote_offsets[k],
                                     n});
            }
            if (!valid) break;
        }
        if (!valid || fragments.empty()) continue;
        if (!force_write_read && fragments.size() < 256) continue;
        std::sort(
            fragments.begin(), fragments.end(),
            [](const auto& a, const auto& b) { return a.target < b.target; });
        GatherReadPlan plan{key.first,
                            indices,
                            {},
                            reinterpret_cast<void*>(fragments.front().target),
                            0};
        uint64_t next = fragments.front().target;
        size_t source_runs = 0;
        uint64_t previous_source_end = 0;
        for (const auto& fragment : fragments) {
            if (fragment.target != next ||
                fragment.bytes > (8ULL << 30) - plan.bytes) {
                valid = false;
                break;
            }
            if (!source_runs || previous_source_end != fragment.source)
                ++source_runs;
            previous_source_end = fragment.source + fragment.bytes;
            plan.ranges.push_back({fragment.source, fragment.bytes});
            plan.bytes += fragment.bytes;
            next += fragment.bytes;
        }
        // Count source runs, not merely submitted rows: contiguous source
        // rows are already inexpensive on the existing coalescing path.
        // Forced read-via-write accepts a single contiguous run so ordinary
        // large GETs use the owner-push path too.
        if (valid && (force_write_read
                          ? plan.bytes > 0
                          : (source_runs >= 256 && plan.bytes >= (64 << 10))))
            plans.push_back(std::move(plan));
    }
    return plans;
}

namespace {
struct GatherRequest {
    std::string session;
    uint64_t sequence;
    std::string destination_segment;
    uint64_t destination;
    uint64_t capacity;
    std::vector<GatherReadRange> ranges;
    // 0 = pack small fragments through staging, 1 = write directly from the
    // owner's registered source memory.
    uint8_t strategy = 0;
    // Multi-target extension. When present and non-empty, legacy destination,
    // capacity, ranges and strategy describe the first target for older peers.
    struct_pack::compatible<std::vector<GatherReadTarget>, 1> targets;
};

GatherReadResult rejected(std::string error) {
    return {GatherReadCompletion::Rejected, std::move(error), 0};
}

bool contains(uint64_t base, uint64_t size, uint64_t address, uint64_t bytes) {
    return address >= base && bytes <= size && address - base <= size - bytes;
}
using SessionOpenHook = void (*)();
std::atomic<SessionOpenHook> session_open_hook{nullptr};
}  // namespace

void SetGatherSessionOpenHookForTest(void (*hook)()) {
    session_open_hook.store(hook, std::memory_order_release);
}

class GatherReadService::Impl {
   public:
    struct Slot {
        BatchID batch = INVALID_BATCH_ID;
        size_t chunk = 0;
        bool submitted = false;
        std::vector<TransferRequest> request{1};
    };
    struct Worker {
        std::atomic<bool> busy{false};
        std::shared_ptr<void> staging;
        std::vector<Slot> slots;
    };

    Impl(std::shared_ptr<TransferEngine> engine, GatherReadOptions options,
         const std::string& owner_name)
        : engine_(std::move(engine)), options_(options) {
        // Fault injection for fallback tests: fail after N submitted chunks so
        // the destination is only partially written. Non-strict callers must
        // still end up with a complete READ copy.
        if (const char* value =
                std::getenv("MC_STORE_OWNER_PUSH_FAIL_AFTER_CHUNKS"))
            fail_after_chunks_ =
                static_cast<int>(std::strtol(value, nullptr, 10));
        if (!engine_ || engine_->isUsingTent() || !options.workers ||
            options.workers > 64 || !options.chunk_bytes ||
            options.chunk_bytes > (16ULL << 20) || !options.pipeline_depth ||
            options.pipeline_depth > 8 || !options.max_ranges ||
            options.max_ranges > 131072 || !options.max_bytes ||
            options.max_bytes > (8ULL << 30)) {
            throw std::invalid_argument(
                "invalid gather service configuration (classic TE required)");
        }
        const char* queue_ms = std::getenv("MC_STORE_OWNER_PUSH_QUEUE_MS");
        if (!queue_ms) queue_ms = std::getenv("MC_STORE_OWNER_PUSH_WAIT_MS");
        if (queue_ms) {
            const auto n = std::strtoll(queue_ms, nullptr, 10);
            if (n > 0) queue_timeout_ = std::chrono::milliseconds(n);
        }

        auto local =
            engine_->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        owner_name_ = owner_name.empty() && local ? local->name : owner_name;
        for (size_t i = 0; i < options.workers; ++i) {
            auto worker = std::make_unique<Worker>();
            const size_t size = options.chunk_bytes * options.pipeline_depth;
            void* memory = nullptr;
            if (posix_memalign(&memory, 4096, size) != 0)
                throw std::bad_alloc();
            std::memset(memory, 0, size);
            if (engine_->registerLocalMemory(memory, size, kWildcardLocation,
                                             false) != 0) {
                std::free(memory);
                throw std::runtime_error(
                    "cannot register gather staging memory");
            }
            worker->staging =
                std::shared_ptr<void>(memory, [engine = engine_](void* p) {
                    if (engine->unregisterLocalMemory(p) == 0)
                        std::free(p);
                    else
                        LOG(ERROR) << "gather staging unregister failed; "
                                      "retaining allocation";
                });
            worker->slots.resize(options.pipeline_depth);
            workers_.push_back(std::move(worker));
        }
    }

    ~Impl() {
        if (server_) server_->stop();
    }

    Worker* acquireWorker() {
        std::unique_lock lock(workers_mutex_);
        const auto deadline = std::chrono::steady_clock::now() + queue_timeout_;
        for (;;) {
            for (auto& candidate : workers_) {
                bool idle = false;
                if (candidate->busy.compare_exchange_strong(idle, true))
                    return candidate.get();
            }
            if (workers_cv_.wait_until(lock, deadline) ==
                std::cv_status::timeout)
                return nullptr;
        }
    }

    void releaseWorker(Worker* worker) {
        {
            std::lock_guard lock(workers_mutex_);
            worker->busy.store(false);
        }
        workers_cv_.notify_one();
    }

    Status drain(Slot& slot) {
        if (slot.batch == INVALID_BATCH_ID) return Status::OK();
        Status result = Status::OK();
        size_t polls = 0;
        while (true) {
            TransferStatus progress;
            auto status = engine_->getTransferStatus(slot.batch, 0, progress);
            if (!status.ok()) {
                result = status;
                // Submission can fail before publishing task 0. Only an
                // empty/completed batch is safe to release in that case.
                status = engine_->getBatchTransferStatus(slot.batch, progress);
                if (status.ok() && progress.s != TransferStatusEnum::COMPLETED)
                    status = result;
            }
            if (status.ok() && (progress.s == TransferStatusEnum::COMPLETED ||
                                progress.s == TransferStatusEnum::FAILED)) {
                if (progress.s == TransferStatusEnum::FAILED)
                    result = Status::Socket("gather RDMA write failed");
                auto released = engine_->freeBatchID(slot.batch);
                // Physical completion was confirmed above. Deferred cleanup
                // may still own TE bookkeeping, but never poll that invalid
                // handle again. These writes have no user callbacks.
                if (released.ok() || released.IsBatchCleanupDeferred()) {
                    slot.batch = INVALID_BATCH_ID;
                    return result;
                }
                if (result.ok()) result = released;
            }
            // TIMEOUT alone does not confirm DMA completion. Keep staging
            // and the batch alive until the transport physically drains.
            if (++polls < 64)
                PAUSE();
            else
                std::this_thread::yield();
        }
    }

    // Validates target ranges against the mounted sources. Must be called with
    // sources_mutex_ held. Returns the total byte count in |bytes| or an error
    // result describing the first violated constraint.
    std::optional<GatherReadResult> validateTarget(
        const std::string& destination_segment, const GatherReadTarget& target,
        uint64_t& bytes, uint64_t byte_budget) const {
        bytes = 0;
        if (target.ranges.size() > options_.max_ranges ||
            destination_segment.empty() || destination_segment.size() > 1024)
            return rejected("invalid gather request");
        for (const auto& range : target.ranges) {
            const auto upper = sources_.upper_bound(range.offset);
            if (upper == sources_.begin())
                return rejected("source not mounted");
            const auto& source = *std::prev(upper);
            if (!contains(source.first, source.second, range.offset,
                          range.length) ||
                range.length > options_.max_bytes - bytes)
                return rejected("source range or total size out of bounds");
            bytes += range.length;
        }
        if ((bytes && !target.destination) || bytes > target.capacity ||
            target.destination > UINT64_MAX - bytes)
            return rejected("destination capacity or address overflow");
        if (bytes > byte_budget) return rejected("batch size out of bounds");
        return std::nullopt;
    }

    // Destination segment opened once per batch instead of once per target.
    struct DestinationContext {
        Impl* self = nullptr;
        std::string name;
        std::shared_mutex mutex;
        SegmentHandle handle = static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT);
        std::vector<SegmentBufferInfo> buffers;

        ~DestinationContext() {
            if (handle != static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT))
                self->engine_->closeSegment(handle);
        }

        bool covers(uint64_t destination, uint64_t bytes) const {
            return std::any_of(buffers.begin(), buffers.end(),
                               [&](const auto& buffer) {
                                   return contains(buffer.addr, buffer.length,
                                                   destination, bytes);
                               });
        }

        bool Ensure(uint64_t destination, uint64_t bytes) {
            {
                std::shared_lock lock(mutex);
                if (handle !=
                        static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT) &&
                    covers(destination, bytes))
                    return true;
            }
            std::unique_lock lock(mutex);
            if (handle == static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT)) {
                handle = self->engine_->openSegment(name);
                if (handle == static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT))
                    return false;
            }
            buffers.clear();
            if (self->engine_->getSegmentBuffers(handle, buffers) == 0 &&
                covers(destination, bytes))
                return true;
            if (self->engine_->syncSegmentCache(name) == 0) {
                buffers.clear();
                if (self->engine_->getSegmentBuffers(handle, buffers) == 0 &&
                    covers(destination, bytes))
                    return true;
            }
            return false;
        }
    };

    GatherReadResult executeTarget(const std::string& destination_segment,
                                   const GatherReadTarget& target,
                                   uint64_t byte_budget = UINT64_MAX,
                                   DestinationContext* destination = nullptr) {
        // Cheap, source-independent rejection before waiting for a worker, so a
        // malformed batch never blocks behind a busy pipeline.
        if (target.ranges.size() > options_.max_ranges ||
            destination_segment.empty() || destination_segment.size() > 1024)
            return rejected("invalid gather request");

        // Wait for a free worker WITHOUT holding sources_mutex_: a queued
        // request may wait up to queue_timeout_ and removeSource() must not be
        // blocked behind that wait.
        Worker* worker = acquireWorker();
        if (!worker) return rejected("gather service busy");
        struct Release {
            Impl* self;
            Worker* worker;
            ~Release() { self->releaseWorker(worker); }
        } release{this, worker};

        // Hold sources_mutex_ for the entire transfer so removeSource() waits
        // for the DMA to drain before releasing backing memory. Sources cannot
        // change underneath a validated request.
        std::shared_lock source_lock(sources_mutex_);
        uint64_t bytes = 0;
        if (auto error =
                validateTarget(destination_segment, target, bytes, byte_budget))
            return std::move(*error);
        if (!bytes) return {GatherReadCompletion::Completed, {}, 0};
        VLOG(2) << "owner-push read: ranges=" << target.ranges.size()
                << " bytes=" << bytes
                << " strategy=" << (target.strategy == 1 ? "direct" : "packed");
        DestinationContext local_destination;
        if (!destination) {
            local_destination.self = this;
            local_destination.name = destination_segment;
            destination = &local_destination;
        }
        if (!destination->Ensure(target.destination, bytes))
            return rejected("destination is not remotely registered");
        const auto segment = destination->handle;

        auto descriptor = engine_->getMetadata()->getSegmentDescByID(segment);
        if (!descriptor || !IsOwnerPushProtocol(descriptor->protocol) ||
            !engine_->getTransport(descriptor->protocol))
            return rejected(
                "gather requires an owner-push destination and transport");

        // No allocations after the first write: all slots and request vectors
        // are persistent. Every exit drains all writes before reusing staging.
        struct Drain {
            Impl* self;
            Worker* worker;
            ~Drain() {
                for (auto& slot : worker->slots) self->drain(slot);
            }
        } drain_on_exit{this, worker};
        // Allocate completion bookkeeping before publishing any writes. A
        // failed chunk can drain after a later chunk succeeds in another slot.
        std::vector<bool> completed(bytes / options_.chunk_bytes +
                                    target.ranges.size() + 2);
        auto finish = [&](Slot& slot) {
            auto status = drain(slot);
            if (slot.submitted && status.ok()) completed[slot.chunk] = true;
            slot.submitted = false;
            return status;
        };
        int hca_count = 0;
        if (auto topology = engine_->getLocalTopology())
            hca_count = static_cast<int>(topology->getHcaList().size());
        const bool direct = target.strategy == 1;
        size_t range_index = 0, within_range = 0, written = 0, chunk_index = 0;
        Status result = Status::OK();
        while (written < bytes) {
            const size_t slot_index = chunk_index % worker->slots.size();
            auto& slot = worker->slots[slot_index];
            result = finish(slot);
            if (!result.ok()) break;
            const size_t chunk = chunk_index;
            void* source = nullptr;
            size_t n = 0;
            if (direct) {
                if (range_index >= target.ranges.size()) break;
                const auto& range = target.ranges[range_index];
                n = std::min<uint64_t>(options_.chunk_bytes,
                                       range.length - within_range);
                source = reinterpret_cast<void*>(range.offset + within_range);
                within_range += n;
                if (within_range == range.length) {
                    ++range_index;
                    within_range = 0;
                }
            } else {
                char* output = static_cast<char*>(worker->staging.get()) +
                               slot_index * options_.chunk_bytes;
                size_t packed = 0;
                while (packed < options_.chunk_bytes &&
                       range_index < target.ranges.size()) {
                    const auto& range = target.ranges[range_index];
                    const size_t copy =
                        std::min<uint64_t>(options_.chunk_bytes - packed,
                                           range.length - within_range);
                    std::memcpy(output + packed,
                                reinterpret_cast<const char*>(range.offset) +
                                    within_range,
                                copy);
                    packed += copy;
                    within_range += copy;
                    if (within_range == range.length) {
                        ++range_index;
                        within_range = 0;
                    }
                }
                n = packed;
                source = output;
            }
            if (!n) break;
            if (fail_after_chunks_ >= 0 &&
                chunk_index >= static_cast<size_t>(fail_after_chunks_)) {
                result =
                    Status::Memory("injected owner-push write failure after " +
                                   std::to_string(chunk_index) + " chunks");
                break;
            }
            slot.batch = engine_->allocateBatchID(1);
            if (slot.batch == INVALID_BATCH_ID) {
                result = Status::Memory("cannot allocate gather write batch");
                break;
            }
            slot.request[0] = TransferRequest{
                .opcode = TransferRequest::WRITE,
                .source = source,
                .target_id = segment,
                .target_offset = target.destination + written,
                .length = n,
                .nic_hint = hca_count > 0
                                ? static_cast<int>(chunk_index % hca_count)
                                : -1};
            result = engine_->submitTransfer(slot.batch, slot.request);
            if (!result.ok()) break;
            slot.chunk = chunk;
            slot.submitted = true;
            written += n;
            ++chunk_index;
        }
        for (auto& slot : worker->slots) {
            auto status = finish(slot);
            if (!status.ok() && result.ok()) result = status;
        }
        if (result.ok()) return {GatherReadCompletion::Completed, {}, bytes};
        GatherReadResult failure{GatherReadCompletion::FailedDrained,
                                 result.ToString(), 0};
        // Expand status only after all writes drain, and only on failure.
        // Packed mode writes chunks in destination order, so a completed
        // chunk index maps directly to its destination span. Direct mode may
        // split at arbitrary range boundaries; conservatively report no
        // partial spans and let callers treat the whole request as failed.
        if (!direct) {
            auto& spans = failure.completed_ranges.emplace();
            for (size_t i = 0; i < completed.size(); ++i) {
                if (!completed[i]) continue;
                const uint64_t offset = i * options_.chunk_bytes;
                const uint64_t length =
                    std::min<uint64_t>(options_.chunk_bytes, bytes - offset);
                failure.bytes += length;
                if (!spans.empty() &&
                    spans.back().offset + spans.back().length == offset)
                    spans.back().length += length;
                else
                    spans.push_back({offset, length});
            }
        }
        return failure;
    }

    GatherReadResult execute(const GatherRequest& request) {
        GatherReadTarget target;
        target.destination = request.destination;
        target.capacity = request.capacity;
        target.ranges = request.ranges;
        target.strategy = request.strategy;
        return executeTarget(request.destination_segment, target);
    }

    GatherReadBatchResult executeBatch(const GatherRequest& request) {
        GatherReadBatchResult batch;
        const auto reject_all = [&](std::string error) {
            batch.completion = GatherReadCompletion::Rejected;
            batch.error = std::move(error);
            return batch;
        };
        if (!request.targets || request.targets->empty())
            return reject_all("empty gather batch");
        const auto& targets = *request.targets;
        // Reject oversized batches before doing any source validation or DMA.
        if (targets.size() > options_.max_batch_targets)
            return reject_all("gather batch has too many targets");
        // The aggregate budget is checked up front so targets can run
        // concurrently with a per-target budget instead of a shared counter.
        uint64_t total_bytes = 0;
        size_t total_ranges = 0;
        for (const auto& target : targets) {
            if (target.ranges.size() > options_.max_ranges - total_ranges)
                return reject_all("gather batch range count out of bounds");
            total_ranges += target.ranges.size();
            for (const auto& range : target.ranges) {
                if (range.length > options_.max_bytes - total_bytes)
                    return reject_all("gather batch size out of bounds");
                total_bytes += range.length;
            }
        }
        std::vector<GatherReadResult> results(targets.size());
        if (!total_bytes) {
            for (auto& result : results)
                result = {GatherReadCompletion::Completed, {}, 0};
        } else {
            // One destination segment open per batch, not one per target.
            DestinationContext destination;
            destination.self = this;
            destination.name = request.destination_segment;
            std::atomic<size_t> next{0};
            const auto run = [&] {
                for (;;) {
                    const size_t index = next.fetch_add(1);
                    if (index >= targets.size()) return;
                    uint64_t bytes = 0;
                    for (const auto& range : targets[index].ranges)
                        bytes += range.length;
                    results[index] =
                        executeTarget(request.destination_segment,
                                      targets[index], bytes, &destination);
                }
            };
            const size_t threads =
                std::min(targets.size(), std::max<size_t>(1, options_.workers));
            if (threads <= 1) {
                run();
            } else {
                std::vector<std::thread> helpers;
                helpers.reserve(threads - 1);
                for (size_t i = 1; i < threads; ++i) helpers.emplace_back(run);
                run();
                for (auto& helper : helpers) helper.join();
            }
        }
        bool any_written = false, any_unknown = false, all_ok = true;
        batch.targets.reserve(results.size());
        for (auto& result : results) {
            any_written =
                any_written || result.ok() ||
                result.completion == GatherReadCompletion::FailedDrained;
            any_unknown = any_unknown ||
                          result.completion == GatherReadCompletion::Unknown;
            all_ok = all_ok && result.ok();
            batch.bytes += result.bytes;
            batch.targets.push_back(std::move(result));
        }
        if (any_unknown) {
            batch.completion = GatherReadCompletion::Unknown;
            batch.error = "one or more gather targets lost control";
        } else if (all_ok) {
            batch.completion = GatherReadCompletion::Completed;
        } else if (any_written) {
            batch.completion = GatherReadCompletion::FailedDrained;
            batch.error = "one or more gather targets failed after draining";
        } else {
            batch.completion = GatherReadCompletion::Rejected;
            batch.error = "all gather targets were rejected";
        }
        return batch;
    }

    struct Session {
        std::mutex mutex;
        uint64_t sequence = 0;
        GatherReadResult result = rejected("session has no operation");
        GatherReadBatchResult batch_result;
    };
    std::string open(const std::string& expected_owner) {
        if (auto* hook = session_open_hook.load(std::memory_order_acquire))
            hook();
        if (!expected_owner.empty() && expected_owner != owner_name_) return {};
        std::lock_guard lock(sessions_mutex_);
        if (sessions_.size() >= 4096) {
            // An RPC holds a reference until its writes have drained.
            std::erase_if(sessions_, [](const auto& entry) {
                return entry.second.use_count() == 1;
            });
        }
        if (sessions_.size() >= 4096) return {};
        auto id = incarnation_ + UuidToString(generate_uuid());
        sessions_.emplace(id, std::make_shared<Session>());
        return id;
    }
    std::shared_ptr<Session> session(const std::string& id) {
        std::lock_guard lock(sessions_mutex_);
        auto it = sessions_.find(id);
        return it == sessions_.end() ? nullptr : it->second;
    }
    GatherReadResult read(GatherRequest request) {
        auto state = session(request.session);
        if (!state)
            return {GatherReadCompletion::SessionExpired, "session retired", 0};
        std::lock_guard lock(state->mutex);
        if (request.sequence <= state->sequence)
            return rejected("operation already fenced");
        state->sequence = request.sequence;
        state->result = {GatherReadCompletion::FailedDrained,
                         "gather execution failed", 0};
        state->result = execute(request);
        return state->result;
    }
    GatherReadBatchResult read_batch(GatherRequest request) {
        auto state = session(request.session);
        if (!state) {
            GatherReadBatchResult result;
            result.completion = GatherReadCompletion::SessionExpired;
            result.error = "session retired";
            return result;
        }
        std::lock_guard lock(state->mutex);
        if (request.sequence <= state->sequence) {
            GatherReadBatchResult result;
            result.completion = GatherReadCompletion::Rejected;
            result.error = "operation already fenced";
            return result;
        }
        state->sequence = request.sequence;
        state->batch_result = executeBatch(request);
        return state->batch_result;
    }
    GatherReadResult fence(std::string id, uint64_t sequence) {
        auto state = session(id);
        if (!state) {
            if (id.starts_with(incarnation_))
                return {GatherReadCompletion::FailedDrained,
                        "session retired after draining", 0};
            return {GatherReadCompletion::Unknown, "owner session lost", 0};
        }
        std::lock_guard lock(state->mutex);
        if (sequence > state->sequence) {
            state->sequence = sequence;
            state->result = rejected("operation fenced before execution");
        }
        return state->result;
    }
    GatherReadBatchResult fence_batch(std::string id, uint64_t sequence) {
        auto state = session(id);
        if (!state) {
            GatherReadBatchResult result;
            if (id.starts_with(incarnation_)) {
                result.completion = GatherReadCompletion::FailedDrained;
                result.error = "session retired after draining";
            } else {
                result.completion = GatherReadCompletion::Unknown;
                result.error = "owner session lost";
            }
            return result;
        }
        std::lock_guard lock(state->mutex);
        if (sequence > state->sequence) {
            state->sequence = sequence;
            state->batch_result = GatherReadBatchResult{};
            state->batch_result.completion = GatherReadCompletion::Rejected;
            state->batch_result.error = "operation fenced before execution";
        }
        return state->batch_result;
    }
    void close(std::string id) {
        std::lock_guard lock(sessions_mutex_);
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second.use_count() == 1)
            sessions_.erase(it);
    }
    std::mutex sessions_mutex_;
    std::unordered_map<std::string, std::shared_ptr<Session>> sessions_;
    const std::string incarnation_ = UuidToString(generate_uuid()) + "/";

    std::shared_ptr<TransferEngine> engine_;
    std::shared_mutex sources_mutex_;
    std::map<uint64_t, uint64_t> sources_;
    GatherReadOptions options_;
    std::mutex workers_mutex_;
    std::condition_variable workers_cv_;
    std::chrono::milliseconds queue_timeout_{3000};
    int fail_after_chunks_ = -1;
    std::string owner_name_;
    std::vector<std::unique_ptr<Worker>> workers_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
};

GatherReadService::GatherReadService(std::shared_ptr<TransferEngine> engine,
                                     GatherReadOptions options,
                                     const std::string& owner_name)
    : impl_(std::make_unique<Impl>(std::move(engine), options, owner_name)) {}
void GatherReadService::addSource(void* base, size_t bytes) {
    std::unique_lock lock(impl_->sources_mutex_);
    impl_->sources_.emplace(reinterpret_cast<uint64_t>(base), bytes);
}
void GatherReadService::removeSource(void* base) {
    std::unique_lock lock(impl_->sources_mutex_);
    impl_->sources_.erase(reinterpret_cast<uint64_t>(base));
}
GatherReadService::~GatherReadService() = default;
void GatherReadService::start(const std::string& address, uint16_t port) {
    if (impl_->server_)
        throw std::logic_error("gather service already started");
    impl_->server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        impl_->options_.rpc_threads
            ? impl_->options_.rpc_threads
            : std::max<size_t>(impl_->options_.workers, 16),
        port, address);
    impl_->server_
        ->register_handler<&Impl::open, &Impl::read, &Impl::fence, &Impl::close,
                           &Impl::read_batch, &Impl::fence_batch>(impl_.get());
    impl_->server_->async_start();
    if (auto error = impl_->server_->get_errc()) {
        impl_->server_.reset();
        throw std::runtime_error(std::string(error.message()));
    }
}
uint16_t GatherReadService::port() const {
    return impl_->server_ ? impl_->server_->port() : 0;
}

struct GatherReadOperation::State {
    std::promise<GatherReadResult> promise;
    std::shared_future<GatherReadResult> future = promise.get_future().share();
    std::shared_ptr<void> lifetime;
    GatherRequest request;
};
GatherReadOperation::GatherReadOperation(std::shared_ptr<State> state)
    : state_(std::move(state)) {}
GatherReadResult GatherReadOperation::wait() const {
    return state_->future.get();
}
GatherReadResult GatherReadOperation::waitFor(
    std::chrono::milliseconds timeout) const {
    if (state_->future.wait_for(timeout) != std::future_status::ready)
        return {GatherReadCompletion::Pending, "gather read still pending", 0};
    return wait();
}

struct GatherReadBatchOperation::State {
    std::promise<GatherReadBatchResult> promise;
    std::shared_future<GatherReadBatchResult> future =
        promise.get_future().share();
    std::shared_ptr<void> lifetime;
    GatherRequest request;
};
GatherReadBatchOperation::GatherReadBatchOperation(std::shared_ptr<State> state)
    : state_(std::move(state)) {}
GatherReadBatchResult GatherReadBatchOperation::wait() const {
    return state_->future.get();
}
GatherReadBatchResult GatherReadBatchOperation::waitFor(
    std::chrono::milliseconds timeout) const {
    if (state_->future.wait_for(timeout) != std::future_status::ready) {
        GatherReadBatchResult result;
        result.completion = GatherReadCompletion::Pending;
        result.error = "gather batch still pending";
        return result;
    }
    return wait();
}

class GatherReadClient::Impl {
   public:
    Impl(std::shared_ptr<TransferEngine> engine, const std::string& endpoint,
         std::chrono::milliseconds timeout, const std::string& expected_owner)
        : engine(std::move(engine)),
          client(std::make_shared<coro_rpc::coro_rpc_client>(
              GetStoreRpcClientIoContextPool().get_executor())),
          timeout(timeout) {
        if (!this->engine || this->engine->isUsingTent() ||
            timeout.count() <= 0)
            throw std::invalid_argument(
                "invalid gather client configuration (classic TE required)");
        auto error = async_simple::coro::syncAwait(client->connect(endpoint));
        if (error.val()) throw std::runtime_error(std::string(error.message()));
        auto opened = async_simple::coro::syncAwait(
            client->call<&GatherReadService::Impl::open>(expected_owner));
        if (!opened || opened->empty())
            throw std::runtime_error("cannot open gather session");
        session = std::move(*opened);
        this->endpoint = endpoint;
    }
    ~Impl() {
        if (!poisoned && !session.empty()) {
            // The last owner can be the read callback on this RPC executor.
            // Never block that executor waiting for its own close response.
            auto rpc = client;
            rpc->call_for<&GatherReadService::Impl::close>(timeout, session)
                .start([rpc](auto&&) {});
        }
    }
    void release() {
        if (!busy.exchange(false)) return;
        if (on_release) on_release();
    }
    std::string endpoint, session;
    uint64_t sequence = 0;
    std::shared_ptr<TransferEngine> engine;
    std::shared_ptr<coro_rpc::coro_rpc_client> client;
    std::chrono::milliseconds timeout;
    std::atomic<bool> busy{false}, poisoned{false};
    std::function<void()> on_release;
};
GatherReadClient::GatherReadClient(std::shared_ptr<TransferEngine> engine,
                                   const std::string& endpoint,
                                   std::chrono::milliseconds timeout,
                                   const std::string& expected_owner)
    : impl_(std::make_shared<Impl>(std::move(engine), endpoint, timeout,
                                   expected_owner)) {}
GatherReadClient::~GatherReadClient() = default;
bool GatherReadClient::available() const {
    return !impl_->busy.load() && !impl_->poisoned.load();
}
bool GatherReadClient::retired() const {
    return !impl_->busy.load() && impl_->poisoned.load();
}
void GatherReadClient::setOnRelease(std::function<void()> on_release) {
    impl_->on_release = std::move(on_release);
}

GatherReadOperation GatherReadClient::submitGatherRead(
    const std::vector<GatherReadRange>& ranges, void* destination,
    size_t capacity, std::shared_ptr<void> lifetime, bool direct) {
    if (!tryReserve()) {
        auto state = std::make_shared<GatherReadOperation::State>();
        GatherReadOperation operation(state);
        state->promise.set_value(rejected("gather client busy"));
        return operation;
    }
    return submitReservedGatherRead(ranges, destination, capacity,
                                    std::move(lifetime), direct);
}

bool GatherReadClient::tryReserve() {
    return !impl_->poisoned.load() && !impl_->busy.exchange(true);
}

void GatherReadClient::release() { impl_->release(); }

GatherReadOperation GatherReadClient::submitReservedGatherRead(
    const std::vector<GatherReadRange>& ranges, void* destination,
    size_t capacity, std::shared_ptr<void> lifetime, bool direct) {
    auto state = std::make_shared<GatherReadOperation::State>();
    GatherReadOperation operation(state);
    const auto fail = [&](std::string error) {
        state->promise.set_value(rejected(std::move(error)));
        impl_->release();
        return operation;
    };
    uint64_t bytes = 0;
    for (const auto& range : ranges) {
        if (range.length > capacity - bytes ||
            range.offset > UINT64_MAX - range.length)
            return fail("invalid gather range or destination capacity");
        bytes += range.length;
    }
    if (ranges.size() > 131072 || bytes > (8ULL << 30) ||
        reinterpret_cast<uintptr_t>(destination) > UINT64_MAX - bytes ||
        (bytes && (!destination || !lifetime)))
        return fail("invalid gather destination or request size");
    if (!bytes) {
        state->promise.set_value({GatherReadCompletion::Completed, {}, 0});
        impl_->release();
        return operation;
    }
    auto impl = impl_;
    auto local =
        impl->engine->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!local) return fail("local segment is not registered");
    if (impl->poisoned.load()) return fail("gather client requires recovery");
    state->lifetime = std::move(lifetime);
    state->request = {impl->session,
                      ++impl->sequence,
                      local->name,
                      reinterpret_cast<uint64_t>(destination),
                      capacity,
                      ranges,
                      direct ? uint8_t{1} : uint8_t{0}};
    impl->client
        ->call_for<&GatherReadService::Impl::read>(impl->timeout,
                                                   state->request)
        .start([state, impl](auto&& response) {
            GatherReadResult result{GatherReadCompletion::Unknown,
                                    "gather RPC failed; retain destination "
                                    "until owner is quiescent",
                                    0};
            if (!response.hasError()) {
                auto& value = response.value();
                if (value.has_value()) result = std::move(value.value());
            }
            if (result.completion == GatherReadCompletion::SessionExpired)
                impl->poisoned.store(true);
            if (!result.drained()) {
                impl->poisoned.store(true);
                std::thread([state, impl] {
                    LOG(ERROR) << "Gather control connection lost; fencing "
                                  "remote writes before return";
                    // The data RPC already timed out, possibly while its
                    // handler still holds the session lock. Recovery must
                    // outlive that critical section. Reusing a sub-RTT data
                    // timeout retries forever and never releases the
                    // destination.
                    const auto recovery_timeout = std::max(
                        impl->timeout, std::chrono::milliseconds(1000));
                    const auto deadline = std::chrono::steady_clock::now() +
                                          OwnerPushFenceBudget();
                    bool reported = false;
                    while (true) {
                        coro_rpc::coro_rpc_client recovery(
                            GetStoreRpcClientIoContextPool().get_executor());
                        auto connected = async_simple::coro::syncAwait(
                            recovery.connect(impl->endpoint));
                        if (!connected) {
                            auto fenced = async_simple::coro::syncAwait(
                                recovery
                                    .call_for<&GatherReadService::Impl::fence>(
                                        recovery_timeout,
                                        state->request.session,
                                        state->request.sequence));
                            if (fenced && fenced->drained()) {
                                async_simple::coro::syncAwait(
                                    recovery.call_for<
                                        &GatherReadService::Impl::close>(
                                        recovery_timeout, impl->session));
                                impl->release();
                                if (!reported)
                                    state->promise.set_value(
                                        std::move(*fenced));
                                return;
                            }
                        }
                        // Safe synchronous semantics: an unreachable/restarted
                        // owner cannot authorize reuse of the destination.
                        if (!reported &&
                            std::chrono::steady_clock::now() >= deadline) {
                            LOG(ERROR)
                                << "Gather fence budget exhausted; releasing "
                                   "the caller, destination stays retained "
                                   "until the owner is quiet";
                            state->promise.set_value(
                                {GatherReadCompletion::Unknown,
                                 "gather fence timed out; destination retained "
                                 "until the owner is quiescent",
                                 0});
                            reported = true;
                        }
                        std::this_thread::sleep_for(std::chrono::seconds(1));
                    }
                }).detach();
                return;
            }
            impl->release();
            state->promise.set_value(std::move(result));
        });
    return operation;
}

GatherReadBatchOperation GatherReadClient::submitGatherReadBatch(
    const std::vector<GatherReadTarget>& targets,
    std::shared_ptr<void> lifetime) {
    if (!tryReserve()) {
        auto state = std::make_shared<GatherReadBatchOperation::State>();
        GatherReadBatchOperation operation(state);
        GatherReadBatchResult result;
        result.completion = GatherReadCompletion::Rejected;
        result.error = "gather client busy";
        state->promise.set_value(std::move(result));
        return operation;
    }
    return submitReservedGatherReadBatch(targets, std::move(lifetime));
}

GatherReadBatchOperation GatherReadClient::submitReservedGatherReadBatch(
    const std::vector<GatherReadTarget>& targets,
    std::shared_ptr<void> lifetime) {
    auto state = std::make_shared<GatherReadBatchOperation::State>();
    GatherReadBatchOperation operation(state);
    const auto reject_batch = [&](std::string error) {
        GatherReadBatchResult result;
        result.completion = GatherReadCompletion::Rejected;
        result.error = std::move(error);
        state->promise.set_value(std::move(result));
        impl_->release();
        return operation;
    };
    if (targets.empty()) return reject_batch("empty gather batch");

    uint64_t total_bytes = 0;
    for (const auto& target : targets) {
        uint64_t target_bytes = 0;
        for (const auto& range : target.ranges) {
            if (range.length > target.capacity - target_bytes ||
                range.offset > UINT64_MAX - range.length)
                return reject_batch(
                    "invalid gather range or destination capacity");
            target_bytes += range.length;
        }
        if (target.ranges.size() > 131072 ||
            target_bytes > (8ULL << 30) - total_bytes ||
            (target_bytes && !target.destination))
            return reject_batch("invalid gather target or request size");
        total_bytes += target_bytes;
    }

    if (!total_bytes) {
        GatherReadBatchResult result;
        result.completion = GatherReadCompletion::Completed;
        result.targets.reserve(targets.size());
        for (size_t i = 0; i < targets.size(); ++i)
            result.targets.push_back({GatherReadCompletion::Completed, {}, 0});
        state->promise.set_value(std::move(result));
        impl_->release();
        return operation;
    }
    if (!lifetime)
        return reject_batch("gather batch requires a destination lifetime");

    auto impl = impl_;
    auto local =
        impl->engine->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    if (!local) return reject_batch("local segment is not registered");
    if (impl->poisoned.load())
        return reject_batch("gather client requires recovery");
    state->lifetime = std::move(lifetime);
    state->request.session = impl->session;
    state->request.sequence = ++impl->sequence;
    state->request.destination_segment = local->name;
    state->request.destination = targets.front().destination;
    state->request.capacity = targets.front().capacity;
    state->request.ranges = targets.front().ranges;
    state->request.strategy = targets.front().strategy;
    state->request.targets = targets;

    impl->client
        ->call_for<&GatherReadService::Impl::read_batch>(impl->timeout,
                                                         state->request)
        .start([state, impl](auto&& response) {
            GatherReadBatchResult result;
            result.completion = GatherReadCompletion::Unknown;
            result.error =
                "gather batch RPC failed; retain destinations "
                "until owner is quiescent";
            if (!response.hasError()) {
                auto& value = response.value();
                if (value.has_value()) result = std::move(value.value());
            }
            if (result.completion == GatherReadCompletion::SessionExpired)
                impl->poisoned.store(true);
            if (!result.drained()) {
                impl->poisoned.store(true);
                std::thread([state, impl] {
                    LOG(ERROR) << "Gather batch control connection lost; "
                                  "fencing remote writes before return";
                    // The data RPC already timed out, possibly while its
                    // handler still holds the session lock. Recovery must
                    // outlive that critical section. Reusing a sub-RTT data
                    // timeout retries forever and never releases the
                    // destination.
                    const auto recovery_timeout = std::max(
                        impl->timeout, std::chrono::milliseconds(1000));
                    const auto deadline = std::chrono::steady_clock::now() +
                                          OwnerPushFenceBudget();
                    bool reported = false;
                    while (true) {
                        coro_rpc::coro_rpc_client recovery(
                            GetStoreRpcClientIoContextPool().get_executor());
                        auto connected = async_simple::coro::syncAwait(
                            recovery.connect(impl->endpoint));
                        if (!connected) {
                            auto fenced = async_simple::coro::syncAwait(
                                recovery.call_for<
                                    &GatherReadService::Impl::fence_batch>(
                                    recovery_timeout, state->request.session,
                                    state->request.sequence));
                            if (fenced && fenced->drained()) {
                                async_simple::coro::syncAwait(
                                    recovery.call_for<
                                        &GatherReadService::Impl::close>(
                                        recovery_timeout, impl->session));
                                impl->release();
                                if (!reported)
                                    state->promise.set_value(
                                        std::move(*fenced));
                                return;
                            }
                        }
                        if (!reported &&
                            std::chrono::steady_clock::now() >= deadline) {
                            LOG(ERROR)
                                << "Gather batch fence budget exhausted; "
                                   "releasing the caller, destinations stay "
                                   "retained until the owner is quiet";
                            GatherReadBatchResult pending;
                            pending.completion = GatherReadCompletion::Unknown;
                            pending.error =
                                "gather batch fence timed out; destinations "
                                "retained until the owner is quiescent";
                            state->promise.set_value(std::move(pending));
                            reported = true;
                        }
                        std::this_thread::sleep_for(std::chrono::seconds(1));
                    }
                }).detach();
                return;
            }
            impl->release();
            state->promise.set_value(std::move(result));
        });
    return operation;
}

namespace {

// Adapts an owner-push gather operation to the Store's TransferFuture
// interface. A rejected request is known to have written no bytes, so the
// original READ path is safe to run as a fallback.
class WriteReadOperationState : public mooncake::OperationState {
   public:
    WriteReadOperationState(
        GatherReadOperation operation,
        std::function<std::optional<mooncake::TransferFuture>()> fallback)
        : operation_(std::move(operation)), fallback_(std::move(fallback)) {}

    bool is_completed() override {
        {
            std::lock_guard lock(mutex_);
            if (result_) return true;
        }
        auto result = operation_.waitFor(std::chrono::milliseconds(0));
        if (result.completion == GatherReadCompletion::Pending) return false;
        finish(result);
        return true;
    }

    void wait_for_completion() override {
        {
            std::lock_guard lock(mutex_);
            if (result_) return;
        }
        auto result = operation_.waitFor(OwnerPushExecTimeout());
        if (result.completion == GatherReadCompletion::Pending)
            result = {GatherReadCompletion::Unknown,
                      "owner-push execution timed out; destination retained "
                      "until the owner is quiescent",
                      0};
        finish(result);
    }

    mooncake::TransferStrategy get_strategy() const override {
        return mooncake::TransferStrategy::TRANSFER_ENGINE;
    }

   private:
    void finish(const GatherReadResult& result) {
        std::optional<mooncake::TransferFuture> fallback;
        {
            std::lock_guard lock(mutex_);
            if (result_) return;
            if (result.ok()) {
                result_ = mooncake::ErrorCode::OK;
                return;
            }
            if (result.completion == GatherReadCompletion::Unknown) {
                // Control was lost: owner writes may still land, so issuing a
                // reader-side READ would race the destination.
                result_ = mooncake::ErrorCode::TRANSFER_FAIL;
                return;
            }
            if (!result.rejected() && fallback_)
                LOG(WARNING) << "read-via-write failed, falling back to RDMA "
                                "READ when available: "
                             << result.error;
            if (fallback_) fallback = fallback_();
            if (!fallback) {
                result_ = mooncake::ErrorCode::TRANSFER_FAIL;
                return;
            }
        }
        auto fallback_result = fallback->get();
        std::lock_guard lock(mutex_);
        if (!result_) result_ = fallback_result;
    }

    GatherReadOperation operation_;
    std::function<std::optional<mooncake::TransferFuture>()> fallback_;
};

class WriteReadBatchOperationState : public mooncake::OperationState {
   public:
    WriteReadBatchOperationState(
        GatherReadBatchOperation operation,
        std::function<std::optional<mooncake::TransferFuture>()> fallback)
        : operation_(std::move(operation)), fallback_(std::move(fallback)) {}

    bool is_completed() override {
        {
            std::lock_guard lock(mutex_);
            if (result_) return true;
        }
        auto result = operation_.waitFor(std::chrono::milliseconds(0));
        if (result.completion == GatherReadCompletion::Pending) return false;
        finish(result);
        return true;
    }

    void wait_for_completion() override {
        {
            std::lock_guard lock(mutex_);
            if (result_) return;
        }
        auto result = operation_.waitFor(OwnerPushExecTimeout());
        if (result.completion == GatherReadCompletion::Pending) {
            GatherReadBatchResult pending;
            pending.completion = GatherReadCompletion::Unknown;
            pending.error =
                "owner-push batch timed out; destinations retained until the "
                "owner is quiescent";
            finish(pending);
            return;
        }
        finish(result);
    }

    mooncake::TransferStrategy get_strategy() const override {
        return mooncake::TransferStrategy::TRANSFER_ENGINE;
    }

   private:
    void finish(const GatherReadBatchResult& result) {
        std::optional<mooncake::TransferFuture> fallback;
        {
            std::lock_guard lock(mutex_);
            if (result_) return;
            if (result.ok()) {
                result_ = mooncake::ErrorCode::OK;
                return;
            }
            if (result.completion == GatherReadCompletion::Unknown) {
                result_ = mooncake::ErrorCode::TRANSFER_FAIL;
                return;
            }
            if (!result.rejected() && fallback_)
                LOG(WARNING) << "read-via-write batch failed, falling back to "
                                "READ when available: "
                             << result.error;
            if (fallback_) fallback = fallback_();
            if (!fallback) {
                result_ = mooncake::ErrorCode::TRANSFER_FAIL;
                return;
            }
        }
        auto fallback_result = fallback->get();
        std::lock_guard lock(mutex_);
        if (!result_) result_ = fallback_result;
    }

    GatherReadBatchOperation operation_;
    std::function<std::optional<mooncake::TransferFuture>()> fallback_;
};

}  // namespace

std::optional<mooncake::TransferFuture> MakeWriteReadFuture(
    std::optional<GatherReadOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback) {
    if (!operation) return std::nullopt;
    return mooncake::TransferFuture(std::make_shared<WriteReadOperationState>(
        std::move(*operation), std::move(fallback)));
}

std::optional<mooncake::TransferFuture> MakeWriteReadBatchFuture(
    std::optional<GatherReadBatchOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback) {
    if (!operation) return std::nullopt;
    return mooncake::TransferFuture(
        std::make_shared<WriteReadBatchOperationState>(std::move(*operation),
                                                       std::move(fallback)));
}

namespace {
class ErrorOperationState : public mooncake::OperationState {
   public:
    explicit ErrorOperationState(mooncake::ErrorCode code) { result_ = code; }
    bool is_completed() override { return true; }
    void wait_for_completion() override {}
    mooncake::TransferStrategy get_strategy() const override {
        return mooncake::TransferStrategy::TRANSFER_ENGINE;
    }
};
}  // namespace

std::optional<mooncake::TransferFuture> MakeFailedReadFuture(
    mooncake::ErrorCode code) {
    return mooncake::TransferFuture(
        std::make_shared<ErrorOperationState>(code));
}

}  // namespace mooncake::store
