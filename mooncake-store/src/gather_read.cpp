// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "gather_read.h"
#include "gather_read_wire.h"
#include "owner_push_budget.h"
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <cstdlib>
#include <exception>
#include <future>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <asio/post.hpp>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include "environ.h"
#include "device/accelerator_registry.h"
#include "environment_variables.h"
#include "integer_parser.h"
#include "rpc_worker_pool.h"
#include "store_rpc_client_io_context.h"
#include "transfer_task.h"
#include "types.h"
namespace mooncake::store {
// Owner-side limits reported to readers for reader-side admission control.
// Kept internal to the RPC implementation so callers only use GatherReadClient.
struct GatherServiceInfo {
    uint64_t owner_window_bytes = 0;
    uint32_t workers = 0;
    uint32_t pipeline_depth = 0;
    uint64_t chunk_bytes = 0;
};

namespace {

void FinishBudgetLease(const std::shared_ptr<OwnerPushBudgetLease>& lease,
                       bool drained) {
    if (!lease) return;
    if (drained)
        lease->Release();
    else
        lease->Quarantine();
}

struct GatherReadRuntimeConfig {
    bool write = false;
    bool strict = false;
    bool gather_read = true;
    OwnerPushSettings owner_push;
    std::string protocol = "rdma";
    std::chrono::milliseconds fence_budget{15000};
    std::chrono::milliseconds exec_timeout{30000};
    std::chrono::milliseconds queue_timeout{3000};
};

std::optional<GatherReadRuntimeConfig> config_snapshot;
std::atomic<uint64_t> config_generation{1};
std::mutex config_mutex;

std::chrono::milliseconds ParseOwnerPushTimeout(
    const Environ& environ, const EnvironmentVariable<std::string>& variable,
    std::chrono::milliseconds fallback) {
    const auto raw = environ.GetTyped(variable);
    if (!raw.has_value()) return fallback;
    // Keep the bound well below the point where steady_clock + timeout can
    // overflow, and reject values that could turn into a multi-year fence.
    constexpr int64_t kMaxTimeoutMs = 60 * 60 * 1000;
    const auto parsed = TryParseInteger<int64_t>(
        *raw, {.trim_ascii_whitespace = true, .allow_leading_plus = true});
    if (!parsed.has_value() || *parsed <= 0 || *parsed > kMaxTimeoutMs) {
        LOG(WARNING) << "Invalid value for " << variable.name << ": " << *raw
                     << ", using default " << fallback.count() << " ms";
        return fallback;
    }
    return std::chrono::milliseconds(*parsed);
}

GatherReadRuntimeConfig LoadGatherReadRuntimeConfig() {
    using Variables = GatherReadEnvironmentVariables;
    const Environ& environ = Environ::Process();
    GatherReadRuntimeConfig config;
    config.write =
        environ.GetTypedOr(Variables::MC_STORE_READ_VIA_WRITE, false);
    config.strict =
        environ.GetTypedOr(Variables::MC_STORE_READ_VIA_WRITE_STRICT, false);
    config.gather_read =
        environ.GetTypedOr(Variables::MC_STORE_GATHER_READ, true);
    config.protocol = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_PROTOCOL, std::string("rdma"));
    if (config.protocol.empty()) config.protocol = "rdma";
    config.fence_budget = ParseOwnerPushTimeout(
        environ, Variables::MC_STORE_OWNER_PUSH_FENCE_MS, config.fence_budget);
    config.exec_timeout = ParseOwnerPushTimeout(
        environ, Variables::MC_STORE_OWNER_PUSH_EXEC_MS, config.exec_timeout);
    config.queue_timeout = ParseOwnerPushTimeout(
        environ, Variables::MC_STORE_OWNER_PUSH_QUEUE_MS, config.queue_timeout);
    auto& settings = config.owner_push;
    settings.batch_ranges =
        environ.GetTypedOr(Variables::MC_STORE_RANGES_BATCH, true);
    settings.wait_timeout = ParseOwnerPushTimeout(
        environ, Variables::MC_STORE_OWNER_PUSH_WAIT_MS, settings.wait_timeout);
    auto bounded = [&](const EnvironmentVariable<int64_t>& variable,
                       size_t fallback, size_t minimum, size_t maximum) {
        const auto n = environ.GetTyped(variable);
        if (!n || *n <= 0) return fallback;
        return std::clamp<size_t>(*n, minimum, maximum);
    };
    settings.clients = bounded(Variables::MC_STORE_OWNER_PUSH_CLIENTS,
                               settings.clients, 1, 64);
    settings.prewarm_threads =
        bounded(Variables::MC_STORE_OWNER_PUSH_PREWARM_THREADS,
                settings.prewarm_threads, 1, 64);
    settings.service.chunk_bytes =
        bounded(Variables::MC_STORE_OWNER_PUSH_CHUNK,
                settings.service.chunk_bytes, 4096, 16ULL << 20);
    settings.service.pipeline_depth =
        bounded(Variables::MC_STORE_OWNER_PUSH_DEPTH,
                settings.service.pipeline_depth, 1, 8);
    return config;
}

const GatherReadRuntimeConfig* CurrentConfig() {
    // Only tests invalidate the snapshot. Avoid a shared_ptr lock and
    // reference count update on every key in the default READ path.
    thread_local uint64_t generation = 0;
    thread_local GatherReadRuntimeConfig snapshot;
    if (generation != config_generation.load(std::memory_order_acquire)) {
        std::lock_guard lock(config_mutex);
        if (!config_snapshot) config_snapshot = LoadGatherReadRuntimeConfig();
        snapshot = *config_snapshot;
        generation = config_generation.load(std::memory_order_relaxed);
    }
    return &snapshot;
}

}  // namespace

bool ForceReadViaWrite() { return CurrentConfig()->write; }

const OwnerPushSettings& GetOwnerPushSettings() {
    return CurrentConfig()->owner_push;
}

std::string OwnerPushProtocol() { return CurrentConfig()->protocol; }

bool IsOwnerPushProtocol(const std::string& protocol) {
    // MC_STORE_OWNER_PUSH_PROTOCOL extends the classic RDMA name so a custom
    // transport can opt in without renaming the Store protocol.
    return !protocol.empty() &&
           (protocol == "rdma" || protocol == OwnerPushProtocol());
}

bool ForceReadViaWriteStrict() { return CurrentConfig()->strict; }

void ResetGatherReadConfigForTest() {
    std::lock_guard lock(config_mutex);
    config_snapshot.reset();
    config_generation.fetch_add(1, std::memory_order_release);
}

namespace {
// Total time a lost control connection may spend fencing remote writes before
// the caller is released. The destination stays retained until the owner
// answers, so reporting failure early is safe; blocking forever is not.
std::chrono::milliseconds OwnerPushFenceBudget() {
    return CurrentConfig()->fence_budget;
}
}  // namespace

std::chrono::milliseconds OwnerPushExecTimeout() {
    return CurrentConfig()->exec_timeout;
}

std::vector<GatherReadPlan> PlanGatherReads(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    const std::vector<std::string>& endpoints) {
    std::vector<GatherReadPlan> plans;
    const auto config = CurrentConfig();
    const bool force_write_read = config->write;
    if ((!force_write_read && !config->gather_read) ||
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
                fragment.bytes > kMaxGatherBatchBytes - plan.bytes) {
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
GatherReadResult rejected(std::string error) {
    return {GatherReadCompletion::Rejected, std::move(error), 0};
}

bool contains(uint64_t base, uint64_t size, uint64_t address, uint64_t bytes) {
    return address >= base && bytes <= size && address - base <= size - bytes;
}

// An owner that never returns leaves the destination in an unknowable state.
// Keep the registration alive without keeping a recovery thread polling
// forever; callers already receive Unknown and must not reuse the buffer.
void QuarantineDestination(std::shared_ptr<void> lifetime) {
    if (!lifetime) return;
    // Intentionally immortal. A quarantined lifetime usually owns a
    // TransferEngine or an MR-unregistering deleter, and a detached fence
    // thread may still be running during static destruction.
    // Letting static destruction free them would race that ordering.
    static auto* mutex = new std::mutex();
    static auto* destinations = new std::vector<std::shared_ptr<void>>();
    std::lock_guard lock(*mutex);
    destinations->push_back(std::move(lifetime));
    LOG(WARNING) << "destination quarantined; " << destinations->size()
                 << " unreclaimable registration(s) held";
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
        if (!engine_ || engine_->isUsingTent() || !options.workers ||
            options.workers > 64 || !options.chunk_bytes ||
            options.chunk_bytes > (16ULL << 20) || !options.pipeline_depth ||
            options.pipeline_depth > 8 || !options.max_ranges ||
            options.max_ranges > 131072 || !options.max_bytes ||
            options.max_bytes > kMaxGatherBatchBytes ||
            !options.max_batch_targets) {
            throw std::invalid_argument(
                "invalid gather service configuration (classic TE required)");
        }
        queue_timeout_ =
            options.queue_timeout.value_or(CurrentConfig()->queue_timeout);
        batch_pool_ = std::make_unique<asio::thread_pool>(options.workers);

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
            if (handle != static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT) &&
                covers(destination, bytes))
                return true;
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

        // Hold sources_mutex_ during DMA so removeSource() waits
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
        // Discovery may block on a remote metadata refresh. Revalidate
        // mounted sources after reacquiring the lock before starting DMA.
        source_lock.unlock();
        if (!destination->Ensure(target.destination, bytes))
            return rejected("destination is not remotely registered");
        const auto segment = destination->handle;

        auto descriptor = engine_->getMetadata()->getSegmentDescByID(segment);
        if (!descriptor || !IsOwnerPushProtocol(descriptor->protocol) ||
            !engine_->getTransport(descriptor->protocol))
            return rejected(
                "gather requires an owner-push destination and transport");

        source_lock.lock();
        if (auto error =
                validateTarget(destination_segment, target, bytes, byte_budget))
            return std::move(*error);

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
                while (range_index < target.ranges.size() &&
                       target.ranges[range_index].length == 0) {
                    ++range_index;
                    within_range = 0;
                }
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
            slot.batch = engine_->allocateBatchID(1);
            if (slot.batch == INVALID_BATCH_ID) {
                result = Status::Memory("cannot allocate gather write batch");
                break;
            }
            slot.request[0] =
                TransferRequest{.opcode = TransferRequest::WRITE,
                                .source = source,
                                .target_id = segment,
                                .target_offset = target.destination + written,
                                .length = n,
                                .nic_hint = -1};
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
        if (result.ok() && written != bytes)
            result = Status::Memory(
                "gather completed without writing every destination byte");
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
        target.strategy = request.strategy.value_or(0);
        return executeTarget(request.destination_segment, target);
    }

    GatherReadBatchResult executeBatch(const GatherBatchRequest& request) {
        GatherReadBatchResult batch;
        const auto reject_all = [&](std::string error) {
            batch.completion = GatherReadCompletion::Rejected;
            batch.error = std::move(error);
            return batch;
        };
        if (request.targets.empty()) return reject_all("empty gather batch");
        const auto& targets = request.targets;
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
        // One destination segment open per batch, not one per target. Even
        // zero-byte targets go through validateTarget so an invalid mounted
        // source cannot be hidden by an all-empty batch.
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
                    executeTarget(request.destination_segment, targets[index],
                                  bytes, &destination);
            }
        };
        const size_t threads =
            std::min(targets.size(), std::max<size_t>(1, options_.workers));
        if (threads <= 1) {
            run();
        } else {
            // The service owns a fixed thread pool; a read_batch RPC must not
            // create per-call OS threads. The pool is separate from the
            // coro_rpc IO threads so open/fence/close stay responsive.
            std::vector<std::future<void>> tasks;
            tasks.reserve(threads);
            std::exception_ptr post_error;
            for (size_t i = 0; i < threads; ++i) {
                auto done = std::make_shared<std::promise<void>>();
                tasks.push_back(done->get_future());
                try {
                    asio::post(*batch_pool_, [&, done] {
                        try {
                            run();
                            done->set_value();
                        } catch (...) {
                            done->set_exception(std::current_exception());
                        }
                    });
                } catch (...) {
                    done->set_exception(std::current_exception());
                    post_error = std::current_exception();
                    break;
                }
            }
            // Wait for every task before unwinding: the lambdas borrow
            // `results`, `destination`, `request` and `targets` from this
            // frame. If one target throws, the others must still finish.
            std::exception_ptr first_error = post_error;
            for (auto& task : tasks) {
                try {
                    task.get();
                } catch (...) {
                    if (!first_error) first_error = std::current_exception();
                }
            }
            if (first_error) std::rethrow_exception(first_error);
        }
        bool any_written = false, any_unknown = false, all_ok = true;
        batch.targets.reserve(results.size());
        for (auto& result : results) {
            any_written =
                any_written || (result.ok() && result.bytes > 0) ||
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
    GatherServiceInfo info() {
        GatherServiceInfo result;
        result.workers = static_cast<uint32_t>(options_.workers);
        result.pipeline_depth = static_cast<uint32_t>(options_.pipeline_depth);
        result.chunk_bytes = options_.chunk_bytes;
        result.owner_window_bytes = static_cast<uint64_t>(options_.workers) *
                                    options_.chunk_bytes *
                                    options_.pipeline_depth;
        return result;
    }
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
    GatherReadBatchResult read_batch(GatherBatchRequest request) {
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
        state->batch_result = GatherReadBatchResult{};
        state->batch_result.completion = GatherReadCompletion::FailedDrained;
        state->batch_result.error = "gather batch execution failed";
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
    std::string owner_name_;
    std::vector<std::unique_ptr<Worker>> workers_;
    std::unique_ptr<asio::thread_pool> batch_pool_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
    std::unique_ptr<RpcWorkerPool> data_pool_;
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
            : std::max<size_t>(impl_->options_.workers, 8),
        port, address);
    // Data-plane handlers run on a fixed pool, not on the coro_rpc IO threads.
    // A read that is waiting for a worker or draining DMA therefore cannot
    // starve open/fence/close on the same server.
    impl_->data_pool_ =
        std::make_unique<RpcWorkerPool>(impl_->options_.workers);
    impl_->data_pool_->Register<&Impl::read>(*impl_->server_, *impl_);
    impl_->data_pool_->Register<&Impl::read_batch>(*impl_->server_, *impl_);
    impl_->server_->register_handler<&Impl::open, &Impl::info, &Impl::fence,
                                     &Impl::close, &Impl::fence_batch>(
        impl_.get());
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
    std::shared_ptr<OwnerPushBudgetLease> budget_lease;
    void complete(GatherReadResult result) {
        FinishBudgetLease(budget_lease, result.drained());
        promise.set_value(std::move(result));
    }
    std::promise<GatherReadResult> promise;
    std::shared_future<GatherReadResult> future = promise.get_future().share();
    std::shared_ptr<void> lifetime;
    GatherRequest request;
    std::optional<GatherReadBatchOperation> batch;
};
GatherReadOperation::GatherReadOperation(GatherReadBatchOperation single_target)
    : state_(std::make_shared<State>()) {
    state_->batch.emplace(std::move(single_target));
}
GatherReadOperation::GatherReadOperation(std::shared_ptr<State> state)
    : state_(std::move(state)) {}
GatherReadResult GatherReadOperation::wait() const {
    if (state_->batch) {
        auto result = state_->batch->wait();
        if (result.targets.size() == 1)
            return std::move(result.targets.front());
        return {result.completion, std::move(result.error), result.bytes};
    }
    return state_->future.get();
}
GatherReadResult GatherReadOperation::waitFor(
    std::chrono::milliseconds timeout) const {
    if (state_->batch) {
        auto result = state_->batch->waitFor(timeout);
        if (result.targets.size() == 1)
            return std::move(result.targets.front());
        return {result.completion, std::move(result.error), result.bytes};
    }
    if (state_->future.wait_for(timeout) != std::future_status::ready)
        return {GatherReadCompletion::Pending, "gather read still pending", 0};
    return wait();
}

std::shared_ptr<void> GatherReadStagingPool::acquire(size_t bytes) {
    Buffer buffer{};
    {
        std::lock_guard lock(mutex_);
        auto best = idle_.end();
        for (auto i = idle_.begin(); i != idle_.end(); ++i) {
            if (i->capacity >= bytes &&
                (best == idle_.end() || i->capacity < best->capacity))
                best = i;
        }
        if (best != idle_.end()) {
            idle_bytes_ -= best->capacity;
            buffer = std::move(*best);
            idle_.erase(best);
        }
    }
    if (!buffer.memory) {
        void* memory = nullptr;
        if (!bytes || posix_memalign(&memory, 4096, bytes)) return {};
        if (engine_->registerLocalMemory(memory, bytes, kWildcardLocation,
                                         true) != 0) {
            std::free(memory);
            return {};
        }
        // The registration owns the allocation until successful deregistration.
        buffer.memory =
            std::shared_ptr<void>(memory, [engine = engine_](void* p) {
                if (engine->unregisterLocalMemory(p) == 0)
                    std::free(p);
                else
                    LOG(ERROR) << "Retaining registered reader staging";
            });
        buffer.capacity = bytes;
    }
    auto* address = buffer.memory.get();
    return std::shared_ptr<void>(
        address,
        [pool = weak_from_this(), buffer = std::move(buffer)](void*) mutable {
            if (auto live = pool.lock()) live->recycle(std::move(buffer));
        });
}

void GatherReadStagingPool::recycle(Buffer buffer) {
    if (buffer.capacity > kMaxIdleBytes) return;
    // Release displaced registrations outside the lock.
    std::unique_lock lock(mutex_);
    if (idle_.size() < kMaxSlots &&
        buffer.capacity <= kMaxIdleBytes - idle_bytes_) {
        idle_bytes_ += buffer.capacity;
        idle_.push_back(std::move(buffer));
    } else if (!idle_.empty()) {
        auto smallest = std::min_element(idle_.begin(), idle_.end(),
                                         [](const auto& a, const auto& b) {
                                             return a.capacity < b.capacity;
                                         });
        if (buffer.capacity > smallest->capacity &&
            buffer.capacity - smallest->capacity <=
                kMaxIdleBytes - idle_bytes_) {
            idle_bytes_ += buffer.capacity - smallest->capacity;
            std::swap(*smallest, buffer);
        }
    }
}

struct GatherReadBatchOperation::State {
    std::shared_ptr<OwnerPushBudgetLease> budget_lease;
    void complete(GatherReadBatchResult result) {
        FinishBudgetLease(budget_lease, result.drained());
        promise.set_value(std::move(result));
    }
    std::promise<GatherReadBatchResult> promise;
    std::shared_future<GatherReadBatchResult> future =
        promise.get_future().share();
    std::shared_ptr<void> lifetime;
    GatherBatchRequest request;
    std::vector<uint64_t> outputs;
    std::once_flag publish;
    GatherReadBatchResult published;
};
GatherReadBatchOperation::GatherReadBatchOperation(std::shared_ptr<State> state)
    : state_(std::move(state)) {}
GatherReadBatchResult GatherReadBatchOperation::wait() const {
    auto& state = *state_;
    if (state.outputs.empty()) return state.future.get();
    std::call_once(state.publish, [&] {
        auto& result = state.published;
        result = state.future.get();
        // A completed future may outlive publication. Do not tie the pool
        // lease to that future, or to the earlier RPC connection release.
        auto lease = std::move(state.lifetime);
        if (!result.drained() || result.rejected()) return;
        if (result.targets.size() != state.outputs.size()) {
            result = {GatherReadCompletion::FailedDrained,
                      "missing staged target results"};
            return;
        }
        auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
        for (size_t i = 0; i < state.outputs.size(); ++i) {
            const auto& target = state.request.targets[i];
            auto& status = result.targets[i];
            auto copy = [&](uint64_t offset, uint64_t bytes) {
                return offset <= target.capacity &&
                       bytes <= target.capacity - offset &&
                       (!bytes ||
                        runtime.CopyFromHost(
                            reinterpret_cast<void*>(state.outputs[i] + offset),
                            reinterpret_cast<void*>(target.destination +
                                                    offset),
                            bytes));
            };
            if (status.ok() && status.bytes == target.capacity &&
                copy(0, status.bytes))
                continue;
            result.completion = GatherReadCompletion::FailedDrained;
            if (status.rejected()) continue;
            if (status.completion == GatherReadCompletion::FailedDrained &&
                status.completed_ranges &&
                std::all_of((*status.completed_ranges).begin(),
                            (*status.completed_ranges).end(),
                            [&](const auto& span) {
                                return copy(span.offset, span.length);
                            }))
                continue;
            status = {GatherReadCompletion::FailedDrained,
                      "staged destination copy failed", 0};
        }
    });
    return state.published;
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
        // Query the owner's app-level in-flight window once, before the
        // connection is published. The data path then reads the cached value
        // without issuing another RPC or holding a lock. Old owners do not
        // register the info handler; they simply leave the window unknown.
        auto info = async_simple::coro::syncAwait(
            client->call<&GatherReadService::Impl::info>());
        if (info.has_value() && info.value().owner_window_bytes > 0) {
            owner_window_bytes_ = info.value().owner_window_bytes;
        } else {
            VLOG(1) << "Gather service info unavailable endpoint=" << endpoint;
        }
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

    template <typename Fence, typename OnSuccess, typename OnUnknown>
    void start_recovery(std::shared_ptr<Impl> self, std::string session_id,
                        uint64_t sequence, std::shared_ptr<void> lifetime,
                        Fence fence, OnSuccess on_success,
                        OnUnknown on_unknown) {
        std::thread([self = std::move(self), session_id = std::move(session_id),
                     sequence, lifetime = std::move(lifetime),
                     fence = std::move(fence),
                     on_success = std::move(on_success),
                     on_unknown = std::move(on_unknown)]() mutable {
            LOG(ERROR) << "Gather control connection lost; fencing remote "
                          "writes before return";
            // The data RPC already timed out, possibly while its handler
            // still holds the session lock. Recovery must outlive that
            // critical section, but it must also be bounded. The budget is a
            // hard ceiling: every attempt is clamped to the time left, so one
            // slow attempt cannot overrun it.
            const auto recovery_timeout =
                std::max(self->timeout, std::chrono::milliseconds(1000));
            const auto deadline =
                std::chrono::steady_clock::now() + OwnerPushFenceBudget();
            while (true) {
                const auto remaining =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        deadline - std::chrono::steady_clock::now());
                if (remaining <= std::chrono::milliseconds(0)) {
                    // An unreachable/restarted owner cannot authorize reuse
                    // of the destination. Report once, quarantine the
                    // lifetime, and stop the thread instead of leaking it.
                    LOG(ERROR) << "Gather fence budget exhausted; "
                                  "destination quarantined";
                    on_unknown(
                        "gather fence timed out; destination quarantined");
                    QuarantineDestination(std::move(lifetime));
                    self->release();
                    return;
                }
                const auto attempt_timeout =
                    std::max(std::min(recovery_timeout, remaining),
                             std::chrono::milliseconds(1));
                coro_rpc::coro_rpc_client recovery(
                    GetStoreRpcClientIoContextPool().get_executor());
                auto connected = async_simple::coro::syncAwait(
                    recovery.connect(self->endpoint));
                if (!connected) {
                    auto fenced =
                        fence(recovery, attempt_timeout, session_id, sequence);
                    if (fenced && fenced->drained()) {
                        async_simple::coro::syncAwait(
                            recovery.call_for<&GatherReadService::Impl::close>(
                                attempt_timeout, self->session));
                        self->release();
                        on_success(std::move(*fenced));
                        return;
                    }
                    // A restarted owner no longer knows this session, so no
                    // retry can drain it: fail fast instead of burning the
                    // remaining budget on fence calls that cannot succeed.
                    if (fenced &&
                        fenced->completion == GatherReadCompletion::Unknown) {
                        LOG(ERROR) << "Gather owner lost the session; "
                                      "destination quarantined";
                        on_unknown(
                            "gather session lost on owner restart; destination "
                            "quarantined");
                        QuarantineDestination(std::move(lifetime));
                        self->release();
                        return;
                    }
                }
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
        }).detach();
    }

    void release() {
        if (busy.exchange(false)) notifyPool();
    }

    void notifyPool() {
        std::function<void()> callback;
        {
            std::lock_guard lock(on_release_mutex_);
            callback = on_release;
        }
        if (callback) callback();
    }
    std::optional<uint64_t> owner_window_bytes_;
    std::string endpoint, session;
    uint64_t sequence = 0;
    std::shared_ptr<TransferEngine> engine;
    std::shared_ptr<coro_rpc::coro_rpc_client> client;
    std::chrono::milliseconds timeout;
    std::atomic<bool> busy{false}, poisoned{false};
    std::mutex on_release_mutex_;
    std::function<void()> on_release;
};
GatherReadClient::GatherReadClient(std::shared_ptr<TransferEngine> engine,
                                   const std::string& endpoint,
                                   std::chrono::milliseconds timeout,
                                   const std::string& expected_owner)
    : impl_(std::make_shared<Impl>(std::move(engine), endpoint, timeout,
                                   expected_owner)) {}
GatherReadClient::~GatherReadClient() {
    // Destroying the handle must not cancel an operation that is already in
    // flight: it keeps impl_ alive (and with it the session and connection)
    // until it drains or the fence budget quarantines the destination. Only
    // the release callback belongs to this handle, so drop it here; an
    // in-flight release() may still race with this destructor.
    std::lock_guard lock(impl_->on_release_mutex_);
    impl_->on_release = nullptr;
}
bool GatherReadClient::available() const {
    return !impl_->busy.load() && !impl_->poisoned.load();
}
bool GatherReadClient::retired() const { return impl_->poisoned.load(); }
void GatherReadClient::setOnRelease(std::function<void()> on_release) {
    std::lock_guard lock(impl_->on_release_mutex_);
    impl_->on_release = std::move(on_release);
}

std::optional<uint64_t> GatherReadClient::ownerWindowBytes() const {
    return impl_->owner_window_bytes_;
}

GatherReadOperation GatherReadClient::submitGatherRead(
    const std::vector<GatherReadRange>& ranges, void* destination,
    size_t capacity, std::shared_ptr<void> lifetime, bool direct,
    std::shared_ptr<OwnerPushBudgetLease> budget_lease) {
    if (!tryReserve()) {
        auto state = std::make_shared<GatherReadOperation::State>();
        state->budget_lease = std::move(budget_lease);
        GatherReadOperation operation(state);
        state->complete(rejected("gather client busy"));
        return operation;
    }
    return submitReservedGatherRead(ranges, destination, capacity,
                                    std::move(lifetime), direct,
                                    std::move(budget_lease));
}

bool GatherReadClient::tryReserve() {
    if (impl_->busy.exchange(true)) return false;
    if (impl_->poisoned.load(std::memory_order_acquire)) {
        impl_->busy.store(false, std::memory_order_release);
        return false;
    }
    return true;
}

void GatherReadClient::release() { impl_->release(); }

GatherReadOperation GatherReadClient::submitReservedGatherRead(
    const std::vector<GatherReadRange>& ranges, void* destination,
    size_t capacity, std::shared_ptr<void> lifetime, bool direct,
    std::shared_ptr<OwnerPushBudgetLease> budget_lease) {
    auto state = std::make_shared<GatherReadOperation::State>();
    state->budget_lease = std::move(budget_lease);
    GatherReadOperation operation(state);
    const auto fail = [&](std::string error) {
        state->complete(rejected(std::move(error)));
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
    if (ranges.size() > 131072 || bytes > kMaxGatherBatchBytes ||
        reinterpret_cast<uintptr_t>(destination) > UINT64_MAX - bytes ||
        (bytes && (!destination || !lifetime)))
        return fail("invalid gather destination or request size");
    if (!bytes) {
        state->complete({GatherReadCompletion::Completed, {}, 0});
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
                // A poisoned slot cannot be reserved again. Let the pool
                // replace it while recovery retains the session and staging.
                impl->notifyPool();
                impl->start_recovery(
                    impl, state->request.session, state->request.sequence,
                    state->lifetime,
                    [](coro_rpc::coro_rpc_client& client,
                       std::chrono::milliseconds timeout, const std::string& id,
                       uint64_t seq) {
                        return async_simple::coro::syncAwait(
                            client.call_for<&GatherReadService::Impl::fence>(
                                timeout, id, seq));
                    },
                    [state](GatherReadResult result) {
                        state->complete(std::move(result));
                    },
                    [state](std::string error) {
                        state->complete({GatherReadCompletion::Unknown,
                                         std::move(error), 0});
                    });
                return;
            }
            impl->release();
            state->complete(std::move(result));
        });
    return operation;
}

GatherReadBatchOperation GatherReadClient::submitGatherReadBatch(
    const std::vector<GatherReadTarget>& targets,
    std::shared_ptr<void> lifetime,
    std::shared_ptr<OwnerPushBudgetLease> budget_lease) {
    if (!tryReserve()) {
        auto state = std::make_shared<GatherReadBatchOperation::State>();
        state->budget_lease = std::move(budget_lease);
        GatherReadBatchOperation operation(state);
        GatherReadBatchResult result;
        result.completion = GatherReadCompletion::Rejected;
        result.error = "gather client busy";
        state->complete(std::move(result));
        return operation;
    }
    return submitReservedGatherReadBatch(targets, std::move(lifetime),
                                         std::move(budget_lease));
}

GatherReadBatchOperation GatherReadClient::submitReservedGatherReadBatch(
    const std::vector<GatherReadTarget>& targets,
    std::shared_ptr<void> lifetime,
    std::shared_ptr<OwnerPushBudgetLease> budget_lease) {
    return submitBatch(targets, std::move(lifetime), nullptr,
                       std::move(budget_lease));
}

GatherReadBatchOperation GatherReadClient::submitReservedStagedBatch(
    const std::vector<GatherReadTarget>& targets,
    GatherReadStagingPool& staging,
    std::shared_ptr<OwnerPushBudgetLease> budget_lease) {
    return submitBatch(targets, {}, &staging, std::move(budget_lease));
}

GatherReadBatchOperation GatherReadClient::submitBatch(
    const std::vector<GatherReadTarget>& targets,
    std::shared_ptr<void> lifetime, GatherReadStagingPool* staging,
    std::shared_ptr<OwnerPushBudgetLease> budget_lease) {
    auto state = std::make_shared<GatherReadBatchOperation::State>();
    state->budget_lease = std::move(budget_lease);
    GatherReadBatchOperation operation(state);
    const auto reject_batch = [&](std::string error) {
        GatherReadBatchResult result;
        result.completion = GatherReadCompletion::Rejected;
        result.error = std::move(error);
        state->complete(std::move(result));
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
            target_bytes > kMaxGatherBatchBytes - total_bytes ||
            (target_bytes && !target.destination) ||
            target.destination > UINT64_MAX - target_bytes)
            return reject_batch("invalid gather target or request size");
        if (staging && target_bytes != target.capacity)
            return reject_batch("staged target must have exact capacity");
        total_bytes += target_bytes;
    }

    if (staging && total_bytes) {
        lifetime = staging->acquire(total_bytes);
        if (!lifetime)
            return reject_batch("cannot allocate registered reader staging");
    }
    if (total_bytes && !lifetime)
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
    state->request.targets = targets;
    if (staging && total_bytes) {
        auto address = reinterpret_cast<uint64_t>(state->lifetime.get());
        for (auto& target : state->request.targets) {
            state->outputs.push_back(target.destination);
            target.destination = address;
            address += target.capacity;
        }
    }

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
                // A poisoned slot cannot be reserved again. Let the pool
                // replace it while recovery retains the session and staging.
                impl->notifyPool();
                impl->start_recovery(
                    impl, state->request.session, state->request.sequence,
                    state->lifetime,
                    [](coro_rpc::coro_rpc_client& client,
                       std::chrono::milliseconds timeout, const std::string& id,
                       uint64_t seq) {
                        return async_simple::coro::syncAwait(
                            client.call_for<
                                &GatherReadService::Impl::fence_batch>(
                                timeout, id, seq));
                    },
                    [state](GatherReadBatchResult result) {
                        state->complete(std::move(result));
                    },
                    [state](std::string error) {
                        GatherReadBatchResult pending;
                        pending.completion = GatherReadCompletion::Unknown;
                        pending.error = std::move(error);
                        state->complete(std::move(pending));
                    });
                return;
            }
            impl->release();
            state->complete(std::move(result));
        });
    return operation;
}

namespace {

// Adapts an owner-push gather operation to the Store's TransferFuture
// interface. A rejected request is known to have written no bytes, so the
// original READ path is safe to run as a fallback. A request that started
// writing is never replayed, matching the public contract.
template <typename Operation, typename Result>
class WriteReadOperationState : public mooncake::OperationState {
   public:
    WriteReadOperationState(
        Operation operation,
        std::function<std::optional<mooncake::TransferFuture>()> fallback)
        : operation_(std::move(operation)), fallback_(std::move(fallback)) {}

    bool is_completed() override {
        std::shared_ptr<mooncake::TransferFuture> fallback;
        {
            std::lock_guard lock(mutex_);
            if (result_) return true;
            fallback = fallback_future_;
        }
        if (!fallback) {
            auto result = operation_.waitFor(std::chrono::milliseconds(0));
            if (result.completion == GatherReadCompletion::Pending)
                return false;
            if (StartFallback(result) == FallbackState::Terminal) return true;
            std::lock_guard lock(mutex_);
            if (result_) return true;
            fallback = fallback_future_;
            if (!fallback) return false;
        }
        if (!fallback->isReady()) return false;
        const auto code = fallback->get();
        std::lock_guard lock(mutex_);
        if (!result_) result_ = code;
        return true;
    }

    void wait_for_completion() override {
        std::shared_ptr<mooncake::TransferFuture> fallback;
        {
            std::lock_guard lock(mutex_);
            if (result_) return;
            fallback = fallback_future_;
        }
        if (!fallback) {
            StartFallback(operation_.wait());
            std::unique_lock lock(mutex_);
            cv_.wait(lock, [&] { return result_ || fallback_future_; });
            if (result_) return;
            fallback = fallback_future_;
        }
        const auto code = fallback->get();
        std::lock_guard lock(mutex_);
        if (!result_) result_ = code;
    }

    mooncake::TransferStrategy get_strategy() const override {
        return mooncake::TransferStrategy::TRANSFER_ENGINE;
    }

   private:
    enum class FallbackState {
        // result_ is set: the operation is finished, nothing left to wait for.
        Terminal,
        // A fallback future is being started by this or another thread, or is
        // already stored: poll or wait on fallback_future_.
        Pending,
    };

    // Records the terminal result, or transitions into the fallback read.
    // Mutex is never held across fallback_(); exactly one thread starts it.
    FallbackState StartFallback(const Result& result) {
        std::optional<mooncake::TransferFuture> started;
        {
            std::lock_guard lock(mutex_);
            if (result_) return FallbackState::Terminal;
            if (result.ok()) {
                result_ = mooncake::ErrorCode::OK;
                cv_.notify_all();
                return FallbackState::Terminal;
            }
            if (result.completion == GatherReadCompletion::Unknown) {
                // Never let an SSD retry reuse a quarantined allocation.
                result_ = mooncake::ErrorCode::RPC_FAIL;
                cv_.notify_all();
                return FallbackState::Terminal;
            }
            if (!result.rejected() || !fallback_) {
                // FailedDrained means a write may already have landed. The
                // header/RFC promise that such a request is never replayed.
                result_ = mooncake::ErrorCode::TRANSFER_FAIL;
                cv_.notify_all();
                return FallbackState::Terminal;
            }
            if (fallback_started_) return FallbackState::Pending;
            fallback_started_ = true;
        }

        try {
            started = fallback_();
        } catch (...) {
            std::lock_guard lock(mutex_);
            if (!result_) result_ = mooncake::ErrorCode::TRANSFER_FAIL;
            cv_.notify_all();
            return FallbackState::Terminal;
        }
        std::lock_guard lock(mutex_);
        if (!result_) {
            if (started) {
                fallback_future_ = std::make_shared<mooncake::TransferFuture>(
                    std::move(*started));
            } else {
                result_ = mooncake::ErrorCode::TRANSFER_FAIL;
            }
        }
        cv_.notify_all();
        return result_ ? FallbackState::Terminal : FallbackState::Pending;
    }

    Operation operation_;
    std::function<std::optional<mooncake::TransferFuture>()> fallback_;
    std::shared_ptr<mooncake::TransferFuture> fallback_future_;
    bool fallback_started_ = false;
};

}  // namespace

std::optional<mooncake::TransferFuture> MakeWriteReadFuture(
    std::optional<GatherReadOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback) {
    if (!operation) return std::nullopt;
    return mooncake::TransferFuture(
        std::make_shared<
            WriteReadOperationState<GatherReadOperation, GatherReadResult>>(
            std::move(*operation), std::move(fallback)));
}

std::optional<mooncake::TransferFuture> MakeWriteReadBatchFuture(
    std::optional<GatherReadBatchOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback) {
    if (!operation) return std::nullopt;
    return mooncake::TransferFuture(
        std::make_shared<WriteReadOperationState<GatherReadBatchOperation,
                                                 GatherReadBatchResult>>(
            std::move(*operation), std::move(fallback)));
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
