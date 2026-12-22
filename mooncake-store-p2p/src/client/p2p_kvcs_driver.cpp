#include "client/p2p_kvcs_driver.h"

#ifdef MOONCAKE_P2P_WITH_KVCS
#include <dlfcn.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <future>
#include <limits>
#include <mutex>
#include <queue>
#include <span>
#include <stop_token>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

#include <glog/logging.h>
#include <kvcs_capi.h>
#endif

namespace mooncake {

#ifdef MOONCAKE_P2P_WITH_KVCS
namespace {

using Clock = std::chrono::steady_clock;
using Deadline = P2PKvcsDriver::Deadline;

constexpr size_t kMaxValueSize = 4 * 1024 * 1024;
constexpr size_t kMaxKeySize = 256;
constexpr size_t kMaxParts = 1U << 20;
constexpr std::string_view kPartSuffix = ".part_";
constexpr int kMaxBatchKeys = 64;
constexpr int kMaxWorkers = 128;
constexpr size_t kPutIovLimit = 32;
constexpr int kMaxProbeItemsPerSec = std::numeric_limits<int>::max();

struct OperationTuning {
    int batch_keys;
    int window;
    int sdk_workers;
};

struct KvcsTuning {
    int max_batch_keys;
    OperationTuning read;
    OperationTuning write;
    OperationTuning query;
    int probe_min_items_per_sec;
    int probe_max_items_per_sec;
};

// In the pinned SDK, a positive deadline can return from PUT before the ring
// worker has consumed its borrowed DataSpans. Zero passes through to
// IOChannel::ring_submit_and_wait_ and SubRequest::wait_done(0) waits for done.
// Use that completion path for all operations; the application deadline gates
// admission and results, not the lifetime of a submitted operation.
constexpr int64_t kWaitForCompletion = 0;

struct CloseLibrary {
    void operator()(void* handle) const { dlclose(handle); }
};

struct SdkApi {
    std::unique_ptr<void, CloseLibrary> library;
    decltype(&kvcs_version) version = nullptr;
    decltype(&kvcs_revision) revision = nullptr;
    decltype(&kvcs_ll_create) create = nullptr;
    decltype(&kvcs_ll_client_destroy) destroy = nullptr;
    decltype(&kvcs_ll_batch_get_into) get = nullptr;
    decltype(&kvcs_ll_batch_put) put = nullptr;
    decltype(&kvcs_ll_batch_query) query = nullptr;
    decltype(&kvcs_query_result_free) free_query = nullptr;

    bool Load() {
        library.reset(dlopen("libkvcs.so.1", RTLD_NOW | RTLD_LOCAL));
        if (!library) {
            LOG(ERROR) << "Could not load P2P KVCS SDK: " << dlerror();
            return false;
        }
        return Bind(version, "kvcs_version") &&
               Bind(revision, "kvcs_revision") &&
               Bind(create, "kvcs_ll_create") &&
               Bind(destroy, "kvcs_ll_client_destroy") &&
               Bind(get, "kvcs_ll_batch_get_into") &&
               Bind(put, "kvcs_ll_batch_put") &&
               Bind(query, "kvcs_ll_batch_query") &&
               Bind(free_query, "kvcs_query_result_free");
    }

    template <typename Fn>
    bool Bind(Fn& fn, const char* name) const {
        fn = reinterpret_cast<Fn>(dlsym(library.get(), name));
        if (fn) return true;
        LOG(ERROR) << "P2P KVCS SDK lacks " << name;
        return false;
    }
};

using Client =
    std::unique_ptr<kvcs_ll_client_t, decltype(&kvcs_ll_client_destroy)>;

enum class Operation { kGet, kPut, kProbe };

uint64_t PartCount(const P2PKvcsIo& io) {
    return 1 + (io.object_size - 1) / io.chunk_size;
}

ErrorCode Validate(const P2PKvcsIo& io, Operation operation) {
    if (io.object_size == 0 || io.chunk_size == 0 ||
        io.chunk_size > io.object_size || io.chunk_size > kMaxValueSize ||
        PartCount(io) > kMaxParts) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto parts = PartCount(io);
    const auto suffix_size =
        parts == 1 ? 0 : kPartSuffix.size() + std::to_string(parts - 1).size();
    if (io.root_key.empty() || io.root_key.size() > kMaxKeySize - suffix_size ||
        io.root_key.find('\0') != std::string::npos) {
        return ErrorCode::INVALID_KEY;
    }
    if (operation == Operation::kProbe) return ErrorCode::OK;

    uint64_t remaining = io.object_size;
    for (const auto& slice : io.slices) {
        if (slice.size != 0 && slice.ptr == nullptr) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (operation == Operation::kGet && slice.size >= remaining) {
            return ErrorCode::OK;
        }
        if (slice.size > remaining) return ErrorCode::INVALID_PARAMS;
        remaining -= slice.size;
    }
    return remaining == 0 ? ErrorCode::OK : ErrorCode::INVALID_PARAMS;
}

struct SliceCursor {
    std::span<const Slice> slices;
    size_t offset = 0;

    void SkipEmpty() {
        while (!slices.empty() && offset == slices.front().size) {
            slices = slices.subspan(1);
            offset = 0;
        }
    }

    void* Contiguous(size_t size) const {
        const auto& slice = slices.front();
        return size <= slice.size - offset
                   ? static_cast<std::byte*>(slice.ptr) + offset
                   : nullptr;
    }

    template <typename Visit>
    void Consume(size_t size, Visit visit) {
        while (size != 0) {
            SkipEmpty();
            const auto& slice = slices.front();
            const auto length = std::min(size, slice.size - offset);
            visit(static_cast<std::byte*>(slice.ptr) + offset, length);
            offset += length;
            size -= length;
        }
    }
};

struct Part {
    size_t object = 0;
    uint64_t index = 0;
    size_t size = 0;
    SliceCursor cursor{};
    ErrorCode result = ErrorCode::RPC_FAIL;
};

struct Batch {
    std::array<Part, kMaxBatchKeys> parts{};
    int count = 0;

    std::span<Part> Items() {
        return {parts.data(), static_cast<size_t>(count)};
    }
};

struct PartStream {
    size_t object = 0;
    uint64_t index = 0;
    SliceCursor cursor{};

    Batch Next(std::span<const P2PKvcsIo> requests,
               std::span<const ErrorCode> results, Operation operation,
               int cap) {
        Batch batch;
        while (object < requests.size() && batch.count < cap) {
            const auto& io = requests[object];
            if (index == 0) {
                if (results[object] != ErrorCode::OK) {
                    ++object;
                    continue;
                }
                if (operation != Operation::kProbe) cursor = {io.slices};
            }
            const auto size = static_cast<size_t>(std::min(
                io.chunk_size, io.object_size - index * io.chunk_size));
            if (operation != Operation::kProbe) cursor.SkipEmpty();
            batch.parts[batch.count++] = {object, index, size, cursor};
            if (operation != Operation::kProbe) {
                cursor.Consume(size, [](void*, size_t) {});
            }
            if (++index == PartCount(io)) {
                ++object;
                index = 0;
            }
        }
        return batch;
    }
};

// One window per operation, shared across callers. The limit includes running
// and queued jobs, so the SDK and scratch buffers cannot grow with caller
// count.
class BatchExecutor {
   public:
    explicit BatchExecutor(int limit) : limit_(limit) {
        workers_.reserve(limit);
        for (int i = 0; i < limit; ++i) {
            workers_.emplace_back([this](std::stop_token stop) { Work(stop); });
        }
    }

    size_t Size() const { return limit_; }

    template <typename Execute>
    std::future<Batch> Submit(Deadline deadline, Execute execute) {
        std::unique_lock lock(mutex_);
        if (!room_.wait_until(lock, deadline,
                              [this] { return in_flight_ < limit_; }) ||
            Clock::now() >= deadline) {
            return {};
        }
        std::packaged_task<Batch()> task(std::move(execute));
        auto future = task.get_future();
        queue_.push(std::move(task));
        ++in_flight_;
        ready_.notify_one();
        return future;
    }

   private:
    void Work(std::stop_token stop) {
        for (;;) {
            std::packaged_task<Batch()> task;
            {
                std::unique_lock lock(mutex_);
                if (!ready_.wait(lock, stop,
                                 [this] { return !queue_.empty(); })) {
                    return;
                }
                task = std::move(queue_.front());
                queue_.pop();
            }
            task();
            {
                std::lock_guard lock(mutex_);
                --in_flight_;
            }
            // A waiter whose deadline just expired cannot take this slot.
            room_.notify_all();
        }
    }

    const int limit_;
    // Protects queue_ and in_flight_. jthreads stop/join before these die.
    std::mutex mutex_;
    std::condition_variable room_;
    std::condition_variable_any ready_;
    std::queue<std::packaged_task<Batch()>> queue_;
    int in_flight_ = 0;
    std::vector<std::jthread> workers_;
};

// std::future from a packaged task does not join in its destructor. Drain on
// all exits so no worker can outlive the caller's inputs or destination slices.
struct PendingBatches {
    std::vector<std::future<Batch>> futures;

    ~PendingBatches() {
        for (auto& future : futures) {
            if (future.valid()) future.wait();
        }
    }
};

class ProbeBudget {
   public:
    ProbeBudget(int min_rate, int max_rate)
        : min_rate_(min_rate), max_rate_(max_rate) {}

    class ForegroundRead {
       public:
        explicit ForegroundRead(ProbeBudget& budget) : budget_(budget) {
            budget_.ChangeReaders(true);
        }
        ForegroundRead(const ForegroundRead&) = delete;
        ForegroundRead& operator=(const ForegroundRead&) = delete;
        ~ForegroundRead() { budget_.ChangeReaders(false); }

       private:
        ProbeBudget& budget_;
    };

    bool Wait(int count, Deadline deadline) {
        std::unique_lock lock(mutex_);
        for (;;) {
            const auto now = Clock::now();
            if (now >= deadline) return false;
            const auto ready = ReadyAt(Rate());
            if (now >= ready) {
                // Charge only the admitted batch. Idle time cannot buy a burst.
                charge_ = count * kUnitsPerItem;
                charged_at_ = now;
                return true;
            }
            changed_.wait_until(lock, std::min(deadline, ready));
        }
    }

   private:
    // One item costs 1e9 units so a rate in items/sec pays that many units
    // per nanosecond. Only one batch's charge can be outstanding.
    static constexpr int64_t kUnitsPerItem = 1'000'000'000;

    int Rate() const { return readers_ == 0 ? max_rate_ : min_rate_; }

    Deadline ReadyAt(int rate) const {
        const auto delay =
            std::chrono::nanoseconds((charge_ + rate - 1) / rate);
        return charged_at_ + std::chrono::ceil<Clock::duration>(delay);
    }

    void ChangeReaders(bool entering) {
        {
            std::lock_guard lock(mutex_);
            const int old_rate = Rate();
            if (entering) {
                ++readers_;
            } else {
                --readers_;
            }
            if (old_rate == Rate()) return;

            // Apply the new rate only to the unpaid charge. Check for full
            // payment first so elapsed * old_rate is bounded by the charge.
            const auto now = Clock::now();
            if (now >= ReadyAt(old_rate)) {
                charge_ = 0;
            } else {
                const auto elapsed =
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        now - charged_at_);
                charge_ -= elapsed.count() * old_rate;
            }
            charged_at_ = now;
        }
        changed_.notify_all();
    }

    const int min_rate_;
    const int max_rate_;
    std::mutex mutex_;  // Protects readers_, charge_ and charged_at_.
    std::condition_variable changed_;
    size_t readers_ = 0;
    int64_t charge_ = 0;
    Deadline charged_at_ = Deadline::min();
};

using Scratch = std::unique_ptr<std::byte[]>;

void CopyPart(Part part, std::byte* buffer, bool scatter) {
    part.cursor.Consume(part.size, [&](void* data, size_t size) {
        if (scatter) {
            std::memcpy(data, buffer, size);
        } else {
            std::memcpy(buffer, data, size);
        }
        buffer += size;
    });
}

struct PutPayload {
    std::array<const void*, kPutIovLimit> pointers;
    std::array<size_t, kPutIovLimit> lengths;
    Scratch scratch;
    int count = 0;

    void Fill(Part part) {
        auto cursor = part.cursor;
        size_t remaining = part.size;
        while (remaining != 0 && count < static_cast<int>(kPutIovLimit)) {
            cursor.SkipEmpty();
            const auto size =
                std::min(remaining, cursor.slices.front().size - cursor.offset);
            pointers[count] = cursor.Contiguous(size);
            lengths[count++] = size;
            cursor.offset += size;
            remaining -= size;
        }
        if (remaining != 0) {
            // Bound the C API descriptor arrays even for highly split input.
            scratch = std::make_unique_for_overwrite<std::byte[]>(part.size);
            CopyPart(part, scratch.get(), false);
            pointers[0] = scratch.get();
            lengths[0] = part.size;
            count = 1;
        }
    }
};

struct QueryResults {
    const SdkApi& api;
    std::array<kvcs_query_result_t, kMaxBatchKeys> items{};
    int count;

    ~QueryResults() { api.free_query(items.data(), count); }
};

class NativeDriver final : public P2PKvcsDriver {
   public:
    NativeDriver(const std::shared_ptr<SdkApi>& api, Client data, Client probe,
                 uint32_t mountpoint_index, const KvcsTuning& tuning)
        : api_(api),
          data_(std::move(data)),
          probe_(std::move(probe)),
          opts_{.mountpoint_index = mountpoint_index},
          budget_(tuning.probe_min_items_per_sec,
                  tuning.probe_max_items_per_sec),
          tuning_(tuning),
          reads_(tuning.read.window),
          writes_(tuning.write.window),
          probes_(tuning.query.window) {}

    std::vector<ErrorCode> Get(const std::vector<P2PKvcsIo>& requests,
                               Deadline deadline) override {
        ProbeBudget::ForegroundRead foreground(budget_);
        return Run(requests, deadline, Operation::kGet, reads_,
                   tuning_.read.batch_keys);
    }

    std::vector<ErrorCode> Put(const std::vector<P2PKvcsIo>& requests,
                               Deadline deadline) override {
        return Run(requests, deadline, Operation::kPut, writes_,
                   tuning_.write.batch_keys);
    }

    std::vector<ErrorCode> Probe(const std::vector<P2PKvcsIo>& requests,
                                 Deadline deadline) override {
        return Run(requests, deadline, Operation::kProbe, probes_,
                   tuning_.query.batch_keys);
    }

   private:
    static void Collect(std::future<Batch>& future,
                        std::span<ErrorCode> results) {
        if (!future.valid()) return;
        auto batch = future.get();
        for (const auto& part : batch.Items()) {
            auto& result = results[part.object];
            // A multipart object needs every part. An uncertain part must not
            // turn into a definitive miss, even if another part is missing.
            if (result == ErrorCode::OK ||
                (result == ErrorCode::OBJECT_NOT_FOUND &&
                 part.result != ErrorCode::OK)) {
                result = part.result;
            }
        }
    }

    std::vector<ErrorCode> Run(const std::vector<P2PKvcsIo>& requests,
                               Deadline deadline, Operation operation,
                               BatchExecutor& executor, int cap) {
        std::vector<ErrorCode> results(requests.size(), ErrorCode::RPC_FAIL);
        if (requests.empty() || !IsAccepting() || Clock::now() >= deadline) {
            return results;
        }
        try {
            for (size_t i = 0; i < requests.size() && Clock::now() < deadline;
                 ++i) {
                results[i] = Validate(requests[i], operation);
            }
            PendingBatches pending{
                std::vector<std::future<Batch>>(executor.Size())};
            size_t slot = 0;
            PartStream stream;
            size_t unsent = 0;
            while (IsAccepting() && Clock::now() < deadline) {
                auto& future = pending.futures[slot];
                Collect(future, results);
                if (!IsAccepting() || Clock::now() >= deadline) break;
                auto batch = stream.Next(requests, results, operation, cap);
                if (batch.count == 0) {
                    unsent = requests.size();
                    break;
                }
                unsent = batch.parts.front().object;
                future = executor.Submit(
                    deadline,
                    [this, &requests, batch, operation, deadline]() mutable {
                        Process(batch, requests, operation, deadline);
                        return batch;
                    });
                if (!future.valid()) break;
                unsent = stream.object;
                slot = (slot + 1) % pending.futures.size();
            }
            for (size_t i = 0; i < pending.futures.size(); ++i) {
                Collect(pending.futures[(slot + i) % pending.futures.size()],
                        results);
            }
            for (size_t i = unsent; i < requests.size(); ++i) {
                if (results[i] == ErrorCode::OK ||
                    results[i] == ErrorCode::OBJECT_NOT_FOUND) {
                    results[i] = ErrorCode::RPC_FAIL;
                }
            }
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100) << "P2P KVCS batch failed: " << e.what();
            std::fill(results.begin(), results.end(),
                      ErrorCode::INTERNAL_ERROR);
        }
        return results;
    }

    void Process(Batch& batch, const std::vector<P2PKvcsIo>& requests,
                 Operation operation, Deadline deadline) {
        if (!IsAccepting() || Clock::now() >= deadline) return;
        std::array<std::string, kMaxBatchKeys> part_keys;
        std::array<const char*, kMaxBatchKeys> keys;
        for (int i = 0; i < batch.count; ++i) {
            const auto& part = batch.parts[i];
            const auto& io = requests[part.object];
            if (io.object_size == io.chunk_size) {
                keys[i] = io.root_key.c_str();
            } else {
                part_keys[i] = io.root_key;
                part_keys[i]
                    .append(kPartSuffix)
                    .append(std::to_string(part.index));
                keys[i] = part_keys[i].c_str();
            }
        }
        switch (operation) {
            case Operation::kGet:
                ReadBatch(batch, keys.data(), deadline);
                break;
            case Operation::kPut:
                WriteBatch(batch, keys.data(), deadline);
                break;
            case Operation::kProbe:
                ProbeBatch(batch, keys.data(), deadline);
                break;
        }
    }

    void ReadBatch(Batch& batch, const char* const* keys, Deadline deadline) {
        std::array<kvcs_ll_get_item_t, kMaxBatchKeys> items;
        std::array<void*, kMaxBatchKeys> buffers;
        std::array<size_t, kMaxBatchKeys> caps;
        std::array<int, kMaxBatchKeys> statuses;
        std::array<size_t, kMaxBatchKeys> lengths{};
        std::array<Scratch, kMaxBatchKeys> scratch;
        statuses.fill(-EIO);
        for (int i = 0; i < batch.count; ++i) {
            const auto& part = batch.parts[i];
            items[i] = {.key = keys[i]};
            caps[i] = part.size;
            buffers[i] = part.cursor.Contiguous(part.size);
            if (!buffers[i]) {
                scratch[i] =
                    std::make_unique_for_overwrite<std::byte[]>(part.size);
                buffers[i] = scratch[i].get();
            }
        }
        if (!IsAccepting() || Clock::now() >= deadline) return;
        const auto rc = api_->get(data_.get(), items.data(), batch.count,
                                  buffers.data(), caps.data(), statuses.data(),
                                  lengths.data(), kWaitForCompletion, &opts_);
        if (rc != 0 || Clock::now() >= deadline) return;
        for (int i = 0; i < batch.count && Clock::now() < deadline; ++i) {
            auto& part = batch.parts[i];
            if (statuses[i] == static_cast<int>(part.size) &&
                lengths[i] == part.size) {
                if (scratch[i]) CopyPart(part, scratch[i].get(), true);
                if (Clock::now() < deadline) part.result = ErrorCode::OK;
            } else if (statuses[i] == -ENOENT) {
                part.result = ErrorCode::OBJECT_NOT_FOUND;
            } else if (statuses[i] == -ENOSPC || statuses[i] > 0) {
                part.result = ErrorCode::INVALID_READ;
            }
        }
    }

    void WriteBatch(Batch& batch, const char* const* keys, Deadline deadline) {
        std::array<PutPayload, kMaxBatchKeys> payloads;
        std::array<kvcs_ll_put_item_t, kMaxBatchKeys> items;
        std::array<kvcs_put_result_t, kMaxBatchKeys> results;
        for (int i = 0; i < batch.count; ++i) {
            auto& payload = payloads[i];
            payload.Fill(batch.parts[i]);
            items[i] = {.key = keys[i],
                        .value_segs = payload.pointers.data(),
                        .seg_lens = payload.lengths.data(),
                        .seg_count = payload.count};
            results[i].status = -EIO;
        }
        if (!IsAccepting() || Clock::now() >= deadline) return;
        const auto rc =
            api_->put(data_.get(), items.data(), batch.count, results.data(),
                      batch.count, kWaitForCompletion, &opts_);
        if (rc != 0 || Clock::now() >= deadline) return;
        for (int i = 0; i < batch.count; ++i) {
            if (results[i].status == 0) {
                batch.parts[i].result = ErrorCode::OK;
            } else if (results[i].status == -EEXIST) {
                batch.parts[i].result = ErrorCode::OBJECT_ALREADY_EXISTS;
            }
        }
    }

    void ProbeBatch(Batch& batch, const char* const* keys, Deadline deadline) {
        QueryResults results{.api = *api_, .count = batch.count};
        if (!budget_.Wait(batch.count, deadline) || !IsAccepting() ||
            Clock::now() >= deadline) {
            return;
        }
        const auto rc =
            api_->query(probe_.get(), keys, batch.count, results.items.data(),
                        batch.count, kWaitForCompletion, &opts_);
        if (rc != batch.count || Clock::now() >= deadline) return;
        for (int i = 0; i < batch.count; ++i) {
            const auto* status = results.items[i].status;
            if (std::strncmp(status, "ok", sizeof("ok")) == 0) {
                batch.parts[i].result = ErrorCode::OK;
            } else if (std::strncmp(status, "not_found", sizeof("not_found")) ==
                       0) {
                batch.parts[i].result = ErrorCode::OBJECT_NOT_FOUND;
            }
        }
    }

    // Workers and SDK clients must be destroyed before the library is closed.
    const std::shared_ptr<SdkApi> api_;
    Client data_;
    Client probe_;
    const kvcs_ll_batch_opts_t opts_;
    ProbeBudget budget_;
    const KvcsTuning tuning_;
    BatchExecutor reads_;
    BatchExecutor writes_;
    BatchExecutor probes_;
};

int Setting(const char* name, int fallback, int maximum) {
    const char* value = std::getenv(name);
    if (!value || *value == '\0') return fallback;
    const auto end = value + std::strlen(value);
    int count = 0;
    const auto result = std::from_chars(value, end, count);
    if (result.ec != std::errc{} || result.ptr != end || count < 1 ||
        count > maximum) {
        LOG(ERROR) << name << " must be in [1, " << maximum << ']';
        return 0;
    }
    return count;
}

tl::expected<KvcsTuning, ErrorCode> ReadTuning() {
    const KvcsTuning tuning{
        .max_batch_keys =
            Setting("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", 64, kMaxBatchKeys),
        .read = {Setting("MOONCAKE_KVCS_READ_KEYS_PER_BATCH", 1, kMaxBatchKeys),
                 Setting("MOONCAKE_KVCS_IO_WORKERS", 128, kMaxWorkers),
                 Setting("MOONCAKE_KVCS_GET_WORKERS", 64, kMaxWorkers)},
        .write = {Setting("MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH", 16,
                          kMaxBatchKeys),
                  Setting("MOONCAKE_KVCS_WRITE_WORKERS", 32, kMaxWorkers),
                  Setting("MOONCAKE_KVCS_SET_WORKERS", 32, kMaxWorkers)},
        .query = {Setting("MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH", 50,
                          kMaxBatchKeys),
                  Setting("MOONCAKE_KVCS_QUERY_WORKERS", 128, kMaxWorkers),
                  Setting("MOONCAKE_KVCS_SIMPLE_WORKERS", 32, kMaxWorkers)},
        .probe_min_items_per_sec =
            Setting("MOONCAKE_KVCS_PROBE_MIN_ITEMS_PER_SEC", 2500,
                    kMaxProbeItemsPerSec),
        .probe_max_items_per_sec =
            Setting("MOONCAKE_KVCS_PROBE_MAX_ITEMS_PER_SEC", 10000,
                    kMaxProbeItemsPerSec),
    };
    if (tuning.max_batch_keys == 0 || tuning.probe_min_items_per_sec == 0 ||
        tuning.probe_max_items_per_sec == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (tuning.probe_min_items_per_sec > tuning.probe_max_items_per_sec) {
        LOG(ERROR) << "MOONCAKE_KVCS_PROBE_MIN_ITEMS_PER_SEC="
                   << tuning.probe_min_items_per_sec
                   << " exceeds MOONCAKE_KVCS_PROBE_MAX_ITEMS_PER_SEC="
                   << tuning.probe_max_items_per_sec;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (const auto* operation : {&tuning.read, &tuning.write, &tuning.query}) {
        if (operation->batch_keys == 0 || operation->window == 0 ||
            operation->sdk_workers == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    if (std::max({tuning.read.batch_keys, tuning.write.batch_keys,
                  tuning.query.batch_keys}) > tuning.max_batch_keys) {
        LOG(ERROR) << "MOONCAKE_KVCS_MAX_KEYS_PER_BATCH="
                   << tuning.max_batch_keys
                   << " is smaller than an operation batch size (READ="
                   << tuning.read.batch_keys
                   << ", WRITE=" << tuning.write.batch_keys
                   << ", QUERY=" << tuning.query.batch_keys << ')';
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return tuning;
}

}  // namespace
#endif

tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode> P2PKvcsDriver::Create(
    const P2PKvcsDriverConfig& config) {
#ifdef MOONCAKE_P2P_WITH_KVCS
    if (config.efc_socket.empty() ||
        config.efc_socket.find('\0') != std::string::npos) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto tuning = ReadTuning();
    if (!tuning) return tl::make_unexpected(tuning.error());
    try {
        auto api = std::make_shared<SdkApi>();
        if (!api->Load()) {
            return tl::make_unexpected(ErrorCode::NOT_IMPLEMENTED);
        }
        const auto* version = api->version();
        const auto* revision = api->revision();
        // The borrowed-buffer completion contract was verified for this build.
        if (!version || std::string_view(version) != "1.0.2" || !revision ||
            std::string_view(revision) != "69941ac9") {
            LOG(ERROR) << "P2P KVCS requires SDK 1.0.2 at revision 69941ac9";
            return tl::make_unexpected(ErrorCode::NOT_IMPLEMENTED);
        }
        kvcs_ll_config_t native{};
        native.efc_socket = config.efc_socket.c_str();
        native.max_key_size = kMaxKeySize;
        native.max_value_size = kMaxValueSize;
        native.max_keys_per_batch = tuning->max_batch_keys;
        native.get_workers = tuning->read.sdk_workers;
        native.set_workers = tuning->write.sdk_workers;
        native.simple_workers = 1;
        Client data(api->create(&native), api->destroy);
        if (!data) {
            LOG(ERROR) << "Failed to create P2P KVCS data client for "
                       << config.efc_socket;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        // Query is payload-free. Keep the unused GET/SET rings small (zero
        // worker counts select SDK defaults rather than disabling the rings).
        native.max_keys_per_batch = tuning->query.batch_keys;
        native.max_value_size = 32;
        native.get_workers = 1;
        native.set_workers = 1;
        native.simple_workers = tuning->query.sdk_workers;
        Client probe(api->create(&native), api->destroy);
        if (!probe) {
            LOG(ERROR) << "Failed to create P2P KVCS probe client for "
                       << config.efc_socket;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        return std::unique_ptr<P2PKvcsDriver>(std::make_unique<NativeDriver>(
            api, std::move(data), std::move(probe), config.mountpoint_index,
            *tuning));
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to initialize P2P KVCS driver: " << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
#else
    (void)config;
    return tl::make_unexpected(ErrorCode::NOT_IMPLEMENTED);
#endif
}

}  // namespace mooncake
