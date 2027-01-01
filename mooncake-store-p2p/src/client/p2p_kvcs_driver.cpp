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
#include <mutex>
#include <optional>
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
using DriverOp = P2PKvcsDriver::DriverOp;
using DriverPhase = P2PKvcsDriver::DriverPhase;
using LatencyObserver = P2PKvcsDriver::LatencyObserver;

// Capture the endpoint separately so reporting stays outside the measured work
// and can run after releasing a lock or checking the SDK result.
class LatencySample {
   public:
    LatencySample(LatencyObserver* observer, DriverOp op, DriverPhase phase)
        : observer_(observer),
          op_(op),
          phase_(phase),
          start_(observer ? Clock::now() : Clock::time_point{}) {}

    void stop() {
        if (observer_) elapsed_ = Clock::now() - start_;
    }

    void discard() { observer_ = nullptr; }

    ~LatencySample() {
        if (!observer_) return;
        if (!elapsed_) stop();
        observer_->observe_driver_latency(op_, phase_, *elapsed_);
    }

   private:
    LatencyObserver* observer_;
    DriverOp op_;
    DriverPhase phase_;
    Clock::time_point start_;
    std::optional<Clock::duration> elapsed_;
};

constexpr size_t MAX_VALUE_SIZE = 4 * 1024 * 1024;
constexpr size_t MAX_KEY_SIZE = 256;
constexpr size_t MAX_PARTS = 1U << 20;
constexpr std::string_view PART_SUFFIX = ".part_";
constexpr int MAX_BATCH_KEYS = 64;
constexpr int MAX_WORKERS = 128;
constexpr size_t PUT_IOV_LIMIT = 32;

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
};

// In the pinned SDK, a positive deadline can return from PUT before the ring
// worker has consumed its borrowed DataSpans. Zero passes through to
// IOChannel::ring_submit_and_wait_ and SubRequest::wait_done(0) waits for done.
// Use that completion path for all operations; the application deadline gates
// admission and results, not the lifetime of a submitted operation.
constexpr int64_t WAIT_FOR_COMPLETION = 0;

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
    decltype(&kvcs_ll_batch_get) read_values = nullptr;
    decltype(&kvcs_ll_batch_put) put = nullptr;
    decltype(&kvcs_ll_batch_query) query = nullptr;
    decltype(&kvcs_query_result_free) free_query = nullptr;

    bool load() {
        library.reset(dlopen("libkvcs.so.1", RTLD_NOW | RTLD_LOCAL));
        if (!library) {
            LOG(ERROR) << "Could not load P2P KVCS SDK: " << dlerror();
            return false;
        }
        return bind(version, "kvcs_version") &&
               bind(revision, "kvcs_revision") &&
               bind(create, "kvcs_ll_create") &&
               bind(destroy, "kvcs_ll_client_destroy") &&
               bind(get, "kvcs_ll_batch_get_into") &&
               bind(read_values, "kvcs_ll_batch_get") &&
               bind(put, "kvcs_ll_batch_put") &&
               bind(query, "kvcs_ll_batch_query") &&
               bind(free_query, "kvcs_query_result_free");
    }

    template <typename Fn>
    bool bind(Fn& fn, const char* name) const {
        fn = reinterpret_cast<Fn>(dlsym(library.get(), name));
        if (fn) return true;
        LOG(ERROR) << "P2P KVCS SDK lacks " << name;
        return false;
    }
};

using Client =
    std::unique_ptr<kvcs_ll_client_t, decltype(&kvcs_ll_client_destroy)>;

enum class Operation { GET, PUT };

bool IsPhysicalKey(const std::string& key, size_t max_size = MAX_KEY_SIZE) {
    return !key.empty() && key.size() <= max_size &&
           key.find('\0') == std::string::npos;
}

uint64_t PartCount(const P2PKvcsIo& io) {
    return 1 + (io.object_size - 1) / io.chunk_size;
}

ErrorCode Validate(const P2PKvcsIo& io, Operation operation) {
    if (io.object_size == 0 || io.chunk_size == 0 ||
        io.chunk_size > io.object_size || io.chunk_size > MAX_VALUE_SIZE ||
        PartCount(io) > MAX_PARTS) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto parts = PartCount(io);
    const auto suffix_size =
        parts == 1 ? 0 : PART_SUFFIX.size() + std::to_string(parts - 1).size();
    if (!IsPhysicalKey(io.root_key, MAX_KEY_SIZE - suffix_size)) {
        return ErrorCode::INVALID_KEY;
    }

    uint64_t remaining = io.object_size;
    for (const auto& slice : io.slices) {
        if (slice.size != 0 && slice.ptr == nullptr) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (operation == Operation::GET && slice.size >= remaining) {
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

    void skip_empty() {
        while (!slices.empty() && offset == slices.front().size) {
            slices = slices.subspan(1);
            offset = 0;
        }
    }

    void* contiguous(size_t size) const {
        const auto& slice = slices.front();
        return size <= slice.size - offset
                   ? static_cast<std::byte*>(slice.ptr) + offset
                   : nullptr;
    }

    template <typename Visit>
    void consume(size_t size, Visit visit) {
        while (size != 0) {
            skip_empty();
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
    std::array<Part, MAX_BATCH_KEYS> parts{};
    int count = 0;

    std::span<Part> items() {
        return {parts.data(), static_cast<size_t>(count)};
    }
};

struct PartStream {
    size_t object = 0;
    uint64_t index = 0;
    SliceCursor cursor{};

    Batch next(std::span<const P2PKvcsIo> requests,
               std::span<const ErrorCode> results, int cap) {
        Batch batch;
        while (object < requests.size() && batch.count < cap) {
            const auto& io = requests[object];
            if (index == 0) {
                if (results[object] != ErrorCode::OK) {
                    ++object;
                    continue;
                }
                cursor = {io.slices};
            }
            const auto size = static_cast<size_t>(std::min(
                io.chunk_size, io.object_size - index * io.chunk_size));
            cursor.skip_empty();
            batch.parts[batch.count++] = {object, index, size, cursor};
            cursor.consume(size, [](void*, size_t) {});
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
template <typename Result>
class BatchExecutor {
   public:
    BatchExecutor(int limit, DriverOp op, LatencyObserver* latency)
        : limit_(limit), op_(op), latency_(latency) {
        workers_.reserve(limit);
        for (int i = 0; i < limit; ++i) {
            workers_.emplace_back(
                [this](std::stop_token stop) { work_(stop); });
        }
    }

    size_t size() const { return limit_; }

    template <typename Execute>
    std::future<Result> submit(Deadline deadline, Execute execute) {
        LatencySample slot_wait(latency_, op_, DriverPhase::SLOT_WAIT);
        std::unique_lock lock(mutex_);
        const bool admitted = room_.wait_until(lock, deadline, [this] {
            return in_flight_ < limit_;
        }) && Clock::now() < deadline;
        slot_wait.stop();
        if (!admitted) return {};
        std::packaged_task<Result()> task(std::move(execute));
        auto future = task.get_future();
        queue_.push(
            {std::move(task), latency_ ? Clock::now() : Clock::time_point{}});
        ++in_flight_;
        ready_.notify_one();
        return future;
    }

   private:
    struct QueuedBatch {
        std::packaged_task<Result()> task;
        Clock::time_point enqueued;
    };

    void work_(std::stop_token stop) {
        for (;;) {
            QueuedBatch batch;
            Clock::duration fifo_wait{};
            {
                std::unique_lock lock(mutex_);
                if (!ready_.wait(lock, stop,
                                 [this] { return !queue_.empty(); })) {
                    return;
                }
                batch = std::move(queue_.front());
                queue_.pop();
                if (latency_) fifo_wait = Clock::now() - batch.enqueued;
            }
            if (latency_) {
                latency_->observe_driver_latency(op_, DriverPhase::FIFO_WAIT,
                                                 fifo_wait);
            }
            batch.task();
            {
                std::lock_guard lock(mutex_);
                --in_flight_;
            }
            // A waiter whose deadline just expired cannot take this slot.
            room_.notify_all();
        }
    }

    const int limit_;
    const DriverOp op_;
    LatencyObserver* const latency_;  // Owned by NativeDriver.
    // Protects queue_ and in_flight_. jthreads stop/join before these die.
    std::mutex mutex_;
    std::condition_variable room_;
    std::condition_variable_any ready_;
    std::queue<QueuedBatch> queue_;
    int in_flight_ = 0;
    std::vector<std::jthread> workers_;
};

// std::future from a packaged task does not join in its destructor. Drain on
// all exits so no worker can outlive the caller's inputs or destination slices.
template <typename Result>
struct PendingBatches {
    explicit PendingBatches(size_t size) : futures(size) {}

    std::vector<std::future<Result>> futures;

    ~PendingBatches() {
        for (auto& future : futures) {
            if (future.valid()) future.wait();
        }
    }
};

using Scratch = std::unique_ptr<std::byte[]>;

void CopyPart(Part part, std::byte* buffer, bool scatter) {
    part.cursor.consume(part.size, [&](void* data, size_t size) {
        if (scatter) {
            std::memcpy(data, buffer, size);
        } else {
            std::memcpy(buffer, data, size);
        }
        buffer += size;
    });
}

struct PutPayload {
    std::array<const void*, PUT_IOV_LIMIT> pointers;
    std::array<size_t, PUT_IOV_LIMIT> lengths;
    Scratch scratch;
    int count = 0;

    void fill(Part part) {
        auto cursor = part.cursor;
        size_t remaining = part.size;
        while (remaining != 0 && count < static_cast<int>(PUT_IOV_LIMIT)) {
            cursor.skip_empty();
            const auto size =
                std::min(remaining, cursor.slices.front().size - cursor.offset);
            pointers[count] = cursor.contiguous(size);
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
    std::array<kvcs_query_result_t, MAX_BATCH_KEYS> items{};
    int count;

    ~QueryResults() { api.free_query(items.data(), count); }
};

class NativeDriver final : public P2PKvcsDriver {
   public:
    NativeDriver(const std::shared_ptr<SdkApi>& api, Client data, Client query,
                 uint32_t mountpoint_index, const KvcsTuning& tuning,
                 std::shared_ptr<LatencyObserver> latency)
        : api_(api),
          data_(std::move(data)),
          query_(std::move(query)),
          opts_{.mountpoint_index = mountpoint_index},
          tuning_(tuning),
          latency_(std::move(latency)),
          reads_(tuning.read.window, DriverOp::GET, latency_.get()),
          writes_(tuning.write.window, DriverOp::PUT, latency_.get()),
          queries_(tuning.query.window, DriverOp::QUERY, latency_.get()) {}

    std::vector<ErrorCode> get(const std::vector<P2PKvcsIo>& requests,
                               Deadline deadline) override {
        return run_(requests, deadline, Operation::GET, reads_,
                    tuning_.read.batch_keys);
    }

    std::vector<ErrorCode> put(const std::vector<P2PKvcsIo>& requests,
                               Deadline deadline) override {
        return run_(requests, deadline, Operation::PUT, writes_,
                    tuning_.write.batch_keys);
    }

    std::vector<ErrorCode> query(const std::vector<std::string>& keys,
                                 Deadline deadline) override {
        return run_keys_(
            keys, deadline, DriverOp::QUERY, queries_, tuning_.query.batch_keys,
            [&](Batch& batch) { query_keys_(batch, keys, deadline); });
    }

    std::vector<ErrorCode> read_values(const std::vector<std::string>& keys,
                                       Deadline deadline,
                                       const ValueSink& sink) override {
        return run_keys_(
            keys, deadline, DriverOp::GET, reads_, tuning_.read.batch_keys,
            [&](Batch& batch) { read_keys_(batch, keys, deadline, sink); });
    }

   private:
    template <typename ProcessKeys>
    std::vector<ErrorCode> run_keys_(const std::vector<std::string>& keys,
                                     Deadline deadline, DriverOp op,
                                     BatchExecutor<Batch>& executor, int cap,
                                     ProcessKeys process) {
        std::vector<ErrorCode> results(keys.size(), ErrorCode::RPC_FAIL);
        if (keys.empty() || admission_error_(deadline) != ErrorCode::OK) {
            return results;
        }
        try {
            const auto collect = [&results](
                                     std::future<Batch>& future,
                                     LatencySample* reuse_wait = nullptr) {
                if (!future.valid()) return;
                auto batch = future.get();
                if (reuse_wait) reuse_wait->stop();
                for (const auto& part : batch.items()) {
                    results[part.object] = part.result;
                }
            };
            PendingBatches<Batch> pending(executor.size());
            size_t slot = 0;
            size_t next = 0;
            while (next < keys.size() &&
                   admission_error_(deadline) == ErrorCode::OK) {
                auto& future = pending.futures[slot];
                LatencySample reuse_wait(
                    future.valid() ? latency_.get() : nullptr, op,
                    DriverPhase::SLOT_REUSE_WAIT);
                collect(future, &reuse_wait);
                if (admission_error_(deadline) != ErrorCode::OK) break;
                Batch batch;
                while (next < keys.size() && batch.count < cap &&
                       Clock::now() < deadline) {
                    if (IsPhysicalKey(keys[next])) {
                        batch.parts[batch.count++].object = next;
                    }
                    ++next;
                }
                if (batch.count == 0) {
                    // An invalid-only tail does not reuse the slot.
                    if (next == keys.size()) reuse_wait.discard();
                    break;
                }
                future = executor.submit(deadline, [&process, batch]() mutable {
                    process(batch);
                    return batch;
                });
                if (!future.valid()) break;
                slot = (slot + 1) % pending.futures.size();
            }
            for (auto& future : pending.futures) collect(future);
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "P2P KVCS key batch failed: " << e.what();
            std::fill(results.begin(), results.end(), ErrorCode::RPC_FAIL);
        }
        return results;
    }

    ErrorCode admission_error_(Deadline deadline) const {
        if (!is_accepting_()) return ErrorCode::SHUTTING_DOWN;
        return Clock::now() >= deadline ? ErrorCode::RPC_FAIL : ErrorCode::OK;
    }

    static void collect_(std::future<Batch>& future,
                         std::span<ErrorCode> results,
                         LatencySample* reuse_wait = nullptr) {
        if (!future.valid()) return;
        auto batch = future.get();
        if (reuse_wait) reuse_wait->stop();
        for (const auto& part : batch.items()) {
            auto& result = results[part.object];
            // One missing or existing part must not mask an uncertain part.
            if (result == ErrorCode::OK ||
                ((result == ErrorCode::OBJECT_NOT_FOUND ||
                  result == ErrorCode::OBJECT_ALREADY_EXISTS) &&
                 part.result != ErrorCode::OK) ||
                (result == ErrorCode::RPC_FAIL &&
                 (part.result == ErrorCode::OPERATION_TIMEOUT ||
                  part.result == ErrorCode::TRANSFER_FAIL))) {
                result = part.result;
            }
        }
    }

    std::vector<ErrorCode> run_(const std::vector<P2PKvcsIo>& requests,
                                Deadline deadline, Operation operation,
                                BatchExecutor<Batch>& executor, int cap) {
        const auto admission = admission_error_(deadline);
        std::vector<ErrorCode> results(
            requests.size(),
            admission == ErrorCode::OK ? ErrorCode::RPC_FAIL : admission);
        if (requests.empty() || admission != ErrorCode::OK) return results;
        try {
            for (size_t i = 0; i < requests.size() && Clock::now() < deadline;
                 ++i) {
                results[i] = Validate(requests[i], operation);
            }
            PendingBatches<Batch> pending(executor.size());
            size_t slot = 0;
            PartStream stream;
            size_t unsent = 0;
            const auto op =
                operation == Operation::GET ? DriverOp::GET : DriverOp::PUT;
            while (is_accepting_() && Clock::now() < deadline) {
                auto& future = pending.futures[slot];
                // This loop also collects a batch after the stream is spent.
                LatencySample reuse_wait(
                    stream.object < requests.size() && future.valid()
                        ? latency_.get()
                        : nullptr,
                    op, DriverPhase::SLOT_REUSE_WAIT);
                collect_(future, results, &reuse_wait);
                if (!is_accepting_() || Clock::now() >= deadline) break;
                auto batch = stream.next(requests, results, cap);
                if (batch.count == 0) {
                    reuse_wait.discard();
                    unsent = requests.size();
                    break;
                }
                unsent = batch.parts.front().object;
                future = executor.submit(
                    deadline,
                    [this, &requests, batch, operation, deadline]() mutable {
                        process_(batch, requests, operation, deadline);
                        return batch;
                    });
                if (!future.valid()) break;
                unsent = stream.object;
                slot = (slot + 1) % pending.futures.size();
            }
            for (size_t i = 0; i < pending.futures.size(); ++i) {
                collect_(pending.futures[(slot + i) % pending.futures.size()],
                         results);
            }
            const auto rejection = is_accepting_() ? ErrorCode::RPC_FAIL
                                                   : ErrorCode::SHUTTING_DOWN;
            for (size_t i = unsent; i < requests.size(); ++i) {
                if (results[i] == ErrorCode::OK ||
                    results[i] == ErrorCode::OBJECT_NOT_FOUND ||
                    results[i] == ErrorCode::OBJECT_ALREADY_EXISTS) {
                    results[i] = rejection;
                }
            }
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100) << "P2P KVCS batch failed: " << e.what();
            std::fill(results.begin(), results.end(),
                      ErrorCode::INTERNAL_ERROR);
        }
        return results;
    }

    static void set_batch_result_(Batch& batch, ErrorCode result) {
        for (auto& part : batch.items()) part.result = result;
    }

    bool can_enter_sdk_(Batch& batch, Deadline deadline) const {
        const auto admission = admission_error_(deadline);
        if (admission == ErrorCode::OK) return true;
        set_batch_result_(batch, admission);
        return false;
    }

    void process_(Batch& batch, const std::vector<P2PKvcsIo>& requests,
                  Operation operation, Deadline deadline) {
        if (!can_enter_sdk_(batch, deadline)) return;
        std::array<std::string, MAX_BATCH_KEYS> part_keys;
        std::array<const char*, MAX_BATCH_KEYS> keys;
        for (int i = 0; i < batch.count; ++i) {
            const auto& part = batch.parts[i];
            const auto& io = requests[part.object];
            if (io.object_size == io.chunk_size) {
                keys[i] = io.root_key.c_str();
            } else {
                part_keys[i] = io.root_key;
                part_keys[i]
                    .append(PART_SUFFIX)
                    .append(std::to_string(part.index));
                keys[i] = part_keys[i].c_str();
            }
        }
        switch (operation) {
            case Operation::GET:
                read_batch_(batch, keys.data(), deadline);
                break;
            case Operation::PUT:
                write_batch_(batch, keys.data(), deadline);
                break;
        }
    }

    static void log_sdk_failure_(const char* op, int code, int count) {
        LOG_EVERY_N(WARNING, 100)
            << "P2P KVCS SDK " << op << " failed: code=" << code
            << ", batch_keys=" << count;
    }

    static ErrorCode read_item_error_(int status) {
        switch (status) {
            case -ENOENT:
                return ErrorCode::OBJECT_NOT_FOUND;
            case -ETIMEDOUT:
                return ErrorCode::OPERATION_TIMEOUT;
            case -EIO:
                return ErrorCode::TRANSFER_FAIL;
            case -ENODEV:
            case -EAGAIN:
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            default:
                return ErrorCode::RPC_FAIL;
        }
    }

    void read_batch_(Batch& batch, const char* const* keys, Deadline deadline) {
        std::array<kvcs_ll_get_item_t, MAX_BATCH_KEYS> items;
        std::array<void*, MAX_BATCH_KEYS> buffers;
        std::array<size_t, MAX_BATCH_KEYS> caps;
        std::array<int, MAX_BATCH_KEYS> statuses;
        std::array<size_t, MAX_BATCH_KEYS> lengths{};
        std::array<Scratch, MAX_BATCH_KEYS> scratch;
        statuses.fill(-EIO);
        for (int i = 0; i < batch.count; ++i) {
            const auto& part = batch.parts[i];
            items[i] = {.key = keys[i]};
            caps[i] = part.size;
            buffers[i] = part.cursor.contiguous(part.size);
            if (!buffers[i]) {
                scratch[i] =
                    std::make_unique_for_overwrite<std::byte[]>(part.size);
                buffers[i] = scratch[i].get();
            }
        }
        if (!can_enter_sdk_(batch, deadline)) return;
        LatencySample sdk_call(latency_.get(), DriverOp::GET,
                               DriverPhase::SDK_CALL);
        const auto rc = api_->get(data_.get(), items.data(), batch.count,
                                  buffers.data(), caps.data(), statuses.data(),
                                  lengths.data(), WAIT_FOR_COMPLETION, &opts_);
        sdk_call.stop();
        if (rc != 0) {
            log_sdk_failure_("GET", rc, batch.count);
            if (rc == -ETIMEDOUT)
                set_batch_result_(batch, ErrorCode::OPERATION_TIMEOUT);
            return;
        }
        for (int i = 0; i < batch.count; ++i) {
            auto& part = batch.parts[i];
            const auto status = statuses[i];
            if (status < 0 && status != -ENOENT) {
                log_sdk_failure_("GET item", status, batch.count);
            }
            if (status == -ETIMEDOUT) {
                part.result = ErrorCode::OPERATION_TIMEOUT;
            } else if (Clock::now() >= deadline) {
                continue;
            } else if (status == 0 || status == -ENOENT) {
                part.result = ErrorCode::OBJECT_NOT_FOUND;
            } else if (status == static_cast<int>(part.size) &&
                       lengths[i] == part.size) {
                if (scratch[i]) CopyPart(part, scratch[i].get(), true);
                if (Clock::now() < deadline) part.result = ErrorCode::OK;
            } else if (status == -ENOSPC || status > 0) {
                part.result = ErrorCode::INVALID_READ;
            } else if (status < 0) {
                part.result = read_item_error_(status);
            }
        }
    }

    void write_batch_(Batch& batch, const char* const* keys,
                      Deadline deadline) {
        std::array<PutPayload, MAX_BATCH_KEYS> payloads;
        std::array<kvcs_ll_put_item_t, MAX_BATCH_KEYS> items;
        std::array<kvcs_put_result_t, MAX_BATCH_KEYS> results;
        for (int i = 0; i < batch.count; ++i) {
            auto& payload = payloads[i];
            payload.fill(batch.parts[i]);
            items[i] = {.key = keys[i],
                        .value_segs = payload.pointers.data(),
                        .seg_lens = payload.lengths.data(),
                        .seg_count = payload.count};
            results[i].status = -EIO;
        }
        if (!can_enter_sdk_(batch, deadline)) return;
        LatencySample sdk_call(latency_.get(), DriverOp::PUT,
                               DriverPhase::SDK_CALL);
        const auto rc =
            api_->put(data_.get(), items.data(), batch.count, results.data(),
                      batch.count, WAIT_FOR_COMPLETION, &opts_);
        sdk_call.stop();
        if (rc != 0) {
            log_sdk_failure_("PUT", rc, batch.count);
            if (rc == -ETIMEDOUT)
                set_batch_result_(batch, ErrorCode::TRANSFER_FAIL);
            return;
        }
        const bool in_time = Clock::now() < deadline;
        for (int i = 0; i < batch.count; ++i) {
            const auto status = results[i].status;
            if (status != 0 && status != -EEXIST) {
                log_sdk_failure_("PUT item", status, batch.count);
            }
            if (status == -ETIMEDOUT) {
                batch.parts[i].result = ErrorCode::TRANSFER_FAIL;
            } else if (!in_time) {
                continue;
            } else if (results[i].status == 0) {
                batch.parts[i].result = ErrorCode::OK;
            } else if (results[i].status == -EEXIST) {
                batch.parts[i].result = ErrorCode::OBJECT_ALREADY_EXISTS;
            }
        }
    }

    void read_keys_(Batch& batch, const std::vector<std::string>& keys,
                    Deadline deadline, const ValueSink& sink) {
        std::array<kvcs_ll_get_item_t, MAX_BATCH_KEYS> items;
        for (int i = 0; i < batch.count; ++i) {
            items[i] = {.key = keys[batch.parts[i].object].c_str()};
        }
        struct Context {
            Batch& batch;
            Deadline deadline;
            const ValueSink& sink;
            std::array<bool, MAX_BATCH_KEYS> received{};
            bool bad_count = false;
        } context{batch, deadline, sink};
        const auto consume = [](int count, const void* const* data,
                                const size_t* lengths, const int* statuses,
                                void* opaque) noexcept {
            auto& ctx = *static_cast<Context*>(opaque);
            if (count != ctx.batch.count) {
                ctx.bad_count = true;
                return;
            }
            for (int i = 0; i < count; ++i) {
                const int status = statuses[i];
                if (status == 0 || ctx.received[i]) continue;
                auto& part = ctx.batch.parts[i];
                if (status < 0 && status != -ENOENT)
                    log_sdk_failure_("GET item", status, count);
                if (status == -ETIMEDOUT) {
                    part.result = ErrorCode::OPERATION_TIMEOUT;
                } else if (Clock::now() >= ctx.deadline) {
                    continue;
                } else if (status < 0) {
                    part.result = read_item_error_(status);
                } else {
                    ctx.received[i] = true;
                    if (!data[i] || lengths[i] > MAX_VALUE_SIZE ||
                        lengths[i] != static_cast<size_t>(status)) {
                        part.result = ErrorCode::INVALID_READ;
                        continue;
                    }
                    try {
                        part.result =
                            ctx.sink(part.object,
                                     {static_cast<const std::byte*>(data[i]),
                                      lengths[i]});
                    } catch (...) {
                        part.result = ErrorCode::INTERNAL_ERROR;
                    }
                }
            }
        };
        if (!can_enter_sdk_(batch, deadline)) return;
        LatencySample sdk_call(latency_.get(), DriverOp::GET,
                               DriverPhase::SDK_CALL);
        const auto rc =
            api_->read_values(data_.get(), items.data(), batch.count, consume,
                              &context, WAIT_FOR_COMPLETION, &opts_);
        sdk_call.stop();
        if (rc != 0) log_sdk_failure_("GET", rc, batch.count);
        if (rc == -ETIMEDOUT) {
            set_batch_result_(batch, ErrorCode::OPERATION_TIMEOUT);
        } else if (rc != 0 || context.bad_count) {
            set_batch_result_(batch, ErrorCode::RPC_FAIL);
        } else if (Clock::now() >= deadline) {
            set_batch_result_(batch, ErrorCode::OPERATION_TIMEOUT);
        }
    }

    void query_keys_(Batch& batch, const std::vector<std::string>& keys,
                     Deadline deadline) {
        std::array<const char*, MAX_BATCH_KEYS> physical_keys;
        for (int i = 0; i < batch.count; ++i) {
            physical_keys[i] = keys[batch.parts[i].object].c_str();
        }
        if (!can_enter_sdk_(batch, deadline)) return;
        QueryResults results{.api = *api_, .count = batch.count};
        LatencySample sdk_call(latency_.get(), DriverOp::QUERY,
                               DriverPhase::SDK_CALL);
        const auto rc = api_->query(query_.get(), physical_keys.data(),
                                    batch.count, results.items.data(),
                                    batch.count, WAIT_FOR_COMPLETION, &opts_);
        sdk_call.stop();
        if (rc != batch.count) log_sdk_failure_("Query", rc, batch.count);
        if (rc == -ETIMEDOUT) {
            set_batch_result_(batch, ErrorCode::OPERATION_TIMEOUT);
            return;
        }
        // A partial response cannot establish correspondence with input keys.
        if (rc != batch.count || Clock::now() >= deadline) return;
        std::string_view first_failure;
        bool failed = false;
        for (int i = 0; i < batch.count; ++i) {
            const auto& row = results.items[i];
            const std::string_view status(
                row.status, strnlen(row.status, sizeof(row.status)));
            if (status == "ok") {
                batch.parts[i].result = ErrorCode::OK;
            } else if (status == "not_found") {
                batch.parts[i].result = ErrorCode::OBJECT_NOT_FOUND;
            } else {
                if (status == "invalid_argument") {
                    batch.parts[i].result = ErrorCode::INVALID_KEY;
                }
                if (!failed) first_failure = status;
                failed = true;
            }
        }
        if (failed) {
            LOG_EVERY_N(WARNING, 100)
                << "P2P KVCS SDK Query item failed: status=" << first_failure
                << ", batch_keys=" << batch.count;
        }
    }

    // Workers and SDK clients must be destroyed before the library is closed.
    const std::shared_ptr<SdkApi> api_;
    Client data_;
    Client query_;
    const kvcs_ll_batch_opts_t opts_;
    const KvcsTuning tuning_;
    // Executors borrow the observer and join their workers before it is freed.
    const std::shared_ptr<LatencyObserver> latency_;
    BatchExecutor<Batch> reads_;
    BatchExecutor<Batch> writes_;
    BatchExecutor<Batch> queries_;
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
            Setting("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", 64, MAX_BATCH_KEYS),
        .read = {Setting("MOONCAKE_KVCS_READ_KEYS_PER_BATCH", 1,
                         MAX_BATCH_KEYS),
                 Setting("MOONCAKE_KVCS_IO_WORKERS", 128, MAX_WORKERS),
                 Setting("MOONCAKE_KVCS_GET_WORKERS", 64, MAX_WORKERS)},
        .write = {Setting("MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH", 16,
                          MAX_BATCH_KEYS),
                  Setting("MOONCAKE_KVCS_WRITE_WORKERS", 4, MAX_WORKERS),
                  Setting("MOONCAKE_KVCS_SET_WORKERS", 4, MAX_WORKERS)},
        .query = {Setting("MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH", 50,
                          MAX_BATCH_KEYS),
                  Setting("MOONCAKE_KVCS_QUERY_WORKERS", 128, MAX_WORKERS),
                  Setting("MOONCAKE_KVCS_SIMPLE_WORKERS", 32, MAX_WORKERS)},
    };
    if (tuning.max_batch_keys == 0) {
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

tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode> P2PKvcsDriver::create(
    const P2PKvcsDriverConfig& config,
    std::shared_ptr<LatencyObserver> latency) {
#ifdef MOONCAKE_P2P_WITH_KVCS
    if (config.efc_socket.empty() ||
        config.efc_socket.find('\0') != std::string::npos) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto tuning = ReadTuning();
    if (!tuning) return tl::make_unexpected(tuning.error());
    try {
        auto api = std::make_shared<SdkApi>();
        if (!api->load()) {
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
        native.max_key_size = MAX_KEY_SIZE;
        native.max_value_size = MAX_VALUE_SIZE;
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
        Client query(api->create(&native), api->destroy);
        if (!query) {
            LOG(ERROR) << "Failed to create P2P KVCS query client for "
                       << config.efc_socket;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        return std::unique_ptr<P2PKvcsDriver>(std::make_unique<NativeDriver>(
            api, std::move(data), std::move(query), config.mountpoint_index,
            *tuning, std::move(latency)));
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to initialize P2P KVCS driver: " << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
#else
    (void)config;
    (void)latency;
    return tl::make_unexpected(ErrorCode::NOT_IMPLEMENTED);
#endif
}

}  // namespace mooncake
