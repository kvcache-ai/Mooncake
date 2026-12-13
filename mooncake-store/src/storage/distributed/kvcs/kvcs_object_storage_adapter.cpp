#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <future>
#include <thread>
#include <iterator>
#include <limits>
#include <list>
#include <mutex>
#include <optional>
#include <set>
#include <string_view>
#include <utility>
#include <unordered_map>

#include "batch_read_fanout.h"
#include "hybrid_metric.h"
#include "integer_parser.h"
#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_efc_topology.h"
#include "tenant_id.h"
#include "thread_pool.h"

namespace mooncake {
namespace {

constexpr std::string_view kHealthProbeKey =
    "mc1:6d6f6f6e63616b65.6b7663732d6865616c74682d70726f6265";
const std::vector<double> kLatencyBucketsUs = {
    50,     100,     200,     500,     1000,     2000,
    5000,   10000,   20000,   50000,   100000,   200000,
    500000, 1000000, 2000000, 5000000, 10000000, 30000000};

// Ring Get workers for a kvcachestore target. The SDK defaults this to 4;
// Mooncake's low-level config pinned it to 1 to bound ring resources for a
// 4 MiB value limit. A kvcachestore Get is ~1 ms, so one worker serialises
// concurrent reads; 4 workers restore the SDK default and stay overridable
// through MOONCAKE_KVCS_GET_WORKERS.
constexpr int kKvcachestoreRingGetWorkers = 32;

template <typename T>
std::vector<tl::expected<T, ErrorCode>> Errors(size_t count, ErrorCode error) {
    std::vector<tl::expected<T, ErrorCode>> results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i)
        results.emplace_back(tl::make_unexpected(error));
    return results;
}

ObjectStorageIoResults IoErrors(size_t count, ErrorCode error) {
    return Errors<void>(count, error);
}

uint64_t ElapsedUs(std::chrono::steady_clock::time_point start) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start)
            .count());
}

uint64_t StableHash64(std::string_view value) {
    uint64_t hash = 14695981039346656037ULL;
    for (const unsigned char byte : value) {
        hash ^= byte;
        hash *= 1099511628211ULL;
    }
    return hash;
}

std::string_view BatchResultLabel(size_t succeeded, size_t total) {
    if (succeeded == total) return "ok";
    if (succeeded == 0) return "error";
    return "partial";
}

std::string EscapeLabel(std::string_view value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (const char c : value) {
        if (c == '\\' || c == '"' || c == '\n') escaped.push_back('\\');
        escaped.push_back(c);
    }
    return escaped;
}

void LogKvcsIoError(std::string_view operation, std::string_view target,
                    uint32_t mountpoint_index, ErrorCode error) {
    LOG(WARNING) << "KVCS " << operation << " failed, target=" << target
                 << ", mountpoint_index=" << mountpoint_index
                 << ", error=" << toString(error);
}

bool ShouldTryNextTarget(ErrorCode error) {
    return error == ErrorCode::OBJECT_NOT_FOUND ||
           error == ErrorCode::KVCS_INCOMPLETE || IsKvcsTransientError(error);
}

tl::expected<std::vector<Slice>, ErrorCode> BuildDestinationSlices(
    const ObjectStorageGetRequest& request) {
    if (request.logical_key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    size_t capacity = 0;
    for (const auto& slice : request.slices) {
        if ((slice.ptr == nullptr && slice.size != 0) ||
            slice.size > std::numeric_limits<size_t>::max() - capacity) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        capacity += slice.size;
    }
    if (!request.prepare && capacity < request.expected_size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (request.expected_size == 0) return request.slices;

    std::vector<Slice> result;
    result.reserve(request.slices.size());
    size_t remaining = request.expected_size;
    for (const auto& slice : request.slices) {
        if (remaining == 0) break;
        const size_t length = std::min(remaining, slice.size);
        if (length != 0) result.push_back({slice.ptr, length});
        remaining -= length;
    }
    return result;
}

ObjectStorageBufferFactory BuildBufferFactory(
    const ObjectStorageGetRequest& request, const std::vector<Slice>& slices) {
    if (request.expected_size == 0) return request.prepare;
    return
        [expected = request.expected_size, prepare = request.prepare,
         slices](size_t size) -> tl::expected<std::vector<Slice>, ErrorCode> {
            if (size != expected)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            return prepare
                       ? prepare(size)
                       : tl::expected<std::vector<Slice>, ErrorCode>(slices);
        };
}

tl::expected<uint64_t, ErrorCode> PoolSetting(const char* name,
                                              uint64_t fallback,
                                              bool allow_zero) {
    const char* value = std::getenv(name);
    if (!value) return fallback;
    const std::string_view text(value);
    if (text.empty() || !std::all_of(text.begin(), text.end(), [](char c) {
            return c >= '0' && c <= '9';
        }))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    auto parsed = TryParseInteger<uint64_t>(text);
    if (!parsed || (!allow_zero && *parsed == 0))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    return *parsed;
}

bool ReadDestinationFits(std::span<const Slice> slices, size_t size,
                         bool exact) {
    size_t capacity = 0;
    for (const auto& slice : slices) {
        if ((!slice.ptr && slice.size) ||
            slice.size > std::numeric_limits<size_t>::max() - capacity)
            return false;
        capacity += slice.size;
    }
    return exact ? capacity == size : capacity >= size;
}

}  // namespace

struct KvcsObjectStorageAdapter::Impl {
    using Clock = std::chrono::steady_clock;
    static constexpr size_t kDefaultBufferCapacity = 10737418240;

    // Counts allocation requests, not allocator overhead or resident bytes.
    struct MemoryStats {
        std::atomic<size_t> live{0};
        std::atomic<size_t> peak{0};
        void Add(size_t bytes) {
            const size_t current =
                live.fetch_add(bytes, std::memory_order_relaxed) + bytes;
            size_t previous = peak.load(std::memory_order_relaxed);
            while (previous < current &&
                   !peak.compare_exchange_weak(previous, current,
                                               std::memory_order_relaxed)) {
            }
        }
        void Remove(size_t bytes) {
            live.fetch_sub(bytes, std::memory_order_relaxed);
        }
    };
    template <typename T>
    struct Allocator {
        using value_type = T;
        std::shared_ptr<MemoryStats> stats;
        explicit Allocator(std::shared_ptr<MemoryStats> account)
            : stats(std::move(account)) {}
        Allocator(const Allocator&) = default;
        Allocator& operator=(const Allocator&) = default;
        template <typename U>
        Allocator(const Allocator<U>& other) : stats(other.stats) {}
        T* allocate(size_t count) {
            T* memory = std::allocator<T>{}.allocate(count);
            stats->Add(count * sizeof(T));
            return memory;
        }
        void deallocate(T* memory, size_t count) {
            std::allocator<T>{}.deallocate(memory, count);
            stats->Remove(count * sizeof(T));
        }
        template <typename U>
        bool operator==(const Allocator<U>& other) const {
            return stats == other.stats;
        }
    };
    struct TrackedBytes {
        std::shared_ptr<MemoryStats> stats;
        size_t bytes = 0;
        explicit TrackedBytes(std::shared_ptr<MemoryStats> account)
            : stats(std::move(account)) {}
        ~TrackedBytes() { stats->Remove(bytes); }
        void Set(size_t amount) {
            if (amount >= bytes)
                stats->Add(amount - bytes);
            else
                stats->Remove(bytes - amount);
            bytes = amount;
        }
    };
    static size_t StringBytes(const std::string& text) {
        const auto data = reinterpret_cast<uintptr_t>(text.data());
        const auto object = reinterpret_cast<uintptr_t>(&text);
        return data >= object && data < object + sizeof(text)
                   ? 0
                   : text.capacity() + 1;
    }
    static size_t ManifestBytes(const KvcsManifest& manifest) {
        return StringBytes(manifest.logical_key) +
               manifest.shards.capacity() * sizeof(KvcsShardLocation);
    }
    template <typename T, typename... Args>
    std::shared_ptr<T> Make(Args&&... args) {
        return std::allocate_shared<T>(Allocator<T>(metadata),
                                       std::forward<Args>(args)...);
    }
    struct Waiter {
        std::mutex mutex;
        std::condition_variable cv;
        std::deque<size_t, Allocator<size_t>> ready;
        explicit Waiter(std::shared_ptr<MemoryStats> stats)
            : ready(Allocator<size_t>(std::move(stats))) {}
        void Notify(size_t index) {
            std::lock_guard lock(mutex);
            const bool wake = ready.empty();
            ready.push_back(index);
            if (wake) cv.notify_one();
        }
        std::vector<size_t, Allocator<size_t>> Wait(
            Clock::time_point deadline) {
            std::unique_lock lock(mutex);
            cv.wait_until(lock, deadline, [&] { return !ready.empty(); });
            std::vector<size_t, Allocator<size_t>> completed(
                ready.begin(), ready.end(), ready.get_allocator());
            ready.clear();
            return completed;
        }
    };
    struct Subscriber {
        std::weak_ptr<Waiter> waiter;
        size_t index;
    };
    using Subscribers = std::vector<Subscriber, Allocator<Subscriber>>;
    static void Notify(Subscribers& subscribers) {
        for (const auto& subscriber : subscribers)
            if (auto waiter = subscriber.waiter.lock())
                waiter->Notify(subscriber.index);
        subscribers.clear();
    }

    struct Coordinators {
        std::mutex mutex;
        std::vector<std::future<void>> tasks;

        template <typename F>
        void Submit(F&& work) {
            std::lock_guard lock(mutex);
            std::erase_if(tasks, [](const auto& task) {
                return task.wait_for(std::chrono::seconds(0)) ==
                       std::future_status::ready;
            });
            // Allocate the slot first; a started task must stay tracked.
            tasks.emplace_back();
            try {
                tasks.back() =
                    std::async(std::launch::async, std::forward<F>(work));
            } catch (...) {
                tasks.pop_back();
                throw;
            }
        }

        void Drain() {
            std::vector<std::future<void>> pending;
            {
                std::lock_guard lock(mutex);
                pending.swap(tasks);
            }
            for (auto& task : pending) task.wait();
        }
    };

    struct Budget {
        size_t capacity = kDefaultBufferCapacity;
        std::atomic<size_t> live{0};
        std::atomic<size_t> peak{0};
        void Reserve(size_t size) {
            const size_t current =
                live.fetch_add(size, std::memory_order_relaxed) + size;
            size_t previous = peak.load(std::memory_order_relaxed);
            while (previous < current &&
                   !peak.compare_exchange_weak(previous, current,
                                               std::memory_order_relaxed)) {
            }
        }
    };
    struct Buffer {
        std::shared_ptr<Budget> budget;
        size_t size;
        std::unique_ptr<char[]> bytes;
        Buffer(std::shared_ptr<Budget> account, size_t length)
            : budget(std::move(account)),
              size(length),
              bytes(new char[length]) {}
        ~Buffer() {
            bytes.reset();
            budget->live.fetch_sub(size, std::memory_order_relaxed);
        }
    };
    struct Query {
        ObjectStorageQueryMode mode;
        bool done = false;
        tl::expected<KvcsManifest, ErrorCode> result =
            tl::unexpected(ErrorCode::INTERNAL_ERROR);
        Clock::time_point expires{};
        Subscribers subscribers;
        TrackedBytes manifest_bytes;
        Query(ObjectStorageQueryMode kind, std::shared_ptr<MemoryStats> stats)
            : mode(kind),
              subscribers(Allocator<Subscriber>(stats)),
              manifest_bytes(std::move(stats)) {}
        void SetResult(tl::expected<KvcsManifest, ErrorCode> value) {
            manifest_bytes.Set(0);
            result = std::move(value);
            manifest_bytes.Set(result ? ManifestBytes(*result) : 0);
        }
    };
    struct Data {
        enum class State { kReading, kReady, kBypass, kFailed };
        State state = State::kReading;
        std::shared_ptr<Buffer> payload;
        KvcsManifest manifest{.layout_known = false};
        size_t size = 0;
        ErrorCode error = ErrorCode::OK;
        bool bypass = false;
        bool query_hit = false;
        bool query_miss = false;
        bool exact_destination = true;
        Subscribers subscribers;
        TrackedBytes manifest_bytes;
        explicit Data(std::shared_ptr<MemoryStats> stats)
            : subscribers(Allocator<Subscriber>(stats)),
              manifest_bytes(std::move(stats)) {}
        void SetManifest(KvcsManifest value) {
            manifest_bytes.Set(0);
            manifest = std::move(value);
            manifest_bytes.Set(ManifestBytes(manifest));
        }
    };
    struct Entry;
    using CompletionOrder =
        std::list<std::shared_ptr<Entry>, Allocator<std::shared_ptr<Entry>>>;
    struct Entry {
        std::string key;
        std::shared_ptr<Query> query;
        std::shared_ptr<Data> data;
        std::optional<CompletionOrder::iterator> completion;
        std::optional<CompletionOrder::iterator> expiration;
        TrackedBytes key_bytes;
        Entry(std::string name, std::shared_ptr<MemoryStats> stats)
            : key(std::move(name)), key_bytes(std::move(stats)) {
            key_bytes.Set(StringBytes(key));
        }
    };
    struct QueryOwner {
        std::shared_ptr<Entry> entry;
        std::shared_ptr<Query> query;
    };
    struct ReadOwner {
        std::shared_ptr<Entry> entry;
        std::shared_ptr<Data> data;
    };
    using ReadWork = std::vector<ReadOwner, Allocator<ReadOwner>>;

    ~Impl() { Drain(); }

    void Drain() {
        read_coordinators.Drain();
        {
            std::unique_lock lock(pool_mutex);
            queries_drained.wait(lock, [&] { return queries_inflight == 0; });
            stopping = true;
        }
        expiration_changed.notify_one();
        if (expiration_worker.joinable()) expiration_worker.join();
        io_workers.reset();
    }

    bool Current(const std::shared_ptr<Entry>& entry) const {
        auto it = entries.find(entry->key);
        return it != entries.end() && it->second == entry;
    }
    void Unschedule(const std::shared_ptr<Entry>& entry) {
        if (entry->expiration) {
            query_expirations_order.erase(*entry->expiration);
            entry->expiration.reset();
        }
    }
    void Unlist(const std::shared_ptr<Entry>& entry) {
        Unschedule(entry);
        if (entry->completion) {
            completion_order.erase(*entry->completion);
            entry->completion.reset();
        }
    }
    void Drop(const std::shared_ptr<Entry>& entry) {
        Unlist(entry);
        if (Current(entry)) entries.erase(entry->key);
    }
    bool Reading(const Entry& entry) const {
        return entry.data && entry.data->state == Data::State::kReading;
    }
    void ScheduleExpiration(const std::shared_ptr<Entry>& entry) {
        if (entry->expiration || !Current(entry) || !entry->query ||
            !entry->query->done)
            return;
        auto& queue = query_expirations_order;
        const bool expired = entry->query->expires <= Clock::now();
        const bool wake = queue.empty() || expired;
        const auto position = expired ? queue.begin() : queue.end();
        entry->expiration = queue.insert(position, entry);
        if (wake) expiration_changed.notify_one();
    }
    void List(const std::shared_ptr<Entry>& entry) {
        if (!Current(entry)) return;
        if (entry->data && entry->data->state == Data::State::kReady) {
            if (entry->completion) completion_order.erase(*entry->completion);
            completion_order.push_back(entry);
            entry->completion = std::prev(completion_order.end());
        }
        ScheduleExpiration(entry);
        if (!entry->data && !entry->query) Drop(entry);
    }
    void ExpireQueries() {
        while (true) {
            std::shared_ptr<Entry> retired_entry;
            std::shared_ptr<Query> retired_query;
            Clock::time_point started;
            {
                std::unique_lock lock(pool_mutex);
                if (stopping) return;
                if (query_expirations_order.empty()) {
                    expiration_changed.wait(lock);
                    continue;
                }
                const auto expires =
                    query_expirations_order.front()->query->expires;
                if (expires > Clock::now()) {
                    expiration_changed.wait_until(lock, expires);
                    continue;
                }
                started = Clock::now();
                retired_entry = query_expirations_order.front();
                query_expirations_order.pop_front();
                retired_entry->expiration.reset();
                if (!Reading(*retired_entry)) {
                    retired_query = std::move(retired_entry->query);
                    if (!retired_entry->data) Drop(retired_entry);
                    ++query_expirations;
                }
            }
            retired_query.reset();
            retired_entry.reset();
            query_expiration_us.fetch_add(ElapsedUs(started),
                                          std::memory_order_relaxed);
        }
    }
    std::shared_ptr<Data> Evict() {
        for (const auto& entry : completion_order) {
            if (entry->query && !entry->query->done) continue;
            if (!entry->data || entry->data->state != Data::State::kReady ||
                entry->data.use_count() != 1 ||
                entry->data->payload.use_count() != 1)
                continue;
            auto victim = entry;
            auto data = std::move(victim->data);
            Drop(victim);
            ++pool_evictions;
            return data;
        }
        return {};
    }
    std::shared_ptr<Entry> FindOrCreate(const std::string& key) {
        auto it = entries.find(key);
        if (it != entries.end()) return it->second;
        auto entry = Make<Entry>(key, metadata);
        entries.emplace(std::string_view(entry->key), entry);
        return entry;
    }
    std::shared_ptr<Buffer> Allocate(size_t size) {
        if (size > budget->capacity) return {};
        for (;;) {
            std::unique_lock lock(pool_mutex);
            if (size <= budget->capacity -
                            budget->live.load(std::memory_order_relaxed)) {
                budget->Reserve(size);
                break;
            }
            auto victim = Evict();
            lock.unlock();
            if (!victim) return {};
            victim.reset();
        }
        try {
            return Make<Buffer>(budget, size);
        } catch (...) {
            budget->live.fetch_sub(size, std::memory_order_relaxed);
            return {};
        }
    }
    Clock::time_point OperationDeadline() const {
        const auto now = Clock::now();
        std::chrono::milliseconds timeout{0};
        for (const auto& target : targets)
            timeout = std::max(timeout, target->driver->GetTimeout());
        return timeout >= std::chrono::duration_cast<std::chrono::milliseconds>(
                              Clock::time_point::max() - now)
                   ? Clock::time_point::max()
                   : now + timeout;
    }
    static bool Satisfies(const KvcsManifest& manifest,
                          ObjectStorageQueryMode obtained,
                          ObjectStorageQueryMode requested) {
        return requested == ObjectStorageQueryMode::kExists ||
               manifest.layout_known || obtained == requested ||
               (requested == ObjectStorageQueryMode::kRead &&
                manifest.single_part_known);
    }
    void PublishQueries(std::span<const QueryOwner> owners,
                        KvcsManifestResults results) {
        TrackedBytes result_bytes(metadata);
        size_t bytes =
            results.capacity() * sizeof(KvcsManifestResults::value_type);
        for (const auto& result : results)
            if (result) bytes += ManifestBytes(*result);
        result_bytes.Set(bytes);
        std::lock_guard lock(pool_mutex);
        const auto now = Clock::now();
        for (size_t i = 0; i < owners.size(); ++i) {
            const auto& entry = owners[i].entry;
            const auto& query = owners[i].query;
            bytes -= results[i] ? ManifestBytes(*results[i]) : 0;
            result_bytes.Set(bytes);
            query->SetResult(std::move(results[i]));
            const bool missing =
                !query->result &&
                query->result.error() == ErrorCode::OBJECT_NOT_FOUND;
            query->expires =
                query_ttl >=
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            Clock::time_point::max() - now)
                    ? Clock::time_point::max()
                    : now + query_ttl;
            query->done = true;
            if (entry->query == query) {
                if ((!query->result && !missing) ||
                    (query_ttl.count() == 0 && !Reading(*entry))) {
                    Unschedule(entry);
                    entry->query.reset();
                    if (!entry->data) Drop(entry);
                } else {
                    ScheduleExpiration(entry);
                }
            }
            Notify(query->subscribers);
        }
    }
    void PublishData(const ReadOwner& owner,
                     const tl::expected<void, ErrorCode>& result) {
        auto& data = owner.data;
        // Only the owner touches the mutable payload until this publication.
        if (result && !data->bypass && !data->payload && data->size == 0)
            data->payload = Allocate(0);
        if ((!result || (data->payload && data->payload->size != data->size)) &&
            !data->bypass)
            data->payload.reset();
        if (result && !data->bypass && data->payload &&
            !data->manifest.layout_known) {
            data->manifest.total_size = data->size;
            data->manifest.total_shard = 1;
            data->manifest.shards = {{0, data->size}};
            data->manifest.layout_known = true;
            data->manifest.single_part_known = true;
        }
        std::lock_guard lock(pool_mutex);
        if (data->bypass) {
            data->state = Data::State::kBypass;
            ++pool_bypass;
        } else if (result && data->payload) {
            data->state = Data::State::kReady;
        } else {
            data->state = Data::State::kFailed;
            data->error = result ? ErrorCode::INTERNAL_ERROR : result.error();
        }
        if (owner.entry->data == data) {
            if (data->state == Data::State::kReady) {
                List(owner.entry);
            } else if (data->state == Data::State::kBypass ||
                       data->query_miss) {
                owner.entry->data.reset();
                if (owner.entry->query && owner.entry->query->done &&
                    owner.entry->query->expires <= Clock::now()) {
                    Unschedule(owner.entry);
                    owner.entry->query.reset();
                }
                List(owner.entry);
            } else {
                // Failed reads must not keep stale positive metadata alive.
                owner.entry->query.reset();
                Drop(owner.entry);
            }
        }
        data->manifest_bytes.Set(ManifestBytes(data->manifest));
        Notify(data->subscribers);
    }
    KvcsManifestResults QueryKeys(
        KvcsObjectStorageAdapter& adapter, std::span<const ObjectKey> keys,
        std::optional<Clock::time_point> deadline, ObjectStorageQueryMode mode,
        std::span<const std::shared_ptr<Entry>> pinned = {},
        bool count_logical = true);
    void RunReads(KvcsObjectStorageAdapter& adapter, ReadWork owners);

    struct MutationFence {
        Impl& impl;
        std::vector<std::string> keys;
        void Invalidate() {
            std::lock_guard lock(impl.pool_mutex);
            for (const auto& key : keys) {
                auto it = impl.entries.find(key);
                if (it != impl.entries.end()) {
                    auto entry = it->second;
                    impl.Drop(entry);
                }
            }
        }
        MutationFence(Impl& owner, std::vector<std::string> affected)
            : impl(owner), keys(std::move(affected)) {
            Invalidate();
        }
        ~MutationFence() { Invalidate(); }
    };

    struct Target {
        std::string id;
        uint32_t mountpoint_index = 0;
        KvcsEfcRouteKind route_kind = KvcsEfcRouteKind::kKvCacheStore;
        std::unique_ptr<KvcsDriver> driver;
    };

    explicit Impl(KvcsAccessMode access_mode)
        : mode(access_mode == KvcsAccessMode::kStandard ? "standard"
                                                        : "low-level"),
          operation_count("mooncake_kvcs_operations_total",
                          "Total KVCS operations", {{"mode", mode}},
                          metric_label_names),
          operation_bytes("mooncake_kvcs_bytes_total",
                          "Total bytes processed by KVCS operations",
                          {{"mode", mode}}, metric_label_names),
          operation_latency("mooncake_kvcs_latency_us",
                            "KVCS operation latency in microseconds",
                            kLatencyBucketsUs, {{"mode", mode}},
                            metric_label_names),
          batch_count("mooncake_kvcs_batches_total", "Total KVCS batches",
                      {{"mode", mode}}, metric_label_names),
          batch_items("mooncake_kvcs_batch_items_total",
                      "Total items submitted in KVCS batches", {{"mode", mode}},
                      metric_label_names),
          batch_latency("mooncake_kvcs_batch_latency_us",
                        "KVCS batch latency in microseconds", kLatencyBucketsUs,
                        {{"mode", mode}}, metric_label_names),
          job_count("mooncake_kvcs_jobs_total", "Total adapter I/O jobs",
                    {{"mode", mode}}, metric_label_names),
          job_queue_latency("mooncake_kvcs_job_queue_us",
                            "Adapter job admission and queue time",
                            kLatencyBucketsUs, {{"mode", mode}},
                            metric_label_names),
          job_execute_latency("mooncake_kvcs_job_execute_us",
                              "Adapter job execution time (including wrapper)",
                              kLatencyBucketsUs, {{"mode", mode}},
                              metric_label_names),
          job_total_latency("mooncake_kvcs_job_total_us",
                            "Adapter job total time", kLatencyBucketsUs,
                            {{"mode", mode}}, metric_label_names),
          job_items("mooncake_kvcs_job_items",
                    "Logical objects per adapter job",
                    {1, 2, 4, 8, 16, 32, 64, 128, 256, 1024}, {{"mode", mode}},
                    metric_label_names),
          job_bytes("mooncake_kvcs_job_bytes",
                    "Requested bytes per adapter job",
                    {1024, 4096, 16384, 65536, 262144, 1048576, 4194304,
                     16777216, 67108864, 268435456, 1073741824},
                    {{"mode", mode}}, metric_label_names) {}

    void Observe(std::string_view operation, size_t target_index,
                 std::string_view result, uint64_t bytes, uint64_t latency_us) {
        const auto& target = *targets[target_index];
        const std::array<std::string, 3> labels{std::string(operation),
                                                EscapeLabel(target.id),
                                                std::string(result)};
        operation_count.inc(labels);
        operation_bytes.inc(labels, static_cast<int64_t>(bytes));
        operation_latency.observe(
            labels, static_cast<int64_t>(std::max<uint64_t>(latency_us, 1)));
    }

    void ObserveBatch(std::string_view operation, size_t target_index,
                      std::string_view result, uint64_t items,
                      uint64_t latency_us) {
        const auto& target = *targets[target_index];
        const std::array<std::string, 3> labels{std::string(operation),
                                                EscapeLabel(target.id),
                                                std::string(result)};
        batch_count.inc(labels);
        batch_items.inc(labels, static_cast<int64_t>(items));
        batch_latency.observe(
            labels, static_cast<int64_t>(std::max<uint64_t>(latency_us, 1)));
    }

    void ObserveJob(std::string_view operation, size_t target_index,
                    std::string_view result, uint64_t items, uint64_t bytes,
                    uint64_t queue_us, uint64_t execute_us, uint64_t total_us) {
        const std::array<std::string, 3> labels{
            std::string(operation), EscapeLabel(targets[target_index]->id),
            std::string(result)};
        const auto bounded = [](uint64_t value) {
            return static_cast<int64_t>(
                std::min<uint64_t>(value, std::numeric_limits<int64_t>::max()));
        };
        job_count.inc(labels);
        job_queue_latency.observe(labels, bounded(queue_us));
        job_execute_latency.observe(labels, bounded(execute_us));
        job_total_latency.observe(labels, bounded(total_us));
        job_items.observe(labels, bounded(items));
        job_bytes.observe(labels, bounded(bytes));
    }

    void Serialize(std::string& output) const {
        operation_count.serialize(output);
        operation_bytes.serialize(output);
        operation_latency.serialize(output);
        batch_count.serialize(output);
        batch_items.serialize(output);
        batch_latency.serialize(output);
        job_count.serialize(output);
        job_queue_latency.serialize(output);
        job_execute_latency.serialize(output);
        job_total_latency.serialize(output);
        job_items.serialize(output);
        job_bytes.serialize(output);
        for (const auto& target : targets) {
            target->driver->SerializeMetrics(output);
        }
        output.append("# TYPE mooncake_kvcs_read_coalesced_total counter\n")
            .append("mooncake_kvcs_read_coalesced_total{mode=\"")
            .append(mode)
            .append("\"} ")
            .append(
                std::to_string(coalesced_reads.load(std::memory_order_relaxed)))
            .append("\n");
        output.append("# TYPE mooncake_kvcs_exists_coalesced_total counter\n")
            .append("mooncake_kvcs_exists_coalesced_total{mode=\"")
            .append(mode)
            .append("\"} ")
            .append(std::to_string(
                coalesced_exists.load(std::memory_order_relaxed)))
            .append("\n");
        output.append("# TYPE mooncake_kvcs_query_hits_total counter\n")
            .append("mooncake_kvcs_query_hits_total{mode=\"")
            .append(mode)
            .append("\"} ")
            .append(std::to_string(query_hits.load(std::memory_order_relaxed)))
            .append("\n# TYPE mooncake_kvcs_query_misses_total counter\n")
            .append("mooncake_kvcs_query_misses_total{mode=\"")
            .append(mode)
            .append("\"} ")
            .append(
                std::to_string(query_misses.load(std::memory_order_relaxed)))
            .append("\n");
        const auto metric = [&](const char* name, const char* type,
                                uint64_t value) {
            output.append("# TYPE ")
                .append(name)
                .append(" ")
                .append(type)
                .append("\n")
                .append(name)
                .append("{mode=\"")
                .append(mode)
                .append("\"} ")
                .append(std::to_string(value))
                .append("\n");
        };
        metric("mooncake_kvcs_pool_ready_hit_total", "counter",
               pool_ready_hits);
        metric("mooncake_kvcs_pool_query_cache_hit_total", "counter",
               pool_query_hits);
        metric("mooncake_kvcs_pool_evictions_total", "counter", pool_evictions);
        metric("mooncake_kvcs_pool_bypass_total", "counter", pool_bypass);
        metric("mooncake_kvcs_pool_live_bytes", "gauge", budget->live);
        metric("mooncake_kvcs_pool_peak_bytes", "gauge", budget->peak);
        metric("mooncake_kvcs_pool_capacity_bytes", "gauge", budget->capacity);
        metric("mooncake_kvcs_pool_metadata_bytes", "gauge", metadata->live);
        metric("mooncake_kvcs_pool_metadata_peak_bytes", "gauge",
               metadata->peak);
        metric("mooncake_kvcs_pool_query_expirations_total", "counter",
               query_expirations);
        metric("mooncake_kvcs_pool_query_expiration_us_total", "counter",
               query_expiration_us);
        if (probe_batches || probe_inflight || probe_queued) {
            metric("mooncake_kvcs_probe_adapter_queued", "gauge", probe_queued);
            metric("mooncake_kvcs_probe_adapter_inflight", "gauge",
                   probe_inflight);
            metric("mooncake_kvcs_probe_adapter_batches_total", "counter",
                   probe_batches);
            metric("mooncake_kvcs_probe_adapter_queue_us_total", "counter",
                   probe_queue_us);
            metric("mooncake_kvcs_probe_adapter_duration_us_total", "counter",
                   probe_total_us);
        }
        std::lock_guard lock(pool_mutex);
        metric("mooncake_kvcs_pool_entries", "gauge", entries.size());
        metric("mooncake_kvcs_pool_query_expiration_entries", "gauge",
               query_expirations_order.size());
        metric("mooncake_kvcs_pool_cache_enabled", "gauge", cache_enabled);
    }

    std::vector<size_t> TargetOrder(std::string_view logical_key) const {
        std::vector<size_t> result;
        result.reserve(targets.size());
        if (targets.empty()) return result;
        const size_t start = StableHash64(logical_key) % targets.size();
        for (size_t offset = 0; offset < targets.size(); ++offset) {
            result.push_back((start + offset) % targets.size());
        }
        return result;
    }

    std::vector<size_t> BuildTargetGroups(
        std::vector<std::vector<size_t>>& candidates, std::vector<bool>& done,
        size_t& remaining, std::vector<std::vector<size_t>>& groups) const {
        groups.assign(targets.size(), {});
        std::vector<size_t> unavailable;
        bool scheduled = false;
        for (size_t i = 0; i < candidates.size(); ++i) {
            if (done[i]) continue;
            if (candidates[i].empty()) {
                done[i] = true;
                --remaining;
                unavailable.push_back(i);
                continue;
            }
            const size_t target = candidates[i].front();
            groups[target].push_back(i);
            candidates[i].erase(candidates[i].begin());
            scheduled = true;
        }
        if (!scheduled) groups.clear();
        return unavailable;
    }

    std::vector<std::unique_ptr<Target>> targets;
    bool delete_local_first = false;
    std::unique_ptr<ThreadPool> io_workers;
    size_t io_concurrency = 0;
    // Native read windows are shared across callers, not multiplied per batch.
    size_t native_reads_inflight = 0;  // Protected by native_reads_mutex.
    std::mutex native_reads_mutex;
    std::condition_variable native_reads_changed;
    // Shared by every PUT caller; admission covers queued and executing jobs.
    size_t write_concurrency = 0;
    size_t writes_inflight = 0;
    std::mutex writes_mutex;
    std::condition_variable writes_changed;
    Coordinators read_coordinators;
    mutable std::mutex pool_mutex;
    std::condition_variable expiration_changed;
    std::condition_variable queries_drained;
    size_t queries_inflight = 0;
    bool stopping = false;
    bool cache_enabled = true;
    std::thread expiration_worker;
    std::shared_ptr<MemoryStats> metadata = std::make_shared<MemoryStats>();
    using EntryValue =
        std::pair<const std::string_view, std::shared_ptr<Entry>>;
    std::unordered_map<std::string_view, std::shared_ptr<Entry>,
                       std::hash<std::string_view>,
                       std::equal_to<std::string_view>, Allocator<EntryValue>>
        entries{0, std::hash<std::string_view>{},
                std::equal_to<std::string_view>{},
                Allocator<EntryValue>(metadata)};
    CompletionOrder completion_order{
        Allocator<std::shared_ptr<Entry>>(metadata)};
    CompletionOrder query_expirations_order{
        Allocator<std::shared_ptr<Entry>>(metadata)};
    std::shared_ptr<Budget> budget = std::make_shared<Budget>();
    std::chrono::milliseconds query_ttl{500};
    std::atomic<uint64_t> query_expirations{0};
    std::atomic<uint64_t> query_expiration_us{0};
    std::atomic<uint64_t> coalesced_reads{0};
    std::atomic<uint64_t> coalesced_exists{0};
    std::atomic<uint64_t> pool_ready_hits{0};
    std::atomic<uint64_t> pool_query_hits{0};
    std::atomic<uint64_t> pool_evictions{0};
    std::atomic<uint64_t> pool_bypass{0};
    std::string mode;
    std::string physical_backend_id;
    std::mutex probe_mutex;
    std::condition_variable probe_changed;
    bool probe_active = false;
    std::atomic<uint64_t> probe_queued{0}, probe_inflight{0}, probe_batches{0};
    std::atomic<uint64_t> probe_queue_us{0}, probe_total_us{0};
    const std::array<std::string, 3> metric_label_names{"operation", "target",
                                                        "result"};
    mutable ylt::metric::hybrid_counter_3t operation_count;
    mutable ylt::metric::hybrid_counter_3t operation_bytes;
    mutable ylt::metric::hybrid_histogram_3t operation_latency;
    mutable ylt::metric::hybrid_counter_3t batch_count;
    mutable ylt::metric::hybrid_counter_3t batch_items;
    mutable ylt::metric::hybrid_histogram_3t batch_latency;
    mutable ylt::metric::hybrid_counter_3t job_count;
    mutable ylt::metric::hybrid_histogram_3t job_queue_latency;
    mutable ylt::metric::hybrid_histogram_3t job_execute_latency;
    mutable ylt::metric::hybrid_histogram_3t job_total_latency;
    mutable ylt::metric::hybrid_histogram_3t job_items;
    mutable ylt::metric::hybrid_histogram_3t job_bytes;
    std::atomic<uint64_t> query_hits{0};
    std::atomic<uint64_t> query_misses{0};
};

KvcsObjectStorageAdapter::KvcsObjectStorageAdapter(std::string efc_config_path)
    : KvcsObjectStorageAdapter(FileStorageConfig::FromEnvironment(),
                               KvcsAccessMode::kLowLevel,
                               std::move(efc_config_path)) {}

KvcsObjectStorageAdapter::KvcsObjectStorageAdapter(
    std::unique_ptr<KvcsDriver> driver)
    : KvcsObjectStorageAdapter(FileStorageConfig::FromEnvironment(),
                               KvcsAccessMode::kLowLevel, std::move(driver)) {}

KvcsObjectStorageAdapter::KvcsObjectStorageAdapter(
    const FileStorageConfig& config, KvcsAccessMode mode,
    std::string efc_config_path)
    : config_(config),
      mode_(mode),
      efc_config_path_(std::move(efc_config_path)) {}

KvcsObjectStorageAdapter::KvcsObjectStorageAdapter(
    const FileStorageConfig& config, KvcsAccessMode mode,
    std::unique_ptr<KvcsDriver> driver)
    : KvcsObjectStorageAdapter(config, mode) {
    pending_targets_.push_back(
        {.id = "injected", .mountpoint_index = 0, .driver = std::move(driver)});
}

KvcsObjectStorageAdapter::KvcsObjectStorageAdapter(
    const FileStorageConfig& config,
    std::vector<KvcsLowLevelTargetSpec> targets)
    : KvcsObjectStorageAdapter(config, KvcsAccessMode::kLowLevel) {
    pending_targets_ = std::move(targets);
}

KvcsObjectStorageAdapter::~KvcsObjectStorageAdapter() {
    if (impl_) impl_->Drain();
}

tl::expected<ObjectKey, ErrorCode> KvcsObjectStorageAdapter::EncodeKey(
    std::string_view logical_key) const {
    const TenantId tenant(config_.kvcs_tenant_id);
    if (logical_key.empty() || !tenant.IsValid())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto encoded = EncodeKvcsKey(tenant.value(), logical_key);
    if (!impl_ || impl_->targets.empty() ||
        !IsKvcsKeyStringSafe(encoded,
                             impl_->targets.front()->driver->MaxKeySize())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return encoded;
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::Init() {
    if (initialized_) return {};
    const auto capacity = PoolSetting("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES",
                                      Impl::kDefaultBufferCapacity, false);
    const auto ttl = PoolSetting("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS", 500, true);
    bool cache_enabled = true;
    if (const char* value = std::getenv("MOONCAKE_KVCS_CACHE_ENABLED")) {
        const std::string_view flag(value);
        if (flag != "0" && flag != "1")
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        cache_enabled = flag == "1";
    }
    const auto max_ttl =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            Impl::Clock::time_point::max() - Impl::Clock::now())
            .count();
    if (!capacity || *capacity > std::numeric_limits<size_t>::max() || !ttl ||
        max_ttl < 0 || *ttl > static_cast<uint64_t>(max_ttl))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    std::optional<size_t> configured_io_workers;
    if (const char* value = std::getenv("MOONCAKE_KVCS_IO_WORKERS");
        value != nullptr && *value != '\0') {
        auto parsed = TryParseInteger<size_t>(value);
        if (!parsed || *parsed == 0 || *parsed > 128)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        configured_io_workers = *parsed;
    }

    std::optional<size_t> configured_write_workers;
    if (const char* value = std::getenv("MOONCAKE_KVCS_WRITE_WORKERS")) {
        auto parsed = TryParseInteger<size_t>(value);
        if (!parsed || *parsed == 0 || *parsed > 128)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        configured_write_workers = *parsed;
    }

    if (pending_targets_.empty()) {
        if (mode_ == KvcsAccessMode::kStandard) {
            auto driver = CreateKvcsStandardDriver();
            if (!driver) return tl::make_unexpected(driver.error());
            pending_targets_.push_back({.id = "standard",
                                        .mountpoint_index = 0,
                                        .driver = std::move(driver.value())});
        } else {
            auto targets = LoadKvcsEfcTopology(efc_config_path_);
            if (!targets) return tl::make_unexpected(targets.error());
            std::vector<uint32_t> mountpoint_indices;
            std::vector<int> get_workers_hints;
            mountpoint_indices.reserve(targets->size());
            get_workers_hints.reserve(targets->size());
            for (const auto& target : targets.value()) {
                mountpoint_indices.push_back(target.mountpoint_index);
                get_workers_hints.push_back(
                    target.kind == KvcsEfcRouteKind::kKvCacheStore
                        ? kKvcachestoreRingGetWorkers
                        : 0);
            }
            auto drivers = CreateKvcsLowLevelDrivers(mountpoint_indices,
                                                     get_workers_hints);
            if (!drivers) return tl::make_unexpected(drivers.error());
            for (size_t i = 0; i < targets->size(); ++i) {
                pending_targets_.push_back(
                    {.id = (*targets)[i].id,
                     .mountpoint_index = (*targets)[i].mountpoint_index,
                     .route_kind = (*targets)[i].kind,
                     .driver = std::move((*drivers)[i])});
            }
        }
    }
    if (pending_targets_.empty())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    impl_ = std::make_unique<Impl>(mode_);
    impl_->budget->capacity = static_cast<size_t>(*capacity);
    impl_->query_ttl = std::chrono::milliseconds(*ttl);
    impl_->cache_enabled = cache_enabled;
    const char* mode_name =
        mode_ == KvcsAccessMode::kStandard ? "standard" : "low-level";
    std::set<std::string> ids;
    std::set<uint32_t> indices;
    for (auto& spec : pending_targets_) {
        if (spec.id.empty() || !spec.driver || !ids.insert(spec.id).second ||
            (mode_ == KvcsAccessMode::kLowLevel &&
             !indices.insert(spec.mountpoint_index).second)) {
            impl_.reset();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto init = spec.driver->Init();
        if (!init) {
            impl_.reset();
            return init;
        }
        if (spec.driver->MaxValueSize() == 0 ||
            spec.driver->MaxKeySize() == 0 ||
            spec.driver->MaxKeySize() > kKvcsMaxKeySize) {
            impl_.reset();
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto target = std::make_unique<Impl::Target>();
        target->id = std::move(spec.id);
        target->mountpoint_index = spec.mountpoint_index;
        target->route_kind = spec.route_kind;
        target->driver = std::move(spec.driver);
        LOG(INFO) << "KVCS target configured, mode=" << mode_name
                  << ", target=" << target->id << ", route_kind="
                  << (mode_ == KvcsAccessMode::kStandard
                          ? "standard"
                          : ToString(target->route_kind))
                  << ", mountpoint_index=" << target->mountpoint_index
                  << ", single_part_only=" << target->driver->SinglePartOnly();
        impl_->targets.push_back(std::move(target));
    }
    const TenantId probe_tenant(config_.kvcs_tenant_id);
    if (mode_ == KvcsAccessMode::kLowLevel && probe_tenant.IsValid()) {
        // Default shared routes rely on the tenant's single-backend contract.
        std::vector<std::string> identities;
        auto safe_identity = [](std::string_view value) {
            return !value.empty() &&
                   std::all_of(value.begin(), value.end(), [](unsigned char c) {
                       return (c >= 'a' && c <= 'z') ||
                              (c >= 'A' && c <= 'Z') ||
                              (c >= '0' && c <= '9') || c == '-' || c == '_' ||
                              c == '.' || c == '/' || c == ':';
                   });
        };
        auto field = [](std::string_view value) {
            return std::to_string(value.size()) + ":" + std::string(value);
        };
        for (const auto& target : impl_->targets) {
            const auto driver_id = target->driver->PhysicalProbeBackendId();
            if (!safe_identity(driver_id) || !safe_identity(target->id) ||
                target->id == "local" ||
                (target->id == "injected" &&
                 driver_id.starts_with("kvcs-lowlevel:mount:"))) {
                identities.clear();
                break;
            }
            // Native mount indices are client-local selectors, not backend
            // identities. The resolved mount ID/subpath identifies the source.
            const auto source_driver_id =
                driver_id.starts_with("kvcs-lowlevel:mount:")
                    ? std::string("kvcs-lowlevel")
                    : driver_id;
            identities.push_back(field(target->id) +
                                 field(ToString(target->route_kind)) +
                                 field(source_driver_id));
        }
        if (!identities.empty()) {
            std::sort(identities.begin(), identities.end());
            impl_->physical_backend_id =
                "kvcs-lowlevel:v1:" +
                field(EncodeKvcsKey(probe_tenant.value(), ""));
            for (const auto& identity : identities)
                impl_->physical_backend_id += field(identity);
        }
    }
    bool has_local_route = false;
    bool has_kvcachestore_route = false;
    for (size_t i = 0; i < impl_->targets.size(); ++i) {
        has_local_route |=
            impl_->targets[i]->route_kind == KvcsEfcRouteKind::kLocal;
        has_kvcachestore_route |=
            impl_->targets[i]->route_kind == KvcsEfcRouteKind::kKvCacheStore;
    }
    const size_t default_io_window =
        has_kvcachestore_route
            ? std::clamp<size_t>(impl_->targets.size() * 8, 8, 32)
            : std::clamp<size_t>(impl_->targets.size(), 2, 32);
    const size_t io_concurrency =
        configured_io_workers.value_or(default_io_window);
    const size_t write_concurrency =
        configured_write_workers.value_or(std::min<size_t>(2, io_concurrency));
    if (write_concurrency > io_concurrency)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    impl_->delete_local_first = has_local_route && has_kvcachestore_route;
    impl_->io_concurrency = io_concurrency;
    impl_->write_concurrency = write_concurrency;
    try {
        impl_->io_workers = std::make_unique<ThreadPool>(io_concurrency);
        if (cache_enabled)
            impl_->expiration_worker =
                std::thread([impl = impl_.get()] { impl->ExpireQueries(); });
    } catch (...) {
        for (size_t i = 0; i < impl_->targets.size(); ++i) {
            pending_targets_[i].id = std::move(impl_->targets[i]->id);
            pending_targets_[i].driver = std::move(impl_->targets[i]->driver);
        }
        impl_.reset();
        LOG(ERROR) << "KVCS adapter worker initialization failed";
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    pending_targets_.clear();
    initialized_ = true;
    const char* get_workers_env = std::getenv("MOONCAKE_KVCS_GET_WORKERS");
    std::string ring_get_workers;
    if (get_workers_env != nullptr && *get_workers_env != '\0') {
        ring_get_workers = get_workers_env;
    } else if (has_kvcachestore_route) {
        ring_get_workers = std::to_string(kKvcachestoreRingGetWorkers);
        if (has_local_route) ring_get_workers += " (kvcachestore only)";
    } else {
        ring_get_workers = "1";
    }
    LOG(INFO) << "KVCS DFS adapter initialized, mode=" << mode_name
              << ", targets=" << impl_->targets.size()
              << ", write_placement=stable-hash"
              << ", io_workers=" << io_concurrency
              << ", write_workers=" << write_concurrency
              << ", ring_get_workers=" << ring_get_workers
              << ", buffer_capacity_bytes=" << impl_->budget->capacity
              << ", query_cache_ttl_ms=" << impl_->query_ttl.count()
              << ", cache_enabled=" << impl_->cache_enabled;
    return {};
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::CheckHealth() {
    if (!initialized_ || !impl_ || impl_->targets.empty()) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    const std::array<ObjectKey, 1> probe{std::string(kHealthProbeKey)};
    for (const auto& target : impl_->targets) {
        const auto result =
            BatchQueryKvcsObjects(*target->driver, probe,
                                  std::chrono::steady_clock::time_point::max());
        if (result.size() != 1) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        if (!result[0] && result[0].error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(WARNING) << "KVCS query health probe failed, target="
                         << target->id
                         << ", error=" << toString(result[0].error());
            return tl::make_unexpected(result[0].error());
        }
    }
    return {};
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::Put(
    const std::string& logical_key, std::span<const char> data) {
    iovec region{const_cast<char*>(data.data()), data.size()};
    return PutV(logical_key, &region, 1);
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::PutV(
    const std::string& logical_key, const iovec* iov, int iovcnt) {
    auto results = PutBatch({{logical_key, iov, iovcnt}});
    if (results.size() != 1)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    return std::move(results[0]);
}

std::vector<tl::expected<void, ErrorCode>> KvcsObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    if (!initialized_ || !impl_)
        return IoErrors(requests.size(), ErrorCode::INTERNAL_ERROR);
    ObjectStorageIoResults results(requests.size());
    std::vector<ObjectStoragePutRequest> batch;
    std::vector<size_t> indices;
    std::set<ObjectKey> seen;
    batch.reserve(requests.size());
    indices.reserve(requests.size());
    for (size_t index = 0; index < requests.size(); ++index) {
        const auto& request = requests[index];
        auto key = EncodeKey(request.logical_key);
        if (!key || !request.iov || request.iovcnt <= 0) {
            results[index] =
                tl::unexpected(key ? ErrorCode::INVALID_PARAMS : key.error());
            continue;
        }
        const auto target = impl_->TargetOrder(*key).front();
        const uint64_t limit = impl_->targets[target]->driver->MaxValueSize();
        ObjectStoragePutRequest put;
        put.logical_key = request.logical_key;
        put.replace_existing = true;
        put.slices.reserve(static_cast<size_t>(request.iovcnt));
        uint64_t size = 0;
        bool valid = true;
        for (int i = 0; i < request.iovcnt; ++i) {
            const auto& region = request.iov[i];
            if (!region.iov_base || region.iov_len == 0 ||
                region.iov_len > limit - size) {
                valid = false;
                break;
            }
            size += region.iov_len;
            put.slices.push_back({region.iov_base, region.iov_len});
        }
        if (!valid || size == 0 || !seen.insert(*key).second) {
            results[index] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        batch.push_back(std::move(put));
        indices.push_back(index);
    }
    auto written = BatchPutV(batch);
    for (size_t i = 0; i < indices.size(); ++i)
        results[indices[i]] = written.size() == indices.size()
                                  ? std::move(written[i])
                                  : tl::unexpected(ErrorCode::INTERNAL_ERROR);
    return results;
}

ObjectStorageIoResults KvcsObjectStorageAdapter::BatchPutV(
    std::span<const ObjectStoragePutRequest> requests) {
    if (!initialized_ || !impl_)
        return IoErrors(requests.size(), ErrorCode::INTERNAL_ERROR);
    std::vector<std::string> affected;
    affected.reserve(requests.size());
    for (const auto& request : requests)
        affected.push_back(request.logical_key);
    Impl::MutationFence mutation(*impl_, std::move(affected));
    std::vector<KvcsPutRequest> kvcs_requests;
    std::vector<uint64_t> request_sizes;
    std::vector<size_t> existing_layouts;
    ObjectStorageIoResults results(requests.size());
    kvcs_requests.reserve(requests.size());
    request_sizes.reserve(requests.size());
    for (size_t index = 0; index < requests.size(); ++index) {
        const auto& request = requests[index];
        auto key = EncodeKey(request.logical_key);
        bool valid = key.has_value() && !request.slices.empty();
        uint64_t request_size = 0;
        std::vector<Slice> slices;
        slices.reserve(request.slices.size());
        for (const auto& slice : request.slices) {
            if ((slice.ptr == nullptr && slice.size != 0) ||
                slice.size >
                    std::numeric_limits<uint64_t>::max() - request_size) {
                valid = false;
                break;
            }
            request_size += slice.size;
            if (slice.size != 0) slices.push_back(slice);
        }
        valid = valid && request_size != 0;
        if (!valid) results[index] = tl::unexpected(ErrorCode::INVALID_PARAMS);
        kvcs_requests.push_back(
            {.logical_key = key ? std::move(*key) : std::string{},
             .slices = std::move(slices)});
        request_sizes.push_back(request_size);
    }

    if (std::any_of(
            requests.begin(), requests.end(),
            [](const auto& request) { return request.replace_existing; }) ||
        std::any_of(impl_->targets.begin(), impl_->targets.end(),
                    [](const auto& target) {
                        return target->driver->SinglePartOnly();
                    })) {
        std::vector<std::vector<size_t>> groups(impl_->targets.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            if (results[i]) {
                const auto target =
                    impl_->TargetOrder(kvcs_requests[i].logical_key).front();
                groups[target].push_back(i);
            }
        }
        for (size_t target = 0; target < groups.size(); ++target) {
            auto& driver = *impl_->targets[target]->driver;
            std::set<ObjectKey> seen;
            std::optional<ErrorCode> error;
            const bool single_part = driver.SinglePartOnly();
            for (const auto index : groups[target]) {
                const auto& key = kvcs_requests[index].logical_key;
                if (!IsKvcsKeyStringSafe(key, driver.MaxKeySize()) ||
                    !seen.insert(key).second) {
                    error = ErrorCode::INVALID_PARAMS;
                    break;
                }
                if (single_part) {
                    // Single-part deployments never materialise a manifest, so
                    // the only layout question is whether this object fits in
                    // one value. Skip the planner for every key.
                    if (request_sizes[index] > driver.MaxValueSize()) {
                        error = ErrorCode::INVALID_PARAMS;
                        break;
                    }
                    continue;
                }
                auto layout = BuildKvcsManifest(key, request_sizes[index],
                                                driver.MaxValueSize());
                if (!layout ||
                    !IsKvcsKeyStringSafe(
                        key, driver.MaxKeySizeForShards(layout->total_shard))) {
                    error = layout ? ErrorCode::INVALID_PARAMS : layout.error();
                    break;
                }
            }
            if (error) {
                for (const auto index : groups[target]) {
                    results[index] = tl::unexpected(*error);
                }
            }
        }
    }

    std::vector<std::string> replace_keys;
    std::vector<size_t> replace_indices;
    for (size_t i = 0; i < requests.size(); ++i) {
        if (results[i] && requests[i].replace_existing) {
            replace_keys.push_back(requests[i].logical_key);
            replace_indices.push_back(i);
        }
    }
    if (!replace_keys.empty()) {
        auto deleted = BatchDelete(replace_keys);
        if (deleted.size() != replace_keys.size())
            return IoErrors(requests.size(), ErrorCode::INTERNAL_ERROR);
        for (size_t i = 0; i < deleted.size(); ++i) {
            if (!deleted[i]) {
                results[replace_indices[i]] =
                    tl::make_unexpected(deleted[i].error());
            }
        }
    }

    const auto created = std::chrono::steady_clock::now();
    const auto target_deadline = [&](size_t target) {
        const auto budget = impl_->targets[target]->driver->GetTimeout();
        return budget >= std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::time_point::max() -
                             created)
                   ? std::chrono::steady_clock::time_point::max()
                   : created + budget;
    };
    std::vector<std::vector<size_t>> candidates(requests.size());
    std::vector<bool> done(requests.size(), false);
    std::vector<std::optional<ErrorCode>> first_errors(requests.size());
    std::vector<std::chrono::steady_clock::time_point> deadlines(
        requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        if (!results[i]) {
            done[i] = true;
        } else {
            candidates[i] = impl_->TargetOrder(kvcs_requests[i].logical_key);
            deadlines[i] = target_deadline(candidates[i].front());
        }
    }

    struct PutBatchResult {
        size_t target;
        std::vector<size_t> request_indices;
        KvcsPutResults results;
        uint64_t latency_us;
        uint64_t queue_us;
        uint64_t total_us;
        uint64_t bytes;
    };
    size_t remaining =
        static_cast<size_t>(std::count(done.begin(), done.end(), false));
    while (remaining != 0) {
        std::vector<std::vector<size_t>> groups;
        const auto unavailable =
            impl_->BuildTargetGroups(candidates, done, remaining, groups);
        for (const size_t index : unavailable) {
            results[index] = tl::make_unexpected(
                first_errors[index].value_or(ErrorCode::KVCS_UNAVAILABLE));
        }
        if (groups.empty()) break;

        struct Job {
            size_t target;
            std::vector<size_t> indices;
            size_t ordinal;
            uint64_t bytes;
            std::chrono::steady_clock::time_point created;
            std::chrono::steady_clock::time_point deadline;
            std::optional<ErrorCode> error;
        };
        std::vector<Job> jobs;
        for (size_t target = 0; target < groups.size(); ++target) {
            if (groups[target].empty()) continue;
            auto& driver = *impl_->targets[target]->driver;
            const auto deadline = target_deadline(target);
            const size_t cap = driver.MaxWriteBatchKeys();
            std::set<ObjectKey> seen;
            std::vector<size_t> weights;
            std::optional<ErrorCode> error;
            uint64_t bytes = 0;
            // Single-part deployments give every key exactly one physical
            // chunk, so the job weight is the key count and the shard planner
            // never runs.
            const bool single_part = driver.SinglePartOnly();
            // Validate the complete original target batch. In particular, a
            // duplicate must reject the whole group even across job boundaries.
            for (const auto index : groups[target]) {
                const auto& key = kvcs_requests[index].logical_key;
                if (!IsKvcsKeyStringSafe(key, driver.MaxKeySize()) ||
                    !seen.insert(key).second) {
                    error = ErrorCode::INVALID_PARAMS;
                    break;
                }
                if (single_part) {
                    if (request_sizes[index] > driver.MaxValueSize()) {
                        error = ErrorCode::INVALID_PARAMS;
                        break;
                    }
                    weights.push_back(1);
                    continue;
                }
                auto layout = BuildKvcsManifest(key, request_sizes[index],
                                                driver.MaxValueSize());
                if (!layout ||
                    !IsKvcsKeyStringSafe(
                        key, driver.MaxKeySizeForShards(layout->total_shard))) {
                    error = layout ? ErrorCode::INVALID_PARAMS : layout.error();
                    break;
                }
                weights.push_back(layout->total_shard);
            }
            if (error) {
                for (const auto index : groups[target])
                    bytes +=
                        std::min(request_sizes[index],
                                 std::numeric_limits<uint64_t>::max() - bytes);
                jobs.push_back({target, groups[target], 0, bytes, created,
                                deadline, error});
                continue;
            }
            size_t weight = 0, ordinal = 0;
            for (size_t i = 0; i < groups[target].size(); ++i) {
                const auto index = groups[target][i];
                const auto shards = weights[i];
                deadlines[index] = std::min(deadlines[index], deadline);
                if (!weight || jobs.back().deadline != deadlines[index] ||
                    (cap && (weight >= cap || shards > cap - weight))) {
                    jobs.push_back({target,
                                    {},
                                    ordinal++,
                                    0,
                                    created,
                                    deadlines[index],
                                    std::nullopt});
                    weight = 0;
                }
                jobs.back().indices.push_back(index);
                jobs.back().bytes += std::min(
                    request_sizes[index],
                    std::numeric_limits<uint64_t>::max() - jobs.back().bytes);
                weight += shards;
            }
        }
        std::stable_sort(
            jobs.begin(), jobs.end(),
            [](const Job& a, const Job& b) { return a.ordinal < b.ordinal; });
        struct Slot {
            std::future<PutBatchResult> future;
            bool ready = false;  // Protected by the shared admission mutex.
        };
        std::vector<Slot> slots(
            std::min(impl_->write_concurrency, jobs.size()));
        // Tasks borrow caller input and slot state, including while queued.
        // Never unwind past that input until every submitted task has stopped.
        struct DrainWrites {
            std::vector<Slot>& slots;
            ~DrainWrites() {
                for (auto& slot : slots)
                    if (slot.future.valid()) slot.future.wait();
            }
        } drain{slots};
        auto collect = [&](PutBatchResult batch) {
            if (batch.results.size() != batch.request_indices.size()) {
                batch.results = Errors<void>(batch.request_indices.size(),
                                             ErrorCode::INTERNAL_ERROR);
            }
            size_t batch_successes = 0;
            for (size_t i = 0; i < batch.results.size(); ++i) {
                const size_t request_index = batch.request_indices[i];
                // Match memory Put: an existing key is a successful no-op.
                // Preserve replacement conflicts for explicit Upsert.
                const bool already_exists =
                    !batch.results[i] &&
                    batch.results[i].error() ==
                        ErrorCode::OBJECT_ALREADY_EXISTS &&
                    !requests[request_index].replace_existing;
                if (batch.results[i] || already_exists) {
                    ++batch_successes;
                    impl_->Observe(
                        "put", batch.target, "ok",
                        already_exists ? 0 : request_sizes[request_index],
                        batch.latency_us);
                    results[request_index] = {};
                    if (auto* layout = requests[request_index].written_layout) {
                        if (already_exists) {
                            existing_layouts.push_back(request_index);
                        } else {
                            const auto size = request_sizes[request_index];
                            const auto limit = impl_->targets[batch.target]
                                                   ->driver->MaxValueSize();
                            *layout = {size, impl_->targets.size() == 1
                                                 ? std::min(size, limit)
                                                 : 0};
                        }
                    }
                    done[request_index] = true;
                    --remaining;
                    continue;
                }

                const bool expired = std::chrono::steady_clock::now() >=
                                     deadlines[request_index];
                const ErrorCode error =
                    expired && IsKvcsTransientError(batch.results[i].error())
                        ? ErrorCode::RPC_TIMEOUT
                        : batch.results[i].error();
                impl_->Observe("put", batch.target, "error", 0,
                               batch.latency_us);
                LogKvcsIoError("put", impl_->targets[batch.target]->id,
                               impl_->targets[batch.target]->mountpoint_index,
                               error);
                if (IsKvcsTransientError(error) && !expired) {
                    if (!first_errors[request_index]) {
                        first_errors[request_index] = error;
                    }
                } else {
                    results[request_index] = tl::make_unexpected(error);
                    done[request_index] = true;
                    --remaining;
                }
            }
            impl_->ObserveBatch(
                "put", batch.target,
                BatchResultLabel(batch_successes, batch.results.size()),
                batch.results.size(), batch.latency_us);
            impl_->ObserveJob(
                "put", batch.target,
                BatchResultLabel(batch_successes, batch.results.size()),
                batch.results.size(), batch.bytes, batch.queue_us,
                batch.latency_us, batch.total_us);
        };
        size_t next_job = 0, active = 0;
        try {
            while (next_job < jobs.size() || active) {
                size_t ready = slots.size(), available = slots.size();
                bool admitted = false;
                {
                    std::unique_lock lock(impl_->writes_mutex);
                    auto actionable = [&] {
                        for (size_t i = 0; i < slots.size(); ++i) {
                            if (slots[i].ready) {
                                ready = i;
                                return true;
                            }
                            if (!slots[i].future.valid()) available = i;
                        }
                        return next_job < jobs.size() &&
                               (jobs[next_job].error ||
                                std::chrono::steady_clock::now() >=
                                    jobs[next_job].deadline ||
                                (available != slots.size() &&
                                 impl_->writes_inflight <
                                     impl_->write_concurrency));
                    };
                    if (next_job < jobs.size()) {
                        impl_->writes_changed.wait_until(
                            lock, jobs[next_job].deadline, actionable);
                    } else {
                        impl_->writes_changed.wait(lock, actionable);
                    }
                    if (ready != slots.size()) {
                        slots[ready].ready = false;
                    } else if (!jobs[next_job].error &&
                               std::chrono::steady_clock::now() <
                                   jobs[next_job].deadline) {
                        ++impl_->writes_inflight;
                        admitted = true;
                    }
                }
                // Do not hold the admission mutex while waiting on a future.
                if (ready != slots.size()) {
                    auto batch = slots[ready].future.get();
                    --active;
                    collect(std::move(batch));
                    continue;
                }
                auto job = std::move(jobs[next_job++]);
                if (!admitted) {
                    const auto total = ElapsedUs(job.created);
                    auto errors = Errors<void>(
                        job.indices.size(),
                        job.error.value_or(ErrorCode::RPC_TIMEOUT));
                    collect({job.target, std::move(job.indices),
                             std::move(errors), 0, total, total, job.bytes});
                    continue;
                }
                auto& slot = slots[available];
                try {
                    // Admission precedes task construction and borrowing input.
                    slot.future = impl_->io_workers->submit(
                        [this, job, &kvcs_requests, &slot]() mutable {
                            struct Finish {
                                Impl& impl;
                                Slot& slot;
                                ~Finish() {
                                    std::lock_guard lock(impl.writes_mutex);
                                    --impl.writes_inflight;
                                    slot.ready = true;
                                    impl.writes_changed.notify_all();
                                }
                            } finish{*impl_, slot};
                            const auto start = std::chrono::steady_clock::now();
                            const auto queue_us = ElapsedUs(job.created);
                            KvcsPutResults put;
                            try {
                                if (start >= job.deadline) {
                                    put = Errors<void>(job.indices.size(),
                                                       ErrorCode::RPC_TIMEOUT);
                                } else {
                                    std::vector<KvcsPutRequest> batch;
                                    batch.reserve(job.indices.size());
                                    for (const auto index : job.indices)
                                        batch.push_back(kvcs_requests[index]);
                                    put = BatchPutKvcsObjects(
                                        *impl_->targets[job.target]->driver,
                                        batch, job.deadline);
                                }
                            } catch (...) {
                                put = Errors<void>(job.indices.size(),
                                                   ErrorCode::INTERNAL_ERROR);
                            }
                            return PutBatchResult{
                                job.target,     std::move(job.indices),
                                std::move(put), ElapsedUs(start),
                                queue_us,       ElapsedUs(job.created),
                                job.bytes};
                        });
                    ++active;
                } catch (...) {
                    {
                        std::lock_guard lock(impl_->writes_mutex);
                        --impl_->writes_inflight;
                        impl_->writes_changed.notify_all();
                    }
                    const auto total = ElapsedUs(job.created);
                    auto errors = Errors<void>(job.indices.size(),
                                               ErrorCode::INTERNAL_ERROR);
                    collect({job.target, std::move(job.indices),
                             std::move(errors), 0, total, total, job.bytes});
                }
            }
        } catch (...) {
            return IoErrors(requests.size(), ErrorCode::INTERNAL_ERROR);
        }
    }
    if (!existing_layouts.empty()) {
        std::vector<ObjectKey> keys;
        keys.reserve(existing_layouts.size());
        for (const auto i : existing_layouts)
            keys.push_back(requests[i].logical_key);
        const auto layouts = QueryKvcsCore(keys, impl_->OperationDeadline(),
                                           ObjectStorageQueryMode::kMetadata);
        for (size_t j = 0; j < keys.size(); ++j) {
            if (!layouts[j] || !layouts[j]->layout_known ||
                !ValidateKvcsManifest(*layouts[j]))
                continue;
            const auto& layout = *layouts[j];
            *requests[existing_layouts[j]].written_layout = {
                layout.total_size,
                impl_->targets.size() == 1 ? layout.shards.front().size : 0};
        }
    }
    return results;
}

KvcsManifestResults KvcsObjectStorageAdapter::BatchQueryKvcs(
    std::span<const ObjectKey> logical_keys,
    std::optional<std::chrono::steady_clock::time_point> deadline,
    ObjectStorageQueryMode mode) {
    if (!initialized_ || !impl_)
        return Errors<KvcsManifest>(logical_keys.size(),
                                    ErrorCode::INTERNAL_ERROR);
    try {
        if (!impl_->cache_enabled) {
            auto results = QueryKvcsCore(logical_keys, deadline, mode);
            for (const auto& result : results) {
                if (result)
                    ++impl_->query_hits;
                else if (result.error() == ErrorCode::OBJECT_NOT_FOUND)
                    ++impl_->query_misses;
            }
            return results;
        }
        return impl_->QueryKeys(*this, logical_keys, deadline, mode);
    } catch (...) {
        return Errors<KvcsManifest>(logical_keys.size(),
                                    ErrorCode::INTERNAL_ERROR);
    }
}

KvcsManifestResults KvcsObjectStorageAdapter::Impl::QueryKeys(
    KvcsObjectStorageAdapter& adapter, std::span<const ObjectKey> keys,
    std::optional<Clock::time_point> deadline, ObjectStorageQueryMode mode,
    std::span<const std::shared_ptr<Entry>> pinned, bool count_logical) {
    const auto until = std::min(deadline.value_or(Clock::time_point::max()),
                                OperationDeadline());
    KvcsManifestResults results =
        Errors<KvcsManifest>(keys.size(), ErrorCode::INVALID_PARAMS);
    TrackedBytes result_bytes(metadata);
    size_t result_size =
        results.capacity() * sizeof(KvcsManifestResults::value_type);
    result_bytes.Set(result_size);
    struct Consumer {
        std::shared_ptr<Entry> entry;
        std::shared_ptr<Query> query;
        std::shared_ptr<Data> data;
        bool done = false;
    };
    std::vector<Consumer, Allocator<Consumer>> consumers(
        keys.size(), Allocator<Consumer>(metadata));
    auto waiter = Make<Waiter>(metadata);
    size_t remaining = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!adapter.EncodeKey(keys[i])) continue;
        std::lock_guard lock(pool_mutex);
        consumers[i].entry = pinned.empty() ? FindOrCreate(keys[i]) : pinned[i];
        ++remaining;
    }
    using QueryWork = std::vector<QueryOwner, Allocator<QueryOwner>>;
    QueryWork leaders{Allocator<QueryOwner>(metadata)};
    const auto consume = [&](size_t i) {
        auto& consumer = consumers[i];
        if (!consumer.entry || consumer.done) return;
        std::lock_guard lock(pool_mutex);
        const auto& entry = consumer.entry;
        const auto finish = [&](tl::expected<KvcsManifest, ErrorCode> result) {
            if (result) result_size += ManifestBytes(*result);
            result_bytes.Set(result_size);
            results[i] = std::move(result);
            consumer.done = true;
            consumer.query.reset();
            consumer.data.reset();
            --remaining;
        };
        if (consumer.data) {
            if (consumer.data->state == Data::State::kReading) {
                if (Clock::now() >= until)
                    finish(tl::unexpected(ErrorCode::RPC_TIMEOUT));
                return;
            }
            if (consumer.data->state == Data::State::kReady) {
                ++pool_ready_hits;
                finish(consumer.data->manifest);
                return;
            }
            if (consumer.data->state == Data::State::kFailed) {
                finish(tl::unexpected(consumer.data->error));
                return;
            }
            consumer.data.reset();
        }
        if (consumer.query) {
            if (!consumer.query->done) {
                if (Clock::now() >= until)
                    finish(tl::unexpected(ErrorCode::RPC_TIMEOUT));
                return;
            }
            if (!consumer.query->result ||
                Satisfies(*consumer.query->result, consumer.query->mode,
                          mode)) {
                finish(consumer.query->result);
                return;
            }
            consumer.query.reset();
        }
        if (entry->data && entry->data->state == Data::State::kReady) {
            ++pool_ready_hits;
            finish(entry->data->manifest);
            return;
        }
        if (Clock::now() >= until) {
            finish(tl::unexpected(ErrorCode::RPC_TIMEOUT));
            return;
        }
        auto query = entry->query;
        if (query && query->done &&
            (query->result
                 ? (Reading(*entry) || Clock::now() < query->expires) &&
                       Satisfies(*query->result, query->mode, mode)
                 : query->result.error() == ErrorCode::OBJECT_NOT_FOUND &&
                       Clock::now() < query->expires)) {
            ++pool_query_hits;
            finish(query->result);
            return;
        }
        if (Reading(*entry) && query && query->done && query->result &&
            mode == ObjectStorageQueryMode::kMetadata &&
            Satisfies(*query->result, query->mode,
                      ObjectStorageQueryMode::kRead)) {
            consumer.data = entry->data;
            consumer.data->subscribers.push_back({waiter, i});
            ++coalesced_exists;
            return;
        }
        if (query && !query->done) {
            ++coalesced_exists;
        } else {
            query = Make<Query>(mode, metadata);
            leaders.push_back({entry, query});
            Unschedule(entry);
            entry->query = query;
        }
        consumer.query = query;
        query->subscribers.push_back({waiter, i});
    };
    const auto submit = [&] {
        if (leaders.empty()) return;
        auto work = Make<QueryWork>(std::move(leaders));
        leaders.clear();
        std::vector<ObjectKey> owned;
        owned.reserve(work->size());
        for (const auto& owner : *work) owned.push_back(owner.entry->key);
        {
            std::lock_guard lock(pool_mutex);
            ++queries_inflight;
        }
        const auto publish = [this, work](KvcsManifestResults queried) {
            if (queried.size() != work->size())
                queried = Errors<KvcsManifest>(work->size(),
                                               ErrorCode::INTERNAL_ERROR);
            PublishQueries(*work, std::move(queried));
            {
                std::lock_guard lock(pool_mutex);
                --queries_inflight;
                queries_drained.notify_one();
            }
        };
        try {
            adapter.QueryKvcsCoreAsync(std::move(owned), OperationDeadline(),
                                       mode, publish);
        } catch (...) {
            publish(
                Errors<KvcsManifest>(work->size(), ErrorCode::INTERNAL_ERROR));
        }
    };
    for (size_t i = 0; i < consumers.size(); ++i) consume(i);
    submit();
    while (remaining) {
        const auto ready = waiter->Wait(until);
        if (ready.empty() && Clock::now() >= until) {
            for (size_t i = 0; i < consumers.size(); ++i) consume(i);
            break;
        }
        for (const size_t index : ready) consume(index);
        submit();
    }
    if (count_logical) {
        for (const auto& result : results) {
            if (result)
                ++query_hits;
            else if (result.error() == ErrorCode::OBJECT_NOT_FOUND)
                ++query_misses;
        }
    }
    return results;
}

void KvcsObjectStorageAdapter::QueryKvcsCoreAsync(
    std::vector<ObjectKey> logical_keys,
    std::optional<std::chrono::steady_clock::time_point> deadline,
    ObjectStorageQueryMode mode, KvcsDriver::QueryCallback completed) {
    struct Request : std::enable_shared_from_this<Request> {
        KvcsObjectStorageAdapter& adapter;
        std::vector<ObjectKey> keys;
        std::vector<ObjectKey> encoded;
        std::vector<std::vector<size_t>> candidates;
        std::vector<bool> done;
        std::vector<std::optional<ErrorCode>> errors;
        KvcsManifestResults results;
        std::optional<Impl::Clock::time_point> deadline;
        ObjectStorageQueryMode mode;
        KvcsDriver::QueryCallback completed;
        std::mutex mutex;
        size_t remaining = 0;
        size_t pending = 0;
        Impl::TrackedBytes bytes;
        Request(KvcsObjectStorageAdapter& owner, std::vector<ObjectKey> input,
                std::optional<Impl::Clock::time_point> until,
                ObjectStorageQueryMode kind, KvcsDriver::QueryCallback callback)
            : adapter(owner),
              keys(std::move(input)),
              candidates(keys.size()),
              done(keys.size(), true),
              errors(keys.size()),
              results(
                  Errors<KvcsManifest>(keys.size(), ErrorCode::INVALID_PARAMS)),
              deadline(until),
              mode(kind),
              completed(std::move(callback)),
              bytes(owner.impl_->cache_enabled
                        ? owner.impl_->metadata
                        : std::make_shared<Impl::MemoryStats>()) {
            encoded.reserve(keys.size());
            for (size_t i = 0; i < keys.size(); ++i) {
                auto key = adapter.EncodeKey(keys[i]);
                encoded.push_back(key ? std::move(*key) : std::string{});
                if (key) {
                    candidates[i] = adapter.impl_->TargetOrder(encoded.back());
                    done[i] = false;
                    ++remaining;
                }
            }
            Account();
        }
        void Account() {
            size_t amount =
                keys.capacity() * sizeof(ObjectKey) +
                encoded.capacity() * sizeof(ObjectKey) +
                candidates.capacity() * sizeof(std::vector<size_t>) +
                errors.capacity() * sizeof(std::optional<ErrorCode>) +
                results.capacity() * sizeof(KvcsManifestResults::value_type) +
                done.capacity() / 8;
            for (const auto& key : keys) amount += Impl::StringBytes(key);
            for (const auto& key : encoded) amount += Impl::StringBytes(key);
            for (const auto& group : candidates)
                amount += group.capacity() * sizeof(size_t);
            for (const auto& result : results)
                if (result) amount += Impl::ManifestBytes(*result);
            bytes.Set(amount);
        }
        void Run() {
            std::vector<std::vector<size_t>> groups;
            {
                std::lock_guard lock(mutex);
                const auto unavailable = adapter.impl_->BuildTargetGroups(
                    candidates, done, remaining, groups);
                for (const auto index : unavailable)
                    results[index] = tl::unexpected(
                        errors[index].value_or(ErrorCode::OBJECT_NOT_FOUND));
                pending = std::count_if(
                    groups.begin(), groups.end(),
                    [](const auto& group) { return !group.empty(); });
            }
            if (pending == 0) {
                auto output = std::move(results);
                Account();
                completed(std::move(output));
                return;
            }
            auto self = this->shared_from_this();
            for (size_t target = 0; target < groups.size(); ++target) {
                if (groups[target].empty()) continue;
                auto indices = std::move(groups[target]);
                std::vector<ObjectKey> input;
                input.reserve(indices.size());
                for (const auto index : indices)
                    input.push_back(encoded[index]);
                const auto start = Impl::Clock::now();
                BatchQueryKvcsObjectsAsync(
                    *adapter.impl_->targets[target]->driver, std::move(input),
                    deadline, mode,
                    [self, target, indices = std::move(indices),
                     start](KvcsManifestResults queried) mutable {
                        const auto latency = ElapsedUs(start);
                        size_t successes = 0;
                        bool next = false;
                        {
                            std::lock_guard lock(self->mutex);
                            for (size_t j = 0; j < indices.size(); ++j) {
                                const auto index = indices[j];
                                auto& query = queried[j];
                                if (query || query.error() ==
                                                 ErrorCode::OBJECT_NOT_FOUND)
                                    ++successes;
                                self->adapter.impl_->Observe(
                                    "query", target,
                                    query ? "hit"
                                    : query.error() ==
                                            ErrorCode::OBJECT_NOT_FOUND
                                        ? "miss"
                                        : "error",
                                    query ? query->total_size : 0, latency);
                                if (query) {
                                    query->logical_key = self->keys[index];
                                    self->results[index] = std::move(query);
                                    self->done[index] = true;
                                    --self->remaining;
                                } else if (ShouldTryNextTarget(query.error())) {
                                    if (query.error() !=
                                            ErrorCode::OBJECT_NOT_FOUND &&
                                        !self->errors[index])
                                        self->errors[index] = query.error();
                                } else {
                                    self->results[index] =
                                        tl::unexpected(query.error());
                                    self->done[index] = true;
                                    --self->remaining;
                                }
                            }
                            self->Account();
                            self->adapter.impl_->ObserveBatch(
                                "query", target,
                                BatchResultLabel(successes, indices.size()),
                                indices.size(), latency);
                            next = --self->pending == 0;
                        }
                        if (next) self->Run();
                    });
            }
        }
    };
    if (!initialized_ || !impl_) {
        completed(Errors<KvcsManifest>(logical_keys.size(),
                                       ErrorCode::INTERNAL_ERROR));
        return;
    }
    auto request =
        impl_->cache_enabled
            ? impl_->Make<Request>(*this, std::move(logical_keys), deadline,
                                   mode, std::move(completed))
            : std::make_shared<Request>(*this, std::move(logical_keys),
                                        deadline, mode, std::move(completed));
    request->Run();
}

std::string KvcsObjectStorageAdapter::PhysicalProbeBackendId() const {
    return initialized_ && impl_ ? impl_->physical_backend_id : std::string{};
}

std::vector<tl::expected<bool, ErrorCode>>
KvcsObjectStorageAdapter::BatchProbePhysical(
    std::span<const KvcsProbeObject> logical_keys,
    std::chrono::steady_clock::time_point deadline) {
    if (!initialized_ || !impl_)
        return Errors<bool>(logical_keys.size(), ErrorCode::INTERNAL_ERROR);
    if (PhysicalProbeBackendId().empty())
        return Errors<bool>(logical_keys.size(), ErrorCode::NOT_SUPPORTED);
    // At most one top-level sweep batch borrows this adapter. Waiters keep
    // their input at the caller, never in a descriptor queue or the GET pool.
    const auto created = std::chrono::steady_clock::now();
    ++impl_->probe_queued;
    std::unique_lock admission(impl_->probe_mutex);
    const bool admitted = impl_->probe_changed.wait_until(
        admission, deadline, [this] { return !impl_->probe_active; });
    --impl_->probe_queued;
    impl_->probe_queue_us += ElapsedUs(created);
    if (!admitted || std::chrono::steady_clock::now() >= deadline) {
        ++impl_->probe_batches;
        impl_->probe_total_us += ElapsedUs(created);
        return Errors<bool>(logical_keys.size(), ErrorCode::RPC_TIMEOUT);
    }
    impl_->probe_active = true;
    impl_->probe_inflight = 1;
    admission.unlock();
    struct ReleaseProbe {
        Impl& impl;
        std::chrono::steady_clock::time_point created;
        ~ReleaseProbe() {
            std::lock_guard lock(impl.probe_mutex);
            ++impl.probe_batches;
            impl.probe_total_us += ElapsedUs(created);
            impl.probe_inflight = 0;
            impl.probe_active = false;
            impl.probe_changed.notify_all();
        }
    } release{*impl_, created};
    std::vector<tl::expected<bool, ErrorCode>> results(
        logical_keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    std::vector<KvcsProbeObject> encoded(logical_keys.size());
    std::vector<std::vector<size_t>> candidates(logical_keys.size());
    std::vector<bool> done(logical_keys.size(), true);
    std::vector<std::optional<ErrorCode>> first_errors(logical_keys.size());
    size_t remaining = 0;
    for (size_t i = 0; i < logical_keys.size(); ++i) {
        auto key = EncodeKey(logical_keys[i].key);
        if (!key) continue;
        encoded[i] = {std::move(*key), logical_keys[i].object_size,
                      logical_keys[i].chunk_size};
        candidates[i] = impl_->TargetOrder(encoded[i].key);
        done[i] = false;
        ++remaining;
    }
    // No pool/coordinator lookups: a ready local buffer or cached manifest
    // cannot prove the physical record is still present. Probe all candidate
    // replicas before declaring a miss; a valid replica wins over other errors.
    while (remaining) {
        if (std::chrono::steady_clock::now() >= deadline) {
            for (size_t i = 0; i < done.size(); ++i)
                if (!done[i])
                    results[i] = tl::unexpected(ErrorCode::RPC_TIMEOUT);
            break;
        }
        std::vector<std::vector<size_t>> groups;
        auto exhausted =
            impl_->BuildTargetGroups(candidates, done, remaining, groups);
        for (size_t i : exhausted)
            results[i] = first_errors[i] ? tl::expected<bool, ErrorCode>(
                                               tl::unexpected(*first_errors[i]))
                                         : tl::expected<bool, ErrorCode>(false);
        for (size_t target = 0; target < groups.size(); ++target) {
            auto& driver = *impl_->targets[target]->driver;
            const auto& indices = groups[target];
            if (indices.empty()) continue;
            // Pass the complete target batch. The driver owns probe-native
            // splitting and bounded parallelism, independent of business rings.
            const size_t count = indices.size();
            std::vector<KvcsProbeObject> keys;
            keys.reserve(count);
            for (const auto index : indices) keys.push_back(encoded[index]);
            auto probes = Errors<bool>(count, ErrorCode::INTERNAL_ERROR);
            try {
                if (std::chrono::steady_clock::now() >= deadline)
                    probes = Errors<bool>(count, ErrorCode::RPC_TIMEOUT);
                else
                    probes = driver.BatchProbePhysical(keys, deadline);
            } catch (...) {
                probes = Errors<bool>(count, ErrorCode::INTERNAL_ERROR);
            }
            if (probes.size() != count)
                probes = Errors<bool>(count, ErrorCode::INTERNAL_ERROR);
            if (std::chrono::steady_clock::now() >= deadline)
                probes = Errors<bool>(count, ErrorCode::RPC_TIMEOUT);
            for (size_t j = 0; j < count; ++j) {
                const size_t index = indices[j];
                if (probes[j] && *probes[j]) {
                    results[index] = true;
                    done[index] = true;
                    --remaining;
                } else if (!probes[j] && !first_errors[index]) {
                    first_errors[index] = probes[j].error();
                }
            }
        }
    }
    return results;
}

KvcsManifestResults KvcsObjectStorageAdapter::QueryKvcsCore(
    std::span<const ObjectKey> logical_keys,
    std::optional<std::chrono::steady_clock::time_point> deadline,
    ObjectStorageQueryMode mode) {
    auto promise = std::make_shared<std::promise<KvcsManifestResults>>();
    auto future = promise->get_future();
    QueryKvcsCoreAsync(
        std::vector<ObjectKey>(logical_keys.begin(), logical_keys.end()),
        deadline, mode, [promise](KvcsManifestResults results) {
            promise->set_value(std::move(results));
        });
    return future.get();
}

void KvcsObjectStorageAdapter::Impl::RunReads(KvcsObjectStorageAdapter& adapter,
                                              ReadWork owners) {
    try {
        std::vector<ObjectKey> keys;
        std::vector<std::shared_ptr<Entry>, Allocator<std::shared_ptr<Entry>>>
            pinned{Allocator<std::shared_ptr<Entry>>(metadata)};
        keys.reserve(owners.size());
        pinned.reserve(owners.size());
        for (const auto& owner : owners) {
            keys.push_back(owner.entry->key);
            pinned.push_back(owner.entry);
        }
        TrackedBytes key_bytes(metadata);
        size_t bytes = keys.capacity() * sizeof(ObjectKey);
        for (const auto& key : keys) bytes += StringBytes(key);
        key_bytes.Set(bytes);
        auto queried = QueryKeys(adapter, keys, std::nullopt,
                                 ObjectStorageQueryMode::kRead, pinned, false);
        TrackedBytes query_bytes(metadata);
        bytes = queried.capacity() * sizeof(KvcsManifestResults::value_type);
        for (const auto& result : queried)
            if (result) bytes += ManifestBytes(*result);
        query_bytes.Set(bytes);
        pinned.clear();
        std::vector<KvcsGetRequest, Allocator<KvcsGetRequest>> reads{
            Allocator<KvcsGetRequest>(metadata)};
        std::vector<KvcsManifestResults::value_type,
                    Allocator<KvcsManifestResults::value_type>>
            layouts{Allocator<KvcsManifestResults::value_type>(metadata)};
        std::vector<size_t, Allocator<size_t>> indices{
            Allocator<size_t>(metadata)};
        for (size_t i = 0; i < owners.size(); ++i) {
            auto& owner = owners[i];
            auto& data = owner.data;
            data->query_hit = queried[i].has_value();
            data->query_miss = !queried[i] && queried[i].error() ==
                                                  ErrorCode::OBJECT_NOT_FOUND;
            if (!queried[i]) {
                PublishData(owner, tl::unexpected(queried[i].error()));
                owner = {};
                continue;
            }
            data->SetManifest(*queried[i]);
            data->exact_destination = data->manifest.layout_known;
            indices.push_back(i);
            layouts.push_back(std::move(queried[i]));
            reads.push_back(
                {.logical_key = owner.entry->key,
                 .prepare = [this,
                             weak = std::weak_ptr<Data>(data)](size_t size)
                     -> tl::expected<std::vector<Slice>, ErrorCode> {
                     auto data = weak.lock();
                     if (!data)
                         return tl::unexpected(ErrorCode::INTERNAL_ERROR);
                     if (!data->payload || data->payload->size != size) {
                         data->payload.reset();
                         data->payload = Allocate(size);
                     }
                     if (!data->payload) {
                         data->bypass = true;
                         return tl::unexpected(ErrorCode::INVALID_PARAMS);
                     }
                     return std::vector<Slice>{
                         {data->payload->bytes.get(), size}};
                 },
                 .actual_size = &data->size});
        }
        const auto publish = [&](size_t j,
                                 const tl::expected<void, ErrorCode>& result) {
            auto& owner = owners[indices[j]];
            if (!owner.data) return;
            PublishData(owner, result);
            owner = {};
        };
        auto fetched = adapter.ReadKvcsBatches(reads, layouts, publish);
        for (size_t j = 0; j < indices.size(); ++j)
            if (owners[indices[j]].data) publish(j, fetched[j]);
    } catch (...) {
        for (const auto& owner : owners)
            if (owner.data)
                PublishData(owner, tl::unexpected(ErrorCode::INTERNAL_ERROR));
    }
}

KvcsGetResults KvcsObjectStorageAdapter::BatchGetKvcsWithManifests(
    std::span<const KvcsGetRequest> requests,
    std::span<const tl::expected<KvcsManifest, ErrorCode>> manifests) {
    if (!initialized_ || !impl_)
        return Errors<void>(requests.size(), ErrorCode::INTERNAL_ERROR);
    if (!manifests.empty() && requests.size() != manifests.size())
        return Errors<void>(requests.size(), ErrorCode::INVALID_PARAMS);
    const auto until = impl_->OperationDeadline();
    auto results = BatchGetKvcsWithManifestsCore(requests, manifests, until);
    std::vector<size_t> indices;
    std::vector<ObjectKey> keys;
    std::vector<KvcsGetRequest> retry;
    for (size_t i = 0; i < manifests.size(); ++i) {
        if (!manifests[i] || !manifests[i]->from_kvcs_index || results[i])
            continue;
        const auto error = results[i].error();
        if (error != ErrorCode::OBJECT_NOT_FOUND &&
            error != ErrorCode::KVCS_INCOMPLETE &&
            error != ErrorCode::FILE_READ_FAIL)
            continue;
        indices.push_back(i);
        keys.push_back(requests[i].logical_key);
        retry.push_back(requests[i]);
    }
    if (keys.empty()) return results;

    // Revalidate against KVCS before treating an indexed layout failure as a
    // miss.
    const auto layouts =
        QueryKvcsCore(keys, until, ObjectStorageQueryMode::kRead);
    auto retried = ReadKvcsBatches(
        retry, layouts, [](size_t, const tl::expected<void, ErrorCode>&) {},
        until);
    for (size_t i = 0; i < indices.size(); ++i) {
        if (layouts[i] && !retried[i] &&
            retried[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
            retried[i] = tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
        }
        results[indices[i]] = std::move(retried[i]);
    }
    return results;
}

KvcsGetResults KvcsObjectStorageAdapter::BatchGetKvcsWithManifestsCore(
    std::span<const KvcsGetRequest> requests,
    std::span<const tl::expected<KvcsManifest, ErrorCode>> manifests,
    std::chrono::steady_clock::time_point until) {
    if (!impl_->cache_enabled) {
        std::vector<ObjectKey> keys;
        std::vector<size_t> indices;
        for (size_t i = 0; i < requests.size(); ++i) {
            if (manifests.empty() ||
                (manifests[i] && manifests[i]->from_kvcs_index &&
                 !manifests[i]->layout_known &&
                 !manifests[i]->single_part_known &&
                 manifests[i]->logical_key == requests[i].logical_key)) {
                keys.push_back(requests[i].logical_key);
                indices.push_back(i);
            }
        }
        KvcsManifestResults resolved;
        if (!keys.empty()) {
            resolved.assign(manifests.begin(), manifests.end());
            resolved.resize(requests.size());
            auto queried =
                QueryKvcsCore(keys, until, ObjectStorageQueryMode::kRead);
            for (size_t i = 0; i < queried.size(); ++i) {
                if (manifests.empty()) {
                    if (queried[i])
                        ++impl_->query_hits;
                    else if (queried[i].error() == ErrorCode::OBJECT_NOT_FOUND)
                        ++impl_->query_misses;
                }
                resolved[indices[i]] = std::move(queried[i]);
            }
            manifests = resolved;
        }
        return ReadKvcsBatches(
            requests, manifests,
            [](size_t, const tl::expected<void, ErrorCode>&) {}, until);
    }

    Impl::ReadWork leaders{Impl::Allocator<Impl::ReadOwner>(impl_->metadata)};
    std::vector<std::shared_ptr<Impl::Data>,
                Impl::Allocator<std::shared_ptr<Impl::Data>>>
        consumers(requests.size(), Impl::Allocator<std::shared_ptr<Impl::Data>>(
                                       impl_->metadata));
    std::vector<std::weak_ptr<Impl::Entry>,
                Impl::Allocator<std::weak_ptr<Impl::Entry>>>
        consumer_entries(
            requests.size(),
            Impl::Allocator<std::weak_ptr<Impl::Entry>>(impl_->metadata));
    KvcsGetResults results =
        Errors<void>(requests.size(), ErrorCode::INVALID_PARAMS);
    std::vector<KvcsGetRequest, Impl::Allocator<KvcsGetRequest>> bypass_reads{
        Impl::Allocator<KvcsGetRequest>(impl_->metadata)};
    std::vector<KvcsManifestResults::value_type,
                Impl::Allocator<KvcsManifestResults::value_type>>
        bypass_layouts{
            Impl::Allocator<KvcsManifestResults::value_type>(impl_->metadata)};
    std::vector<size_t, Impl::Allocator<size_t>> bypass_indices{
        Impl::Allocator<size_t>(impl_->metadata)};
    size_t remaining = 0;
    leaders.reserve(requests.size());
    auto waiter = impl_->Make<Impl::Waiter>(impl_->metadata);
    const auto submit = [&] {
        if (leaders.empty()) return;
        auto work = impl_->Make<Impl::ReadWork>(std::move(leaders));
        try {
            impl_->read_coordinators.Submit([this, work]() mutable {
                impl_->RunReads(*this, std::move(*work));
            });
        } catch (...) {
            for (const auto& owner : *work) {
                owner.data->bypass = true;
                impl_->PublishData(owner, {});
            }
        }
        leaders.clear();
    };
    try {
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& request = requests[i];
            if (!EncodeKey(request.logical_key)) continue;
            if (!manifests.empty() && manifests[i] &&
                (manifests[i]->logical_key != request.logical_key ||
                 (manifests[i]->layout_known &&
                  !ValidateKvcsManifest(*manifests[i]))))
                continue;
            {
                std::lock_guard lock(impl_->pool_mutex);
                auto entry = impl_->FindOrCreate(request.logical_key);
                consumer_entries[i] = entry;
                if (entry->data) {
                    consumers[i] = entry->data;
                    if (entry->data->state == Impl::Data::State::kReady)
                        ++impl_->pool_ready_hits;
                    else
                        ++impl_->coalesced_reads;
                } else {
                    if (!manifests.empty() && !manifests[i]) {
                        results[i] = tl::unexpected(manifests[i].error());
                        if (!entry->query) impl_->Drop(entry);
                        continue;
                    }
                    if (entry->query && entry->query->done &&
                        entry->query->expires <= Impl::Clock::now()) {
                        impl_->Unschedule(entry);
                        entry->query.reset();
                    }
                    auto data = impl_->Make<Impl::Data>(impl_->metadata);
                    leaders.push_back({entry, data});
                    entry->data = data;
                    consumers[i] = std::move(data);
                    if (!manifests.empty() &&
                        (!manifests[i]->from_kvcs_index ||
                         manifests[i]->layout_known ||
                         manifests[i]->single_part_known) &&
                        (!entry->query ||
                         (entry->query->done &&
                          (!entry->query->result ||
                           !Impl::Satisfies(*entry->query->result,
                                            entry->query->mode,
                                            ObjectStorageQueryMode::kRead))))) {
                        const auto& hint = *manifests[i];
                        impl_->Unschedule(entry);
                        auto query = impl_->Make<Impl::Query>(
                            ObjectStorageQueryMode::kRead, impl_->metadata);
                        query->SetResult(hint);
                        query->done = true;
                        entry->query = std::move(query);
                    }
                }
                if (consumers[i]->state == Impl::Data::State::kReading)
                    consumers[i]->subscribers.push_back({waiter, i});
                else
                    waiter->Notify(i);
                ++remaining;
            }
        }
        submit();
        while (remaining) {
            const auto completed = waiter->Wait(until);
            if (completed.empty() && Impl::Clock::now() >= until) {
                for (size_t i = 0; i < consumers.size(); ++i)
                    if (consumers[i]) {
                        results[i] = tl::unexpected(ErrorCode::RPC_TIMEOUT);
                        consumers[i].reset();
                    }
                break;
            }
            for (const auto ready : completed) {
                if (!consumers[ready]) continue;
                auto data = std::move(consumers[ready]);
                --remaining;
                if (manifests.empty()) {
                    if (data->query_hit) ++impl_->query_hits;
                    if (data->query_miss) ++impl_->query_misses;
                }
                if (data->state == Impl::Data::State::kBypass) {
                    bypass_indices.push_back(ready);
                    bypass_reads.push_back(requests[ready]);
                    if (data->query_hit)
                        bypass_layouts.emplace_back(data->manifest);
                    else
                        bypass_layouts.emplace_back(
                            tl::unexpected(ErrorCode::KVCS_UNAVAILABLE));
                    continue;
                }
                const bool failed = data->state == Impl::Data::State::kFailed;
                if (failed && !data->manifest.layout_known) {
                    results[ready] = tl::unexpected(data->error);
                    continue;
                }
                try {
                    const auto& request = requests[ready];
                    const size_t size =
                        failed ? data->manifest.total_size : data->size;
                    auto destination =
                        request.prepare
                            ? request.prepare(size)
                            : tl::expected<std::vector<Slice>, ErrorCode>(
                                  request.destination_slices);
                    if (!destination ||
                        !ReadDestinationFits(*destination, size,
                                             data->exact_destination)) {
                        results[ready] = tl::unexpected(
                            destination ? ErrorCode::INVALID_PARAMS
                                        : destination.error());
                        continue;
                    }
                    if (failed) {
                        results[ready] = tl::unexpected(data->error);
                        continue;
                    }
                    results[ready] =
                        data->size == 0
                            ? tl::expected<void, ErrorCode>{}
                            : CopySlicesMaybeDevice(
                                  *destination,
                                  {{data->payload->bytes.get(), data->size}},
                                  data->size, "KVCS pool read");
                    if (results[ready] && request.actual_size)
                        *request.actual_size = data->size;
                } catch (...) {
                    results[ready] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
                }
            }
        }
        if (!bypass_reads.empty()) {
            std::vector<ObjectKey> missing;
            std::vector<size_t> missing_indices;
            std::vector<std::shared_ptr<Impl::Entry>> pinned;
            std::vector<std::shared_ptr<Impl::Entry>> entries(
                bypass_reads.size());
            for (size_t i = 0; i < bypass_layouts.size(); ++i) {
                entries[i] = consumer_entries[bypass_indices[i]].lock();
                if (!bypass_layouts[i]) {
                    std::lock_guard lock(impl_->pool_mutex);
                    if (!entries[i])
                        entries[i] =
                            impl_->FindOrCreate(bypass_reads[i].logical_key);
                    pinned.push_back(entries[i]);
                    missing.push_back(bypass_reads[i].logical_key);
                    missing_indices.push_back(i);
                }
            }
            auto queried = impl_->QueryKeys(*this, missing, until,
                                            ObjectStorageQueryMode::kRead,
                                            pinned, manifests.empty());
            for (size_t i = 0; i < missing.size(); ++i)
                bypass_layouts[missing_indices[i]] = std::move(queried[i]);
            pinned.clear();
            std::vector<uint8_t> consumer_failed(bypass_reads.size(), 0);
            for (size_t i = 0; i < bypass_reads.size(); ++i) {
                if (!bypass_layouts[i]) continue;
                const auto request = bypass_reads[i];
                const bool exact = bypass_layouts[i]->layout_known;
                bypass_reads[i].prepare = [request, exact, i,
                                           &consumer_failed](size_t size)
                    -> tl::expected<std::vector<Slice>, ErrorCode> {
                    try {
                        auto destination =
                            request.prepare
                                ? request.prepare(size)
                                : tl::expected<std::vector<Slice>, ErrorCode>(
                                      request.destination_slices);
                        if (!destination ||
                            !ReadDestinationFits(*destination, size, exact)) {
                            consumer_failed[i] = 1;
                            return tl::unexpected(
                                destination ? ErrorCode::INVALID_PARAMS
                                            : destination.error());
                        }
                        return destination;
                    } catch (...) {
                        consumer_failed[i] = 1;
                        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                };
            }
            const auto completed =
                [&](size_t i, const tl::expected<void, ErrorCode>& result) {
                    if (!result && bypass_layouts[i] && !consumer_failed[i] &&
                        entries[i]) {
                        std::lock_guard lock(impl_->pool_mutex);
                        entries[i]->query.reset();
                        impl_->Drop(entries[i]);
                    }
                    entries[i].reset();
                };
            auto fetched =
                ReadKvcsBatches(bypass_reads, bypass_layouts, completed, until);
            for (size_t i = 0; i < fetched.size(); ++i) {
                completed(i, fetched[i]);
                results[bypass_indices[i]] = std::move(fetched[i]);
            }
        }
    } catch (...) {
        for (const auto& owner : leaders)
            impl_->PublishData(owner,
                               tl::unexpected(ErrorCode::INTERNAL_ERROR));
        return Errors<void>(requests.size(), ErrorCode::INTERNAL_ERROR);
    }
    return results;
}

KvcsGetResults KvcsObjectStorageAdapter::ReadKvcsBatches(
    std::span<const KvcsGetRequest> requests,
    std::span<const tl::expected<KvcsManifest, ErrorCode>> manifests,
    const std::function<void(size_t, const tl::expected<void, ErrorCode>&)>&
        completed,
    std::chrono::steady_clock::time_point deadline, size_t read_window) {
    if (!initialized_ || !impl_)
        return Errors<void>(requests.size(), ErrorCode::INTERNAL_ERROR);
    const size_t concurrency =
        read_window ? std::min(read_window, impl_->io_concurrency)
                    : impl_->io_concurrency;
    if (requests.size() != manifests.size())
        return Errors<void>(requests.size(), ErrorCode::INVALID_PARAMS);
    if (std::chrono::steady_clock::now() >= deadline)
        return Errors<void>(requests.size(), ErrorCode::RPC_TIMEOUT);

    std::vector<size_t> actual_sizes(requests.size(), 0);
    std::vector<KvcsGetRequest> encoded_requests;
    std::vector<KvcsManifest> encoded_manifests;
    std::vector<std::vector<size_t>> candidates(requests.size());
    encoded_requests.reserve(requests.size());
    encoded_manifests.reserve(requests.size());
    KvcsGetResults results =
        Errors<void>(requests.size(), ErrorCode::KVCS_UNAVAILABLE);
    std::vector<bool> done(requests.size(), false);
    std::vector<std::optional<ErrorCode>> first_errors(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        auto key = EncodeKey(requests[i].logical_key);
        if (!key || !manifests[i]) {
            results[i] =
                tl::make_unexpected(key ? manifests[i].error() : key.error());
            done[i] = true;
            encoded_requests.push_back({});
            encoded_manifests.push_back({});
            continue;
        }
        encoded_requests.push_back(requests[i]);
        encoded_requests.back().actual_size = &actual_sizes[i];
        encoded_requests.back().logical_key = std::move(key.value());
        encoded_manifests.push_back(manifests[i].value());
        if (encoded_manifests.back().logical_key == requests[i].logical_key)
            encoded_manifests.back().logical_key =
                encoded_requests.back().logical_key;
        if (encoded_manifests.back().logical_key !=
            encoded_requests.back().logical_key) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            done[i] = true;
            continue;
        }
        candidates[i] = impl_->TargetOrder(encoded_requests.back().logical_key);
    }
    for (size_t i = 0; i < requests.size(); ++i)
        if (done[i]) completed(i, results[i]);

    size_t remaining =
        static_cast<size_t>(std::count(done.begin(), done.end(), false));
    while (remaining != 0) {
        std::vector<std::vector<size_t>> groups;
        const auto unavailable =
            impl_->BuildTargetGroups(candidates, done, remaining, groups);
        for (const size_t index : unavailable) {
            results[index] = tl::make_unexpected(
                first_errors[index].value_or(ErrorCode::OBJECT_NOT_FOUND));
            completed(index, results[index]);
        }
        if (groups.empty()) break;

        struct Job {
            size_t target;
            std::vector<size_t> indices;
            size_t ordinal;
            uint64_t bytes = 0;
            std::chrono::steady_clock::time_point created =
                std::chrono::steady_clock::now();
        };
        std::vector<Job> jobs;
        for (size_t target = 0; target < groups.size(); ++target) {
            const auto& driver = *impl_->targets[target]->driver;
            size_t cap = driver.MaxReadBatchKeys();
            const bool split_for_window = read_window || !cap;
            if (!cap) cap = driver.MaxBatchKeys();
            if (cap && split_for_window) {
                size_t total = 0;
                for (const size_t index : groups[target]) {
                    const auto& layout = encoded_manifests[index];
                    total += layout.layout_known
                                 ? std::max<size_t>(1, layout.total_shard)
                                 : 1;
                }
                // A ring cap is an upper bound, not a required batch size.
                // Small native batches must still expose early completions.
                cap = std::min(
                    cap, std::max<size_t>(1, total / concurrency +
                                                 (total % concurrency != 0)));
            }
            size_t weight = 0;
            size_t ordinal = 0;
            for (const size_t index : groups[target]) {
                const auto& layout = encoded_manifests[index];
                const size_t shards =
                    layout.layout_known
                        ? std::max<size_t>(1, layout.total_shard)
                        : 1;
                // Keep a logical object intact: its result requires all shards.
                if (weight == 0 ||
                    (cap && (weight >= cap || shards > cap - weight))) {
                    jobs.push_back({target, {}, ordinal++});
                    weight = 0;
                }
                jobs.back().indices.push_back(index);
                jobs.back().bytes += std::min(
                    layout.total_size,
                    std::numeric_limits<uint64_t>::max() - jobs.back().bytes);
                weight += shards;
            }
        }
        // Round-robin targets so one large group does not fill the window
        // first.
        std::stable_sort(
            jobs.begin(), jobs.end(),
            [](const Job& a, const Job& b) { return a.ordinal < b.ordinal; });
        struct GetBatchResult {
            size_t target;
            std::vector<size_t> request_indices;
            KvcsGetResults results;
            uint64_t latency_us;
            uint64_t queue_us;
            uint64_t total_us;
            uint64_t bytes;
        };
        struct Slot {
            std::future<GetBatchResult> future;
            bool ready = false;
        };
        std::vector<Slot> slots(std::min(concurrency, jobs.size()));
        std::mutex ready_mutex;
        std::condition_variable ready_cv;
        // Workers borrow the encoded arrays, slots and notifier. Physical I/O
        // must finish before any of them can be destroyed, including on throw.
        struct DrainReads {
            std::vector<Slot>& slots;
            ~DrainReads() {
                for (auto& slot : slots)
                    if (slot.future.valid()) slot.future.wait();
            }
        } drain{slots};
        size_t next_job = 0;
        size_t active = 0;
        auto submit = [&](Slot& slot) {
            auto job = std::move(jobs[next_job]);
            try {
                slot.future = impl_->io_workers->submit(
                    [this, job, deadline, read_window, &encoded_requests,
                     &encoded_manifests, &slot, &ready_mutex,
                     &ready_cv]() mutable {
                        struct Notify {
                            Slot& slot;
                            std::mutex& mutex;
                            std::condition_variable& cv;
                            ~Notify() {
                                std::lock_guard lock(mutex);
                                slot.ready = true;
                                cv.notify_one();
                            }
                        } notify{slot, ready_mutex, ready_cv};
                        struct ReadAdmission {
                            Impl& impl;
                            bool admitted = false;
                            ~ReadAdmission() {
                                if (!admitted) return;
                                std::lock_guard lock(impl.native_reads_mutex);
                                --impl.native_reads_inflight;
                                impl.native_reads_changed.notify_all();
                            }
                        } admission{*impl_};
                        if (read_window) {
                            std::unique_lock lock(impl_->native_reads_mutex);
                            if (impl_->native_reads_changed.wait_until(
                                    lock, deadline, [&] {
                                        return impl_->native_reads_inflight <
                                               read_window;
                                    })) {
                                ++impl_->native_reads_inflight;
                                admission.admitted = true;
                            }
                        }
                        const auto start = std::chrono::steady_clock::now();
                        const auto queue_us = ElapsedUs(job.created);
                        KvcsGetResults get;
                        try {
                            std::vector<KvcsGetRequest> batch_requests;
                            KvcsManifestResults batch_manifests;
                            batch_requests.reserve(job.indices.size());
                            batch_manifests.reserve(job.indices.size());
                            for (const size_t index : job.indices) {
                                batch_requests.push_back(
                                    encoded_requests[index]);
                                batch_manifests.emplace_back(
                                    encoded_manifests[index]);
                            }
                            get = std::chrono::steady_clock::now() >= deadline
                                      ? Errors<void>(job.indices.size(),
                                                     ErrorCode::RPC_TIMEOUT)
                                      : BatchGetKvcsObjects(
                                            *impl_->targets[job.target]->driver,
                                            batch_requests, batch_manifests,
                                            deadline);
                        } catch (...) {
                            get = Errors<void>(job.indices.size(),
                                               ErrorCode::INTERNAL_ERROR);
                        }
                        // Unknown layouts learn their bytes from this same GET.
                        for (const auto index : job.indices)
                            if (!encoded_manifests[index].layout_known)
                                job.bytes += std::min(
                                    static_cast<uint64_t>(
                                        *encoded_requests[index].actual_size),
                                    std::numeric_limits<uint64_t>::max() -
                                        job.bytes);
                        return GetBatchResult{
                            job.target,     std::move(job.indices),
                            std::move(get), ElapsedUs(start),
                            queue_us,       ElapsedUs(job.created),
                            job.bytes};
                    });
            } catch (...) {
                const auto total = ElapsedUs(job.created);
                impl_->ObserveJob("get", job.target, "error",
                                  job.indices.size(), job.bytes, total, 0,
                                  total);
                throw;  // DrainReads keeps every previously submitted job
                        // alive.
            }
            ++next_job;
            ++active;
        };
        for (auto& slot : slots) submit(slot);
        while (active != 0) {
            size_t ready = 0;
            {
                std::unique_lock lock(ready_mutex);
                ready_cv.wait(lock, [&] {
                    for (size_t i = 0; i < slots.size(); ++i) {
                        if (slots[i].ready) {
                            ready = i;
                            return true;
                        }
                    }
                    return false;
                });
                slots[ready].ready = false;
            }
            auto& slot = slots[ready];
            // Notification can precede packaged_task making its future ready.
            // Wait for this completed task, never for a different slow slot.
            auto batch = slot.future.get();
            --active;
            if (batch.results.size() != batch.request_indices.size())
                batch.results = Errors<void>(batch.request_indices.size(),
                                             ErrorCode::INTERNAL_ERROR);
            size_t batch_successes = 0, batch_misses = 0;
            for (size_t i = 0; i < batch.results.size(); ++i) {
                const size_t request_index = batch.request_indices[i];
                if (batch.results[i]) {
                    ++batch_successes;
                    if (requests[request_index].actual_size)
                        *requests[request_index].actual_size =
                            actual_sizes[request_index];
                    impl_->Observe("get", batch.target, "ok",
                                   actual_sizes[request_index],
                                   batch.latency_us);
                    results[request_index] = {};
                    done[request_index] = true;
                    --remaining;
                } else {
                    const ErrorCode error = batch.results[i].error();
                    if (error == ErrorCode::OBJECT_NOT_FOUND) ++batch_misses;
                    impl_->Observe(
                        "get", batch.target,
                        error == ErrorCode::OBJECT_NOT_FOUND ? "miss" : "error",
                        0, batch.latency_us);
                    LogKvcsIoError(
                        "get", impl_->targets[batch.target]->id,
                        impl_->targets[batch.target]->mountpoint_index, error);
                    if (error != ErrorCode::OBJECT_NOT_FOUND &&
                        !first_errors[request_index]) {
                        first_errors[request_index] = error;
                    }
                    const bool retry =
                        ShouldTryNextTarget(error) &&
                        std::chrono::steady_clock::now() < deadline;
                    if (!retry || candidates[request_index].empty()) {
                        results[request_index] = tl::make_unexpected(
                            retry ? first_errors[request_index].value_or(error)
                                  : error);
                        done[request_index] = true;
                        --remaining;
                    }
                }
            }
            // Refill before invoking user completions: they may block or throw.
            // DrainReads also covers the newly submitted, borrowed-buffer job.
            if (next_job < jobs.size()) submit(slot);
            for (const auto index : batch.request_indices)
                if (done[index]) completed(index, results[index]);
            impl_->ObserveBatch(
                "get", batch.target,
                BatchResultLabel(batch_successes, batch.results.size()),
                batch.results.size(), batch.latency_us);
            impl_->ObserveJob(
                "get", batch.target,
                batch_misses == batch.results.size()
                    ? "miss"
                    : BatchResultLabel(batch_successes, batch.results.size()),
                batch.results.size(), batch.bytes, batch.queue_us,
                batch.latency_us, batch.total_us);
        }
    }
    return results;
}

ObjectStorageQueryResults KvcsObjectStorageAdapter::BatchQueryProvider(
    std::span<const std::string> logical_keys, ObjectStorageQueryMode mode) {
    auto manifests = BatchQueryKvcs(logical_keys, std::nullopt, mode);
    ObjectStorageQueryResults results;
    results.reserve(manifests.size());
    for (auto& manifest : manifests) {
        if (!manifest) {
            results.emplace_back(tl::make_unexpected(manifest.error()));
            continue;
        }
        results.emplace_back(std::move(*manifest));
    }
    return results;
}

ObjectStorageQueryResults KvcsObjectStorageAdapter::BatchQueryProviderUntil(
    std::span<const std::string> logical_keys,
    std::chrono::steady_clock::time_point deadline,
    ObjectStorageQueryMode mode) {
    auto manifests = BatchQueryKvcs(logical_keys, deadline, mode);
    ObjectStorageQueryResults results;
    results.reserve(manifests.size());
    for (auto& manifest : manifests) {
        if (!manifest) {
            results.emplace_back(tl::make_unexpected(manifest.error()));
        } else {
            results.emplace_back(std::move(*manifest));
        }
    }
    return results;
}

ObjectStorageIoResults KvcsObjectStorageAdapter::BatchGetIntoWithQueryContexts(
    std::span<const ObjectStorageGetRequest> requests,
    std::span<const tl::expected<ObjectStorageQueryContext, ErrorCode>>
        contexts) {
    if (requests.size() != contexts.size()) {
        return IoErrors(requests.size(), ErrorCode::INVALID_PARAMS);
    }
    if (!initialized_ || !impl_)
        return IoErrors(requests.size(), ErrorCode::INTERNAL_ERROR);

    const uint64_t indexed_chunk_limit =
        impl_->targets.size() == 1
            ? impl_->targets.front()->driver->MaxValueSize()
            : 0;
    std::vector<KvcsGetRequest> gets;
    KvcsManifestResults manifests;
    gets.reserve(requests.size());
    manifests.reserve(contexts.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        auto slices = BuildDestinationSlices(requests[i]);
        if (!slices) {
            gets.push_back({});
            manifests.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        auto prepare = BuildBufferFactory(requests[i], *slices);
        gets.push_back(KvcsGetRequest{requests[i].logical_key,
                                      std::move(*slices), std::move(prepare),
                                      requests[i].actual_size});
        if (!contexts[i]) {
            manifests.emplace_back(tl::make_unexpected(contexts[i].error()));
        } else if (contexts[i]->from_kvcs_index && contexts[i]->layout_known &&
                   (indexed_chunk_limit == 0 ||
                    std::ranges::any_of(
                        contexts[i]->shards, [&](const auto& shard) {
                            return shard.size > indexed_chunk_limit;
                        }))) {
            manifests.emplace_back(KvcsManifest{
                .logical_key = contexts[i]->logical_key,
                .layout_known = false,
                .from_kvcs_index = true,
                .write_generation = contexts[i]->write_generation});
        } else {
            manifests.emplace_back(*contexts[i]);
        }
    }
    return BatchGetKvcsWithManifests(gets, manifests);
}

tl::expected<size_t, ErrorCode> KvcsObjectStorageAdapter::Get(
    const std::string& logical_key, void* buf, size_t len) {
    auto results = GetBatch({{logical_key, buf, len}});
    if (results.size() != 1)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    if (!results[0]) return tl::make_unexpected(results[0].error());
    return len;
}

std::vector<tl::expected<size_t, ErrorCode>> KvcsObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    return GetBatchWithCompletion(requests, {});
}

std::vector<tl::expected<size_t, ErrorCode>>
KvcsObjectStorageAdapter::GetBatchWithCompletion(
    const std::vector<ObjectGetRequest>& requests,
    const ReadCompletion& completed) {
    auto results = Errors<size_t>(requests.size(), ErrorCode::INTERNAL_ERROR);
    std::vector<bool> notified(requests.size(), false);
    bool callback_failed = false;  // Only accessed on the calling thread.
    const auto notify = [&](size_t i) {
        if (notified[i]) return;
        notified[i] = true;
        if (completed) {
            try {
                completed(i, results[i]);
            } catch (...) {
                callback_failed = true;
                throw;
            }
        }
    };
    if (!initialized_ || !impl_) {
        for (size_t i = 0; i < requests.size(); ++i) notify(i);
        return results;
    }
    if (requests.empty()) return results;

    // Snapshot once, before metadata lookup and queueing. Refills and target
    // fallback must not renew the caller's read budget.
    auto deadline = impl_->OperationDeadline();
    size_t read_window = 1;
    for (const auto& target : impl_->targets) {
        deadline = std::min(
            deadline,
            std::chrono::steady_clock::time_point(
                std::chrono::nanoseconds(target->driver->ReadDeadlineNs())));
        read_window = std::max(read_window, target->driver->ReadWindow());
    }
    read_window = std::min(read_window, impl_->io_concurrency);

    std::vector<KvcsGetRequest> gets;
    std::vector<ObjectKey> keys;
    std::vector<size_t> indices;
    std::vector<std::pair<uintptr_t, uintptr_t>> ranges;
    gets.reserve(requests.size());
    keys.reserve(requests.size());
    indices.reserve(requests.size());
    ranges.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        auto key = EncodeKey(request.logical_key);
        const auto begin = reinterpret_cast<uintptr_t>(request.buffer);
        if (!key || !request.buffer || request.size == 0 ||
            request.size > std::numeric_limits<uintptr_t>::max() - begin) {
            results[i] =
                tl::unexpected(key ? ErrorCode::INVALID_PARAMS : key.error());
            notify(i);
            continue;
        }
        std::vector<Slice> slices{{request.buffer, request.size}};
        gets.push_back({.logical_key = request.logical_key,
                        .destination_slices = slices,
                        .prepare = [slices, size = request.size](size_t actual)
                            -> tl::expected<std::vector<Slice>, ErrorCode> {
                            if (actual != size)
                                return tl::unexpected(
                                    ErrorCode::FILE_READ_FAIL);
                            return slices;
                        }});
        keys.push_back(request.logical_key);
        indices.push_back(i);
        ranges.emplace_back(begin, begin + request.size);
    }
    if (gets.empty()) return results;

    std::sort(ranges.begin(), ranges.end());
    bool aliased = false;
    for (size_t i = 1; i < ranges.size(); ++i)
        aliased |= ranges[i].first < ranges[i - 1].second;
    const auto finish = [&](size_t j,
                            const tl::expected<void, ErrorCode>& result) {
        const size_t i = indices[j];
        results[i] = result ? tl::expected<size_t, ErrorCode>(requests[i].size)
                            : tl::unexpected(result.error());
        notify(i);
    };
    try {
        // Reuse provider query contexts and the extended target/shard
        // scheduler, rather than falling back to serial Get calls or
        // duplicating SDK I/O.
        auto manifests =
            BatchQueryKvcs(keys, deadline, ObjectStorageQueryMode::kRead);
        if (manifests.size() != gets.size())
            manifests =
                Errors<KvcsManifest>(gets.size(), ErrorCode::INTERNAL_ERROR);
        if (aliased) {
            // Preserve request-order writes for overlapping destinations.
            for (size_t j = 0; j < gets.size(); ++j) {
                auto read = ReadKvcsBatches(
                    std::span<const KvcsGetRequest>(gets).subspan(j, 1),
                    std::span<const KvcsManifestResults::value_type>(manifests)
                        .subspan(j, 1),
                    [&](size_t, const auto& result) { finish(j, result); },
                    deadline, 1);
                if (!notified[indices[j]]) finish(j, read.front());
            }
        } else {
            auto read =
                ReadKvcsBatches(gets, manifests, finish, deadline, read_window);
            if (read.size() != gets.size())
                read = Errors<void>(gets.size(), ErrorCode::INTERNAL_ERROR);
            for (size_t j = 0; j < gets.size(); ++j)
                if (!notified[indices[j]]) finish(j, read[j]);
        }
    } catch (...) {
        // ReadKvcsBatches drains borrowed-buffer jobs during unwinding. A user
        // exception stops notifications and must not become an I/O error.
        if (callback_failed) throw;
        for (const auto i : indices)
            if (!notified[i])
                results[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    for (size_t i = 0; i < requests.size(); ++i) notify(i);
    return results;
}

ObjectStorageIoResults KvcsObjectStorageAdapter::BatchGetInto(
    std::span<const ObjectStorageGetRequest> requests) {
    std::vector<KvcsGetRequest> gets;
    gets.reserve(requests.size());
    for (const auto& request : requests) {
        auto slices = BuildDestinationSlices(request);
        if (!slices) {
            gets.push_back({});
            continue;
        }
        auto prepare = BuildBufferFactory(request, *slices);
        gets.push_back({.logical_key = request.logical_key,
                        .destination_slices = std::move(*slices),
                        .prepare = std::move(prepare),
                        .actual_size = request.actual_size});
    }
    return BatchGetKvcsWithManifests(gets);
}

tl::expected<bool, ErrorCode> KvcsObjectStorageAdapter::Exists(
    const std::string& logical_key) {
    const std::array<ObjectKey, 1> keys{logical_key};
    auto results =
        BatchQueryKvcs(keys, std::nullopt, ObjectStorageQueryMode::kExists);
    if (results.size() != 1)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    if (results[0]) return true;
    if (results[0].error() == ErrorCode::OBJECT_NOT_FOUND) return false;
    return tl::make_unexpected(results[0].error());
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::Delete(
    const std::string& logical_key) {
    auto results = BatchDelete({&logical_key, 1});
    if (results.size() != 1)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    return std::move(results[0]);
}

ObjectStorageIoResults KvcsObjectStorageAdapter::DeleteBatch(
    std::span<const std::string> logical_keys) {
    if (!initialized_ || !impl_)
        return IoErrors(logical_keys.size(), ErrorCode::INTERNAL_ERROR);
    ObjectStorageIoResults results(logical_keys.size());
    std::vector<std::string> keys;
    std::vector<size_t> indices;
    keys.reserve(logical_keys.size());
    indices.reserve(logical_keys.size());
    for (size_t i = 0; i < logical_keys.size(); ++i) {
        auto encoded = EncodeKey(logical_keys[i]);
        if (!encoded) {
            results[i] = tl::unexpected(encoded.error());
            continue;
        }
        keys.push_back(logical_keys[i]);
        indices.push_back(i);
    }
    if (!keys.empty()) {
        auto deleted = BatchDelete(keys);
        if (deleted.size() != keys.size())
            deleted = IoErrors(keys.size(), ErrorCode::INTERNAL_ERROR);
        for (size_t j = 0; j < indices.size(); ++j)
            results[indices[j]] = std::move(deleted[j]);
    }
    return results;
}

ObjectStorageIoResults KvcsObjectStorageAdapter::BatchDelete(
    std::span<const std::string> logical_keys) {
    if (!initialized_ || !impl_)
        return IoErrors(logical_keys.size(), ErrorCode::INTERNAL_ERROR);
    Impl::MutationFence mutation(
        *impl_,
        std::vector<std::string>(logical_keys.begin(), logical_keys.end()));
    std::vector<ObjectKey> encoded;
    encoded.reserve(logical_keys.size());
    for (const auto& key : logical_keys) {
        auto value = EncodeKey(key);
        if (!value) return IoErrors(logical_keys.size(), value.error());
        encoded.push_back(std::move(value.value()));
    }
    ObjectStorageIoResults results(logical_keys.size());
    struct DeleteBatchResult {
        size_t target;
        KvcsDeleteResults results;
        uint64_t latency_us;
    };
    std::vector<std::vector<size_t>> delete_rounds(1);
    if (impl_->delete_local_first) delete_rounds.resize(2);
    for (size_t target = 0; target < impl_->targets.size(); ++target) {
        const size_t round =
            impl_->delete_local_first && impl_->targets[target]->route_kind !=
                                             KvcsEfcRouteKind::kLocal
                ? 1
                : 0;
        delete_rounds[round].push_back(target);
    }
    try {
        for (const auto& target_indices : delete_rounds) {
            std::vector<std::future<DeleteBatchResult>> futures;
            futures.reserve(target_indices.size());
            // Deletion tasks also borrow the encoded keys until every target
            // stops.
            struct DrainDeletes {
                std::vector<std::future<DeleteBatchResult>>& futures;
                ~DrainDeletes() {
                    for (auto& future : futures)
                        if (future.valid()) future.wait();
                }
            } drain{futures};
            for (const size_t target : target_indices) {
                futures.push_back(impl_->io_workers->submit([this, target,
                                                             &encoded] {
                    const auto start = std::chrono::steady_clock::now();
                    KvcsDeleteResults deleted;
                    try {
                        deleted = impl_->targets[target]->driver->BatchDelete(
                            encoded);
                    } catch (...) {
                        deleted =
                            IoErrors(encoded.size(), ErrorCode::INTERNAL_ERROR);
                    }
                    return DeleteBatchResult{target, std::move(deleted),
                                             ElapsedUs(start)};
                }));
            }
            for (auto& future : futures) {
                auto batch = future.get();
                if (batch.results.size() != logical_keys.size()) {
                    batch.results = Errors<void>(logical_keys.size(),
                                                 ErrorCode::INTERNAL_ERROR);
                }
                size_t batch_successes = 0;
                for (size_t i = 0; i < batch.results.size(); ++i) {
                    if (batch.results[i]) {
                        ++batch_successes;
                        impl_->Observe("delete", batch.target, "ok", 0,
                                       batch.latency_us);
                        continue;
                    }
                    impl_->Observe("delete", batch.target, "error", 0,
                                   batch.latency_us);
                    LogKvcsIoError(
                        "delete", impl_->targets[batch.target]->id,
                        impl_->targets[batch.target]->mountpoint_index,
                        batch.results[i].error());
                    if (results[i])
                        results[i] =
                            tl::make_unexpected(batch.results[i].error());
                }
                impl_->ObserveBatch(
                    "delete", batch.target,
                    BatchResultLabel(batch_successes, batch.results.size()),
                    batch.results.size(), batch.latency_us);
            }
        }
    } catch (...) {
        LOG(WARNING) << "KVCS delete batch failed, error="
                     << toString(ErrorCode::INTERNAL_ERROR);
        return IoErrors(logical_keys.size(), ErrorCode::INTERNAL_ERROR);
    }
    return results;
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
KvcsObjectStorageAdapter::ListKeys() {
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

void KvcsObjectStorageAdapter::SerializeMetrics(std::string& output) const {
    if (impl_) impl_->Serialize(output);
}

}  // namespace mooncake
