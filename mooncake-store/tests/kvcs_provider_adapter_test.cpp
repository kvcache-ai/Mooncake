#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "../src/storage/distributed/object_storage_signing.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#if defined(__linux__)
#include <dirent.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#endif

#ifdef MOONCAKE_KVCS_TEST_SDK
#include <kvcs_capi.h>
#endif

#ifdef MOONCAKE_KVCS_TEST_WRAP
#include <cerrno>

namespace {

std::mutex kvcs_forced_put_statuses_mutex;
std::map<std::string, int> kvcs_forced_put_statuses;
std::atomic<size_t> kvcs_wrapped_put_failures{0};
std::atomic<size_t> kvcs_delete_failures_remaining{0};
std::atomic<size_t> kvcs_wrapped_delete_failures{0};
std::atomic<size_t> kvcs_delete_calls{0};
std::atomic<bool> kvcs_fail_get{false};
std::atomic<size_t> kvcs_get_calls{0};
std::atomic<size_t> kvcs_get_into_calls{0};
std::atomic<bool> kvcs_get_repeat_success{false};
std::atomic<int64_t> kvcs_get_budget_ns{0};
std::atomic<bool> kvcs_get_multiple_callbacks{false};
std::atomic<int> kvcs_query_completion_delay_ms{0};
std::atomic<size_t> kvcs_query_calls{0};
std::atomic<size_t> kvcs_query_calls_at_delay{0};
std::mutex kvcs_put_gate_mutex;
std::condition_variable kvcs_put_gate_changed;
kvcs_ll_client_t* kvcs_put_gate_client = nullptr;
std::string kvcs_put_gate_key;
bool kvcs_put_gate_entered = false;
bool kvcs_put_gate_released = true;
std::atomic<bool> kvcs_share_mock_backend{false};
std::atomic<kvcs_ll_client_t*> kvcs_shared_mock_client{nullptr};

// Per-key accounting observes wrapper entry, including failed SDK attempts.
std::atomic<bool> kvcs_mutation_hooks_enabled{false};
std::mutex kvcs_mutation_hooks_mutex;
std::condition_variable kvcs_delete_pause_changed;
std::map<std::string, size_t> kvcs_mutation_put_calls;
std::map<std::string, size_t> kvcs_mutation_delete_calls;
std::map<std::string, size_t> kvcs_mutation_query_calls;
std::string kvcs_delete_pause_key;
bool kvcs_delete_pause_after_sdk = false;
bool kvcs_delete_pause_entered = false;
bool kvcs_delete_pause_released = true;
std::string kvcs_mutation_delete_failure_key;
size_t kvcs_mutation_delete_failures_remaining = 0;

bool WaitKvcsDeletePause(const char* const* keys, int count, bool after_sdk) {
    std::unique_lock lock(kvcs_mutation_hooks_mutex);
    if (kvcs_delete_pause_released ||
        kvcs_delete_pause_after_sdk != after_sdk || keys == nullptr)
        return true;
    for (int i = 0; i < count; ++i) {
        if (keys[i] == nullptr || kvcs_delete_pause_key != keys[i]) continue;
        kvcs_delete_pause_entered = true;
        kvcs_delete_pause_changed.notify_all();
        return kvcs_delete_pause_changed.wait_for(
            lock, std::chrono::seconds(20),
            [] { return kvcs_delete_pause_released; });
    }
    return true;
}

kvcs_ll_client_t* SharedKvcsMockBackend(kvcs_ll_client_t* client) {
    if (!kvcs_share_mock_backend) return client;
    kvcs_ll_client_t* expected = nullptr;
    kvcs_shared_mock_client.compare_exchange_strong(expected, client);
    return kvcs_shared_mock_client.load();
}

std::optional<int> ForcedKvcsLowLevelPutStatus(std::string_view key) {
    std::lock_guard lock(kvcs_forced_put_statuses_mutex);
    auto it = kvcs_forced_put_statuses.find(std::string(key));
    if (it == kvcs_forced_put_statuses.end() && key.starts_with("mc2:"))
        it = kvcs_forced_put_statuses.find("mc2:");
    if (it == kvcs_forced_put_statuses.end()) return std::nullopt;
    return it->second;
}

}  // namespace

extern "C" int __real_kvcs_ll_batch_put(kvcs_ll_client_t*,
                                        const kvcs_ll_put_item_t*, int,
                                        kvcs_put_result_t*, int, int64_t,
                                        const kvcs_ll_batch_opts_t*)
    __attribute__((weak));

extern "C" int __wrap_kvcs_ll_batch_put(kvcs_ll_client_t* client,
                                        const kvcs_ll_put_item_t* items,
                                        int count, kvcs_put_result_t* results,
                                        int capacity, int64_t deadline_ns,
                                        const kvcs_ll_batch_opts_t* options) {
    if (__real_kvcs_ll_batch_put == nullptr) return -ENOTSUP;
    if (items == nullptr || results == nullptr || count <= 0 ||
        capacity < count) {
        return __real_kvcs_ll_batch_put(client, items, count, results, capacity,
                                        deadline_ns, options);
    }

    if (kvcs_mutation_hooks_enabled) {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        for (int index = 0; index < count; ++index)
            if (items[index].key != nullptr)
                ++kvcs_mutation_put_calls[items[index].key];
    }
    {
        std::unique_lock lock(kvcs_put_gate_mutex);
        for (int index = 0; index < count; ++index) {
            if (!kvcs_put_gate_released && items[index].key != nullptr &&
                kvcs_put_gate_key == items[index].key &&
                (kvcs_put_gate_client == nullptr ||
                 kvcs_put_gate_client == client)) {
                kvcs_put_gate_client = client;
                kvcs_put_gate_entered = true;
                kvcs_put_gate_changed.notify_all();
                if (!kvcs_put_gate_changed.wait_for(
                        lock, std::chrono::seconds(20),
                        [] { return kvcs_put_gate_released; }))
                    return -ETIMEDOUT;
                break;
            }
        }
    }

    client = SharedKvcsMockBackend(client);
    bool has_failure = false;
    for (int index = 0; index < count; ++index) {
        if (items[index].key != nullptr &&
            ForcedKvcsLowLevelPutStatus(items[index].key).has_value()) {
            has_failure = true;
            break;
        }
    }
    if (!has_failure) {
        return __real_kvcs_ll_batch_put(client, items, count, results, capacity,
                                        deadline_ns, options);
    }

    for (int index = 0; index < count; ++index) {
        const auto forced_status =
            items[index].key == nullptr
                ? std::nullopt
                : ForcedKvcsLowLevelPutStatus(items[index].key);
        if (forced_status.has_value()) {
            results[index] = {};
            results[index].status = *forced_status;
            kvcs_wrapped_put_failures.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        const int status = __real_kvcs_ll_batch_put(
            client, &items[index], 1, &results[index], 1, deadline_ns, options);
        if (status != 0) return status;
    }
    return 0;
}

extern "C" int __real_kvcs_ll_batch_delete(kvcs_ll_client_t*,
                                           const char* const*, int, int*, int,
                                           int64_t, const kvcs_ll_batch_opts_t*)
    __attribute__((weak));

extern "C" int __wrap_kvcs_ll_batch_delete(
    kvcs_ll_client_t* client, const char* const* keys, int count, int* statuses,
    int capacity, int64_t deadline_ns, const kvcs_ll_batch_opts_t* options) {
    if (__real_kvcs_ll_batch_delete == nullptr) return -ENOTSUP;
    ++kvcs_delete_calls;
    if (kvcs_mutation_hooks_enabled) {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        if (keys != nullptr) {
            for (int i = 0; i < count; ++i)
                if (keys[i] != nullptr) ++kvcs_mutation_delete_calls[keys[i]];
        }
    }
    if (!WaitKvcsDeletePause(keys, count, false)) return -ETIMEDOUT;
    if (kvcs_mutation_hooks_enabled) {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        if (keys != nullptr && kvcs_mutation_delete_failures_remaining != 0) {
            for (int i = 0; i < count; ++i) {
                if (keys[i] != nullptr &&
                    kvcs_mutation_delete_failure_key == keys[i]) {
                    --kvcs_mutation_delete_failures_remaining;
                    ++kvcs_wrapped_delete_failures;
                    return -ETIMEDOUT;
                }
            }
        }
    }
    client = SharedKvcsMockBackend(client);
    size_t remaining =
        kvcs_delete_failures_remaining.load(std::memory_order_relaxed);
    while (remaining != 0 &&
           !kvcs_delete_failures_remaining.compare_exchange_weak(
               remaining, remaining - 1, std::memory_order_relaxed)) {
    }
    if (remaining != 0) {
        kvcs_wrapped_delete_failures.fetch_add(1, std::memory_order_relaxed);
        return -ETIMEDOUT;
    }
    const int result = __real_kvcs_ll_batch_delete(
        client, keys, count, statuses, capacity, deadline_ns, options);
    // Delay only the return: the official SDK has already applied the delete.
    if (!WaitKvcsDeletePause(keys, count, true)) return -ETIMEDOUT;
    return result;
}

extern "C" int __real_kvcs_ll_batch_query(kvcs_ll_client_t*, const char* const*,
                                          int, kvcs_query_result_t*, int,
                                          int64_t, const kvcs_ll_batch_opts_t*)
    __attribute__((weak));

extern "C" int __wrap_kvcs_ll_batch_query(kvcs_ll_client_t* client,
                                          const char* const* keys, int count,
                                          kvcs_query_result_t* results,
                                          int capacity, int64_t deadline,
                                          const kvcs_ll_batch_opts_t* options) {
    ++kvcs_query_calls;
    if (kvcs_mutation_hooks_enabled && keys != nullptr) {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        for (int i = 0; i < count; ++i)
            if (keys[i] != nullptr) ++kvcs_mutation_query_calls[keys[i]];
    }
    if (!__real_kvcs_ll_batch_query) return -ENOTSUP;
    client = SharedKvcsMockBackend(client);
    const auto result = __real_kvcs_ll_batch_query(client, keys, count, results,
                                                   capacity, deadline, options);
    const auto delay_ms = kvcs_query_completion_delay_ms.exchange(0);
    if (delay_ms != 0) {
        kvcs_query_calls_at_delay = kvcs_query_calls.load();
        std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    }
    return result;
}

extern "C" int __real_kvcs_ll_batch_get_into(kvcs_ll_client_t*,
                                             const kvcs_ll_get_item_t*, int,
                                             void* const*, const size_t*, int*,
                                             size_t*, int64_t,
                                             const kvcs_ll_batch_opts_t*)
    __attribute__((weak));

extern "C" int __wrap_kvcs_ll_batch_get_into(
    kvcs_ll_client_t* client, const kvcs_ll_get_item_t* items, int count,
    void* const* buffers, const size_t* capacities, int* statuses,
    size_t* lengths, int64_t deadline, const kvcs_ll_batch_opts_t* options) {
    ++kvcs_get_into_calls;
    if (!__real_kvcs_ll_batch_get_into) return -ENOTSUP;
    client = SharedKvcsMockBackend(client);
    return __real_kvcs_ll_batch_get_into(client, items, count, buffers,
                                         capacities, statuses, lengths,
                                         deadline, options);
}

extern "C" int __real_kvcs_ll_batch_get(kvcs_ll_client_t*,
                                        const kvcs_ll_get_item_t*, int,
                                        kvcs_mem_construct_fn_t, void*, int64_t,
                                        const kvcs_ll_batch_opts_t*)
    __attribute__((weak));

extern "C" int __wrap_kvcs_ll_batch_get(kvcs_ll_client_t* client,
                                        const kvcs_ll_get_item_t* items,
                                        int count,
                                        kvcs_mem_construct_fn_t construct,
                                        void* context, int64_t deadline,
                                        const kvcs_ll_batch_opts_t* options) {
    ++kvcs_get_calls;
    kvcs_get_budget_ns =
        deadline - std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::steady_clock::now().time_since_epoch())
                       .count();
    if (kvcs_fail_get) return -EIO;
    if (kvcs_get_repeat_success && count == 2) {
        const std::array<const void*, 2> pointers{"abc", "xyz"};
        const std::array<size_t, 2> lengths{3, 3};
        std::array<int, 2> statuses{3, 0};
        construct(count, pointers.data(), lengths.data(), statuses.data(),
                  context);
        statuses = {-EIO, 3};
        construct(count, pointers.data(), lengths.data(), statuses.data(),
                  context);
        statuses = {3, 3};
        construct(count, pointers.data(), lengths.data(), statuses.data(),
                  context);
        return -EIO;  // A completed hit must survive a later batch error too.
    }
    if (kvcs_get_multiple_callbacks && count >= 2) {
        std::vector<const void*> pointers(count, nullptr);
        std::vector<size_t> lengths(count, 0);
        std::vector<int> statuses(count, 0);
        statuses[0] = -EIO;
        construct(count, pointers.data(), lengths.data(), statuses.data(),
                  context);
        statuses[0] = 0;  // First key is not part of the second SDK chunk.
        statuses[count - 1] = 3;
        lengths[count - 1] = 3;
        construct(count, pointers.data(), lengths.data(), statuses.data(),
                  context);
        return 0;
    }
    if (!__real_kvcs_ll_batch_get) return -ENOTSUP;
    client = SharedKvcsMockBackend(client);
    return __real_kvcs_ll_batch_get(client, items, count, construct, context,
                                    deadline, options);
}
#endif

namespace mooncake {
namespace {

#ifdef MOONCAKE_KVCS_TEST_WRAP
class ScopedKvcsLowLevelPutFailures {
   public:
    ScopedKvcsLowLevelPutFailures(
        std::initializer_list<std::pair<const std::string, int>> failures) {
        std::lock_guard lock(kvcs_forced_put_statuses_mutex);
        saved_ = kvcs_forced_put_statuses;
        kvcs_forced_put_statuses = std::map<std::string, int>(failures);
        failure_count_before_ =
            kvcs_wrapped_put_failures.load(std::memory_order_relaxed);
    }

    ~ScopedKvcsLowLevelPutFailures() {
        std::lock_guard lock(kvcs_forced_put_statuses_mutex);
        kvcs_forced_put_statuses = std::move(saved_);
    }

    size_t FailureCount() const {
        return kvcs_wrapped_put_failures.load(std::memory_order_relaxed) -
               failure_count_before_;
    }

   private:
    std::map<std::string, int> saved_;
    size_t failure_count_before_ = 0;
};

class ScopedKvcsLowLevelDeleteFailures {
   public:
    explicit ScopedKvcsLowLevelDeleteFailures(size_t count)
        : failure_count_before_(
              kvcs_wrapped_delete_failures.load(std::memory_order_relaxed)) {
        kvcs_delete_failures_remaining.store(count, std::memory_order_relaxed);
    }

    ~ScopedKvcsLowLevelDeleteFailures() {
        kvcs_delete_failures_remaining.store(0, std::memory_order_relaxed);
    }

    size_t FailureCount() const {
        return kvcs_wrapped_delete_failures.load(std::memory_order_relaxed) -
               failure_count_before_;
    }

   private:
    size_t failure_count_before_ = 0;
};
#endif

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char* name) : name_(name) {
        if (const char* value = std::getenv(name)) {
            original_ = value;
        }
        unsetenv(name);
    }

    ~ScopedEnvVar() {
        if (original_) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    void Set(const char* value) { setenv(name_.c_str(), value, 1); }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

#ifdef MOONCAKE_KVCS_TEST_SDK
struct KvcsLowLevelEnvironment {
    KvcsLowLevelEnvironment() {
        efc_socket.Set("/mock/unused.sock");
        max_key_size.Set("256");
        max_value_size.Set("32");
    }

    ScopedEnvVar efc_socket{"MOONCAKE_KVCS_EFC_SOCKET"};
    ScopedEnvVar max_key_size{"MOONCAKE_KVCS_MAX_KEY_SIZE"};
    ScopedEnvVar max_value_size{"MOONCAKE_KVCS_MAX_VALUE_SIZE"};
    ScopedEnvVar single_part_only{"MOONCAKE_KVCS_SINGLE_PART_ONLY"};
};

// Physical fixtures use SDK calls without weakening logical mutation locks.
class ScopedKvcsPhysicalFixtures {
   public:
    ScopedKvcsPhysicalFixtures() {
        kvcs_ll_config_t config{};
        config.efc_socket = std::getenv("MOONCAKE_KVCS_EFC_SOCKET");
        config.max_key_size = 256;
        config.max_value_size = 32;
        config.max_keys_per_batch = 256;
        config.get_workers = 1;
        config.set_workers = 1;
        config.simple_workers = 1;
        client_ = kvcs_ll_create(&config);
#ifdef MOONCAKE_KVCS_TEST_WRAP
        if (client_ != nullptr) {
            saved_client_ = kvcs_shared_mock_client.exchange(client_);
            saved_share_ = kvcs_share_mock_backend.exchange(true);
        }
#endif
    }

    ~ScopedKvcsPhysicalFixtures() {
        if (client_ == nullptr) return;
#ifdef MOONCAKE_KVCS_TEST_WRAP
        kvcs_share_mock_backend = saved_share_;
        kvcs_shared_mock_client = saved_client_;
#endif
        kvcs_ll_client_destroy(client_);
    }

    ScopedKvcsPhysicalFixtures(const ScopedKvcsPhysicalFixtures&) = delete;
    ScopedKvcsPhysicalFixtures& operator=(const ScopedKvcsPhysicalFixtures&) =
        delete;

    bool Initialized() const { return client_ != nullptr; }

    std::vector<bool> Put(std::span<const KvcsShardPutRequest> requests) {
        std::vector<bool> acknowledged(requests.size(), false);
        if (!Initialized() || requests.empty()) return acknowledged;
        std::vector<std::vector<const void*>> pointers(requests.size());
        std::vector<std::vector<size_t>> lengths(requests.size());
        std::vector<kvcs_ll_put_item_t> items;
        items.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            for (const auto& slice : requests[i].slices) {
                pointers[i].push_back(slice.ptr);
                lengths[i].push_back(slice.size);
            }
            items.push_back(
                {.key = requests[i].logical_key.c_str(),
                 .value_segs = pointers[i].data(),
                 .seg_lens = lengths[i].data(),
                 .seg_count = static_cast<int>(pointers[i].size())});
        }
        std::vector<kvcs_put_result_t> results(requests.size());
        const int count = static_cast<int>(requests.size());
        if (kvcs_ll_batch_put(client_, items.data(), count, results.data(),
                              count, DeadlineNs(), nullptr) != 0)
            return acknowledged;
        for (size_t i = 0; i < requests.size(); ++i)
            acknowledged[i] = results[i].status == 0;
        return acknowledged;
    }

    std::vector<bool> Delete(std::span<const ObjectKey> keys) {
        std::vector<bool> acknowledged(keys.size(), false);
        if (!Initialized() || keys.empty()) return acknowledged;
        std::vector<const char*> native_keys;
        native_keys.reserve(keys.size());
        for (const auto& key : keys) native_keys.push_back(key.c_str());
        std::vector<int> statuses(keys.size());
        const int count = static_cast<int>(keys.size());
        if (kvcs_ll_batch_delete(client_, native_keys.data(), count,
                                 statuses.data(), count, DeadlineNs(),
                                 nullptr) != 0)
            return acknowledged;
        for (size_t i = 0; i < keys.size(); ++i)
            acknowledged[i] = statuses[i] == 0;
        return acknowledged;
    }

   private:
    static int64_t DeadlineNs() {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   (std::chrono::steady_clock::now() + std::chrono::seconds(5))
                       .time_since_epoch())
            .count();
    }

    KvcsLowLevelEnvironment environment_;
    kvcs_ll_client_t* client_ = nullptr;
#ifdef MOONCAKE_KVCS_TEST_WRAP
    bool saved_share_ = false;
    kvcs_ll_client_t* saved_client_ = nullptr;
#endif
};
#endif

#ifdef MOONCAKE_KVCS_TEST_SDK
#ifdef MOONCAKE_KVCS_TEST_WRAP
// Release pauses and join workers before resetting the shared SDK state.
class ScopedKvcsMutationHooks {
   public:
    ScopedKvcsMutationHooks() {
        kvcs_shared_mock_client = nullptr;
        kvcs_share_mock_backend = true;
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        kvcs_mutation_put_calls.clear();
        kvcs_mutation_delete_calls.clear();
        kvcs_mutation_query_calls.clear();
        kvcs_mutation_hooks_enabled = true;
    }

    ~ScopedKvcsMutationHooks() {
        ReleaseAll();
        for (auto& future : futures_)
            if (future.valid()) future.wait();
        kvcs_mutation_hooks_enabled = false;
        {
            std::lock_guard lock(kvcs_mutation_hooks_mutex);
            kvcs_mutation_delete_failure_key.clear();
            kvcs_mutation_delete_failures_remaining = 0;
            kvcs_delete_pause_key.clear();
            kvcs_delete_pause_entered = false;
            kvcs_delete_pause_after_sdk = false;
        }
        {
            std::lock_guard lock(kvcs_put_gate_mutex);
            kvcs_put_gate_client = nullptr;
            kvcs_put_gate_key.clear();
            kvcs_put_gate_entered = false;
        }
        kvcs_share_mock_backend = false;
        kvcs_shared_mock_client = nullptr;
    }

    size_t Start(std::function<KvcsIoResults()> operation) {
        futures_.push_back(
            std::async(std::launch::async, std::move(operation)));
        return futures_.size() - 1;
    }
    bool Ready(size_t index) {
        return futures_[index].wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }
    KvcsIoResults Join(size_t index) { return futures_[index].get(); }

    void PausePut(const std::string& key) {
        std::lock_guard lock(kvcs_put_gate_mutex);
        kvcs_put_gate_client = nullptr;
        kvcs_put_gate_key = key;
        kvcs_put_gate_entered = false;
        kvcs_put_gate_released = false;
    }
    bool AwaitPut() {
        std::unique_lock lock(kvcs_put_gate_mutex);
        return kvcs_put_gate_changed.wait_for(
            lock, std::chrono::seconds(5),
            [] { return kvcs_put_gate_entered; });
    }
    void ReleasePut() {
        std::lock_guard lock(kvcs_put_gate_mutex);
        kvcs_put_gate_released = true;
        kvcs_put_gate_changed.notify_all();
    }
    void PauseDelete(const std::string& key, bool after_sdk = false) {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        kvcs_delete_pause_key = key;
        kvcs_delete_pause_after_sdk = after_sdk;
        kvcs_delete_pause_entered = false;
        kvcs_delete_pause_released = false;
    }
    bool AwaitDelete() {
        std::unique_lock lock(kvcs_mutation_hooks_mutex);
        return kvcs_delete_pause_changed.wait_for(
            lock, std::chrono::seconds(5),
            [] { return kvcs_delete_pause_entered; });
    }
    void ReleaseDelete() {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        kvcs_delete_pause_released = true;
        kvcs_delete_pause_changed.notify_all();
    }
    void ReleaseAll() {
        ReleasePut();
        ReleaseDelete();
    }
    void FailGateRelease(const std::string& key) {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        kvcs_mutation_delete_failure_key = key;
        kvcs_mutation_delete_failures_remaining = 1;
    }
    size_t PutCalls(const std::string& key) const {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        return kvcs_mutation_put_calls[key];
    }
    size_t DeleteCalls(const std::string& key) const {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        return kvcs_mutation_delete_calls[key];
    }
    size_t QueryCalls(const std::string& key) const {
        std::lock_guard lock(kvcs_mutation_hooks_mutex);
        return kvcs_mutation_query_calls[key];
    }

   private:
    std::vector<std::future<KvcsIoResults>> futures_;
};

class KvcsMutationGateTest : public ::testing::Test {
   protected:
    void SetUp() override {
        cache_enabled.Set("0");
        operation_timeout.Set("30000");
        auto first = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        auto second = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        ASSERT_TRUE(first);
        ASSERT_TRUE(second);
        first_driver = std::move(first->front());
        second_driver = std::move(second->front());
        ASSERT_TRUE(first_driver->Init());
        ASSERT_TRUE(second_driver->Init());
        hooks = std::make_unique<ScopedKvcsMutationHooks>();
    }

    static std::string GateKey(const ObjectKey& key) {
        return "!" + object_storage_signing::Sha256Hex(key);
    }
    static std::vector<KvcsShardPutRequest> Puts(const ObjectKey& key,
                                                 std::string& bytes) {
        std::vector<KvcsShardPutRequest> requests;
        const auto count = static_cast<uint32_t>((bytes.size() + 31) / 32);
        for (uint32_t i = 0; i < count; ++i) {
            const size_t size = std::min<size_t>(32, bytes.size() - i * 32);
            requests.push_back({.logical_key = key,
                                .total_shard = count,
                                .shard_id = i,
                                .slices = {{bytes.data() + i * 32, size}},
                                .size = size});
        }
        return requests;
    }
    static void ExpectOk(const KvcsIoResults& results, size_t count) {
        EXPECT_EQ(results.size(), count);
        for (const auto& result : results) EXPECT_TRUE(result);
    }
    static void ExpectIncomplete(const KvcsIoResults& results, size_t count) {
        EXPECT_EQ(results.size(), count);
        for (const auto& result : results) {
            EXPECT_FALSE(result);
            if (!result) EXPECT_EQ(result.error(), ErrorCode::KVCS_INCOMPLETE);
        }
    }
    void ExpectBytes(KvcsDriver& driver, const ObjectKey& key,
                     const std::string& bytes) {
        const std::array<ObjectKey, 1> keys{key};
        const auto query = driver.BatchQuery(keys);
        ASSERT_EQ(query.size(), 1u);
        ASSERT_TRUE(query[0]);
        EXPECT_EQ(query[0]->total_size, bytes.size());
        std::string output(bytes.size(), '!');
        const Slice destination{output.data(), output.size()};
        auto gets = BuildKvcsShardGetRequests(*query[0], {&destination, 1});
        ASSERT_TRUE(gets);
        ExpectOk(driver.BatchGet(*gets), gets->size());
        EXPECT_EQ(output, bytes);
    }
    void ExpectAbsent(KvcsDriver& driver, const ObjectKey& key) {
        const std::array<ObjectKey, 1> keys{key};
        for (int i = 0; i < 3; ++i) {
            const auto query = driver.BatchQuery(keys);
            ASSERT_EQ(query.size(), 1u);
            EXPECT_FALSE(query[0]);
            if (!query[0])
                EXPECT_EQ(query[0].error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }
    void RunLayoutRace(bool multipart_first) {
        const ObjectKey key = multipart_first ? "multipart-before-inline"
                                              : "inline-before-multipart";
        const ObjectKey unrelated_key = key + "-unrelated";
        std::string multipart = std::string(32, 'm') + "z";
        std::string inline_value = "abc";
        std::string unrelated_value = "xyz";
        auto winner = Puts(key, multipart_first ? multipart : inline_value);
        auto loser = Puts(key, multipart_first ? inline_value : multipart);
        const size_t loser_count = loser.size();
        loser.push_back(Puts(unrelated_key, unrelated_value).front());
        hooks->PausePut(multipart_first ? key + ".manifest" : key);
        const size_t first =
            hooks->Start([&] { return first_driver->BatchPut(winner); });
        const bool entered = hooks->AwaitPut();
        const auto logical_queries_before = hooks->QueryCalls(key);
        bool contender_ready = false;
        KvcsIoResults contested;
        if (entered) {
            const size_t second =
                hooks->Start([&] { return second_driver->BatchPut(loser); });
            contender_ready = hooks->Ready(second);
            if (!contender_ready) hooks->ReleaseAll();
            contested = hooks->Join(second);
        }
        const size_t releases_while_paused = hooks->DeleteCalls(GateKey(key));
        const auto logical_queries_after = hooks->QueryCalls(key);
        hooks->ReleaseAll();
        const bool winner_ready = hooks->Ready(first);
        const auto written = hooks->Join(first);
        ASSERT_TRUE(entered);
        ASSERT_TRUE(contender_ready);
        ASSERT_TRUE(winner_ready);
        ExpectOk(written, winner.size());
        ASSERT_EQ(contested.size(), loser_count + 1);
        for (size_t i = 0; i < loser_count; ++i) {
            EXPECT_FALSE(contested[i]);
            if (!contested[i])
                EXPECT_EQ(contested[i].error(), ErrorCode::KVCS_INCOMPLETE);
        }
        EXPECT_TRUE(contested.back());
        EXPECT_EQ(logical_queries_after, logical_queries_before);
        EXPECT_EQ(releases_while_paused, 0u);
        EXPECT_EQ(hooks->DeleteCalls(GateKey(key)), 1u);
        EXPECT_EQ(hooks->PutCalls(multipart_first ? key : key + ".manifest"),
                  0u);
        ExpectBytes(*second_driver, key,
                    multipart_first ? multipart : inline_value);
        ExpectBytes(*second_driver, unrelated_key, unrelated_value);
        const std::array<ObjectKey, 2> keys{key, unrelated_key};
        ExpectOk(second_driver->BatchDelete(keys), keys.size());
        ExpectAbsent(*first_driver, key);
        ExpectAbsent(*second_driver, key);
        ExpectOk(first_driver->BatchDelete(keys), keys.size());
        ExpectAbsent(*second_driver, key);
        EXPECT_EQ(hooks->DeleteCalls(GateKey(key)), 3u);
    }

    KvcsLowLevelEnvironment environment;
    ScopedEnvVar cache_enabled{"MOONCAKE_KVCS_CACHE_ENABLED"};
    ScopedEnvVar operation_timeout{"MOONCAKE_KVCS_OPERATION_TIMEOUT_MS"};
    std::unique_ptr<KvcsDriver> first_driver;
    std::unique_ptr<KvcsDriver> second_driver;
    std::unique_ptr<ScopedKvcsMutationHooks> hooks;
};

TEST_F(KvcsMutationGateTest, MultipartGateBlocksInlinePublication) {
    RunLayoutRace(true);
}

TEST_F(KvcsMutationGateTest, InlineGateBlocksMultipartPublication) {
    RunLayoutRace(false);
}

TEST_F(KvcsMutationGateTest, DeleteGateSerializesWriterAndRepeatedDelete) {
    const ObjectKey key = "delete-writer-order";
    const ObjectKey unrelated_key = "delete-writer-unrelated";
    const auto gate = GateKey(key);
    std::string original = "old";
    std::string successor = "new";
    std::string unrelated = "xyz";
    auto original_put = Puts(key, original);
    auto successor_put = Puts(key, successor);
    const std::array<ObjectKey, 1> keys{key};
    ExpectOk(first_driver->BatchPut(original_put), 1);
    hooks->PauseDelete(key);
    const size_t deleting =
        hooks->Start([&] { return first_driver->BatchDelete(keys); });
    const bool delete_entered = hooks->AwaitDelete();
    const auto logical_queries_before = hooks->QueryCalls(key);
    bool writer_ready = false;
    bool repeat_ready = false;
    KvcsIoResults blocked_writer, blocked_delete;
    if (delete_entered) {
        auto contested = successor_put;
        contested.push_back(Puts(unrelated_key, unrelated).front());
        const size_t writing =
            hooks->Start([&] { return second_driver->BatchPut(contested); });
        const size_t repeating =
            hooks->Start([&] { return second_driver->BatchDelete(keys); });
        writer_ready = hooks->Ready(writing);
        repeat_ready = hooks->Ready(repeating);
        if (!writer_ready || !repeat_ready) hooks->ReleaseAll();
        blocked_writer = hooks->Join(writing);
        blocked_delete = hooks->Join(repeating);
    }
    const auto physical_deletes = hooks->DeleteCalls(key);
    const auto logical_queries_after = hooks->QueryCalls(key);
    hooks->ReleaseAll();
    const bool delete_ready = hooks->Ready(deleting);
    const auto deleted = hooks->Join(deleting);
    ASSERT_TRUE(delete_entered);
    ASSERT_TRUE(writer_ready);
    ASSERT_TRUE(repeat_ready);
    ASSERT_TRUE(delete_ready);
    ExpectOk(deleted, 1);
    ASSERT_EQ(blocked_writer.size(), 2u);
    ExpectIncomplete({blocked_writer.front()}, 1);
    EXPECT_TRUE(blocked_writer.back());
    ExpectIncomplete(blocked_delete, 1);
    EXPECT_EQ(logical_queries_after, logical_queries_before);
    EXPECT_EQ(physical_deletes, 1u);
    EXPECT_EQ(hooks->DeleteCalls(gate), 2u);
    ExpectAbsent(*second_driver, key);
    ExpectBytes(*second_driver, unrelated_key, unrelated);

    // A late delete return must not release a successor's new gate.
    hooks->PauseDelete(gate, true);
    const std::array<ObjectKey, 2> repeated_keys{key, key};
    const size_t late_delete =
        hooks->Start([&] { return first_driver->BatchDelete(repeated_keys); });
    const bool release_entered = hooks->AwaitDelete();
    hooks->PausePut(key);
    size_t writing = 0;
    bool successor_entered = false;
    if (release_entered) {
        writing = hooks->Start(
            [&] { return second_driver->BatchPut(successor_put); });
        successor_entered = hooks->AwaitPut();
    }
    hooks->ReleaseDelete();
    const bool late_ready = hooks->Ready(late_delete);
    if (!late_ready) hooks->ReleaseAll();
    const auto late_result = hooks->Join(late_delete);
    KvcsIoResults still_blocked;
    bool contender_ready = false;
    if (successor_entered && late_ready) {
        const size_t repeating =
            hooks->Start([&] { return first_driver->BatchDelete(keys); });
        contender_ready = hooks->Ready(repeating);
        if (!contender_ready) hooks->ReleaseAll();
        still_blocked = hooks->Join(repeating);
    }
    const auto releases_before_successor = hooks->DeleteCalls(gate);
    hooks->ReleaseAll();
    KvcsIoResults written;
    bool successor_ready = false;
    if (release_entered) {
        successor_ready = hooks->Ready(writing);
        written = hooks->Join(writing);
    }
    ASSERT_TRUE(release_entered);
    ASSERT_TRUE(successor_entered);
    ASSERT_TRUE(late_ready);
    ASSERT_TRUE(contender_ready);
    ASSERT_TRUE(successor_ready);
    ExpectOk(late_result, repeated_keys.size());
    ExpectIncomplete(still_blocked, 1);
    ExpectOk(written, 1);
    EXPECT_EQ(releases_before_successor, 3u);
    EXPECT_EQ(hooks->DeleteCalls(gate), 4u);
    ExpectBytes(*first_driver, key, successor);
    const std::array<ObjectKey, 2> cleanup{key, unrelated_key};
    ExpectOk(first_driver->BatchDelete(cleanup), cleanup.size());
    ExpectAbsent(*second_driver, key);
}

TEST_F(KvcsMutationGateTest, AmbiguousGateReleaseRetainsExclusiveOwnership) {
    const ObjectKey key = "ambiguous-gate-release";
    const auto gate = GateKey(key);
    std::string value = "abc";
    std::string contender = "xyz";
    auto puts = Puts(key, value);
    hooks->FailGateRelease(gate);
    ExpectIncomplete(first_driver->BatchPut(puts), 1);
    EXPECT_EQ(hooks->DeleteCalls(gate), 1u);
    // A fresh client cannot inherit the failed writer's local quarantine.
    auto fresh = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(fresh);
    auto& driver = *fresh->front();
    ASSERT_TRUE(driver.Init());
    const std::array<ObjectKey, 1> keys{key};
    for (int i = 0; i < 2; ++i) {
        ExpectIncomplete(driver.BatchPut(Puts(key, contender)), 1);
        ExpectIncomplete(driver.BatchDelete(keys), 1);
        ExpectIncomplete(first_driver->BatchPut(puts), 1);
    }
    EXPECT_EQ(hooks->PutCalls(gate), 1u);
    EXPECT_EQ(hooks->PutCalls(key), 1u);
    EXPECT_EQ(hooks->DeleteCalls(gate), 1u);
    EXPECT_EQ(hooks->DeleteCalls(key), 0u);
    ExpectBytes(driver, key, value);
    const ObjectKey unrelated_key = "release-failure-unrelated";
    ExpectOk(driver.BatchPut(Puts(unrelated_key, contender)), 1);
    ExpectBytes(driver, unrelated_key, contender);
    const std::array<ObjectKey, 1> unrelated_keys{unrelated_key};
    ExpectOk(driver.BatchDelete(unrelated_keys), 1);
}

TEST_F(KvcsMutationGateTest, MutationGateReleaseTracksKnownPublicationOutcome) {
    for (const bool ambiguous : {false, true}) {
        const ObjectKey key =
            ambiguous ? "ambiguous-manifest-gate" : "rejected-manifest-gate";
        const auto gate = GateKey(key);
        std::string value = std::string(32, 'a') + "z";
        auto puts = Puts(key, value);
        {
            ScopedKvcsLowLevelPutFailures failure(
                {{key + ".manifest", ambiguous ? -ETIMEDOUT : -EINVAL}});
            const auto result = first_driver->BatchPut(puts);
            EXPECT_EQ(failure.FailureCount(), 1u);
            ASSERT_EQ(result.size(), 2u);
            for (const auto& item : result) {
                EXPECT_FALSE(item);
                if (!item)
                    EXPECT_EQ(item.error(), ambiguous
                                                ? ErrorCode::KVCS_INCOMPLETE
                                                : ErrorCode::INVALID_PARAMS);
            }
        }
        EXPECT_EQ(hooks->DeleteCalls(gate), ambiguous ? 0u : 1u);
        auto fresh = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        ASSERT_TRUE(fresh);
        auto& driver = *fresh->front();
        ASSERT_TRUE(driver.Init());
        const std::array<ObjectKey, 1> keys{key};
        if (ambiguous) {
            std::string inline_value = "xyz";
            ExpectIncomplete(driver.BatchPut(Puts(key, inline_value)), 1);
            ExpectIncomplete(driver.BatchDelete(keys), 1);
            ExpectIncomplete(first_driver->BatchPut(puts), puts.size());
            EXPECT_EQ(hooks->DeleteCalls(gate), 0u);
            EXPECT_EQ(hooks->DeleteCalls(key + ".part_0"), 0u);
            EXPECT_EQ(hooks->DeleteCalls(key + ".part_1"), 0u);
            EXPECT_EQ(hooks->DeleteCalls(key + ".manifest"), 0u);
            const ObjectKey unrelated_key = "ambiguous-publication-unrelated";
            ExpectOk(driver.BatchPut(Puts(unrelated_key, inline_value)), 1);
            const std::array<ObjectKey, 1> unrelated_keys{unrelated_key};
            ExpectOk(driver.BatchDelete(unrelated_keys), 1);
        } else {
            ExpectAbsent(driver, key);
            ExpectOk(driver.BatchPut(puts), puts.size());
            EXPECT_EQ(hooks->DeleteCalls(gate), 2u);
            ExpectBytes(driver, key, value);
            ExpectOk(driver.BatchDelete(keys), 1);
            EXPECT_EQ(hooks->DeleteCalls(gate), 3u);
        }
    }
}

TEST_F(KvcsMutationGateTest,
       SameKeyStaleLayoutPreservesKnownGenerationFastPath) {
    const ObjectKey key = "same-key-stale-and-current-generation";
    std::string original(64, 'o');
    ExpectOk(first_driver->BatchPut(Puts(key, original)), 2);
    auto stale = BuildKvcsManifest(key, original.size(), 32);
    ASSERT_TRUE(stale);
    ASSERT_EQ(stale->write_generation, UUID{});
    const std::array<ObjectKey, 1> keys{key};
    ExpectOk(first_driver->BatchDelete(keys), 1);
    std::string replacement =
        std::string(32, 'a') + std::string(32, 'b') + std::string(6, 'c');
    ExpectOk(first_driver->BatchPut(Puts(key, replacement)), 3);
    const auto query = second_driver->BatchQueryForRead(keys, std::nullopt);
    ASSERT_EQ(query.size(), 1u);
    ASSERT_TRUE(query[0]);
    ASSERT_NE(query[0]->write_generation, UUID{});
    ASSERT_EQ(query[0]->total_size, 70u);
    std::string stale_output(64, '!');
    std::string current_output(70, '!');
    const Slice stale_destination{stale_output.data(), stale_output.size()};
    const Slice current_destination{current_output.data(),
                                    current_output.size()};
    auto stale_gets =
        BuildKvcsShardGetRequests(*stale, {&stale_destination, 1});
    auto current_gets =
        BuildKvcsShardGetRequests(*query[0], {&current_destination, 1});
    ASSERT_TRUE(stale_gets);
    ASSERT_TRUE(current_gets);
    ASSERT_EQ(stale_gets->size(), 2u);
    ASSERT_EQ(current_gets->size(), 3u);
    // Interleave stale and current requests to detect key-wide rejection.
    const std::array<KvcsShardGetRequest, 5> mixed{
        (*current_gets)[0], (*stale_gets)[0], (*current_gets)[1],
        (*stale_gets)[1], (*current_gets)[2]};
    const auto mixed_queries_before = kvcs_query_calls.load();
    const auto mixed_gets_before = kvcs_get_into_calls.load();
    const auto results = second_driver->BatchGet(mixed);
    EXPECT_EQ(kvcs_query_calls.load(), mixed_queries_before);
    EXPECT_EQ(kvcs_get_into_calls.load(), mixed_gets_before + 2);
    ASSERT_EQ(results.size(), mixed.size());
    for (size_t i : {1u, 3u}) {
        EXPECT_FALSE(results[i]);
        if (!results[i])
            EXPECT_EQ(results[i].error(), ErrorCode::KVCS_INCOMPLETE);
    }
    for (size_t i : {0u, 2u, 4u}) EXPECT_TRUE(results[i]);
    EXPECT_EQ(stale_output, std::string(64, '!'));
    EXPECT_EQ(current_output, replacement);
    std::fill(current_output.begin(), current_output.end(), '!');
    const auto queries_before = kvcs_query_calls.load();
    const auto gets_before = kvcs_get_into_calls.load();
    ExpectOk(second_driver->BatchGet(*current_gets), current_gets->size());
    EXPECT_EQ(current_output, replacement);
    EXPECT_EQ(kvcs_query_calls.load(), queries_before);
    EXPECT_EQ(kvcs_get_into_calls.load(), gets_before + 1);
    ExpectOk(first_driver->BatchDelete(keys), 1);
}

TEST_F(KvcsMutationGateTest, ReservedMutationKeysPreserveLiveObject) {
    const ObjectKey key = "reserved-mutation-live-object";
    std::string value = std::string(32, 'r') + "z";
    ExpectOk(first_driver->BatchPut(Puts(key, value)), 2);
    const auto query = second_driver->BatchQueryForRead(
        std::array<ObjectKey, 1>{key}, std::nullopt);
    ASSERT_EQ(query.size(), 1u);
    ASSERT_TRUE(query[0]);
    std::ostringstream generation;
    generation << std::hex;
    generation.fill('0');
    generation.width(16);
    generation << query[0]->write_generation.first;
    generation.width(16);
    generation << query[0]->write_generation.second;
    const std::array<ObjectKey, 6> reserved{
        GateKey(key),
        "!raw",
        "mc2:raw",
        key + ".manifest",
        key + ".part_0",
        "mc2:" + object_storage_signing::Sha256Hex(key) + "." +
            generation.str() + ".part_0"};
    std::string raw_value = "bad";
    for (const auto& raw_key : reserved) {
        const auto puts_before = hooks->PutCalls(raw_key);
        const auto deletes_before = hooks->DeleteCalls(raw_key);
        const auto queries_before = kvcs_query_calls.load();
        const auto put = second_driver->BatchPut(Puts(raw_key, raw_value));
        const auto deleted =
            second_driver->BatchDelete(std::array<ObjectKey, 1>{raw_key});
        ASSERT_EQ(put.size(), 1u);
        ASSERT_EQ(deleted.size(), 1u);
        EXPECT_FALSE(put[0]);
        EXPECT_FALSE(deleted[0]);
        if (!put[0]) EXPECT_EQ(put[0].error(), ErrorCode::INVALID_PARAMS);
        if (!deleted[0])
            EXPECT_EQ(deleted[0].error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(hooks->PutCalls(raw_key), puts_before);
        EXPECT_EQ(hooks->DeleteCalls(raw_key), deletes_before);
        EXPECT_EQ(kvcs_query_calls.load(), queries_before);
    }
    ExpectBytes(*first_driver, key, value);
    ExpectOk(first_driver->BatchDelete(std::array<ObjectKey, 1>{key}), 1);
}

TEST(KvcsDriverTest, MutationGateIdentityIgnoresLogicalKeyBudget) {
    for (const auto& budgets : {std::pair{"1", "64"}, std::pair{"64", "70"}}) {
        KvcsLowLevelEnvironment environment;
        environment.max_key_size.Set(budgets.first);
        auto first = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        environment.max_key_size.Set(budgets.second);
        auto second = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        ASSERT_TRUE(first);
        ASSERT_TRUE(second);
        auto& first_driver = *first->front();
        auto& second_driver = *second->front();
        ASSERT_TRUE(first_driver.Init());
        ASSERT_TRUE(second_driver.Init());
        struct SharedBackend {
            SharedBackend() {
                kvcs_shared_mock_client = nullptr;
                kvcs_share_mock_backend = true;
            }
            ~SharedBackend() {
                kvcs_share_mock_backend = false;
                kvcs_shared_mock_client = nullptr;
            }
        } shared_backend;
        const ObjectKey key = "k";
        std::string value = "one";
        const KvcsShardPutRequest put{.logical_key = key,
                                      .slices = {{value.data(), value.size()}},
                                      .size = value.size()};
        struct ReleaseGate {
            ~ReleaseGate() {
                std::lock_guard lock(kvcs_put_gate_mutex);
                kvcs_put_gate_released = true;
                kvcs_put_gate_changed.notify_all();
            }
        };
        auto gate = std::make_unique<ReleaseGate>();
        {
            std::lock_guard lock(kvcs_put_gate_mutex);
            kvcs_put_gate_client = nullptr;
            kvcs_put_gate_key = key;
            kvcs_put_gate_entered = false;
            kvcs_put_gate_released = false;
        }
        auto pending = std::async(std::launch::async, [&] {
            return first_driver.BatchPut({&put, 1});
        });
        bool entered;
        {
            std::unique_lock lock(kvcs_put_gate_mutex);
            entered = kvcs_put_gate_changed.wait_for(
                lock, std::chrono::seconds(5),
                [] { return kvcs_put_gate_entered; });
        }
        if (!entered) {
            gate.reset();
            pending.get();
            FAIL() << "writer did not reach root publication";
        }
        const auto competing = second_driver.BatchPut({&put, 1});
        std::string unrelated_value = "ok";
        const KvcsShardPutRequest unrelated{
            .logical_key = "u",
            .slices = {{unrelated_value.data(), unrelated_value.size()}},
            .size = unrelated_value.size()};
        const auto independent = second_driver.BatchPut({&unrelated, 1});
        gate.reset();
        const auto acknowledged = pending.get();
        ASSERT_EQ(competing.size(), 1u);
        ASSERT_FALSE(competing[0]);
        EXPECT_EQ(competing[0].error(), ErrorCode::KVCS_INCOMPLETE);
        ASSERT_EQ(acknowledged.size(), 1u);
        ASSERT_TRUE(acknowledged[0]);
        ASSERT_EQ(independent.size(), 1u);
        ASSERT_TRUE(independent[0]);
        std::string output(value.size(), '!');
        const KvcsShardGetRequest get{
            .logical_key = key,
            .slices = {{output.data(), output.size()}},
            .size = output.size()};
        ASSERT_TRUE(second_driver.BatchGet({&get, 1})[0]);
        EXPECT_EQ(output, value);
        const std::array<ObjectKey, 2> keys{key, "u"};
        for (const auto& result : second_driver.BatchDelete(keys))
            ASSERT_TRUE(result);
        const std::array<ObjectKey, 1> absent{key};
        for (const auto& result : first_driver.BatchQuery(absent)) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }
}

TEST(KvcsDriverTest, RequiredQueryUsesOperationBudget) {
    KvcsLowLevelEnvironment environment;
    ScopedEnvVar operation_timeout("MOONCAKE_KVCS_OPERATION_TIMEOUT_MS");
    ScopedEnvVar query_timeout("MOONCAKE_KVCS_QUERY_TIMEOUT_MS");
    operation_timeout.Set("2000");
    query_timeout.Set("50");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    std::string value = "abc";
    const ObjectKey key = "required-budget";
    const KvcsShardPutRequest put{.logical_key = key,
                                  .slices = {{value.data(), value.size()}},
                                  .size = value.size()};
    ASSERT_TRUE(driver.BatchPut({&put, 1})[0]);
    const std::array<ObjectKey, 1> keys{key};
    ASSERT_TRUE(driver.BatchQuery(keys)[0]);
    EXPECT_GT(kvcs_get_budget_ns.load(), 1000LL * 1000 * 1000);
    ASSERT_TRUE(driver.BatchQueryUntil(
        keys,
        std::chrono::steady_clock::now() + std::chrono::milliseconds(200))[0]);
    EXPECT_LE(kvcs_get_budget_ns.load(), 50LL * 1000 * 1000);
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
}

TEST(KvcsDriverTest, ExpiredLogicalPutPreflightDoesNotRestartQueryBudget) {
    KvcsLowLevelEnvironment environment;
    ScopedEnvVar operation_timeout("MOONCAKE_KVCS_OPERATION_TIMEOUT_MS");
    operation_timeout.Set("100");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    std::string value = "abc";
    const KvcsShardPutRequest put{
        // An inline key at the limit has no valid manifest key, so the
        // expired logical miss reaches PutRecords without another I/O.
        .logical_key = std::string(driver.MaxKeySize(), 'k'),
        .slices = {{value.data(), value.size()}},
        .size = value.size(),
    };
    kvcs_query_calls_at_delay = 0;
    kvcs_query_completion_delay_ms = 150;
    const auto results = driver.BatchPut({&put, 1});
    kvcs_query_completion_delay_ms = 0;
    ASSERT_NE(kvcs_query_calls_at_delay.load(), 0u);
    EXPECT_EQ(kvcs_query_calls.load(), kvcs_query_calls_at_delay.load());
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::RPC_TIMEOUT);
}

TEST(KvcsObjectStorageAdapterTest, KnownLengthReadDoesNotFetchValueForLength) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    const ObjectKey key = "known-length";
    std::string value = "abc";
    ASSERT_TRUE(adapter.Put(key, std::span<const char>(value)));
    std::string output(value.size(), '\0');
    const ObjectStorageGetRequest request{
        key, {{output.data(), output.size()}}, value.size()};
    const auto before = kvcs_get_calls.load();
    const auto read = adapter.BatchGetInto({&request, 1});
    ASSERT_TRUE(read[0]);
    EXPECT_EQ(output, value);
    EXPECT_EQ(kvcs_get_calls.load(), before + 1);
    const std::array<ObjectKey, 1> keys{key};
    const auto discovery = adapter.BatchQueryProvider(keys);
    ASSERT_TRUE(discovery[0]);
    EXPECT_EQ(discovery[0]->total_size, value.size());
    EXPECT_GT(kvcs_get_calls.load(), before);
    ASSERT_TRUE(adapter.Delete(key));
}
TEST(KvcsObjectStorageAdapterTest,
     ReplacementReservesPhysicalKeySuffixBeforeDeletingOldValue) {
    KvcsLowLevelEnvironment environment;
    FileStorageConfig config;
    config.kvcs_tenant_id = "key-limit";
    const ObjectKey key = "replacement-root-limit";
    const auto encoded = EncodeKvcsKey(config.kvcs_tenant_id, key);
    environment.max_key_size.Set(std::to_string(encoded.size()).c_str());
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    const std::string old_value = "old";
    ASSERT_TRUE(adapter.Put(key, std::span<const char>(old_value)));
    std::string new_value(70, 'n');
    const ObjectStoragePutRequest put{
        key, {{new_value.data(), new_value.size()}}, true};
    const auto results = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
    std::array<char, 3> output{};
    const auto read = adapter.Get(key, output.data(), output.size());
    EXPECT_TRUE(read);
    EXPECT_EQ(std::string(output.data(), output.size()), old_value);
    EXPECT_TRUE(adapter.Delete(key));
}

TEST(KvcsObjectStorageAdapterTest,
     MultipartGenerationKeyBudgetRejectsReplacementBeforeDelete) {
    KvcsLowLevelEnvironment environment;
    environment.max_key_size.Set("42");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    const ObjectKey key = "k";
    const std::string old_value = "old";
    ASSERT_TRUE(adapter.Put(key, std::span<const char>(old_value)));
    std::string new_value(33, 'n');
    const ObjectStoragePutRequest replacement{
        .logical_key = key,
        .slices = {{new_value.data(), new_value.size()}},
        .replace_existing = true};
    const auto before_delete = kvcs_delete_calls.load();
    const auto results = adapter.BatchPutV({&replacement, 1});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(kvcs_delete_calls.load(), before_delete);
    std::array<char, 3> output{};
    EXPECT_TRUE(adapter.Get(key, output.data(), output.size()));
    EXPECT_EQ(std::string(output.data(), output.size()), old_value);
    EXPECT_TRUE(adapter.Delete(key));
}

TEST(KvcsObjectStorageAdapterTest,
     SinglePartOnlyOversizedReplacementPreservesOldValue) {
    KvcsLowLevelEnvironment environment;
    environment.single_part_only.Set("1");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    EXPECT_TRUE(drivers->front()->SinglePartOnly());
    EXPECT_EQ(drivers->front()->MaxValueSize(), 32u);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    const ObjectKey key = "single-part-replacement";
    const std::string old_value(32, 'o');
    ASSERT_TRUE(adapter.Put(key, std::span<const char>(old_value)));
    std::string new_value(33, 'n');
    const ObjectStoragePutRequest put{
        key, {{new_value.data(), new_value.size()}}, true};
    {
        ScopedKvcsLowLevelDeleteFailures no_delete(1);
        const auto result = adapter.BatchPutV({&put, 1});
        ASSERT_EQ(result.size(), 1u);
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(no_delete.FailureCount(), 0u);
    }
    std::array<char, 32> output{};
    ASSERT_TRUE(adapter.Get(key, output.data(), output.size()));
    EXPECT_EQ(std::string(output.data(), output.size()), old_value);
    ASSERT_TRUE(adapter.Delete(key));
}

TEST(KvcsDriverTest, SinglePartOnlyAcceptsRawValueAtLimitAndRejectsOverflow) {
    KvcsLowLevelEnvironment environment;
    environment.single_part_only.Set("1");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    ASSERT_TRUE(driver.SinglePartOnly());
    const ObjectKey key = "single-part-raw-limit";
    std::string value(32, 'v');
    const KvcsShardPutRequest put{.logical_key = key,
                                  .slices = {{value.data(), value.size()}},
                                  .size = value.size()};
    ASSERT_TRUE(driver.BatchPut({&put, 1})[0]);
    std::string oversized(33, 'x');
    const KvcsShardPutRequest overflow{
        .logical_key = key,
        .slices = {{oversized.data(), oversized.size()}},
        .size = oversized.size()};
    const auto result = driver.BatchPut({&overflow, 1});
    ASSERT_EQ(result.size(), 1u);
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::INVALID_PARAMS);
    const std::array<ObjectKey, 1> keys{key};
    const auto metadata = driver.BatchQuery(keys);
    ASSERT_TRUE(metadata[0]);
    EXPECT_EQ(metadata[0]->total_size, value.size());
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
}

TEST(KvcsObjectStorageAdapterTest, ExistenceNeverReadsInlineOrManifestPayload) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    std::string inline_value = "abc";
    std::string sharded_value(70, 's');
    ASSERT_TRUE(
        adapter.Put("exists-inline", std::span<const char>(inline_value)));
    const ObjectStoragePutRequest sharded_put{
        .logical_key = "exists-sharded",
        .slices = {{sharded_value.data(), sharded_value.size()}}};
    ASSERT_TRUE(adapter.BatchPutV({&sharded_put, 1})[0]);
    const auto before_get = kvcs_get_calls.load();
    const auto before_into = kvcs_get_into_calls.load();
    const std::array<ObjectKey, 3> keys{"exists-inline", "exists-sharded",
                                        "exists-missing"};
    const auto results =
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists);
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0]);
    ASSERT_TRUE(results[1]);
    EXPECT_FALSE(results[0]->layout_known);
    EXPECT_FALSE(results[1]->layout_known);
    ASSERT_FALSE(results[2]);
    EXPECT_EQ(results[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(adapter.Exists(keys[0]).value());
    EXPECT_TRUE(adapter.Exists(keys[1]).value());
    EXPECT_FALSE(adapter.Exists(keys[2]).value());
    EXPECT_EQ(kvcs_get_calls.load(), before_get);
    EXPECT_EQ(kvcs_get_into_calls.load(), before_into);
    ASSERT_TRUE(adapter.Delete(keys[0]));
    ASSERT_TRUE(adapter.Delete(keys[1]));
}

TEST(KvcsObjectStorageAdapterTest, ExistenceHintsDoNotAssumeSinglePart) {
    KvcsLowLevelEnvironment environment;
    ScopedEnvVar cache_enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    std::string inline_value = "inline";
    std::string sharded_value = std::string(32, 'a') + std::string(32, 'b') +
                                std::string(32, 'c') + std::string(32, 'd') +
                                'e';
    for (const char* enabled : {"1", "0"}) {
        SCOPED_TRACE(enabled);
        cache_enabled.Set(enabled);
        auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        ASSERT_TRUE(drivers);
        KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                         KvcsAccessMode::kLowLevel,
                                         std::move(drivers->front()));
        ASSERT_TRUE(adapter.Init());
        for (const auto* mode : {"unknown", "known", "stale", "missing"}) {
            SCOPED_TRACE(mode);
            const std::string_view layout_mode(mode);
            for (auto* value : {&inline_value, &sharded_value}) {
                const auto key =
                    std::string(mode) + std::to_string(value->size());
                ObjectStoragePutLayout layout;
                if (layout_mode != "missing") {
                    const ObjectStoragePutRequest put{
                        key, {{value->data(), value->size()}}, false, &layout};
                    ASSERT_TRUE(adapter.BatchPutV({&put, 1})[0]);
                    EXPECT_EQ(layout.object_size, value->size());
                    EXPECT_EQ(layout.chunk_size,
                              std::min<size_t>(32, value->size()));
                    if (layout_mode == "known") {
                        std::string different = "not-the-stored-layout";
                        ObjectStoragePutLayout existing;
                        const ObjectStoragePutRequest duplicate{
                            key,
                            {{different.data(), different.size()}},
                            false,
                            &existing};
                        ASSERT_TRUE(adapter.BatchPutV({&duplicate, 1})[0]);
                        EXPECT_EQ(existing.object_size, layout.object_size);
                        EXPECT_EQ(existing.chunk_size, layout.chunk_size);
                    }
                }

                ObjectStorageQueryContext context{.logical_key = key,
                                                  .layout_known = false,
                                                  .from_kvcs_index = true};
                if (layout_mode != "unknown") {
                    const size_t chunk =
                        layout_mode == "known"
                            ? layout.chunk_size
                            : (value->size() <= 32 ? value->size() / 2
                                                   : value->size());
                    auto manifest =
                        BuildKvcsManifest(key, value->size(), chunk);
                    ASSERT_TRUE(manifest);
                    context = std::move(*manifest);
                    context.from_kvcs_index = true;
                }
                std::string output(value->size(), '!');
                size_t size = 0;
                const ObjectStorageGetRequest read{
                    key,
                    {{output.data(), output.size()}},
                    output.size(),
                    {},
                    &size};
                const tl::expected<ObjectStorageQueryContext, ErrorCode> hint =
                    context;
                const auto before_queries = kvcs_query_calls.load();
                const auto results = adapter.BatchGetIntoWithQueryContexts(
                    {&read, 1}, {&hint, 1});
                ASSERT_EQ(results.size(), 1u);
                if (layout_mode == "missing") {
                    ASSERT_FALSE(results[0]);
                    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_NOT_FOUND);
                    EXPECT_EQ(size, 0u);
                } else {
                    EXPECT_TRUE(results[0]) << toString(
                        results[0] ? ErrorCode::OK : results[0].error());
                    EXPECT_EQ(output, *value);
                    EXPECT_EQ(size, value->size());
                    if (layout_mode == "known")
                        EXPECT_EQ(kvcs_query_calls.load(), before_queries);
                }
            }
        }
    }
}

#ifdef MOONCAKE_KVCS_TEST_WRAP
TEST(KvcsObjectStorageAdapterTest,
     IndexedLayoutRejectsLargerReplacementForFixedDestination) {
    KvcsLowLevelEnvironment environment;
    ScopedEnvVar cache_enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    cache_enabled.Set("0");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    struct SharedBackend {
        SharedBackend() {
            kvcs_shared_mock_client = nullptr;
            kvcs_share_mock_backend = true;
        }
        ~SharedBackend() {
            kvcs_share_mock_backend = false;
            kvcs_shared_mock_client = nullptr;
        }
    } shared_backend;
    const ObjectKey key = "indexed-fixed-replacement";
    std::string original(64, 'o');
    const ObjectStoragePutRequest initial{
        .logical_key = key, .slices = {{original.data(), original.size()}}};
    const auto initial_results = adapter.BatchPutV({&initial, 1});
    ASSERT_EQ(initial_results.size(), 1u);
    ASSERT_TRUE(initial_results[0]);
    auto context = BuildKvcsManifest(key, original.size(), 32);
    ASSERT_TRUE(context);
    context->from_kvcs_index = true;
    ASSERT_TRUE(context->layout_known);
    ASSERT_EQ(context->total_shard, 2u);
    ASSERT_EQ(context->write_generation, UUID{});
    std::string replacement =
        std::string(32, 'a') + std::string(32, 'b') + std::string(6, 'c');
    const ObjectStoragePutRequest put{
        .logical_key = key,
        .slices = {{replacement.data(), replacement.size()}},
        .replace_existing = true};
    const auto written = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(written.size(), 1u);
    ASSERT_TRUE(written[0]);
    std::string output(64, '!');
    size_t actual_size = 99;
    const ObjectStorageGetRequest request{
        .logical_key = key,
        .slices = {{output.data(), output.size()}},
        .expected_size = output.size(),
        .actual_size = &actual_size};
    const tl::expected<ObjectStorageQueryContext, ErrorCode> hint = *context;
    const auto results =
        adapter.BatchGetIntoWithQueryContexts({&request, 1}, {&hint, 1});
    ASSERT_EQ(results.size(), 1u);
    EXPECT_FALSE(results[0]);
    if (!results[0]) EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(output, std::string(64, '!'));
    EXPECT_EQ(actual_size, 99u);
    EXPECT_TRUE(adapter.Delete(key));
}

TEST(KvcsObjectStorageAdapterTest,
     IndexedLayoutRevalidatesLargerReplacementWithPrepare) {
    KvcsLowLevelEnvironment environment;
    ScopedEnvVar cache_enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    cache_enabled.Set("0");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    struct SharedBackend {
        SharedBackend() {
            kvcs_shared_mock_client = nullptr;
            kvcs_share_mock_backend = true;
        }
        ~SharedBackend() {
            kvcs_share_mock_backend = false;
            kvcs_shared_mock_client = nullptr;
        }
    } shared_backend;
    const ObjectKey key = "indexed-prepared-replacement";
    std::string original(64, 'o');
    const ObjectStoragePutRequest initial{
        .logical_key = key, .slices = {{original.data(), original.size()}}};
    const auto initial_results = adapter.BatchPutV({&initial, 1});
    ASSERT_EQ(initial_results.size(), 1u);
    ASSERT_TRUE(initial_results[0]);
    auto context = BuildKvcsManifest(key, original.size(), 32);
    ASSERT_TRUE(context);
    context->from_kvcs_index = true;
    ASSERT_TRUE(context->layout_known);
    ASSERT_EQ(context->total_shard, 2u);
    ASSERT_EQ(context->write_generation, UUID{});
    std::string replacement =
        std::string(32, 'a') + std::string(32, 'b') + std::string(6, 'c');
    const ObjectStoragePutRequest put{
        .logical_key = key,
        .slices = {{replacement.data(), replacement.size()}},
        .replace_existing = true};
    const auto written = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(written.size(), 1u);
    ASSERT_TRUE(written[0]);
    std::array<char, 96> output;
    output.fill('!');
    size_t actual_size = 99;
    size_t prepared_size = 0;
    const ObjectStorageGetRequest request{
        .logical_key = key,
        .expected_size = 0,
        .prepare =
            [&](size_t size) -> tl::expected<std::vector<Slice>, ErrorCode> {
            if (size > output.size())
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            prepared_size = size;
            return std::vector<Slice>{{output.data(), size}};
        },
        .actual_size = &actual_size};
    const tl::expected<ObjectStorageQueryContext, ErrorCode> hint = *context;
    const auto results =
        adapter.BatchGetIntoWithQueryContexts({&request, 1}, {&hint, 1});
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0])
        << toString(results[0] ? ErrorCode::OK : results[0].error());
    EXPECT_EQ(std::string(output.data(), replacement.size()), replacement);
    EXPECT_EQ(std::string(output.data() + replacement.size(),
                          output.size() - replacement.size()),
              std::string(26, '!'));
    EXPECT_EQ(actual_size, replacement.size());
    EXPECT_EQ(prepared_size, replacement.size());
    EXPECT_TRUE(adapter.Delete(key));
}
#endif

TEST(KvcsObjectStorageAdapterTest,
     UnknownInlineAllocatesOnceDuringSinglePayloadRead) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    const auto expect_get_bytes = [&](size_t bytes) {
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_NE(metrics.find("mooncake_kvcs_bytes_total{mode=\"low-level\","
                               "operation=\"get\","
                               "target=\"injected\",result=\"ok\"} " +
                               std::to_string(bytes) + "\n"),
                  std::string::npos);
    };
    std::string value = "abc";
    ASSERT_TRUE(adapter.Put("dynamic-inline", std::span<const char>(value)));
    std::string output;
    size_t actual_size = 0;
    size_t prepares = 0;
    ObjectStorageGetRequest request{
        .logical_key = "dynamic-inline",
        .prepare =
            [&](size_t size) -> tl::expected<std::vector<Slice>, ErrorCode> {
            ++prepares;
            output.resize(size);
            return std::vector<Slice>{{output.data(), output.size()}};
        },
        .actual_size = &actual_size};
    const auto before_get = kvcs_get_calls.load();
    const auto before_into = kvcs_get_into_calls.load();
    auto results = adapter.BatchGetInto({&request, 1});
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(output, value);
    EXPECT_EQ(actual_size, value.size());
    EXPECT_EQ(prepares, 1u);
    EXPECT_EQ(kvcs_get_calls.load(), before_get + 1);
    EXPECT_EQ(kvcs_get_into_calls.load(), before_into);
    expect_get_bytes(3);

    // Capacity does not invent a layout or require an exact-sized destination.
    output.assign(10, '!');
    request.prepare = {};
    request.slices = {{output.data(), output.size()}};
    results = adapter.BatchGetInto({&request, 1});
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(output, "abc!!!!!!!");
    EXPECT_EQ(actual_size, value.size());

    EXPECT_EQ(kvcs_get_calls.load(), before_get + 1);
    EXPECT_EQ(kvcs_get_into_calls.load(), before_into);
    expect_get_bytes(3);

    // A known expected version length still rejects another object length.
    output.assign(10, '!');
    request.slices = {{output.data(), output.size()}};
    request.expected_size = 4;
    actual_size = 99;
    results = adapter.BatchGetInto({&request, 1});
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(output, std::string(10, '!'));
    EXPECT_EQ(actual_size, 99u);
    EXPECT_EQ(kvcs_get_calls.load(), before_get + 1);
    EXPECT_EQ(kvcs_get_into_calls.load(), before_into);
    expect_get_bytes(3);
    ASSERT_TRUE(adapter.Delete(request.logical_key));
}

TEST(KvcsObjectStorageAdapterTest, ShardedReadPreparesOnceAndKeepsNativeBatch) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(drivers->front()));
    ASSERT_TRUE(adapter.Init());
    std::string value(70, 's');
    const ObjectStoragePutRequest put{.logical_key = "dynamic-sharded",
                                      .slices = {{value.data(), value.size()}}};
    ASSERT_TRUE(adapter.BatchPutV({&put, 1})[0]);
    std::string output;
    size_t actual_size = 0;
    size_t prepares = 0;
    const ObjectStorageGetRequest request{
        .logical_key = "dynamic-sharded",
        .prepare =
            [&](size_t size) -> tl::expected<std::vector<Slice>, ErrorCode> {
            ++prepares;
            output.resize(size);
            return std::vector<Slice>{{output.data(), output.size()}};
        },
        .actual_size = &actual_size};
    const auto before_get = kvcs_get_calls.load();
    const auto before_into = kvcs_get_into_calls.load();
    const auto results = adapter.BatchGetInto({&request, 1});
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(output, value);
    EXPECT_EQ(actual_size, value.size());
    EXPECT_EQ(prepares, 1u);
    EXPECT_EQ(kvcs_get_calls.load(), before_get);
    // One small manifest read and one native batch for all data shards.
    EXPECT_EQ(kvcs_get_into_calls.load(), before_into + 2);
    ASSERT_TRUE(adapter.Delete(request.logical_key));
}

TEST(KvcsDriverTest, DynamicReadDoesNotRepeatAllocationAcrossCallbacks) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    std::array<std::string, 2> outputs;
    std::array<size_t, 2> prepares{};
    std::array<size_t, 2> sizes{};
    std::array<KvcsShardGetRequest, 2> requests;
    for (size_t i = 0; i < requests.size(); ++i) {
        requests[i].logical_key = "callback-" + std::to_string(i);
        requests[i].actual_size = &sizes[i];
        requests[i].prepare =
            [&, i](size_t size) -> tl::expected<std::vector<Slice>, ErrorCode> {
            ++prepares[i];
            outputs[i].resize(size);
            return std::vector<Slice>{{outputs[i].data(), outputs[i].size()}};
        };
    }
    kvcs_get_repeat_success = true;
    const auto results = driver.BatchGet(requests);
    kvcs_get_repeat_success = false;
    ASSERT_TRUE(results[0]);
    ASSERT_TRUE(results[1]);
    EXPECT_EQ(outputs[0], "abc");
    EXPECT_EQ(outputs[1], "xyz");
    EXPECT_EQ(prepares, (std::array<size_t, 2>{1, 1}));
    EXPECT_EQ(sizes, (std::array<size_t, 2>{3, 3}));

    size_t throwing_prepares = 0;
    requests[0].prepare =
        [&](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
        ++throwing_prepares;
        throw std::runtime_error("allocation failed");
    };
    kvcs_get_repeat_success = true;
    const auto throwing_results = driver.BatchGet(requests);
    kvcs_get_repeat_success = false;
    ASSERT_FALSE(throwing_results[0]);
    EXPECT_EQ(throwing_results[0].error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_TRUE(throwing_results[1]);
    EXPECT_EQ(throwing_prepares, 1u);
}

#endif

TEST(KvcsDriverTest, LowLevelPreservesLongSingleShardKeys) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    ASSERT_EQ(drivers->size(), 1u);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    EXPECT_EQ(driver.MaxKeySize(), 256u);

    std::string key(256, 's');
    std::string value = "single-shard";
    const std::array<KvcsShardPutRequest, 1> puts{{
        {.logical_key = key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{value.data(), value.size()}},
         .size = value.size()},
    }};
    auto put_results = driver.BatchPut(puts);
    ASSERT_EQ(put_results.size(), 1u);
    ASSERT_TRUE(put_results[0]);

    const std::array<ObjectKey, 1> keys{key};
    auto queries = driver.BatchQuery(keys);
    ASSERT_EQ(queries.size(), 1u);
    ASSERT_TRUE(queries[0]);
    EXPECT_TRUE(queries[0]->layout_known);
    EXPECT_EQ(queries[0]->total_size, value.size());

    std::string output(value.size(), '\0');
    const std::array<KvcsShardGetRequest, 1> gets{{
        {.logical_key = key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{output.data(), output.size()}},
         .size = output.size()},
    }};
    auto get_results = driver.BatchGet(gets);
    ASSERT_EQ(get_results.size(), 1u);
    ASSERT_TRUE(get_results[0]);
    EXPECT_EQ(output, value);

    auto deletes = driver.BatchDelete(keys);
    ASSERT_EQ(deletes.size(), 1u);
    EXPECT_TRUE(deletes[0]);
}

TEST(KvcsDriverTest, LowLevelResolvesInlineSizesInNativeBatches) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    std::vector<std::string> keys;
    std::vector<std::string> values;
    for (size_t i = 0; i < 128; ++i) {
        keys.push_back("inline-size-" + std::to_string(i));
        values.emplace_back(1 + i % 32, 'x');
    }
    std::vector<KvcsShardPutRequest> puts;
    for (size_t i = 0; i < keys.size(); ++i)
        puts.push_back({.logical_key = keys[i],
                        .total_shard = 1,
                        .shard_id = 0,
                        .slices = {{values[i].data(), values[i].size()}},
                        .size = values[i].size()});
    for (const auto& result : driver.BatchPut(puts)) ASSERT_TRUE(result);
#ifdef MOONCAKE_KVCS_TEST_WRAP
    const auto before = kvcs_get_calls.load();
#endif
    auto queries = driver.BatchQuery(keys);
    ASSERT_EQ(queries.size(), keys.size());
    for (size_t i = 0; i < queries.size(); ++i) {
        ASSERT_TRUE(queries[i]) << i;
        EXPECT_TRUE(queries[i]->layout_known);
        EXPECT_EQ(queries[i]->total_size, values[i].size());
    }
#ifdef MOONCAKE_KVCS_TEST_WRAP
    EXPECT_LT(kvcs_get_calls.load() - before, keys.size());
    kvcs_get_multiple_callbacks = true;
    auto partial = driver.BatchQuery(std::span<const ObjectKey>(keys).first(2));
    kvcs_get_multiple_callbacks = false;
    ASSERT_EQ(partial.size(), 2u);
    ASSERT_FALSE(partial[0]);
    EXPECT_NE(partial[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(partial[1]);
    EXPECT_EQ(partial[1]->total_size, 3u);
    kvcs_fail_get = true;
    const auto deletes = driver.BatchDelete(keys);
    kvcs_fail_get = false;
    for (const auto& result : deletes) EXPECT_TRUE(result);
#else
    for (const auto& result : driver.BatchDelete(keys)) EXPECT_TRUE(result);
#endif
}

TEST(KvcsDriverTest, LowLevelEnforcesMultiShardPhysicalKeyBudget) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    std::string first(32, 'a');
    std::string second = "b";
    const auto make_puts = [&](const ObjectKey& key) {
        return std::array<KvcsShardPutRequest, 2>{{
            {.logical_key = key,
             .total_shard = 2,
             .shard_id = 0,
             .slices = {{first.data(), first.size()}},
             .size = first.size()},
            {.logical_key = key,
             .total_shard = 2,
             .shard_id = 1,
             .slices = {{second.data(), second.size()}},
             .size = second.size()},
        }};
    };

    const ObjectKey accepted_key(247, 'a');
    auto accepted = driver.BatchPut(make_puts(accepted_key));
    ASSERT_EQ(accepted.size(), 2u);
    ASSERT_TRUE(accepted[0]);
    ASSERT_TRUE(accepted[1]);
    const std::array<ObjectKey, 1> accepted_keys{accepted_key};
    auto accepted_query = driver.BatchQuery(accepted_keys);
    ASSERT_EQ(accepted_query.size(), 1u);
    ASSERT_TRUE(accepted_query[0]);
    EXPECT_EQ(accepted_query[0]->total_shard, 2u);
    EXPECT_TRUE(driver.BatchDelete(accepted_keys)[0]);

    const ObjectKey rejected_key(248, 'b');
    auto rejected = driver.BatchPut(make_puts(rejected_key));
    ASSERT_EQ(rejected.size(), 2u);
    ASSERT_FALSE(rejected[0]);
    ASSERT_FALSE(rejected[1]);
    EXPECT_EQ(rejected[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(rejected[1].error(), ErrorCode::INVALID_PARAMS);

    const std::array<ObjectKey, 1> long_missing_key{ObjectKey(256, 'm')};
    auto missing = driver.BatchQuery(long_missing_key);
    ASSERT_EQ(missing.size(), 1u);
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(KvcsDriverTest, LowLevelValidatesMaximumPartSuffix) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    // Keep this in sync with the driver's materialized-shard safety bound.
    // The largest supported shard id is 1048575; its part suffix consumes
    // 13 bytes, leaving 243 bytes for the logical key.
    constexpr uint32_t kMaxMaterializedShards = 1U << 20;
    char accepted_output = '\0';
    const std::array<KvcsShardGetRequest, 1> accepted{{
        {.logical_key = ObjectKey(243, 'a'),
         .total_shard = kMaxMaterializedShards,
         .shard_id = kMaxMaterializedShards - 1,
         .slices = {{&accepted_output, 1}},
         .size = 1},
    }};
    const auto accepted_results = driver.BatchGet(accepted);
    ASSERT_EQ(accepted_results.size(), 1u);
    ASSERT_FALSE(accepted_results[0]);
    EXPECT_EQ(accepted_results[0].error(), ErrorCode::OBJECT_NOT_FOUND);

    char rejected_output = '\0';
    const std::array<KvcsShardGetRequest, 1> rejected{{
        {.logical_key = ObjectKey(244, 'b'),
         .total_shard = kMaxMaterializedShards,
         .shard_id = kMaxMaterializedShards - 1,
         .slices = {{&rejected_output, 1}},
         .size = 1},
    }};
    const auto rejected_results = driver.BatchGet(rejected);
    ASSERT_EQ(rejected_results.size(), 1u);
    ASSERT_FALSE(rejected_results[0]);
    EXPECT_EQ(rejected_results[0].error(), ErrorCode::INVALID_PARAMS);
}

#ifdef MOONCAKE_KVCS_TEST_WRAP
TEST(KvcsDriverTest, LowLevelGenerationZeroRejectsChangedMultipartLayout) {
    KvcsLowLevelEnvironment environment;
    ScopedEnvVar cache_enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    cache_enabled.Set("0");
    auto writers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    auto readers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(writers);
    ASSERT_TRUE(readers);
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::move(writers->front()));
    ASSERT_TRUE(adapter.Init());
    auto& driver = *readers->front();
    ASSERT_TRUE(driver.Init());
    struct SharedBackend {
        SharedBackend() {
            kvcs_shared_mock_client = nullptr;
            kvcs_share_mock_backend = true;
        }
        ~SharedBackend() {
            kvcs_share_mock_backend = false;
            kvcs_shared_mock_client = nullptr;
        }
    } shared_backend;
    const ObjectKey key = "generation-zero-layout-replacement";
    const ObjectKey unrelated_key = "generation-zero-unrelated";
    std::string original(64, 'o');
    std::string unrelated = "unrelated";
    const std::array<ObjectStoragePutRequest, 2> initial{{
        {.logical_key = key, .slices = {{original.data(), original.size()}}},
        {.logical_key = unrelated_key,
         .slices = {{unrelated.data(), unrelated.size()}}},
    }};
    const auto initial_results = adapter.BatchPutV(initial);
    ASSERT_EQ(initial_results.size(), initial.size());
    for (const auto& result : initial_results) ASSERT_TRUE(result);
    auto context = BuildKvcsManifest(EncodeKvcsKey(key), original.size(), 32);
    ASSERT_TRUE(context);
    ASSERT_EQ(context->total_shard, 2u);
    ASSERT_EQ(context->write_generation, UUID{});
    std::string replacement =
        std::string(32, 'a') + std::string(32, 'b') + std::string(6, 'c');
    const ObjectStoragePutRequest put{
        .logical_key = key,
        .slices = {{replacement.data(), replacement.size()}},
        .replace_existing = true};
    const auto written = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(written.size(), 1u);
    ASSERT_TRUE(written[0]);
    const std::array<ObjectKey, 1> keys{context->logical_key};
    const auto query = driver.BatchQueryForRead(keys, std::nullopt);
    ASSERT_EQ(query.size(), 1u);
    ASSERT_TRUE(query[0]);
    ASSERT_EQ(query[0]->total_size, replacement.size());
    ASSERT_EQ(query[0]->total_shard, 3u);
    ASSERT_NE(query[0]->write_generation, UUID{});
    std::string output(64, '!');
    const Slice destination{output.data(), output.size()};
    auto gets = BuildKvcsShardGetRequests(*context, {&destination, 1});
    ASSERT_TRUE(gets);
    ASSERT_EQ(gets->size(), 2u);
    std::string unrelated_output(unrelated.size(), '!');
    gets->push_back(
        {.logical_key = EncodeKvcsKey(unrelated_key),
         .slices = {{unrelated_output.data(), unrelated_output.size()}},
         .size = unrelated_output.size()});
    const auto results = driver.BatchGet(*gets);
    ASSERT_EQ(results.size(), gets->size());
    for (size_t i = 0; i < 2; ++i) {
        EXPECT_FALSE(results[i]) << i;
        if (!results[i])
            EXPECT_EQ(results[i].error(), ErrorCode::KVCS_INCOMPLETE) << i;
    }
    EXPECT_EQ(output, std::string(64, '!'));
    EXPECT_TRUE(results[2]);
    EXPECT_EQ(unrelated_output, unrelated);
    EXPECT_TRUE(adapter.Delete(key));
    EXPECT_TRUE(adapter.Delete(unrelated_key));
}
#endif

TEST(KvcsDriverTest, LowLevelPrivateGenerationCodecAndReadBatching) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    ScopedEnvVar read_batch("MOONCAKE_KVCS_READ_KEYS_PER_BATCH");
    read_batch.Set("2");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const ObjectKey key = "private-generation";
    std::string value(70, '\0');
    for (size_t i = 0; i < value.size(); ++i) value[i] = static_cast<char>(i);
    const std::array<Slice, 2> input{
        {{value.data(), 19}, {value.data() + 19, value.size() - 19}}};
    auto puts = BuildKvcsShardPutRequests(key, input, 32);
    ASSERT_TRUE(puts);
    auto written = driver.BatchPut(*puts);
    ASSERT_EQ(written.size(), 3u);
    for (const auto& result : written) ASSERT_TRUE(result);
    const std::array<ObjectKey, 1> keys{key};
    const auto query = driver.BatchQueryForRead(keys, std::nullopt);
    ASSERT_TRUE(query[0]);
    const UUID generation = query[0]->write_generation;
    EXPECT_NE(generation, UUID{});
    std::array<uint8_t, 32> bytes{};
    const KvcsShardGetRequest raw{.logical_key = key + ".manifest",
                                  .slices = {{bytes.data(), bytes.size()}},
                                  .size = bytes.size()};
    ASSERT_TRUE(driver.BatchGet({&raw, 1})[0]);
    EXPECT_EQ(bytes[0], 'M');
    EXPECT_EQ(bytes[1], 'C');
    EXPECT_EQ(bytes[2], 2);
    EXPECT_EQ(bytes[3], 32);
    auto load = [&](size_t offset, size_t width) {
        uint64_t word = 0;
        for (size_t i = 0; i < width; ++i)
            word |= static_cast<uint64_t>(bytes[offset + i]) << (i * 8);
        return word;
    };
    EXPECT_EQ(load(4, 8), generation.first);
    EXPECT_EQ(load(12, 8), generation.second);
    EXPECT_EQ(load(20, 8), value.size());
    EXPECT_EQ(load(28, 4), 32u);
    const std::array<ObjectKey, 3> staging{key + ".part_0", key + ".part_1",
                                           key + ".part_2"};
    for (const auto& result : driver.BatchQuery(staging)) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    std::string output(value.size(), '!');
    const Slice destination{output.data(), output.size()};
    auto gets = BuildKvcsShardGetRequests(*query[0], {&destination, 1});
    ASSERT_TRUE(gets);
#ifdef MOONCAKE_KVCS_TEST_WRAP
    auto before = kvcs_get_into_calls.load();
#endif
    for (const auto& result : driver.BatchGet(*gets)) ASSERT_TRUE(result);
    EXPECT_EQ(output, value);
#ifdef MOONCAKE_KVCS_TEST_WRAP
    EXPECT_EQ(kvcs_get_into_calls.load(), before + 2);
#endif
    output.assign(value.size(), '!');
    for (auto& get : *gets) get.write_generation = {};
#ifdef MOONCAKE_KVCS_TEST_WRAP
    before = kvcs_get_into_calls.load();
#endif
    for (const auto& result : driver.BatchGet(*gets)) ASSERT_TRUE(result);
    EXPECT_EQ(output, value);
#ifdef MOONCAKE_KVCS_TEST_WRAP
    EXPECT_EQ(kvcs_get_into_calls.load(), before + 3);
#endif
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    const KvcsShardPutRequest borrowed{.logical_key = key + ".part_1",
                                       .slices = (*puts)[1].slices,
                                       .size = (*puts)[1].size};
    ASSERT_TRUE(fixtures.Put({&borrowed, 1})[0]);
    for (const auto& result : driver.BatchPut(*puts)) ASSERT_TRUE(result);
    const auto replacement = driver.BatchQueryForRead(keys, std::nullopt);
    ASSERT_TRUE(replacement[0]);
    EXPECT_NE(replacement[0]->write_generation, generation);
    const std::array<ObjectKey, 1> borrowed_key{borrowed.logical_key};
    EXPECT_TRUE(driver.BatchQuery(borrowed_key)[0]);
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    EXPECT_TRUE(driver.BatchQuery(borrowed_key)[0]);
    ASSERT_TRUE(fixtures.Delete(borrowed_key)[0]);
}

TEST(KvcsDriverTest, MultipartReadDoesNotExposeUncommittedStaging) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const ObjectKey key = "uncommitted-staging";
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> staging{{
        {.logical_key = key + ".part_0",
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = key + ".part_1",
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    const auto written = fixtures.Put(staging);
    ASSERT_TRUE(written[0]);
    ASSERT_TRUE(written[1]);
    std::string first_output(32, '!');
    std::string second_output(1, '!');
    const std::array<KvcsShardGetRequest, 2> gets{{
        {.logical_key = key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first_output.data(), first_output.size()}},
         .size = first_output.size()},
        {.logical_key = key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second_output.data(), second_output.size()}},
         .size = second_output.size()},
    }};
    const auto read = driver.BatchGet(gets);
    for (const auto& result : read) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(first_output, std::string(32, '!'));
    EXPECT_EQ(second_output, "!");
    const std::array<ObjectKey, 2> cleanup{key + ".part_0", key + ".part_1"};
    const auto deleted = fixtures.Delete(cleanup);
    EXPECT_TRUE(deleted[0]);
    EXPECT_TRUE(deleted[1]);
}

TEST(KvcsDriverTest, PrivateGenerationIsBoundToTenantQualifiedLogicalKey) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const ObjectKey stored_key = EncodeKvcsKey("tenant-b", "k");
    const ObjectKey wrong_key = EncodeKvcsKey("tenant-a", "k");
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> puts{{
        {.logical_key = stored_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = stored_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    const auto written = driver.BatchPut(puts);
    ASSERT_TRUE(written[0]);
    ASSERT_TRUE(written[1]);
    const std::array<ObjectKey, 1> keys{stored_key};
    const auto query = driver.BatchQuery(keys);
    ASSERT_TRUE(query[0]);
    std::string output(33, '!');
    auto gets = BuildKvcsShardGetRequests(
        *query[0], std::vector<Slice>{{output.data(), output.size()}});
    ASSERT_TRUE(gets);
    for (auto& get : *gets) get.logical_key = wrong_key;
    const auto wrong_read = driver.BatchGet(*gets);
    for (const auto& result : wrong_read) {
        EXPECT_FALSE(result);
        if (!result) EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(output, std::string(33, '!'));
    for (auto& get : *gets) get.logical_key = stored_key;
    const auto correct_read = driver.BatchGet(*gets);
    EXPECT_TRUE(correct_read[0]);
    EXPECT_TRUE(correct_read[1]);
    EXPECT_EQ(output, first + second);
    EXPECT_TRUE(driver.BatchDelete(keys)[0]);
}

TEST(KvcsDriverTest, LowLevelReadsAndDeletesActualLegacyV1Manifest) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const ObjectKey key = "legacy-v1";
    std::string first(32, 'l');
    std::string second = "z";
    std::array<uint8_t, 32> manifest{'M', 'C', 'M', 'F', 1, 0, 32, 0, 2};
    manifest[16] = 33;
    manifest[24] = 32;
    const std::array<KvcsShardPutRequest, 3> records{{
        {.logical_key = key + ".part_0",
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = key + ".part_1",
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
        {.logical_key = key + ".manifest",
         .slices = {{manifest.data(), manifest.size()}},
         .size = manifest.size()},
    }};
    for (const auto& result : fixtures.Put(records)) ASSERT_TRUE(result);
    const std::array<ObjectKey, 1> keys{key};
    const auto query = driver.BatchQueryForRead(keys, std::nullopt);
    ASSERT_TRUE(query[0]);
    EXPECT_EQ(query[0]->total_shard, 2u);
    EXPECT_EQ(query[0]->write_generation, UUID{});
    std::string output(33, '!');
    const Slice destination{output.data(), output.size()};
    auto gets = BuildKvcsShardGetRequests(*query[0], {&destination, 1});
    ASSERT_TRUE(gets);
    for (const auto& result : driver.BatchGet(*gets)) ASSERT_TRUE(result);
    EXPECT_EQ(output, first + second);
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    for (const auto& record : records) {
        const std::array<ObjectKey, 1> physical{record.logical_key};
        const auto absent = driver.BatchQuery(physical);
        ASSERT_FALSE(absent[0]);
        EXPECT_EQ(absent[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST(KvcsDriverTest, LowLevelRejectsPrivateKeyBeyondPhysicalBudget) {
    KvcsLowLevelEnvironment environment;
    environment.max_key_size.Set("42");
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    std::string value(33, 'v');
    const Slice input{value.data(), value.size()};
    auto puts = BuildKvcsShardPutRequests("k", {&input, 1}, 32);
    ASSERT_TRUE(puts);
    for (const auto& result : driver.BatchPut(*puts)) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    const std::array<ObjectKey, 2> staging{"k.part_0", "k.part_1"};
    for (const auto& result : driver.BatchQuery(staging)) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST(KvcsDriverTest, LowLevelReusesMatchingInsertOnlyChunks) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey logical_key = "recover-matching-chunks";
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> stale_chunks{{
        {.logical_key = logical_key + ".part_0",
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = logical_key + ".part_1",
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    const auto stale_results = fixtures.Put(stale_chunks);
    ASSERT_EQ(stale_results.size(), stale_chunks.size());
    ASSERT_TRUE(stale_results[0]);
    ASSERT_TRUE(stale_results[1]);

    const std::array<KvcsShardPutRequest, 2> retry{{
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    const auto retry_results = driver.BatchPut(retry);
    ASSERT_EQ(retry_results.size(), retry.size());
    ASSERT_TRUE(retry_results[0]);
    ASSERT_TRUE(retry_results[1]);

    const std::array<ObjectKey, 1> keys{logical_key};
    const auto query = driver.BatchQuery(keys);
    ASSERT_EQ(query.size(), 1u);
    ASSERT_TRUE(query[0]);
    EXPECT_EQ(query[0]->total_shard, 2u);

    std::string first_output(first.size(), '\0');
    std::string second_output(second.size(), '\0');
    const std::array<KvcsShardGetRequest, 2> gets{{
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first_output.data(), first_output.size()}},
         .size = first_output.size()},
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second_output.data(), second_output.size()}},
         .size = second_output.size()},
    }};
    const auto get_results = driver.BatchGet(gets);
    ASSERT_EQ(get_results.size(), gets.size());
    ASSERT_TRUE(get_results[0]);
    ASSERT_TRUE(get_results[1]);
    EXPECT_EQ(first_output, first);
    EXPECT_EQ(second_output, second);
    EXPECT_TRUE(driver.BatchDelete(keys)[0]);
}

TEST(KvcsDriverTest, LowLevelRollbackPreservesPreexistingPhysicalKeys) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey logical_key = "rollback-owned-chunks";
    const ObjectKey blocker_key = logical_key + ".part_1";
    std::string blocker = "different";
    const std::array<KvcsShardPutRequest, 1> blocker_put{{
        {.logical_key = blocker_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{blocker.data(), blocker.size()}},
         .size = blocker.size()},
    }};
    ASSERT_TRUE(fixtures.Put(blocker_put)[0]);

    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> puts{{
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    const auto put_results = driver.BatchPut(puts);
    ASSERT_EQ(put_results.size(), puts.size());
    ASSERT_FALSE(put_results[0]);
    ASSERT_FALSE(put_results[1]);
    EXPECT_EQ(put_results[0].error(), ErrorCode::KVCS_INCOMPLETE);
    EXPECT_EQ(put_results[1].error(), ErrorCode::KVCS_INCOMPLETE);

    const std::array<ObjectKey, 2> physical_keys{logical_key + ".part_0",
                                                 blocker_key};
    const auto query = driver.BatchQuery(physical_keys);
    ASSERT_EQ(query.size(), physical_keys.size());
    ASSERT_FALSE(query[0]);
    EXPECT_EQ(query[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(query[1]);

    std::string blocker_output(blocker.size(), '\0');
    const std::array<KvcsShardGetRequest, 1> blocker_get{{
        {.logical_key = blocker_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{blocker_output.data(), blocker_output.size()}},
         .size = blocker_output.size()},
    }};
    ASSERT_TRUE(driver.BatchGet(blocker_get)[0]);
    EXPECT_EQ(blocker_output, blocker);
    const std::array<ObjectKey, 1> blocker_keys{blocker_key};
    ASSERT_TRUE(fixtures.Delete(blocker_keys)[0]);

    const auto retry = driver.BatchPut(puts);
    ASSERT_EQ(retry.size(), puts.size());
    ASSERT_TRUE(retry[0]);
    ASSERT_TRUE(retry[1]);
    const std::array<ObjectKey, 1> logical_keys{logical_key};
    EXPECT_TRUE(driver.BatchDelete(logical_keys)[0]);
}

#ifdef MOONCAKE_KVCS_TEST_WRAP
TEST(KvcsDriverTest, ConcurrentMultipartPutPreservesAcknowledgedBytes) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto first_drivers = CreateKvcsLowLevelDrivers(mountpoints);
    auto second_drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(first_drivers);
    ASSERT_TRUE(second_drivers);
    auto& first_driver = *first_drivers->front();
    auto& second_driver = *second_drivers->front();
    ASSERT_TRUE(first_driver.Init());
    ASSERT_TRUE(second_driver.Init());

    struct SharedBackend {
        SharedBackend() {
            kvcs_shared_mock_client = nullptr;
            kvcs_share_mock_backend = true;
        }
        ~SharedBackend() {
            kvcs_share_mock_backend = false;
            kvcs_shared_mock_client = nullptr;
        }
    } shared_backend;
    const ObjectKey key = "concurrent-multipart-ownership";
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> puts{{
        {.logical_key = key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    struct ReleaseGate {
        ~ReleaseGate() {
            std::lock_guard lock(kvcs_put_gate_mutex);
            kvcs_put_gate_released = true;
            kvcs_put_gate_changed.notify_all();
        }
    };
    auto gate = std::make_unique<ReleaseGate>();
    {
        std::lock_guard lock(kvcs_put_gate_mutex);
        kvcs_put_gate_client = nullptr;
        kvcs_put_gate_key = key + ".manifest";
        kvcs_put_gate_entered = false;
        kvcs_put_gate_released = false;
    }
    auto first_put = std::async(std::launch::async,
                                [&] { return first_driver.BatchPut(puts); });
    bool entered;
    {
        std::unique_lock lock(kvcs_put_gate_mutex);
        entered = kvcs_put_gate_changed.wait_for(
            lock, std::chrono::seconds(5),
            [] { return kvcs_put_gate_entered; });
    }
    if (!entered) {
        gate.reset();
        first_put.get();
        FAIL() << "first writer did not reach manifest publication";
    }
    const auto second_result = second_driver.BatchPut(puts);
    std::unique_ptr<ScopedKvcsLowLevelPutFailures> conflict;
    if (second_result[0] && second_result[1]) {
        conflict = std::make_unique<ScopedKvcsLowLevelPutFailures>(
            std::initializer_list<std::pair<const std::string, int>>{
                {key + ".manifest", -EEXIST}});
    }
    gate.reset();
    const auto first_result = first_put.get();
    conflict.reset();
    ASSERT_EQ(first_result.size(), 2u);
    ASSERT_EQ(second_result.size(), 2u);
    const bool first_ok = first_result[0] && first_result[1];
    const bool second_ok = second_result[0] && second_result[1];
    ASSERT_NE(first_ok, second_ok);
    const std::array<ObjectKey, 1> keys{key};
    const auto query = second_driver.BatchQuery(keys);
    ASSERT_TRUE(query[0]);
    EXPECT_EQ(query[0]->total_size, first.size() + second.size());
    std::string first_output(first.size(), '\0');
    std::string second_output(second.size(), '\0');
    const std::array<KvcsShardGetRequest, 2> gets{{
        {.logical_key = key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first_output.data(), first_output.size()}},
         .size = first_output.size()},
        {.logical_key = key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second_output.data(), second_output.size()}},
         .size = second_output.size()},
    }};
    const auto read = second_driver.BatchGet(gets);
    EXPECT_TRUE(read[0]);
    EXPECT_TRUE(read[1]);
    EXPECT_EQ(first_output, first);
    EXPECT_EQ(second_output, second);
    EXPECT_TRUE(second_driver.BatchDelete(keys)[0]);
}

TEST(KvcsDriverTest, CommittedStagingCleanupFailureIsNotAcknowledged) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const ObjectKey key = "committed-staging-cleanup";
    std::string value(33, 'v');
    const Slice input{value.data(), value.size()};
    auto puts = BuildKvcsShardPutRequests(key, {&input, 1}, 32);
    ASSERT_TRUE(puts);
    {
        ScopedKvcsLowLevelDeleteFailures cleanup_failure(1);
        const auto written = driver.BatchPut(*puts);
        EXPECT_EQ(cleanup_failure.FailureCount(), 1u);
        ASSERT_EQ(written.size(), 2u);
        for (const auto& result : written) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::KVCS_INCOMPLETE);
        }
    }
    const std::array<ObjectKey, 1> keys{key};
    const auto quarantined = driver.BatchQuery(keys);
    ASSERT_FALSE(quarantined[0]);
    EXPECT_EQ(quarantined[0].error(), ErrorCode::KVCS_INCOMPLETE);
    const std::array<ObjectKey, 3> physical{key + ".part_0", key + ".part_1",
                                            key + ".manifest"};
    for (const auto& result : driver.BatchQuery(physical)) ASSERT_TRUE(result);
}

TEST(KvcsDriverTest, PhysicalProbeDecodesV2FourGiBAndRejectsShardOverflow) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const ObjectKey key = "v2-four-gib";
    const std::string prefix = "mc2:" + object_storage_signing::Sha256Hex(key) +
                               ".00000000000000010000000000000002.part_";
    std::array<uint8_t, 32> manifest{'M', 'C', 2, 32};
    manifest[4] = 1;
    manifest[12] = 2;
    manifest[20] = 1;
    manifest[24] = 1;  // total size = 4 GiB + 1, chunk size zero = 4 GiB.
    std::string part = "p";
    const std::array<KvcsShardPutRequest, 3> records{{
        {.logical_key = prefix + "0",
         .slices = {{part.data(), part.size()}},
         .size = part.size()},
        {.logical_key = prefix + "1",
         .slices = {{part.data(), part.size()}},
         .size = part.size()},
        {.logical_key = key + ".manifest",
         .slices = {{manifest.data(), manifest.size()}},
         .size = manifest.size()},
    }};
    for (const auto& result : fixtures.Put(records)) ASSERT_TRUE(result);
    const KvcsProbeObject object{.key = key};
    auto probe = driver.BatchProbePhysical(
        {&object, 1},
        std::chrono::steady_clock::now() + std::chrono::seconds(5));
    ASSERT_EQ(probe.size(), 1u);
    ASSERT_TRUE(probe[0]);
    EXPECT_TRUE(*probe[0]);
    const std::array<ObjectKey, 1> manifest_key{key + ".manifest"};
    ASSERT_TRUE(fixtures.Delete(manifest_key)[0]);
    manifest[28] = 1;  // More than the materialized shard cap, before casting.
    const auto& raw = records.back();
    ASSERT_TRUE(fixtures.Put({&raw, 1})[0]);
    probe = driver.BatchProbePhysical(
        {&object, 1},
        std::chrono::steady_clock::now() + std::chrono::seconds(5));
    ASSERT_FALSE(probe[0]);
    EXPECT_EQ(probe[0].error(), ErrorCode::INTERNAL_ERROR);
    const std::array<ObjectKey, 3> cleanup{prefix + "0", prefix + "1",
                                           key + ".manifest"};
    for (const auto& result : fixtures.Delete(cleanup)) ASSERT_TRUE(result);
}

TEST(KvcsDriverTest,
     PrivateCopyFailureKeepsMixedInlineGroupAndRollbackSemantics) {
    for (const int status : {-EINVAL, -ENOMEM}) {
        ScopedKvcsPhysicalFixtures fixtures;
        ASSERT_TRUE(fixtures.Initialized());
        auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
        ASSERT_TRUE(drivers);
        auto& driver = *drivers->front();
        ASSERT_TRUE(driver.Init());
        const ObjectKey key = "private-copy-failure";
        std::string value(33, 'v');
        const Slice input{value.data(), value.size()};
        auto puts = BuildKvcsShardPutRequests(key, {&input, 1}, 32);
        ASSERT_TRUE(puts);
        std::string inline_value = "safe";
        puts->insert(puts->begin() + 1,
                     KvcsShardPutRequest{
                         .logical_key = "mixed-inline",
                         .slices = {{inline_value.data(), inline_value.size()}},
                         .size = inline_value.size()});
        {
            ScopedKvcsLowLevelPutFailures failures{{"mc2:", status}};
            const auto written = driver.BatchPut(*puts);
            EXPECT_EQ(failures.FailureCount(), 2u);
            ASSERT_EQ(written.size(), 3u);
            ASSERT_FALSE(written[0]);
            ASSERT_TRUE(written[1]);
            ASSERT_FALSE(written[2]);
            const auto expected = status == -EINVAL
                                      ? ErrorCode::INVALID_PARAMS
                                      : ErrorCode::KVCS_INCOMPLETE;
            EXPECT_EQ(written[0].error(), expected);
            EXPECT_EQ(written[2].error(), expected);
        }
        const std::array<ObjectKey, 2> staging{key + ".part_0",
                                               key + ".part_1"};
        const auto physical = driver.BatchQuery(staging);
        for (const auto& result : physical) {
            if (status == -ENOMEM) {
                ASSERT_TRUE(result);
            } else {
                ASSERT_FALSE(result);
                EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
            }
        }
        const std::array<ObjectKey, 1> keys{key};
        const auto query = driver.BatchQuery(keys);
        ASSERT_FALSE(query[0]);
        EXPECT_EQ(query[0].error(), status == -ENOMEM
                                        ? ErrorCode::KVCS_INCOMPLETE
                                        : ErrorCode::OBJECT_NOT_FOUND);
        std::string output(inline_value.size(), '!');
        const KvcsShardGetRequest get{
            .logical_key = "mixed-inline",
            .slices = {{output.data(), output.size()}},
            .size = output.size()};
        ASSERT_TRUE(driver.BatchGet({&get, 1})[0]);
        EXPECT_EQ(output, inline_value);
        const std::array<ObjectKey, 1> inline_keys{"mixed-inline"};
        ASSERT_TRUE(driver.BatchDelete(inline_keys)[0]);
        puts->erase(puts->begin() + 1);
        const auto retried = driver.BatchPut(*puts);
        for (const auto& result : retried) {
            if (status == -ENOMEM) {
                ASSERT_FALSE(result);
                EXPECT_EQ(result.error(), ErrorCode::KVCS_INCOMPLETE);
            } else {
                ASSERT_TRUE(result);
            }
        }
        if (status == -EINVAL)
            ASSERT_TRUE(driver.BatchDelete(keys)[0]);
        else
            for (const auto& result : fixtures.Delete(staging))
                ASSERT_TRUE(result);
    }
}

TEST(KvcsDriverTest, LowLevelAmbiguousPutDoesNotRollbackKnownSibling) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey logical_key = "ambiguous-put-rollback";
    const ObjectKey first_chunk_key = logical_key + ".part_0";
    const ObjectKey ambiguous_chunk_key = logical_key + ".part_1";
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> puts{{
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    {
        ScopedKvcsLowLevelPutFailures put_failures{
            {ambiguous_chunk_key, -ENOMEM},
        };
        const auto failed = driver.BatchPut(puts);
        EXPECT_EQ(put_failures.FailureCount(), 1u);
        ASSERT_EQ(failed.size(), puts.size());
        ASSERT_FALSE(failed[0]);
        ASSERT_FALSE(failed[1]);
        EXPECT_EQ(failed[0].error(), ErrorCode::KVCS_INCOMPLETE);
        EXPECT_EQ(failed[1].error(), ErrorCode::KVCS_INCOMPLETE);
    }

    const ObjectKey unrelated_key = "unrelated-after-quarantine";
    std::string unrelated_value = "safe";
    const std::array<KvcsShardPutRequest, 3> retry{{
        puts[0],
        puts[1],
        {.logical_key = unrelated_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{unrelated_value.data(), unrelated_value.size()}},
         .size = unrelated_value.size()},
    }};
    const auto retry_results = driver.BatchPut(retry);
    ASSERT_EQ(retry_results.size(), retry.size());
    ASSERT_FALSE(retry_results[0]);
    ASSERT_FALSE(retry_results[1]);
    EXPECT_EQ(retry_results[0].error(), ErrorCode::KVCS_INCOMPLETE);
    EXPECT_EQ(retry_results[1].error(), ErrorCode::KVCS_INCOMPLETE);
    EXPECT_TRUE(retry_results[2]);

    const std::array<ObjectKey, 2> physical_keys{first_chunk_key,
                                                 ambiguous_chunk_key};
    const auto physical_query = driver.BatchQuery(physical_keys);
    ASSERT_EQ(physical_query.size(), physical_keys.size());
    ASSERT_TRUE(physical_query[0]);
    ASSERT_FALSE(physical_query[1]);
    EXPECT_EQ(physical_query[1].error(), ErrorCode::OBJECT_NOT_FOUND);

    const std::array<ObjectKey, 1> cleanup{first_chunk_key};
    EXPECT_TRUE(fixtures.Delete(cleanup)[0]);
    const std::array<ObjectKey, 1> unrelated_cleanup{unrelated_key};
    EXPECT_TRUE(driver.BatchDelete(unrelated_cleanup)[0]);
}

TEST(KvcsDriverTest, LowLevelRollbackDeleteTimeoutQuarantinesPhysicalKey) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey logical_key = "rollback-delete-recovery";
    const ObjectKey first_chunk_key = logical_key + ".part_0";
    const ObjectKey blocker_key = logical_key + ".part_1";
    std::string blocker = "different";
    const std::array<KvcsShardPutRequest, 1> blocker_put{{
        {.logical_key = blocker_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{blocker.data(), blocker.size()}},
         .size = blocker.size()},
    }};
    ASSERT_TRUE(fixtures.Put(blocker_put)[0]);

    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> puts{{
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    {
        ScopedKvcsLowLevelDeleteFailures delete_failures(1);
        const auto failed = driver.BatchPut(puts);
        EXPECT_EQ(delete_failures.FailureCount(), 1u);
        ASSERT_EQ(failed.size(), puts.size());
        ASSERT_FALSE(failed[0]);
        ASSERT_FALSE(failed[1]);
        EXPECT_EQ(failed[0].error(), ErrorCode::KVCS_INCOMPLETE);
        EXPECT_EQ(failed[1].error(), ErrorCode::KVCS_INCOMPLETE);
    }

    const std::array<ObjectKey, 2> physical_keys{first_chunk_key, blocker_key};
    const auto physical_query = driver.BatchQuery(physical_keys);
    ASSERT_EQ(physical_query.size(), physical_keys.size());
    ASSERT_TRUE(physical_query[0]);
    ASSERT_TRUE(physical_query[1]);

    const std::array<ObjectKey, 1> blocker_keys{blocker_key};
    ASSERT_TRUE(fixtures.Delete(blocker_keys)[0]);

    const auto retried = driver.BatchPut(puts);
    ASSERT_EQ(retried.size(), puts.size());
    ASSERT_FALSE(retried[0]);
    ASSERT_FALSE(retried[1]);
    EXPECT_EQ(retried[0].error(), ErrorCode::KVCS_INCOMPLETE);
    EXPECT_EQ(retried[1].error(), ErrorCode::KVCS_INCOMPLETE);

    const std::array<ObjectKey, 1> logical_keys{logical_key};
    const auto query = driver.BatchQuery(logical_keys);
    ASSERT_EQ(query.size(), 1u);
    ASSERT_FALSE(query[0]);
    EXPECT_EQ(query[0].error(), ErrorCode::KVCS_INCOMPLETE);

    const std::array<ObjectKey, 1> cleanup{first_chunk_key};
    EXPECT_TRUE(fixtures.Delete(cleanup)[0]);
}

TEST(KvcsDriverTest, LowLevelAmbiguousManifestPutQuarantinesObject) {
    ScopedKvcsPhysicalFixtures fixtures;
    ASSERT_TRUE(fixtures.Initialized());
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey logical_key = "ambiguous-manifest-put";
    const ObjectKey manifest_key = logical_key + ".manifest";
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> puts{{
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = logical_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    {
        ScopedKvcsLowLevelPutFailures put_failures{
            {manifest_key, -ENOMEM},
        };
        const auto failed = driver.BatchPut(puts);
        EXPECT_EQ(put_failures.FailureCount(), 1u);
        ASSERT_EQ(failed.size(), puts.size());
        ASSERT_FALSE(failed[0]);
        ASSERT_FALSE(failed[1]);
        EXPECT_EQ(failed[0].error(), ErrorCode::KVCS_INCOMPLETE);
        EXPECT_EQ(failed[1].error(), ErrorCode::KVCS_INCOMPLETE);
    }

    const auto retry = driver.BatchPut(puts);
    ASSERT_EQ(retry.size(), puts.size());
    ASSERT_FALSE(retry[0]);
    ASSERT_FALSE(retry[1]);
    EXPECT_EQ(retry[0].error(), ErrorCode::KVCS_INCOMPLETE);
    EXPECT_EQ(retry[1].error(), ErrorCode::KVCS_INCOMPLETE);

    const std::array<ObjectKey, 1> logical_keys{logical_key};
    const auto query = driver.BatchQuery(logical_keys);
    ASSERT_EQ(query.size(), logical_keys.size());
    ASSERT_FALSE(query[0]);
    EXPECT_EQ(query[0].error(), ErrorCode::KVCS_INCOMPLETE);

    const std::array<ObjectKey, 2> cleanup{logical_key + ".part_0",
                                           logical_key + ".part_1"};
    const auto cleanup_results = fixtures.Delete(cleanup);
    ASSERT_EQ(cleanup_results.size(), cleanup.size());
    EXPECT_TRUE(cleanup_results[0]);
    EXPECT_TRUE(cleanup_results[1]);
}

TEST(KvcsDriverTest, LowLevelDeleteTimeoutQuarantinesPhysicalKey) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey logical_key = "ambiguous-explicit-delete";
    std::string value = "value";
    const std::array<KvcsShardPutRequest, 1> puts{{
        {.logical_key = logical_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{value.data(), value.size()}},
         .size = value.size()},
    }};
    ASSERT_TRUE(driver.BatchPut(puts)[0]);

    const std::array<ObjectKey, 1> keys{logical_key};
    {
        ScopedKvcsLowLevelDeleteFailures delete_failures(1);
        const auto deleted = driver.BatchDelete(keys);
        EXPECT_EQ(delete_failures.FailureCount(), 1u);
        ASSERT_EQ(deleted.size(), keys.size());
        ASSERT_FALSE(deleted[0]);
        EXPECT_EQ(deleted[0].error(), ErrorCode::RPC_TIMEOUT);
    }

    const auto retry = driver.BatchPut(puts);
    ASSERT_EQ(retry.size(), puts.size());
    ASSERT_FALSE(retry[0]);
    EXPECT_EQ(retry[0].error(), ErrorCode::KVCS_INCOMPLETE);

    const auto query = driver.BatchQuery(keys);
    ASSERT_EQ(query.size(), keys.size());
    ASSERT_FALSE(query[0]);
    EXPECT_EQ(query[0].error(), ErrorCode::KVCS_INCOMPLETE);
    const auto quarantined_delete = driver.BatchDelete(keys);
    ASSERT_EQ(quarantined_delete.size(), keys.size());
    ASSERT_FALSE(quarantined_delete[0]);
    EXPECT_EQ(quarantined_delete[0].error(), ErrorCode::KVCS_INCOMPLETE);
}
#endif

TEST(KvcsDriverTest, LowLevelCompleteObjectsRemainInsertOnly) {
    KvcsLowLevelEnvironment environment;
    const std::array<uint32_t, 1> mountpoints{0};
    auto drivers = CreateKvcsLowLevelDrivers(mountpoints);
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());

    const ObjectKey multi_key = "complete-multi-shard";
    std::string first(32, 'a');
    std::string second = "b";
    const std::array<KvcsShardPutRequest, 2> multi_puts{{
        {.logical_key = multi_key,
         .total_shard = 2,
         .shard_id = 0,
         .slices = {{first.data(), first.size()}},
         .size = first.size()},
        {.logical_key = multi_key,
         .total_shard = 2,
         .shard_id = 1,
         .slices = {{second.data(), second.size()}},
         .size = second.size()},
    }};
    const auto initial_multi = driver.BatchPut(multi_puts);
    ASSERT_TRUE(initial_multi[0]);
    ASSERT_TRUE(initial_multi[1]);
    const auto duplicate_multi = driver.BatchPut(multi_puts);
    ASSERT_FALSE(duplicate_multi[0]);
    ASSERT_FALSE(duplicate_multi[1]);
    EXPECT_EQ(duplicate_multi[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(duplicate_multi[1].error(), ErrorCode::OBJECT_ALREADY_EXISTS);

    const ObjectKey single_key = "complete-single-shard";
    std::string single = "single";
    const std::array<KvcsShardPutRequest, 1> single_put{{
        {.logical_key = single_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{single.data(), single.size()}},
         .size = single.size()},
    }};
    ASSERT_TRUE(driver.BatchPut(single_put)[0]);
    const auto duplicate_single = driver.BatchPut(single_put);
    ASSERT_FALSE(duplicate_single[0]);
    EXPECT_EQ(duplicate_single[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);

    const std::array<ObjectKey, 2> keys{multi_key, single_key};
    const auto deletes = driver.BatchDelete(keys);
    ASSERT_EQ(deletes.size(), keys.size());
    EXPECT_TRUE(deletes[0]);
    EXPECT_TRUE(deletes[1]);
}

TEST(KvcsDriverTest, LowLevelDuplicatePutPreservesOriginalAcrossLayouts) {
    KvcsLowLevelEnvironment environment;
    auto drivers = CreateKvcsLowLevelDrivers(std::array<uint32_t, 1>{0});
    ASSERT_TRUE(drivers);
    auto& driver = *drivers->front();
    ASSERT_TRUE(driver.Init());
    const std::array<std::pair<size_t, size_t>, 4> sizes{{
        {3, 65},
        {65, 3},
        {33, 97},
        {33, 33},
    }};
    for (size_t i = 0; i < sizes.size(); ++i) {
        const ObjectKey key = "duplicate-layout-" + std::to_string(i);
        std::string original(sizes[i].first, 'a');
        std::string replacement(sizes[i].second, 'b');
        const std::array<Slice, 1> first{{{original.data(), original.size()}}};
        const std::array<Slice, 1> second{{
            {replacement.data(), replacement.size()},
        }};
        auto initial =
            BuildKvcsShardPutRequests(key, first, driver.MaxValueSize());
        auto repeated =
            BuildKvcsShardPutRequests(key, second, driver.MaxValueSize());
        ASSERT_TRUE(initial);
        ASSERT_TRUE(repeated);
        for (const auto& result : driver.BatchPut(*initial))
            ASSERT_TRUE(result);
        for (const auto& result : driver.BatchPut(*repeated)) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        const std::array<ObjectKey, 1> keys{key};
        const auto query = driver.BatchQuery(keys);
        ASSERT_TRUE(query[0]);
        EXPECT_EQ(query[0]->total_size, original.size());
        std::string output(original.size(), '\0');
        const std::array<Slice, 1> destination{
            {{output.data(), output.size()}}};
        auto reads = BuildKvcsShardGetRequests(*query[0], destination);
        ASSERT_TRUE(reads);
        for (const auto& result : driver.BatchGet(*reads)) ASSERT_TRUE(result);
        EXPECT_EQ(output, original);
        ASSERT_TRUE(driver.BatchDelete(keys)[0]);
        EXPECT_FALSE(driver.BatchQuery(keys)[0]);
    }
}

#endif

class InsertOnlyKvcsDriver final : public KvcsDriver {
   public:
    explicit InsertOnlyKvcsDriver(bool existence_only_query = false)
        : existence_only_query_(existence_only_query) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }

    uint64_t MaxValueSize() const override { return 3; }
    uint32_t MaxKeySize() const override { return kKvcsDefaultMaxKeySize; }

    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        if (put_delay_.count() != 0) std::this_thread::sleep_for(put_delay_);
        ++put_calls_;
        max_put_batch_items_ = std::max(max_put_batch_items_, requests.size());
        if (fail_put_attempts_ != 0) {
            --fail_put_attempts_;
            KvcsPutShardResults failures;
            failures.reserve(requests.size());
            for (size_t i = 0; i < requests.size(); ++i) {
                failures.emplace_back(tl::make_unexpected(put_failure_));
            }
            return failures;
        }
        std::set<ObjectKey> existing_keys;
        for (const auto& request : requests) {
            if (values_.contains(request.logical_key)) {
                existing_keys.insert(request.logical_key);
            }
        }

        KvcsPutShardResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            if (existing_keys.contains(request.logical_key)) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS));
                continue;
            }
            std::string value;
            for (const auto& slice : request.slices) {
                value.append(static_cast<const char*>(slice.ptr), slice.size);
            }
            values_[request.logical_key][request.shard_id] = std::move(value);
            totals_[request.logical_key] = request.total_shard;
            results.emplace_back();
        }
        return results;
    }

    KvcsDriverQueryResults BatchQueryUntil(
        std::span<const ObjectKey> keys,
        std::chrono::steady_clock::time_point deadline) override {
        ++query_until_calls_;
        return KvcsDriver::BatchQueryUntil(keys, deadline);
    }
    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> logical_keys) override {
        ++query_calls_;
        if (fail_query_attempts_ != 0) {
            --fail_query_attempts_;
            KvcsDriverQueryResults failures;
            failures.reserve(logical_keys.size());
            for (size_t i = 0; i < logical_keys.size(); ++i) {
                failures.emplace_back(tl::make_unexpected(query_failure_));
            }
            return failures;
        }
        KvcsDriverQueryResults results;
        results.reserve(logical_keys.size());
        for (const auto& key : logical_keys) {
            const auto value_it = values_.find(key);
            if (value_it == values_.end()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (existence_only_query_) {
                results.emplace_back(KvcsManifest{
                    .logical_key = corrupt_query_key_ ? key + ".wrong" : key,
                    .total_shard = 0,
                    .total_size = 0,
                    .shards = {},
                    .layout_known = false,
                });
                continue;
            }
            KvcsManifest manifest{
                .logical_key = corrupt_query_key_ ? key + ".wrong" : key,
                .total_shard = totals_.at(key),
                .total_size = 0,
                .shards = {}};
            for (const auto& [shard_id, value] : value_it->second) {
                manifest.total_size += value.size();
                manifest.shards.push_back({
                    .shard_id = shard_id,
                    .size = value.size(),
                });
            }
            results.emplace_back(std::move(manifest));
        }
        return results;
    }

    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        if (get_delay_.count() != 0) std::this_thread::sleep_for(get_delay_);
        ++get_calls_;
        get_items_ += requests.size();
        max_get_batch_items_ = std::max(max_get_batch_items_, requests.size());
        if (fail_get_attempts_ != 0) {
            --fail_get_attempts_;
            KvcsGetShardResults failures;
            failures.reserve(requests.size());
            for (size_t i = 0; i < requests.size(); ++i) {
                failures.emplace_back(
                    tl::make_unexpected(ErrorCode::KVCS_UNAVAILABLE));
            }
            return failures;
        }
        KvcsGetShardResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            const auto object_it = values_.find(request.logical_key);
            if (object_it == values_.end() ||
                !object_it->second.contains(request.shard_id)) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }

            const auto& value = object_it->second.at(request.shard_id);
            auto slices = request.prepare
                              ? request.prepare(value.size())
                              : tl::expected<std::vector<Slice>, ErrorCode>(
                                    request.slices);
            if (!slices) {
                results.emplace_back(tl::unexpected(slices.error()));
                continue;
            }
            size_t capacity = 0;
            for (const auto& slice : *slices) capacity += slice.size;
            if (capacity < value.size()) {
                results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
                continue;
            }
            size_t offset = 0;
            for (const auto& slice : *slices) {
                const size_t count =
                    std::min(slice.size, value.size() - offset);
                if (count) std::memcpy(slice.ptr, value.data() + offset, count);
                offset += count;
            }
            if (offset != value.size()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            } else {
                if (request.actual_size) *request.actual_size = value.size();
                results.emplace_back();
            }
        }
        return results;
    }

    KvcsDeleteResults BatchDelete(
        std::span<const ObjectKey> logical_keys) override {
        ++delete_calls_;
        KvcsDeleteResults results;
        results.reserve(logical_keys.size());
        if (fail_delete_attempts_ != 0) {
            --fail_delete_attempts_;
            for (size_t i = 0; i < logical_keys.size(); ++i) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::KVCS_UNAVAILABLE));
            }
            return results;
        }
        for (const auto& key : logical_keys) {
            const auto value = values_.find(key);
            if (delete_offload_target_ != nullptr && value != values_.end()) {
                delete_offload_target_->values_[key] = value->second;
                delete_offload_target_->totals_[key] = totals_.at(key);
            }
            values_.erase(key);
            totals_.erase(key);
            results.emplace_back();
        }
        return results;
    }

    size_t delete_calls() const { return delete_calls_; }
    size_t put_calls() const { return put_calls_; }
    size_t query_calls() const { return query_calls_; }
    size_t query_until_calls() const { return query_until_calls_; }
    size_t get_calls() const { return get_calls_; }
    size_t get_items() const { return get_items_; }
    size_t stored_objects() const { return values_.size(); }
    std::set<ObjectKey> stored_keys() const {
        std::set<ObjectKey> keys;
        for (const auto& item : values_) keys.insert(item.first);
        return keys;
    }
    size_t max_put_batch_items() const { return max_put_batch_items_; }
    size_t max_get_batch_items() const { return max_get_batch_items_; }
    void FailNextPut(ErrorCode error = ErrorCode::KVCS_UNAVAILABLE) {
        fail_put_attempts_ = 1;
        put_failure_ = error;
    }
    void FailPutAttempts(size_t attempts) { fail_put_attempts_ = attempts; }
    void FailQueryAttempts(size_t attempts,
                           ErrorCode error = ErrorCode::KVCS_UNAVAILABLE) {
        fail_query_attempts_ = attempts;
        query_failure_ = error;
    }
    void CorruptQueryKey(bool enabled = true) { corrupt_query_key_ = enabled; }
    void FailNextGet() { fail_get_attempts_ = 1; }
    void FailGetAttempts(size_t attempts) { fail_get_attempts_ = attempts; }
    void FailDeleteAttempts(size_t attempts) {
        fail_delete_attempts_ = attempts;
    }
    void SetPutDelay(std::chrono::milliseconds delay) { put_delay_ = delay; }
    void SetGetDelay(std::chrono::milliseconds delay) { get_delay_ = delay; }
    void SetDeleteOffloadTarget(InsertOnlyKvcsDriver* target) {
        delete_offload_target_ = target;
    }
    void MoveAllTo(InsertOnlyKvcsDriver& destination) {
        for (auto& [key, shards] : values_) {
            destination.values_[key] = std::move(shards);
            destination.totals_[key] = totals_.at(key);
        }
        values_.clear();
        totals_.clear();
    }

   private:
    std::map<ObjectKey, std::map<uint32_t, std::string>> values_;
    std::map<ObjectKey, uint32_t> totals_;
    size_t delete_calls_ = 0;
    size_t put_calls_ = 0;
    size_t query_calls_ = 0;
    size_t query_until_calls_ = 0;
    size_t get_calls_ = 0;
    size_t get_items_ = 0;
    size_t max_put_batch_items_ = 0;
    size_t max_get_batch_items_ = 0;
    size_t fail_put_attempts_ = 0;
    size_t fail_query_attempts_ = 0;
    size_t fail_get_attempts_ = 0;
    size_t fail_delete_attempts_ = 0;
    ErrorCode put_failure_ = ErrorCode::KVCS_UNAVAILABLE;
    ErrorCode query_failure_ = ErrorCode::KVCS_UNAVAILABLE;
    bool existence_only_query_ = false;
    bool corrupt_query_key_ = false;
    std::chrono::milliseconds put_delay_{0};
    std::chrono::milliseconds get_delay_{0};
    InsertOnlyKvcsDriver* delete_offload_target_ = nullptr;
};

class ConcurrencyTrackingKvcsDriver final : public KvcsDriver {
   public:
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 1024; }
    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        const size_t active = active_.fetch_add(1) + 1;
        size_t observed = max_active_.load();
        while (active > observed &&
               !max_active_.compare_exchange_weak(observed, active)) {
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        active_.fetch_sub(1);
        return KvcsPutShardResults(requests.size());
    }

    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> logical_keys) override {
        KvcsDriverQueryResults results;
        results.reserve(logical_keys.size());
        for (size_t i = 0; i < logical_keys.size(); ++i) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
        }
        return results;
    }

    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        KvcsGetShardResults results;
        results.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
        }
        return results;
    }

    KvcsDeleteResults BatchDelete(
        std::span<const ObjectKey> logical_keys) override {
        return KvcsDeleteResults(logical_keys.size());
    }

    size_t max_active() const { return max_active_.load(); }

   private:
    std::atomic<size_t> active_{0};
    std::atomic<size_t> max_active_{0};
};

TEST(KvcsObjectStorageAdapterTest, BoundsSingleTargetIoConcurrency) {
    for (size_t expected_workers : {2u, 8u}) {
        ScopedEnvVar io_workers("MOONCAKE_KVCS_IO_WORKERS");
        if (expected_workers == 8) io_workers.Set("8");
        ScopedEnvVar write_workers("MOONCAKE_KVCS_WRITE_WORKERS");
        write_workers.Set(std::to_string(expected_workers).c_str());
        SCOPED_TRACE(expected_workers);
        FileStorageConfig config;
        auto driver = std::make_unique<ConcurrencyTrackingKvcsDriver>();
        auto* driver_ptr = driver.get();
        KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                         std::move(driver));
        ASSERT_TRUE(adapter.Init());

        std::atomic<size_t> ready{0};
        std::atomic<bool> start{false};
        std::array<std::thread, 8> callers;
        std::array<bool, 8> succeeded{};
        std::array<std::string, 8> keys;
        std::array<std::string, 8> values;
        for (size_t i = 0; i < callers.size(); ++i) {
            keys[i] = "concurrent-key-" + std::to_string(i);
            values[i] = "value-" + std::to_string(i);
            callers[i] = std::thread([&, i] {
                ready.fetch_add(1);
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                const ObjectStoragePutRequest request{
                    .logical_key = keys[i],
                    .slices = {{values[i].data(), values[i].size()}},
                };
                const auto results = adapter.BatchPutV({&request, 1});
                succeeded[i] = results.size() == 1 && results[0].has_value();
            });
        }
        while (ready.load() != callers.size()) std::this_thread::yield();
        start.store(true, std::memory_order_release);
        for (auto& caller : callers) caller.join();

        EXPECT_TRUE(std::all_of(succeeded.begin(), succeeded.end(),
                                [](bool value) { return value; }));
        EXPECT_EQ(driver_ptr->max_active(), expected_workers);
    }
}

TEST(KvcsObjectStorageAdapterTest,
     ReadsUnknownInlineLayoutWithoutRebuildingFromCapacity) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>(true);
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());

    std::string value = "abc";
    ObjectStoragePutRequest put{
        .logical_key = "inline-key",
        .slices = {{value.data(), value.size()}},
    };
    auto put_results = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(put_results.size(), 1u);
    ASSERT_TRUE(put_results[0]);
    EXPECT_EQ(driver_ptr->query_calls(), 0u);

    const std::array<ObjectKey, 1> keys{"inline-key"};
    auto query_results = adapter.BatchQueryProvider(keys);
    ASSERT_EQ(query_results.size(), 1u);
    ASSERT_TRUE(query_results[0]);
    EXPECT_FALSE(query_results[0]->layout_known);

    std::string output(10, '!');
    ObjectStorageGetRequest get{
        .logical_key = "inline-key",
        .slices = {{output.data(), output.size()}},
        .expected_size = 0,
    };
    auto get_results = adapter.BatchGetInto({&get, 1});
    ASSERT_EQ(get_results.size(), 1u);
    ASSERT_TRUE(get_results[0]);
    EXPECT_EQ(output, value + std::string(7, '!'));
}

TEST(KvcsObjectStorageAdapterTest, RejectsMismatchedDriverQueryKey) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());

    std::string value = "abc";
    const ObjectStoragePutRequest put{
        .logical_key = "key",
        .slices = {{value.data(), value.size()}},
    };
    const auto put_results = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(put_results.size(), 1u);
    ASSERT_TRUE(put_results[0]);

    driver_ptr->CorruptQueryKey();
    const std::array<ObjectKey, 1> keys{"key"};
    const auto query_results = adapter.BatchQueryProviderUntil(
        keys, std::chrono::steady_clock::now() + std::chrono::seconds(1));
    ASSERT_EQ(query_results.size(), 1u);
    ASSERT_FALSE(query_results[0]);
    EXPECT_EQ(query_results[0].error(), ErrorCode::INVALID_PARAMS);
}

TEST(KvcsObjectStorageAdapterTest, ReplacesOnlyExplicitUpserts) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    EXPECT_STREQ(adapter.GetName(), kKvcsLowLevelAdapterName);
    ASSERT_TRUE(adapter.Init());

    std::string original = "original";
    ObjectStoragePutRequest initial{
        .logical_key = "key",
        .slices = {{original.data(), original.size()}},
    };
    auto initial_result = adapter.BatchPutV({&initial, 1});
    ASSERT_EQ(initial_result.size(), 1u);
    ASSERT_TRUE(initial_result[0]);

    std::string replacement = "replaced-value";
    ObjectStoragePutRequest ordinary_put{
        .logical_key = "key",
        .slices = {{replacement.data(), replacement.size()}},
    };
    auto ordinary_result = adapter.BatchPutV({&ordinary_put, 1});
    ASSERT_EQ(ordinary_result.size(), 1u);
    ASSERT_TRUE(ordinary_result[0]);
    EXPECT_EQ(driver_ptr->delete_calls(), 0u);

    std::string retained(original.size(), '\0');
    ASSERT_TRUE(adapter.Get("key", retained.data(), retained.size()));
    EXPECT_EQ(retained, original);

    ordinary_put.replace_existing = true;
    auto upsert_result = adapter.BatchPutV({&ordinary_put, 1});
    ASSERT_EQ(upsert_result.size(), 1u);
    ASSERT_TRUE(upsert_result[0]);
    EXPECT_EQ(driver_ptr->delete_calls(), 1u);

    std::string first(replacement.size() / 2, '\0');
    std::string second(replacement.size() - first.size() + 8, '\0');
    ObjectStorageGetRequest get{
        .logical_key = "key",
        .slices = {{first.data(), first.size()},
                   {second.data(), second.size()}},
        .expected_size = replacement.size(),
    };
    auto get_result = adapter.BatchGetInto({&get, 1});
    ASSERT_EQ(get_result.size(), 1u);
    ASSERT_TRUE(get_result[0]);
    EXPECT_EQ(first + second.substr(0, replacement.size() - first.size()),
              replacement);
}

TEST(KvcsObjectStorageAdapterTest,
     InvalidReplacementBatchDoesNotDeletePersistedValues) {
    for (const auto mode :
         {KvcsAccessMode::kStandard, KvcsAccessMode::kLowLevel}) {
        FileStorageConfig config;
        auto driver = std::make_unique<InsertOnlyKvcsDriver>();
        auto* driver_ptr = driver.get();
        KvcsObjectStorageAdapter adapter(config, mode, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        std::string original = "original";
        const std::array<ObjectStoragePutRequest, 2> initial{{
            {.logical_key = "key",
             .slices = {{original.data(), original.size()}}},
            {.logical_key = "sibling",
             .slices = {{original.data(), original.size()}}},
        }};
        for (const auto& result : adapter.BatchPutV(initial))
            ASSERT_TRUE(result);
        std::string replacement = "newer";
        const std::array<ObjectStoragePutRequest, 3> invalid{{
            {.logical_key = "key",
             .slices = {{replacement.data(), replacement.size()}},
             .replace_existing = true},
            {.logical_key = "key",
             .slices = {{replacement.data(), replacement.size()}},
             .replace_existing = true},
            {.logical_key = "sibling",
             .slices = {{replacement.data(), replacement.size()}},
             .replace_existing = true},
        }};
        const auto results = adapter.BatchPutV(invalid);
        ASSERT_EQ(results.size(), invalid.size());
        for (const auto& result : results) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        }
        EXPECT_EQ(driver_ptr->delete_calls(), 0u);
        for (const auto* key : {"key", "sibling"}) {
            std::string value(original.size(), '\0');
            ASSERT_TRUE(adapter.Get(key, value.data(), value.size()));
            EXPECT_EQ(value, original);
        }
    }
}

TEST(KvcsObjectStorageAdapterTest, DuplicatePutMatchesMemorySemantics) {
    for (const auto mode :
         {KvcsAccessMode::kStandard, KvcsAccessMode::kLowLevel}) {
        FileStorageConfig config;
        auto driver = std::make_unique<InsertOnlyKvcsDriver>();
        auto* driver_ptr = driver.get();
        KvcsObjectStorageAdapter adapter(config, mode, std::move(driver));
        ASSERT_TRUE(adapter.Init());

        std::string original = "first";
        std::string replacement = "different-and-longer";
        const ObjectStoragePutRequest original_put{
            .logical_key = "key",
            .slices = {{original.data(), original.size()}}};
        const ObjectStoragePutRequest replacement_put{
            .logical_key = "key",
            .slices = {{replacement.data(), replacement.size()}}};
        ASSERT_TRUE(adapter.BatchPutV({&original_put, 1})[0]);
        ASSERT_TRUE(adapter.BatchPutV({&replacement_put, 1})[0]);
        ASSERT_TRUE(adapter.BatchPutV({&replacement_put, 1})[0]);
        std::string duplicate_metrics;
        adapter.SerializeMetrics(duplicate_metrics);
        const std::string mode_name =
            mode == KvcsAccessMode::kStandard ? "standard" : "low-level";
        const std::string expected_bytes =
            "mooncake_kvcs_bytes_total{mode=\"" + mode_name +
            "\",operation=\"put\",target=\"injected\",result=\"ok\"} " +
            std::to_string(original.size()) + "\n";
        EXPECT_NE(duplicate_metrics.find(expected_bytes), std::string::npos);
        const std::array<ObjectStoragePutRequest, 2> batch_puts{
            replacement_put,
            ObjectStoragePutRequest{
                .logical_key = "new",
                .slices = {{replacement.data(), replacement.size()}}}};
        auto batch = adapter.BatchPutV(batch_puts);
        ASSERT_EQ(batch.size(), 2u);
        EXPECT_TRUE(batch[0]);
        EXPECT_TRUE(batch[1]);
        EXPECT_EQ(driver_ptr->delete_calls(), 0u);

        std::string output(original.size(), '\0');
        ASSERT_TRUE(adapter.Get("key", output.data(), output.size()));
        EXPECT_EQ(output, original);
        output.resize(replacement.size());
        ASSERT_TRUE(adapter.Get("new", output.data(), output.size()));
        EXPECT_EQ(output, replacement);

        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_EQ(metrics.find("result=\"error\""), std::string::npos);
    }
}

TEST(KvcsObjectStorageAdapterTest, UpsertDoesNotAcceptReplacementConflict) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "value";
    ObjectStoragePutRequest put{
        .logical_key = "key",
        .slices = {{value.data(), value.size()}},
        .replace_existing = true,
    };
    driver_ptr->FailNextPut(ErrorCode::OBJECT_ALREADY_EXISTS);
    const auto results = adapter.BatchPutV({&put, 1});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
}

TEST(KvcsObjectStorageAdapterTest, DeleteIsIdempotentAndListingIsDisabled) {
    FileStorageConfig config;
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kStandard,
                                     std::make_unique<InsertOnlyKvcsDriver>());
    EXPECT_STREQ(adapter.GetName(), kKvcsStandardAdapterName);
    ASSERT_TRUE(adapter.Init());

    const std::vector<std::string> keys{"missing"};
    auto results = adapter.BatchDelete(keys);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(adapter.ListKeys().error(), ErrorCode::NOT_SUPPORTED);
}

TEST(KvcsObjectStorageAdapterTest, EnforcesTenantQualifiedKeyLimit) {
    FileStorageConfig config;
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kStandard,
                                     std::make_unique<InsertOnlyKvcsDriver>());
    ASSERT_TRUE(adapter.Init());

    std::string value = "value";
    const std::string too_long_key(119, 'k');
    const ObjectStoragePutRequest request{
        .logical_key = too_long_key,
        .slices = {{value.data(), value.size()}},
    };
    const auto results = adapter.BatchPutV({&request, 1});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
}

TEST(KvcsObjectStorageAdapterTest,
     StandardInvalidBatchItemDoesNotPoisonOtherKeys) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kStandard,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());

    std::string value = "value";
    const std::array<ObjectStoragePutRequest, 2> requests{{
        {.logical_key = "valid", .slices = {{value.data(), value.size()}}},
        {.logical_key = "", .slices = {{value.data(), value.size()}}},
    }};
    const auto results = adapter.BatchPutV(requests);
    ASSERT_EQ(results.size(), requests.size());
    ASSERT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(driver_ptr->put_calls(), 1u);

    std::string output(value.size(), '\0');
    const ObjectStorageGetRequest get{
        .logical_key = "valid",
        .slices = {{output.data(), output.size()}},
        .expected_size = value.size(),
    };
    const auto reads = adapter.BatchGetInto({&get, 1});
    ASSERT_EQ(reads.size(), 1u);
    ASSERT_TRUE(reads[0]);
    EXPECT_EQ(output, value);
}

TEST(KvcsObjectStorageAdapterTest, StandardDelegatesHealthToSdk) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kStandard,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());

    driver_ptr->FailPutAttempts(3);
    std::string value = "value";
    for (size_t i = 0; i < 3; ++i) {
        const ObjectStoragePutRequest request{
            .logical_key = "failed-" + std::to_string(i),
            .slices = {{value.data(), value.size()}},
        };
        const auto result = adapter.BatchPutV({&request, 1});
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::KVCS_UNAVAILABLE);
    }

    const ObjectStoragePutRequest recovered{
        .logical_key = "recovered",
        .slices = {{value.data(), value.size()}},
    };
    const auto result = adapter.BatchPutV({&recovered, 1});
    ASSERT_TRUE(result[0]);
    EXPECT_EQ(driver_ptr->put_calls(), 4u);
}

TEST(KvcsObjectStorageAdapterTest, SpreadsSingleReplicaBatchAcrossTargets) {
    FileStorageConfig config;
    auto first = std::make_unique<InsertOnlyKvcsDriver>();
    auto second = std::make_unique<InsertOnlyKvcsDriver>();
    auto third = std::make_unique<InsertOnlyKvcsDriver>();
    auto* first_ptr = first.get();
    auto* second_ptr = second.get();
    auto* third_ptr = third.get();

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 1, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 2, .driver = std::move(second)});
    targets.push_back(
        {.id = "c", .mountpoint_index = 3, .driver = std::move(third)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    std::string value = "abc";
    std::vector<ObjectStoragePutRequest> puts;
    puts.reserve(12);
    for (size_t i = 0; i < 12; ++i) {
        puts.push_back({.logical_key = "balanced-key-" + std::to_string(i),
                        .slices = {{value.data(), value.size()}}});
    }

    const auto results = adapter.BatchPutV(puts);
    ASSERT_EQ(results.size(), puts.size());
    EXPECT_TRUE(
        std::all_of(results.begin(), results.end(),
                    [](const auto& result) { return result.has_value(); }));
    EXPECT_EQ(first_ptr->stored_objects(), 4u);
    EXPECT_EQ(second_ptr->stored_objects(), 4u);
    EXPECT_EQ(third_ptr->stored_objects(), 4u);
    EXPECT_EQ(first_ptr->put_calls(), 1u);
    EXPECT_EQ(second_ptr->put_calls(), 1u);
    EXPECT_EQ(third_ptr->put_calls(), 1u);
    EXPECT_EQ(first_ptr->max_put_batch_items(), 4u);
    EXPECT_EQ(second_ptr->max_put_batch_items(), 4u);
    EXPECT_EQ(third_ptr->max_put_batch_items(), 4u);
}

TEST(KvcsObjectStorageAdapterTest, StableHashPreservesPerTargetBatches) {
    FileStorageConfig config;
    auto local = std::make_unique<InsertOnlyKvcsDriver>();
    auto remote = std::make_unique<InsertOnlyKvcsDriver>();
    auto* local_ptr = local.get();
    auto* remote_ptr = remote.get();

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back({.id = "local",
                       .mountpoint_index = 0,
                       .route_kind = KvcsEfcRouteKind::kLocal,
                       .driver = std::move(local)});
    targets.push_back({.id = "remote-a",
                       .mountpoint_index = 1,
                       .route_kind = KvcsEfcRouteKind::kKvCacheStore,
                       .driver = std::move(remote)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    std::string value = "abc";
    std::vector<ObjectStoragePutRequest> puts;
    for (size_t i = 0; i < 64; ++i) {
        puts.push_back({.logical_key = "hybrid-key-" + std::to_string(i),
                        .slices = {{value.data(), value.size()}}});
    }
    const auto results = adapter.BatchPutV(puts);
    ASSERT_TRUE(
        std::all_of(results.begin(), results.end(),
                    [](const auto& result) { return result.has_value(); }));
    EXPECT_GT(local_ptr->stored_objects(), 0u);
    EXPECT_GT(remote_ptr->stored_objects(), 0u);
    EXPECT_EQ(local_ptr->stored_objects() + remote_ptr->stored_objects(),
              puts.size());
    EXPECT_EQ(local_ptr->put_calls(), 1u);
    EXPECT_EQ(remote_ptr->put_calls(), 1u);

    auto second_local = std::make_unique<InsertOnlyKvcsDriver>();
    auto second_remote = std::make_unique<InsertOnlyKvcsDriver>();
    auto* second_local_ptr = second_local.get();
    auto* second_remote_ptr = second_remote.get();
    std::vector<KvcsLowLevelTargetSpec> second_targets;
    second_targets.push_back({.id = "local",
                              .mountpoint_index = 0,
                              .route_kind = KvcsEfcRouteKind::kLocal,
                              .driver = std::move(second_local)});
    second_targets.push_back({.id = "remote-a",
                              .mountpoint_index = 1,
                              .route_kind = KvcsEfcRouteKind::kKvCacheStore,
                              .driver = std::move(second_remote)});
    KvcsObjectStorageAdapter second_adapter(config, std::move(second_targets));
    ASSERT_TRUE(second_adapter.Init());
    const auto second_results = second_adapter.BatchPutV(puts);
    ASSERT_TRUE(
        std::all_of(second_results.begin(), second_results.end(),
                    [](const auto& result) { return result.has_value(); }));
    EXPECT_EQ(second_local_ptr->stored_keys(), local_ptr->stored_keys());
    EXPECT_EQ(second_remote_ptr->stored_keys(), remote_ptr->stored_keys());

    const auto local_keys = local_ptr->stored_keys();
    ASSERT_FALSE(local_keys.empty());
    std::string local_logical_key;
    for (const auto& request : puts) {
        if (local_keys.contains(
                EncodeKvcsKey(config.kvcs_tenant_id, request.logical_key))) {
            local_logical_key = request.logical_key;
            break;
        }
    }
    ASSERT_FALSE(local_logical_key.empty());
    const auto encoded_local_key =
        EncodeKvcsKey(config.kvcs_tenant_id, local_logical_key);
    local_ptr->SetDeleteOffloadTarget(remote_ptr);
    ASSERT_TRUE(adapter.Delete(local_logical_key));
    EXPECT_FALSE(local_ptr->stored_keys().contains(encoded_local_key));
    EXPECT_FALSE(remote_ptr->stored_keys().contains(encoded_local_key));
}

TEST(KvcsObjectStorageAdapterTest,
     ColdQueryUsesHashedPrimaryAndFallsBackOnMiss) {
    FileStorageConfig config;
    auto local = std::make_unique<InsertOnlyKvcsDriver>();
    auto remote = std::make_unique<InsertOnlyKvcsDriver>();
    auto* local_ptr = local.get();
    auto* remote_ptr = remote.get();

    std::string value = "abc";
    const ObjectKey logical_key = "cold-query-key";
    const ObjectKey encoded_key =
        EncodeKvcsKey(config.kvcs_tenant_id, logical_key);
    const std::array<KvcsShardPutRequest, 1> seed{{
        {.logical_key = encoded_key,
         .total_shard = 1,
         .shard_id = 0,
         .slices = {{value.data(), value.size()}},
         .size = value.size()},
    }};
    ASSERT_TRUE(local->BatchPut(seed)[0]);
    ASSERT_TRUE(remote->BatchPut(seed)[0]);

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back({.id = "local",
                       .mountpoint_index = 0,
                       .route_kind = KvcsEfcRouteKind::kLocal,
                       .driver = std::move(local)});
    targets.push_back({.id = "remote",
                       .mountpoint_index = 1,
                       .route_kind = KvcsEfcRouteKind::kKvCacheStore,
                       .driver = std::move(remote)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    const std::array<ObjectKey, 1> hit_keys{logical_key};
    const auto hit = adapter.BatchQueryProvider(hit_keys);
    ASSERT_EQ(hit.size(), 1u);
    ASSERT_TRUE(hit[0]);
    EXPECT_EQ(local_ptr->query_calls() + remote_ptr->query_calls(), 1u);

    const std::array<ObjectKey, 1> missing_keys{"cold-query-missing"};
    const auto miss = adapter.BatchQueryProvider(missing_keys);
    ASSERT_EQ(miss.size(), 1u);
    ASSERT_FALSE(miss[0]);
    EXPECT_EQ(miss[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(local_ptr->query_calls() + remote_ptr->query_calls(), 3u);
}

TEST(KvcsObjectStorageAdapterTest, PreservesProviderErrorAcrossMissFallback) {
    FileStorageConfig config;
    auto unavailable = std::make_unique<InsertOnlyKvcsDriver>();
    auto missing = std::make_unique<InsertOnlyKvcsDriver>();
    unavailable->FailQueryAttempts(1000);
    unavailable->FailGetAttempts(1000);

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back({.id = "unavailable",
                       .mountpoint_index = 1,
                       .driver = std::move(unavailable)});
    targets.push_back(
        {.id = "missing", .mountpoint_index = 2, .driver = std::move(missing)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    std::vector<ObjectKey> keys;
    for (size_t i = 0; i < 12; ++i) {
        keys.push_back("provider-error-key-" + std::to_string(i));
    }
    const auto queries = adapter.BatchQueryProvider(keys);
    ASSERT_EQ(queries.size(), keys.size());
    EXPECT_TRUE(
        std::all_of(queries.begin(), queries.end(), [](const auto& item) {
            return !item && item.error() == ErrorCode::KVCS_UNAVAILABLE;
        }));

    std::vector<std::string> outputs(keys.size(), std::string(3, '\0'));
    std::vector<ObjectStorageGetRequest> gets;
    ObjectStorageQueryResults contexts;
    gets.reserve(keys.size());
    contexts.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        gets.push_back({.logical_key = keys[i],
                        .slices = {{outputs[i].data(), outputs[i].size()}},
                        .expected_size = outputs[i].size()});
        contexts.emplace_back(ObjectStorageQueryContext{
            .logical_key = keys[i],
            .total_shard = 1,
            .total_size = outputs[i].size(),
            .shards = {{.shard_id = 0, .size = outputs[i].size()}},
        });
    }
    const auto reads = adapter.BatchGetIntoWithQueryContexts(gets, contexts);
    ASSERT_EQ(reads.size(), gets.size());
    EXPECT_TRUE(std::all_of(reads.begin(), reads.end(), [](const auto& item) {
        return !item && item.error() == ErrorCode::KVCS_UNAVAILABLE;
    }));
}

TEST(KvcsObjectStorageAdapterTest,
     FallsBackFromIncompleteQueryToCompleteTarget) {
    FileStorageConfig config;
    auto incomplete = std::make_unique<InsertOnlyKvcsDriver>();
    auto complete = std::make_unique<InsertOnlyKvcsDriver>();
    auto* incomplete_ptr = incomplete.get();
    auto* complete_ptr = complete.get();
    incomplete->FailQueryAttempts(1000, ErrorCode::KVCS_INCOMPLETE);

    std::string value = "abc";
    std::vector<ObjectKey> keys;
    std::vector<KvcsShardPutRequest> seed;
    for (size_t i = 0; i < 12; ++i) {
        keys.push_back("incomplete-fallback-key-" + std::to_string(i));
        seed.push_back({
            .logical_key = EncodeKvcsKey(config.kvcs_tenant_id, keys.back()),
            .total_shard = 1,
            .shard_id = 0,
            .slices = {{value.data(), value.size()}},
            .size = value.size(),
        });
    }
    const auto seeded = complete->BatchPut(seed);
    ASSERT_TRUE(std::all_of(seeded.begin(), seeded.end(),
                            [](const auto& item) { return item.has_value(); }));

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back({.id = "incomplete",
                       .mountpoint_index = 1,
                       .driver = std::move(incomplete)});
    targets.push_back({.id = "complete",
                       .mountpoint_index = 2,
                       .driver = std::move(complete)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    const auto queries = adapter.BatchQueryProvider(keys);
    ASSERT_EQ(queries.size(), keys.size());
    EXPECT_TRUE(std::all_of(queries.begin(), queries.end(),
                            [](const auto& item) { return item.has_value(); }));
    EXPECT_GT(incomplete_ptr->query_calls(), 0u);
    EXPECT_GT(complete_ptr->query_calls(), 0u);
}

// Placement intentionally follows the stable hash of the tenant-qualified key.
// It does not use capacity, queue depth, or measured bandwidth.

TEST(KvcsObjectStorageAdapterTest, BatchesAcrossTargetsAndReadsByTarget) {
    FileStorageConfig config;
    auto first = std::make_unique<InsertOnlyKvcsDriver>();
    auto second = std::make_unique<InsertOnlyKvcsDriver>();
    auto third = std::make_unique<InsertOnlyKvcsDriver>();

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 1, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 2, .driver = std::move(second)});
    targets.push_back(
        {.id = "c", .mountpoint_index = 3, .driver = std::move(third)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    std::string first_value = "first-value";
    std::string second_value = "second-value";
    const std::array<ObjectStoragePutRequest, 2> puts{{
        {.logical_key = "key-one",
         .slices = {{first_value.data(), first_value.size()}}},
        {.logical_key = "key-two",
         .slices = {{second_value.data(), second_value.size()}}},
    }};
    const auto put_results = adapter.BatchPutV(puts);
    ASSERT_EQ(put_results.size(), puts.size());
    EXPECT_TRUE(put_results[0]);
    EXPECT_TRUE(put_results[1]);

    const std::array<ObjectKey, 2> keys{"key-one", "key-two"};
    auto manifests = adapter.BatchQueryProvider(keys);
    ASSERT_EQ(manifests.size(), keys.size());
    ASSERT_TRUE(manifests[0]);
    ASSERT_TRUE(manifests[1]);

    std::string first_output(first_value.size(), '\0');
    std::string second_output(second_value.size(), '\0');
    const std::array<ObjectStorageGetRequest, 2> gets{{
        {.logical_key = "key-one",
         .slices = {{first_output.data(), first_output.size()}},
         .expected_size = first_output.size()},
        {.logical_key = "key-two",
         .slices = {{second_output.data(), second_output.size()}},
         .expected_size = second_output.size()},
    }};
    const auto get_results =
        adapter.BatchGetIntoWithQueryContexts(gets, manifests);
    ASSERT_EQ(get_results.size(), gets.size());
    EXPECT_TRUE(get_results[0]);
    EXPECT_TRUE(get_results[1]);
    EXPECT_EQ(first_output, first_value);
    EXPECT_EQ(second_output, second_value);
}

TEST(KvcsObjectStorageAdapterTest,
     FallsBackToNextTargetForTransientPutFailure) {
    FileStorageConfig config;
    auto first = std::make_unique<InsertOnlyKvcsDriver>();
    auto second = std::make_unique<InsertOnlyKvcsDriver>();
    auto* first_ptr = first.get();
    auto* second_ptr = second.get();
    first_ptr->FailPutAttempts(1000);

    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 1, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 2, .driver = std::move(second)});
    KvcsObjectStorageAdapter adapter(config, std::move(targets));
    ASSERT_TRUE(adapter.Init());

    std::string value = "value";
    std::vector<ObjectStoragePutRequest> puts;
    for (size_t i = 0; i < 12; ++i) {
        puts.push_back({.logical_key = "fallback-key-" + std::to_string(i),
                        .slices = {{value.data(), value.size()}}});
    }
    const auto results = adapter.BatchPutV(puts);
    ASSERT_EQ(results.size(), puts.size());
    EXPECT_TRUE(
        std::all_of(results.begin(), results.end(),
                    [](const auto& result) { return result.has_value(); }));
    EXPECT_EQ(first_ptr->stored_objects(), 0u);
    EXPECT_EQ(second_ptr->stored_objects(), puts.size());
    EXPECT_GT(first_ptr->put_calls(), 0u);
    EXPECT_GT(second_ptr->put_calls(), 0u);
}

TEST(KvcsObjectStorageAdapterTest, SerializesOperationAndBatchMetrics) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());

    std::string value = "value";
    const std::array<ObjectStoragePutRequest, 1> puts{{
        {.logical_key = "metrics-key",
         .slices = {{value.data(), value.size()}}},
    }};
    ASSERT_TRUE(adapter.BatchPutV(puts)[0]);

    const std::array<ObjectKey, 2> keys{"metrics-key", "metrics-missing"};
    auto queries = adapter.BatchQueryProvider(keys);
    ASSERT_EQ(queries.size(), keys.size());
    ASSERT_TRUE(queries[0]);
    ASSERT_FALSE(queries[1]);
    EXPECT_EQ(queries[1].error(), ErrorCode::OBJECT_NOT_FOUND);

    std::string output(value.size(), '\0');
    const std::array<ObjectStorageGetRequest, 1> gets{{
        {.logical_key = "metrics-key",
         .slices = {{output.data(), output.size()}},
         .expected_size = output.size()},
    }};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
        contexts{queries[0]};
    ASSERT_TRUE(adapter.BatchGetIntoWithQueryContexts(gets, contexts)[0]);
    EXPECT_EQ(output, value);

    const std::array<std::string, 1> deletes{"metrics-key"};
    ASSERT_TRUE(adapter.BatchDelete(deletes)[0]);

    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_NE(metrics.find("mooncake_kvcs_operations_total"),
              std::string::npos);
    EXPECT_NE(metrics.find("mooncake_kvcs_bytes_total"), std::string::npos);
    EXPECT_NE(metrics.find("mooncake_kvcs_latency_us_bucket"),
              std::string::npos);
    EXPECT_NE(metrics.find("mooncake_kvcs_batches_total"), std::string::npos);
    EXPECT_NE(metrics.find("mooncake_kvcs_batch_items_total"),
              std::string::npos);
    EXPECT_NE(metrics.find("mooncake_kvcs_batch_latency_us_bucket"),
              std::string::npos);
    EXPECT_NE(metrics.find("operation=\"put\""), std::string::npos);
    EXPECT_NE(metrics.find("operation=\"query\""), std::string::npos);
    EXPECT_NE(metrics.find("operation=\"get\""), std::string::npos);
    EXPECT_NE(metrics.find("operation=\"delete\""), std::string::npos);
    EXPECT_NE(metrics.find("target=\"injected\""), std::string::npos);
    EXPECT_NE(
        metrics.find("mooncake_kvcs_query_hits_total{mode=\"low-level\"} 1"),
        std::string::npos);
    EXPECT_NE(
        metrics.find("mooncake_kvcs_query_misses_total{mode=\"low-level\"} 1"),
        std::string::npos);
}

TEST(KvcsObjectStorageAdapterTest, InvalidBatchItemDoesNotPoisonOtherKeys) {
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::make_unique<InsertOnlyKvcsDriver>());
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    const std::array<ObjectStoragePutRequest, 2> puts{
        {{"", {{value.data(), value.size()}}},
         {"valid", {{value.data(), value.size()}}}}};
    const auto written = adapter.BatchPutV(puts);
    ASSERT_EQ(written.size(), 2u);
    EXPECT_FALSE(written[0]);
    EXPECT_TRUE(written[1]);
    const std::array<std::string, 2> keys{"", "valid"};
    const auto queries = adapter.BatchQueryProvider(keys);
    ASSERT_EQ(queries.size(), 2u);
    EXPECT_FALSE(queries[0]);
    ASSERT_TRUE(queries[1]);
    std::string output(value.size(), '\0');
    const std::array<ObjectStorageGetRequest, 2> gets{
        {{"valid", {{nullptr, value.size()}}, value.size()},
         {"valid", {{output.data(), output.size()}}, output.size()}}};
    const auto reads = adapter.BatchGetInto(gets);
    EXPECT_FALSE(reads[0]);
    EXPECT_TRUE(reads[1]);
    EXPECT_EQ(output, value);
    const ObjectStorageQueryResults contexts{queries[1], queries[1]};
    const auto contextual =
        adapter.BatchGetIntoWithQueryContexts(gets, contexts);
    EXPECT_FALSE(contextual[0]);
    EXPECT_TRUE(contextual[1]);
}

TEST(KvcsObjectStorageAdapterTest, UsesQueryForHealthCheck) {
    FileStorageConfig config;
    auto driver = std::make_unique<InsertOnlyKvcsDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());

    EXPECT_TRUE(adapter.CheckHealth());
    driver_ptr->FailQueryAttempts(1);
    const auto failed = adapter.CheckHealth();
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::KVCS_UNAVAILABLE);
    EXPECT_EQ(driver_ptr->query_calls(), 2u);
    EXPECT_EQ(driver_ptr->query_until_calls(), 2u);
}

// A fixed worker owns asynchronous fake completions; no job starts a detached
// thread. Drain before destroying any state consulted by queued work.
class TestQueryExecutor {
   public:
    TestQueryExecutor() : worker_([this] { Run(); }) {}
    ~TestQueryExecutor() {
        Drain();
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        changed_.notify_all();
        worker_.join();
    }
    void Submit(std::function<void()> work) {
        {
            std::lock_guard lock(mutex_);
            work_.push_back(std::move(work));
        }
        changed_.notify_all();
    }
    void Drain() {
        std::unique_lock lock(mutex_);
        changed_.wait(lock, [&] { return work_.empty() && !active_; });
    }

   private:
    void Run() {
        std::unique_lock lock(mutex_);
        for (;;) {
            changed_.wait(lock, [&] { return stopping_ || !work_.empty(); });
            if (stopping_ && work_.empty()) return;
            auto work = std::move(work_.front());
            work_.pop_front();
            active_ = true;
            lock.unlock();
            try {
                work();
            } catch (...) {
                ADD_FAILURE() << "Unexpected exception in fake query callback";
            }
            lock.lock();
            active_ = false;
            changed_.notify_all();
        }
    }
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<std::function<void()>> work_;
    bool stopping_ = false, active_ = false;
    std::thread worker_;
};

std::optional<size_t> ProcessThreadCount() {
#if defined(__linux__)
    auto* directory = opendir("/proc/self/task");
    if (!directory) return std::nullopt;
    size_t count = 0;
    while (auto* entry = readdir(directory)) {
        if (entry->d_name[0] != '.') ++count;
    }
    closedir(directory);
    return count;
#elif defined(__APPLE__)
    thread_act_array_t threads = nullptr;
    mach_msg_type_number_t count = 0;
    if (task_threads(mach_task_self(), &threads, &count) != KERN_SUCCESS)
        return std::nullopt;
    for (mach_msg_type_number_t i = 0; i < count; ++i)
        mach_port_deallocate(mach_task_self(), threads[i]);
    vm_deallocate(mach_task_self(), reinterpret_cast<vm_address_t>(threads),
                  count * sizeof(thread_t));
    return count;
#else
    return std::nullopt;
#endif
}

uint64_t KvcsPoolMetric(const std::string& metrics, std::string_view name) {
    const std::string prefix = std::string(name) + "{mode=\"low-level\"} ";
    const auto begin = metrics.find(prefix);
    if (begin == std::string::npos) {
        ADD_FAILURE() << "Missing metric " << name;
        return 0;
    }
    uint64_t value = 0;
    std::istringstream input(metrics.substr(begin + prefix.size()));
    if (!(input >> value)) ADD_FAILURE() << "Invalid metric " << name;
    return value;
}

template <typename Predicate>
bool WaitForPoolMetrics(KvcsObjectStorageAdapter& adapter,
                        Predicate predicate) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    do {
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        if (predicate(metrics)) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

// A gated source makes overlap deterministic without timing a slow device.
class SharedReadDriver final : public KvcsDriver {
   public:
    ~SharedReadDriver() override {
        Release();
        queries_.Drain();
    }
    void BatchQueryAsync(
        std::vector<ObjectKey> keys,
        std::optional<std::chrono::steady_clock::time_point> deadline,
        ObjectStorageQueryMode mode, QueryCallback completed) override {
        queries_.Submit([this, keys = std::move(keys), deadline, mode,
                         completed = std::move(completed)]() mutable {
            completed(BatchQueryKvcsObjects(*this, keys, deadline, mode));
        });
    }
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 1024; }
    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        std::lock_guard lock(mutex);
        for (const auto& request : requests) {
            value.clear();
            for (const auto& slice : request.slices)
                value.append(static_cast<const char*>(slice.ptr), slice.size);
        }
        return KvcsPutShardResults(requests.size());
    }
    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> keys) override {
        return KvcsDriverQueryResults(
            keys.size(), tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
    }
    KvcsDeleteResults BatchDelete(std::span<const ObjectKey> keys) override {
        std::lock_guard lock(mutex);
        value.clear();
        return KvcsDeleteResults(keys.size());
    }
    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        std::unique_lock lock(mutex);
        const size_t call = ++calls;
        const auto captured = value;
        for (const auto& request : requests) ++items[request.logical_key];
        entered.notify_all();
        gate.wait(lock, [&] { return released >= call; });
        if (throw_get) throw std::runtime_error("source failure");
        if (miss_once && miss_once->exchange(false))
            return KvcsGetShardResults(
                requests.size(), tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
        lock.unlock();
        for (const auto& request : requests) {
            auto slices = request.prepare
                              ? request.prepare(captured.size())
                              : tl::expected<std::vector<Slice>, ErrorCode>(
                                    request.slices);
            if (!slices)
                return KvcsGetShardResults(requests.size(),
                                           tl::unexpected(slices.error()));
            size_t offset = 0;
            for (const auto& slice : *slices) {
                const size_t count =
                    std::min(slice.size, captured.size() - offset);
                std::memcpy(slice.ptr, captured.data() + offset, count);
                offset += count;
            }
            if (request.actual_size) *request.actual_size = captured.size();
        }
        return KvcsGetShardResults(requests.size());
    }
    bool Wait(size_t count) {
        std::unique_lock lock(mutex);
        return entered.wait_for(lock, std::chrono::seconds(5),
                                [&] { return calls >= count; });
    }
    void Release(size_t count = SIZE_MAX) {
        std::lock_guard lock(mutex);
        released = count;
        gate.notify_all();
    }
    std::mutex mutex;
    std::condition_variable gate, entered;
    size_t calls = 0, released = 0;
    std::map<std::string, size_t> items;
    std::string value = "abc";
    bool throw_get = false;
    std::shared_ptr<std::atomic<bool>> miss_once;

   private:
    TestQueryExecutor queries_;
};

bool WaitForJoined(
    KvcsObjectStorageAdapter& adapter, size_t count,
    const char* metric = "mooncake_kvcs_read_coalesced_total{mode=") {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        const auto begin = metrics.find(metric);
        if (begin != std::string::npos) {
            const auto value = metrics.find("} ", begin);
            if (std::stoull(metrics.substr(value + 2)) >= count) return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}

ObjectStorageQueryContext SharedLayout(std::string key, bool known = true) {
    return {.logical_key = std::move(key),
            .total_shard = 1,
            .total_size = known ? 3u : 0u,
            .shards = known ? std::vector<ObjectStorageShardContext>{{0, 3}}
                            : std::vector<ObjectStorageShardContext>{},
            .layout_known = known};
}

void CheckSharedReaders(bool bad_leader, bool throw_source) {
    auto driver = std::make_unique<SharedReadDriver>();
    auto* source = driver.get();
    source->throw_get = throw_source;
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 8> buffers{};
    std::array<ObjectStorageIoResults, 8> results;
    std::vector<std::thread> readers;
    auto read = [&](size_t i) {
        ObjectStorageGetRequest request{.logical_key = "shared",
                                        .slices = {{buffers[i].data(), 3}}};
        if (bad_leader && i == 0)
            request.prepare =
                [](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            };
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            layout{SharedLayout("shared", !bad_leader || throw_source)};
        results[i] =
            adapter.BatchGetIntoWithQueryContexts({&request, 1}, layout);
    };
    readers.emplace_back(read, 0);
    const bool started = source->Wait(1);
    for (size_t i = 1; i < 8; ++i) readers.emplace_back(read, i);
    const bool joined = WaitForJoined(adapter, 7);
    source->Release();
    for (auto& thread : readers) thread.join();
    ASSERT_TRUE(started);
    ASSERT_TRUE(joined);
    EXPECT_EQ(source->calls, 1u);
    for (size_t i = 0; i < 8; ++i) {
        ASSERT_EQ(results[i].size(), 1u);
        if (bad_leader && i == 0) {
            ASSERT_FALSE(results[i][0]);
            EXPECT_EQ(results[i][0].error(), ErrorCode::NO_AVAILABLE_HANDLE);
        } else if (throw_source) {
            ASSERT_FALSE(results[i][0]);
            EXPECT_EQ(results[i][0].error(), ErrorCode::INTERNAL_ERROR);
        } else {
            ASSERT_TRUE(results[i][0]);
            EXPECT_EQ(std::string(buffers[i].data(), 3), "abc");
        }
    }
    source->throw_get = false;
    std::array<char, 3> later{};
    ObjectStorageGetRequest next{"shared", {{later.data(), 3}}, 3};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
        layout{SharedLayout("shared")};
    ASSERT_TRUE(adapter.BatchGetIntoWithQueryContexts({&next, 1}, layout)[0]);
    EXPECT_EQ(std::string(later.data(), later.size()), "abc");
    EXPECT_EQ(source->calls, throw_source ? 2u : 1u);
}

TEST(KvcsObjectStorageAdapterTest, CoalescesEightIndependentReaders) {
    for (const auto* value : {static_cast<const char*>(nullptr), "1"}) {
        SCOPED_TRACE(value ? value : "default");
        ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
        if (value) enabled.Set(value);
        CheckSharedReaders(false, false);
    }
}

TEST(KvcsObjectStorageAdapterTest,
     CacheDisabledDoesNotCoalesceIndependentReaders) {
    ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    enabled.Set("0");
    auto driver = std::make_unique<SharedReadDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 2> buffers{};
    std::array<ObjectStorageIoResults, 2> results;
    auto read = [&](size_t i) {
        const ObjectStorageGetRequest request{
            "shared", {{buffers[i].data(), buffers[i].size()}}, 3};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            layout{SharedLayout("shared")};
        results[i] =
            adapter.BatchGetIntoWithQueryContexts({&request, 1}, layout);
    };
    std::thread first(read, 0);
    const bool started = source->Wait(1);
    std::thread second(read, 1);
    const bool independent = source->Wait(2);
    source->Release();
    first.join();
    second.join();
    EXPECT_TRUE(started);
    EXPECT_TRUE(independent);
    EXPECT_EQ(source->calls, 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        ASSERT_TRUE(results[i][0]);
        EXPECT_EQ(std::string(buffers[i].data(), buffers[i].size()), "abc");
    }
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_read_coalesced_total"),
              0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"), 0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 0u);
}
TEST(KvcsObjectStorageAdapterTest, BadLeaderDoesNotPoisonJoinedReaders) {
    CheckSharedReaders(true, false);
}
TEST(KvcsObjectStorageAdapterTest, SharedBackendExceptionReleasesAllReaders) {
    CheckSharedReaders(false, true);
}
TEST(KvcsObjectStorageAdapterTest, CallerErrorSurvivesSharedBackendFailure) {
    CheckSharedReaders(true, true);
}

TEST(KvcsObjectStorageAdapterTest,
     OverlappingBatchesSubmitLeadersBeforeJoining) {
    auto driver = std::make_unique<SharedReadDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 4> data{};
    std::array<ObjectStorageIoResults, 2> results;
    auto read = [&](size_t index, const std::string& first,
                    const std::string& second) {
        const std::array<ObjectStorageGetRequest, 2> requests{
            {{first, {{data[index * 2].data(), 3}}, 3},
             {second, {{data[index * 2 + 1].data(), 3}}, 3}}};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 2>
            layouts{SharedLayout(first), SharedLayout(second)};
        results[index] =
            adapter.BatchGetIntoWithQueryContexts(requests, layouts);
    };
    std::thread first(read, 0, "A", "B");
    const bool started = source->Wait(1);
    std::thread second(read, 1, "B", "C");
    const bool submitted = source->Wait(2);
    const bool joined = WaitForJoined(adapter, 1);
    source->Release();
    first.join();
    second.join();
    EXPECT_TRUE(started);
    EXPECT_TRUE(submitted);
    EXPECT_TRUE(joined);
    EXPECT_EQ(source->calls, 2u);
    ASSERT_EQ(source->items.size(), 3u);
    for (const auto& [key, count] : source->items) EXPECT_EQ(count, 1u) << key;
    for (const auto& batch : results)
        for (const auto& result : batch) EXPECT_TRUE(result);
    for (const auto& buffer : data)
        EXPECT_EQ(std::string(buffer.data(), 3), "abc");
}

TEST(KvcsObjectStorageAdapterTest,
     MutationDetachesOldFlightWithoutErasingNewOne) {
    auto driver = std::make_unique<SharedReadDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 3> data{};
    std::array<ObjectStorageIoResults, 3> results;
    auto read = [&](size_t i) {
        const ObjectStorageGetRequest request{
            "shared", {{data[i].data(), 3}}, 3};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            layout{SharedLayout("shared")};
        results[i] =
            adapter.BatchGetIntoWithQueryContexts({&request, 1}, layout);
    };
    std::thread old(read, 0);
    const bool old_started = source->Wait(1);
    std::string replacement = "xyz";
    const ObjectStoragePutRequest put{
        "shared", {{replacement.data(), 3}}, true};
    const auto written = adapter.BatchPutV({&put, 1});
    std::thread fresh(read, 1);
    const bool new_started = source->Wait(2);
    source->Release(1);
    old.join();
    std::thread follower(read, 2);
    const bool joined = WaitForJoined(adapter, 1);
    source->Release();
    fresh.join();
    follower.join();
    EXPECT_TRUE(old_started);
    EXPECT_TRUE(new_started);
    EXPECT_TRUE(joined);
    ASSERT_TRUE(written[0]);
    EXPECT_EQ(source->calls, 2u);
    for (const auto& result : results) ASSERT_TRUE(result[0]);
    EXPECT_EQ(std::string(data[0].data(), 3), "abc");
    EXPECT_EQ(std::string(data[1].data(), 3), "xyz");
    EXPECT_EQ(std::string(data[2].data(), 3), "xyz");
}

TEST(KvcsObjectStorageAdapterTest,
     FallbackPreservesCallerErrorAndRefreshesPayload) {
    auto miss = std::make_shared<std::atomic<bool>>(true);
    auto first = std::make_unique<SharedReadDriver>();
    auto* a = first.get();
    auto second = std::make_unique<SharedReadDriver>();
    auto* b = second.get();
    a->miss_once = miss;
    b->miss_once = miss;
    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back({.id = "a", .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 1, .driver = std::move(second)});
    KvcsObjectStorageAdapter adapter(FileStorageConfig{}, std::move(targets));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> leader_data{}, follower_data{};
    std::atomic<size_t> prepares{0};
    ObjectStorageGetRequest leader_request{
        .logical_key = "fallback",
        .prepare = [&](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
            if (++prepares == 1)
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            return std::vector<Slice>{{leader_data.data(), 3}};
        }};
    ObjectStorageGetRequest follower_request{
        "fallback", {{follower_data.data(), 3}}, 3};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
        layout{SharedLayout("fallback")};
    ObjectStorageIoResults leader_result, follower_result;
    std::thread leader([&] {
        leader_result =
            adapter.BatchGetIntoWithQueryContexts({&leader_request, 1}, layout);
    });
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool started = false;
    while (!started && std::chrono::steady_clock::now() < end) {
        {
            std::scoped_lock lock(a->mutex, b->mutex);
            started = a->calls + b->calls != 0;
        }
        if (!started) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::thread follower([&] {
        follower_result = adapter.BatchGetIntoWithQueryContexts(
            {&follower_request, 1}, layout);
    });
    const bool joined = WaitForJoined(adapter, 1);
    a->Release();
    b->Release();
    leader.join();
    follower.join();
    ASSERT_TRUE(started);
    ASSERT_TRUE(joined);
    ASSERT_FALSE(leader_result[0]);
    EXPECT_EQ(leader_result[0].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(follower_result[0]);
    EXPECT_EQ(a->calls + b->calls, 2u);
    EXPECT_EQ(prepares.load(), 1u);
    EXPECT_EQ(std::string(follower_data.data(), 3), "abc");
}

// Gate individual sources so completion order is controlled independently of
// disk timing and the caller's logical batch size.
class KeyGatedReadDriver : public KvcsDriver {
   public:
    enum class Hold { kNone, kBeforeCopy, kAfterCopy };
    using Source = std::pair<ObjectKey, uint32_t>;

    explicit KeyGatedReadDriver(size_t max_batch_keys = 1,
                                bool query_enabled = false,
                                size_t read_batch_keys = 0)
        : max_batch_keys_(max_batch_keys),
          query_enabled_(query_enabled),
          read_batch_keys_(read_batch_keys) {}

    ~KeyGatedReadDriver() override {
        ReleaseAll();
        queries_executor_.Drain();
    }
    void BatchQueryAsync(
        std::vector<ObjectKey> keys,
        std::optional<std::chrono::steady_clock::time_point> deadline,
        ObjectStorageQueryMode mode, QueryCallback completed) override {
        queries_executor_.Submit([this, keys = std::move(keys), deadline, mode,
                                  completed = std::move(completed)]() mutable {
            // Preserve derived query evidence and deadline semantics.
            completed(BatchQueryKvcsObjects(*this, keys, deadline, mode));
        });
    }
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 1024; }
    size_t MaxBatchKeys() const override { return max_batch_keys_; }
    size_t MaxReadBatchKeys() const override { return read_batch_keys_; }
    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        return KvcsPutShardResults(requests.size());
    }
    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> keys) override {
        std::lock_guard lock(mutex_);
        KvcsDriverQueryResults results(
            keys.size(), tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
        for (size_t i = 0; i < keys.size(); ++i) {
            ++queries_[keys[i]];
            const auto source = sources_.find({keys[i], 0});
            if (query_enabled_ && source != sources_.end()) {
                const auto size = source->second.value.size();
                results[i] = KvcsManifest{.logical_key = keys[i],
                                          .total_shard = 1,
                                          .total_size = size,
                                          .shards = {{0, size}},
                                          .layout_known = true};
            }
        }
        changed_.notify_all();
        return results;
    }
    KvcsDeleteResults BatchDelete(std::span<const ObjectKey> keys) override {
        return KvcsDeleteResults(keys.size());
    }

    bool WaitQueried(const std::string& key) {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(5), [&] {
            return queries_[Key(key, 0).first] != 0;
        });
    }
    size_t Queries(const std::string& key) {
        std::lock_guard lock(mutex_);
        return queries_[Key(key, 0).first];
    }

    void Add(std::string key, std::string value, Hold hold = Hold::kNone,
             uint32_t shard = 0, bool fail = false,
             std::optional<ErrorCode> error = std::nullopt) {
        std::lock_guard lock(mutex_);
        sources_.emplace(Key(key, shard),
                         Item{std::move(value), hold, fail, error});
    }
    void Evict(const std::string& key) {
        std::lock_guard lock(mutex_);
        sources_.erase(Key(key, 0));
    }
    bool WaitEntered(const std::string& key, uint32_t shard = 0) {
        return Wait(key, shard, false);
    }
    bool WaitCopied(const std::string& key, uint32_t shard = 0) {
        return Wait(key, shard, true);
    }
    void Release(const std::string& key, uint32_t shard = 0) {
        std::lock_guard lock(mutex_);
        sources_.at(Key(key, shard)).released = true;
        changed_.notify_all();
    }
    void ReleaseAll() {
        std::lock_guard lock(mutex_);
        released_all_ = true;
        changed_.notify_all();
    }
    size_t Reads(const std::string& key, uint32_t shard = 0) {
        std::lock_guard lock(mutex_);
        return sources_.at(Key(key, shard)).reads;
    }
    size_t MaxActive() {
        std::lock_guard lock(mutex_);
        return max_active_;
    }
    size_t MaxCallItems() {
        std::lock_guard lock(mutex_);
        return max_call_items_;
    }

    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        {
            std::lock_guard lock(mutex_);
            max_active_ = std::max(max_active_, ++active_);
            max_call_items_ = std::max(max_call_items_, requests.size());
        }
        struct Finish {
            KeyGatedReadDriver& owner;
            ~Finish() {
                std::lock_guard lock(owner.mutex_);
                --owner.active_;
                owner.changed_.notify_all();
            }
        } finish{*this};
        KvcsGetShardResults results(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& request = requests[i];
            std::unique_lock lock(mutex_);
            auto& source = sources_.at({request.logical_key, request.shard_id});
            ++source.reads;
            changed_.notify_all();
            if (source.hold == Hold::kBeforeCopy)
                changed_.wait(lock,
                              [&] { return released_all_ || source.released; });
            if (source.fail)
                throw std::runtime_error("controlled source failure");
            if (source.error) {
                results[i] = tl::unexpected(*source.error);
                continue;
            }
            const auto value = source.value;
            lock.unlock();
            auto slices = request.prepare
                              ? request.prepare(value.size())
                              : tl::expected<std::vector<Slice>, ErrorCode>(
                                    request.slices);
            if (!slices) {
                results[i] = tl::unexpected(slices.error());
                continue;
            }
            size_t offset = 0;
            for (const auto& slice : *slices) {
                const size_t bytes =
                    std::min(slice.size, value.size() - offset);
                if (bytes) std::memcpy(slice.ptr, value.data() + offset, bytes);
                offset += bytes;
                if (offset == value.size()) break;
            }
            if (offset != value.size()) {
                results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            if (request.actual_size) *request.actual_size = value.size();
            lock.lock();
            source.copied = true;
            changed_.notify_all();
            if (source.hold == Hold::kAfterCopy)
                changed_.wait(lock,
                              [&] { return released_all_ || source.released; });
        }
        return results;
    }

   private:
    struct Item {
        std::string value;
        Hold hold;
        bool fail;
        std::optional<ErrorCode> error;
        bool released = false;
        bool copied = false;
        size_t reads = 0;
    };
    static Source Key(const std::string& key, uint32_t shard) {
        return {EncodeKvcsKey("tail", key), shard};
    }
    bool Wait(const std::string& key, uint32_t shard, bool copied) {
        std::unique_lock lock(mutex_);
        auto& source = sources_.at(Key(key, shard));
        return changed_.wait_for(lock, std::chrono::seconds(5), [&] {
            return copied ? source.copied : source.reads != 0;
        });
    }
    std::mutex mutex_;
    std::condition_variable changed_;
    std::map<Source, Item> sources_;
    std::map<ObjectKey, size_t> queries_;
    bool released_all_ = false;
    size_t active_ = 0, max_active_ = 0, max_call_items_ = 0;
    const size_t max_batch_keys_;
    const bool query_enabled_;
    const size_t read_batch_keys_;
    TestQueryExecutor queries_executor_;
};

struct ReleaseKeyGatedReads {
    KeyGatedReadDriver* source;
    ~ReleaseKeyGatedReads() { source->ReleaseAll(); }
};

FileStorageConfig TailReadConfig() {
    FileStorageConfig config;
    config.kvcs_tenant_id = "tail";
    return config;
}

TEST(KvcsObjectStorageAdapterTest, DisjointReadsRunWithoutCoordinatorCap) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("8");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    for (size_t i = 0; i < 8; ++i)
        source->Add("key-" + std::to_string(i), "abc",
                    KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 8> buffers{};
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseKeyGatedReads release{source};
    for (size_t i = 0; i < buffers.size(); ++i) {
        reads.push_back(std::async(std::launch::async, [&, i] {
            ObjectStorageGetRequest request{
                "key-" + std::to_string(i),
                {{buffers[i].data(), buffers[i].size()}},
                3};
            return adapter.BatchGetInto({&request, 1});
        }));
    }
    for (size_t i = 0; i < buffers.size(); ++i)
        EXPECT_TRUE(source->WaitEntered("key-" + std::to_string(i)));
    EXPECT_EQ(source->MaxActive(), buffers.size());
    source->ReleaseAll();
    for (size_t i = 0; i < buffers.size(); ++i) {
        ASSERT_TRUE(reads[i].get()[0]);
        EXPECT_EQ(std::string(buffers[i].data(), buffers[i].size()), "abc");
        ObjectStorageGetRequest request{
            "key-" + std::to_string(i),
            {{buffers[i].data(), buffers[i].size()}},
            3};
        ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
        EXPECT_EQ(source->Reads(request.logical_key), 1u);
    }
}

TEST(KvcsObjectStorageAdapterTest, DestructionDrainsReadAfterCallerTimeout) {
    class TimedReadDriver final : public KeyGatedReadDriver {
       public:
        TimedReadDriver() : KeyGatedReadDriver(1, true) {}
        std::chrono::milliseconds GetTimeout() const override {
            return std::chrono::milliseconds(100);
        }
    };
    auto driver = std::make_unique<TimedReadDriver>();
    auto* source = driver.get();
    source->Add("A", "abc", KeyGatedReadDriver::Hold::kAfterCopy);
    auto adapter = std::make_unique<KvcsObjectStorageAdapter>(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter->Init());
    std::array<char, 3> buffer{'!', '!', '!'};
    ObjectStorageGetRequest request{"A", {{buffer.data(), buffer.size()}}, 3};
    const auto result = adapter->BatchGetInto({&request, 1});
    const bool copied = source->WaitCopied("A");
    auto destroyed =
        std::async(std::launch::async,
                   [owned = std::move(adapter)]() mutable { owned.reset(); });
    const auto waiting = destroyed.wait_for(std::chrono::milliseconds(20));
    if (waiting == std::future_status::timeout) source->ReleaseAll();
    destroyed.get();
    EXPECT_TRUE(copied);
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(waiting, std::future_status::timeout);
    EXPECT_EQ(std::string(buffer.data(), buffer.size()), "!!!");
}

TEST(KvcsObjectStorageAdapterTest, QueryEvidenceIsCachedBeforeAnyValueRead) {
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    for (size_t i = 0; i < 3; ++i)
        ASSERT_TRUE(
            adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kRead)[0]);
    EXPECT_EQ(source->Queries("A"), 1u);
    EXPECT_EQ(source->Reads("A"), 0u);
    std::array<char, 3> data{};
    ObjectStorageGetRequest request{"A", {{data.data(), data.size()}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    EXPECT_EQ(source->Queries("A"), 1u);
    EXPECT_EQ(source->Reads("A"), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     CacheToggleControlsQueryAndPayloadRetention) {
    for (const auto* value : {static_cast<const char*>(nullptr), "0", "1"}) {
        SCOPED_TRACE(value ? value : "default");
        ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
        ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
        ttl.Set("5000");
        if (value) enabled.Set(value);
        const bool caching = !value || std::string(value) == "1";
        auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
        auto* source = driver.get();
        source->Add("A", "abc");
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        const std::array<ObjectKey, 1> keys{"A"}, missing{"missing"};
        std::array<char, 3> data{};
        ObjectStorageGetRequest request{"A", {{data.data(), data.size()}}, 3};
        ObjectStorageGetRequest absent{.logical_key = "missing"};
        for (size_t i = 0; i < 3; ++i) {
            data.fill(0);
            for (const auto mode : {ObjectStorageQueryMode::kExists,
                                    ObjectStorageQueryMode::kRead,
                                    ObjectStorageQueryMode::kMetadata}) {
                ASSERT_TRUE(adapter.BatchQueryProvider(keys, mode)[0]);
                const auto result = adapter.BatchQueryProvider(missing, mode);
                ASSERT_FALSE(result[0]);
                EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
            }
            ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
            EXPECT_EQ(std::string(data.data(), data.size()), "abc");
            const auto result = adapter.BatchGetInto({&absent, 1});
            ASSERT_FALSE(result[0]);
            EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
            EXPECT_EQ(source->Queries("A"), caching ? 1u : 4 * (i + 1));
            EXPECT_EQ(source->Queries("missing"), caching ? 1u : 4 * (i + 1));
            EXPECT_EQ(source->Reads("A"), caching ? 1u : i + 1);
            std::string metrics;
            adapter.SerializeMetrics(metrics);
            EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"),
                      caching ? 2u : 0u);
            EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"),
                      caching ? 3u : 0u);
            EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_peak_bytes"),
                      caching ? 3u : 0u);
            EXPECT_EQ(
                KvcsPoolMetric(metrics, "mooncake_kvcs_pool_cache_enabled"),
                caching ? 1u : 0u);
            if (!caching)
                EXPECT_EQ(
                    KvcsPoolMetric(
                        metrics, "mooncake_kvcs_pool_query_expiration_entries"),
                    0u);
        }
    }
}

TEST(KvcsObjectStorageAdapterTest, QueryMissCacheIsSharedByQueriesAndReads) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("5000");
    for (const bool read_first : {false, true}) {
        SCOPED_TRACE(read_first);
        auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
        auto* source = driver.get();
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        const std::array<ObjectKey, 1> keys{"A"};
        std::array<char, 3> data{'!', '!', '!'};
        size_t actual = 99;
        ObjectStorageGetRequest request{.logical_key = "A",
                                        .slices = {{data.data(), data.size()}},
                                        .expected_size = 3,
                                        .actual_size = &actual};
        if (!read_first) {
            const auto queried = adapter.BatchQueryProvider(
                keys, ObjectStorageQueryMode::kExists);
            ASSERT_FALSE(queried[0]);
            EXPECT_EQ(queried[0].error(), ErrorCode::OBJECT_NOT_FOUND);
        }
        for (size_t i = 0; i < 2; ++i) {
            const auto read = adapter.BatchGetInto({&request, 1});
            ASSERT_FALSE(read[0]);
            EXPECT_EQ(read[0].error(), ErrorCode::OBJECT_NOT_FOUND);
            for (const auto mode : {ObjectStorageQueryMode::kExists,
                                    ObjectStorageQueryMode::kRead,
                                    ObjectStorageQueryMode::kMetadata}) {
                const auto queried = adapter.BatchQueryProvider(keys, mode);
                ASSERT_FALSE(queried[0]);
                EXPECT_EQ(queried[0].error(), ErrorCode::OBJECT_NOT_FOUND);
            }
        }
        EXPECT_EQ(source->Queries("A"), 1u);
        EXPECT_EQ(std::string(data.data(), data.size()), "!!!");
        EXPECT_EQ(actual, 99u);
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_NE(metrics.find(
                      "mooncake_kvcs_pool_live_bytes{mode=\"low-level\"} 0\n"),
                  std::string::npos);
        source->Add("A", "abc");
        EXPECT_EQ(source->Reads("A"), 0u);
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            context{SharedLayout("A")};
        ASSERT_TRUE(
            adapter.BatchGetIntoWithQueryContexts({&request, 1}, context)[0]);
        EXPECT_EQ(std::string(data.data(), data.size()), "abc");
        EXPECT_EQ(actual, 3u);
        EXPECT_EQ(source->Queries("A"), 1u);
        EXPECT_EQ(source->Reads("A"), 1u);
    }
}

TEST(KvcsObjectStorageAdapterTest, QueryMissCacheExpiresWithoutHitRenewal) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("500");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    auto query = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    const auto missing = query();
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    const auto completed = std::chrono::steady_clock::now();
    source->Add("A", "abc");
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(300));
    EXPECT_FALSE(query()[0]);
    EXPECT_EQ(source->Queries("A"), 1u);
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(550));
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Queries("A"), 2u);
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Queries("A"), 2u);
}

TEST(KvcsObjectStorageAdapterTest, QueryMissCacheDefaultsToFiveHundredMs) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    auto query = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    ASSERT_FALSE(query()[0]);
    const auto completed = std::chrono::steady_clock::now();
    source->Add("A", "abc");
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(300));
    EXPECT_FALSE(query()[0]);
    EXPECT_EQ(source->Queries("A"), 1u);
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(550));
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Queries("A"), 2u);
}

TEST(KvcsObjectStorageAdapterTest, ExistsEvidenceIsUpgradedBeforeReadingValue) {
    class ExistsDriver final : public KeyGatedReadDriver {
       public:
        ExistsDriver() : KeyGatedReadDriver(1, true) {}
        KvcsDriverQueryResults BatchQueryForExistence(
            std::span<const ObjectKey> keys,
            std::optional<std::chrono::steady_clock::time_point>) override {
            auto results = BatchQuery(keys);
            for (auto& result : results) {
                if (result) {
                    result->layout_known = false;
                    result->total_size = 0;
                    result->shards.clear();
                }
            }
            return results;
        }
    };
    auto driver = std::make_unique<ExistsDriver>();
    auto* source = driver.get();
    source->Add("A", "abc");
    source->Add("B", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    for (size_t i = 0; i < 3; ++i) {
        const auto result =
            adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists);
        ASSERT_TRUE(result[0]);
        EXPECT_FALSE(result[0]->layout_known);
    }
    EXPECT_EQ(source->Queries("A"), 1u);
    EXPECT_EQ(source->Reads("A"), 0u);
    std::array<char, 3> data{};
    ObjectStorageGetRequest request{"A", {{data.data(), data.size()}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    EXPECT_EQ(source->Queries("A"), 2u);
    EXPECT_EQ(source->Reads("A"), 1u);
    const std::array<ObjectKey, 1> other{"B"};
    ASSERT_TRUE(
        adapter.BatchQueryProvider(other, ObjectStorageQueryMode::kExists)[0]);
    request.logical_key = "B";
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
        context{SharedLayout("B")};
    ASSERT_TRUE(
        adapter.BatchGetIntoWithQueryContexts({&request, 1}, context)[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "xyz");
    EXPECT_EQ(source->Queries("B"), 1u);
    EXPECT_EQ(source->Reads("B"), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     CompletedReadsReuseDataAndQueriesAfterQueryTtl) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    capacity.Set("3");
    ttl.Set("20");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc");
    source->Add("query-only", "xyz");
    source->Add("replacement", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{};
    ObjectStorageGetRequest request{"A", {{data.data(), data.size()}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    const std::array<ObjectKey, 1> query_only{"query-only"};
    ASSERT_TRUE(adapter.BatchQueryProvider(query_only,
                                           ObjectStorageQueryMode::kRead)[0]);
    ASSERT_TRUE(WaitForPoolMetrics(adapter, [](const std::string& metrics) {
        return KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries") == 1 &&
               KvcsPoolMetric(
                   metrics, "mooncake_kvcs_pool_query_expirations_total") >= 1;
    }));
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 3u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_peak_bytes"), 3u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_evictions_total"),
              0u);
    EXPECT_GE(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_peak_bytes"),
              KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_bytes"));
    // The expired query-only entry proves the worker ran. A ready payload must
    // still serve reads and all query modes even after provider-side eviction.
    source->Evict("A");
    data.fill(0);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    const std::array<ObjectKey, 1> keys{"A"};
    for (const auto mode :
         {ObjectStorageQueryMode::kExists, ObjectStorageQueryMode::kRead,
          ObjectStorageQueryMode::kMetadata}) {
        const auto result = adapter.BatchQueryProvider(keys, mode);
        ASSERT_TRUE(result[0]);
        EXPECT_EQ(result[0]->total_size, 3u);
    }
    EXPECT_EQ(source->Queries("A"), 1u);
    EXPECT_EQ(source->Queries("query-only"), 1u);
    EXPECT_EQ(source->Reads("query-only"), 0u);
    request.logical_key = "replacement";
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "xyz");
    const auto evicted =
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists);
    ASSERT_FALSE(evicted[0]);
    EXPECT_EQ(evicted[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(source->Queries("A"), 2u);
    metrics.clear();
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_evictions_total"),
              1u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 3u);
}

TEST(KvcsObjectStorageAdapterTest, QueryFloodNeverEvictsReadyPayload) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    capacity.Set("3");
    ttl.Set("3600000");
    auto driver = std::make_unique<KeyGatedReadDriver>(256, true);
    auto* source = driver.get();
    source->Add("ready", "abc");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{};
    ObjectStorageGetRequest request{"ready", {{data.data(), data.size()}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    std::string before;
    adapter.SerializeMetrics(before);
    source->Evict("ready");
    std::vector<ObjectKey> flood;
    for (size_t i = 0; i < 40 * 256; ++i)
        flood.push_back("flood-" + std::to_string(i));
    const auto results =
        adapter.BatchQueryProvider(flood, ObjectStorageQueryMode::kExists);
    ASSERT_EQ(results.size(), flood.size());
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"),
              flood.size() + 1);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 3u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_peak_bytes"), 3u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_evictions_total"),
              0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_bypass_total"), 0u);
    EXPECT_GT(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_bytes"),
              KvcsPoolMetric(before, "mooncake_kvcs_pool_metadata_bytes"));
    EXPECT_GE(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_peak_bytes"),
              KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_bytes"));
    data.fill(0);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    const std::array<ObjectKey, 1> ready{"ready"};
    ASSERT_TRUE(adapter.BatchQueryProvider(
        ready, ObjectStorageQueryMode::kMetadata)[0]);
    EXPECT_EQ(source->Queries("ready"), 1u);
    for (const auto* key : {"flood-0", "flood-8192", "flood-10239"})
        EXPECT_EQ(source->Queries(key), 1u);
}

// Only this explicit mock has physical capability. Ordinary mock drivers keep
// the base NOT_SUPPORTED behavior instead of fabricating physical hits.
class PhysicalReadDriver final : public KeyGatedReadDriver {
   public:
    explicit PhysicalReadDriver(std::string source_id = "mount-a")
        : KeyGatedReadDriver(2, true), source_id_(std::move(source_id)) {}
    std::string PhysicalProbeBackendId() const override {
        return "mock:" + source_id_;
    }
    std::vector<tl::expected<bool, ErrorCode>> BatchProbePhysical(
        std::span<const KvcsProbeObject> objects,
        std::chrono::steady_clock::time_point deadline) override {
        if (before_probe) before_probe();
        observed.emplace_back(objects.begin(), objects.end());
        std::vector<ObjectKey> keys;
        for (const auto& object : objects) keys.push_back(object.key);
        probed.push_back(keys);
        deadlines.push_back(deadline);
        if (throw_probe) throw std::runtime_error("physical failure");
        if (short_response) return {};
        if (forced)
            return std::vector<tl::expected<bool, ErrorCode>>(keys.size(),
                                                              *forced);
        // Parent mock queries its raw source map; it has no adapter cache.
        const auto physical = KeyGatedReadDriver::BatchQuery(keys);
        std::vector<tl::expected<bool, ErrorCode>> results;
        for (const auto& item : physical)
            results.emplace_back(item.has_value());
        return results;
    }
    std::optional<tl::expected<bool, ErrorCode>> forced;
    std::function<void()> before_probe;
    bool short_response = false;
    bool throw_probe = false;
    std::vector<std::vector<ObjectKey>> probed;
    std::vector<std::vector<KvcsProbeObject>> observed;
    std::vector<std::chrono::steady_clock::time_point> deadlines;

   private:
    std::string source_id_;
};

TEST(KvcsObjectStorageAdapterTest,
     PhysicalProbeBypassesReadyDataAndQueryCache) {
    auto driver = std::make_unique<PhysicalReadDriver>();
    auto* source = driver.get();
    source->Add("A", "abc");
    source->Add("B", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    ASSERT_FALSE(adapter.PhysicalProbeBackendId().empty());
    std::array<char, 3> buffer{};
    ObjectStorageGetRequest request{"A", {{buffer.data(), buffer.size()}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    ASSERT_TRUE(*adapter.Exists("B"));
    source->Evict("A");
    source->Evict("B");
    ASSERT_TRUE(*adapter.Exists("A"));
    ASSERT_TRUE(*adapter.Exists("B"));
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    const std::array<KvcsProbeObject, 2> keys{{{"A", 3, 3}, {"B", 9, 3}}};
    const auto results = adapter.BatchProbePhysical(keys, deadline);
    ASSERT_EQ(results.size(), 2u);
    for (const auto& result : results) {
        ASSERT_TRUE(result);
        EXPECT_FALSE(*result);
    }
    ASSERT_EQ(source->probed.size(), 1u);
    EXPECT_EQ(source->probed[0],
              (std::vector<ObjectKey>{EncodeKvcsKey("tail", "A"),
                                      EncodeKvcsKey("tail", "B")}));
    EXPECT_EQ(source->deadlines[0], deadline);
    ASSERT_EQ(source->observed[0].size(), 2u);
    EXPECT_EQ(source->observed[0][0].object_size, 3u);
    EXPECT_EQ(source->observed[0][0].chunk_size, 3u);
    EXPECT_EQ(source->observed[0][1].object_size, 9u);
    EXPECT_EQ(source->observed[0][1].chunk_size, 3u);
    // Verification itself neither deletes nor invalidates the ready buffer.
    buffer.fill(0);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(buffer.data(), buffer.size()), "abc");
    EXPECT_EQ(source->probed.size(), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     PhysicalProbePreservesReplicaAndErrorEvidence) {
    std::vector<KvcsLowLevelTargetSpec> targets;
    std::array<PhysicalReadDriver*, 2> sources;
    for (size_t i = 0; i < sources.size(); ++i) {
        auto driver =
            std::make_unique<PhysicalReadDriver>("mount-" + std::to_string(i));
        sources[i] = driver.get();
        driver->forced = i == 1;
        targets.push_back({.id = "mount-" + std::to_string(i),
                           .mountpoint_index = static_cast<uint32_t>(i + 1),
                           .driver = std::move(driver)});
    }
    KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
    ASSERT_TRUE(adapter.Init());
    const std::array<KvcsProbeObject, 3> keys{{{"A"}, {"B"}, {"C"}}};
    auto probe = [&] {
        return adapter.BatchProbePhysical(
            keys, std::chrono::steady_clock::now() + std::chrono::seconds(2));
    };
    auto results = probe();
    for (const auto& result : results) {
        ASSERT_TRUE(result);
        EXPECT_TRUE(*result);
    }
    for (const auto error :
         {ErrorCode::RPC_TIMEOUT, ErrorCode::INTERNAL_ERROR}) {
        sources[0]->forced = tl::unexpected(error);
        results = probe();  // An available replica prevents false eviction.
        for (const auto& result : results) {
            ASSERT_TRUE(result);
            EXPECT_TRUE(*result);
        }
        sources[1]->forced = false;
        results = probe();
        for (const auto& result : results) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), error);
        }
        sources[1]->forced = true;
    }
    sources[0]->forced = false;
    sources[1]->forced = false;
    sources[0]->short_response = true;
    results = probe();
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    }
    sources[0]->short_response = false;
    sources[0]->throw_probe = true;
    results = probe();
    for (const auto& result : results) ASSERT_FALSE(result);
    const auto expired = adapter.BatchProbePhysical(
        keys, std::chrono::steady_clock::now() - std::chrono::seconds(1));
    for (const auto& result : expired) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
    }
}

TEST(KvcsObjectStorageAdapterTest,
     PhysicalProbePassesFullBatchAndBoundsAdmissionWithoutGetWorkers) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    io.Set("1");
    auto driver = std::make_unique<PhysicalReadDriver>();
    auto* source = driver.get();
    source->forced = false;
    source->Add("R", "abc");
    std::promise<void> entered, released;
    auto ready = entered.get_future();
    auto resume = released.get_future().share();
    source->before_probe = [&] {
        entered.set_value();
        resume.wait();
    };
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const auto identity = adapter.PhysicalProbeBackendId();
    std::vector<KvcsProbeObject> keys;
    for (size_t i = 0; i < 4096; ++i)
        keys.push_back({"key-" + std::to_string(i), 1048576, 1048576});
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    auto first = std::async(std::launch::async, [&] {
        return adapter.BatchProbePhysical(keys, deadline);
    });
    const auto started = ready.wait_for(std::chrono::seconds(2));
    const std::array<KvcsProbeObject, 1> queued{{{"queued", 1, 1}}};
    const auto second =
        adapter.BatchProbePhysical(queued, std::chrono::steady_clock::now() +
                                               std::chrono::milliseconds(30));
    std::array<char, 3> buffer{};
    const auto read = adapter.Get("R", buffer.data(), buffer.size());
    const auto draining =
        first.wait_until(deadline + std::chrono::milliseconds(20));
    released.set_value();
    const auto result = first.get();
    EXPECT_EQ(started, std::future_status::ready);
    EXPECT_EQ(draining, std::future_status::timeout);
    ASSERT_FALSE(second[0]);
    EXPECT_EQ(second[0].error(), ErrorCode::RPC_TIMEOUT);
    for (const auto& item : result) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), ErrorCode::RPC_TIMEOUT);
    }
    ASSERT_TRUE(read);
    EXPECT_EQ(std::string(buffer.data(), buffer.size()), "abc");
    ASSERT_EQ(source->probed.size(), 1u);
    EXPECT_EQ(source->probed[0].size(), 4096u);  // Business driver cap is two.
    EXPECT_EQ(source->observed[0].back().chunk_size, 1048576u);
    EXPECT_EQ(source->deadlines[0], deadline);
    EXPECT_EQ(adapter.PhysicalProbeBackendId(), identity);
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(metrics.find("operation=\"probe\""), std::string::npos);
}

TEST(KvcsObjectStorageAdapterTest, PhysicalBackendIdUsesSourceNotClientPaths) {
    ScopedEnvVar socket("MOONCAKE_KVCS_EFC_SOCKET");
    auto identity = [&](const char* path, const char* mount, bool reverse) {
        socket.Set(path);
        std::vector<KvcsLowLevelTargetSpec> targets;
        targets.push_back(
            {.id = mount,
             .mountpoint_index = 1,
             .driver = std::make_unique<PhysicalReadDriver>(mount)});
        targets.push_back(
            {.id = "mount-b",
             .mountpoint_index = 2,
             .driver = std::make_unique<PhysicalReadDriver>("mount-b")});
        if (reverse) std::reverse(targets.begin(), targets.end());
        KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
        EXPECT_TRUE(adapter.Init());
        return adapter.PhysicalProbeBackendId();
    };
    const auto id = identity("/tmp/client-one.sock", "mount-a", false);
    EXPECT_FALSE(id.empty());
    EXPECT_EQ(id, identity("/tmp/client-two.sock", "mount-a", true));
    EXPECT_NE(id, identity("/tmp/client-one.sock", "other-source", false));
    EXPECT_FALSE(identity("/tmp/client-one.sock", "kvcachestore-default", false)
                     .empty());
    EXPECT_TRUE(
        identity("/tmp/client-one.sock", "user:password@host", false).empty());
    KvcsObjectStorageAdapter unsupported(
        TailReadConfig(), KvcsAccessMode::kLowLevel,
        std::make_unique<KeyGatedReadDriver>());
    ASSERT_TRUE(unsupported.Init());
    EXPECT_TRUE(unsupported.PhysicalProbeBackendId().empty());
    const std::array<KvcsProbeObject, 1> keys{{{"A"}}};
    auto result =
        unsupported.BatchProbePhysical(keys, std::chrono::steady_clock::now());
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::NOT_SUPPORTED);
    KvcsObjectStorageAdapter standard(TailReadConfig(),
                                      KvcsAccessMode::kStandard,
                                      std::make_unique<PhysicalReadDriver>());
    ASSERT_TRUE(standard.Init());
    EXPECT_TRUE(standard.PhysicalProbeBackendId().empty());
    result =
        standard.BatchProbePhysical(keys, std::chrono::steady_clock::now());
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::NOT_SUPPORTED);
}

TEST(KvcsObjectStorageAdapterTest,
     ReadyDataSurvivesBackendEvictionAndBadConsumer) {
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{};
    ObjectStorageGetRequest request{"A", {{data.data(), 3}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    source->Evict("A");
    ObjectStorageGetRequest invalid{
        .logical_key = "A",
        .prepare = [](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }};
    const auto failed = adapter.BatchGetInto({&invalid, 1});
    ASSERT_FALSE(failed[0]);
    EXPECT_EQ(failed[0].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    data.fill(0);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    const auto exists = adapter.Exists("A");
    ASSERT_TRUE(exists);
    EXPECT_TRUE(*exists);
    EXPECT_EQ(source->Queries("A"), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     InvalidatedPinnedBufferStillConsumesCapacity) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    capacity.Set("3");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc");
    source->Add("B", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{}, held{};
    ObjectStorageGetRequest request{"A", {{data.data(), 3}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    std::promise<void> entered, released;
    auto resume = released.get_future().share();
    ObjectStorageGetRequest pinned{
        .logical_key = "A",
        .prepare = [&](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
            entered.set_value();
            resume.wait();
            return std::vector<Slice>{{held.data(), held.size()}};
        }};
    auto reader = std::async(
        std::launch::async, [&] { return adapter.BatchGetInto({&pinned, 1}); });
    const auto started = entered.get_future().wait_for(std::chrono::seconds(5));
    const auto removed = adapter.Delete("A");
    request.logical_key = "B";
    const auto first_bypass = adapter.BatchGetInto({&request, 1});
    const auto second_bypass = adapter.BatchGetInto({&request, 1});
    released.set_value();
    const auto pinned_result = reader.get();
    EXPECT_EQ(started, std::future_status::ready);
    EXPECT_TRUE(removed);
    EXPECT_TRUE(first_bypass[0]);
    EXPECT_TRUE(second_bypass[0]);
    EXPECT_TRUE(pinned_result[0]);
    EXPECT_EQ(std::string(held.data(), held.size()), "abc");
    EXPECT_EQ(source->Reads("B"), 2u);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(source->Reads("B"), 3u);
}

TEST(KvcsObjectStorageAdapterTest, BufferEvictsInCompletionOrderNotHitOrder) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    capacity.Set("6");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    for (const auto* key : {"A", "B", "C"}) source->Add(key, "abc");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    auto read = [&](const char* key) {
        std::array<char, 3> data{};
        ObjectStorageGetRequest request{key, {{data.data(), data.size()}}, 3};
        const auto result = adapter.BatchGetInto({&request, 1});
        EXPECT_TRUE(result[0]);
        EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    };
    for (const auto* key : {"A", "B", "A", "C", "B"}) read(key);
    EXPECT_EQ(source->Reads("A"), 1u);
    EXPECT_EQ(source->Reads("B"), 1u);
    EXPECT_EQ(source->Reads("C"), 1u);
    read("A");
    EXPECT_EQ(source->Reads("A"), 2u);
}

TEST(KvcsObjectStorageAdapterTest, OversizedValueBypassesWithoutRetention) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    capacity.Set("2");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    for (size_t i = 0; i < 2; ++i) {
        std::array<char, 3> data{};
        ObjectStorageGetRequest request{"A", {{data.data(), data.size()}}, 3};
        ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
        EXPECT_EQ(std::string(data.data(), data.size()), "abc");
    }
    EXPECT_EQ(source->Reads("A"), 2u);
    EXPECT_EQ(source->Queries("A"), 1u);
}

TEST(KvcsObjectStorageAdapterTest, ExpiredConsumerDoesNotStartBypassRead) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    capacity.Set("3");
    class TimedDriver final : public KeyGatedReadDriver {
       public:
        TimedDriver() : KeyGatedReadDriver(1, true) {}
        std::chrono::milliseconds GetTimeout() const override {
            return std::chrono::milliseconds(100);
        }
    };
    auto driver = std::make_unique<TimedDriver>();
    auto* source = driver.get();
    source->Add("A", "abcd");
    source->Add("B", "xyz", KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 4> first{};
    std::array<char, 3> second{};
    const std::array<ObjectStorageGetRequest, 2> requests{
        {{"A", {{first.data(), first.size()}}, first.size()},
         {"B", {{second.data(), second.size()}}, second.size()}}};
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseKeyGatedReads release{source};
    calls.push_back(std::async(std::launch::async,
                               [&] { return adapter.BatchGetInto(requests); }));
    ASSERT_TRUE(source->WaitEntered("B"));
    const auto ready = calls[0].wait_for(std::chrono::seconds(1));
    source->ReleaseAll();
    const auto results = calls[0].get();
    EXPECT_EQ(ready, std::future_status::ready);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
    }
    EXPECT_EQ(source->Reads("A"), 0u);
    EXPECT_EQ(first, (std::array<char, 4>{}));
    EXPECT_EQ(second, (std::array<char, 3>{}));
}

TEST(KvcsObjectStorageAdapterTest, FetchingValueCannotBeEvictedUnderPressure) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    capacity.Set("3");
    ttl.Set("0");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc", KeyGatedReadDriver::Hold::kBeforeCopy);
    source->Add("B", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::vector<std::future<ObjectStorageIoResults>> readers;
    ReleaseKeyGatedReads release{source};
    std::array<std::array<char, 3>, 3> data{};
    auto read = [&](size_t index, const char* key) {
        ObjectStorageGetRequest request{key, {{data[index].data(), 3}}, 3};
        return adapter.BatchGetInto({&request, 1});
    };
    readers.push_back(
        std::async(std::launch::async, [&] { return read(0, "A"); }));
    const bool started = source->WaitEntered("A");
    const auto bypass = read(1, "B");
    readers.push_back(
        std::async(std::launch::async, [&] { return read(2, "A"); }));
    const bool joined = WaitForJoined(adapter, 1);
    source->ReleaseAll();
    for (auto& reader : readers) EXPECT_TRUE(reader.get()[0]);
    EXPECT_TRUE(started);
    EXPECT_TRUE(joined);
    EXPECT_TRUE(bypass[0]);
    EXPECT_EQ(source->Reads("A"), 1u);
    EXPECT_EQ(source->Queries("A"), 1u);
    EXPECT_EQ(std::string(data[0].data(), 3), "abc");
    EXPECT_EQ(std::string(data[1].data(), 3), "xyz");
    EXPECT_EQ(std::string(data[2].data(), 3), "abc");
}

TEST(KvcsObjectStorageAdapterTest,
     ReadyValueInUseCannotBeEvictedUnderPressure) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    capacity.Set("3");
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc");
    source->Add("B", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{}, held{};
    ObjectStorageGetRequest request{"A", {{data.data(), 3}}, 3};
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    std::promise<void> entered, released;
    auto resume = released.get_future().share();
    ObjectStorageGetRequest pinned{
        .logical_key = "A",
        .prepare = [&](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
            entered.set_value();
            resume.wait();
            return std::vector<Slice>{{held.data(), held.size()}};
        }};
    auto reader = std::async(
        std::launch::async, [&] { return adapter.BatchGetInto({&pinned, 1}); });
    const auto started = entered.get_future().wait_for(std::chrono::seconds(5));
    request.logical_key = "B";
    const auto first_bypass = adapter.BatchGetInto({&request, 1});
    const auto second_bypass = adapter.BatchGetInto({&request, 1});
    request.logical_key = "A";
    const auto same_key = adapter.BatchGetInto({&request, 1});
    released.set_value();
    const auto pinned_result = reader.get();
    EXPECT_EQ(started, std::future_status::ready);
    EXPECT_TRUE(first_bypass[0]);
    EXPECT_TRUE(second_bypass[0]);
    EXPECT_TRUE(same_key[0]);
    EXPECT_TRUE(pinned_result[0]);
    EXPECT_EQ(std::string(held.data(), held.size()), "abc");
    EXPECT_EQ(source->Reads("A"), 1u);
    EXPECT_EQ(source->Reads("B"), 2u);
    request.logical_key = "B";
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    ASSERT_TRUE(adapter.BatchGetInto({&request, 1})[0]);
    EXPECT_EQ(source->Reads("B"), 3u);
}

TEST(KvcsObjectStorageAdapterTest, BackendReadMissClearsPositiveQueryEvidence) {
    auto driver = std::make_unique<KeyGatedReadDriver>(1, true);
    auto* source = driver.get();
    source->Add("A", "abc", KeyGatedReadDriver::Hold::kNone, 0, false,
                ErrorCode::OBJECT_NOT_FOUND);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{};
    ObjectStorageGetRequest request{"A", {{data.data(), 3}}, 3};
    const auto read = adapter.BatchGetInto({&request, 1});
    ASSERT_FALSE(read[0]);
    EXPECT_EQ(read[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    const std::array<ObjectKey, 1> keys{"A"};
    ASSERT_TRUE(
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kRead)[0]);
    EXPECT_EQ(source->Queries("A"), 2u);
}

// Gate real SDK-facing jobs, not logical requests. The input is deliberately
// read only after release, making premature return with borrowed buffers
// visible.
class GatedWriteDriver final : public KeyGatedReadDriver {
   public:
    explicit GatedWriteDriver(size_t write_cap = 1, size_t read_cap = 1)
        : KeyGatedReadDriver(64, true, read_cap), write_cap_(write_cap) {}
    uint64_t MaxValueSize() const override { return 3; }
    size_t MaxWriteBatchKeys() const override { return write_cap_; }
    std::chrono::milliseconds GetTimeout() const override { return timeout; }
    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        return BatchPutUntil(requests,
                             std::chrono::steady_clock::now() + timeout);
    }
    KvcsPutShardResults BatchPutUntil(
        std::span<const KvcsShardPutRequest> requests,
        std::chrono::steady_clock::time_point deadline) override {
        const auto key = requests.front().logical_key;
        {
            std::unique_lock lock(write_mutex_);
            ++entered_[key];
            max_active_ = std::max(max_active_, ++active_);
            batches.emplace_back();
            for (const auto& request : requests)
                batches.back().push_back(
                    {request.logical_key, request.shard_id});
            deadlines.push_back(deadline);
            write_changed_.notify_all();
            write_changed_.wait(
                lock, [&] { return release_all_ || released_.contains(key); });
            --active_;
        }
        KvcsPutShardResults results(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            std::string value;
            for (const auto& slice : requests[i].slices)
                value.append(static_cast<const char*>(slice.ptr), slice.size);
            std::lock_guard lock(write_mutex_);
            copied_[{requests[i].logical_key, requests[i].shard_id}] = value;
            if (errors.contains(requests[i].logical_key))
                results[i] = tl::unexpected(errors.at(requests[i].logical_key));
        }
        if (throw_key == key)
            throw std::runtime_error("controlled PUT failure");
        return results;
    }
    bool WaitPut(const std::string& key) {
        std::unique_lock lock(write_mutex_);
        return write_changed_.wait_for(lock, std::chrono::seconds(5), [&] {
            return entered_.contains(EncodeKvcsKey("tail", key));
        });
    }
    void ReleasePut(const std::string& key) {
        std::lock_guard lock(write_mutex_);
        released_.insert(EncodeKvcsKey("tail", key));
        write_changed_.notify_all();
    }
    void ReleaseWrites() {
        std::lock_guard lock(write_mutex_);
        release_all_ = true;
        write_changed_.notify_all();
    }
    size_t MaxActiveWrites() {
        std::lock_guard lock(write_mutex_);
        return max_active_;
    }
    std::chrono::steady_clock::time_point LastPutDeadline() {
        std::lock_guard lock(write_mutex_);
        return deadlines.back();
    }
    std::string Copied(const std::string& key, uint32_t shard = 0) {
        std::lock_guard lock(write_mutex_);
        return copied_.at({EncodeKvcsKey("tail", key), shard});
    }
    std::chrono::milliseconds timeout{30000};
    ObjectKey throw_key;
    std::map<ObjectKey, ErrorCode> errors;
    // Read these only once all calls are drained.
    std::vector<std::vector<Source>> batches;
    std::vector<std::chrono::steady_clock::time_point> deadlines;

   private:
    std::mutex write_mutex_;
    std::condition_variable write_changed_;
    std::map<ObjectKey, size_t> entered_;
    std::set<ObjectKey> released_;
    std::map<Source, std::string> copied_;
    bool release_all_ = false;
    size_t active_ = 0, max_active_ = 0;
    size_t write_cap_;
};

struct ReleaseGatedIo {
    GatedWriteDriver* source;
    ~ReleaseGatedIo() {
        source->ReleaseWrites();
        source->ReleaseAll();
    }
};

TEST(KvcsObjectStorageAdapterTest,
     ExplicitReadBatchCapIsIndependentOfRingAndIo) {
    for (size_t cap : {1u, 4u}) {
        ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
        workers.Set("4");
        auto driver = std::make_unique<KeyGatedReadDriver>(1, false, cap);
        auto* source = driver.get();
        std::array<std::array<char, 3>, 8> data{};
        std::array<ObjectStorageGetRequest, 8> requests;
        std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 8>
            layouts;
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto key = std::to_string(i);
            source->Add(key, "abc", KeyGatedReadDriver::Hold::kBeforeCopy);
            requests[i] = {key, {{data[i].data(), 3}}, 3};
            layouts[i] = SharedLayout(key);
        }
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        std::vector<std::future<ObjectStorageIoResults>> calls;
        ReleaseKeyGatedReads release{source};
        calls.push_back(std::async(std::launch::async, [&] {
            return adapter.BatchGetIntoWithQueryContexts(requests, layouts);
        }));
        for (size_t i = 0; i < std::min<size_t>(4, 8 / cap); ++i)
            ASSERT_TRUE(source->WaitEntered(std::to_string(i * cap)));
        source->ReleaseAll();
        for (const auto& result : calls[0].get()) EXPECT_TRUE(result);
        EXPECT_EQ(source->MaxCallItems(), cap);
        EXPECT_EQ(source->MaxActive(), std::min<size_t>(4, 8 / cap));
    }
}

TEST(KvcsObjectStorageAdapterTest, WriteWindowRefillsOutOfOrderAndMapsErrors) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
    io.Set("4");
    writes.Set("2");
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->errors[EncodeKvcsKey("tail", "C")] = ErrorCode::INVALID_PARAMS;
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    const std::array<ObjectStoragePutRequest, 3> puts{
        {{"A", {{value.data(), 3}}},
         {"B", {{value.data(), 3}}},
         {"C", {{value.data(), 3}}}}};
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release{source};
    calls.push_back(std::async(std::launch::async,
                               [&] { return adapter.BatchPutV(puts); }));
    ASSERT_TRUE(source->WaitPut("A"));
    ASSERT_TRUE(source->WaitPut("B"));
    source->ReleasePut("B");
    ASSERT_TRUE(source->WaitPut("C"));
    source->ReleasePut("C");
    EXPECT_EQ(calls[0].wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    source->ReleaseWrites();
    const auto results = calls[0].get();
    ASSERT_EQ(results.size(), 3u);
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[1]);
    ASSERT_FALSE(results[2]);
    EXPECT_EQ(results[2].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(source->MaxActiveWrites(), 2u);
    ASSERT_EQ(source->deadlines.size(), 3u);
    EXPECT_EQ(source->deadlines[0], source->deadlines[1]);
    EXPECT_EQ(source->deadlines[0], source->deadlines[2]);
}

TEST(KvcsObjectStorageAdapterTest, WriteFailoverPreservesOriginalDeadline) {
    auto first = std::make_unique<GatedWriteDriver>();
    auto second = std::make_unique<GatedWriteDriver>();
    auto* a = first.get();
    auto* b = second.get();
    a->timeout = std::chrono::seconds(1);
    b->timeout = std::chrono::seconds(2);
    a->errors[EncodeKvcsKey("tail", "B")] = ErrorCode::KVCS_UNAVAILABLE;
    a->ReleaseWrites();
    b->ReleaseWrites();
    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 0, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 1, .driver = std::move(second)});
    KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    const ObjectStoragePutRequest put{"B", {{value.data(), value.size()}}};
    ASSERT_TRUE(adapter.BatchPutV({&put, 1})[0]);
    ASSERT_EQ(a->deadlines.size(), 1u);
    ASSERT_EQ(b->deadlines.size(), 1u);
    EXPECT_EQ(a->deadlines[0], b->deadlines[0]);
    EXPECT_EQ(b->Copied("B"), value);
}

TEST(KvcsObjectStorageAdapterTest, ExpiredWriteDoesNotRestartAtFallbackTarget) {
    auto first = std::make_unique<GatedWriteDriver>();
    auto second = std::make_unique<GatedWriteDriver>();
    auto* a = first.get();
    auto* b = second.get();
    a->timeout = b->timeout = std::chrono::milliseconds(100);
    a->errors[EncodeKvcsKey("tail", "B")] = ErrorCode::KVCS_UNAVAILABLE;
    b->ReleaseWrites();
    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 0, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 1, .driver = std::move(second)});
    KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release_a{a};
    ReleaseGatedIo release_b{b};
    calls.push_back(std::async(std::launch::async, [&] {
        const ObjectStoragePutRequest put{"B", {{value.data(), value.size()}}};
        return adapter.BatchPutV({&put, 1});
    }));
    ASSERT_TRUE(a->WaitPut("B"));
    std::mutex mutex;
    std::condition_variable expired;
    {
        std::unique_lock lock(mutex);
        expired.wait_until(lock, a->LastPutDeadline(), [] { return false; });
    }
    a->ReleaseWrites();
    const auto results = calls[0].get();
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_TRUE(b->batches.empty());
}

TEST(KvcsObjectStorageAdapterTest,
     InvalidReplacementLayoutOnlyRejectsItsOriginalTargetGroup) {
    auto first = std::make_unique<InsertOnlyKvcsDriver>();
    auto second = std::make_unique<InsertOnlyKvcsDriver>();
    auto* a = first.get();
    auto* b = second.get();
    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 0, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 1, .driver = std::move(second)});
    KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
    ASSERT_TRUE(adapter.Init());
    std::string original = "old";
    const std::array<ObjectStoragePutRequest, 2> initial{{
        {"B", {{original.data(), original.size()}}},
        {"A", {{original.data(), original.size()}}},
    }};
    for (const auto& result : adapter.BatchPutV(initial)) ASSERT_TRUE(result);
    const auto primary_puts = a->put_calls();
    std::string replacement = "new";
    std::string invalid(3 * kKvcsMaxMaterializedShards + 1, 'x');
    const std::array<ObjectStoragePutRequest, 3> upserts{{
        {"B", {{replacement.data(), replacement.size()}}, true},
        {"D", {{invalid.data(), invalid.size()}}, true},
        {"A", {{replacement.data(), replacement.size()}}, true},
    }};
    const auto results = adapter.BatchPutV(upserts);
    ASSERT_EQ(results.size(), 3u);
    for (size_t i : {0u, 1u}) {
        ASSERT_FALSE(results[i]);
        EXPECT_EQ(results[i].error(), ErrorCode::INVALID_PARAMS);
    }
    ASSERT_TRUE(results[2]);
    EXPECT_EQ(a->put_calls(), primary_puts);
    EXPECT_EQ(a->stored_objects(), 1u);
    EXPECT_EQ(b->stored_objects(), 1u);
    std::array<char, 3> preserved{}, updated{};
    const std::array<ObjectStorageGetRequest, 2> reads{{
        {"B", {{preserved.data(), preserved.size()}}, preserved.size()},
        {"A", {{updated.data(), updated.size()}}, updated.size()},
    }};
    for (const auto& result : adapter.BatchGetInto(reads)) ASSERT_TRUE(result);
    EXPECT_EQ(std::string(preserved.data(), preserved.size()), original);
    EXPECT_EQ(std::string(updated.data(), updated.size()), replacement);
}

TEST(KvcsObjectStorageAdapterTest,
     ExplicitReadCapsPreserveMixedLayoutsAndPerItemErrors) {
    for (size_t cap : {1u, 4u}) {
        auto driver = std::make_unique<GatedWriteDriver>(8, cap);
        auto* source = driver.get();
        source->Add("inline", "abc");
        source->Add("multi", "def", KeyGatedReadDriver::Hold::kNone, 0);
        source->Add("multi", "ghi", KeyGatedReadDriver::Hold::kNone, 1);
        source->Add("multi", "jkl", KeyGatedReadDriver::Hold::kNone, 2);
        source->Add("missing", "abc", KeyGatedReadDriver::Hold::kNone, 0, false,
                    ErrorCode::OBJECT_NOT_FOUND);
        source->Add("small", "mno");
        source->ReleaseAll();
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        std::array<char, 5> inline_data{'!', '!', '!', '!', '!'};
        std::array<char, 9> multipart{};
        std::array<char, 3> missing{'!', '!', '!'};
        std::array<char, 2> small{'!', '!'};
        std::array<size_t, 4> actual_sizes{99, 99, 99, 99};
        const std::array<ObjectStorageGetRequest, 4> reads{{
            {"inline",
             {{inline_data.data(), inline_data.size()}},
             0,
             {},
             &actual_sizes[0]},
            {"multi",
             {{multipart.data(), multipart.size()}},
             multipart.size(),
             {},
             &actual_sizes[1]},
            {"missing",
             {{missing.data(), missing.size()}},
             missing.size(),
             {},
             &actual_sizes[2]},
            {"small", {{small.data(), small.size()}}, 0, {}, &actual_sizes[3]},
        }};
        const ObjectStorageQueryContext unknown_inline{
            .logical_key = "inline", .total_shard = 1, .layout_known = false};
        const ObjectStorageQueryContext unknown_small{
            .logical_key = "small", .total_shard = 1, .layout_known = false};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 4>
            layouts{
                {unknown_inline,
                 ObjectStorageQueryContext{.logical_key = "multi",
                                           .total_shard = 3,
                                           .total_size = 9,
                                           .shards = {{0, 3}, {1, 3}, {2, 3}}},
                 SharedLayout("missing"), unknown_small}};
        const auto results =
            adapter.BatchGetIntoWithQueryContexts(reads, layouts);
        ASSERT_EQ(results.size(), reads.size());
        EXPECT_TRUE(results[0]);
        EXPECT_TRUE(results[1]);
        ASSERT_FALSE(results[2]);
        EXPECT_EQ(results[2].error(), ErrorCode::OBJECT_NOT_FOUND);
        ASSERT_FALSE(results[3]);
        EXPECT_EQ(results[3].error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(std::string(inline_data.data(), inline_data.size()), "abc!!");
        EXPECT_EQ(std::string(multipart.data(), multipart.size()), "defghijkl");
        EXPECT_EQ(std::string(missing.data(), missing.size()), "!!!");
        EXPECT_EQ(std::string(small.data(), small.size()), "!!");
        EXPECT_EQ(actual_sizes, (std::array<size_t, 4>{3, 9, 99, 99}));
        EXPECT_LE(source->MaxCallItems(), std::max<size_t>(cap, 3));
    }
}

TEST(KvcsObjectStorageAdapterTest, DefaultWriteAdmissionFollowsIoCapacity) {
    for (const auto& [io_count, expected] :
         std::array<std::pair<size_t, size_t>, 2>{{{1, 1}, {4, 2}}}) {
        ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
        ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
        io.Set(std::to_string(io_count).c_str());
        auto driver = std::make_unique<GatedWriteDriver>();
        auto* source = driver.get();
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        std::string value = "abc";
        const std::array<ObjectStoragePutRequest, 3> puts{{
            {"A", {{value.data(), value.size()}}},
            {"B", {{value.data(), value.size()}}},
            {"C", {{value.data(), value.size()}}},
        }};
        std::vector<std::future<ObjectStorageIoResults>> calls;
        ReleaseGatedIo release{source};
        calls.push_back(std::async(std::launch::async,
                                   [&] { return adapter.BatchPutV(puts); }));
        ASSERT_TRUE(source->WaitPut("A"));
        if (expected == 2) ASSERT_TRUE(source->WaitPut("B"));
        EXPECT_EQ(source->MaxActiveWrites(), expected);
        source->ReleaseWrites();
        for (const auto& result : calls[0].get()) ASSERT_TRUE(result);
        EXPECT_EQ(source->MaxActiveWrites(), expected);
    }
}

TEST(KvcsObjectStorageAdapterTest,
     RequestedJobBytesDoNotBecomeDuplicateOrRetriedWriteBytes) {
    const auto total = [](const std::string& text, const std::string& metric,
                          const std::string& outcome) {
        std::istringstream lines(text);
        double sum = 0;
        for (std::string line; std::getline(lines, line);) {
            if (line.starts_with(metric + "{") &&
                line.find("operation=\"put\"") != std::string::npos &&
                (outcome.empty() || line.find("result=\"" + outcome + "\"") !=
                                        std::string::npos)) {
                sum += std::stod(line.substr(line.rfind(' ') + 1));
            }
        }
        return sum;
    };
    std::string value = "abc";
    {
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel,
            std::make_unique<InsertOnlyKvcsDriver>());
        ASSERT_TRUE(adapter.Init());
        const ObjectStoragePutRequest initial{"old", {{value.data(), 3}}};
        ASSERT_TRUE(adapter.BatchPutV({&initial, 1})[0]);
        const std::array<ObjectStoragePutRequest, 3> puts{{
            {"old", {{value.data(), 3}}},
            {"fresh", {{value.data(), 3}}},
            {"other", {{value.data(), 3}}},
        }};
        for (const auto& result : adapter.BatchPutV(puts)) ASSERT_TRUE(result);
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_bytes_total", "ok"), 9);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_job_bytes_sum", ""), 12);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_job_items_sum", ""), 4);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_jobs_total", ""), 2);
    }
    {
        auto first = std::make_unique<InsertOnlyKvcsDriver>();
        first->FailNextPut(ErrorCode::KVCS_UNAVAILABLE);
        std::vector<KvcsLowLevelTargetSpec> targets;
        targets.push_back(
            {.id = "a", .mountpoint_index = 0, .driver = std::move(first)});
        targets.push_back({.id = "b",
                           .mountpoint_index = 1,
                           .driver = std::make_unique<InsertOnlyKvcsDriver>()});
        KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
        ASSERT_TRUE(adapter.Init());
        const ObjectStoragePutRequest put{"B", {{value.data(), 3}}};
        ASSERT_TRUE(adapter.BatchPutV({&put, 1})[0]);
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_bytes_total", "ok"), 3);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_job_bytes_sum", ""), 6);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_jobs_total", "error"), 1);
        EXPECT_EQ(total(metrics, "mooncake_kvcs_jobs_total", "ok"), 1);
    }
}

TEST(KvcsObjectStorageAdapterTest, WriteJobsRotateTargetsBeforeSecondBatch) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
    io.Set("2");
    writes.Set("1");
    auto first = std::make_unique<GatedWriteDriver>();
    auto second = std::make_unique<GatedWriteDriver>();
    auto* a = first.get();
    auto* b = second.get();
    std::vector<KvcsLowLevelTargetSpec> targets;
    targets.push_back(
        {.id = "a", .mountpoint_index = 1, .driver = std::move(first)});
    targets.push_back(
        {.id = "b", .mountpoint_index = 2, .driver = std::move(second)});
    KvcsObjectStorageAdapter adapter(TailReadConfig(), std::move(targets));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    std::vector<ObjectStoragePutRequest> puts;
    // StableHash64(EncodeKvcsKey("tail", key)) % 2: B/D -> 0, A/C/E -> 1.
    for (const auto* key : {"A", "B", "C", "D", "E"})
        puts.push_back({key, {{value.data(), 3}}});
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release_first{a};
    ReleaseGatedIo release_second{b};
    calls.push_back(std::async(std::launch::async,
                               [&] { return adapter.BatchPutV(puts); }));
    ASSERT_TRUE(a->WaitPut("B"));
    a->ReleasePut("B");
    // A must enter before D: a large target group cannot monopolize admission.
    ASSERT_TRUE(b->WaitPut("A"));
    a->ReleaseWrites();
    b->ReleaseWrites();
    for (const auto& result : calls[0].get()) EXPECT_TRUE(result);
    EXPECT_EQ(a->batches.size(), 2u);
    EXPECT_EQ(b->batches.size(), 3u);
}

TEST(KvcsObjectStorageAdapterTest, WriteBatchCapsKeepOversizedObjectsIntact) {
    for (size_t cap : {1u, 2u, 4u}) {
        ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
        ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
        io.Set("4");
        writes.Set("2");
        auto driver = std::make_unique<GatedWriteDriver>(cap);
        auto* source = driver.get();
        source->ReleaseWrites();
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        std::string large = "abcdefghi", small = "xyz";
        const std::array<ObjectStoragePutRequest, 4> puts{
            {{"K", {{large.data(), large.size()}}},
             {"A", {{small.data(), 3}}},
             {"B", {{small.data(), 3}}},
             {"C", {{small.data(), 3}}}}};
        for (const auto& result : adapter.BatchPutV(puts)) EXPECT_TRUE(result);
        size_t shards = 0, containing_large = 0;
        for (const auto& batch : source->batches) {
            shards += batch.size();
            size_t large_shards = 0;
            for (const auto& [key, shard] : batch)
                if (key == EncodeKvcsKey("tail", "K")) ++large_shards;
            if (large_shards) {
                ++containing_large;
                EXPECT_EQ(large_shards, 3u);
            }
            EXPECT_LE(batch.size(), std::max<size_t>(cap, large_shards));
        }
        EXPECT_EQ(shards, 6u);
        EXPECT_EQ(containing_large, 1u);
        EXPECT_EQ(source->Copied("K", 2), "ghi");
    }
}

TEST(KvcsObjectStorageAdapterTest,
     DuplicateKeysRejectOriginalTargetGroupBeforeSplitting) {
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->ReleaseWrites();
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    const std::array<ObjectStoragePutRequest, 3> puts{
        {{"K", {{value.data(), 3}}},
         {"A", {{value.data(), 3}}},
         {"K", {{value.data(), 3}}}}};
    const auto results = adapter.BatchPutV(puts);
    ASSERT_EQ(results.size(), 3u);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_TRUE(source->batches.empty());
}

TEST(KvcsObjectStorageAdapterTest,
     ConcurrentWritesShareAdmissionWithoutBlockingGets) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
    io.Set("3");
    writes.Set("1");
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->Add("R", "xyz");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    std::array<char, 3> data{};
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release{source};
    for (const auto& key : {"A", "B", "C"}) {
        calls.push_back(
            std::async(std::launch::async, [&, key = std::string(key)] {
                const ObjectStoragePutRequest put{key, {{value.data(), 3}}};
                return adapter.BatchPutV({&put, 1});
            }));
        if (calls.size() == 1) ASSERT_TRUE(source->WaitPut("A"));
    }
    calls.push_back(std::async(std::launch::async, [&] {
        const ObjectStorageGetRequest get{"R", {{data.data(), 3}}, 3};
        return adapter.BatchGetInto({&get, 1});
    }));
    const auto read_ready = calls.back().wait_for(std::chrono::seconds(2));
    source->ReleaseWrites();
    for (auto& call : calls)
        for (const auto& result : call.get()) EXPECT_TRUE(result);
    EXPECT_EQ(read_ready, std::future_status::ready);
    EXPECT_EQ(std::string(data.data(), 3), "xyz");
    EXPECT_EQ(source->MaxActiveWrites(), 1u);
}

TEST(KvcsObjectStorageAdapterTest, PutExceptionDrainsOtherBorrowedBuffers) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
    io.Set("2");
    writes.Set("2");
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->throw_key = EncodeKvcsKey("tail", "A");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    const std::array<ObjectStoragePutRequest, 2> puts{
        {{"A", {{value.data(), 3}}}, {"B", {{value.data(), 3}}}}};
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release{source};
    calls.push_back(std::async(std::launch::async,
                               [&] { return adapter.BatchPutV(puts); }));
    ASSERT_TRUE(source->WaitPut("A"));
    ASSERT_TRUE(source->WaitPut("B"));
    source->ReleasePut("A");
    EXPECT_EQ(calls[0].wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    source->ReleaseWrites();
    const auto results = calls[0].get();
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(results[1]);
    EXPECT_EQ(source->Copied("B"), value);
}

TEST(KvcsObjectStorageAdapterTest,
     WriteAdmissionDeadlineIncludesTimeBehindBusyGets) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
    io.Set("1");
    writes.Set("1");
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->timeout = std::chrono::milliseconds(40);
    source->Add("R", "xyz", KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{};
    std::string value = "abc";
    const std::array<ObjectStoragePutRequest, 2> puts{
        {{"A", {{value.data(), 3}}}, {"B", {{value.data(), 3}}}}};
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release{source};
    calls.push_back(std::async(std::launch::async, [&] {
        const ObjectStorageGetRequest get{"R", {{data.data(), 3}}, 3};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            layout{SharedLayout("R")};
        return adapter.BatchGetIntoWithQueryContexts({&get, 1}, layout);
    }));
    ASSERT_TRUE(source->WaitEntered("R"));
    calls.push_back(std::async(std::launch::async,
                               [&] { return adapter.BatchPutV(puts); }));
    // A queued task still borrows input, so timeout cannot return until it is
    // drained. It must not enter BatchPutUntil once the original budget
    // expires.
    EXPECT_EQ(calls[1].wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    const auto read_result = calls[0].get();
    ASSERT_FALSE(read_result[0]);
    EXPECT_EQ(read_result[0].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(data, (std::array<char, 3>{}));
    source->ReleaseAll();
    source->ReleaseWrites();
    const auto results = calls[1].get();
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
    }
    EXPECT_TRUE(source->batches.empty());
    const ObjectStorageGetRequest get{"R", {{data.data(), 3}}, 3};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
        layout{SharedLayout("R")};
    ASSERT_TRUE(adapter.BatchGetIntoWithQueryContexts({&get, 1}, layout)[0]);
    EXPECT_EQ(std::string(data.data(), data.size()), "xyz");
    EXPECT_EQ(source->Reads("R"), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     ConcurrentWriteAdmissionExpiresWithoutBorrowingInput) {
    ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
    io.Set("2");
    writes.Set("1");
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->timeout = std::chrono::milliseconds(100);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "abc";
    std::vector<std::future<ObjectStorageIoResults>> calls;
    ReleaseGatedIo release{source};
    calls.push_back(std::async(std::launch::async, [&] {
        const ObjectStoragePutRequest put{"A", {{value.data(), 3}}};
        return adapter.BatchPutV({&put, 1});
    }));
    ASSERT_TRUE(source->WaitPut("A"));
    calls.push_back(std::async(std::launch::async, [&] {
        const ObjectStoragePutRequest put{"B", {{value.data(), 3}}};
        return adapter.BatchPutV({&put, 1});
    }));
    const auto expired = calls[1].wait_for(std::chrono::seconds(2));
    source->ReleaseWrites();
    EXPECT_TRUE(calls[0].get()[0]);
    const auto result = calls[1].get();
    EXPECT_EQ(expired, std::future_status::ready);
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::RPC_TIMEOUT);
    ASSERT_EQ(source->batches.size(), 1u);
    EXPECT_EQ(source->Copied("A"), value);
}

TEST(KvcsObjectStorageAdapterTest,
     JobMetricsCoverHitMissErrorAndRequestedBytes) {
    auto driver = std::make_unique<GatedWriteDriver>();
    auto* source = driver.get();
    source->Add("A", "abc");
    source->Add("B", "abc", KeyGatedReadDriver::Hold::kNone, 0, false,
                ErrorCode::OBJECT_NOT_FOUND);
    source->Add("C", "abc", KeyGatedReadDriver::Hold::kNone, 0, false,
                ErrorCode::INVALID_PARAMS);
    source->ReleaseWrites();
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 3> data{};
    std::array<ObjectStorageGetRequest, 3> gets;
    std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 3> layouts;
    for (size_t i = 0; i < 3; ++i) {
        const std::string key(1, 'A' + i);
        gets[i] = {key, {{data[i].data(), 3}}, 3};
        layouts[i] = SharedLayout(key);
    }
    const auto results = adapter.BatchGetIntoWithQueryContexts(gets, layouts);
    EXPECT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_FALSE(results[2]);
    EXPECT_EQ(results[2].error(), ErrorCode::INVALID_PARAMS);
    std::string value = "abc";
    EXPECT_TRUE(
        adapter.Put("W", std::span<const char>(value.data(), value.size())));
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    for (const auto* metric :
         {"mooncake_kvcs_jobs_total", "mooncake_kvcs_job_queue_us",
          "mooncake_kvcs_job_execute_us", "mooncake_kvcs_job_total_us",
          "mooncake_kvcs_job_items", "mooncake_kvcs_job_bytes"}) {
        for (const auto* outcome : {"ok", "miss", "error"}) {
            const auto start = metrics.find(metric);
            const auto end = metrics.find("# HELP ", start + 1);
            const auto block = metrics.substr(start, end - start);
            EXPECT_NE(block.find(std::string("result=\"") + outcome + "\""),
                      std::string::npos);
        }
    }
    EXPECT_TRUE(source->batches.size() == 1);
}

TEST(KvcsObjectStorageAdapterTest, ValidatesWriteWorkersAndExpandedIoLimit) {
    for (const auto& [io_value, write_value, valid] :
         std::vector<std::tuple<std::string, std::string, bool>>{
             {"128", "1", true},
             {"129", "1", false},
             {"4", "5", false},
             {"4", "0", false},
             {"4", "129", false},
             {"4", "-1", false},
             {"4", "2x", false},
             {"4", "", false}}) {
        ScopedEnvVar io("MOONCAKE_KVCS_IO_WORKERS");
        ScopedEnvVar writes("MOONCAKE_KVCS_WRITE_WORKERS");
        io.Set(io_value.c_str());
        writes.Set(write_value.c_str());
        KvcsObjectStorageAdapter adapter(TailReadConfig(),
                                         KvcsAccessMode::kLowLevel,
                                         std::make_unique<GatedWriteDriver>());
        EXPECT_EQ(adapter.Init().has_value(), valid);
    }
}

void CheckFastSourcePublication(bool bad_unknown_leader,
                                size_t max_batch_keys = 1) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("2");
    auto driver = std::make_unique<KeyGatedReadDriver>(max_batch_keys);
    auto* source = driver.get();
    source->Add("A", "abc", KeyGatedReadDriver::Hold::kAfterCopy);
    source->Add("B", "xyz", KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 3> data{};
    std::array<ObjectStorageGetRequest, 2> requests{
        {{"A", {{data[0].data(), 3}}, 3}, {"B", {{data[1].data(), 3}}, 3}}};
    if (bad_unknown_leader) {
        requests[0].expected_size = 0;
        requests[0].prepare =
            [](size_t) -> tl::expected<std::vector<Slice>, ErrorCode> {
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        };
    }
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 2>
        layouts{SharedLayout("A", !bad_unknown_leader), SharedLayout("B")};
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseKeyGatedReads release{source};
    reads.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchGetIntoWithQueryContexts(requests, layouts);
    }));
    ASSERT_TRUE(source->WaitCopied("A"));
    reads.push_back(std::async(std::launch::async, [&] {
        const ObjectStorageGetRequest follower{"A", {{data[2].data(), 3}}, 3};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            context{layouts[0]};
        return adapter.BatchGetIntoWithQueryContexts({&follower, 1}, context);
    }));
    ASSERT_TRUE(WaitForJoined(adapter, 1));
    source->Release("A");
    ASSERT_TRUE(source->WaitEntered("B"));
    const auto fast_status = reads[1].wait_for(std::chrono::seconds(2));
    const auto original_status = reads[0].wait_for(std::chrono::seconds(0));
    source->ReleaseAll();
    auto original = reads[0].get();
    auto follower = reads[1].get();
    EXPECT_EQ(fast_status, std::future_status::ready);
    EXPECT_EQ(original_status, std::future_status::timeout);
    ASSERT_TRUE(follower[0]);
    EXPECT_EQ(std::string(data[2].data(), 3), "abc");
    if (bad_unknown_leader) {
        ASSERT_FALSE(original[0]);
        EXPECT_EQ(original[0].error(), ErrorCode::NO_AVAILABLE_HANDLE);
    } else {
        EXPECT_TRUE(original[0]);
        EXPECT_EQ(std::string(data[0].data(), 3), "abc");
    }
    ASSERT_TRUE(original[1]);
    EXPECT_EQ(std::string(data[1].data(), 3), "xyz");
    EXPECT_EQ(source->Reads("A"), 1u);
    EXPECT_EQ(source->Reads("B"), 1u);
    EXPECT_LE(source->MaxActive(), 2u);
    EXPECT_EQ(source->MaxCallItems(), 1u);
}

TEST(KvcsObjectStorageAdapterTest, FastSourcePublishesBeforeUnrelatedSlowKey) {
    CheckFastSourcePublication(false);
}

TEST(KvcsObjectStorageAdapterTest,
     SmallBatchUsesIoConcurrencyBelowDriverBatchLimit) {
    CheckFastSourcePublication(false, 64);
}

TEST(KvcsObjectStorageAdapterTest,
     PublicGetQueryCanJoinWhileReadWorkersAreBusy) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("2");
    auto driver = std::make_unique<KeyGatedReadDriver>(64, true);
    auto* source = driver.get();
    source->Add("A", "abc", KeyGatedReadDriver::Hold::kAfterCopy);
    source->Add("B", "xyz", KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 3> data{};
    const std::array<ObjectStorageGetRequest, 2> requests{
        {{"A", {{data[0].data(), 3}}, 3}, {"B", {{data[1].data(), 3}}, 3}}};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 2>
        layouts{SharedLayout("A"), SharedLayout("B")};
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseKeyGatedReads release{source};
    reads.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchGetIntoWithQueryContexts(requests, layouts);
    }));
    ASSERT_TRUE(source->WaitCopied("A"));
    ASSERT_TRUE(source->WaitEntered("B"));
    reads.push_back(std::async(std::launch::async, [&] {
        const ObjectStorageGetRequest request{"A", {{data[2].data(), 3}}, 3};
        return adapter.BatchGetInto({&request, 1});
    }));
    ASSERT_TRUE(WaitForJoined(adapter, 1));
    source->Release("A");
    const auto follower_ready = reads[1].wait_for(std::chrono::seconds(2));
    EXPECT_EQ(reads[0].wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    source->ReleaseAll();
    const auto original = reads[0].get();
    const auto follower = reads[1].get();
    EXPECT_EQ(follower_ready, std::future_status::ready);
    ASSERT_TRUE(follower[0]);
    EXPECT_EQ(std::string(data[2].data(), 3), "abc");
    for (const auto& result : original) EXPECT_TRUE(result);
    EXPECT_EQ(source->Queries("A"), 0u);
    EXPECT_EQ(source->Reads("A"), 1u);
    EXPECT_EQ(source->Reads("B"), 1u);
    EXPECT_LE(source->MaxActive(), 2u);
}

TEST(KvcsObjectStorageAdapterTest,
     UnknownLengthCallerErrorDoesNotDelayValidFastFollower) {
    CheckFastSourcePublication(true);
}

TEST(KvcsObjectStorageAdapterTest,
     SourceWindowRefillsWhileSlowReadRemainsActive) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("2");
    auto driver = std::make_unique<KeyGatedReadDriver>();
    auto* source = driver.get();
    source->Add("A", "aaa");
    source->Add("B", "bbb", KeyGatedReadDriver::Hold::kBeforeCopy);
    source->Add("C", "ccc");
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 3> data{};
    std::array<ObjectStorageGetRequest, 3> requests;
    std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 3> contexts;
    for (size_t i = 0; i < 3; ++i) {
        const std::string key(1, 'A' + i);
        requests[i] = {key, {{data[i].data(), 3}}, 3};
        contexts[i] = SharedLayout(key);
    }
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseKeyGatedReads release{source};
    reads.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchGetIntoWithQueryContexts(requests, contexts);
    }));
    ASSERT_TRUE(source->WaitEntered("B"));
    const bool refilled = source->WaitCopied("C");
    const auto pending = reads[0].wait_for(std::chrono::seconds(0));
    source->ReleaseAll();
    const auto result = reads[0].get();
    EXPECT_TRUE(refilled);
    EXPECT_EQ(pending, std::future_status::timeout);
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(result[i]);
        EXPECT_EQ(std::string(data[i].data(), 3), std::string(3, 'a' + i));
        EXPECT_EQ(source->Reads(std::string(1, 'A' + i)), 1u);
    }
    EXPECT_LE(source->MaxActive(), 2u);
    EXPECT_EQ(source->MaxCallItems(), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     ShardedSourcePublishesOnlyAfterAllShardsAndBeforeUnrelatedKey) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("2");
    auto driver = std::make_unique<KeyGatedReadDriver>();
    auto* source = driver.get();
    source->Add("K", "ab", KeyGatedReadDriver::Hold::kNone, 0);
    source->Add("K", "cd", KeyGatedReadDriver::Hold::kBeforeCopy, 1);
    source->Add("K", "ef", KeyGatedReadDriver::Hold::kBeforeCopy, 2);
    source->Add("B", "xyz", KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 6> original{}, joined{};
    std::array<char, 3> other{};
    const ObjectStorageQueryContext sharded{.logical_key = "K",
                                            .total_shard = 3,
                                            .total_size = 6,
                                            .shards = {{0, 2}, {1, 2}, {2, 2}},
                                            .layout_known = true};
    const std::array<ObjectStorageGetRequest, 2> requests{
        {{"K", {{original.data(), 6}}, 6}, {"B", {{other.data(), 3}}, 3}}};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 2>
        contexts{sharded, SharedLayout("B")};
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseKeyGatedReads release{source};
    reads.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchGetIntoWithQueryContexts(requests, contexts);
    }));
    ASSERT_TRUE(source->WaitEntered("K", 1));
    reads.push_back(std::async(std::launch::async, [&] {
        const ObjectStorageGetRequest request{"K", {{joined.data(), 6}}, 6};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            context{sharded};
        return adapter.BatchGetIntoWithQueryContexts({&request, 1}, context);
    }));
    ASSERT_TRUE(WaitForJoined(adapter, 1));
    EXPECT_EQ(reads[1].wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    source->Release("K", 1);
    ASSERT_TRUE(source->WaitEntered("K", 2));
    EXPECT_EQ(reads[1].wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    source->Release("K", 2);
    const auto ready = reads[1].wait_for(std::chrono::seconds(2));
    EXPECT_EQ(reads[0].wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    source->ReleaseAll();
    const auto original_result = reads[0].get();
    const auto joined_result = reads[1].get();
    EXPECT_EQ(ready, std::future_status::ready);
    ASSERT_TRUE(joined_result[0]);
    EXPECT_EQ(std::string(joined.data(), 6), "abcdef");
    EXPECT_EQ(std::string(original.data(), 6), "abcdef");
    for (const auto& result : original_result) EXPECT_TRUE(result);
    for (uint32_t shard = 0; shard < 3; ++shard)
        EXPECT_EQ(source->Reads("K", shard), 1u);
    EXPECT_EQ(source->Reads("B"), 1u);
    EXPECT_LE(source->MaxActive(), 2u);
}

TEST(KvcsObjectStorageAdapterTest,
     SourceFailurePublishesWithoutAbandoningLiveIo) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("2");
    auto driver = std::make_unique<KeyGatedReadDriver>();
    auto* source = driver.get();
    source->Add("A", "abc", KeyGatedReadDriver::Hold::kBeforeCopy, 0, true);
    source->Add("B", "xyz", KeyGatedReadDriver::Hold::kBeforeCopy);
    KvcsObjectStorageAdapter adapter(
        TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<std::array<char, 3>, 3> data{};
    const std::array<ObjectStorageGetRequest, 2> requests{
        {{"A", {{data[0].data(), 3}}, 3}, {"B", {{data[1].data(), 3}}, 3}}};
    const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 2>
        contexts{SharedLayout("A"), SharedLayout("B")};
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseKeyGatedReads release{source};
    reads.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchGetIntoWithQueryContexts(requests, contexts);
    }));
    ASSERT_TRUE(source->WaitEntered("A"));
    reads.push_back(std::async(std::launch::async, [&] {
        const ObjectStorageGetRequest request{"A", {{data[2].data(), 3}}, 3};
        const std::array<tl::expected<ObjectStorageQueryContext, ErrorCode>, 1>
            context{SharedLayout("A")};
        return adapter.BatchGetIntoWithQueryContexts({&request, 1}, context);
    }));
    ASSERT_TRUE(WaitForJoined(adapter, 1));
    source->Release("A");
    const auto failed_ready = reads[1].wait_for(std::chrono::seconds(2));
    EXPECT_EQ(reads[0].wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    source->ReleaseAll();
    const auto original = reads[0].get();
    const auto follower = reads[1].get();
    EXPECT_EQ(failed_ready, std::future_status::ready);
    ASSERT_FALSE(follower[0]);
    EXPECT_EQ(follower[0].error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(original[0]);
    EXPECT_EQ(original[0].error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(original[1]);
    EXPECT_EQ(std::string(data[1].data(), 3), "xyz");
    EXPECT_EQ(source->Reads("A"), 1u);
    EXPECT_EQ(source->Reads("B"), 1u);
}

// Snapshot provider state at submission, then complete released jobs on one
// test-only worker. Thousands of gated batches need no thousands of threads.
class GatedExistsDriver : public KvcsDriver {
   public:
    explicit GatedExistsDriver(bool present = true)
        : default_present_(present), worker_([this] { Run(); }) {}
    ~GatedExistsDriver() override {
        Release();
        {
            std::unique_lock lock(mutex_);
            changed_.wait(lock, [&] { return pending_.empty() && !active_; });
            stopping_ = true;
        }
        changed_.notify_all();
        worker_.join();
    }
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 1024; }
    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        std::lock_guard lock(mutex_);
        for (const auto& request : requests)
            present_[request.logical_key] = true;
        return KvcsPutShardResults(requests.size());
    }
    KvcsDeleteResults BatchDelete(std::span<const ObjectKey> keys) override {
        std::lock_guard lock(mutex_);
        for (const auto& key : keys) present_[key] = false;
        return KvcsDeleteResults(keys.size());
    }
    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        ++gets;
        return KvcsGetShardResults(requests.size(),
                                   tl::unexpected(ErrorCode::INTERNAL_ERROR));
    }
    void BatchQueryAsync(
        std::vector<ObjectKey> keys,
        std::optional<std::chrono::steady_clock::time_point> deadline,
        ObjectStorageQueryMode mode, QueryCallback completed) override {
        std::lock_guard lock(mutex_);
        submission_threads_.insert(std::this_thread::get_id());
        auto snapshot = Capture(keys);
        const auto call = snapshot.call;
        pending_.emplace(call, Pending{std::move(snapshot), deadline, mode,
                                       std::move(completed)});
        changed_.notify_all();
    }
    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> keys) override {
        return Query(keys, std::nullopt, ObjectStorageQueryMode::kMetadata);
    }
    KvcsDriverQueryResults BatchQueryUntil(
        std::span<const ObjectKey> keys,
        std::chrono::steady_clock::time_point deadline) override {
        return Query(keys, deadline, ObjectStorageQueryMode::kMetadata);
    }
    KvcsDriverQueryResults BatchQueryForRead(
        std::span<const ObjectKey> keys,
        std::optional<std::chrono::steady_clock::time_point> deadline)
        override {
        return Query(keys, deadline, ObjectStorageQueryMode::kRead);
    }
    KvcsDriverQueryResults BatchQueryForExistence(
        std::span<const ObjectKey> keys,
        std::optional<std::chrono::steady_clock::time_point> deadline)
        override {
        return Query(keys, deadline, ObjectStorageQueryMode::kExists);
    }
    bool Wait(size_t calls) {
        std::unique_lock lock(mutex_);
        return changed_.wait_for(lock, std::chrono::seconds(5),
                                 [&] { return calls_ >= calls; });
    }
    void Release(size_t calls = SIZE_MAX) {
        std::lock_guard lock(mutex_);
        released_ = calls;
        changed_.notify_all();
    }
    void ReleaseCall(size_t call) {
        std::lock_guard lock(mutex_);
        released_calls_.insert(call);
        changed_.notify_all();
    }
    void FailNext(bool throw_query, ErrorCode error = ErrorCode::RPC_FAIL) {
        std::lock_guard lock(mutex_);
        failure_ = true;
        throw_ = throw_query;
        error_ = error;
    }
    size_t Calls() {
        std::lock_guard lock(mutex_);
        return calls_;
    }
    size_t SubmissionThreads() {
        std::lock_guard lock(mutex_);
        return submission_threads_.size();
    }
    size_t Items(const std::string& key) {
        std::lock_guard lock(mutex_);
        return items_[key];
    }
    std::atomic<size_t> gets{0};

   protected:
    virtual void DecorateQueryResults(KvcsDriverQueryResults&,
                                      ObjectStorageQueryMode) {}

   private:
    struct Snapshot {
        size_t call;
        bool fail, throws;
        ErrorCode error;
        KvcsDriverQueryResults results;
    };
    struct Pending {
        Snapshot snapshot;
        std::optional<std::chrono::steady_clock::time_point> deadline;
        ObjectStorageQueryMode mode;
        QueryCallback completed;
    };
    Snapshot Capture(std::span<const ObjectKey> keys) {
        Snapshot snapshot{++calls_,
                          std::exchange(failure_, false),
                          std::exchange(throw_, false),
                          error_,
                          {}};
        for (const auto& key : keys) {
            ++items_[key];
            const auto it = present_.find(key);
            const bool present =
                it == present_.end() ? default_present_ : it->second;
            if (present)
                snapshot.results.emplace_back(
                    KvcsManifest{.logical_key = key, .layout_known = false});
            else
                snapshot.results.emplace_back(
                    tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
        }
        return snapshot;
    }
    bool Released(size_t call) const {
        return released_ >= call || released_calls_.contains(call);
    }
    KvcsDriverQueryResults Finish(Snapshot snapshot,
                                  ObjectStorageQueryMode mode) {
        if (snapshot.throws) throw std::runtime_error("query failure");
        if (snapshot.fail)
            return KvcsDriverQueryResults(snapshot.results.size(),
                                          tl::unexpected(snapshot.error));
        DecorateQueryResults(snapshot.results, mode);
        return std::move(snapshot.results);
    }
    KvcsDriverQueryResults Query(
        std::span<const ObjectKey> keys,
        std::optional<std::chrono::steady_clock::time_point> deadline,
        ObjectStorageQueryMode mode) {
        std::unique_lock lock(mutex_);
        auto snapshot = Capture(keys);
        changed_.notify_all();
        if (deadline) {
            if (!changed_.wait_until(lock, *deadline,
                                     [&] { return Released(snapshot.call); }))
                return KvcsDriverQueryResults(
                    keys.size(), tl::unexpected(ErrorCode::RPC_TIMEOUT));
        } else {
            changed_.wait(lock, [&] { return Released(snapshot.call); });
        }
        lock.unlock();
        return Finish(std::move(snapshot), mode);
    }
    void Run() {
        std::unique_lock lock(mutex_);
        while (!stopping_) {
            auto ready = pending_.end();
            auto wake = std::chrono::steady_clock::time_point::max();
            const auto now = std::chrono::steady_clock::now();
            for (auto it = pending_.begin(); it != pending_.end(); ++it) {
                const auto deadline = it->second.deadline;
                if (Released(it->first) || (deadline && now >= *deadline)) {
                    ready = it;
                    break;
                }
                if (deadline) wake = std::min(wake, *deadline);
            }
            if (ready == pending_.end()) {
                if (wake == std::chrono::steady_clock::time_point::max())
                    changed_.wait(lock);
                else
                    changed_.wait_until(lock, wake);
                continue;
            }
            const bool timed_out = !Released(ready->first);
            auto job = std::move(ready->second);
            pending_.erase(ready);
            active_ = true;
            lock.unlock();
            KvcsDriverQueryResults results;
            const size_t count = job.snapshot.results.size();
            try {
                results =
                    timed_out
                        ? KvcsDriverQueryResults(
                              count, tl::unexpected(ErrorCode::RPC_TIMEOUT))
                        : Finish(std::move(job.snapshot), job.mode);
            } catch (...) {
                results = KvcsDriverQueryResults(
                    count, tl::unexpected(ErrorCode::INTERNAL_ERROR));
            }
            try {
                job.completed(std::move(results));
            } catch (...) {
                ADD_FAILURE() << "Unexpected exception in fake query callback";
            }
            lock.lock();
            active_ = false;
            changed_.notify_all();
        }
    }
    std::mutex mutex_;
    std::condition_variable changed_;
    size_t calls_ = 0, released_ = 0;
    bool default_present_, failure_ = false, throw_ = false;
    bool stopping_ = false, active_ = false;
    ErrorCode error_ = ErrorCode::RPC_FAIL;
    std::map<std::string, bool> present_;
    std::map<std::string, size_t> items_;
    std::map<size_t, Pending> pending_;
    std::set<size_t> released_calls_;
    std::set<std::thread::id> submission_threads_;
    std::thread worker_;
};

struct ReleaseExistsQueries {
    GatedExistsDriver* source;
    ~ReleaseExistsQueries() { source->Release(); }
};

constexpr const char* kExistsJoinedMetric =
    "mooncake_kvcs_exists_coalesced_total{mode=";

void CheckEightRequiredExistsQueries(bool present, bool retain = true) {
    FileStorageConfig config;
    auto driver = std::make_unique<GatedExistsDriver>(present);
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    auto query = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    queries.push_back(std::async(std::launch::async, query));
    ASSERT_TRUE(source->Wait(1));
    for (size_t i = 1; i < 8; ++i)
        queries.push_back(std::async(std::launch::async, query));
    const bool joined = WaitForJoined(adapter, 7, kExistsJoinedMetric);
    source->Release();
    for (auto& query : queries) {
        const auto result = query.get();
        ASSERT_EQ(result.size(), 1u);
        ASSERT_EQ(result[0].has_value(), present);
        if (present)
            EXPECT_EQ(result[0]->logical_key, "A");
        else
            EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_TRUE(joined);
    EXPECT_EQ(source->Calls(), 1u);
    EXPECT_EQ(source->gets, 0u);
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    const std::string counted =
        present ? "mooncake_kvcs_query_hits_total{mode=\"low-level\"} 8\n"
                : "mooncake_kvcs_query_misses_total{mode=\"low-level\"} 8\n";
    EXPECT_NE(metrics.find(counted), std::string::npos);
    EXPECT_EQ(query()[0].has_value(), present);
    EXPECT_EQ(source->Calls(), retain ? 1u : 2u);
}

TEST(KvcsObjectStorageAdapterTest, CoalescesEightRequiredExistsQueries) {
    for (const auto* value : {static_cast<const char*>(nullptr), "1"}) {
        SCOPED_TRACE(value ? value : "default");
        ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
        if (value) enabled.Set(value);
        for (const bool present : {false, true}) {
            SCOPED_TRACE(present);
            CheckEightRequiredExistsQueries(present);
        }
    }
}

TEST(KvcsObjectStorageAdapterTest, CacheDisabledDoesNotCoalesceExistsQueries) {
    ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    enabled.Set("0");
    for (const bool present : {false, true}) {
        SCOPED_TRACE(present);
        auto driver = std::make_unique<GatedExistsDriver>(present);
        auto* source = driver.get();
        KvcsObjectStorageAdapter adapter(
            FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        const std::array<ObjectKey, 1> keys{"A"};
        std::vector<std::future<ObjectStorageQueryResults>> queries;
        ReleaseExistsQueries release{source};
        for (size_t i = 0; i < 8; ++i)
            queries.push_back(std::async(std::launch::async, [&] {
                return adapter.BatchQueryProvider(
                    keys, ObjectStorageQueryMode::kExists);
            }));
        const bool independent = source->Wait(8);
        source->Release();
        for (auto& query : queries) {
            const auto result = query.get();
            ASSERT_EQ(result[0].has_value(), present);
            if (!present)
                EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
        }
        EXPECT_TRUE(independent);
        EXPECT_EQ(source->Calls(), 8u);
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_EQ(
            KvcsPoolMetric(metrics, "mooncake_kvcs_exists_coalesced_total"),
            0u);
        EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"), 0u);
        EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 0u);
    }
}

TEST(KvcsObjectStorageAdapterTest, ExistsMissesAreSharedAndCached) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("5000");
    CheckEightRequiredExistsQueries(false);
}

TEST(KvcsObjectStorageAdapterTest,
     QueryMissCacheTtlZeroKeepsOnlyOngoingSharing) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("0");
    CheckEightRequiredExistsQueries(false, false);
}

TEST(KvcsObjectStorageAdapterTest, PutAndDeleteInvalidateCachedQueryMisses) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("5000");
    auto driver = std::make_unique<GatedExistsDriver>(false);
    auto* source = driver.get();
    source->Release();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    auto query = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    for (size_t i = 0; i < 2; ++i) {
        const auto result = query();
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(source->Calls(), 1u);
    const std::string value = "abc";
    ASSERT_TRUE(adapter.Put("A", std::span<const char>(value)));
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Calls(), 2u);
    ASSERT_TRUE(adapter.Delete("A"));
    ASSERT_FALSE(query()[0]);
    ASSERT_FALSE(query()[0]);
    EXPECT_EQ(source->Calls(), 3u);
    ASSERT_TRUE(adapter.Delete("A"));
    ASSERT_FALSE(query()[0]);
    EXPECT_EQ(source->Calls(), 4u);
}

TEST(KvcsObjectStorageAdapterTest,
     ReadQueryMissesRetainMoreThanEightThousandKeys) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("3600000");
    auto driver = std::make_unique<GatedExistsDriver>(false);
    auto* source = driver.get();
    source->Release();
    const FileStorageConfig config;
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string baseline;
    adapter.SerializeMetrics(baseline);
    constexpr size_t kKeys = 40 * 256;
    std::vector<ObjectStorageGetRequest> requests;
    for (size_t i = 0; i < kKeys; ++i)
        requests.push_back({.logical_key = "miss-" + std::to_string(i)});
    const auto results = adapter.BatchGetInto(requests);
    ASSERT_EQ(results.size(), requests.size());
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        ASSERT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"), kKeys);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_evictions_total"),
              0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_bypass_total"), 0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_peak_bytes"), 0u);
    const auto metadata =
        KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_bytes");
    EXPECT_GT(metadata,
              KvcsPoolMetric(baseline, "mooncake_kvcs_pool_metadata_bytes"));
    EXPECT_GE(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_peak_bytes"),
              metadata);
    const auto calls = source->Calls();
    const std::array<ObjectKey, 3> keys{"miss-0", "miss-8192", "miss-10239"};
    for (const auto mode :
         {ObjectStorageQueryMode::kExists, ObjectStorageQueryMode::kRead,
          ObjectStorageQueryMode::kMetadata}) {
        for (const auto& result : adapter.BatchQueryProvider(keys, mode)) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }
    EXPECT_EQ(source->Calls(), calls);
    for (const auto& key : keys)
        EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, key)), 1u);
    EXPECT_EQ(source->gets, 0u);
}

TEST(KvcsObjectStorageAdapterTest,
     DefaultQueryHitAndMissTtlsProactivelyReclaimIdleEntries) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    // Both query hits and misses expire after the default 500 ms. Poll only
    // metrics so no later query can trigger reclamation.
    for (const bool present : {false, true}) {
        SCOPED_TRACE(present);
        auto driver = std::make_unique<GatedExistsDriver>(present);
        auto* source = driver.get();
        source->Release();
        KvcsObjectStorageAdapter adapter(
            FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        std::string baseline;
        adapter.SerializeMetrics(baseline);
        constexpr size_t kKeys = 128;
        std::vector<ObjectKey> keys;
        std::vector<ObjectStorageGetRequest> requests;
        for (size_t i = 0; i < kKeys; ++i) {
            keys.push_back("idle-" + std::to_string(i));
            requests.push_back({.logical_key = keys.back()});
        }
        if (present) {
            const auto results = adapter.BatchQueryProvider(
                keys, ObjectStorageQueryMode::kExists);
            ASSERT_EQ(results.size(), kKeys);
            for (const auto& result : results) ASSERT_TRUE(result);
        } else {
            const auto results = adapter.BatchGetInto(requests);
            ASSERT_EQ(results.size(), kKeys);
            for (const auto& result : results) {
                ASSERT_FALSE(result);
                EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
            }
        }
        std::string retained;
        adapter.SerializeMetrics(retained);
        EXPECT_GT(
            KvcsPoolMetric(retained, "mooncake_kvcs_pool_metadata_peak_bytes"),
            KvcsPoolMetric(baseline, "mooncake_kvcs_pool_metadata_bytes"));
        ASSERT_TRUE(WaitForPoolMetrics(adapter, [](const std::string& metrics) {
            return KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries") == 0 &&
                   KvcsPoolMetric(
                       metrics, "mooncake_kvcs_pool_query_expirations_total") >=
                       kKeys;
        }));
        std::string expired;
        adapter.SerializeMetrics(expired);
        // Hash buckets may remain allocated; dynamic metadata must fall below
        // the peak allocation requests, not below a guessed RSS or zero bytes.
        EXPECT_LT(
            KvcsPoolMetric(expired, "mooncake_kvcs_pool_metadata_bytes"),
            KvcsPoolMetric(expired, "mooncake_kvcs_pool_metadata_peak_bytes"));
        EXPECT_EQ(KvcsPoolMetric(expired, "mooncake_kvcs_pool_live_bytes"), 0u);
        EXPECT_EQ(KvcsPoolMetric(expired, "mooncake_kvcs_pool_peak_bytes"), 0u);
        EXPECT_EQ(KvcsPoolMetric(expired, "mooncake_kvcs_pool_evictions_total"),
                  0u);
        EXPECT_EQ(source->Calls(), 1u);
        EXPECT_EQ(source->gets, 0u);
        const std::array<ObjectKey, 1> again{keys.front()};
        EXPECT_EQ(
            adapter
                .BatchQueryProvider(again, ObjectStorageQueryMode::kExists)[0]
                .has_value(),
            present);
        EXPECT_EQ(source->Calls(), 2u);
    }
}

TEST(KvcsObjectStorageAdapterTest, OldReadQueryMissPreservesReplacementQuery) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("500");
    auto driver = std::make_unique<GatedExistsDriver>(false);
    auto* source = driver.get();
    source->Release(1);
    const FileStorageConfig config;
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    auto query = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    ASSERT_FALSE(query()[0]);
    const auto completed = std::chrono::steady_clock::now();
    std::future<ObjectStorageIoResults> read;
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    read = std::async(std::launch::async, [&] {
        const std::array<ObjectStorageGetRequest, 2> requests{
            {{.logical_key = "A"}, {.logical_key = "B"}}};
        return adapter.BatchGetInto(requests);
    });
    ASSERT_TRUE(source->Wait(2));
    const KvcsShardPutRequest put{
        .logical_key = EncodeKvcsKey(config.kvcs_tenant_id, "A")};
    ASSERT_TRUE(source->BatchPut({&put, 1})[0]);
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(550));
    queries.push_back(std::async(std::launch::async, query));
    ASSERT_TRUE(source->Wait(3));
    source->Release(2);
    for (const auto& result : read.get()) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    queries.push_back(std::async(std::launch::async, query));
    const bool joined = WaitForJoined(adapter, 1, kExistsJoinedMetric);
    source->Release();
    for (auto& pending : queries) ASSERT_TRUE(pending.get()[0]);
    EXPECT_TRUE(joined);
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Calls(), 3u);
}

TEST(KvcsObjectStorageAdapterTest,
     ConcurrentReadCoordinatorsRetainQueryMissCache) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    workers.Set("1");
    ttl.Set("60000");
    auto driver = std::make_unique<GatedExistsDriver>(false);
    auto* source = driver.get();
    source->Release(1);
    const FileStorageConfig config;
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"cached-miss"};
    ASSERT_FALSE(
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists)[0]);
    std::vector<std::future<ObjectStorageIoResults>> reads;
    ReleaseExistsQueries release{source};
    for (size_t i = 0; i < 66; ++i)
        reads.push_back(std::async(std::launch::async, [&, i] {
            ObjectStorageGetRequest request{.logical_key =
                                                "blocked-" + std::to_string(i)};
            return adapter.BatchGetInto({&request, 1});
        }));
    const bool submitted = source->Wait(67);
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_NE(
        metrics.find("mooncake_kvcs_pool_bypass_total{mode=\"low-level\"} 0\n"),
        std::string::npos);
    EXPECT_TRUE(submitted);
    for (size_t i = 0; i < 2; ++i) {
        reads.push_back(std::async(std::launch::async, [&] {
            ObjectStorageGetRequest request{.logical_key = keys[0]};
            return adapter.BatchGetInto({&request, 1});
        }));
        EXPECT_EQ(reads.back().wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
    }
    source->Release();
    for (auto& read : reads) {
        const auto result = read.get();
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    ASSERT_FALSE(
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists)[0]);
    EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, keys[0])), 1u);
    EXPECT_EQ(source->gets, 0u);
}

TEST(KvcsObjectStorageAdapterTest, PutInvalidatesQueryMissCachedDuringWrite) {
    class PutDriver final : public GatedExistsDriver {
       public:
        explicit PutDriver(std::shared_future<void> release)
            : GatedExistsDriver(false), release_(std::move(release)) {}
        KvcsPutShardResults BatchPut(
            std::span<const KvcsShardPutRequest> requests) override {
            entered.set_value();
            release_.wait();
            return GatedExistsDriver::BatchPut(requests);
        }
        std::promise<void> entered;

       private:
        std::shared_future<void> release_;
    };
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("5000");
    std::promise<void> release;
    auto driver = std::make_unique<PutDriver>(release.get_future().share());
    auto* source = driver.get();
    source->Release();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    auto write = std::async(std::launch::async, [&] {
        const std::string value = "abc";
        return adapter.Put("A", std::span<const char>(value));
    });
    const auto entered =
        source->entered.get_future().wait_for(std::chrono::seconds(5));
    const std::array<ObjectKey, 1> keys{"A"};
    for (size_t i = 0; i < 2; ++i)
        EXPECT_FALSE(adapter.BatchQueryProvider(
            keys, ObjectStorageQueryMode::kExists)[0]);
    const auto calls = source->Calls();
    release.set_value();
    ASSERT_TRUE(write.get());
    EXPECT_EQ(entered, std::future_status::ready);
    EXPECT_EQ(calls, 1u);
    ASSERT_TRUE(
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists)[0]);
    EXPECT_EQ(source->Calls(), 2u);
}

TEST(KvcsObjectStorageAdapterTest, ExistsPartialOverlapRunsOwnKeysBeforeJoin) {
    FileStorageConfig config;
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 2> first{"A", "B"}, second{"B", "C"};
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(first,
                                          ObjectStorageQueryMode::kExists);
    }));
    ASSERT_TRUE(source->Wait(1));
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(second,
                                          ObjectStorageQueryMode::kExists);
    }));
    const bool own_submitted = source->Wait(2);
    const bool joined = WaitForJoined(adapter, 1, kExistsJoinedMetric);
    source->Release();
    for (auto& query : queries)
        for (const auto& result : query.get()) EXPECT_TRUE(result);
    EXPECT_TRUE(own_submitted);
    EXPECT_TRUE(joined);
    EXPECT_EQ(source->Calls(), 2u);
    for (const auto* key : {"A", "B", "C"})
        EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, key)), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     DisjointExistsQueriesRunWithoutCoordinatorCap) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    workers.Set("2");
    FileStorageConfig config;
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    for (size_t i = 0; i < 8; ++i)
        queries.push_back(std::async(std::launch::async, [&, i] {
            const std::array<ObjectKey, 1> key{"key-" + std::to_string(i)};
            return adapter.BatchQueryProvider(key,
                                              ObjectStorageQueryMode::kExists);
        }));
    const bool submitted = source->Wait(8);
    const auto active = source->Calls();
    source->Release();
    for (auto& query : queries) ASSERT_TRUE(query.get()[0]);
    EXPECT_TRUE(submitted);
    EXPECT_EQ(active, 8u);
    EXPECT_EQ(source->Calls(), 8u);
}

TEST(KvcsObjectStorageAdapterTest,
     LargeQueryRetainsSharingAndCompletesOutOfOrderWithoutThreadPerBatch) {
    ScopedEnvVar workers("MOONCAKE_KVCS_IO_WORKERS");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    workers.Set("2");
    ttl.Set("3600000");
    FileStorageConfig config;
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const auto baseline_threads = ProcessThreadCount();
    std::string baseline;
    adapter.SerializeMetrics(baseline);
    constexpr size_t kKeys = 65 * 256;
    std::vector<ObjectKey> keys;
    for (size_t i = 0; i < kKeys; ++i)
        keys.push_back("key-" + std::to_string(i));
    // Followers still share keys beyond the former entry bound.
    const std::array<ObjectKey, 1> shared{keys.back()};
    const std::array<ObjectKey, 3> partial{keys.back(), "own-key", keys.back()};
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    }));
    ASSERT_TRUE(source->Wait(1));
    std::string in_flight;
    adapter.SerializeMetrics(in_flight);
    EXPECT_EQ(KvcsPoolMetric(in_flight, "mooncake_kvcs_pool_entries"),
              keys.size());
    EXPECT_GT(KvcsPoolMetric(in_flight, "mooncake_kvcs_pool_metadata_bytes"),
              KvcsPoolMetric(baseline, "mooncake_kvcs_pool_metadata_bytes"));
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(shared,
                                          ObjectStorageQueryMode::kExists);
    }));
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(partial,
                                          ObjectStorageQueryMode::kExists);
    }));
    ASSERT_TRUE(source->Wait(2));
    queries.push_back(std::async(std::launch::async, [&] {
        const std::array<ObjectKey, 1> independent{"fast-key"};
        return adapter.BatchQueryProvider(independent,
                                          ObjectStorageQueryMode::kExists);
    }));
    ASSERT_TRUE(source->Wait(3));
    ASSERT_TRUE(WaitForJoined(adapter, 2, kExistsJoinedMetric));
    const auto pending_threads = ProcessThreadCount();
    if (baseline_threads && pending_threads) {
        // Only callers and lazy workers may grow the thread count.
        EXPECT_LE(*pending_threads, *baseline_threads + 8);
    }
    EXPECT_LE(source->SubmissionThreads(), 4u);
    EXPECT_EQ(source->Calls(), 3u);
    source->ReleaseCall(3);
    ASSERT_EQ(queries[3].wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    ASSERT_TRUE(queries[3].get()[0]);
    source->ReleaseCall(2);
    EXPECT_EQ(queries[2].wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    EXPECT_EQ(queries[0].wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    source->ReleaseCall(1);
    const auto shared_ready = queries[1].wait_for(std::chrono::seconds(2));
    const auto partial_ready = queries[2].wait_for(std::chrono::seconds(2));
    source->Release();
    EXPECT_EQ(shared_ready, std::future_status::ready);
    EXPECT_EQ(partial_ready, std::future_status::ready);
    const auto shared_results = queries[1].get();
    const auto partial_results = queries[2].get();
    ASSERT_EQ(shared_results.size(), shared.size());
    ASSERT_TRUE(shared_results[0]);
    EXPECT_EQ(shared_results[0]->logical_key, shared[0]);
    ASSERT_EQ(partial_results.size(), partial.size());
    for (size_t i = 0; i < partial.size(); ++i) {
        ASSERT_TRUE(partial_results[i]);
        EXPECT_EQ(partial_results[i]->logical_key, partial[i]);
    }
    const auto results = queries[0].get();
    ASSERT_EQ(results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(results[i]);
        EXPECT_EQ(results[i]->logical_key, keys[i]);
    }
    const std::array<ObjectKey, 3> retained{keys.front(), keys[8192],
                                            keys.back()};
    for (const auto& result :
         adapter.BatchQueryProvider(retained, ObjectStorageQueryMode::kExists))
        ASSERT_TRUE(result);
    EXPECT_EQ(source->Calls(), 3u);
    for (const auto& key : keys)
        EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, key)), 1u);
    EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, "own-key")),
              1u);
    EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, "fast-key")),
              1u);
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"),
              keys.size() + 2);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_evictions_total"),
              0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_bypass_total"), 0u);
    EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"), 0u);
    EXPECT_GE(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_peak_bytes"),
              KvcsPoolMetric(metrics, "mooncake_kvcs_pool_metadata_bytes"));
}

TEST(KvcsObjectStorageAdapterTest, ExistsDuplicatesPreserveInputPositions) {
    FileStorageConfig config;
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    source->Release();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 4> keys{"A", "B", "A", ""};
    const auto result =
        adapter.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists);
    ASSERT_EQ(result.size(), keys.size());
    for (size_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(result[i]);
        EXPECT_EQ(result[i]->logical_key, keys[i]);
    }
    ASSERT_FALSE(result[3]);
    EXPECT_EQ(result[3].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(source->Calls(), 1u);
    EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, "A")), 1u);
    EXPECT_EQ(source->Items(EncodeKvcsKey(config.kvcs_tenant_id, "B")), 1u);
}

TEST(KvcsObjectStorageAdapterTest,
     ExistsErrorsReleaseFollowersAndAreNotCached) {
    for (const bool throws : {false, true}) {
        SCOPED_TRACE(throws);
        FileStorageConfig config;
        auto driver = std::make_unique<GatedExistsDriver>();
        auto* source = driver.get();
        source->FailNext(throws);
        KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                         std::move(driver));
        ASSERT_TRUE(adapter.Init());
        const std::array<ObjectKey, 1> keys{"A"};
        std::vector<std::future<ObjectStorageQueryResults>> queries;
        ReleaseExistsQueries release{source};
        auto query = [&] {
            return adapter.BatchQueryProvider(keys,
                                              ObjectStorageQueryMode::kExists);
        };
        queries.push_back(std::async(std::launch::async, query));
        ASSERT_TRUE(source->Wait(1));
        queries.push_back(std::async(std::launch::async, query));
        const bool joined = WaitForJoined(adapter, 1, kExistsJoinedMetric);
        source->Release();
        for (auto& query : queries) {
            const auto result = query.get();
            ASSERT_FALSE(result[0]);
            EXPECT_EQ(result[0].error(),
                      throws ? ErrorCode::INTERNAL_ERROR : ErrorCode::RPC_FAIL);
        }
        EXPECT_TRUE(joined);
        ASSERT_TRUE(query()[0]);
        EXPECT_EQ(source->Calls(), 2u);
    }
}

TEST(KvcsObjectStorageAdapterTest, QueryMissCacheDoesNotRetainOtherErrors) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("5000");
    for (const auto error :
         {ErrorCode::RPC_TIMEOUT, ErrorCode::KVCS_UNAVAILABLE,
          ErrorCode::KVCS_INCOMPLETE, ErrorCode::RPC_FAIL,
          ErrorCode::INTERNAL_ERROR}) {
        SCOPED_TRACE(error);
        for (const auto mode :
             {ObjectStorageQueryMode::kExists, ObjectStorageQueryMode::kRead,
              ObjectStorageQueryMode::kMetadata}) {
            auto driver = std::make_unique<GatedExistsDriver>();
            auto* source = driver.get();
            source->Release();
            source->FailNext(false, error);
            KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                             KvcsAccessMode::kLowLevel,
                                             std::move(driver));
            ASSERT_TRUE(adapter.Init());
            const std::array<ObjectKey, 1> keys{"A"};
            const auto failed = adapter.BatchQueryProvider(keys, mode);
            ASSERT_FALSE(failed[0]);
            EXPECT_EQ(failed[0].error(), error);
            ASSERT_TRUE(adapter.BatchQueryProvider(keys, mode)[0]);
            EXPECT_EQ(source->Calls(), 2u);
        }
    }
}

TEST(KvcsObjectStorageAdapterTest, ReadQueryErrorsAreNotCachedOrMasked) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("5000");
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    source->Release();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::array<char, 3> data{'!', '!', '!'};
    ObjectStorageGetRequest request{"A", {{data.data(), data.size()}}, 3};
    size_t calls = 0;
    for (const auto error :
         {ErrorCode::RPC_TIMEOUT, ErrorCode::KVCS_UNAVAILABLE,
          ErrorCode::KVCS_INCOMPLETE, ErrorCode::RPC_FAIL,
          ErrorCode::INTERNAL_ERROR}) {
        source->FailNext(false, error);
        const auto result = adapter.BatchGetInto({&request, 1});
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), error);
        EXPECT_EQ(source->Calls(), ++calls);
        EXPECT_EQ(source->gets, 0u);
        EXPECT_EQ(std::string(data.data(), data.size()), "!!!");
    }
}

TEST(KvcsObjectStorageAdapterTest,
     MutationDetachesExistsWithoutErasingNewFlight) {
    for (const bool put : {false, true}) {
        SCOPED_TRACE(put);
        FileStorageConfig config;
        auto driver = std::make_unique<GatedExistsDriver>(!put);
        auto* source = driver.get();
        KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                         std::move(driver));
        ASSERT_TRUE(adapter.Init());
        const std::array<ObjectKey, 1> keys{"A"};
        std::vector<std::future<ObjectStorageQueryResults>> queries;
        ReleaseExistsQueries release{source};
        auto query = [&] {
            return adapter.BatchQueryProvider(keys,
                                              ObjectStorageQueryMode::kExists);
        };
        queries.push_back(std::async(std::launch::async, query));
        ASSERT_TRUE(source->Wait(1));
        if (put) {
            std::string value = "abc";
            ASSERT_TRUE(adapter.Put(keys[0], std::span<const char>(value)));
        } else {
            ASSERT_TRUE(adapter.Delete(keys[0]));
        }
        queries.push_back(std::async(std::launch::async, query));
        ASSERT_TRUE(source->Wait(2));
        source->Release(1);
        const auto old = queries[0].get();
        EXPECT_EQ(old[0].has_value(), !put);
        queries.push_back(std::async(std::launch::async, query));
        const bool joined = WaitForJoined(adapter, 1, kExistsJoinedMetric);
        source->Release();
        for (size_t i = 1; i < queries.size(); ++i) {
            const auto result = queries[i].get();
            EXPECT_EQ(result[0].has_value(), put);
            if (!put) EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_NOT_FOUND);
        }
        EXPECT_TRUE(joined);
        EXPECT_EQ(source->Calls(), 2u);
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        const std::string counted =
            put ? "mooncake_kvcs_query_hits_total{mode=\"low-level\"} 2\n"
                : "mooncake_kvcs_query_misses_total{mode=\"low-level\"} 2\n";
        EXPECT_NE(metrics.find(counted), std::string::npos);
    }
}

TEST(KvcsObjectStorageAdapterTest, ExistsFlightsAreIsolatedByAdapterAndTenant) {
    FileStorageConfig first_config, second_config;
    second_config.kvcs_tenant_id = "other";
    auto first_driver = std::make_unique<GatedExistsDriver>();
    auto second_driver = std::make_unique<GatedExistsDriver>(false);
    auto* first_source = first_driver.get();
    auto* second_source = second_driver.get();
    KvcsObjectStorageAdapter first(first_config, KvcsAccessMode::kLowLevel,
                                   std::move(first_driver));
    KvcsObjectStorageAdapter second(second_config, KvcsAccessMode::kLowLevel,
                                    std::move(second_driver));
    ASSERT_TRUE(first.Init());
    ASSERT_TRUE(second.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries first_release{first_source},
        second_release{second_source};
    queries.push_back(std::async(std::launch::async, [&] {
        return first.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists);
    }));
    ASSERT_TRUE(first_source->Wait(1));
    queries.push_back(std::async(std::launch::async, [&] {
        return second.BatchQueryProvider(keys, ObjectStorageQueryMode::kExists);
    }));
    const bool independent = second_source->Wait(1);
    first_source->Release();
    second_source->Release();
    ASSERT_TRUE(queries[0].get()[0]);
    const auto missing = queries[1].get();
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(independent);
    EXPECT_EQ(
        first_source->Items(EncodeKvcsKey(first_config.kvcs_tenant_id, "A")),
        1u);
    EXPECT_EQ(
        second_source->Items(EncodeKvcsKey(second_config.kvcs_tenant_id, "A")),
        1u);
}

void CheckExistsDeadlineIsolation(bool bounded_first) {
    FileStorageConfig config;
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(config, KvcsAccessMode::kLowLevel,
                                     std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    auto required = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    auto bounded = [&] {
        return adapter.BatchQueryProviderUntil(
            keys,
            std::chrono::steady_clock::now() + std::chrono::milliseconds(100),
            ObjectStorageQueryMode::kExists);
    };
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    queries.push_back(std::async(std::launch::async, [&] {
        return bounded_first ? bounded() : required();
    }));
    ASSERT_TRUE(source->Wait(1));
    queries.push_back(std::async(std::launch::async, [&] {
        return bounded_first ? required() : bounded();
    }));
    const bool joined = WaitForJoined(adapter, 1, kExistsJoinedMetric);
    const size_t bounded_index = bounded_first ? 0 : 1;
    const size_t required_index = 1 - bounded_index;
    const auto status =
        queries[bounded_index].wait_for(std::chrono::seconds(1));
    const auto owner =
        queries[required_index].wait_for(std::chrono::seconds(0));
    source->Release();
    ASSERT_TRUE(queries[required_index].get()[0]);
    const auto timed = queries[bounded_index].get();
    EXPECT_TRUE(joined);
    EXPECT_EQ(source->Calls(), 1u);
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(owner, std::future_status::timeout);
    ASSERT_FALSE(timed[0]);
    EXPECT_EQ(timed[0].error(), ErrorCode::RPC_TIMEOUT);
}

TEST(KvcsObjectStorageAdapterTest,
     ExistsDeadlineTimesOutWithoutCancellingOwner) {
    CheckExistsDeadlineIsolation(false);
}

TEST(KvcsObjectStorageAdapterTest, RequiredExistsSurvivesShortDeadlineLeader) {
    CheckExistsDeadlineIsolation(true);
}

TEST(KvcsObjectStorageAdapterTest, DestructionDrainsQueryAfterCallerTimeout) {
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    auto adapter = std::make_unique<KvcsObjectStorageAdapter>(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter->Init());
    const std::array<ObjectKey, 1> keys{"A"};
    const auto result = adapter->BatchQueryProviderUntil(
        keys, std::chrono::steady_clock::now() + std::chrono::milliseconds(100),
        ObjectStorageQueryMode::kExists);
    const bool started = source->Wait(1);
    auto destroyed =
        std::async(std::launch::async,
                   [owned = std::move(adapter)]() mutable { owned.reset(); });
    const auto waiting = destroyed.wait_for(std::chrono::milliseconds(20));
    if (waiting == std::future_status::timeout) source->Release();
    destroyed.get();
    ASSERT_TRUE(started);
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(waiting, std::future_status::timeout);
}

TEST(KvcsObjectStorageAdapterTest, MetadataUpgradesExistenceEvidenceOnlyOnce) {
    class MetadataDriver final : public GatedExistsDriver {
       protected:
        void DecorateQueryResults(KvcsDriverQueryResults& results,
                                  ObjectStorageQueryMode mode) override {
            if (mode == ObjectStorageQueryMode::kExists) return;
            for (auto& result : results) {
                if (result) {
                    result->layout_known = true;
                    result->total_size = 3;
                    result->shards = {{0, 3}};
                }
            }
        }
    };
    auto driver = std::make_unique<MetadataDriver>();
    auto* source = driver.get();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    std::vector<std::future<ObjectStorageQueryResults>> queries;
    ReleaseExistsQueries release{source};
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    }));
    ASSERT_TRUE(source->Wait(1));
    queries.push_back(std::async(std::launch::async, [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kMetadata);
    }));
    source->Release(1);
    const bool upgraded = source->Wait(2);
    source->Release();
    ASSERT_TRUE(queries[0].get()[0]);
    const auto metadata = queries[1].get();
    ASSERT_TRUE(metadata[0]);
    EXPECT_TRUE(metadata[0]->layout_known);
    EXPECT_EQ(metadata[0]->total_size, 3u);
    EXPECT_TRUE(upgraded);
    for (const auto mode :
         {ObjectStorageQueryMode::kExists, ObjectStorageQueryMode::kMetadata,
          ObjectStorageQueryMode::kRead})
        ASSERT_TRUE(adapter.BatchQueryProvider(keys, mode)[0]);
    EXPECT_EQ(source->Calls(), 2u);
    EXPECT_EQ(source->gets, 0u);
}

TEST(KvcsObjectStorageAdapterTest, QueryCacheTtlZeroKeepsOnlyOngoingSharing) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("0");
    CheckEightRequiredExistsQueries(true, false);
}

TEST(KvcsObjectStorageAdapterTest, QueryCacheExpiresWithoutHitRenewal) {
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ttl.Set("500");
    auto driver = std::make_unique<GatedExistsDriver>();
    auto* source = driver.get();
    source->Release();
    KvcsObjectStorageAdapter adapter(
        FileStorageConfig{}, KvcsAccessMode::kLowLevel, std::move(driver));
    ASSERT_TRUE(adapter.Init());
    const std::array<ObjectKey, 1> keys{"A"};
    auto query = [&] {
        return adapter.BatchQueryProvider(keys,
                                          ObjectStorageQueryMode::kExists);
    };
    ASSERT_TRUE(query()[0]);
    const auto completed = std::chrono::steady_clock::now();
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(300));
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Calls(), 1u);
    std::this_thread::sleep_until(completed + std::chrono::milliseconds(550));
    ASSERT_TRUE(query()[0]);
    EXPECT_EQ(source->Calls(), 2u);
    EXPECT_EQ(source->gets, 0u);
}

TEST(KvcsObjectStorageAdapterTest, BufferConfigRejectsInvalidCapacity) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    for (const auto* value :
         {"", "0", "-1", "+1", "1x", " 1", "1 ", "18446744073709551616"}) {
        SCOPED_TRACE(value);
        capacity.Set(value);
        KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                         KvcsAccessMode::kLowLevel,
                                         std::make_unique<GatedExistsDriver>());
        const auto result = adapter.Init();
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(KvcsObjectStorageAdapterTest, BufferConfigRejectsInvalidQueryTtl) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    for (const auto* value : {"", "-1", "+1", "1x", " 1", "1 ",
                              "9223372036854775807", "18446744073709551616"}) {
        SCOPED_TRACE(value);
        ttl.Set(value);
        KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                         KvcsAccessMode::kLowLevel,
                                         std::make_unique<GatedExistsDriver>());
        const auto result = adapter.Init();
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(KvcsObjectStorageAdapterTest, BufferConfigRejectsInvalidCacheEnabled) {
    ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    for (const auto* value :
         {"", "2", "-1", "true", " ", "\t", " 0", "0 ", " 1", "1 "}) {
        SCOPED_TRACE(value);
        enabled.Set(value);
        KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                         KvcsAccessMode::kLowLevel,
                                         std::make_unique<GatedExistsDriver>());
        const auto result = adapter.Init();
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(KvcsObjectStorageAdapterTest, BufferDefaultCapacityIsLazyTenGiB) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::make_unique<GatedExistsDriver>());
    ASSERT_TRUE(adapter.Init());
    std::string metrics;
    adapter.SerializeMetrics(metrics);
    EXPECT_NE(metrics.find("mooncake_kvcs_pool_capacity_bytes{mode=\"low-"
                           "level\"} 10737418240\n"),
              std::string::npos);
    EXPECT_NE(
        metrics.find("mooncake_kvcs_pool_live_bytes{mode=\"low-level\"} 0\n"),
        std::string::npos);
}

TEST(KvcsObjectStorageAdapterTest, BufferMemoryScalesWithKvSize) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    ScopedEnvVar enabled("MOONCAKE_KVCS_CACHE_ENABLED");
    capacity.Set("67108864");
    ttl.Set("50");
    enabled.Set("1");
    class SizedDriver final : public KeyGatedReadDriver {
       public:
        SizedDriver() : KeyGatedReadDriver(8, true) {}
        uint64_t MaxValueSize() const override { return 4ULL * 1024 * 1024; }
    };
    constexpr size_t count = 8;
    constexpr size_t repetitions = 8;
    for (const size_t size : {1024u, 16384u, 262144u, 1048576u, 4194304u}) {
        SCOPED_TRACE(size);
        auto driver = std::make_unique<SizedDriver>();
        auto* source = driver.get();
        std::vector<std::vector<char>> buffers(count, std::vector<char>(size));
        std::vector<ObjectStorageGetRequest> requests;
        for (size_t i = 0; i < count; ++i) {
            const auto key = "size-" + std::to_string(i);
            source->Add(key, std::string(size, 'x'));
            requests.push_back({.logical_key = key,
                                .slices = {{buffers[i].data(), size}},
                                .expected_size = size});
        }
        KvcsObjectStorageAdapter adapter(
            TailReadConfig(), KvcsAccessMode::kLowLevel, std::move(driver));
        ASSERT_TRUE(adapter.Init());
        for (const auto& result : adapter.BatchGetInto(requests))
            ASSERT_TRUE(result);
        ASSERT_TRUE(WaitForPoolMetrics(adapter, [](const std::string& metrics) {
            return KvcsPoolMetric(
                       metrics, "mooncake_kvcs_pool_query_expirations_total") >=
                   count;
        }));
        const auto start = std::chrono::steady_clock::now();
        for (size_t repeat = 0; repeat < repetitions; ++repeat)
            for (const auto& result : adapter.BatchGetInto(requests))
                ASSERT_TRUE(result);
        const auto seconds = std::chrono::duration<double>(
                                 std::chrono::steady_clock::now() - start)
                                 .count();
        std::string metrics;
        adapter.SerializeMetrics(metrics);
        EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_live_bytes"),
                  count * size);
        EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_peak_bytes"),
                  count * size);
        EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_entries"), count);
        EXPECT_EQ(KvcsPoolMetric(metrics, "mooncake_kvcs_pool_evictions_total"),
                  0u);
        for (size_t i = 0; i < count; ++i)
            EXPECT_EQ(source->Reads("size-" + std::to_string(i)), 1u);
        std::cout << "KVCS_MEMORY_SAMPLE {\"kv_bytes\":" << size
                  << ",\"keys\":" << count
                  << ",\"payload_bytes\":" << count * size
                  << ",\"metadata_bytes\":"
                  << KvcsPoolMetric(metrics,
                                    "mooncake_kvcs_pool_metadata_bytes")
                  << ",\"metadata_peak_bytes\":"
                  << KvcsPoolMetric(metrics,
                                    "mooncake_kvcs_pool_metadata_peak_bytes")
                  << ",\"local_mock_warm_read_bytes_per_second\":"
                  << count * size * repetitions / seconds << "}" << std::endl;
    }
}

TEST(KvcsObjectStorageAdapterTest, BufferConfigAcceptsOneByteAndZeroTtl) {
    ScopedEnvVar capacity("MOONCAKE_KVCS_BUFFER_CAPACITY_BYTES");
    ScopedEnvVar ttl("MOONCAKE_KVCS_QUERY_CACHE_TTL_MS");
    capacity.Set("1");
    ttl.Set("0");
    KvcsObjectStorageAdapter adapter(FileStorageConfig{},
                                     KvcsAccessMode::kLowLevel,
                                     std::make_unique<GatedExistsDriver>());
    EXPECT_TRUE(adapter.Init());
}

}  // namespace
}  // namespace mooncake
