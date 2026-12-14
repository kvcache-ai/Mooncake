"""Exercise actual close bodies against a mock control transport."""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CPP = ROOT / "mooncake-store/src/dummy_client.cpp"
HEADER = ROOT / "mooncake-common/include/rpc_client_io_context.h"
BINDING = ROOT / "mooncake-integration/store/store_py.cpp"
DUMMY_HEADER = ROOT / "mooncake-store/include/dummy_client.h"
PYCLIENT_HEADER = ROOT / "mooncake-store/include/pyclient.h"
REAL_HEADER = ROOT / "mooncake-store/include/real_client.h"


def braced(text, start):
    """Extract these C++ bodies (balanced braces; no braces inside literals)."""
    opening = text.index("{", start)
    depth = 1
    end = opening + 1
    while depth:
        depth += (text[end] == "{") - (text[end] == "}")
        end += 1
    return text[start:end]


PRELUDE = r"""
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <deque>
#include <unordered_map>
#include <cassert>
#include <future>
#include <iostream>
#include <cstdio>
#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#define LOG(level) std::cerr
using namespace std::chrono_literals;
"""

MOCK = r"""
enum class ErrorCode { OK = 0, TRANSFER_FAIL = -800, RPC_FAIL = -900,
                       RPC_TIMEOUT = -901, INTERNAL_ERROR = -2,
                       INVALID_PARAMS = -3, OBJECT_NOT_FOUND = -705,
                       NOT_SUPPORTED = -4 };
int toInt(ErrorCode code) { return static_cast<int>(code); }
struct Result {
    ErrorCode code;
    bool has_value() const { return code == ErrorCode::OK; }
    ErrorCode error() const { return code; }
};
struct RealClient { static void unmap_shm_internal() {} };
struct Pool {};
struct RpcClientPool {
    std::shared_ptr<Pool> GetClientPool() { return std::make_shared<Pool>(); }
};
struct ShmHelper {
    void* base = nullptr;
    int fd = -1;
    int frees = 0;
    bool fail_free = false;
    ShmHelper() {
        FILE* file = tmpfile();
        assert(file);
        fd = dup(fileno(file));
        fclose(file);
        assert(ftruncate(fd, 4096) == 0);
        base = mmap(nullptr, 4096, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        assert(base != MAP_FAILED);
        *static_cast<char*>(base) = 42;
    }
    ShmHelper* get_shm(void* address) { return base == address ? this : nullptr; }
    int free(void* address) {
        assert(address == base);
        if (fd >= 0) assert(::close(fd) == 0);
        fd = -1;  // match actual ShmHelper: FD closes before local unregister
        if (fail_free) return -1;
        ++frees;
        assert(munmap(base, 4096) == 0);
        base = nullptr;
        return 0;
    }
    void retained() {
        assert(base && fcntl(fd, F_GETFD) != -1);
        assert(*static_cast<char*>(base) == 42);
        assert(frees == 0);
    }
    ~ShmHelper() { if (base) free(base); }
};
class DummyClient {
public:
    RpcClientPool client_accessor_;
    RpcDrainGuard rpc_drain_, operations_, buffer_leases_;
    std::mutex close_mutex_, registered_external_buffers_mutex_;
    bool closed_ = false, remote_unmapped_ = false;
    std::atomic<bool> remote_quarantined_{false};
    std::atomic<bool> remote_transfer_uncertain_{false};
    std::atomic<bool> remote_mapping_possible_{true};
    std::atomic<bool> ping_running_{false}, connected_{false};
    std::atomic<bool> last_ping_healthy_{false};
    std::thread ping_thread_;
    int client_id_ = 7;
    ShmHelper* shm_helper_;
    void* local_buffer_base_;
    void* hot_cache_base_ = nullptr;
    size_t hot_cache_size_ = 0;
    int hot_cache_fd_ = -1;
    std::unordered_map<int, int> registered_external_buffers_{{1, 1}};
    std::deque<ErrorCode> replies;
    int controls = 0;
    bool fail_if_control_stopped = true;
    explicit DummyClient(ShmHelper& shm)
        : shm_helper_(&shm), local_buffer_base_(shm.base) {}
    template <auto Method, typename Return, typename... Args>
    Result invoke_control_rpc(std::shared_ptr<Pool> pool, Args&&...) {
        assert(pool);
        assert(!RpcDrainGuard::ScopedOperation(operations_).ok());
        assert(!RpcDrainGuard::ScopedCall(rpc_drain_).ok());
        assert(!ping_thread_.joinable());
        ++controls;
        auto code = replies.empty() ? ErrorCode::OK : replies.front();
        if (!replies.empty()) replies.pop_front();
        return {code};
    }
    int tearDownAll();
    ~DummyClient();
};
"""

CASES = r"""
void complete_operation() {
    ShmHelper shm;
    DummyClient client(shm);
    client.ping_running_ = true;
    std::atomic<bool> ping_exited{false};
    client.ping_thread_ = std::thread([&] {
        while (client.ping_running_) std::this_thread::yield();
        ping_exited = true;
    });
    std::promise<void> entered, resume;
    auto resume_future = resume.get_future();
    std::thread worker([&] {
        RpcDrainGuard::ScopedOperation operation(client.operations_);
        assert(operation.ok());
        entered.set_value();
        resume_future.wait();
        // Preparation can finish after close seals admission, then call nested
        // allocation/RPC and copy back before the outer scope is released.
        RpcDrainGuard::ScopedOperation nested(client.operations_);
        assert(nested.ok());
        RpcDrainGuard::ScopedCall rpc(client.rpc_drain_);
        assert(rpc.ok());
        shm.retained();
        *static_cast<char*>(shm.base) = 43;
    });
    entered.get_future().wait();
    auto close = std::async(std::launch::async, [&] { return client.tearDownAll(); });
    while (RpcDrainGuard::ScopedOperation(client.operations_).ok())
        std::this_thread::yield();
    assert(close.wait_for(1ms) == std::future_status::timeout);
    assert(client.controls == 0);
    resume.set_value();
    worker.join();
    assert(close.get() == 0 && ping_exited);
    assert(shm.frees == 1 && client.controls == 1);
    assert(client.tearDownAll() == 0 && client.controls == 1);
}
void failed_control_and_python_retry() {
    ShmHelper shm, hot;
    auto client = std::make_shared<DummyClient>(shm);
    client->hot_cache_base_ = hot.base;
    client->hot_cache_size_ = 4096;
    client->hot_cache_fd_ = hot.fd;
    client->replies = {ErrorCode::RPC_FAIL, ErrorCode::OK};
    MooncakeStorePyWrapper self{client, std::make_shared<int>(1), true};
    assert(python_close(self) == toInt(ErrorCode::RPC_FAIL));
    assert(self.store_ == client && self.real_client_ && self.use_dummy_client_);
    shm.retained();
    hot.retained();
    assert(python_close(self) == 0);
    assert(fcntl(hot.fd, F_GETFD) == -1);
    hot.base = nullptr;  // actual close released this mapping and FD
    hot.fd = -1;
    assert(!self.store_ && !self.real_client_ && !self.use_dummy_client_);
    assert(shm.frees == 1 && client->controls == 2);
    assert(python_close(self) == 0);
}
void timeout_and_retry() {
    ShmHelper shm;
    DummyClient client(shm);
    std::promise<void> entered, resume;
    auto resume_future = resume.get_future();
    std::thread worker([&] {
        RpcDrainGuard::ScopedOperation operation(client.operations_);
        entered.set_value();
        resume_future.wait();
        shm.retained();
    });
    entered.get_future().wait();
    assert(client.tearDownAll() != 0);
    assert(client.controls == 0);
    shm.retained();
    resume.set_value();
    worker.join();
    assert(client.tearDownAll() == 0 && shm.frees == 1);
}
void receiver_quarantine_is_not_absence() {
    ShmHelper shm;
    {
        DummyClient client(shm);
        client.replies = {ErrorCode::INTERNAL_ERROR, ErrorCode::INVALID_PARAMS,
                          ErrorCode::OK, ErrorCode::INVALID_PARAMS};
        assert(client.tearDownAll() == toInt(ErrorCode::INTERNAL_ERROR));
        shm.retained();
        assert(client.tearDownAll() == toInt(ErrorCode::INVALID_PARAMS));
        shm.retained();
        // Even a later successful context teardown cannot certify an earlier
        // quarantined mapping: RetryQuarantinedShmsLocked ignores its failures.
        assert(client.tearDownAll() != 0);
    }
    shm.retained();  // actual destructor body did not free ambiguous mappings
}
void uncertain_transfer_never_unmaps_even_with_ack() {
    for (auto error : {ErrorCode::TRANSFER_FAIL, ErrorCode::RPC_FAIL,
                       ErrorCode::RPC_TIMEOUT}) {
        ShmHelper shm, hot;
        auto client = std::make_shared<DummyClient>(shm);
        client->hot_cache_base_ = hot.base;
        client->hot_cache_size_ = 4096;
        client->hot_cache_fd_ = hot.fd;
        // The invocation-path test below checks how each error sets this flag.
        // Here exercise the unmodified production close and Python wrapper.
        client->remote_transfer_uncertain_ = true;
        client->replies = {ErrorCode::OK};
        MooncakeStorePyWrapper self{client, std::make_shared<int>(1), true};
        assert(toInt(error) < 0);
        for (int retry = 0; retry < 3; ++retry) {
            assert(python_close(self) != 0);
            assert(self.store_ == client && self.real_client_);
            assert(client->controls == 0 && !client->closed_);
            assert(!client->remote_unmapped_);
            shm.retained();
            hot.retained();
        }
        self.store_.reset();
        client.reset();
        shm.retained();
        hot.retained();
    }
}
void returned_handle_and_local_free_retry() {
    ShmHelper shm;
    DummyClient client(shm);
    auto lease = std::make_shared<RpcDrainGuard::ScopedCall>(client.buffer_leases_);
    assert(lease->ok());
    assert(client.tearDownAll() != 0 && client.controls == 0);
    shm.retained();
    // The shared lease state can leave safely on a different thread.
    std::thread release([lease = std::move(lease)] {});
    release.join();
    shm.fail_free = true;
    assert(client.tearDownAll() == toInt(ErrorCode::INTERNAL_ERROR));
    shm.retained();
    shm.fail_free = false;
    assert(client.tearDownAll() == 0);
    assert(client.controls == 1 && shm.frees == 1);
}
void destructor_waits_without_freeing() {
    ShmHelper shm;
    auto client = std::make_unique<DummyClient>(shm);
    std::promise<void> entered, resume;
    auto resume_future = resume.get_future();
    std::thread worker([&] {
        RpcDrainGuard::ScopedOperation operation(client->operations_);
        entered.set_value();
        resume_future.wait();
        shm.retained();
    });
    entered.get_future().wait();
    auto* raw = client.get();
    auto deleted = std::async(std::launch::async, [&] { client.reset(); });
    while (RpcDrainGuard::ScopedOperation(raw->operations_).ok())
        std::this_thread::yield();
    // Production destructor must keep its members after a bounded close times
    // out, until the complete synchronous operation exits.
    assert(deleted.wait_for(40ms) == std::future_status::timeout);
    shm.retained();
    resume.set_value();
    worker.join();
    deleted.get();
    shm.retained();
}
void destructor_with_outstanding_handle() {
    ShmHelper shm;
    std::shared_ptr<RpcDrainGuard::ScopedCall> lease;
    {
        DummyClient client(shm);
        lease = std::make_shared<RpcDrainGuard::ScopedCall>(client.buffer_leases_);
        assert(lease->ok());
    }
    shm.retained();
    // Unlike a synchronous operation, an outstanding handle must not deadlock
    // destruction; the mapping is quarantined and the shared lease can leave.
    std::thread release([lease = std::move(lease)] {});
    release.join();
    shm.retained();
}
void independent_admission() {
    RpcDrainGuard a, b;
    {
        RpcDrainGuard::ScopedOperation outer(a);
        assert(outer.ok());
        a.stop();
        b.stop();
        RpcDrainGuard::ScopedOperation rejected(b);
        assert(!rejected.ok());
        RpcDrainGuard::ScopedOperation nested(a);
        assert(nested.ok());
    }
    assert(a.drain_for(1ms));
    assert(!RpcDrainGuard::ScopedOperation(a).ok());
}
int main() {
    complete_operation();
    failed_control_and_python_retry();
    timeout_and_retry();
    receiver_quarantine_is_not_absence();
    returned_handle_and_local_free_retry();
    destructor_waits_without_freeing();
    destructor_with_outstanding_handle();
    independent_admission();
    uncertain_transfer_never_unmaps_even_with_ack();
    std::cout << "9 mock/control/drain lifecycle scenarios passed\n";
}
"""


RPC_PRELUDE = r"""
#include <optional>
#include <type_traits>
#include <tuple>
#include <span>
#include <string>
#include <functional>
#include <stdexcept>
#include <algorithm>
namespace tl {
template <typename E> struct unexpected { E code; };
template <typename E> unexpected<E> make_unexpected(E e) { return {e}; }
template <typename T, typename E> class expected {
    std::optional<T> value_;
    E error_{};
public:
    using value_type = T;
    expected() : value_(T{}) {}
    expected(T value) : value_(std::move(value)) {}
    expected(unexpected<E> error) : error_(error.code) {}
    bool has_value() const { return value_.has_value(); }
    explicit operator bool() const { return has_value(); }
    E error() const { assert(!has_value()); return error_; }
    T& value() { return value_.value(); }
    const T& value() const { return value_.value(); }
    T& operator*() { return value(); }
    const T& operator*() const { return value(); }
    T* operator->() { return &value(); }
};
template <typename E> class expected<void, E> {
    E error_{};
public:
    using value_type = void;
    expected() = default;
    expected(unexpected<E> error) : error_(error.code) {}
    bool has_value() const { return error_ == E{}; }
    explicit operator bool() const { return has_value(); }
    E error() const { assert(!has_value()); return error_; }
};
}
struct QueryResult {};
struct CachedQueryResultResponse {
    bool success;
    ErrorCode error;
};
tl::expected<QueryResult, ErrorCode> from_cached_query_result_response(
    const CachedQueryResultResponse& result, std::chrono::steady_clock::time_point) {
    if (!result.success) return tl::make_unexpected(result.error);
    return QueryResult{};
}
enum class TransferOperationKind { kRead, kWrite };
struct ReplicateConfig {};
struct BufferHandle {
    void* ptr_;
    size_t size_;
    std::function<void()> release_;
    BufferHandle(void* ptr, size_t size, std::function<void()> release)
        : ptr_(ptr), size_(size), release_(std::move(release)) {}
    size_t size() const { return size_; }
    ~BufferHandle() { release_(); }
};
template <typename T> int to_py_ret(const tl::expected<T, ErrorCode>& result) {
    if (!result) return toInt(result.error());
    if constexpr (std::is_same_v<T, bool>) return result.value() ? 1 : 0;
    return 0;
}
template <typename T, typename F, typename Check, typename Observe>
T execute_timed_operation(F f, Check check, Observe observe) {
    T result = f();
    if (check(result)) observe(1, result);
    return result;
}
uint64_t elapsed_us_since(std::chrono::steady_clock::time_point) { return 1; }
std::string toString(ErrorCode) { return "mock error"; }
"""

RPC_CLIENT = r"""
// Deliberately identical method signatures: metadata must never be classified
// as data through decltype(member_pointer) equality.
struct RealClient {
    int ping(); int service_ready_internal(); int is_shm_mapped_internal();
    int ascend_shm_internal(); int ascend_ipc_shm_internal();
    void put_dummy_helper(); void remove_internal(); void isExist_internal();
    void batchIsExist_internal(); void batch_put_from_dummy_helper();
    void get_into_range_shm_helper(); void get_into_ranges_shm_helper();
    void acquire_buffer_dummy(); void batch_acquire_buffer_dummy();
    void batch_get_query_results();
    void acquire_hot_cache(); void batch_acquire_hot_cache();
    void release_buffer_dummy(); void release_hot_cache();
    void unmap_shm_internal();
    virtual int register_key_prefixes(const std::vector<std::string>&);
};
template <auto Method> struct RpcMethod {};
template <auto Left, auto Right>
constexpr bool same_rpc_method = std::is_same_v<RpcMethod<Left>, RpcMethod<Right>>;
class DummyClient {
public:
    RpcClientPool client_accessor_;
    RpcDrainGuard rpc_drain_, operations_, buffer_leases_;
    std::mutex close_mutex_, registered_external_buffers_mutex_;
    bool closed_ = false, remote_unmapped_ = false;
    std::atomic<bool> remote_quarantined_{false};
    std::atomic<bool> remote_transfer_uncertain_{false};
    std::atomic<bool> remote_mapping_possible_{true};
    std::atomic<bool> ping_running_{false}, connected_{true};
    std::atomic<bool> last_ping_healthy_{false};
    std::thread ping_thread_;
    int client_id_ = 7;
    ShmHelper* shm_helper_;
    void* local_buffer_base_;
    void* hot_cache_base_ = nullptr;
    size_t hot_cache_size_ = 0;
    int hot_cache_fd_ = -1;
    std::unordered_map<int, int> registered_external_buffers_;
    ErrorCode rpc_error = ErrorCode::OK, item_error = ErrorCode::OK;
    ErrorCode data_rpc_error = ErrorCode::OK;
    size_t response_count = 2, metadata_response_count = 2;
    bool metadata_exists = true, query_exists = true;
    std::optional<size_t> query_response_count;
    std::vector<ErrorCode> query_errors;
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>> hot_results;
    std::vector<std::string> last_query_keys, last_acquire_keys;
    int query_sends = 0, acquire_sends = 0;
    int prefix_status = 0;
    std::vector<std::string> last_prefixes;
    int sends = 0, controls = 0, releases = 0;
    bool throw_after_send = false;
    std::function<void()> dispatch_hook;
    explicit DummyClient(ShmHelper& shm)
        : shm_helper_(&shm), local_buffer_base_(shm.base) { client_accessor_.owner = this; }
    void mark_remote_transfer_uncertain();
    template <typename T> static bool transfer_result_uncertain(const T& result);
    template <auto Method, typename T, bool UsesDummyShm = false, typename... Args>
    tl::expected<T, ErrorCode> invoke_rpc(Args&&... args);
    template <auto Method, typename T, bool UsesDummyShm = false, typename... Args>
    std::vector<tl::expected<T, ErrorCode>> invoke_batch_rpc(size_t size, Args&&... args);
    template <auto Method, typename... Args>
    int invoke_observed_void_rpc(TransferOperationKind kind, const char* name,
                                 size_t bytes, bool batch, Args&&... args);
    template <auto Method, typename T, typename... Args>
    static tl::expected<T, ErrorCode> invoke_control_rpc(std::shared_ptr<Pool> pool, Args&&... args) {
        assert(pool);
        auto& self = *static_cast<DummyClient*>(pool->owner);
        if constexpr (same_rpc_method<Method, &RealClient::unmap_shm_internal>) {
            assert(!RpcDrainGuard::ScopedOperation(self.operations_).ok());
            assert(!self.ping_thread_.joinable());
            ++self.controls;
            return {};
        } else if constexpr (same_rpc_method<Method, &RealClient::release_buffer_dummy> ||
                             same_rpc_method<Method, &RealClient::release_hot_cache>) {
            ++self.releases;
            return {};
        } else {
            if constexpr (same_rpc_method<Method, &RealClient::register_key_prefixes>) {
                static_assert(std::is_same_v<T, int>);
                self.last_prefixes = std::get<0>(std::forward_as_tuple(args...));
            }
            if constexpr (same_rpc_method<Method, &RealClient::batch_get_query_results>) {
                static_assert(sizeof...(Args) == 1);
                self.last_query_keys = std::get<0>(std::forward_as_tuple(args...));
                ++self.query_sends;
            } else if constexpr (same_rpc_method<Method, &RealClient::acquire_buffer_dummy>) {
                static_assert(sizeof...(Args) == 2);
                auto arguments = std::forward_as_tuple(args...);
                self.last_acquire_keys = {std::get<0>(arguments)};
                assert(std::get<1>(arguments) == self.client_id_);
                ++self.acquire_sends;
            } else if constexpr (same_rpc_method<Method, &RealClient::batch_acquire_buffer_dummy>) {
                static_assert(sizeof...(Args) == 2);
                auto arguments = std::forward_as_tuple(args...);
                self.last_acquire_keys = std::get<0>(arguments);
                assert(std::get<1>(arguments) == self.client_id_);
                ++self.acquire_sends;
            }
            ++self.sends;
            if (self.dispatch_hook) self.dispatch_hook();
            if (self.throw_after_send) throw std::runtime_error("after dispatch");
            if (self.rpc_error != ErrorCode::OK) return tl::make_unexpected(self.rpc_error);
            if constexpr (same_rpc_method<Method, &RealClient::acquire_buffer_dummy> ||
                          same_rpc_method<Method, &RealClient::batch_acquire_buffer_dummy>) {
                if (self.data_rpc_error != ErrorCode::OK)
                    return tl::make_unexpected(self.data_rpc_error);
            }
            if constexpr (same_rpc_method<Method, &RealClient::register_key_prefixes>) {
                return self.prefix_status;
            } else if constexpr (same_rpc_method<Method, &RealClient::isExist_internal>) {
                return T(self.metadata_exists);
            } else if constexpr (same_rpc_method<Method, &RealClient::batchIsExist_internal>) {
                return T(self.metadata_response_count, self.metadata_exists);
            } else if constexpr (same_rpc_method<Method, &RealClient::batch_get_query_results>) {
                T results;
                const size_t count = self.query_response_count.value_or(self.last_query_keys.size());
                for (size_t i = 0; i < count; ++i) {
                    const auto error = self.query_errors.empty()
                        ? (self.query_exists ? ErrorCode::OK : ErrorCode::OBJECT_NOT_FOUND)
                        : self.query_errors.at(i);
                    results.push_back({error == ErrorCode::OK, error});
                }
                return results;
            } else if constexpr (same_rpc_method<Method, &RealClient::batch_acquire_hot_cache>) {
                return self.hot_results;
            } else if constexpr (same_rpc_method<Method, &RealClient::batch_acquire_buffer_dummy>) {
                T results;
                for (size_t i = 0; i < self.response_count; ++i) {
                    if (self.item_error != ErrorCode::OK)
                        results.emplace_back(tl::make_unexpected(self.item_error));
                    else results.emplace_back(std::tuple<uint64_t, size_t>{
                        reinterpret_cast<uint64_t>(self.local_buffer_base_) + 64 * (i + 1), 4 + i});
                }
                return results;
            } else if constexpr (std::is_same_v<T, tl::expected<int64_t, ErrorCode>>) {
                if (self.item_error != ErrorCode::OK)
                    return T(tl::make_unexpected(self.item_error));
                return T(int64_t(4));
            } else if constexpr (std::is_same_v<T, std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>>) {
                using Inner = tl::expected<int64_t, ErrorCode>;
                return T{{{Inner(tl::make_unexpected(self.item_error))}}};
            } else if constexpr (requires(T value) { value.emplace_back(); }) {
                T result;
                for (size_t i = 0; i < self.response_count; ++i) {
                    if (self.item_error == ErrorCode::OK) result.emplace_back();
                    else result.emplace_back(tl::make_unexpected(self.item_error));
                }
                return result;
            } else if constexpr (std::is_same_v<T, std::tuple<uint64_t, size_t>>) {
                if (self.item_error != ErrorCode::OK)
                    return tl::make_unexpected(self.item_error);
                return T{reinterpret_cast<uint64_t>(self.local_buffer_base_), size_t(4)};
            } else {
                if (self.item_error != ErrorCode::OK) return tl::make_unexpected(self.item_error);
                return {};
            }
        }
    }
    void ObserveTransferMetric(TransferOperationKind, const char*, size_t, uint64_t, bool) {}
    int put(const std::string&, std::span<const char>, const ReplicateConfig&);
    int register_key_prefixes(const std::vector<std::string>&);
    int remove(const std::string&, bool);
    int isExist(const std::string&);
    std::vector<int> batchIsExist(const std::vector<std::string>&);
    std::vector<tl::expected<QueryResult, ErrorCode>> batch_query(const std::vector<std::string>&);
    std::shared_ptr<BufferHandle> get_buffer(const std::string&);
    std::vector<std::shared_ptr<BufferHandle>> batch_get_buffer(const std::vector<std::string>&);
    int tearDownAll();
    ~DummyClient();
};
"""

RPC_CASES = r"""
void assert_permanently_retained(DummyClient& client, ShmHelper& shm) {
    const int sends = client.sends;
    assert(client.remote_transfer_uncertain_);
    assert(!RpcDrainGuard::ScopedOperation(client.operations_).ok());
    assert(client.put("later", {}, {}) == toInt(ErrorCode::RPC_FAIL));
    assert(client.sends == sends);
    for (int retry = 0; retry < 3; ++retry) {
        assert(client.tearDownAll() != 0 && client.controls == 0);
        assert(!client.closed_ && !client.remote_unmapped_);
        shm.retained();
    }
}
void prefix_registration_control_plane() {
    const std::vector<std::string> prefixes{"model/", "shared/session/"};
    for (auto error : {ErrorCode::TRANSFER_FAIL, ErrorCode::RPC_FAIL,
                       ErrorCode::RPC_TIMEOUT}) {
        ShmHelper shm;
        DummyClient client(shm);
        client.ping_running_ = true;
        client.rpc_error = error;
        assert(client.register_key_prefixes(prefixes) == toInt(error));
        assert(client.last_prefixes == prefixes && client.sends == 1);
        assert(!client.remote_transfer_uncertain_ && !client.remote_quarantined_);
        assert(client.connected_ && client.ping_running_);
        assert(RpcDrainGuard::ScopedOperation(client.operations_).ok());
        shm.retained();
        assert(client.tearDownAll() == 0 && shm.frees == 1 && client.controls == 1);
        const int sends = client.sends;
        assert(client.register_key_prefixes(prefixes) == toInt(ErrorCode::RPC_FAIL));
        assert(client.register_key_prefixes({std::string(1024 * 1024 + 1, 'x')}) ==
               toInt(ErrorCode::RPC_FAIL));
        assert(client.sends == sends && !client.remote_transfer_uncertain_);
    }
    for (int status : {0, 7, toInt(ErrorCode::NOT_SUPPORTED),
                       toInt(ErrorCode::INVALID_PARAMS), toInt(ErrorCode::TRANSFER_FAIL),
                       toInt(ErrorCode::RPC_FAIL), toInt(ErrorCode::RPC_TIMEOUT)}) {
        ShmHelper shm;
        DummyClient client(shm);
        client.prefix_status = status;
        assert(client.register_key_prefixes(prefixes) == status);
        assert(!client.remote_transfer_uncertain_ && client.connected_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    {
        ShmHelper shm;
        DummyClient client(shm);
        const std::vector<std::string> exact(4096, std::string(256, 'x'));
        assert(client.register_key_prefixes(exact) == 0);
        assert(client.last_prefixes == exact);
        assert(client.register_key_prefixes({}) == 0);
        int sends = client.sends;
        assert(client.register_key_prefixes(std::vector<std::string>(4097, "x")) ==
               toInt(ErrorCode::INVALID_PARAMS));
        assert(client.register_key_prefixes({std::string(1024 * 1024 + 1, 'x')}) ==
               toInt(ErrorCode::INVALID_PARAMS));
        assert(client.sends == sends && !client.remote_transfer_uncertain_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    {
        ShmHelper shm;
        DummyClient client(shm);
        client.throw_after_send = true;
        try { client.register_key_prefixes(prefixes); assert(false); }
        catch (const std::runtime_error&) {}
        assert(!client.remote_transfer_uncertain_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    {
        ShmHelper shm;
        DummyClient client(shm);
        std::promise<void> entered, resume;
        auto future = resume.get_future();
        client.rpc_error = ErrorCode::RPC_TIMEOUT;
        client.dispatch_hook = [&] { entered.set_value(); future.wait(); };
        std::thread registration([&] {
            assert(client.register_key_prefixes(prefixes) == toInt(ErrorCode::RPC_TIMEOUT));
        });
        entered.get_future().wait();
        auto close = std::async(std::launch::async, [&] { return client.tearDownAll(); });
        while (RpcDrainGuard::ScopedOperation(client.operations_).ok())
            std::this_thread::yield();
        assert(close.wait_for(1ms) == std::future_status::timeout);
        assert(client.controls == 0);
        shm.retained();
        assert(client.register_key_prefixes(prefixes) == toInt(ErrorCode::RPC_FAIL));
        resume.set_value();
        registration.join();
        assert(close.get() == 0 && shm.frees == 1 && client.controls == 1);
        assert(client.sends == 1 && !client.remote_transfer_uncertain_);
    }
}
int main() {
    prefix_registration_control_plane();
    static_assert(std::is_same_v<decltype(&RealClient::put_dummy_helper),
                                 decltype(&RealClient::remove_internal)>);
    for (auto error : {ErrorCode::TRANSFER_FAIL, ErrorCode::RPC_FAIL,
                       ErrorCode::RPC_TIMEOUT}) {
        { // Actual production public put -> observed helper -> invoke_rpc.
            ShmHelper shm;
            DummyClient client(shm);
            client.rpc_error = error;
            assert(client.put("key", {}, {}) == toInt(error));
            assert_permanently_retained(client, shm);
        }
        { // Batch element errors, including expected<void>, are not transport ACKs.
            ShmHelper shm;
            DummyClient client(shm);
            client.item_error = error;
            auto results = client.invoke_batch_rpc<
                &RealClient::batch_put_from_dummy_helper, void, true>(2);
            assert(results.size() == 2 && results[0].error() == error);
            assert_permanently_retained(client, shm);
        }
        { // get_into's production invoke carries a nested expected result.
            ShmHelper shm;
            DummyClient client(shm);
            client.item_error = error;
            auto result = client.invoke_rpc<&RealClient::get_into_range_shm_helper,
                tl::expected<int64_t, ErrorCode>, true>();
            assert(result && !result->has_value() && result->error() == error);
            assert_permanently_retained(client, shm);
        }
        { // Ranged reads must inspect every nested fragment error.
            ShmHelper shm;
            DummyClient client(shm);
            client.item_error = error;
            using Ranges = std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>;
            auto result = client.invoke_rpc<&RealClient::get_into_ranges_shm_helper, Ranges, true>();
            assert(result && (*result)[0][0][0].error() == error);
            assert_permanently_retained(client, shm);
        }
        { // Actual BufferHandle acquisition uses the internal default SHM.
            ShmHelper shm;
            DummyClient client(shm);
            client.data_rpc_error = error;
            assert(!client.get_buffer("key"));
            assert_permanently_retained(client, shm);
        }
        { // Actual batch BufferHandle path.
            ShmHelper shm;
            DummyClient client(shm);
            client.item_error = error;
            auto handles = client.batch_get_buffer({"a", "b"});
            assert(handles.size() == 2 && !handles[0] && !handles[1]);
            assert_permanently_retained(client, shm);
        }
        { // Actual metadata paths have exactly the same method signature as put.
            ShmHelper shm;
            DummyClient client(shm);
            client.rpc_error = error;
            assert(client.remove("key", false) == toInt(error));
            assert(client.isExist("key") == toInt(error));
            assert(client.batchIsExist({"a", "b"}).size() == 2);
            assert(!client.remote_transfer_uncertain_);
            client.rpc_error = ErrorCode::OK;
            assert(client.put("key", {}, {}) == 0);
            assert(client.tearDownAll() == 0 && shm.frees == 1);
        }
    }
    for (auto error : {ErrorCode::OK, ErrorCode::INVALID_PARAMS,
                       ErrorCode::OBJECT_NOT_FOUND}) {
        ShmHelper shm;
        DummyClient client(shm);
        client.rpc_error = error;
        assert(client.put("key", {}, {}) == toInt(error));
        assert(!client.remote_transfer_uncertain_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    for (size_t count : {0u, 1u, 3u}) {
        ShmHelper shm;
        DummyClient client(shm);
        client.response_count = count;
        auto handles = client.batch_get_buffer({"a", "b"});
        assert(handles.size() == 2 && !handles[0] && !handles[1]);
        assert_permanently_retained(client, shm);
    }
    { // Metadata shape mismatch is normalized, not permanent data quarantine.
        ShmHelper shm;
        DummyClient client(shm);
        client.metadata_response_count = 0;
        assert(client.batchIsExist({"a", "b"}).size() == 2);
        assert(!client.remote_transfer_uncertain_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    { // Nested expected<int64_t> used by get_into: inner failure matters too.
        ShmHelper shm;
        DummyClient client(shm);
        using Inner = tl::expected<int64_t, ErrorCode>;
        auto nested = tl::expected<Inner, ErrorCode>(Inner(tl::make_unexpected(ErrorCode::TRANSFER_FAIL)));
        assert(client.transfer_result_uncertain(nested));
        using Ranges = std::vector<std::vector<std::vector<Inner>>>;
        Ranges ranges{{{Inner(0), Inner(tl::make_unexpected(ErrorCode::RPC_TIMEOUT))}}};
        assert(client.transfer_result_uncertain(ranges));
        assert(client.transfer_result_uncertain(int64_t(-900)));
        assert(!client.transfer_result_uncertain(Inner(tl::make_unexpected(ErrorCode::INVALID_PARAMS))));
        assert(client.tearDownAll() == 0);
    }
    for (bool batch : {false, true}) {
        { // Confirmed metadata miss does not dispatch data, and closes normally.
            ShmHelper shm;
            DummyClient client(shm);
            client.metadata_exists = false;
            client.query_exists = false;
            if (batch) {
                auto handles = client.batch_get_buffer({"missing", "missing2"});
                assert(handles.size() == 2 && !handles[0] && !handles[1]);
            } else assert(!client.get_buffer("missing"));
            assert(client.sends == 1 && !client.remote_transfer_uncertain_);
            assert(client.tearDownAll() == 0 && shm.frees == 1);
        }
        { // RealClient folds transfer failure into OBJECT_NOT_FOUND after acquire.
            ShmHelper shm;
            DummyClient client(shm);
            client.item_error = ErrorCode::OBJECT_NOT_FOUND;
            if (batch) {
                auto handles = client.batch_get_buffer({"a", "b"});
                assert(handles.size() == 2 && !handles[0] && !handles[1]);
            } else assert(!client.get_buffer("key"));
            assert(client.sends == 2);
            assert_permanently_retained(client, shm);
        }
        { // Metadata preflight failure is not a data-transfer uncertainty.
            ShmHelper shm;
            DummyClient client(shm);
            client.rpc_error = ErrorCode::RPC_TIMEOUT;
            if (batch) client.batch_get_buffer({"a", "b"});
            else client.get_buffer("key");
            assert(client.sends == 1 && !client.remote_transfer_uncertain_);
            assert(client.tearDownAll() == 0 && shm.frees == 1);
        }
    }
    { // Actual returned-handle cleanup must survive data admission stopping.
        ShmHelper shm;
        DummyClient client(shm);
        auto handle = client.get_buffer("key");
        assert(handle);
        client.rpc_error = ErrorCode::TRANSFER_FAIL;
        assert(client.put("key", {}, {}) < 0);
        handle.reset();
        assert(client.releases == 1);
        assert_permanently_retained(client, shm);
    }
    for (bool missing_pool : {false, true}) {
        ShmHelper shm;
        DummyClient client(shm);
        client.connected_ = missing_pool;
        client.client_accessor_.unavailable = missing_pool;
        assert(client.put("key", {}, {}) == toInt(ErrorCode::RPC_FAIL));
        assert(client.sends == 0 && !client.remote_transfer_uncertain_);
        client.client_accessor_.unavailable = false;
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    { // Metadata exceptions also must not permanently quarantine SHM.
        ShmHelper shm;
        DummyClient client(shm);
        client.throw_after_send = true;
        try { client.remove("key", false); assert(false); }
        catch (const std::runtime_error&) {}
        assert(!client.remote_transfer_uncertain_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    { // Exception after dispatch is ambiguous; nested cleanup still works.
        ShmHelper shm;
        DummyClient client(shm);
        {
            RpcDrainGuard::ScopedOperation outer(client.operations_);
            client.throw_after_send = true;
            try { client.put("key", {}, {}); assert(false); }
            catch (const std::runtime_error&) {}
            RpcDrainGuard::ScopedOperation cleanup(client.operations_);
            assert(cleanup.ok());
            RpcDrainGuard::ScopedCall rpc(client.rpc_drain_);
            assert(rpc.ok());
            assert((client.invoke_control_rpc<&RealClient::release_buffer_dummy, void>(
                client.client_accessor_.GetClientPool(), 0, client.client_id_)));
            assert(client.releases == 1);
        }
        assert_permanently_retained(client, shm);
    }
    { // Close cannot pass drain between dispatch and recording uncertainty.
        ShmHelper shm;
        DummyClient client(shm);
        std::promise<void> entered, resume;
        auto future = resume.get_future();
        client.rpc_error = ErrorCode::RPC_TIMEOUT;
        client.dispatch_hook = [&] { entered.set_value(); future.wait(); };
        std::thread data([&] { assert(client.put("key", {}, {}) < 0); });
        entered.get_future().wait();
        auto close = std::async(std::launch::async, [&] { return client.tearDownAll(); });
        while (RpcDrainGuard::ScopedOperation(client.operations_).ok())
            std::this_thread::yield();
        assert(close.wait_for(1ms) == std::future_status::timeout);
        assert(client.controls == 0);
        resume.set_value();
        data.join();
        assert(close.get() != 0);
        assert_permanently_retained(client, shm);
    }
    std::cout << "production RPC/data/metadata/handle safety scenarios passed\n";
}
"""


BUFFER_QUERY_CASES = r"""
void single_buffer_index_hit() {
    ShmHelper shm;
    DummyClient client(shm);
    client.metadata_exists = false;
    client.metadata_response_count = 1;
    assert(client.isExist("index-only") == 0);
    assert(client.batchIsExist({"index-only"}) == std::vector<int>{0});
    auto handle = client.get_buffer("index-only");
    assert(handle && handle->ptr_ == shm.base && handle->size() == 4);
    assert(client.query_sends == 1 && client.acquire_sends == 1);
    assert(client.last_query_keys == std::vector<std::string>{"index-only"});
    assert(client.last_acquire_keys == client.last_query_keys);
    assert(!client.remote_transfer_uncertain_ && !client.remote_quarantined_);
    shm.retained();
    std::thread release([handle = std::move(handle)] {});
    release.join();
    assert(client.releases == 1);
    assert(client.tearDownAll() == 0 && shm.frees == 1 && client.controls == 1);
}
void batch_buffer_index_hits() {
    ShmHelper shm;
    DummyClient client(shm);
    client.metadata_exists = false;
    const std::vector<std::string> keys{"index-a", "index-b"};
    assert(client.batchIsExist(keys) == std::vector<int>({0, 0}));
    auto handles = client.batch_get_buffer(keys);
    assert(handles.size() == keys.size() && handles[0] && handles[1]);
    for (size_t i = 0; i < handles.size(); ++i) {
        assert(handles[i]->ptr_ == static_cast<char*>(shm.base) + 64 * (i + 1));
        assert(handles[i]->size() == 4 + i);
    }
    assert(client.query_sends == 1 && client.acquire_sends == 1);
    assert(client.last_query_keys == keys && client.last_acquire_keys == keys);
    assert(!client.remote_transfer_uncertain_ && !client.remote_quarantined_);
    handles.clear();
    assert(client.releases == 2);
    assert(client.tearDownAll() == 0 && shm.frees == 1 && client.controls == 1);
}
void mixed_buffer_index_results() {
    for (bool hot : {false, true}) {
        ShmHelper shm, cache;
        DummyClient client(shm);
        client.metadata_exists = false;
        const std::vector<std::string> keys{
            "hot", "index-a", "missing", "index-a", "timeout", "index-b", "rpc-error", "invalid"};
        client.query_errors = {ErrorCode::OBJECT_NOT_FOUND, ErrorCode::OK,
            ErrorCode::OBJECT_NOT_FOUND, ErrorCode::OK, ErrorCode::RPC_TIMEOUT,
            ErrorCode::OK, ErrorCode::RPC_FAIL, ErrorCode::INVALID_PARAMS};
        auto query_keys = keys;
        if (hot) {
            client.hot_cache_base_ = cache.base;
            client.hot_cache_size_ = 4096;
            client.hot_results.resize(keys.size(), tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
            client.hot_results[0] = std::tuple<uint64_t, size_t>{32, 9};
            client.query_errors.erase(client.query_errors.begin());
            query_keys.erase(query_keys.begin());
        }
        client.metadata_response_count = query_keys.size();
        client.response_count = 3;
        auto handles = client.batch_get_buffer(keys);
        assert(handles.size() == keys.size());
        assert(bool(handles[0]) == hot);
        if (hot) {
            assert(handles[0]->ptr_ == static_cast<char*>(cache.base) + 32);
            assert(handles[0]->size() == 9);
        }
        assert(!handles[2] && !handles[4] && !handles[6] && !handles[7]);
        const std::vector<size_t> indices{1, 3, 5};
        for (size_t i = 0; i < indices.size(); ++i) {
            const auto& handle = handles[indices[i]];
            assert(handle && handle->ptr_ == static_cast<char*>(shm.base) + 64 * (i + 1));
            assert(handle->size() == 4 + i);
        }
        assert(client.query_sends == 1 && client.acquire_sends == 1);
        assert(client.last_query_keys == query_keys);
        assert(client.last_acquire_keys == std::vector<std::string>({"index-a", "index-a", "index-b"}));
        assert(!client.remote_transfer_uncertain_ && !client.remote_quarantined_);
        assert(RpcDrainGuard::ScopedOperation(client.operations_).ok());
        handles.clear();
        assert(client.releases == 3 + int(hot));
        client.hot_cache_base_ = nullptr;
        assert(client.tearDownAll() == 0 && shm.frees == 1 && client.controls == 1);
    }
}
void buffer_query_failures_do_not_dispatch() {
    for (auto error : {ErrorCode::OBJECT_NOT_FOUND, ErrorCode::INVALID_PARAMS,
                       ErrorCode::RPC_FAIL, ErrorCode::RPC_TIMEOUT, ErrorCode::TRANSFER_FAIL}) {
        for (bool batch : {false, true}) {
            ShmHelper shm;
            DummyClient client(shm);
            client.query_errors.assign(2, error);
            if (batch) {
                auto handles = client.batch_get_buffer({"a", "a"});
                assert(handles.size() == 2 && !handles[0] && !handles[1]);
            } else assert(!client.get_buffer("a"));
            assert(client.query_sends == 1 && client.acquire_sends == 0);
            assert(!client.remote_transfer_uncertain_ && !client.remote_quarantined_);
            assert(RpcDrainGuard::ScopedOperation(client.operations_).ok());
            assert(client.tearDownAll() == 0 && shm.frees == 1);
        }
    }
    for (size_t count : {0u, 1u, 3u}) {
        ShmHelper shm;
        DummyClient client(shm);
        client.query_response_count = count;
        auto handles = client.batch_get_buffer({"a", "b"});
        assert(handles.size() == 2 && !handles[0] && !handles[1]);
        assert(client.query_sends == 1 && client.acquire_sends == 0);
        assert(!client.remote_transfer_uncertain_ && !client.remote_quarantined_);
        assert(client.tearDownAll() == 0 && shm.frees == 1);
    }
    ShmHelper shm;
    DummyClient client(shm);
    assert(client.batch_get_buffer({}).empty());
    assert(client.query_sends == 0 && client.acquire_sends == 0 && client.sends == 0);
    assert(client.tearDownAll() == 0 && shm.frees == 1);
}
"""


class DummySafeCloseTest(unittest.TestCase):
    def test_actual_host_close_with_mock_control(self):
        compiler = (
            os.environ.get("CXX") or shutil.which("clang++") or shutil.which("g++")
        )
        if not compiler:
            self.skipTest("C++ compiler not installed")
        header = HEADER.read_text()
        guard = braced(header, header.index("class RpcDrainGuard")) + ";\n"
        source = CPP.read_text()
        close = braced(source, source.index("int DummyClient::tearDownAll()"))
        # Bound test time only; production keeps its actual 30-second budget.
        close = close.replace(
            "std::chrono::seconds(30)", "std::chrono::milliseconds(20)"
        )
        destructor = braced(source, source.index("DummyClient::~DummyClient()"))
        binding = BINDING.read_text()
        start = binding.index('"close",')
        body = braced(binding, binding.index("[](MooncakeStorePyWrapper &self)", start))
        wrapper = (
            "struct MooncakeStorePyWrapper { std::shared_ptr<DummyClient> store_; "
            "std::shared_ptr<int> real_client_; bool use_dummy_client_; };\n"
            "auto python_close = " + body + ";\n"
        )
        with tempfile.TemporaryDirectory(prefix="dummy-safe-close-") as directory:
            cpp = Path(directory) / "test.cpp"
            exe = Path(directory) / "test"
            cpp.write_text(
                PRELUDE + guard + MOCK + close + destructor + wrapper + CASES
            )
            subprocess.run(
                [
                    compiler,
                    "-std=c++20",
                    "-pthread",
                    "-Wall",
                    "-Wextra",
                    "-Werror",
                    "-fsanitize=address,undefined",
                    "-g",
                    str(cpp),
                    "-o",
                    str(exe),
                ],
                check=True,
            )
            subprocess.run([str(exe)], check=True, timeout=30)

    def test_production_invocation_paths_with_mock_transport(self):
        self._run_production_invocation_paths(RPC_CASES)

    def test_single_buffer_dispatches_index_hit_after_ordinary_miss(self):
        self._run_buffer_query_case("single_buffer_index_hit")

    def test_batch_buffers_dispatch_index_hits_after_ordinary_misses(self):
        self._run_buffer_query_case("batch_buffer_index_hits")

    def test_batch_buffers_preserve_mixed_index_results_and_duplicates(self):
        self._run_buffer_query_case("mixed_buffer_index_results")

    def test_buffer_query_failures_do_not_dispatch_or_quarantine(self):
        self._run_buffer_query_case("buffer_query_failures_do_not_dispatch")

    def _run_buffer_query_case(self, name):
        self._run_production_invocation_paths(
            BUFFER_QUERY_CASES
            + f'int main() {{ {name}(); std::cout << "{name} passed\\n"; }}'
        )

    def _run_production_invocation_paths(self, cases):
        compiler = (
            os.environ.get("CXX") or shutil.which("clang++") or shutil.which("g++")
        )
        if not compiler:
            self.skipTest("C++ compiler not installed")
        source = CPP.read_text()
        header = DUMMY_HEADER.read_text()
        guard_source = HEADER.read_text()
        guard = braced(guard_source, guard_source.index("class RpcDrainGuard")) + ";\n"
        definitions = []
        for name in [
            "can_invoke_when_disconnected",
            "mark_remote_transfer_uncertain",
            "transfer_result_uncertain",
            "invoke_rpc",
            "invoke_batch_rpc",
            "put",
            "register_key_prefixes",
            "remove",
            "isExist",
            "batchIsExist",
            "batch_query",
            "get_buffer",
            "batch_get_buffer",
            "tearDownAll",
        ]:
            prefix = "" if name == "can_invoke_when_disconnected" else "DummyClient::"
            match = re.search(prefix + name + r"\s*\(", source)
            self.assertIsNotNone(match, name)
            start = source.rfind("\n", 0, match.start()) + 1
            if name in {
                "can_invoke_when_disconnected",
                "transfer_result_uncertain",
                "invoke_rpc",
                "invoke_batch_rpc",
            }:
                start = source.rfind("template <", 0, match.start())
            definitions.append(braced(source, start))
        definitions.append(braced(source, source.index("DummyClient::~DummyClient()")))
        observed_start = header.rfind(
            "template <", 0, header.index("int invoke_observed_void_rpc(")
        )
        observed = braced(header, observed_start)
        observed = observed.replace(
            "int invoke_observed_void_rpc(",
            "int DummyClient::invoke_observed_void_rpc(",
        )
        mock_base = MOCK[: MOCK.index("class DummyClient")].replace(
            "struct RealClient { static void unmap_shm_internal() {} };", ""
        )
        mock_base = mock_base.replace(
            "struct Pool {};", "struct Pool { void* owner = nullptr; };"
        )
        mock_base = mock_base.replace(
            "std::shared_ptr<Pool> GetClientPool() { return std::make_shared<Pool>(); }",
            "void* owner = nullptr; bool unavailable = false; std::shared_ptr<Pool> GetClientPool() { "
            "if (unavailable) return nullptr; auto pool = std::make_shared<Pool>(); "
            "pool->owner = owner; return pool; }",
        )
        program = (
            PRELUDE
            + guard
            + mock_base
            + RPC_PRELUDE
            + braced(
                PYCLIENT_HEADER.read_text(),
                PYCLIENT_HEADER.read_text().index(
                    "inline bool key_prefix_registration_within_budget("
                ),
            )
            + RPC_CLIENT
            + observed
            + "\n".join(definitions)
            + cases
        )
        with tempfile.TemporaryDirectory(prefix="dummy-rpc-safety-") as directory:
            cpp, exe = Path(directory) / "test.cpp", Path(directory) / "test"
            cpp.write_text(program)
            subprocess.run(
                [
                    compiler,
                    "-std=c++20",
                    "-pthread",
                    "-Wall",
                    "-Wextra",
                    "-Werror",
                    "-fsanitize=address,undefined",
                    "-g",
                    str(cpp),
                    "-o",
                    str(exe),
                ],
                check=True,
            )
            subprocess.run([str(exe)], check=True, timeout=30)

    def test_prefix_registration_wrapper_and_base_default(self):
        compiler = (
            os.environ.get("CXX") or shutil.which("clang++") or shutil.which("g++")
        )
        if not compiler:
            self.skipTest("C++ compiler not installed")
        pyclient, binding, real = (
            PYCLIENT_HEADER.read_text(),
            BINDING.read_text(),
            REAL_HEADER.read_text(),
        )
        budget = braced(
            pyclient,
            pyclient.index("inline bool key_prefix_registration_within_budget("),
        )
        default = braced(
            pyclient, pyclient.index("    virtual int register_key_prefixes(")
        )
        method = braced(binding, binding.index("    int register_key_prefixes("))
        initialized = braced(binding, binding.index("    bool is_client_initialized()"))
        self.assertIn("&MooncakeStorePyWrapper::register_key_prefixes", binding)
        self.assertIn('py::arg("prefixes")', binding)
        self.assertLess(
            method.index("auto store = store_"), method.index("gil_scoped_release")
        )
        self.assertIn("return store->register_key_prefixes(prefixes);", method)
        for forbidden in ["setup_", "init_real_client", "reset(", "rebuild"]:
            self.assertNotIn(forbidden, method)
        self.assertRegex(
            real,
            r"int register_key_prefixes\(\s*const std::vector<std::string> &prefixes\) override;",
        )
        program = (
            PRELUDE
            + "#include <string>\n#include <functional>\n"
            + MOCK[: MOCK.index("struct Result")]
            + budget
            + "class PyClient { public: std::shared_ptr<int> client_; "
            + default
            + " virtual ~PyClient() = default; };\n"
            + r"""
namespace py {
bool gil_released = false;
struct gil_scoped_release {
    gil_scoped_release() { assert(!gil_released); gil_released = true; }
    ~gil_scoped_release() { gil_released = false; }
};
}
struct TestClient : PyClient {
    int calls = 0, status = 0;
    std::vector<std::string> received;
    std::function<void()> on_call;
    std::shared_ptr<int> destructions;
    explicit TestClient(std::shared_ptr<int> count) : destructions(count) {}
    int register_key_prefixes(const std::vector<std::string>& prefixes) override {
        assert(py::gil_released);
        ++calls;
        received = prefixes;
        if (on_call) on_call();
        return status;
    }
    ~TestClient() override { assert(!py::gil_released); ++*destructions; }
};
class MooncakeStorePyWrapper {
public:
    std::shared_ptr<PyClient> store_;
    bool use_dummy_client_ = false;
"""
            + initialized
            + method
            + r"""
};
int main() {
    PyClient old_fixture;
    assert(old_fixture.register_key_prefixes({"a/"}) == toInt(ErrorCode::NOT_SUPPORTED));
    auto destructions = std::make_shared<int>(0);
    auto client = std::make_shared<TestClient>(destructions);
    MooncakeStorePyWrapper wrapper;
    assert(wrapper.register_key_prefixes({"a/"}) == toInt(ErrorCode::INVALID_PARAMS));
    assert(!wrapper.store_ && !py::gil_released);
    wrapper.store_ = client;
    assert(wrapper.register_key_prefixes({"a/"}) == toInt(ErrorCode::INVALID_PARAMS));
    assert(client->calls == 0);
    wrapper.use_dummy_client_ = true;
    assert(wrapper.register_key_prefixes(std::vector<std::string>(4097, "x")) ==
           toInt(ErrorCode::INVALID_PARAMS));
    assert(wrapper.register_key_prefixes({std::string(1024 * 1024, 'x'), "y"}) ==
           toInt(ErrorCode::INVALID_PARAMS));
    assert(client->calls == 0 && !py::gil_released);
    std::vector<std::string> exact(4096, std::string(256, 'x'));
    assert(wrapper.register_key_prefixes(exact) == 0 && client->received == exact);
    for (int status : {0, 7, toInt(ErrorCode::NOT_SUPPORTED), toInt(ErrorCode::RPC_TIMEOUT)}) {
        client->status = status;
        assert(wrapper.register_key_prefixes({"a/"}) == status);
        assert(!py::gil_released);
    }
    wrapper.use_dummy_client_ = false;
    client->client_ = std::make_shared<int>(1);
    assert(wrapper.register_key_prefixes({"real/"}) == client->status);
    client->on_call = [&] { wrapper.store_.reset(); };
    client.reset(); // wrapper is the only owner before the GIL is released
    assert(wrapper.register_key_prefixes({"close/race/"}) == toInt(ErrorCode::RPC_TIMEOUT));
    assert(!wrapper.store_ && *destructions == 1 && !py::gil_released);
    assert(wrapper.register_key_prefixes({}) == toInt(ErrorCode::INVALID_PARAMS));
}
"""
        )
        with tempfile.TemporaryDirectory(prefix="dummy-prefix-wrapper-") as directory:
            cpp, exe = Path(directory) / "test.cpp", Path(directory) / "test"
            cpp.write_text(program)
            subprocess.run(
                [
                    compiler,
                    "-std=c++20",
                    "-pthread",
                    "-Wall",
                    "-Wextra",
                    "-Werror",
                    "-fsanitize=address,undefined",
                    "-g",
                    str(cpp),
                    "-o",
                    str(exe),
                ],
                check=True,
            )
            subprocess.run([str(exe)], check=True, timeout=30)

    def test_all_shm_rpc_call_sites_are_explicitly_marked(self):
        source, header = CPP.read_text(), DUMMY_HEADER.read_text()
        direct = {
            "batch_upsert_from_dummy_helper",
            "acquire_buffer_dummy",
            "batch_acquire_buffer_dummy",
            "get_into_range_shm_helper",
            "get_into_ranges_staged_shm_helper",
            "get_into_ranges_shm_helper",
            "batch_put_from_dummy_helper",
            "batch_get_into_dummy_helper",
            "batch_put_from_multi_buffers_dummy_helper",
            "batch_upsert_from_multi_buffers_dummy_helper",
            "batch_get_into_multi_buffers_dummy_helper",
        }
        observed = {
            "put_dummy_helper",
            "put_batch_dummy_helper",
            "put_parts_dummy_helper",
            "upsert_dummy_helper",
            "upsert_from_dummy_helper",
            "upsert_parts_dummy_helper",
            "upsert_batch_dummy_helper",
        }
        cuda_write = {
            "batch_put_from_cuda_ipc_dummy_helper",
            "batch_upsert_from_cuda_ipc_dummy_helper",
        }
        non_shm = {
            "register_key_prefixes",
            "service_ready_internal",
            "is_shm_mapped_internal",
            "ascend_ipc_shm_internal",
            "ascend_shm_internal",
            "allocate_buffer_dummy",
            "unregister_shm_buffer_internal",
            "remove_internal",
            "removeByRegex_internal",
            "removeAll_internal",
            "batchRemove_internal",
            "isExist_internal",
            "isExistWithOptions_internal",
            "batchIsExist_internal",
            "batchIsExistWithOptions_internal",
            "probeKey_internal",
            "batchProbeKey_internal",
            "getSize_internal",
            "acquire_hot_cache",
            "batch_acquire_hot_cache",
            "batch_get_query_results",
            "batch_get_replica_desc",
            "get_replica_desc",
            "create_copy_task",
            "create_move_task",
            "create_drain_job",
            "create_timed_drain_job",
            "query_drain_job",
            "cancel_drain_job",
            "list_drain_jobs",
            "list_tasks",
            "cancel_task",
            "query_task",
            "ping",
            "batch_get_into_cuda_ipc_dummy_helper",
        }
        calls = re.findall(
            r"(invoke_(?:batch_rpc|rpc|observed_void_rpc))\s*<\s*&RealClient::(\w+)(.*?)>\s*\(",
            source,
            re.DOTALL,
        )
        self.assertTrue(calls)
        seen = set()
        for helper, method, arguments in calls:
            seen.add(method)
            with self.subTest(method=method):
                if method in direct:
                    self.assertRegex(arguments, r",\s*true\s*$")
                elif method in observed:
                    self.assertEqual(helper, "invoke_observed_void_rpc")
                elif method in cuda_write:
                    self.assertRegex(arguments, r",\s*(?:true|false)\s*$")
                else:
                    # Closed-world classification: new methods require review.
                    # Metadata, allocation, hot-cache leases and CUDA-only reads
                    # do not initiate transfers through Dummy SHM.
                    self.assertIn(method, non_shm)
                    self.assertNotRegex(arguments, r",\s*true\s*$")
                    self.assertEqual(helper.startswith("invoke_observed"), False)
        self.assertEqual(direct | observed | cuda_write | non_shm, seen)
        self.assertIn("invoke_rpc<ServiceMethod, void, true>", header)
        for name in ["batch_put_from_cuda_ipc", "batch_upsert_from_cuda_ipc"]:
            body = braced(source, source.index("DummyClient::" + name + "("))
            self.assertIn("request.metadata.size != 0", body)
            self.assertRegex(body, r"uses_dummy_shm\s*\?\s*invoke_batch_rpc<")
        # Delegating API surfaces must still reach the explicitly marked path.
        delegates = {
            "put_from": "batch_put_from(",
            "put_from_with_metadata": "batch_put_from_multi_buffers(",
            "get_into_ranges_from_snapshot": "get_into_ranges(",
        }
        for name, target in delegates.items():
            body = braced(source, source.index("DummyClient::" + name + "("))
            self.assertIn(target, body)

    def test_handle_miss_is_only_definite_before_data_dispatch(self):
        source = CPP.read_text()
        for name, preflight, data_rpc in [
            ("get_buffer", "batch_query({key})", "&RealClient::acquire_buffer_dummy"),
            (
                "batch_get_buffer",
                "batch_query(miss_keys)",
                "&RealClient::batch_acquire_buffer_dummy",
            ),
        ]:
            body = braced(source, source.index("DummyClient::" + name + "("))
            self.assertLess(body.index(preflight), body.index(data_rpc))
            self.assertIn("ErrorCode::OBJECT_NOT_FOUND", body)
            self.assertIn("mark_remote_transfer_uncertain()", body)
        # Production receiver evidence: acquire's miss is not a no-DMA proof.
        real = (ROOT / "mooncake-store/src/real_client.cpp").read_text()
        acquire = braced(real, real.index("RealClient::acquire_buffer_dummy("))
        self.assertIn(
            "get_buffer_internal(key, context.client_buffer_allocator)", acquire
        )
        self.assertRegex(
            acquire,
            r"if \(!buffer_handle\)\s*\{\s*return tl::make_unexpected\(ErrorCode::OBJECT_NOT_FOUND\)",
        )
        read = braced(real, real.index("RealClient::get_buffer_internal("))
        self.assertIn("client_->Get(key, filtered_qr, slices)", read)
        self.assertRegex(
            read, r"if \(!get_result\)\s*\{[^}]*return nullptr;", re.DOTALL
        )

    def test_uncertainty_is_permanent_and_precedes_unmap_and_free(self):
        source = CPP.read_text()
        close = braced(source, source.index("int DummyClient::tearDownAll()"))
        check = close.index("if (remote_transfer_uncertain_.load())")
        self.assertLess(close.index("rpc_drain_.drain_for(timeout)"), check)
        for action in [
            "invoke_control_rpc<",
            "shm_helper_->free(",
            "munmap(",
            "::close(",
        ]:
            self.assertLess(check, close.index(action))
        self.assertNotRegex(
            source, r"remote_transfer_uncertain_\.(?:store|exchange)\(false"
        )
        mark = braced(
            source, source.index("void DummyClient::mark_remote_transfer_uncertain()")
        )
        self.assertIn("operations_.stop()", mark)
        self.assertIn("ping_running_.store(false)", mark)
        self.assertNotIn("rpc_drain_.stop()", mark)
        self.assertNotIn("buffer_leases_.stop()", mark)
        ranges = braced(source, source.index("DummyClient::get_into_ranges("))
        self.assertEqual(ranges.count("mark_remote_transfer_uncertain()"), 3)
        for condition in [
            "results.size() != prepared.size()",
            "results[i].size() != all_keys[i].size()",
            "results[i][j].size() != all_sizes[i][j].size()",
        ]:
            self.assertRegex(
                ranges,
                re.escape(condition) + r"\)\s*\{\s*mark_remote_transfer_uncertain\(\)",
            )
        ping = braced(source, source.index("void DummyClient::ping_thread_main()"))
        self.assertEqual(
            ping.count("while (ping_running_ && !remote_transfer_uncertain_.load())"), 2
        )
        for name in ["connect", "register_shm_via_ipc", "register_ascend_shm"]:
            body = braced(source, source.index("DummyClient::" + name + "("))
            self.assertRegex(
                body, r"\{\s*if \(remote_transfer_uncertain_\.load\(\)\) return"
            )

    def test_full_buffer_operations_are_guarded_before_preparation(self):
        source = CPP.read_text()
        names = [
            "register_key_prefixes",
            "setup_dummy",
            "register_buffer",
            "unregister_buffer",
            "alloc_from_mem_pool",
            "allocate_client_buffer",
            "get_buffer",
            "batch_get_buffer",
            "get_into",
            "get_into_ranges",
            "upsert_from",
            "batch_upsert_from",
            "batch_put_from",
            "batch_get_into",
            "batch_put_from_multi_buffers",
            "batch_get_into_multi_buffers",
            "batch_upsert_from_multi_buffers",
        ]
        for name in names:
            with self.subTest(name=name):
                match = re.search(r"\bDummyClient::" + name + r"\s*\(", source)
                self.assertIsNotNone(match)
                body = braced(source, match.start())
                admission = body.index("ScopedOperation operation(operations_)")
                self.assertIn("if (!operation.ok()", body)
                for preparation in [
                    "prepare_buffer(",
                    "prepare_multi_buffers(",
                    "copy_from_staging(",
                    "invoke_rpc<",
                    "invoke_batch_rpc<",
                ]:
                    if preparation in body:
                        self.assertLess(admission, body.index(preparation))

    def test_callbacks_do_not_capture_destroyed_client(self):
        source = CPP.read_text()
        callbacks = re.findall(r"auto release = (\[.*?\])\s*\(\)", source, re.DOTALL)
        self.assertEqual(len(callbacks), 5)
        for capture in callbacks:
            self.assertNotIn("this", capture)
            self.assertIn("lease", capture)
            self.assertIn("pool", capture)

    def test_registration_failure_does_not_free_ambiguous_mapping(self):
        source = CPP.read_text()
        body = braced(source, source.index("int DummyClient::setup_dummy("))
        self.assertNotIn("free(local_buffer_shm->base_addr)", body)
        registration = braced(
            source, source.index("int DummyClient::register_shm_via_ipc(")
        )
        self.assertEqual(registration.count("remote_quarantined_.store(true)"), 3)
        self.assertLess(
            registration.index("remote_mapping_possible_.store(true)"),
            registration.index("connection->sendFd("),
        )

    def test_control_path_is_independent_of_data_admission(self):
        source = CPP.read_text()
        body = braced(source, source.index("DummyClient::invoke_control_rpc("))
        for gate in ["operations_", "rpc_drain_", "connected_"]:
            self.assertNotIn(gate, body)
        self.assertIn("if (!pool)", body)
        self.assertIn("client.send_request<ServiceMethod>", body)

    def test_host_unregister_keeps_registration_on_failure(self):
        source = CPP.read_text()
        body = braced(source, source.index("int DummyClient::unregister_buffer("))
        host = body[body.index("// A missing active entry") :]
        self.assertIn("if (ret.has_value()) {", host)
        self.assertIn("shm->registered = false;", host)
        self.assertIn("remote_quarantined_.store(true)", host)
        self.assertNotIn("ErrorCode::INVALID_PARAMS", host)

    def test_capability_is_readonly_and_dummy_only(self):
        binding = BINDING.read_text()
        self.assertRegex(binding, r'\.def_prop_ro\(\s*"safe_close_supported"')
        start = binding.index('"safe_close_supported"')
        body = braced(
            binding, binding.index("[](const MooncakeStorePyWrapper &self)", start)
        )
        self.assertIn("self.use_dummy_client_ &&", body)
        self.assertIn("DummyClient::safe_close_supported", body)


if __name__ == "__main__":
    unittest.main()
