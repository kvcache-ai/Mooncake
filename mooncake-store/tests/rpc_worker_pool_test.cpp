#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <new>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "common/network.h"
#include "ha/leadership/leadership_lease.h"
#include "rpc_worker_pool.h"

namespace mooncake {
namespace {

using async_simple::coro::syncAwait;

struct ThrowingSerializeResult {
    int value = 0;
};

std::size_t sp_get_needed_size(const ThrowingSerializeResult& r) {
    return struct_pack::get_write_size(r.value);
}
template <typename Writer>
void sp_serialize_to(Writer&, const ThrowingSerializeResult&) {
    throw std::runtime_error("serialize probe");
}
template <typename Reader>
struct_pack::err_code sp_deserialize_to(Reader& reader,
                                        ThrowingSerializeResult& r) {
    return struct_pack::read(reader, r.value);
}

struct ThrowingBadAllocResult {
    int value = 0;
};

std::size_t sp_get_needed_size(const ThrowingBadAllocResult& r) {
    return struct_pack::get_write_size(r.value);
}
template <typename Writer>
void sp_serialize_to(Writer&, const ThrowingBadAllocResult&) {
    throw std::bad_alloc();
}
template <typename Reader>
struct_pack::err_code sp_deserialize_to(Reader& reader,
                                        ThrowingBadAllocResult& r) {
    return struct_pack::read(reader, r.value);
}

class TestService {
   public:
    std::string Echo(int number, std::string text) {
        echo_calls_.fetch_add(1, std::memory_order_relaxed);
        return text + ":" + std::to_string(number);
    }

    int Answer() { return 42; }

    // Holds its thread until Release is called.
    int Block() {
        blocked_.store(true);
        blocked_promise_.set_value();
        release_.wait();
        return 1;
    }

    int Ping() {
        ping_calls_.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }

    int Throws() { throw std::runtime_error("probe"); }

    int ThrowsUnknown() { throw 1; }

    int ThrowsRpcError() {
        throw coro_rpc::rpc_error{coro_rpc::errc::invalid_rpc_arguments,
                                  "custom"};
    }

    ThrowingSerializeResult FailSerialize() {
        fail_serialize_calls_.fetch_add(1, std::memory_order_relaxed);
        return ThrowingSerializeResult{1};
    }

    ThrowingSerializeResult FailSerializeInline() {
        fail_serialize_inline_calls_.fetch_add(1, std::memory_order_relaxed);
        return ThrowingSerializeResult{2};
    }

    ThrowingBadAllocResult FailSerializeBadAlloc() {
        fail_bad_alloc_calls_.fetch_add(1, std::memory_order_relaxed);
        return ThrowingBadAllocResult{3};
    }

    void VoidOp() { void_calls_.fetch_add(1, std::memory_order_relaxed); }

    bool blocked() const { return blocked_.load(); }
    int echo_calls() const { return echo_calls_.load(); }
    int ping_calls() const { return ping_calls_.load(); }
    int fail_serialize_calls() const { return fail_serialize_calls_.load(); }
    int fail_serialize_inline_calls() const {
        return fail_serialize_inline_calls_.load();
    }
    int fail_bad_alloc_calls() const { return fail_bad_alloc_calls_.load(); }
    int void_calls() const { return void_calls_.load(); }
    bool WaitUntilBlocked(std::chrono::seconds timeout) {
        return blocked_future_.wait_for(timeout) == std::future_status::ready;
    }
    void Release() {
        if (!released_.exchange(true)) {
            release_promise_.set_value();
        }
    }

   private:
    std::atomic<bool> blocked_{false};
    std::atomic<bool> released_{false};
    std::atomic<int> echo_calls_{0};
    std::atomic<int> ping_calls_{0};
    std::atomic<int> fail_serialize_calls_{0};
    std::atomic<int> fail_serialize_inline_calls_{0};
    std::atomic<int> fail_bad_alloc_calls_{0};
    std::atomic<int> void_calls_{0};
    std::promise<void> blocked_promise_;
    std::shared_future<void> blocked_future_ =
        blocked_promise_.get_future().share();
    std::promise<void> release_promise_;
    std::shared_future<void> release_ = release_promise_.get_future().share();
};

struct ScopedCleanup {
    std::function<void()> fn;
    ~ScopedCleanup() {
        if (fn) {
            fn();
        }
    }
};

class RpcWorkerPoolTest : public ::testing::Test {
   protected:
    void Start(coro_rpc::coro_rpc_server& server) {
        auto start_result = server.async_start();
        ASSERT_FALSE(start_result.hasResult());
    }

    void Connect(coro_rpc::coro_rpc_client& client) {
        auto ec = syncAwait(client.connect("127.0.0.1", std::to_string(port_)));
        ASSERT_FALSE(ec) << ec.message();
    }

    void SetUp() override {
        const auto ports = getFreeTcpPorts(1);
        ASSERT_EQ(ports.size(), 1u);
        port_ = ports.front();
    }

    int port_ = 0;
};

TEST_F(RpcWorkerPoolTest, ClientsCallPooledHandlersByMethodName) {
    TestService service;
    RpcWorkerPool pool(2);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Echo>(server, service);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));

    auto echo = syncAwait(client.call<&TestService::Echo>(7, "seven"));
    ASSERT_TRUE(echo.has_value()) << echo.error().msg;
    EXPECT_EQ(echo.value(), "seven:7");

    auto answer = syncAwait(client.call<&TestService::Answer>());
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);
}

// The master sizes the pool from a config value that is 0 when unset. A pool
// asked for 0 threads must still run its handlers instead of queueing them on
// a pool with no threads.
TEST_F(RpcWorkerPoolTest, ZeroThreadCountStillRunsHandlers) {
    TestService service;
    RpcWorkerPool pool(0);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));

    auto answer = syncAwait(
        client.call_for<&TestService::Answer>(std::chrono::seconds(5)));
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);
}

// With one io thread, both connections are read by the same thread. A
// pooled handler that never returns must still leave it free for the
// inline Ping of the other connection.
TEST_F(RpcWorkerPoolTest, BlockedPooledHandlerLeavesIoThreadFree) {
    TestService service;
    RpcWorkerPool pool(1);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    server.register_handler<&TestService::Ping>(&service);
    pool.Register<&TestService::Block>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client slow_client;
    ASSERT_NO_FATAL_FAILURE(Connect(slow_client));
    std::thread slow_caller([&] {
        auto blocked = syncAwait(slow_client.call<&TestService::Block>());
        EXPECT_TRUE(blocked.has_value()) << blocked.error().msg;
    });

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!service.blocked() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(service.blocked());

    coro_rpc::coro_rpc_client ping_client;
    Connect(ping_client);
    auto ping = syncAwait(
        ping_client.call_for<&TestService::Ping>(std::chrono::seconds(2)));
    EXPECT_TRUE(ping.has_value()) << ping.error().msg;

    service.Release();
    slow_caller.join();
}

TEST_F(RpcWorkerPoolTest, ExplicitRouteKeyDispatchesToAdapterMethod) {
    struct AdapterService {
        int CustomAnswer() { return 99; }
    };

    AdapterService adapter;
    RpcWorkerPool pool(1);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&AdapterService::CustomAnswer>(
        server, adapter, coro_rpc::func_id<&TestService::Answer>());
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));

    auto answer = syncAwait(
        client.call_for<&TestService::Answer>(std::chrono::seconds(5)));
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 99);
}

TEST(LeadershipLeaseTest, TracksDeadlineAndInvalidatesPermanently) {
    ha::LeadershipLease lease;
    const auto t0 = ha::LeadershipLease::Clock::now();
    EXPECT_FALSE(lease.ValidAt(t0));

    // Non-positive TTLs must not open the lease.
    lease.Confirm(t0, std::chrono::milliseconds(0));
    lease.Confirm(t0, std::chrono::milliseconds(-10));
    EXPECT_FALSE(lease.ValidAt(t0));

    lease.Confirm(t0, std::chrono::milliseconds(100));
    EXPECT_TRUE(lease.ValidAt(t0 + std::chrono::milliseconds(99)));
    EXPECT_FALSE(lease.ValidAt(t0 + std::chrono::milliseconds(100)));

    // An older confirmation must not shrink the deadline.
    lease.Confirm(t0 - std::chrono::milliseconds(50),
                  std::chrono::milliseconds(100));
    EXPECT_TRUE(lease.ValidAt(t0 + std::chrono::milliseconds(99)));

    // Observe with ttl_ms == 0 samples the monotonic clock, and a delayed
    // confirmation from before a simulated pause cannot reopen an expired
    // lease.
    ha::LeadershipLease delayed_lease;
    const int64_t started_ms =
        ha::LeadershipLease::Observe(&delayed_lease, 0, 0);
    EXPECT_GT(started_ms, 0);
    ha::LeadershipLease::Observe(&delayed_lease, started_ms - 5000, 1000);
    EXPECT_FALSE(delayed_lease.ValidAt(ha::LeadershipLease::Clock::now()));

    lease.Invalidate();
    EXPECT_FALSE(lease.Valid());
    lease.Confirm(ha::LeadershipLease::Clock::now(), std::chrono::seconds(60));
    EXPECT_FALSE(lease.Valid());
    ha::LeadershipLease::Observe(
        &lease, ha::LeadershipLease::Observe(&lease, 0, 0), 60000);
    EXPECT_FALSE(lease.Valid());
}

TEST_F(RpcWorkerPoolTest, FencedPooledAndInlineHandlersRejectWhenLeaseExpired) {
    TestService service;
    auto lease = std::make_shared<ha::LeadershipLease>();
    lease->Confirm(ha::LeadershipLease::Clock::now(), std::chrono::seconds(60));
    RpcWorkerPool pool(2, lease);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Echo>(server, service);
    pool.RegisterInline<&TestService::Ping>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));

    auto echo_ok = syncAwait(
        client.call_for<&TestService::Echo>(std::chrono::seconds(5), 3, "ok"));
    ASSERT_TRUE(echo_ok.has_value()) << echo_ok.error().msg;
    EXPECT_EQ(echo_ok.value(), "ok:3");
    auto ping_ok =
        syncAwait(client.call_for<&TestService::Ping>(std::chrono::seconds(5)));
    ASSERT_TRUE(ping_ok.has_value()) << ping_ok.error().msg;
    EXPECT_EQ(service.echo_calls(), 1);
    EXPECT_EQ(service.ping_calls(), 1);

    lease->Invalidate();

    auto echo_fenced = syncAwait(client.call_for<&TestService::Echo>(
        std::chrono::seconds(5), 4, "stale"));
    ASSERT_FALSE(echo_fenced.has_value());
    EXPECT_EQ(echo_fenced.error().code, coro_rpc::errc::operation_canceled);
    // coro_rpc closes the socket after an error response, so reconnect to check
    // the fenced inline handler directly.
    coro_rpc::coro_rpc_client ping_client;
    ASSERT_NO_FATAL_FAILURE(Connect(ping_client));
    auto ping_fenced = syncAwait(
        ping_client.call_for<&TestService::Ping>(std::chrono::seconds(5)));
    ASSERT_FALSE(ping_fenced.has_value());
    EXPECT_EQ(ping_fenced.error().code, coro_rpc::errc::operation_canceled);
    EXPECT_EQ(service.echo_calls(), 1);
    EXPECT_EQ(service.ping_calls(), 1);
}

TEST_F(RpcWorkerPoolTest,
       FencedQueuedAndInFlightHandlersRejectedAfterLeaseLoss) {
    TestService service;
    auto lease = std::make_shared<ha::LeadershipLease>();
    lease->Confirm(ha::LeadershipLease::Clock::now(), std::chrono::seconds(60));
    RpcWorkerPool pool(1, lease);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Block>(server, service);
    pool.Register<&TestService::Echo>(server, service);
    pool.RegisterInline<&TestService::Ping>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client block_client;
    ASSERT_NO_FATAL_FAILURE(Connect(block_client));
    std::promise<coro_rpc::err_code> block_err_promise;
    auto block_err_future = block_err_promise.get_future();
    std::thread block_caller([&] {
        auto res = syncAwait(block_client.call_for<&TestService::Block>(
            std::chrono::seconds(5)));
        block_err_promise.set_value(res.has_value()
                                        ? coro_rpc::err_code{coro_rpc::errc::ok}
                                        : res.error().code);
    });
    ScopedCleanup cleanup{[&] {
        service.Release();
        if (block_caller.joinable()) {
            block_caller.join();
        }
    }};

    ASSERT_TRUE(service.WaitUntilBlocked(std::chrono::seconds(5)));

    // Pipeline Echo followed by inline Ping on the same connection.
    // coro_connection handles requests on one socket in FIFO order, and
    // FencedHandler posts Echo before returning to the read loop, so the Ping
    // reply proves Echo is already queued behind Block on the sole worker.
    coro_rpc::coro_rpc_client echo_client;
    ASSERT_NO_FATAL_FAILURE(Connect(echo_client));
    auto run = [&]() -> async_simple::coro::Lazy<void> {
        auto echo_pending =
            co_await echo_client.send_request<&TestService::Echo>(1, "queued");
        auto ping = co_await echo_client.call_for<&TestService::Ping>(
            std::chrono::seconds(5));
        EXPECT_TRUE(ping.has_value()) << ping.error().msg;
        EXPECT_EQ(service.echo_calls(), 0);

        lease->Invalidate();
        service.Release();

        auto echo_res = co_await std::move(echo_pending);
        EXPECT_FALSE(echo_res.has_value());
        if (!echo_res.has_value()) {
            EXPECT_EQ(echo_res.error().code,
                      coro_rpc::errc::operation_canceled);
        }
    };
    syncAwait(run());

    ASSERT_EQ(block_err_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(block_err_future.get(), coro_rpc::errc::operation_canceled);
    EXPECT_EQ(service.echo_calls(), 0);
}

TEST_F(RpcWorkerPoolTest, ThrowingPooledHandlersReturnRpcErrorWithoutLease) {
    TestService service;
    RpcWorkerPool pool(2);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Throws>(server, service);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));
    auto err = syncAwait(
        client.call_for<&TestService::Throws>(std::chrono::seconds(5)));
    ASSERT_FALSE(err.has_value());
    EXPECT_EQ(err.error().code, coro_rpc::errc::rpc_throw_exception);
    EXPECT_EQ(err.error().msg, "probe");

    coro_rpc::coro_rpc_client next_client;
    ASSERT_NO_FATAL_FAILURE(Connect(next_client));
    auto answer = syncAwait(
        next_client.call_for<&TestService::Answer>(std::chrono::seconds(5)));
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);
}

TEST_F(RpcWorkerPoolTest, ThrowingPooledHandlersReturnRpcErrorWithValidLease) {
    TestService service;
    auto lease = std::make_shared<ha::LeadershipLease>();
    lease->Confirm(ha::LeadershipLease::Clock::now(), std::chrono::seconds(60));
    RpcWorkerPool pool(2, lease);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::Throws>(server, service);
    pool.Register<&TestService::ThrowsUnknown>(server, service);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    coro_rpc::coro_rpc_client client;
    ASSERT_NO_FATAL_FAILURE(Connect(client));
    auto err = syncAwait(
        client.call_for<&TestService::Throws>(std::chrono::seconds(5)));
    ASSERT_FALSE(err.has_value());
    EXPECT_EQ(err.error().code, coro_rpc::errc::rpc_throw_exception);
    EXPECT_EQ(err.error().msg, "probe");

    coro_rpc::coro_rpc_client unknown_client;
    ASSERT_NO_FATAL_FAILURE(Connect(unknown_client));
    auto unknown =
        syncAwait(unknown_client.call_for<&TestService::ThrowsUnknown>(
            std::chrono::seconds(5)));
    ASSERT_FALSE(unknown.has_value());
    EXPECT_EQ(unknown.error().code, coro_rpc::errc::rpc_throw_exception);
    EXPECT_EQ(unknown.error().msg, "unknown rpc function exception");

    coro_rpc::coro_rpc_client next_client;
    ASSERT_NO_FATAL_FAILURE(Connect(next_client));
    auto answer = syncAwait(
        next_client.call_for<&TestService::Answer>(std::chrono::seconds(5)));
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);
}

TEST_F(RpcWorkerPoolTest, LeasedSerializationExceptionsReturnRpcErrorPromptly) {
    TestService service;
    auto lease = std::make_shared<ha::LeadershipLease>();
    lease->Confirm(ha::LeadershipLease::Clock::now(), std::chrono::seconds(60));
    RpcWorkerPool pool(1, lease);
    coro_rpc::coro_rpc_server server(/*thread_num=*/1, port_, "127.0.0.1",
                                     std::chrono::seconds(0),
                                     /*tcp_no_delay=*/true);
    pool.Register<&TestService::FailSerialize>(server, service);
    pool.Register<&TestService::FailSerializeBadAlloc>(server, service);
    pool.RegisterInline<&TestService::FailSerializeInline>(server, service);
    pool.Register<&TestService::ThrowsRpcError>(server, service);
    pool.Register<&TestService::VoidOp>(server, service);
    pool.Register<&TestService::Answer>(server, service);
    ASSERT_NO_FATAL_FAILURE(Start(server));

    // Pooled StructPack serialization throw must not time out.
    coro_rpc::coro_rpc_client serialize_client;
    ASSERT_NO_FATAL_FAILURE(Connect(serialize_client));
    auto serialize_err =
        syncAwait(serialize_client.call_for<&TestService::FailSerialize>(
            std::chrono::seconds(2)));
    ASSERT_FALSE(serialize_err.has_value());
    EXPECT_EQ(serialize_err.error().code, coro_rpc::errc::rpc_throw_exception);
    EXPECT_EQ(serialize_err.error().msg, "serialize probe");

    // Pooled std::bad_alloc during reply encoding must return promptly.
    coro_rpc::coro_rpc_client oom_client;
    ASSERT_NO_FATAL_FAILURE(Connect(oom_client));
    auto oom_err =
        syncAwait(oom_client.call_for<&TestService::FailSerializeBadAlloc>(
            std::chrono::seconds(2)));
    ASSERT_FALSE(oom_err.has_value());
    EXPECT_EQ(oom_err.error().code, coro_rpc::errc::rpc_throw_exception);
    EXPECT_FALSE(oom_err.error().msg.empty());

    // Inline StructPack serialization throw must also return promptly.
    coro_rpc::coro_rpc_client inline_client;
    ASSERT_NO_FATAL_FAILURE(Connect(inline_client));
    auto inline_err =
        syncAwait(inline_client.call_for<&TestService::FailSerializeInline>(
            std::chrono::seconds(2)));
    ASSERT_FALSE(inline_err.has_value());
    EXPECT_EQ(inline_err.error().code, coro_rpc::errc::rpc_throw_exception);
    EXPECT_EQ(inline_err.error().msg, "serialize probe");

    // rpc_error preserves its code and message on leased pooled handlers.
    coro_rpc::coro_rpc_client rpc_err_client;
    ASSERT_NO_FATAL_FAILURE(Connect(rpc_err_client));
    auto rpc_err =
        syncAwait(rpc_err_client.call_for<&TestService::ThrowsRpcError>(
            std::chrono::seconds(2)));
    ASSERT_FALSE(rpc_err.has_value());
    EXPECT_EQ(rpc_err.error().code, coro_rpc::errc::invalid_rpc_arguments);
    EXPECT_EQ(rpc_err.error().msg, "custom");

    // Void handlers and subsequent normal calls remain healthy.
    coro_rpc::coro_rpc_client ok_client;
    ASSERT_NO_FATAL_FAILURE(Connect(ok_client));
    auto void_res = syncAwait(
        ok_client.call_for<&TestService::VoidOp>(std::chrono::seconds(2)));
    ASSERT_TRUE(void_res.has_value()) << void_res.error().msg;
    auto answer = syncAwait(
        ok_client.call_for<&TestService::Answer>(std::chrono::seconds(2)));
    ASSERT_TRUE(answer.has_value()) << answer.error().msg;
    EXPECT_EQ(answer.value(), 42);

    EXPECT_EQ(service.fail_serialize_calls(), 1);
    EXPECT_EQ(service.fail_bad_alloc_calls(), 1);
    EXPECT_EQ(service.fail_serialize_inline_calls(), 1);
    EXPECT_EQ(service.void_calls(), 1);
}

}  // namespace
}  // namespace mooncake
