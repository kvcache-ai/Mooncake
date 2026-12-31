#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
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

using namespace std::chrono_literals;
using enum coro_rpc::errc;
using enum std::future_status;
using struct_pack::err_code;
template <class F>
struct ScopeExit {
    F fn;
    ~ScopeExit() { fn(); }
};
template <bool Oom>
struct BadWire {
    friend size_t sp_get_needed_size(const BadWire&) { return 1; }
    friend void sp_serialize_to(auto&, const BadWire&) {
        if constexpr (Oom) throw std::bad_alloc();
        throw std::runtime_error("serialize probe");
    }
    friend err_code sp_deserialize_to(auto&, BadWire&) { return {}; }
};
class TestService {
   public:
    std::string Echo(int number, std::string text) {
        ++echo_calls;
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

    int Ping() { return 0; }

    bool blocked() const { return blocked_.load(); }
    void Release() { release_promise_.set_value(); }
    bool WaitUntilBlocked(auto t) { return entered_.wait_for(t) == ready; }
    std::atomic<int> echo_calls{0};

   private:
    std::atomic<bool> blocked_{false};
    std::promise<void> blocked_promise_;
    std::future<void> entered_ = blocked_promise_.get_future();
    std::promise<void> release_promise_;
    std::shared_future<void> release_ = release_promise_.get_future().share();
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

    static auto MakeValidLease() {
        auto lease = std::make_shared<ha::LeadershipLease>();
        lease->Confirm(ha::LeadershipLease::Clock::now(), 60s);
        return lease;
    }
    template <auto M, class... A>
    auto CallFresh(int port, A&&... args) {
        coro_rpc::coro_rpc_client c;
        auto ec = syncAwait(c.connect("127.0.0.1", std::to_string(port)));
        EXPECT_FALSE(ec) << ec.message();
        return syncAwait(c.call_for<M>(2s, std::forward<A>(args)...));
    }
    template <auto M>
    void ExpectRpcError(int p, auto ec, std::string_view msg, auto... args) {
        auto r = CallFresh<M>(p, args...);
        ASSERT_TRUE(!r && r.error().code == ec);
        auto& text = r.error().msg;
        EXPECT_TRUE(msg.empty() ? !text.empty() : text == msg);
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

struct Svc : TestService {
    std::atomic<int> ping_calls{0}, void_calls{0};
    int Ping() { return ping_calls++; }
    int Throws() { throw std::runtime_error("probe"); }
    int Int() { throw 1; }
    int Custom() { throw coro_rpc::rpc_error(invalid_rpc_arguments, "custom"); }
    BadWire<false> BadReply() { return {}; }
    BadWire<false> BadInline() { return {}; }
    BadWire<true> BadAlloc() { return {}; }
    void VoidOp() { ++void_calls; }
    std::once_flag released;
    void Release() { std::call_once(released, &TestService::Release, this); }
};
TEST(LeadershipLeaseTest, TracksDeadlineAndInvalidatesPermanently) {
    ha::LeadershipLease lease, delayed;
    const auto t0 = ha::LeadershipLease::Clock::now();
    EXPECT_FALSE(lease.ValidAt(t0));
    for (auto ttl : {0ms, -10ms}) lease.Confirm(t0, ttl);
    EXPECT_FALSE(lease.ValidAt(t0));
    lease.Confirm(t0, 100ms);
    EXPECT_TRUE(lease.ValidAt(t0 + 99ms) && !lease.ValidAt(t0 + 100ms));
    lease.Confirm(t0 - 50ms, 100ms);
    EXPECT_TRUE(lease.ValidAt(t0 + 99ms));
    const auto start = ha::LeadershipLease::Observe(&delayed, 0, 0);
    ha::LeadershipLease::Observe(&delayed, start - 5000, 1000);
    EXPECT_TRUE(start > 0 && !delayed.Valid());
    lease.Invalidate();
    EXPECT_FALSE(lease.ValidAt(t0));
    lease.Confirm(t0, 60s);
    EXPECT_FALSE(lease.Valid());
    ha::LeadershipLease::Observe(&lease, start, 60000);
    EXPECT_FALSE(lease.Valid());
}
TEST_F(RpcWorkerPoolTest,
       FencedQueuedInFlightAndImmediateHandlersRespectLease) {
    for (bool invalidate : {false, true}) {
        Svc svc;
        auto lease = MakeValidLease();
        RpcWorkerPool pool(1, lease);
        coro_rpc::coro_rpc_server server(1, /*port=*/0, "127.0.0.1");
        pool.Register<&Svc::Block>(server, svc);
        pool.Register<&Svc::Echo>(server, svc);
        pool.RegisterInline<&Svc::Ping>(server, svc);
        ASSERT_NO_FATAL_FAILURE(Start(server));
        port_ = server.port();
        coro_rpc::coro_rpc_client block_client;
        ASSERT_NO_FATAL_FAILURE(Connect(block_client));
        std::promise<coro_rpc::err_code> block_err;
        auto block_fut = block_err.get_future();
        std::thread block_caller([&] {
            auto r = syncAwait(block_client.call_for<&Svc::Block>(5s));
            block_err.set_value(r ? coro_rpc::err_code{} : r.error().code);
        });
        ScopeExit cleanup{[&] {
            svc.Release();
            server.stop();
            if (block_caller.joinable()) block_caller.join();
        }};
        ASSERT_TRUE(svc.WaitUntilBlocked(5s));
        // FIFO on one socket puts Echo behind Block before inline Ping replies.
        coro_rpc::coro_rpc_client io;
        ASSERT_NO_FATAL_FAILURE(Connect(io));
        syncAwait([&]() -> async_simple::coro::Lazy<void> {
            auto pending = co_await io.send_request<&Svc::Echo>(1, "queued");
            auto ping = co_await io.call_for<&Svc::Ping>(5s);
            EXPECT_TRUE(ping && !svc.echo_calls);
            if (invalidate) lease->Invalidate();
            svc.Release();
            auto echo = co_await std::move(pending);
            EXPECT_TRUE(invalidate
                            ? !echo && echo.error().code == operation_canceled
                            : echo && echo.value().result() == "queued:1");
        }());
        ASSERT_EQ(block_fut.wait_for(5s), ready);
        EXPECT_EQ(block_fut.get(), invalidate ? operation_canceled : ok);
        if (invalidate) {
            ExpectRpcError<&Svc::Echo>(port_, operation_canceled, "", 2, "x");
            ExpectRpcError<&Svc::Ping>(port_, operation_canceled, "");
        }
        EXPECT_TRUE(svc.echo_calls == !invalidate && svc.ping_calls == 1);
    }
}
TEST_F(RpcWorkerPoolTest, PooledAndInlineExceptionsAndSerializationContained) {
    for (bool leased : {false, true}) {
        Svc svc;
        RpcWorkerPool pool(leased ? 1 : 2, leased ? MakeValidLease() : nullptr);
        coro_rpc::coro_rpc_server server(1, 0, "127.0.0.1");
        pool.RegisterInline<&Svc::Ping>(server, svc);
        pool.RegisterInline<&Svc::BadInline>(server, svc);
        pool.Register<&Svc::Throws>(server, svc);
        pool.Register<&Svc::Answer>(server, svc);
        pool.Register<&Svc::Int>(server, svc);
        pool.Register<&Svc::BadReply>(server, svc);
        pool.Register<&Svc::BadAlloc>(server, svc);
        pool.Register<&Svc::Custom>(server, svc);
        if (leased) pool.Register<&Svc::VoidOp>(server, svc);
        ASSERT_NO_FATAL_FAILURE(Start(server));
        const int p = server.port();
        constexpr auto err = rpc_throw_exception;
        ExpectRpcError<&Svc::Throws>(p, err, "probe");
        EXPECT_EQ(CallFresh<&Svc::Ping>(p).value_or(-1), 0);
        if (leased) {
            ExpectRpcError<&Svc::Int>(p, err, "unknown rpc function exception");
            ExpectRpcError<&Svc::BadReply>(p, err, "serialize probe");
            ExpectRpcError<&Svc::BadAlloc>(p, err, "");
            ExpectRpcError<&Svc::BadInline>(p, err, "serialize probe");
            ExpectRpcError<&Svc::Custom>(p, invalid_rpc_arguments, "custom");
            EXPECT_TRUE(CallFresh<&Svc::VoidOp>(p) && svc.void_calls == 1);
        }
        EXPECT_EQ(CallFresh<&Svc::Answer>(p).value_or(-1), 42);
    }
}
}  // namespace
}  // namespace mooncake
