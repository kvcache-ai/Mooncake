// Tests for the client->master and store->store RPC timeout overrides.
//
// Covers:
//   1. The ErrorCode::RPC_TIMEOUT enum value and its toString() mapping.
//   2. End-to-end: MC_RPC_TIMEOUT_MS shortens the per-request deadline so that
//      an unresponsive master surfaces ErrorCode::RPC_TIMEOUT (not RPC_FAIL),
//      and it does so within the configured budget rather than the 30s default.
//   3. The offload requester honors the same timeout and error mapping.
//   4. MasterClient does not add its own retry delay around a failed leader
//      connection; the HA monitor owns that retry schedule.
//   5. HA and non-HA clients bound runtime heartbeats and readiness probes
//      while retaining the initial and foreground RPC retry policy.
//
// The end-to-end test points a MasterClient at a "black hole" TCP listener: a
// socket that accepts the connection (so connect() succeeds) but never sends a
// response. The first RPC issued by Connect() (ServiceReady) therefore blocks
// until the request timeout fires.

#include <gtest/gtest.h>
#include <glog/logging.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <thread>
#include <vector>
#include <optional>
#include <string>
#include <utility>

#include "client_service.h"
#include "master_client.h"
#include "master_rpc_contract.h"
#include "pyclient.h"
#include "test_server_helpers.h"
#include "types.h"
#include "version.h"

namespace mooncake {
namespace {

class RpcTimeoutEnvTest : public ::testing::Test {
   protected:
    void SetUp() override {
        for (int i = 0; i < 3; ++i) {
            if (const char* value = std::getenv(names_[i])) {
                original_[i] = value;
            }
        }
        // These integration tests use TCP regardless of the ambient protocol.
        for (const char* name : names_) {
            ASSERT_EQ(unsetenv(name), 0);
        }
    }

    void TearDown() override {
        for (int i = 0; i < 3; ++i) {
            if (original_[i].has_value()) {
                EXPECT_EQ(setenv(names_[i], original_[i]->c_str(), 1), 0);
            } else {
                EXPECT_EQ(unsetenv(names_[i]), 0);
            }
        }
    }

    static constexpr const char* names_[] = {
        "MC_RPC_TIMEOUT_MS", "MC_RPC_CONNECT_TIMEOUT_MS", "MC_RPC_PROTOCOL"};
    std::optional<std::string> original_[3];
};

// A TCP listener on 127.0.0.1 that accepts connections but never replies.
// The kernel completes the TCP handshake for backlogged connections, so a
// client's connect() succeeds; any subsequent request simply never gets a
// response, which is exactly what we need to exercise the request timeout.
class BlackHoleServer {
   public:
    BlackHoleServer() {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        EXPECT_GE(fd_, 0) << "failed to create socket";
        int opt = 1;
        ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
        addr.sin_port = 0;  // ephemeral port
        EXPECT_EQ(::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
                  0)
            << "bind failed";

        socklen_t len = sizeof(addr);
        EXPECT_EQ(::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len),
                  0);
        port_ = ntohs(addr.sin_port);

        // Backlog large enough that the kernel handshakes our single client.
        EXPECT_EQ(::listen(fd_, 16), 0) << "listen failed";
    }

    ~BlackHoleServer() {
        if (fd_ >= 0) {
            ::close(fd_);
        }
    }

    std::string address() const { return "127.0.0.1:" + std::to_string(port_); }

   private:
    int fd_ = -1;
    uint16_t port_ = 0;
};

tl::expected<std::string, ErrorCode> ServiceReady() {
    return GetMooncakeStoreVersion();
}

tl::expected<GetStorageConfigResponse, ErrorCode> GetStorageConfig() {
    return GetStorageConfigResponse{};
}

tl::expected<void, ErrorCode> MountLocalDiskSegment(const UUID&, bool,
                                                    const std::string&) {
    return {};
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(const UUID&,
                                                                size_t) {
    return std::vector<TaskAssignment>{};
}

// Accept the heartbeat on an established connection but withhold the reply.
void DropPing(coro_rpc::context<tl::expected<PingResponse, ErrorCode>>,
              const UUID&) {}

}  // namespace

// Change #1 and #2: the new error code exists with the documented value and a
// matching human-readable string.
TEST(RpcTimeoutTest, ErrorCodeValueAndString) {
    EXPECT_EQ(static_cast<int32_t>(ErrorCode::RPC_TIMEOUT), -901);
    EXPECT_EQ(toString(ErrorCode::RPC_TIMEOUT), "RPC_TIMEOUT");
    // Distinct from the generic RPC failure code.
    EXPECT_NE(ErrorCode::RPC_TIMEOUT, ErrorCode::RPC_FAIL);
}

// End-to-end: a small MC_RPC_TIMEOUT_MS must be honored by every RPC and turn
// an unanswered call into ErrorCode::RPC_TIMEOUT well before the 30s default.
TEST_F(RpcTimeoutEnvTest, RpcTimesOutAgainstUnresponsiveMaster) {
    constexpr int kTimeoutMs = 500;

    // The constructor reads MC_RPC_TIMEOUT_MS, so it must be set beforehand.
    ASSERT_EQ(::setenv("MC_RPC_TIMEOUT_MS", std::to_string(kTimeoutMs).c_str(),
                       /*overwrite=*/1),
              0);

    BlackHoleServer server;

    MasterClient client(generate_uuid());

    const auto start = std::chrono::steady_clock::now();
    ErrorCode rc = client.Connect(server.address());
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();

    // The unanswered ServiceReady RPC must be reported as a timeout, not as a
    // generic RPC failure.
    EXPECT_EQ(rc, ErrorCode::RPC_TIMEOUT)
        << "expected RPC_TIMEOUT, got " << toString(rc);

    // It must give up around the configured budget, proving the env override
    // took effect (the built-in default would be ~30s).
    EXPECT_GE(elapsed, kTimeoutMs - 100)
        << "returned too early to be the configured timeout";
    EXPECT_LT(elapsed, 5000) << "did not honor MC_RPC_TIMEOUT_MS (default 30s "
                                "timeout still active?)";
}

TEST_F(RpcTimeoutEnvTest, NonHaHeartbeatTimesOutBeforeForegroundDeadline) {
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "6000", 1), 0);
    coro_rpc::coro_rpc_server server(2, 0, "127.0.0.1");
    server.register_handler<ServiceReady>(
        coro_rpc::func_id<&MasterRpcContract::ServiceReady>());
    server.register_handler<GetStorageConfig>(
        coro_rpc::func_id<&MasterRpcContract::GetStorageConfig>());
    server.register_handler<MountLocalDiskSegment>(
        coro_rpc::func_id<&MasterRpcContract::MountLocalDiskSegment>());
    server.register_handler<FetchTasks>(
        coro_rpc::func_id<&MasterRpcContract::FetchTasks>());
    server.register_handler<DropPing>(
        coro_rpc::func_id<&MasterRpcContract::Ping>());
    server.async_start();
    ASSERT_FALSE(server.get_errc());

    auto client =
        Client::Create("127.0.0.1", "P2PHANDSHAKE", "rpc_only", std::nullopt,
                       "127.0.0.1:" + std::to_string(server.port()));
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE((*client)->is_ping_healthy());
    const auto start = std::chrono::steady_clock::now();
    ASSERT_TRUE((*client)->MountLocalDiskSegment(false).has_value());
    while ((*client)->is_ping_healthy() &&
           std::chrono::steady_clock::now() - start < std::chrono::seconds(4)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_FALSE((*client)->is_ping_healthy());
    EXPECT_GE(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(1500));
}

TEST_F(RpcTimeoutEnvTest, RuntimeReadinessProbeTimesOutAfterConnecting) {
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "6000", 1), 0);
    BlackHoleServer server;
    MasterClient client(generate_uuid());
    client.EnableHaConnectionPolicy();

    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(client.Connect(server.address()), ErrorCode::RPC_TIMEOUT);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(4));
}

// #3909: tearing a client down while timeout-backed requests are in flight
// used to release the pool under suspended coroutines (intermittent segfault).
// The destructor now drains first; this loop used to crash within a few rounds
// when the race lost, and must run clean with the guard.
TEST_F(RpcTimeoutEnvTest, TeardownDrainsInFlightTimeoutRequests) {
    // Long request timeout so teardown lands squarely inside the call window.
    ASSERT_EQ(::setenv("MC_RPC_TIMEOUT_MS", "3000", /*overwrite=*/1), 0);
    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "100", /*overwrite=*/1), 0);

    BlackHoleServer server;

    for (int round = 0; round < 10; ++round) {
        auto client = std::make_unique<MasterClient>(generate_uuid());
        // ServiceReady inside Connect times out against the black hole; the
        // pool exists by then either way.
        (void)client->Connect(server.address());

        // Each worker issues exactly one ExistKey and never touches the
        // client again, which is the owner's actual shape: a torn-down client
        // is never invoked after teardown. `entered` plus the 500ms sleep put
        // every call squarely inside its 3s timeout window at reset time.
        std::atomic<int> entered{0};
        std::vector<std::thread> workers;
        for (int i = 0; i < 16; ++i) {
            workers.emplace_back([&] {
                entered.fetch_add(1);
                (void)client->ExistKey("never-there");
            });
        }
        while (entered.load() < 16) {
            std::this_thread::yield();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        client.reset();  // teardown with 16 requests suspended mid-flight
        for (auto& w : workers) {
            w.join();
        }
    }
}

// During failover the heartbeat can still be connecting to the deleted
// leader's pod IP. It must return promptly so the HA loop can use the newly
// published view instead of spending the default retry budget on a stale
// peer. Bind an ephemeral loopback port without listening on it so connection
// attempts are rejected deterministically while the port remains reserved by
// this test.
TEST(RpcTimeoutTest, HaControlPolicyPreservesForegroundRetryPolicy) {
    int probe_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(probe_fd, 0) << "failed to create probe socket";

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
    addr.sin_port = 0;
    ASSERT_EQ(
        ::bind(probe_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0)
        << "failed to reserve loopback port";

    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(probe_fd, reinterpret_cast<sockaddr*>(&addr), &len),
              0);
    const auto port = ntohs(addr.sin_port);
    ASSERT_GT(port, 0);

    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "100", 1), 0);

    MasterClient client(generate_uuid());

    // Initialization keeps the normal retry policy. With an immediately
    // refused endpoint, its three one-second retry waits are observable.
    const auto initial_start = std::chrono::steady_clock::now();
    const auto initial_rc = client.Connect("127.0.0.1:" + std::to_string(port));
    const auto initial_elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - initial_start)
            .count();

    // HA runtime uses a separate fast-fail pool for leader readiness probes.
    client.EnableHaConnectionPolicy();
    const auto start = std::chrono::steady_clock::now();
    const auto rc = client.Connect("127.0.0.1:" + std::to_string(port));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();

    // A foreground request still uses the original resilient pool even after
    // the HA control policy has been enabled.
    const auto foreground_start = std::chrono::steady_clock::now();
    const auto foreground_rc = client.GetStorageConfig();
    const auto foreground_elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - foreground_start)
            .count();

    ::unsetenv("MC_RPC_CONNECT_TIMEOUT_MS");
    EXPECT_EQ(::close(probe_fd), 0);

    EXPECT_EQ(initial_rc, ErrorCode::RPC_FAIL);
    EXPECT_GE(initial_elapsed, 2500)
        << "initial connection unexpectedly lost its retry resilience";
    EXPECT_EQ(rc, ErrorCode::RPC_FAIL);
    EXPECT_LT(elapsed, 750)
        << "HA readiness probe retried a failed leader internally for "
        << elapsed << "ms";
    ASSERT_FALSE(foreground_rc.has_value());
    EXPECT_EQ(foreground_rc.error(), ErrorCode::RPC_FAIL);
    EXPECT_GE(foreground_elapsed, 2500)
        << "foreground RPC unexpectedly inherited the HA fast-fail policy";
}

TEST(RpcTimeoutTest, FailedCandidateProbeDoesNotRetargetHeartbeat) {
    testing::InProcMaster confirmed_leader;
    ASSERT_TRUE(confirmed_leader.Start(InProcMasterConfigBuilder().build()));

    int probe_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(probe_fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
    addr.sin_port = 0;
    ASSERT_EQ(
        ::bind(probe_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(probe_fd, reinterpret_cast<sockaddr*>(&addr), &len),
              0);
    const std::string candidate_address =
        "127.0.0.1:" + std::to_string(ntohs(addr.sin_port));

    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "100", 1), 0);
    MasterClient client(generate_uuid());
    ASSERT_EQ(ErrorCode::OK, client.Connect(confirmed_leader.master_address()));
    client.EnableHaConnectionPolicy();

    EXPECT_EQ(ErrorCode::RPC_FAIL, client.Connect(candidate_address));
    auto heartbeat = client.Ping();

    ::unsetenv("MC_RPC_CONNECT_TIMEOUT_MS");
    EXPECT_EQ(::close(probe_fd), 0);
    ASSERT_TRUE(heartbeat.has_value());
}

// The offload data path (store->store) builds its own client pool, separate
// from the master pool, and used to ignore these variables entirely: its
// connect timeout stayed at the built-in 30s, so a read that picked a peer
// which had gone away blocked for connect_retry_count * 30s plus the waits
// between retries with no way to configure it down. Both pools now go through
// one helper, so cover the helper itself: an unset variable must leave the
// built-in default alone, and a set one must be applied.
TEST_F(RpcTimeoutEnvTest, TimeoutEnvOverridesAreOptIn) {
    struct StubClientConfig {
        std::chrono::milliseconds request_timeout_duration{
            std::chrono::seconds(30)};
        std::chrono::milliseconds connect_timeout_duration{
            std::chrono::seconds(30)};
    };

    ::unsetenv("MC_RPC_TIMEOUT_MS");
    ::unsetenv("MC_RPC_CONNECT_TIMEOUT_MS");

    auto foreground = detail::MakeMasterRpcClientPoolConfig();
    EXPECT_EQ(foreground.connect_retry_count, 3u);
    EXPECT_EQ(foreground.reconnect_wait_time, std::chrono::milliseconds(1000));
    EXPECT_EQ(foreground.client_config.connect_timeout_duration,
              std::chrono::seconds(30));

    auto control =
        detail::MakeMasterRpcClientPoolConfig(/*runtime_control=*/true);
    EXPECT_EQ(control.connect_retry_count, 0u);
    EXPECT_EQ(control.reconnect_wait_time, std::chrono::milliseconds(0));
    EXPECT_EQ(control.client_config.connect_timeout_duration,
              std::chrono::seconds(1));
    EXPECT_EQ(control.client_config.request_timeout_duration,
              std::chrono::seconds(2));

    StubClientConfig defaults;
    detail::ApplyRpcTimeoutOverrides(defaults,
                                     RpcTimeoutConfig::FromEnvironment());
    EXPECT_EQ(defaults.request_timeout_duration, std::chrono::seconds(30));
    EXPECT_EQ(defaults.connect_timeout_duration, std::chrono::seconds(30));
    const auto original_master_config = detail::MakeMasterRpcClientPoolConfig();

    ASSERT_EQ(::setenv("MC_RPC_TIMEOUT_MS", "1500", /*overwrite=*/1), 0);
    ASSERT_EQ(::setenv("MC_RPC_CONNECT_TIMEOUT_MS", "1500", /*overwrite=*/1),
              0);

    StubClientConfig overridden;
    detail::ApplyRpcTimeoutOverrides(overridden,
                                     RpcTimeoutConfig::FromEnvironment());
    EXPECT_EQ(overridden.request_timeout_duration,
              std::chrono::milliseconds(1500));
    EXPECT_EQ(overridden.connect_timeout_duration,
              std::chrono::milliseconds(1500));

    // The master pool is built from the same helper, so it sees them too.
    auto master_config =
        detail::MakeMasterRpcClientPoolConfig(/*runtime_control=*/true);
    EXPECT_EQ(master_config.client_config.request_timeout_duration,
              std::chrono::milliseconds(1500));
    EXPECT_EQ(master_config.connect_retry_count, 0u);
    EXPECT_EQ(master_config.reconnect_wait_time, std::chrono::milliseconds(0));
    EXPECT_EQ(master_config.client_config.connect_timeout_duration,
              std::chrono::milliseconds(1500));
    EXPECT_EQ(original_master_config.client_config.request_timeout_duration,
              std::chrono::seconds(30));
    EXPECT_EQ(original_master_config.client_config.connect_timeout_duration,
              std::chrono::seconds(30));
}

TEST_F(RpcTimeoutEnvTest, RuntimeControlCapsOnlyLongTimeouts) {
    for (const auto& [timeout_ms, control_ms] :
         {std::pair{-1, -1}, {0, 0}, {500, 500}, {6000, 2000}}) {
        SCOPED_TRACE(timeout_ms);
        ASSERT_EQ(
            setenv("MC_RPC_TIMEOUT_MS", std::to_string(timeout_ms).c_str(), 1),
            0);
        auto foreground = detail::MakeMasterRpcClientPoolConfig();
        auto control =
            detail::MakeMasterRpcClientPoolConfig(/*runtime_control=*/true);
        EXPECT_EQ(foreground.client_config.request_timeout_duration,
                  std::chrono::milliseconds(timeout_ms));
        EXPECT_EQ(control.client_config.request_timeout_duration,
                  std::chrono::milliseconds(control_ms));
    }
}

TEST_F(RpcTimeoutEnvTest, OverridesPreserveCallerPolicyAndUseResolvedValues) {
    struct StubClientConfig {
        std::chrono::milliseconds request_timeout_duration{7000};
        std::chrono::milliseconds connect_timeout_duration{1000};
    };
    StubClientConfig defaults;
    detail::ApplyRpcTimeoutOverrides(defaults,
                                     RpcTimeoutConfig::FromEnvironment());
    EXPECT_EQ(defaults.request_timeout_duration,
              std::chrono::milliseconds(7000));
    EXPECT_EQ(defaults.connect_timeout_duration,
              std::chrono::milliseconds(1000));

    // The helper must apply this snapshot, not re-read the environment.
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "9999", 1), 0);
    ASSERT_EQ(setenv("MC_RPC_CONNECT_TIMEOUT_MS", "9999", 1), 0);
    for (const int timeout_ms : {0, -1, 1500}) {
        SCOPED_TRACE(timeout_ms);
        RpcTimeoutConfig config;
        config.request_timeout = std::chrono::milliseconds(timeout_ms);
        StubClientConfig request_only;
        detail::ApplyRpcTimeoutOverrides(request_only, config);
        EXPECT_EQ(request_only.request_timeout_duration,
                  std::chrono::milliseconds(timeout_ms));
        EXPECT_EQ(request_only.connect_timeout_duration,
                  std::chrono::milliseconds(1000));

        config.request_timeout.reset();
        config.connect_timeout = std::chrono::milliseconds(timeout_ms);
        StubClientConfig connect_only;
        detail::ApplyRpcTimeoutOverrides(connect_only, config);
        EXPECT_EQ(connect_only.request_timeout_duration,
                  std::chrono::milliseconds(7000));
        EXPECT_EQ(connect_only.connect_timeout_duration,
                  std::chrono::milliseconds(timeout_ms));
    }
}

TEST_F(RpcTimeoutEnvTest, RpcTimesOutAgainstUnresponsiveOffloadPeer) {
    constexpr int kTimeoutMs = 500;
    ASSERT_EQ(setenv("MC_RPC_TIMEOUT_MS", "500", 1), 0);
    BlackHoleServer server;
    ClientRequester requester;

    const auto start = std::chrono::steady_clock::now();
    const auto result =
        requester.batch_get_offload_object(server.address(), {"key"}, {1});
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_GE(elapsed, kTimeoutMs - 100);
    EXPECT_LT(elapsed, 5000);
}

}  // namespace mooncake
