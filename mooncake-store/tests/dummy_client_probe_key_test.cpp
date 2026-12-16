// dummy_client_probe_key_test.cpp
// Verifies DummyClient::probeKey / batchProbeKey over the DummyClient ->
// RealClient RPC boundary: argument/result serialization, the int
// conversion in DummyClient, and the round trip down to the master.
//
// The handler list below is local to this test, mirroring
// dummy_client_get_buffer_test.cpp. The production list lives in
// RegisterClientRpcService() in real_client_main.cpp, which tests cannot
// link against, so this test cannot catch a handler that is missing
// there.

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "dummy_client.h"
#include "real_client.h"
#include "test_server_helpers.h"

DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");
DEFINE_string(device_name, "", "Device name to use, valid if protocol=rdma");

namespace mooncake {

class RealClientHeartbeatTestPeer {
   public:
    static void SetDummyHostname(RealClient &client, std::string hostname) {
        std::lock_guard<std::mutex> lock(client.dummy_heartbeat_mutex_);
        client.dummy_hostname_ = std::move(hostname);
    }
};

namespace testing {

// Handlers this test needs. Kept minimal on purpose: setup/teardown plus
// the two probe RPCs under test.
static void RegisterRpcHandlers(coro_rpc::coro_rpc_server &server,
                                RealClient &rc,
                                bool register_get_hostname = true) {
    server.register_handler<&RealClient::service_ready_internal>(&rc);
    if (register_get_hostname) {
        server.register_handler<&RealClient::get_hostname_internal>(&rc);
    }
    server.register_handler<&RealClient::ping>(&rc);
    server.register_handler<&RealClient::map_shm_internal>(&rc);
    server.register_handler<&RealClient::unmap_shm_internal>(&rc);
    server.register_handler<&RealClient::unregister_shm_buffer_internal>(&rc);
    server.register_handler<&RealClient::put_dummy_helper>(&rc);
    server.register_handler<&RealClient::probeKey_internal>(&rc);
    server.register_handler<&RealClient::batchProbeKey_internal>(&rc);
    server.register_handler<&RealClient::create_drain_job>(&rc);
    server.register_handler<&RealClient::create_timed_drain_job>(&rc);
    server.register_handler<&RealClient::query_drain_job>(&rc);
    server.register_handler<&RealClient::cancel_drain_job>(&rc);
}

static constexpr size_t kMB = 1024ULL * 1024;
static constexpr size_t kSegmentSize = 128 * kMB;
static constexpr size_t kLocalBufSize = 64 * kMB;
static constexpr size_t kPoolSize = 64 * kMB;

class DummyClientProbeKeyTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("DummyClientProbeKeyTest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void SetUp() override {
        if (getenv("PROTOCOL")) FLAGS_protocol = getenv("PROTOCOL");
        if (getenv("DEVICE_NAME")) FLAGS_device_name = getenv("DEVICE_NAME");
    }

    void TearDown() override {
        // Mute ylt/coro_rpc "operation canceled" noise during shutdown
        easylog::set_min_severity(easylog::Severity::FATAL);
        if (dummy_client_) dummy_client_->tearDownAll();
        if (rpc_server_) rpc_server_->stop();
        if (real_client_) real_client_->tearDownAll();
        master_.Stop();
        easylog::set_min_severity(easylog::Severity::WARN);
    }

    // Bring up master + RealClient + RPC server + DummyClient.
    bool SetupStack(const std::string &real_hostname = "localhost:17819",
                    bool register_get_hostname = true,
                    size_t dummy_pool_size = kPoolSize,
                    size_t dummy_local_buf_size = kLocalBufSize) {
        if (!master_.Start(InProcMasterConfigBuilder().build())) return false;

        real_client_ = RealClient::create();
        const std::string rdma_devices =
            (FLAGS_protocol == "rdma") ? FLAGS_device_name : "";
        ipc_path_ = "@probe_key_test_" + std::to_string(getpid()) + ".sock";
        if (real_client_->setup_real(
                real_hostname, "P2PHANDSHAKE", kSegmentSize, kLocalBufSize,
                FLAGS_protocol, rdma_devices, master_.master_address(), nullptr,
                ipc_path_) != 0) {
            return false;
        }

        rpc_port_ = getFreeTcpPort();
        rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            /*thread_num=*/2, /*port=*/rpc_port_, /*address=*/"127.0.0.1",
            std::chrono::seconds(0), /*tcp_no_delay=*/true);
        RegisterRpcHandlers(*rpc_server_, *real_client_, register_get_hostname);
        auto ec = rpc_server_->async_start();
        if (ec.hasResult()) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        dummy_client_ = std::make_shared<DummyClient>();
        const std::string rpc_addr = "127.0.0.1:" + std::to_string(rpc_port_);
        return dummy_client_->setup_dummy(dummy_pool_size, dummy_local_buf_size,
                                          rpc_addr, ipc_path_) == 0;
    }

    void PutData(const std::string &key, const std::string &data) {
        std::span<const char> span(data.data(), data.size());
        ReplicateConfig config;
        config.replica_num = 1;
        ASSERT_EQ(real_client_->put(key, span, config), 0);
    }

    mooncake::testing::InProcMaster master_;
    std::shared_ptr<RealClient> real_client_;
    std::shared_ptr<DummyClient> dummy_client_;
    std::unique_ptr<coro_rpc::coro_rpc_server> rpc_server_;
    int rpc_port_ = 0;
    std::string ipc_path_;
};

TEST_F(DummyClientProbeKeyTest, ProbeKeyOverRpcReportsExistence) {
    ASSERT_TRUE(SetupStack()) << "Failed to bring up real+dummy stack";

    const std::string key = "probe_rpc_key";
    PutData(key, std::string(1024, 'p'));

    // 1 means the object existed at the time of the call. A negative result
    // here means the handler was never registered.
    EXPECT_EQ(dummy_client_->probeKey(key), 1)
        << "probeKey should report an existing key as 1 over the RPC path";

    EXPECT_EQ(dummy_client_->probeKey("probe_rpc_missing_key"), 0)
        << "probeKey should report a missing key as 0, not an error";
}

TEST_F(DummyClientProbeKeyTest, TimedDrainJobOverRpcCanBeRetried) {
    ASSERT_TRUE(SetupStack()) << "Failed to bring up real+dummy stack";
    PutData("timed_drain_dummy_key", std::string(1024, 'd'));
    CreateDrainJobRequest request;
    request.segments = {real_client_->get_hostname()};
    auto job_id = dummy_client_->create_timed_drain_job(request, 250);
    ASSERT_TRUE(job_id);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool timed_out = false;
    while (std::chrono::steady_clock::now() < deadline) {
        auto job = dummy_client_->query_drain_job(*job_id);
        ASSERT_TRUE(job);
        if (job->status == JobStatus::TIMED_OUT) {
            timed_out = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(timed_out);
    auto retry = dummy_client_->create_drain_job(request);
    ASSERT_TRUE(retry);
    EXPECT_NE(*retry, *job_id);
    ASSERT_TRUE(dummy_client_->cancel_drain_job(*retry));
}

TEST_F(DummyClientProbeKeyTest, BatchProbeKeyOverRpcReportsExistence) {
    ASSERT_TRUE(SetupStack()) << "Failed to bring up real+dummy stack";

    const std::string key_a = "batch_probe_rpc_key_a";
    const std::string key_b = "batch_probe_rpc_key_b";
    PutData(key_a, std::string(1024, 'a'));
    PutData(key_b, std::string(1024, 'b'));

    const std::vector<std::string> keys = {key_a, "batch_probe_rpc_missing",
                                           key_b};
    auto results = dummy_client_->batchProbeKey(keys);
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_EQ(results[0], 1) << key_a << " should exist";
    EXPECT_EQ(results[1], 0) << "missing key should be 0, not an error";
    EXPECT_EQ(results[2], 1) << key_b << " should exist";
}

TEST_F(DummyClientProbeKeyTest, LastHitOnlyPolicySurvivesBothRpcBoundaries) {
    ASSERT_TRUE(SetupStack());
    for (const auto &key : {"a", "b", "c"}) PutData(key, "state");
    const GrantLeasePolicy policy{ProbeLeaseMode::LastHitOnly, 2};
    EXPECT_EQ(dummy_client_->batchProbeKey({"a", "b", "c", "missing"}, policy),
              (std::vector<int>{1, 1, 1, 0}));
    EXPECT_EQ(dummy_client_->batchProbeKey({"a", "missing", "b", "c"}, policy),
              (std::vector<int>{1, 0, 1, 1}));
    EXPECT_EQ(real_client_->batchProbeKey({"a", "b", "b", "c"}, policy),
              (std::vector<int>{1, 1, 1, 1}));
    EXPECT_EQ(dummy_client_->batchProbeKey({"a", "b", "c"}),
              (std::vector<int>{1, 1, 1}));
    EXPECT_TRUE(dummy_client_->batchProbeKey({}, policy).empty());
    const auto invalid = dummy_client_->batchProbeKey(
        {"a", "b"}, {ProbeLeaseMode::LastHitOnly, 0});
    ASSERT_EQ(invalid.size(), 2u);
    for (int value : invalid) EXPECT_LT(value, 0);
}

TEST_F(DummyClientProbeKeyTest,
       GetHostnameReturnsBackingRealClientHostnameAndSupportsPreferredSegment) {
    DummyClient uninitialized;
    EXPECT_TRUE(uninitialized.get_hostname().empty());

    const std::string host1 = "localhost:" + std::to_string(getFreeTcpPort());
    ASSERT_TRUE(SetupStack(host1));

    const std::string hostname = dummy_client_->get_hostname();
    EXPECT_FALSE(hostname.empty());
    EXPECT_EQ(hostname, real_client_->get_hostname());

    // Mount a second segment so placement without preferred_segment could pick
    // either segment; verify preferred_segment=dummy_client_->get_hostname()
    // pins all writes onto the backing RealClient's segment.
    auto other_client = RealClient::create();
    const std::string rdma_devices =
        (FLAGS_protocol == "rdma") ? FLAGS_device_name : "";
    const std::string host2 = "localhost:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(
        other_client->setup_real(host2, "P2PHANDSHAKE", kSegmentSize,
                                 kLocalBufSize, FLAGS_protocol, rdma_devices,
                                 master_.master_address(), nullptr, ""),
        0);

    const std::string payload(1024, 'h');
    const auto span = std::span<const char>(payload.data(), payload.size());

    // Establish each segment's P2P transport endpoint via direct
    // preferred_segment puts on the two RealClients (under P2PHANDSHAKE, the
    // logical segment name differs from the ephemeral TE RPC endpoint).
    ReplicateConfig ref_real_cfg;
    ref_real_cfg.replica_num = 1;
    ref_real_cfg.preferred_segment = real_client_->get_hostname();
    ASSERT_EQ(real_client_->put("dummy_preferred_ref_real", span, ref_real_cfg),
              0);

    ReplicateConfig ref_other_cfg;
    ref_other_cfg.replica_num = 1;
    ref_other_cfg.preferred_segment = other_client->get_hostname();
    ASSERT_EQ(
        other_client->put("dummy_preferred_ref_other", span, ref_other_cfg), 0);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = hostname;
    std::vector<std::string> keys = {"dummy_preferred_ref_real",
                                     "dummy_preferred_ref_other"};
    for (int i = 0; i < 5; ++i) {
        std::string key = "dummy_preferred_seg_" + std::to_string(i);
        ASSERT_EQ(dummy_client_->put(key, span, config), 0);
        keys.push_back(std::move(key));
    }

    auto desc_map = real_client_->batch_get_replica_desc(keys);
    ASSERT_EQ(desc_map.size(), keys.size());
    const std::string expected_real_ep =
        desc_map.at("dummy_preferred_ref_real")[0]
            .get_memory_descriptor()
            .buffer_descriptor.transport_endpoint_;
    const std::string other_ep = desc_map.at("dummy_preferred_ref_other")[0]
                                     .get_memory_descriptor()
                                     .buffer_descriptor.transport_endpoint_;
    ASSERT_NE(expected_real_ep, other_ep);

    for (int i = 0; i < 5; ++i) {
        const auto &replicas =
            desc_map.at("dummy_preferred_seg_" + std::to_string(i));
        ASSERT_EQ(replicas.size(), 1u);
        ASSERT_TRUE(replicas[0].is_memory_replica());
        EXPECT_EQ(replicas[0]
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  expected_real_ep);
    }

    other_client->tearDownAll();
    ASSERT_EQ(dummy_client_->tearDownAll(), 0);
    EXPECT_TRUE(dummy_client_->get_hostname().empty());
}

TEST_F(DummyClientProbeKeyTest, GetHostnameFallsBackToEmptyOnLegacyServer) {
    ASSERT_TRUE(SetupStack("localhost:" + std::to_string(getFreeTcpPort()),
                           /*register_get_hostname=*/false));
    EXPECT_TRUE(dummy_client_->get_hostname().empty());
}

TEST_F(DummyClientProbeKeyTest, GetHostnameZeroBufferStartupCachesHostname) {
    ASSERT_TRUE(SetupStack("localhost:" + std::to_string(getFreeTcpPort()),
                           /*register_get_hostname=*/true,
                           /*dummy_pool_size=*/0,
                           /*dummy_local_buf_size=*/0));
    EXPECT_FALSE(dummy_client_->get_hostname().empty());
    EXPECT_EQ(dummy_client_->get_hostname(), real_client_->get_hostname());
}

TEST_F(DummyClientProbeKeyTest,
       GetHostnameClearsOnDisconnectAndRefreshesOnReconnect) {
    const std::string host1 = "localhost:" + std::to_string(getFreeTcpPort());
    ASSERT_TRUE(SetupStack(host1));
    const std::string initial_hostname = real_client_->get_hostname();
    ASSERT_EQ(dummy_client_->get_hostname(), initial_hostname);

    // Tear down the backing RealClient + RPC server to trigger disconnect.
    rpc_server_->stop();
    rpc_server_.reset();
    real_client_->tearDownAll();
    real_client_.reset();

    const auto disconnect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(8);
    bool cleared = false;
    while (std::chrono::steady_clock::now() < disconnect_deadline) {
        if (dummy_client_->get_hostname().empty()) {
            cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(cleared)
        << "Expected DummyClient::get_hostname() to clear after disconnect";

    // Restart a new RealClient on a distinct hostname/port behind the same
    // RPC port and IPC socket path.
    std::string host2 = "localhost:" + std::to_string(getFreeTcpPort());
    while (host2 == host1) {
        host2 = "localhost:" + std::to_string(getFreeTcpPort());
    }
    real_client_ = RealClient::create();
    const std::string rdma_devices =
        (FLAGS_protocol == "rdma") ? FLAGS_device_name : "";
    ASSERT_EQ(
        real_client_->setup_real(host2, "P2PHANDSHAKE", kSegmentSize,
                                 kLocalBufSize, FLAGS_protocol, rdma_devices,
                                 master_.master_address(), nullptr, ipc_path_),
        0);
    const std::string restarted_hostname = real_client_->get_hostname();
    ASSERT_NE(restarted_hostname, initial_hostname);

    rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        /*thread_num=*/2, /*port=*/rpc_port_, /*address=*/"127.0.0.1",
        std::chrono::seconds(0), /*tcp_no_delay=*/true);
    RegisterRpcHandlers(*rpc_server_, *real_client_, true);
    auto ec = rpc_server_->async_start();
    ASSERT_FALSE(ec.hasResult());

    const auto reconnect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(12);
    bool refreshed = false;
    while (std::chrono::steady_clock::now() < reconnect_deadline) {
        if (dummy_client_->get_hostname() == restarted_hostname) {
            refreshed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    EXPECT_TRUE(refreshed) << "Expected refreshed hostname '"
                           << restarted_hostname << "', got '"
                           << dummy_client_->get_hostname() << "'";
}

TEST_F(DummyClientProbeKeyTest,
       GetHostnameRetriesTransientFailureOnHealthyHeartbeat) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));

    const std::string host1 = "localhost:" + std::to_string(getFreeTcpPort());
    real_client_ = RealClient::create();
    const std::string rdma_devices =
        (FLAGS_protocol == "rdma") ? FLAGS_device_name : "";
    ipc_path_ = "@probe_key_retry_test_" + std::to_string(getpid()) + ".sock";
    ASSERT_EQ(
        real_client_->setup_real(host1, "P2PHANDSHAKE", kSegmentSize,
                                 kLocalBufSize, FLAGS_protocol, rdma_devices,
                                 master_.master_address(), nullptr, ipc_path_),
        0);

    // Register get_hostname_internal against a second RealClient that has not
    // finished setup_real() yet, so initial calls return INTERNAL_ERROR
    // (transient failure, distinct from function_not_registered) while pings
    // stay healthy on real_client_.
    auto delayed_hostname_client = RealClient::create();

    rpc_port_ = getFreeTcpPort();
    rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        /*thread_num=*/2, /*port=*/rpc_port_, /*address=*/"127.0.0.1",
        std::chrono::seconds(0), /*tcp_no_delay=*/true);
    RegisterRpcHandlers(*rpc_server_, *real_client_,
                        /*register_get_hostname=*/false);
    rpc_server_->register_handler<&RealClient::get_hostname_internal>(
        delayed_hostname_client.get());
    auto ec = rpc_server_->async_start();
    ASSERT_FALSE(ec.hasResult());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    dummy_client_ = std::make_shared<DummyClient>();
    const std::string rpc_addr = "127.0.0.1:" + std::to_string(rpc_port_);
    ASSERT_EQ(dummy_client_->setup_dummy(kPoolSize, kLocalBufSize, rpc_addr,
                                         ipc_path_),
              0);
    // Initial lookup failed transiently; cache must start empty.
    EXPECT_TRUE(dummy_client_->get_hostname().empty());

    // Now initialize delayed_hostname_client so get_hostname_internal succeeds
    // on the next healthy heartbeat without disconnecting the RPC server.
    std::string host2 = "localhost:" + std::to_string(getFreeTcpPort());
    while (host2 == host1) {
        host2 = "localhost:" + std::to_string(getFreeTcpPort());
    }
    const std::string ipc_path2 =
        "@probe_key_retry_host2_" + std::to_string(getpid()) + ".sock";
    ASSERT_EQ(
        delayed_hostname_client->setup_real(
            host2, "P2PHANDSHAKE", kSegmentSize, kLocalBufSize, FLAGS_protocol,
            rdma_devices, master_.master_address(), nullptr, ipc_path2),
        0);
    const std::string expected_hostname =
        delayed_hostname_client->get_hostname();
    ASSERT_FALSE(expected_hostname.empty());

    const auto retry_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(6);
    bool recovered = false;
    while (std::chrono::steady_clock::now() < retry_deadline) {
        if (dummy_client_->get_hostname() == expected_hostname) {
            recovered = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_TRUE(recovered) << "Expected healthy heartbeat retry to populate '"
                           << expected_hostname << "', got '"
                           << dummy_client_->get_hostname() << "'";

    // Stop dummy + RPC server before tearing down delayed_hostname_client.
    dummy_client_->tearDownAll();
    dummy_client_.reset();
    rpc_server_->stop();
    rpc_server_.reset();
    delayed_hostname_client->tearDownAll();
}

TEST_F(DummyClientProbeKeyTest,
       GetHostnameEmptyResponseStaysPendingAndRetriesOnHeartbeat) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));

    const std::string host1 = "localhost:" + std::to_string(getFreeTcpPort());
    real_client_ = RealClient::create();
    const std::string rdma_devices =
        (FLAGS_protocol == "rdma") ? FLAGS_device_name : "";
    ipc_path_ = "@probe_key_empty_retry_" + std::to_string(getpid()) + ".sock";
    ASSERT_EQ(
        real_client_->setup_real(host1, "P2PHANDSHAKE", kSegmentSize,
                                 kLocalBufSize, FLAGS_protocol, rdma_devices,
                                 master_.master_address(), nullptr, ipc_path_),
        0);
    const std::string expected_hostname = real_client_->get_hostname();
    ASSERT_FALSE(expected_hostname.empty());

    // Force get_hostname_internal() to return an empty string ("") during
    // setup_dummy() so refresh_real_hostname() receives has_value()==true with
    // empty payload and must stay kPending rather than latching kSynced.
    RealClientHeartbeatTestPeer::SetDummyHostname(*real_client_, "");

    rpc_port_ = getFreeTcpPort();
    rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        /*thread_num=*/2, /*port=*/rpc_port_, /*address=*/"127.0.0.1",
        std::chrono::seconds(0), /*tcp_no_delay=*/true);
    RegisterRpcHandlers(*rpc_server_, *real_client_, true);
    auto ec = rpc_server_->async_start();
    ASSERT_FALSE(ec.hasResult());
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    dummy_client_ = std::make_shared<DummyClient>();
    const std::string rpc_addr = "127.0.0.1:" + std::to_string(rpc_port_);
    ASSERT_EQ(dummy_client_->setup_dummy(kPoolSize, kLocalBufSize, rpc_addr,
                                         ipc_path_),
              0);
    EXPECT_TRUE(dummy_client_->get_hostname().empty());

    // Restore non-empty dummy_hostname_; next healthy heartbeat must populate.
    RealClientHeartbeatTestPeer::SetDummyHostname(*real_client_,
                                                  expected_hostname);
    const auto retry_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(6);
    bool recovered = false;
    while (std::chrono::steady_clock::now() < retry_deadline) {
        if (dummy_client_->get_hostname() == expected_hostname) {
            recovered = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_TRUE(recovered)
        << "Expected empty hostname response to remain kPending and retry";
}

TEST_F(DummyClientProbeKeyTest,
       SetupDummyEarlyFailureResetsConnectedAndHostname) {
    const std::string host1 = "localhost:" + std::to_string(getFreeTcpPort());
    ASSERT_TRUE(SetupStack(host1));

    // Create a second DummyClient that connects to the live RPC server
    // (setting connected_=true) but fails SHM IPC registration on a bogus
    // UDS path; setup_dummy must roll back connected_ to false.
    DummyClient failed_dummy;
    const std::string rpc_addr = "127.0.0.1:" + std::to_string(rpc_port_);
    const std::string bad_ipc =
        "@nonexistent_ipc_for_test_" + std::to_string(getpid()) + ".sock";
    EXPECT_EQ(
        failed_dummy.setup_dummy(kPoolSize, kLocalBufSize, rpc_addr, bad_ipc),
        -1);
    EXPECT_TRUE(failed_dummy.get_hostname().empty());
    EXPECT_LT(failed_dummy.isExist("any_key"), 0)
        << "Failed setup_dummy must reset connected_ so data RPCs fail fast";
}

}  // namespace testing
}  // namespace mooncake

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, false);
    return RUN_ALL_TESTS();
}
