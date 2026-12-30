// Regression test: close() while a prefetch job is blocked in the pool must
// drain and join the pool before teardown releases segment memory.
//
// Background: prefetch pool jobs capture shared_ptrs locked at submission
// time, so a job blocked on its metadata RPC keeps Client alive past
// client_.reset(). Without draining, teardown would release segment memory
// (and leave it registered with TE / published on the master) while the
// blocked job still runs. This test covers close() with a blocked prefetch
// job: a client with DRAM segments but no local SSD offload enqueues a
// prefetch job held on a test gate, and close() must not return until the
// gate releases and the job finishes.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>

#include "dummy_client.h"

#include "real_client.h"
#include "replica.h"
#include "test_server_helpers.h"

namespace mooncake::test {

class PrefetchTeardownTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_rpc_port(0)
                                      .set_http_metrics_port(0)
                                      .set_http_metadata_port(0)
                                      .build()));
        ConfigDict config = {
            {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
            {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
            // The review scenario: DRAM segments, but no local SSD offload.
            {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "16777216"},
            {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
            {CONFIG_KEY_PROTOCOL, "tcp"},
            {CONFIG_KEY_MASTER_SERVER_ADDR, master_.master_address()},
            {CONFIG_KEY_ENABLE_SSD_PREFETCH, "true"},
            {"ipc_socket_path", IpcPath()},
        };
        client_ = RealClient::create();
        ASSERT_TRUE(client_->setup_internal(config).has_value());
    }
    void TearDown() override {
        if (dummy_) dummy_->tearDownAll();
        if (server_) server_->stop();
        if (client_) client_->tearDownAll();
        master_.Stop();
    }

    std::string IpcPath() const {
        return "@prefetch_rpc_test_" + std::to_string(getpid()) + ".sock";
    }

    void ResetClient() {
        ASSERT_EQ(client_->tearDownAll(), 0);
        client_ = RealClient::create();
    }

    tl::expected<void, ErrorCode> SetupPositional(
        bool enabled = false,
        int64_t cooldown = DEFAULT_SSD_PREFETCH_COOLDOWN_SEC,
        int64_t dedup = DEFAULT_SSD_PREFETCH_DEDUP_TTL_SEC) {
        return client_->setup_internal(
            "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
            "tcp", "", master_.master_address(), nullptr, IpcPath(), 50052,
            false, false, "", "default", false, DEFAULT_CLIENT_HTTP_PORT, false,
            enabled, cooldown, dedup);
    }

    bool StartDummy(bool with_options_rpc = true) {
        server_ =
            std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
        server_->register_handler<&RealClient::service_ready_internal>(
            client_.get());
        server_->register_handler<&RealClient::ping>(client_.get());
        server_->register_handler<&RealClient::map_shm_internal>(client_.get());
        server_->register_handler<&RealClient::unmap_shm_internal>(
            client_.get());
        server_->register_handler<&RealClient::unregister_shm_buffer_internal>(
            client_.get());
        server_->register_handler<&RealClient::isExist_internal>(client_.get());
        server_->register_handler<&RealClient::batchIsExist_internal>(
            client_.get());
        if (with_options_rpc) {
            server_->register_handler<&RealClient::isExistWithOptions_internal>(
                client_.get());
            server_->register_handler<
                &RealClient::batchIsExistWithOptions_internal>(client_.get());
        }
        server_->async_start();
        if (server_->get_errc()) return false;
        dummy_ = std::make_shared<DummyClient>();
        return dummy_->setup_dummy(
                   16 * 1024 * 1024, 16 * 1024 * 1024,
                   "127.0.0.1:" + std::to_string(server_->port()),
                   IpcPath()) == 0;
    }

    bool WaitForJob(
        const std::shared_ptr<SsdPrefetcher::JobGateForTest>& gate) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!gate->arrived.try_wait() &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        const bool arrived = gate->arrived.try_wait();
        // Release before any assertion so teardown can always join the pool.
        gate->release.count_down();
        return arrived;
    }

    int64_t CooldownSeconds() { return client_->ssd_prefetch_cooldown_sec_; }
    int64_t DedupSeconds() { return client_->ssd_prefetch_dedup_ttl_sec_; }

    // TEST_F bodies run in generated subclasses, which do NOT inherit this
    // fixture's friendship with RealClient — every touch of a private member
    // goes through these fixture helpers.
    SsdPrefetcher* PrefetcherOrNull() { return client_->prefetcher_.get(); }
    void ArmJobGate(std::shared_ptr<SsdPrefetcher::JobGateForTest> gate) {
        client_->prefetcher_->SetJobGateForTest(std::move(gate));
    }
    void ShutdownPrefetcher() { client_->prefetcher_->Shutdown(); }
    bool PrefetcherInitialized() { return client_->prefetcher_->initialized(); }

    testing::InProcMaster master_;
    std::shared_ptr<RealClient> client_;
    std::shared_ptr<DummyClient> dummy_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
};

class PrefetchPressureTest : public PrefetchTeardownTest {
   protected:
    void SetUp() override {
        char path[] = "/tmp/mc-prefetch-XXXXXX";
        ASSERT_NE(mkdtemp(path), nullptr);
        root_ = path;
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_rpc_port(0)
                                      .set_http_metrics_port(0)
                                      .set_http_metadata_port(0)
                                      .set_enable_offload(true)
                                      .build()));
        client_ = RealClient::create();
        ConfigDict config = {
            {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
            {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
            {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "0"},
            {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
            {CONFIG_KEY_PROTOCOL, "tcp"},
            {CONFIG_KEY_MASTER_SERVER_ADDR, master_.master_address()},
            {CONFIG_KEY_ENABLE_SSD_PREFETCH, "true"},
            {"enable_ssd_offload", "true"},
            {"ssd_offload_path", root_},
            {"ipc_socket_path", IpcPath()},
        };
        // Avoid waiting for two full offload heartbeat intervals in CI.
        constexpr auto interval = "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS";
        std::optional<std::string> previous;
        if (const char* old = std::getenv(interval)) previous = old;
        ASSERT_EQ(setenv(interval, "1", 1), 0);
        auto setup = client_->setup_internal(config);
        if (previous) {
            setenv(interval, previous->c_str(), 1);
        } else {
            unsetenv(interval);
        }
        ASSERT_TRUE(setup.has_value());
    }

    void TearDown() override {
        PrefetchTeardownTest::TearDown();
        if (!root_.empty()) std::filesystem::remove_all(root_);
    }

    std::string root_;
};

TEST_F(PrefetchPressureTest, LocalPressureStopsAcrossMetadataChunks) {
    std::vector<std::string> segments;
    ASSERT_EQ(
        client_->allocateAndMountSegment(16 << 20, "tcp", "cpu:0", segments),
        0);
    // One key beyond the 128-key metadata chunk.
    std::vector<std::string> keys;
    const std::string value(4096, 'x');
    for (int i = 0; i < 129; ++i) {
        keys.push_back("pressure_" + std::to_string(i));
        ASSERT_EQ(client_->put(keys.back(), std::span<const char>(value)), 0);
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    for (;;) {
        auto replicas = client_->batch_get_replica_desc(keys);
        if (replicas.size() == keys.size() &&
            std::all_of(
                replicas.begin(), replicas.end(), [](const auto& entry) {
                    return std::any_of(entry.second.begin(), entry.second.end(),
                                       [](const auto& r) {
                                           return r.is_local_disk_replica();
                                       });
                })) {
            break;
        }
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    // Keep the SSD holder alive but leave no DRAM for promotion.
    ASSERT_EQ(client_->unmountAndFreeSegment(segments), 0);
    auto throttle = PrefetcherOrNull()->throttle();
    ExistOptions options;
    options.prefetch_to_memory = true;
    ASSERT_EQ(client_->batchIsExist(keys, options),
              std::vector<int>(keys.size(), 1));
    ShutdownPrefetcher();
    EXPECT_EQ(std::count_if(keys.begin(), keys.end(),
                            [&](const auto& key) {
                                return throttle->promoteAttempted(key);
                            }),
              1);
    for (const auto& key : keys) {
        EXPECT_GE(throttle->triggeredAt(key), 0);
        EXPECT_EQ(throttle->stateOf(key), PrefetchThrottle::State::kFailed);
    }
}

TEST_F(PrefetchTeardownTest, CloseJoinsBlockedPrefetchJob) {
    ASSERT_NE(PrefetcherOrNull(), nullptr)
        << "prefetch enabled must construct the prefetcher";

    // isExist() only triggers prefetch for keys that EXIST, so create the
    // probe key first.
    const std::string key = "prefetch_teardown_probe_key";
    const std::string value(1024, 'x');
    ASSERT_EQ(client_->put(key, std::span<const char>(value)), 0);

    auto gate = std::make_shared<SsdPrefetcher::JobGateForTest>();
    ArmJobGate(gate);

    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(client_->isExist(key, options), 1)
        << "probe must see the existing key (this is what triggers prefetch)";

    // Wait until a worker actually reaches the gate before closing — without
    // this acknowledgement the test could pass with no blocked job at all.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!gate->arrived.try_wait()) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline)
            << "no prefetch job reached the gate within 10s";
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    std::atomic<bool> closed{false};
    std::thread closer([&] {
        EXPECT_EQ(client_->tearDownAll(), 0);
        closed.store(true, std::memory_order_release);
    });

    // While the job is held, close() must be stuck in the pool join.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    EXPECT_FALSE(closed.load(std::memory_order_acquire))
        << "close() returned while a prefetch job was still blocked";

    gate->release.count_down();
    closer.join();
    EXPECT_TRUE(closed.load(std::memory_order_acquire));
}

TEST_F(PrefetchTeardownTest, ShutdownIsIdempotentAndStopsNewWork) {
    ASSERT_NE(PrefetcherOrNull(), nullptr);

    ShutdownPrefetcher();
    ShutdownPrefetcher();  // must not hang or crash
    EXPECT_FALSE(PrefetcherInitialized());

    // After Shutdown the trigger is a no-op: no enqueue, no throw. The key
    // exists so the trigger path is reached and exercised.
    const std::string key = "prefetch_teardown_late_probe";
    const std::string value(1024, 'y');
    ASSERT_EQ(client_->put(key, std::span<const char>(value)), 0);
    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(client_->isExist(key, options), 1);

    EXPECT_EQ(client_->tearDownAll(), 0);
}

TEST_F(PrefetchTeardownTest, PositionalSetupDefaultsDisablePrefetch) {
    // Reusing an enabled client must not keep the previous setup's switch.
    ASSERT_EQ(client_->tearDownAll(), 0);
    ASSERT_TRUE(SetupPositional().has_value());
    EXPECT_FALSE(PrefetcherInitialized());
}

TEST_F(PrefetchTeardownTest, PositionalSetupAcceptsExplicitZeroDurations) {
    ResetClient();
    ASSERT_TRUE(SetupPositional(true, 0, 0).has_value());
    EXPECT_TRUE(PrefetcherInitialized());
    EXPECT_EQ(CooldownSeconds(), 0);
    EXPECT_EQ(DedupSeconds(), 0);
}

TEST_F(PrefetchTeardownTest, ConfigDictPreservesPrefetchConfiguration) {
    ResetClient();
    ConfigDict config = {
        {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
        {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
        {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "16777216"},
        {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
        {CONFIG_KEY_PROTOCOL, "tcp"},
        {CONFIG_KEY_MASTER_SERVER_ADDR, master_.master_address()},
        {CONFIG_KEY_ENABLE_SSD_PREFETCH, "true"},
        {CONFIG_KEY_SSD_PREFETCH_COOLDOWN_SEC, "7"},
        {CONFIG_KEY_SSD_PREFETCH_DEDUP_TTL_SEC, "11"},
    };
    ASSERT_TRUE(client_->setup_internal(config).has_value());
    EXPECT_TRUE(PrefetcherInitialized());
    EXPECT_EQ(CooldownSeconds(), 7);
    EXPECT_EQ(DedupSeconds(), 11);
}

TEST_F(PrefetchTeardownTest, RejectsInvalidPrefetchDurationsBeforeSetup) {
    ResetClient();
    for (const int64_t invalid :
         std::vector<int64_t>{-1, std::numeric_limits<int64_t>::max()}) {
        for (const bool bad_cooldown : {false, true}) {
            auto result = SetupPositional(true, bad_cooldown ? invalid : 5,
                                          bad_cooldown ? 30 : invalid);
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
            EXPECT_FALSE(PrefetcherInitialized());
        }
    }
}

TEST_F(PrefetchTeardownTest, ConfigDictRejectsInvalidDurationRanges) {
    ResetClient();
    for (const auto* knob : {CONFIG_KEY_SSD_PREFETCH_COOLDOWN_SEC,
                             CONFIG_KEY_SSD_PREFETCH_DEDUP_TTL_SEC}) {
        for (const auto* value : {"-1", "9223372036854775807"}) {
            SCOPED_TRACE(std::string(knob) + "=" + value);
            ConfigDict config = {
                {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
                {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
                {CONFIG_KEY_MASTER_SERVER_ADDR, master_.master_address()},
                {knob, value},
            };
            auto result = client_->setup_internal(config);
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
            EXPECT_FALSE(PrefetcherInitialized());
        }
    }
}

TEST_F(PrefetchTeardownTest, DummySingleExistForwardsPrefetchOptions) {
    ASSERT_TRUE(StartDummy());
    ASSERT_EQ(client_->put("dummy_single", std::span<const char>("value", 5)),
              0);
    auto gate = std::make_shared<SsdPrefetcher::JobGateForTest>();
    ArmJobGate(gate);
    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(dummy_->isExist("dummy_single", options), 1);
    EXPECT_TRUE(WaitForJob(gate));
    EXPECT_EQ(dummy_->isExist("missing", options), 0);
}

TEST_F(PrefetchTeardownTest, DummyBatchExistForwardsPrefetchOptions) {
    ASSERT_TRUE(StartDummy());
    ASSERT_EQ(client_->put("dummy_batch", std::span<const char>("value", 5)),
              0);
    auto gate = std::make_shared<SsdPrefetcher::JobGateForTest>();
    ArmJobGate(gate);
    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(dummy_->batchIsExist({"dummy_batch", "missing", "dummy_batch"},
                                   options),
              (std::vector<int>{1, 0, 1}));
    EXPECT_TRUE(WaitForJob(gate));
    EXPECT_TRUE(dummy_->batchIsExist({}, options).empty());
}

TEST_F(PrefetchTeardownTest, DummyPlainExistDoesNotTriggerPrefetch) {
    ASSERT_TRUE(StartDummy());
    ASSERT_EQ(client_->put("dummy_plain", std::span<const char>("value", 5)),
              0);
    auto gate = std::make_shared<SsdPrefetcher::JobGateForTest>();
    ArmJobGate(gate);
    EXPECT_EQ(dummy_->isExist("dummy_plain"), 1);
    EXPECT_EQ(dummy_->isExist("dummy_plain", ExistOptions{}), 1);
    EXPECT_EQ(dummy_->batchIsExist({"dummy_plain"}, ExistOptions{}),
              (std::vector<int>{1}));
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_FALSE(gate->arrived.try_wait());
    gate->release.count_down();
}

TEST_F(PrefetchTeardownTest, DummyExistFallsBackToLegacyServer) {
    ASSERT_TRUE(StartDummy(false));
    ASSERT_EQ(client_->put("legacy", std::span<const char>("value", 5)), 0);
    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(dummy_->isExist("legacy", options), 1);
    EXPECT_EQ(dummy_->isExist("missing", options), 0);
    EXPECT_EQ(dummy_->batchIsExist({"legacy", "missing"}, options),
              (std::vector<int>{1, 0}));
}

TEST_F(PrefetchTeardownTest,
       DummyExistWithOptionsDoesNotFallbackOnRegisteredHandlerRpcFail) {
    // Wire legacy exist RPCs to the live client (which owns "k") and wire the
    // additive options RPCs to a second RealClient whose master has stopped
    // (so the registered options handler returns ErrorCode::RPC_FAIL). A
    // buggy fallback on arbitrary RPC_FAIL would silently hit the live legacy
    // handler and return 1 / {1, 0} instead of propagating the failure.
    testing::InProcMaster broken_master;
    ASSERT_TRUE(broken_master.Start(InProcMasterConfigBuilder()
                                        .set_rpc_port(0)
                                        .set_http_metrics_port(0)
                                        .set_http_metadata_port(0)
                                        .build()));
    auto broken_client = RealClient::create();
    ConfigDict broken_cfg = {
        {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
        {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
        {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "0"},
        {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
        {CONFIG_KEY_PROTOCOL, "tcp"},
        {CONFIG_KEY_MASTER_SERVER_ADDR, broken_master.master_address()},
        {CONFIG_KEY_ENABLE_SSD_PREFETCH, "true"},
    };
    ASSERT_TRUE(broken_client->setup_internal(broken_cfg).has_value());
    ASSERT_EQ(client_->put("k", std::span<const char>("value", 5)), 0);
    broken_master.Stop();

    server_ = std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    server_->register_handler<&RealClient::service_ready_internal>(
        client_.get());
    server_->register_handler<&RealClient::ping>(client_.get());
    server_->register_handler<&RealClient::map_shm_internal>(client_.get());
    server_->register_handler<&RealClient::unmap_shm_internal>(client_.get());
    server_->register_handler<&RealClient::unregister_shm_buffer_internal>(
        client_.get());
    server_->register_handler<&RealClient::isExist_internal>(client_.get());
    server_->register_handler<&RealClient::batchIsExist_internal>(
        client_.get());
    server_->register_handler<&RealClient::isExistWithOptions_internal>(
        broken_client.get());
    server_->register_handler<&RealClient::batchIsExistWithOptions_internal>(
        broken_client.get());
    server_->async_start();
    ASSERT_FALSE(server_->get_errc());

    dummy_ = std::make_shared<DummyClient>();
    ASSERT_EQ(dummy_->setup_dummy(
                  16 * 1024 * 1024, 16 * 1024 * 1024,
                  "127.0.0.1:" + std::to_string(server_->port()), IpcPath()),
              0);

    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(dummy_->isExist("k", options), toInt(ErrorCode::RPC_FAIL));
    EXPECT_EQ(dummy_->batchIsExist({"k", "missing"}, options),
              (std::vector<int>{toInt(ErrorCode::RPC_FAIL),
                                toInt(ErrorCode::RPC_FAIL)}));

    // Teardown broken_client after stopping the server so no handler touches
    // it.
    dummy_->tearDownAll();
    dummy_.reset();
    server_->stop();
    server_.reset();
    broken_client->tearDownAll();
}

}  // namespace mooncake::test
