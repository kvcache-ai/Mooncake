/**
 * @file ha_integration_test.cpp
 * @brief Integration tests for HA recovery with two P2PClientService instances.
 *
 * Group A: Client-side HA logic (long TTL master, stopped heartbeat,
 *          manual Service observations for deterministic state control).
 * Group B: End-to-end failure scenarios (master restart, client disconnect).
 *
 * Two clients (client1_, client2_) connect to the same InProcP2PMaster.
 * Heartbeat threads are stopped after init(); tests manually control HA
 * state via Service handlers and manual heartbeat RPCs.
 */
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <array>
#include <atomic>
#include <functional>
#include <future>
#include <stdexcept>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include <ylt/coro_http/coro_http_client.hpp>

#ifdef __linux__
#include <cerrno>
#include <cstdio>
#include <dlfcn.h>
#include <pthread.h>

namespace {
struct ThreadStartFailure {
    std::atomic<int> starts_before_failure{-1};
    std::atomic<int> failures{0};
};
thread_local ThreadStartFailure* thread_start_failure = nullptr;

class ScopedThreadStartFailure {
   public:
    explicit ScopedThreadStartFailure(ThreadStartFailure& failure) {
        thread_start_failure = &failure;
    }
    ~ScopedThreadStartFailure() { thread_start_failure = nullptr; }
};
}  // namespace

// Fail only thread creation on the test caller, without changing production
// APIs.
extern "C" int pthread_create(pthread_t* thread, const pthread_attr_t* attr,
                              void* (*entry)(void*), void* arg) noexcept {
    if (thread_start_failure) {
        auto& remaining = thread_start_failure->starts_before_failure;
        if (remaining.load() >= 0 && remaining.fetch_sub(1) == 0) {
            ++thread_start_failure->failures;
            return EAGAIN;
        }
    }
    static const auto REAL_CREATE = reinterpret_cast<decltype(&pthread_create)>(
        dlsym(RTLD_NEXT, "pthread_create"));
    if (!REAL_CREATE) {
        std::fputs("Failed to resolve pthread_create for fault injection\n",
                   stderr);
        return EAGAIN;
    }
    return REAL_CREATE(thread, attr, entry, arg);
}
#endif

#include "common/network.h"

#define private public
#define protected public
#include "client/p2p_client_config_builder.h"
#include "client/p2p_client_service.h"
#include "master/p2p_master_service.h"
#undef protected
#undef private

#include "client/data_manager.h"
#include "master/p2p_client_meta.h"
#include "master/p2p_master_metric_manager.h"
#include "real_client_test_helper.h"
#include "test_p2p_server_helpers.h"
#include "common/types.h"

namespace mooncake {
namespace testing {

namespace {

class ScopedEngineEnv {
   public:
    ScopedEngineEnv(const char* name, const char* value) : name_(name) {
        if (const char* old = std::getenv(name)) original_ = old;
        EXPECT_EQ(setenv(name, value, 1), 0) << name;
    }

    ~ScopedEngineEnv() {
        const int rc =
            original_ ? setenv(name_, original_->c_str(), 1) : unsetenv(name_);
        EXPECT_EQ(rc, 0) << name_;
    }

   private:
    const char* name_;
    std::optional<std::string> original_;
};

// Release the only eligible port synchronously on the first failed attempt.
// No racing timer or production fault-injection hook is needed.
class ReleasePortOnFailure : public google::LogSink {
   public:
    explicit ReleasePortOnFailure(std::unique_ptr<AutoPortBinder> port)
        : port_(std::move(port)) {
        google::AddLogSink(this);
    }
    ~ReleasePortOnFailure() override { google::RemoveLogSink(this); }

    void send(google::LogSeverity, const char*, const char*, int,
              const struct ::tm*, const char* message, size_t length) override {
        if (std::string_view(message, length)
                .starts_with("Failed to reserve an automatic TE port")) {
            port_.reset();
        }
    }

   private:
    std::unique_ptr<AutoPortBinder> port_;
};

TEST(P2PClientEngineTest, FailedClassicSetupRollsBackBeforeRetry) {
    ScopedEngineEnv tent("MC_USE_TENT", "0");
    ScopedEngineEnv tev1("MC_USE_TEV1", "off");
    ScopedEngineEnv discovery("MC_MS_AUTO_DISC", "invalid");
    ScopedEngineEnv retries("MC_STORE_CLIENT_SETUP_RETRIES", "2");
    auto probe = std::make_unique<AutoPortBinder>();
    const int port = probe->get_port();
    ASSERT_GT(port, 0);
    const auto number = std::to_string(port);
    ScopedEngineEnv min_port("MC_STORE_CLIENT_MIN_PORT", number.c_str());
    ScopedEngineEnv max_port("MC_STORE_CLIENT_MAX_PORT", number.c_str());
    probe.reset();

    auto parsed = P2PClientConfigBuilder::build_p2p_real_client(
        "127.0.0.1:0", "P2PHANDSHAKE", "tcp", std::nullopt, "",
        R"({"tiers":[{"type":"DRAM","capacity":67108864,"priority":100}]})",
        4 * 1024 * 1024, nullptr, "", /*client_rpc_port=*/0);
    ASSERT_TRUE(parsed.has_value());
    auto& config = *parsed;
    config.start_local_only = true;
    config.async_sender_thread_count = 0;
    config.te_async_poll_worker_num = 1;
    config.business_coro_worker_num = 1;
    config.local_io_worker_num = 1;
    config.protocol = "rdma";
    config.rdma_devices = "";
    {
        P2PClientService client("P2PHANDSHAKE", 0, false, {}, false);
        const auto before = client.local_endpoint();
        EXPECT_EQ(client.init(config), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(client.transfer_engine_, nullptr);
        EXPECT_EQ(client.port_binder_, nullptr);
        EXPECT_EQ(client.local_endpoint(), before);
        EXPECT_TRUE(client.te_endpoint_.empty());
        EXPECT_EQ(client.local_buffer_allocator_, nullptr);
        EXPECT_TRUE(IsPortAvailable(port));

        config.protocol = "tcp";
        config.rdma_devices.reset();
        ASSERT_EQ(client.init(config), ErrorCode::OK);
        EXPECT_EQ(client.get_service_state_(),
                  P2PClientServiceState::LOCAL_ONLY);
        ASSERT_NE(client.transfer_engine_, nullptr);
        EXPECT_FALSE(client.transfer_engine_->isUsingTent());
        EXPECT_NE(client.transfer_engine_->getMetadata(), nullptr);
        EXPECT_NE(client.transfer_engine_->getTransport("tcp"), nullptr);
        EXPECT_EQ(client.local_endpoint(), "127.0.0.1:" + number);
        EXPECT_EQ(client.te_endpoint_,
                  client.transfer_engine_->getLocalIpAndPort());
        EXPECT_FALSE(IsPortAvailable(port));
    }
    EXPECT_TRUE(IsPortAvailable(port));
}

TEST(P2PClientEngineTest, RetriesOccupiedPortWithinOneCall) {
    auto occupied = std::make_unique<AutoPortBinder>();
    ASSERT_GT(occupied->get_port(), 0);
    const auto number = std::to_string(occupied->get_port());
    ScopedEngineEnv min_port("MC_STORE_CLIENT_MIN_PORT", number.c_str());
    ScopedEngineEnv max_port("MC_STORE_CLIENT_MAX_PORT", number.c_str());
    ScopedEngineEnv retries("MC_STORE_CLIENT_SETUP_RETRIES", "2");
    P2PClientConfig config;
    config.local_hostname = "127.0.0.1";
    P2PClientService client("P2PHANDSHAKE", 0, false, {}, false);
    ReleasePortOnFailure release(std::move(occupied));
    ASSERT_EQ(client.init_transfer_engine_(config), ErrorCode::OK);
    ASSERT_NE(client.port_binder_, nullptr);
    EXPECT_EQ(client.local_endpoint(), "127.0.0.1:" + number);
}

}  // namespace

// Test-only RPC endpoint: use the real master for state changes, while keeping
// automatic heartbeats from racing assertions about Init's return state.
class StartupMaster {
   public:
    explicit StartupMaster(P2PMasterRpcService& service)
        : service_(service), server_(4, 0) {
        server_.register_handler<&P2PMasterRpcService::heartbeat_service_ready,
                                 &P2PMasterRpcService::batch_sync_routes>(
            &service_);
        server_.register_handler<&StartupMaster::service_ready>(
            this, coro_rpc::func_id<&P2PMasterRpcService::service_ready>());
        server_.register_handler<&StartupMaster::register_client>(
            this, coro_rpc::func_id<&P2PMasterRpcService::register_client>());
        server_.register_handler<&StartupMaster::heartbeat>(
            this, coro_rpc::func_id<&P2PMasterRpcService::heartbeat>());
        server_.register_handler<&StartupMaster::unregister_client>(
            this, coro_rpc::func_id<&P2PMasterRpcService::unregister_client>());
    }

    ~StartupMaster() { server_.stop(); }

    bool start() { return !server_.async_start().hasResult(); }
    std::string address() const {
        return "127.0.0.1:" + std::to_string(server_.port());
    }

    tl::expected<std::string, ErrorCode> service_ready() {
        {
            std::lock_guard<std::mutex> lk(history_mutex_);
            connection_times_.push_back(std::chrono::steady_clock::now());
        }
        return service_.service_ready();
    }

    tl::expected<ViewVersionId, ErrorCode> register_client(
        const P2PRegisterClientRequest& req) {
        ++registration_calls_;
        if (before_register_) {
            before_register_();
        }
        if (reject_registration_) {
            return tl::make_unexpected(registration_error_.load());
        }
        auto result = service_.register_client(req);
        if (lose_registration_reply_) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return result;
    }

    tl::expected<ViewVersionId, ErrorCode> unregister_client(
        const UUID& client_id) {
        ++unregistration_calls_;
        if (reject_unregistration_) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return service_.unregister_client(client_id);
    }

    tl::expected<P2PHeartbeatResponse, ErrorCode> heartbeat(
        const P2PHeartbeatRequest& req) {
        {
            std::lock_guard<std::mutex> lk(history_mutex_);
            heartbeat_times_.push_back(std::chrono::steady_clock::now());
        }
        ++heartbeat_calls_;
        if (before_heartbeat_) {
            before_heartbeat_();
        }
        last_service_state_.store(req.service_state);
        if (forward_heartbeats_) {
            auto result = service_.heartbeat(req);
            if (lose_heartbeat_reply_) {
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            return result;
        }
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    // Assigned before the tested operation; production exposes no test hooks.
    std::function<void()> before_register_;
    std::function<void()> before_heartbeat_;
    std::mutex history_mutex_;
    std::vector<std::chrono::steady_clock::time_point> connection_times_;
    std::vector<std::chrono::steady_clock::time_point> heartbeat_times_;
    std::atomic<int> registration_calls_{0};
    std::atomic<int> unregistration_calls_{0};
    std::atomic<bool> reject_unregistration_{false};
    std::atomic<bool> reject_registration_{false};
    std::atomic<ErrorCode> registration_error_{ErrorCode::RPC_FAIL};
    std::atomic<bool> lose_registration_reply_{false};
    std::atomic<bool> lose_heartbeat_reply_{false};
    std::atomic<bool> forward_heartbeats_{false};
    std::atomic<int> heartbeat_calls_{0};
    std::atomic<P2PClientServiceState> last_service_state_{
        P2PClientServiceState::INITIALIZING};

   private:
    P2PMasterRpcService& service_;
    coro_rpc::coro_rpc_server server_;
};

// Exercise discovery-mode policy without requiring an external etcd/Redis.
// Actual discovery connectivity remains a Linux integration check.
class FixedMasterView final : public P2PMasterView {
   public:
    explicit FixedMasterView(std::string address)
        : address_(std::move(address)) {}
    void elect_leader(const std::string&, ViewVersionId&,
                      EtcdLeaseId&) override {}
    void keep_leader(EtcdLeaseId) override {}
    void cancel_keep_alive(EtcdLeaseId) override {}
    int get_leader_lease_ttl_seconds() const override { return 0; }
    ErrorCode get_master_view(std::string& address,
                              ViewVersionId& version) override {
        ++lookups_;
        if (throw_once_.exchange(false)) {
            throw std::runtime_error("discovery injection");
        }
        address = address_;
        version = 0;
        return ErrorCode::OK;
    }
    std::atomic<int> lookups_{0};
    std::atomic<bool> throw_once_{false};

   private:
    std::string address_;
};

// ============================================================================
// Test fixture
// ============================================================================

class HAIntegrationTest : public ::testing::Test {
   protected:
    using ClientEvent = P2PClientService::ClientEvent;

    static ErrorCode handle_event_(
        const std::shared_ptr<P2PClientService>& client, ClientEvent event) {
        return client->handle_event_(event);
    }

    // Isolate event tests from the timer without adding production test hooks.
    static void stop_heartbeat_for_manual_events_(
        const std::shared_ptr<P2PClientService>& client) {
        std::thread heartbeat;
        P2PClientServiceState state;
        {
            MutexLocker lk(&client->lifecycle_mutex_);
            state = client->get_service_state_();
            client->service_state_.store(P2PClientServiceState::STOPPING);
            client->lifecycle_cv_.notify_all();
            heartbeat = std::move(client->heartbeat_thread_);
        }
        if (heartbeat.joinable()) {
            heartbeat.join();
        }
        {
            MutexLocker lk(&client->lifecycle_mutex_);
            client->service_state_.store(state);
        }
    }

    static P2PClientConfig lifecycle_config_(uint16_t rpc_port = 0) {
        // Let the client choose the TE port independently of the peer RPC port.
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                "localhost", "P2PHANDSHAKE", "tcp", std::nullopt,
                master_address_,
                R"({"tiers": [{"type": "DRAM", "capacity": 67108864, "priority": 100}]})",
                /*local_buffer_size=*/0, nullptr, "", rpc_port)
                .value();
        config.local_transfer_mode = LocalTransferMode::MEMCPY;
        config.async_sender_thread_count = 0;
        config.enable_http_server = false;
        return config;
    }

    // Create a P2PClient and connect to the given master address.
    // async_sender_thread_count > 0 enables the async notifier for recovery
    // metadata sync.
    static std::shared_ptr<P2PClientService> create_p2p_client_(
        const std::string& host_name, const std::string& master_addr,
        uint32_t rpc_port = 0, size_t async_sender_thread_count = 1) {
        auto config =
            P2PClientConfigBuilder::build_p2p_real_client(
                host_name, "P2PHANDSHAKE", "tcp", std::nullopt, master_addr,
                R"({"tiers": [{"type": "DRAM", "capacity": 67108864, "priority": 100}]})",
                /*local_buffer_size=*/0, nullptr, "", rpc_port,
                /*rpc_thread_num=*/2,
                /*route_cache_max_memory_bytes=*/300 * 1024 * 1024,
                /*route_cache_ttl_ms=*/60 * 1000,
                /*local_transfer_mode=*/"memcpy",
                /*local_io_worker_num=*/32, /*http_port=*/0,
                /*enable_http_server=*/true,
                /*labels=*/{}, async_sender_thread_count)
                .value();

        auto client = std::make_shared<P2PClientService>(
            config.metadata_connstring, config.http_port,
            config.enable_http_server, config.labels);

        auto err = client->init(config);
        EXPECT_EQ(err, ErrorCode::OK)
            << "Init failed: " << static_cast<int>(err);
        EXPECT_NE(client->get_http_port(), 0) << host_name;

        EXPECT_TRUE(WaitForRoutableClient(client->get_master_client(),
                                          client->get_client_id()));
        return client;
    }

    // ---- Helpers ----

    // Default write config for these HA tests: force local placement, matching
    // the previous local-first default the tests were written against.
    static P2PWriteRouteConfig local_write_config_() {
        P2PWriteRouteConfig c;
        c.remote_weight = 0.0;  // force local write
        return c;
    }

    class ScopedBufferRegistration {
       public:
        explicit ScopedBufferRegistration(P2PClientService& client)
            : client_(client) {}

        ScopedBufferRegistration(const ScopedBufferRegistration&) = delete;
        ScopedBufferRegistration& operator=(const ScopedBufferRegistration&) =
            delete;

        ~ScopedBufferRegistration() {
            if (addr_ == nullptr) {
                return;
            }
            auto result = client_.unregister_local_memory(addr_);
            if (!result) {
                LOG(ERROR) << "HA test buffer unregistration failed, addr="
                           << addr_ << ", error=" << result.error();
                ADD_FAILURE() << "Failed to unregister HA test buffer: "
                              << result.error();
            }
        }

        tl::expected<void, ErrorCode> register_memory(void* addr, size_t size) {
            // Leave empty-buffer validation to the operation under test.
            if (size == 0) {
                return {};
            }
            auto result = client_.register_local_memory(addr, size, "*");
            if (!result) {
                LOG(ERROR) << "HA test buffer registration failed, addr="
                           << addr << ", size=" << size
                           << ", error=" << result.error();
                return result;
            }
            addr_ = addr;
            return {};
        }

       private:
        P2PClientService& client_;
        void* addr_ = nullptr;
    };

    static tl::expected<void, ErrorCode> put_data_(
        std::shared_ptr<P2PClientService>& client, const std::string& key,
        const std::string& data,
        const P2PWriteRouteConfig& config = local_write_config_()) {
        // Reverse remote writes read this buffer through the caller's TE.
        ScopedBufferRegistration registration(*client);
        auto registered = registration.register_memory(
            const_cast<char*>(data.data()), data.size());
        if (!registered) {
            return tl::unexpected(registered.error());
        }
        std::vector<Slice> slices;
        slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
        // Put waits for its task before the registration leaves scope.
        return client->put(key, slices, config);
    }

    static tl::expected<std::string, ErrorCode> get_data_(
        std::shared_ptr<P2PClientService>& client, const std::string& key,
        size_t buf_size) {
        std::vector<char> buf(buf_size, 0);
        // Destroy the registration before buf, including on error returns.
        ScopedBufferRegistration registration(*client);
        auto registered = registration.register_memory(buf.data(), buf.size());
        if (!registered) {
            return tl::unexpected(registered.error());
        }
        auto result = client->get(key, {(void*)buf.data()}, {buf.size()});
        if (!result.has_value()) {
            return tl::unexpected(result.error());
        }

        // ATTENTION:
        // TCP TE marks WRITE complete when data reaches the kernel send buffer,
        // not when the receiver's async readBody() finishes.
        // Sleep to avoid reading stale zeros or freeing buf before the receiver
        // writes into it.
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        size_t actual_size = static_cast<size_t>(result.value());
        return std::string(buf.data(), actual_size);
    }

    // For cross-client reads immediately after a Put on another client, the
    // async BatchSyncRoutes notification may not have reached master yet.
    // Retry on OBJECT_NOT_FOUND until master learns about the replica.
    static tl::expected<std::string, ErrorCode> get_data_with_retry_(
        std::shared_ptr<P2PClientService>& client, const std::string& key,
        size_t buf_size,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(1000)) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        tl::expected<std::string, ErrorCode> result =
            tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        do {
            result = get_data_(client, key, buf_size);
            if (result.has_value() ||
                result.error() != ErrorCode::OBJECT_NOT_FOUND) {
                return result;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        } while (std::chrono::steady_clock::now() < deadline);
        return result;
    }

    static void force_degraded_(std::shared_ptr<P2PClientService>& client) {
        ASSERT_NE(client->recovery_worker_, nullptr);
        handle_event_(client, ClientEvent::MASTER_UNREACHABLE);
        ASSERT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED)
            << "Expected DEGRADED state after MASTER_UNREACHABLE";
    }

    static bool register_client_for_recovery_(
        std::shared_ptr<P2PClientService>& client, ErrorCode& error) {
        auto reg = client->register_client_();
        if (reg.has_value()) {
            error = ErrorCode::OK;
            return true;
        }
        error = reg.error();
        return false;
    }

    static void wait_for_recovery_(std::shared_ptr<P2PClientService>& client) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (client->recovery_worker_->get_status() ==
                   MetadataRecoveryWorker::Status::RUNNING &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        const auto result = client->recovery_worker_->get_status();
        EXPECT_TRUE(result == MetadataRecoveryWorker::Status::COMPLETED ||
                    result == MetadataRecoveryWorker::Status::IDLE);
    }

    static void force_recover_(std::shared_ptr<P2PClientService>& client) {
        ASSERT_NE(client->recovery_worker_, nullptr);
        if (client->get_service_state_() == P2PClientServiceState::LOCAL_ONLY) {
            ASSERT_TRUE(client->register_client_().has_value());
            stop_heartbeat_for_manual_events_(client);
        }
        handle_healthy_master_(client);
        wait_for_recovery_(client);
    }

    static void send_manual_heartbeat_(
        std::shared_ptr<P2PClientService>& client) {
        P2PHeartbeatRequest req;
        req.client_id = client->get_client_id();
        req.service_state = client->get_service_state_();
        auto result = client->get_master_client().heartbeat(req);
        ASSERT_TRUE(result.has_value()) << "Manual heartbeat failed";
    }

    static void handle_one_heartbeat_(
        std::shared_ptr<P2PClientService>& client) {
        auto response =
            master_.get_wrapped().heartbeat(client->build_heartbeat_request_());
        ASSERT_TRUE(response.has_value());
        auto event = client->handle_heartbeat_response_(*response);
        if (event) {
            (void)handle_event_(client, *event);
        }
    }

    static void handle_healthy_master_(
        std::shared_ptr<P2PClientService>& client) {
        handle_one_heartbeat_(client);
        EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
        wait_for_recovery_(client);
        EXPECT_TRUE(master_.get_wrapped()
                        .heartbeat(client->build_heartbeat_request_())
                        .has_value());
    }

    // ---- Suite setup / teardown ----

    static void SetUpTestSuite() {
        google::InitGoogleLogging("HAIntegrationTest");
        FLAGS_logtostderr = 1;

        // Start master with long TTL so it won't mark clients as
        // DISCONNECTION when heartbeat is stopped.
        InProcP2PMasterConfigBuilder builder;
        builder.set_client_live_ttl_sec(3600);
        builder.set_client_crashed_ttl_sec(7200);
        auto master_config = builder.build();

        ASSERT_TRUE(master_.start(master_config))
            << "Failed to start P2P master";
        master_address_ = master_.master_address();
        LOG(INFO) << "P2P master started at " << master_address_;

        client1_ = create_p2p_client_("localhost:18901", master_address_);
        ASSERT_NE(client1_, nullptr);
        client2_ = create_p2p_client_("localhost:18902", master_address_);
        ASSERT_NE(client2_, nullptr);

        // Stop heartbeat threads to prevent race conditions.
        stop_heartbeat_for_manual_events_(client1_);
        stop_heartbeat_for_manual_events_(client2_);

        // Brief wait to let any in-flight heartbeat RPC complete.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    static void TearDownTestSuite() {
        if (client1_) {
            client1_->stop();
            client1_->destroy();
            client1_.reset();
        }
        if (client2_) {
            client2_->stop();
            client2_->destroy();
            client2_.reset();
        }
        master_.stop();
        google::ShutdownGoogleLogging();
    }

    // Per-test setup: ensure both clients are READY.
    void SetUp() override {
        for (auto* client : {&client1_, &client2_}) {
            if ((*client)->recovery_worker_ &&
                (*client)->get_service_state_() !=
                    P2PClientServiceState::ONLINE) {
                force_recover_(*client);
            }
        }
    }

    static InProcP2PMaster master_;
    static std::string master_address_;
    static std::shared_ptr<P2PClientService> client1_;
    static std::shared_ptr<P2PClientService> client2_;
};

InProcP2PMaster HAIntegrationTest::master_;
std::string HAIntegrationTest::master_address_;
std::shared_ptr<P2PClientService> HAIntegrationTest::client1_ = nullptr;
std::shared_ptr<P2PClientService> HAIntegrationTest::client2_ = nullptr;

// ============================================================================
// Group A: Client-side HA logic tests
// (long TTL master, stopped heartbeat, manual handle_event_)
// ============================================================================

// A1: Baseline — put from client1 routed to client2, then read back.
TEST_F(HAIntegrationTest, RemotePutAndGet) {
    // Put with remote_weight=1 (force remote): master routes to client2
    P2PWriteRouteConfig config;
    config.remote_weight = 1.0;
    config.local_write_waterline = 0.0;

    auto put =
        put_data_(client1_, "a1_client1_remote_baseline", "hello", config);
    ASSERT_TRUE(put.has_value())
        << "Remote put failed: " << static_cast<int>(put.error());

    // client1 Get: local miss → queries master → reads from client2
    auto get = get_data_(client1_, "a1_client1_remote_baseline", 5);
    ASSERT_TRUE(get.has_value())
        << "Remote get failed: " << static_cast<int>(get.error());
    EXPECT_EQ(get.value(), "hello");

    // Verify data physically resides on client2
    auto exist = client2_->is_exist("a1_client1_remote_baseline");
    ASSERT_TRUE(exist.has_value());
    EXPECT_TRUE(exist.value());
}

TEST_F(HAIntegrationTest, InitialRegistrationStartsReadyWithoutRecovery) {
    auto config = lifecycle_config_();
    config.async_sender_thread_count = 1;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    send_manual_heartbeat_(client);
    EXPECT_FALSE(client->recovery_worker_->recovery_thread_.joinable());
    EXPECT_EQ(client->recovery_worker_->need_abort_, nullptr);
    EXPECT_TRUE(client->async_route_notifier_->running_.load());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_TRUE(client->client_rpc_service_->is_ready());
    auto meta = master_.get_wrapped()
                    .get_master_service()
                    .get_client_manager()
                    .get_client(client->get_client_id());
    ASSERT_NE(meta, nullptr);
    EXPECT_TRUE(meta->is_ready());
    EXPECT_NE(meta->get_rpc_port(), 0);
    EXPECT_EQ(meta->get_rpc_port(), client->get_rpc_port());
    auto segments = meta->get_segments();
    ASSERT_TRUE(segments.has_value());
    EXPECT_EQ(segments->size(), client->collect_tier_segments_().size());
    for (const auto& segment : client->collect_tier_segments_()) {
        auto registered = meta->query_segment(segment.id);
        ASSERT_TRUE(registered.has_value());
        EXPECT_EQ(registered->name, segment.name);
        EXPECT_EQ(registered->size, segment.size);
    }
}

TEST_F(HAIntegrationTest, MetadataCallbacksStayLocalBeforeServicePublication) {
    auto config = lifecycle_config_();
    auto client = std::make_shared<P2PClientService>(
        config.metadata_connstring, config.http_port, false, config.labels);
    config.local_hostname = "127.0.0.1";
    ASSERT_EQ(client->init_transfer_engine_(config), ErrorCode::OK);
    ASSERT_EQ(client->init_storage_(config), ErrorCode::OK);
    EXPECT_EQ(client->recovery_worker_, nullptr);
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    // Registration alone must not publish metadata before Service READY.
    client->client_rpc_service_.emplace(
        *client->data_manager_, client->get_client_id(), client->metrics_);
    auto segments = client->collect_tier_segments_();
    ASSERT_FALSE(segments.empty());
    EXPECT_TRUE(
        client->build_add_replica_callback_()("before_ha", segments[0].id, 64)
            .has_value());
    EXPECT_TRUE(
        client->build_remove_replica_callback_()("before_ha", segments[0].id)
            .has_value());
    EXPECT_TRUE(
        client->build_segment_sync_callback_()(segments[0], true).has_value());
    EXPECT_TRUE(
        client->build_segment_sync_callback_()(segments[0], false).has_value());
    client->data_manager_->rectify_read_route("before_ha", segments[0].id);
    client->data_manager_->rectify_read_route("before_ha");
    EXPECT_EQ(client->metrics_->master_client_metric.summary_metrics(),
              "=== RPC Metrics Summary ===\nNo RPC calls recorded\n");
    P2PHeartbeatResponse response;
    response.status = P2PClientStatus::HEALTH;
    EXPECT_EQ(client->handle_heartbeat_response_(response),
              ClientEvent::HEARTBEAT_HEALTHY);
    EXPECT_EQ(client->get_service_state_(),
              P2PClientServiceState::INITIALIZING);
    EXPECT_EQ(client->recovery_worker_, nullptr);
}

TEST_F(HAIntegrationTest, LocalOnlyStartupNeverContactsMaster) {
    auto config = lifecycle_config_();
    config.start_local_only = true;
    config.master_server_entry = "redis://127.0.0.1:0";
    config.redis_db_index = -1;  // Discovery would fail if it were attempted.
    config.async_sender_thread_count = 1;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    EXPECT_EQ(client->get_health_status(), "LOCAL_ONLY");
    EXPECT_EQ(client->get_service_status(), DummyClientStatus::HEALTH);
    EXPECT_EQ(client->master_view_, nullptr);
    EXPECT_EQ(client->master_client_.client_accessor_.get_client_pool(),
              nullptr);
    EXPECT_TRUE(client->heartbeat_thread_.joinable());
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_FALSE(client->async_route_notifier_->running_.load());
    for (const auto& shard : client->async_route_notifier_->shards_) {
        EXPECT_FALSE(shard->sender_thread.joinable());
    }
    EXPECT_EQ(client->recovery_worker_->get_status(),
              MetadataRecoveryWorker::Status::IDLE);
    EXPECT_FALSE(client->recovery_worker_->recovery_thread_.joinable());
    P2PWriteRouteConfig remote;
    remote.remote_weight = 1.0;
    ASSERT_TRUE(put_data_(client, "local-start", "value", remote).has_value());
    auto get = get_data_(client, "local-start", 5);
    ASSERT_TRUE(get.has_value());
    EXPECT_EQ(*get, "value");
    EXPECT_FALSE(client->query("missing-local-start").has_value());
    auto ips = client->batch_query_ip({client->get_client_id()});
    ASSERT_FALSE(ips.has_value());
    EXPECT_EQ(ips.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto regex = client->query_by_regex(".*");
    ASSERT_FALSE(regex.has_value());
    EXPECT_EQ(regex.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto removed = client->remove_by_regex("^local-start$");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 1);
    EXPECT_FALSE(client->data_manager_->exist("local-start"));
    EXPECT_EQ(client->metrics_->master_client_metric.summary_metrics(),
              "=== RPC Metrics Summary ===\nNo RPC calls recorded\n");
    // Explicit connection failure must not opt into automatic retries.
    EXPECT_FALSE(client->register_client_().has_value());
    EXPECT_EQ(client->get_health_status(), "LOCAL_ONLY");
    EXPECT_TRUE(client->heartbeat_thread_.joinable());
}

TEST_F(HAIntegrationTest, LocalOnlyRegistrationFailureRequiresManualRetry) {
    for (bool lose_reply : {false, true}) {
        SCOPED_TRACE(lose_reply);
        StartupMaster endpoint(master_.get_wrapped());
        endpoint.reject_registration_ = !lose_reply;
        endpoint.lose_registration_reply_ = lose_reply;
        ASSERT_TRUE(endpoint.start());
        auto config = lifecycle_config_();
        config.start_local_only = true;
        config.master_server_entry = endpoint.address();
        config.async_sender_thread_count = 1;
        auto created = P2PClientService::create(config);
        ASSERT_TRUE(created.has_value());
        auto client = *created;
        ASSERT_FALSE(client->register_client_().has_value());
        EXPECT_EQ(client->get_health_status(), "LOCAL_ONLY");
        EXPECT_TRUE(client->heartbeat_thread_.joinable());
        EXPECT_EQ(endpoint.heartbeat_calls_.load(), 0);
        EXPECT_FALSE(client->async_route_notifier_->running_.load());
        auto meta = master_.get_wrapped()
                        .get_master_service()
                        .get_client_manager()
                        .get_client(client->get_client_id());
        if (meta) {
            EXPECT_FALSE(meta->is_ready());
        }
        endpoint.reject_registration_ = false;
        endpoint.lose_registration_reply_ = false;
        ASSERT_TRUE(client->register_client_().has_value());
        EXPECT_EQ(client->get_health_status(), "ONLINE");
        const auto thread_id = client->heartbeat_thread_.get_id();
        ASSERT_TRUE(client->register_client_().has_value());
        EXPECT_EQ(client->heartbeat_thread_.get_id(), thread_id);
    }
}

TEST_F(HAIntegrationTest, LocalJoinRespectsDiscoveryRecoveryPolicy) {
    for (const std::string entry : {master_address_, std::string("etcd://test"),
                                    std::string("redis://test")}) {
        for (size_t senders : {0u, 1u}) {
            SCOPED_TRACE(entry + "/senders=" + std::to_string(senders));
            auto config = lifecycle_config_();
            config.start_local_only = true;
            config.master_server_entry = entry;
            config.async_sender_thread_count = senders;
            auto created = P2PClientService::create(config);
            ASSERT_TRUE(created.has_value());
            auto client = *created;
            const auto key =
                "local-join-" + std::to_string(client->get_client_id().first);
            ASSERT_TRUE(put_data_(client, key, "local-value").has_value());
            if (entry != master_address_) {
                client->master_view_ =
                    std::make_unique<FixedMasterView>(master_address_);
                client->master_view_entry_ = entry;
            }
            ASSERT_TRUE(client->register_client_().has_value());
            stop_heartbeat_for_manual_events_(client);
            wait_for_recovery_(client);
            send_manual_heartbeat_(client);
            auto& master = master_.get_wrapped().get_master_service();
            auto meta =
                master.get_client_manager().get_client(client->get_client_id());
            ASSERT_NE(meta, nullptr);
            EXPECT_EQ(meta->get_rpc_port(), client->get_rpc_port());
            auto segments = meta->get_segments();
            ASSERT_TRUE(segments.has_value());
            EXPECT_EQ(segments->size(),
                      client->collect_tier_segments_().size());
            auto route = master.get_read_route(key);
            if (entry.rfind("redis://", 0) == 0) {
                EXPECT_FALSE(route.has_value());
                EXPECT_FALSE(
                    client->recovery_worker_->recovery_thread_.joinable());
                continue;
            }
            ASSERT_TRUE(route.has_value());
            EXPECT_EQ(route->front().client_id, client->get_client_id());
            auto remote_get = get_data_with_retry_(client2_, key, 11);
            ASSERT_TRUE(remote_get.has_value());
            EXPECT_EQ(*remote_get, "local-value");
        }
    }
}

TEST_F(HAIntegrationTest, RedisReconnectKeepsMasterRoutesWithoutLocalReplay) {
    auto config = lifecycle_config_();
    config.start_local_only = true;
    config.master_server_entry = "redis://test";
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    client->master_view_ = std::make_unique<FixedMasterView>(master_address_);
    client->master_view_entry_ = config.master_server_entry;
    ASSERT_TRUE(client->register_client_().has_value());
    stop_heartbeat_for_manual_events_(client);
    send_manual_heartbeat_(client);
    ASSERT_TRUE(put_data_(client, "redis-before-loss", "value").has_value());
    auto& master = master_.get_wrapped().get_master_service();
    ASSERT_TRUE(master.get_read_route("redis-before-loss").has_value());
    auto original =
        master.get_client_manager().get_client(client->get_client_id());

    force_degraded_(client);
    ASSERT_TRUE(put_data_(client, "redis-during-loss", "value").has_value());
    handle_healthy_master_(client);
    EXPECT_EQ(master.get_client_manager().get_client(client->get_client_id()),
              original);
    EXPECT_TRUE(master.get_read_route("redis-before-loss").has_value());
    EXPECT_FALSE(master.get_read_route("redis-during-loss").has_value());
    EXPECT_FALSE(client->recovery_worker_->recovery_thread_.joinable());
}

#ifdef __linux__
TEST_F(HAIntegrationTest, InitializationEventsReportHeartbeatStartupFailure) {
    for (auto event :
         {ClientEvent::INITIALIZE_LOCAL, ClientEvent::INITIALIZE_ONLINE}) {
        SCOPED_TRACE(static_cast<int>(event));
        auto client =
            std::make_shared<P2PClientService>("P2PHANDSHAKE", 0, false);
        ThreadStartFailure failure;
        failure.starts_before_failure = 0;
        {
            ScopedThreadStartFailure injection(failure);
            EXPECT_EQ(handle_event_(client, event), ErrorCode::INTERNAL_ERROR);
        }
        EXPECT_EQ(failure.failures.load(), 1);
        EXPECT_FALSE(client->heartbeat_thread_.joinable());
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::INITIALIZING);
        EXPECT_EQ(client->master_client_.client_accessor_.get_client_pool(),
                  nullptr);
    }
}

TEST_F(HAIntegrationTest, InitialNotifierStartupFailureFailsInit) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.async_sender_thread_count = 2;
    auto client = std::make_shared<P2PClientService>(
        config.metadata_connstring, config.http_port, false, config.labels);
    ThreadStartFailure failure;
    endpoint.before_register_ = [&] { failure.starts_before_failure = 1; };
    {
        ScopedThreadStartFailure injection(failure);
        EXPECT_EQ(client->init(config), ErrorCode::INTERNAL_ERROR);
    }
    EXPECT_EQ(failure.failures.load(), 1);
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_FALSE(client->async_route_notifier_->running_.load());
    for (const auto& shard : client->async_route_notifier_->shards_) {
        EXPECT_FALSE(shard->sender_thread.joinable());
    }
    EXPECT_EQ(master_.get_wrapped()
                  .get_master_service()
                  .get_client_manager()
                  .get_client(client->get_client_id()),
              nullptr);
    client->stop();
    EXPECT_FALSE(client->heartbeat_thread_.joinable());
}

TEST_F(HAIntegrationTest, JoinResourceFailureKeepsParkedThreadAndCanBeRetried) {
    for (bool fail_notifier : {false, true}) {
        SCOPED_TRACE(fail_notifier);
        auto config = lifecycle_config_();
        config.start_local_only = true;
        config.async_sender_thread_count = fail_notifier ? 2 : 0;
        auto created = P2PClientService::create(config);
        ASSERT_TRUE(created.has_value());
        auto client = *created;
        ASSERT_EQ(client->get_master_client().connect(master_address_),
                  ErrorCode::OK);
        const auto heartbeat_id = client->heartbeat_thread_.get_id();
        ThreadStartFailure failure;
        // Fail the second sender, or the recovery thread when senders are
        // disabled.
        failure.starts_before_failure = fail_notifier ? 1 : 0;
        {
            ScopedThreadStartFailure injection(failure);
            auto result = client->register_client_();
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
        }
        EXPECT_EQ(failure.failures.load(), 1);
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::LOCAL_ONLY);
        EXPECT_EQ(client->heartbeat_thread_.get_id(), heartbeat_id);
        EXPECT_FALSE(client->recovery_worker_->recovery_thread_.joinable());
        if (client->async_route_notifier_) {
            EXPECT_FALSE(client->async_route_notifier_->running_.load());
            for (const auto& shard : client->async_route_notifier_->shards_) {
                EXPECT_FALSE(shard->sender_thread.joinable());
            }
        }
        EXPECT_EQ(master_.get_wrapped()
                      .get_master_service()
                      .get_client_manager()
                      .get_client(client->get_client_id()),
                  nullptr);
        ASSERT_TRUE(client->register_client_().has_value());
        EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
        EXPECT_EQ(client->heartbeat_thread_.get_id(), heartbeat_id);
    }
}

#endif

TEST_F(HAIntegrationTest, ReadyDuringRecoveryAndLeaveCancelsWithoutReopening) {
    for (bool shutdown : {false, true}) {
        SCOPED_TRACE(shutdown);
        auto config = lifecycle_config_();
        config.start_local_only = true;
        auto created = P2PClientService::create(config);
        ASSERT_TRUE(created.has_value());
        auto client = *created;
        ASSERT_TRUE(put_data_(client, "blocked-recovery", "value").has_value());
        std::promise<void> entered;
        std::promise<void> release;
        auto released = release.get_future().share();
        client->recovery_worker_->publish_replica_ =
            [&](std::string_view, const UUID&,
                size_t) -> tl::expected<void, ErrorCode> {
            entered.set_value();
            released.wait();
            return {};
        };
        auto registered = client->register_client_();
        if (!registered) {
            release.set_value();
            FAIL() << "Registration failed: " << registered.error();
        }
        auto publication = entered.get_future();
        if (publication.wait_for(std::chrono::seconds(5)) !=
            std::future_status::ready) {
            release.set_value();
            FAIL() << "Recovery did not reach publication";
        }
        EXPECT_EQ(client->get_health_status(), "ONLINE");
        EXPECT_EQ(client->recovery_worker_->get_status(),
                  MetadataRecoveryWorker::Status::RUNNING);
        send_manual_heartbeat_(client);
        auto meta = master_.get_wrapped()
                        .get_master_service()
                        .get_client_manager()
                        .get_client(client->get_client_id());
        EXPECT_TRUE(meta && meta->is_ready());
        auto leaving = std::async(std::launch::async, [&] {
            if (shutdown) {
                client->stop();
            } else {
                EXPECT_TRUE(client->unregister_client().has_value());
            }
        });
        EXPECT_EQ(leaving.wait_for(std::chrono::milliseconds(50)),
                  std::future_status::timeout);
        release.set_value();
        leaving.get();
        EXPECT_EQ(client->get_service_state_(),
                  shutdown ? P2PClientServiceState::STOPPED
                           : P2PClientServiceState::LOCAL_ONLY);
        EXPECT_EQ(client->get_health_status(),
                  shutdown ? "STOPPED" : "LOCAL_ONLY");
        EXPECT_EQ(client->recovery_worker_->get_status(),
                  MetadataRecoveryWorker::Status::CANCELLED);
        EXPECT_EQ(client->heartbeat_thread_.joinable(), !shutdown);
    }
}

TEST_F(HAIntegrationTest, HeartbeatRequestReportsStoredLifecycleState) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    for (auto state :
         {P2PClientServiceState::INITIALIZING, P2PClientServiceState::ONLINE,
          P2PClientServiceState::DEGRADED, P2PClientServiceState::LOCAL_ONLY,
          P2PClientServiceState::STOPPING, P2PClientServiceState::STOPPED}) {
        // Protocol regression: component readiness must not rewrite the report.
        client->service_state_.store(state);
        EXPECT_EQ(client->build_heartbeat_request_().service_state, state);
    }
    client->service_state_.store(P2PClientServiceState::ONLINE);
}

TEST_F(HAIntegrationTest, RemovalResultsReachMasterOnMetricHeartbeat) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    ASSERT_NE(client->get_metrics(), nullptr);
    force_degraded_(client);
    ASSERT_TRUE(put_data_(client, "remove_metric", "value").has_value());
    ASSERT_TRUE(client->remove("remove_metric").has_value());
    ASSERT_FALSE(client->remove("remove_metric").has_value());
    ASSERT_FALSE(client->remove_local("remove_metric").has_value());
    ASSERT_TRUE(put_data_(client, "regex_metric", "value").has_value());
    auto removed = client->remove_by_regex("^regex_metric$");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 1);
    ASSERT_FALSE(client->remove_by_regex("[").has_value());
    ASSERT_TRUE(client->remove_all().has_value());

    auto& master = P2PMasterMetricManager::instance();
    const auto requests = master.get_remove_requests();
    const auto failures = master.get_remove_failures();
    const auto all_requests = master.get_remove_all_requests();
    const auto all_failures = master.get_remove_all_failures();
    const auto regex_requests = master.get_remove_by_regex_requests();
    const auto regex_failures = master.get_remove_by_regex_failures();
    client->metric_sync_heartbeat_count_ = 0;
    for (int i = 1; i < P2PClientService::METRIC_SYNC_FREQ; ++i) {
        const auto req = client->build_heartbeat_request_();
        for (const auto& task : req.tasks) {
            EXPECT_NE(task.type, HeartbeatTaskType::SYNC_CLIENT_METRIC);
        }
    }
    const auto report = client->build_heartbeat_request_();
    auto& rpc = client->get_master_client();

    // An invalid removal sample leaves the heartbeat and other metrics intact.
    auto invalid = report;
    ASSERT_FALSE(invalid.tasks.empty());
    auto* bad = std::get_if<SyncClientMetricParam>(&invalid.tasks.back().param);
    ASSERT_NE(bad, nullptr);
    bad->snapshot.removals.remove_all.failures = 2;
    auto response = rpc.heartbeat(invalid);
    ASSERT_TRUE(response.has_value());
    ASSERT_EQ(response->status, P2PClientStatus::HEALTH);
    ASSERT_FALSE(response->task_results.empty());
    EXPECT_EQ(response->task_results.back().error, ErrorCode::OK);
    EXPECT_EQ(master.get_remove_requests(), requests);
    EXPECT_EQ(master.get_remove_by_regex_requests(), regex_requests);

    ASSERT_TRUE(rpc.heartbeat(report).has_value());
    ASSERT_TRUE(rpc.heartbeat(report).has_value());  // Duplicate report.
    EXPECT_EQ(master.get_remove_requests(), requests + 2);
    EXPECT_EQ(master.get_remove_failures(), failures + 1);
    EXPECT_EQ(master.get_remove_all_requests(), all_requests + 1);
    EXPECT_EQ(master.get_remove_all_failures(), all_failures);
    EXPECT_EQ(master.get_remove_by_regex_requests(), regex_requests + 2);
    EXPECT_EQ(master.get_remove_by_regex_failures(), regex_failures + 1);

    // Only the new single-key failure and empty regex retry contribute.
    ASSERT_FALSE(client->remove("").has_value());
    auto retry = client->remove_by_regex("^regex_metric$");
    ASSERT_TRUE(retry.has_value());
    EXPECT_EQ(*retry, 0);
    client->metric_sync_heartbeat_count_ =
        P2PClientService::METRIC_SYNC_FREQ - 1;
    ASSERT_TRUE(rpc.heartbeat(client->build_heartbeat_request_()).has_value());
    EXPECT_EQ(master.get_remove_requests(), requests + 3);
    EXPECT_EQ(master.get_remove_failures(), failures + 2);
    EXPECT_EQ(master.get_remove_by_regex_requests(), regex_requests + 3);
    EXPECT_EQ(master.get_remove_by_regex_failures(), regex_failures + 1);
    force_recover_(client);
}

TEST_F(HAIntegrationTest, DisabledMetricsSkipRemovalReporting) {
    P2PClientService client("P2PHANDSHAKE", 0, false, {}, false);
    ASSERT_EQ(client.get_metrics(), nullptr);
    auto single = client.remove("");
    ASSERT_FALSE(single.has_value());
    EXPECT_EQ(single.error(), ErrorCode::INVALID_PARAMS);
    auto regex = client.remove_by_regex(".*");
    ASSERT_FALSE(regex.has_value());
    EXPECT_EQ(regex.error(), ErrorCode::INTERNAL_ERROR);
    auto all = client.remove_all();
    ASSERT_FALSE(all.has_value());
    EXPECT_EQ(all.error(), ErrorCode::INTERNAL_ERROR);
    for (int i = 0; i < P2PClientService::METRIC_SYNC_FREQ; ++i) {
        EXPECT_TRUE(client.build_heartbeat_request_().tasks.empty());
    }
}

TEST_F(HAIntegrationTest, RegistrationKeepsItsOriginStateUntilConfirmed) {
    for (auto origin :
         {P2PClientServiceState::INITIALIZING,
          P2PClientServiceState::LOCAL_ONLY, P2PClientServiceState::DEGRADED}) {
        SCOPED_TRACE(ToString(origin));
        StartupMaster endpoint(master_.get_wrapped());
        ASSERT_TRUE(endpoint.start());
        auto config = lifecycle_config_();
        config.master_server_entry = endpoint.address();
        config.start_local_only = origin == P2PClientServiceState::LOCAL_ONLY;
        auto client = std::make_shared<P2PClientService>(
            config.metadata_connstring, config.http_port, false, config.labels);
        if (origin != P2PClientServiceState::INITIALIZING) {
            endpoint.reject_registration_ =
                origin == P2PClientServiceState::DEGRADED;
            ASSERT_EQ(client->init(config), ErrorCode::OK);
            stop_heartbeat_for_manual_events_(client);
            endpoint.heartbeat_calls_ = 0;
            endpoint.reject_registration_ = false;
        }
        auto entered = std::make_shared<std::promise<void>>();
        auto release = std::make_shared<std::promise<void>>();
        auto signalled = std::make_shared<std::atomic<bool>>(false);
        auto released = release->get_future().share();
        endpoint.before_register_ = [entered, released, signalled] {
            if (!signalled->exchange(true)) {
                entered->set_value();
            }
            released.wait();
        };
        auto operation = std::async(std::launch::async, [&] {
            if (origin == P2PClientServiceState::INITIALIZING) {
                return client->init(config);
            }
            auto result = client->register_client_();
            return result ? ErrorCode::OK : result.error();
        });
        auto registration = entered->get_future();
        if (registration.wait_for(std::chrono::seconds(5)) !=
            std::future_status::ready) {
            release->set_value();
            FAIL() << "Registration did not reach Master";
        }
        EXPECT_EQ(client->get_service_state_(), origin);
        EXPECT_EQ(endpoint.heartbeat_calls_.load(), 0);
        release->set_value();
        EXPECT_EQ(operation.get(), ErrorCode::OK);
        EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
        stop_heartbeat_for_manual_events_(client);
    }
}

TEST_F(HAIntegrationTest, DegradationPreservesMasterRegistration) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    auto& manager =
        master_.get_wrapped().get_master_service().get_client_manager();
    auto registered = manager.get_client(client->get_client_id());
    ASSERT_NE(registered, nullptr);
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_EQ(handle_event_(client, ClientEvent::MASTER_UNREACHABLE),
                  ErrorCode::OK);
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::DEGRADED);
        EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
        EXPECT_EQ(manager.get_client(client->get_client_id()), registered);
    }
    client->stop();
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
}

TEST_F(HAIntegrationTest, ManualLeaveAndOnlineStopEachOwnOneUnregister) {
    for (bool stop_directly : {false, true}) {
        StartupMaster endpoint(master_.get_wrapped());
        ASSERT_TRUE(endpoint.start());
        auto config = lifecycle_config_();
        config.master_server_entry = endpoint.address();
        auto created = P2PClientService::create(config);
        ASSERT_TRUE(created.has_value());
        auto client = *created;
        stop_heartbeat_for_manual_events_(client);
        endpoint.reject_unregistration_ = true;
        if (!stop_directly) {
            EXPECT_FALSE(client->unregister_client().has_value());
            EXPECT_EQ(client->get_service_state_(),
                      P2PClientServiceState::LOCAL_ONLY);
            EXPECT_TRUE(client->unregister_client().has_value());
        }
        client->stop();
        client->stop();
        EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
        EXPECT_FALSE(client->heartbeat_thread_.joinable());
        EXPECT_FALSE(client->client_rpc_service_->is_ready());
        EXPECT_EQ(endpoint.unregistration_calls_.load(), 1);
    }
}

TEST_F(HAIntegrationTest, MissingRegistrationSuspendsMetadataUntilConfirmed) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.async_sender_thread_count = 1;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    auto& master = master_.get_wrapped().get_master_service();
    ASSERT_TRUE(master.unregister_client(client->get_client_id()).has_value());
    auto response = master.heartbeat(client->build_heartbeat_request_());
    ASSERT_TRUE(response.has_value());
    ASSERT_EQ(response->status, P2PClientStatus::UNDEFINED);

    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    endpoint.before_register_ = [&] {
        entered.set_value();
        released.wait();
    };
    auto joining = std::async(std::launch::async, [&] {
        return handle_event_(client, ClientEvent::REGISTRATION_REQUIRED);
    });
    if (entered.get_future().wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        release.set_value();
        FAIL() << "Re-registration did not reach Master";
    }
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    EXPECT_FALSE(client->async_route_notifier_->running_.load());
    EXPECT_TRUE(put_data_(client, "registration-gap", "value").has_value());
    EXPECT_FALSE(master.get_read_route("registration-gap").has_value());
    release.set_value();
    EXPECT_EQ(joining.get(), ErrorCode::OK);
    handle_healthy_master_(client);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_TRUE(client->async_route_notifier_->running_.load());
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!master.get_read_route("registration-gap").has_value() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(master.get_read_route("registration-gap").has_value());
}

TEST_F(HAIntegrationTest, RegistrationRetriesDoNotUnregister) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    endpoint.reject_registration_ = true;
    EXPECT_NE(handle_event_(client, ClientEvent::REGISTRATION_REQUIRED),
              ErrorCode::OK);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
    EXPECT_NE(handle_event_(client, ClientEvent::HEARTBEAT_HEALTHY),
              ErrorCode::OK);
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
    endpoint.reject_registration_ = false;
    ASSERT_EQ(handle_event_(client, ClientEvent::HEARTBEAT_HEALTHY),
              ErrorCode::OK);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
}

TEST_F(HAIntegrationTest, StoppingRejectsLateEventsBeforeResourcesAreReleased) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    std::optional<InflightTracker::Guard> call{
        client->acquire_inflight_guard_()};
    auto stopped = std::async(std::launch::async, [&] { client->stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (client->get_service_state_() != P2PClientServiceState::STOPPING &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(client->get_health_status(), "STOPPING");
    EXPECT_FALSE(client->register_client_().has_value());
    const auto registered_view = client->view_version_.load();
    P2PHeartbeatResponse late;
    late.status = P2PClientStatus::HEALTH;
    late.view_version = registered_view + 1;
    EXPECT_EQ(client->handle_heartbeat_response_(late),
              ClientEvent::HEARTBEAT_HEALTHY);
    EXPECT_EQ(client->view_version_.load(), registered_view);
    for (auto event :
         {ClientEvent::MASTER_UNREACHABLE, ClientEvent::REGISTRATION_REQUIRED,
          ClientEvent::HEARTBEAT_HEALTHY}) {
        (void)handle_event_(client, event);
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::STOPPING);
    }
    call.reset();
    stopped.get();
    EXPECT_EQ(client->get_health_status(), "STOPPED");
    EXPECT_EQ(client->handle_heartbeat_response_(late),
              ClientEvent::HEARTBEAT_HEALTHY);
    EXPECT_EQ(client->view_version_.load(), registered_view);
    EXPECT_EQ(handle_event_(client, ClientEvent::REGISTRATION_REQUIRED),
              ErrorCode::OK);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
    EXPECT_FALSE(client->heartbeat_thread_.joinable());
}

TEST_F(HAIntegrationTest, HealthyHeartbeatAdvancesViewWithoutReregistering) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    endpoint.forward_heartbeats_ = true;
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    ASSERT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);

    // Simulate promotions that preserve the registered client and its tiers.
    auto response = client->get_master_client().heartbeat(
        client->build_heartbeat_request_());
    ASSERT_TRUE(response.has_value());
    ASSERT_EQ(response->status, P2PClientStatus::HEALTH);
    const auto first = response->view_version + 1;
    const auto second = first + 1;
    auto check_view = [&](ViewVersionId reported, ViewVersionId expected) {
        response->view_version = reported;
        auto event = client->handle_heartbeat_response_(*response);
        ASSERT_EQ(event, ClientEvent::HEARTBEAT_HEALTHY);
        EXPECT_EQ(handle_event_(client, *event), ErrorCode::OK);
        EXPECT_EQ(client->view_version_.load(), expected);
    };
    check_view(first, first);
    check_view(first, first);  // Same view.
    check_view(second, second);
    check_view(first, second);  // Late reply from the previous master.

    ASSERT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    auto current = client->register_client_();
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(*current, second);
    EXPECT_EQ(endpoint.registration_calls_.load(), 1);
    EXPECT_EQ(client->recovery_worker_->get_status(),
              MetadataRecoveryWorker::Status::IDLE);
}

TEST_F(HAIntegrationTest, HeartbeatRespectsRegistrationRequirements) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    P2PHeartbeatResponse response;
    const auto registered_view = client->view_version_.load();
    response.view_version = registered_view;
    response.status = P2PClientStatus::HEALTH;
    EXPECT_EQ(client->handle_heartbeat_response_(response),
              ClientEvent::HEARTBEAT_HEALTHY);
    ++response.view_version;
    client->service_state_.store(P2PClientServiceState::DEGRADED);
    EXPECT_EQ(client->handle_heartbeat_response_(response),
              ClientEvent::HEARTBEAT_HEALTHY);
    EXPECT_EQ(client->view_version_.load(), registered_view);
    response.status = P2PClientStatus::UNDEFINED;
    EXPECT_EQ(client->handle_heartbeat_response_(response),
              ClientEvent::REGISTRATION_REQUIRED);
    EXPECT_EQ(client->view_version_.load(), registered_view);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    EXPECT_EQ(client->recovery_worker_->get_status(),
              MetadataRecoveryWorker::Status::IDLE);
    client->service_state_.store(P2PClientServiceState::ONLINE);
    EXPECT_EQ(client->handle_heartbeat_response_(response),
              ClientEvent::REGISTRATION_REQUIRED);
    EXPECT_EQ(client->view_version_.load(), registered_view);

    HeartbeatTaskResult task;
    task.type = HeartbeatTaskType::SYNC_SEGMENT_META;
    task.detail =
        SyncSegmentMetaResult{{{GenerateUuid(), ErrorCode::INVALID_PARAMS}}};
    response.task_results = {task};
    response.status = P2PClientStatus::HEALTH;
    EXPECT_EQ(client->handle_heartbeat_response_(response),
              ClientEvent::HEARTBEAT_HEALTHY);
    const auto accepted_view = response.view_version;
    EXPECT_EQ(client->view_version_.load(), accepted_view);

    // A later task must not cancel the registration request.
    response.task_results.push_back(task);
    auto& sub = std::get<SyncSegmentMetaResult>(response.task_results[0].detail)
                    .sub_results[0];
    sub.error = ErrorCode::SEGMENT_NOT_FOUND;
    ++response.view_version;
    const auto event = client->handle_heartbeat_response_(response);
    ASSERT_EQ(event, ClientEvent::REGISTRATION_REQUIRED);
    EXPECT_EQ(client->view_version_.load(), accepted_view);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    ASSERT_EQ(handle_event_(client, *event), ErrorCode::OK);
    EXPECT_EQ(client->view_version_.load(), registered_view);

    response.task_results.clear();
    for (auto status :
         {P2PClientStatus::DISCONNECTION, P2PClientStatus::CRASHED,
          static_cast<P2PClientStatus>(-1)}) {
        response.status = status;
        EXPECT_FALSE(client->handle_heartbeat_response_(response).has_value());
        EXPECT_EQ(client->view_version_.load(), registered_view);
    }
}

TEST_F(HAIntegrationTest, ClientEventWaitsForLifecycleLockAndHonorsLocalOnly) {
    auto config = lifecycle_config_();
    config.start_local_only = true;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    std::future<ErrorCode> event;
    {
        MutexLocker lk(&client->lifecycle_mutex_);
        event = std::async(std::launch::async, [&] {
            return handle_event_(client, ClientEvent::REGISTRATION_REQUIRED);
        });
        EXPECT_EQ(event.wait_for(std::chrono::milliseconds(100)),
                  std::future_status::timeout);
    }
    EXPECT_EQ(event.get(), ErrorCode::OK);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::LOCAL_ONLY);
    EXPECT_EQ(client->master_client_.client_accessor_.get_client_pool(),
              nullptr);
}

TEST_F(HAIntegrationTest, DiscoveryAdapterConvertsProviderExceptions) {
    auto config = lifecycle_config_();
    config.start_local_only = true;
    config.master_server_entry = "redis://test";
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    auto discovery = std::make_unique<FixedMasterView>(master_address_);
    discovery->throw_once_ = true;
    MutexLocker lk(&client->lifecycle_mutex_);
    client->master_view_ = std::move(discovery);
    client->master_view_entry_ = config.master_server_entry;
    std::string address;
    EXPECT_EQ(
        client->resolve_master_address_(config.master_server_entry, address),
        ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(
        client->resolve_master_address_(config.master_server_entry, address),
        ErrorCode::OK);
    EXPECT_EQ(address, master_address_);
}

TEST_F(HAIntegrationTest, HeartbeatRecoversAfterDiscoveryAdapterFailure) {
    auto config = lifecycle_config_();
    config.master_server_entry = "redis://127.0.0.1:0";
    config.redis_db_index = -1;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    auto discovery = std::make_unique<FixedMasterView>(master_address_);
    auto* observed = discovery.get();
    observed->throw_once_ = true;
    client->master_view_ = std::move(discovery);
    client->master_view_entry_ = config.master_server_entry;
    {
        MutexLocker lk(&client->lifecycle_mutex_);
        ASSERT_EQ(client->start_heartbeat_(), ErrorCode::OK);
    }
    // Exercise the unchanged ten-failure threshold through the real loop.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(25);
    while (client->get_service_state_() != P2PClientServiceState::ONLINE &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    stop_heartbeat_for_manual_events_(client);
    EXPECT_GE(observed->lookups_.load(), 2);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    ASSERT_NE(client->get_metrics(), nullptr);
    EXPECT_GT(client->get_metrics()->heartbeat_send_failures.value(), 0);
}

TEST_F(HAIntegrationTest,
       SuccessfulReconnectImmediatelyProbesAndResetsFailures) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    endpoint.heartbeat_calls_ = 0;
    ASSERT_NE(client->get_metrics(), nullptr);
    auto& failures = client->get_metrics()->heartbeat_send_failures;
    const auto before = failures.value();
    {
        std::lock_guard<std::mutex> lk(endpoint.history_mutex_);
        endpoint.connection_times_.clear();
        endpoint.heartbeat_times_.clear();
    }
    {
        MutexLocker lk(&client->lifecycle_mutex_);
        ASSERT_EQ(client->start_heartbeat_(), ErrorCode::OK);
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (endpoint.heartbeat_calls_.load() < 12 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    stop_heartbeat_for_manual_events_(client);
    std::lock_guard<std::mutex> lk(endpoint.history_mutex_);
    ASSERT_GE(endpoint.heartbeat_times_.size(), 12);
    ASSERT_EQ(endpoint.connection_times_.size(), 1);
    EXPECT_EQ(failures.value(), before + endpoint.heartbeat_calls_.load());
    EXPECT_LT(endpoint.heartbeat_times_[10] - endpoint.connection_times_[0],
              std::chrono::milliseconds(500));
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
}

TEST_F(HAIntegrationTest, LocalOnlyWaitResetsHeartbeatFailureStreak) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (endpoint.heartbeat_calls_.load() < 8 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GE(endpoint.heartbeat_calls_.load(), 8);
    ASSERT_TRUE(client->unregister_client().has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    const auto failures_before_rejoin = endpoint.heartbeat_calls_.load();
    ASSERT_TRUE(client->register_client_().has_value());
    size_t connections;
    {
        std::lock_guard<std::mutex> lk(endpoint.history_mutex_);
        connections = endpoint.connection_times_.size();
    }
    const auto rejoin_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (endpoint.heartbeat_calls_.load() < failures_before_rejoin + 3 &&
           std::chrono::steady_clock::now() < rejoin_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    stop_heartbeat_for_manual_events_(client);
    EXPECT_GE(endpoint.heartbeat_calls_.load(), failures_before_rejoin + 3);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    std::lock_guard<std::mutex> lk(endpoint.history_mutex_);
    EXPECT_EQ(endpoint.connection_times_.size(), connections);
}

TEST_F(HAIntegrationTest, HeartbeatTimeoutCountsOneSendFailure) {
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    StartupMaster endpoint(master_.get_wrapped());
    endpoint.forward_heartbeats_ = true;
    endpoint.before_heartbeat_ = [&] {
        if (endpoint.heartbeat_calls_.load() == 1) {
            entered.set_value();
            released.wait_for(std::chrono::seconds(10));
        }
    };
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.heartbeat_rpc_timeout_ms = 1000;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    if (entered.get_future().wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        release.set_value();
        FAIL() << "Heartbeat did not reach Master";
    }
    // The heartbeat holds the lifecycle lock until the RPC times out.
    stop_heartbeat_for_manual_events_(client);
    release.set_value();
    ASSERT_NE(client->get_metrics(), nullptr);
    EXPECT_EQ(client->get_metrics()->heartbeat_send_failures.value(), 1);
}

TEST_F(HAIntegrationTest, HeartbeatResponseCompletesBeforeUnregister) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.start_local_only = true;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    ASSERT_NE(client->get_metrics(), nullptr);
    auto& failures = client->get_metrics()->heartbeat_send_failures;
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    std::atomic<bool> signalled{false};
    endpoint.forward_heartbeats_ = true;
    endpoint.before_heartbeat_ = [&] {
        if (!signalled.exchange(true)) {
            entered.set_value();
        }
        released.wait();
    };
    ASSERT_TRUE(client->register_client_().has_value());
    if (entered.get_future().wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
        release.set_value();
        FAIL() << "Heartbeat did not reach Master";
    }
    EXPECT_EQ(failures.value(), 0);
    auto leaving = std::async(std::launch::async,
                              [&] { return client->unregister_client(); });
    EXPECT_EQ(leaving.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    release.set_value();
    EXPECT_TRUE(leaving.get().has_value());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::LOCAL_ONLY);
    EXPECT_TRUE(client->heartbeat_thread_.joinable());
    EXPECT_EQ(failures.value(), 0);
}

TEST_F(HAIntegrationTest, RealPutDrainsWhileWaitingForPoolAllocation) {
    for (const bool with_metadata : {false, true}) {
        SCOPED_TRACE(with_metadata);
        auto config = lifecycle_config_();
        config.enable_metric_collection = true;
        auto real = RealClient::create();
        ASSERT_EQ(real->setup(config), 0);
        auto client = RealClientTestHelper::native_client(*real);
        ASSERT_NE(client, nullptr);
        ASSERT_NE(client->get_metrics(), nullptr);
        ASSERT_TRUE(WaitForRoutableClient(client->get_master_client(),
                                          client->get_client_id()));
        const auto& pool = client->local_buffer_allocator_;
        ASSERT_NE(pool, nullptr);
        ASSERT_NE(pool->allocator_, nullptr);
        auto& metrics = client->get_metrics()->total_request;

        // A gauge alone cannot detect two sequential admissions.
        auto& tracker = client->local_inflight_tracker_;
        std::atomic<int> entries{0};
        const auto record = tracker.on_entering_;
        tracker.on_entering_ = [&] {
            ++entries;
            record();
        };

        // Block the real allocation, without adding a production test hook.
        std::unique_lock<Mutex> pause(pool->allocator_->mutex_);
        const std::string value = "write after admission";
        const std::string prefix = "metadata";
        auto write = std::async(std::launch::async, [&] {
            if (!with_metadata) {
                return real->put("blocked_alloc", value, local_write_config_());
            }
            auto written = real->batch_put_with_metadata(
                {"blocked_metadata"}, {prefix}, {value}, local_write_config_());
            EXPECT_EQ(written.size(), 1u);
            return written.empty() ? -1 : written.front();
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (metrics.inflight.value() != 1 &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        EXPECT_EQ(metrics.inflight.value(), 1);
        auto close = std::async(std::launch::async,
                                [&] { return real->tear_down_all(); });
        const auto stop_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (tracker.is_running() &&
               std::chrono::steady_clock::now() < stop_deadline) {
            std::this_thread::yield();
        }
        EXPECT_FALSE(tracker.is_running());
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::STOPPING);
        EXPECT_EQ(close.wait_for(std::chrono::milliseconds(0)),
                  std::future_status::timeout);
        EXPECT_EQ(tracker.inflight(), 1);
        // Release the allocator even if a regression blocks late requests.
        auto late = std::async(std::launch::async, [&] {
            EXPECT_EQ(real->get_service_state(), "");
            return real->put("late", value, local_write_config_());
        });
        EXPECT_EQ(late.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        pause.unlock();
        EXPECT_EQ(late.get(), ToInt(ErrorCode::SHUTTING_DOWN));
        EXPECT_EQ(write.get(), 0);
        EXPECT_EQ(close.get(), 0);
        tracker.on_entering_ = record;
        EXPECT_EQ(entries.load(), 1);
        EXPECT_EQ(metrics.inflight.value(), 0);
        EXPECT_EQ(metrics.put_requests.value(), 1);
        EXPECT_EQ(metrics.put_bytes.value(),
                  value.size() + (with_metadata ? prefix.size() : 0));
        EXPECT_EQ(tracker.inflight(), 0);
    }
}

TEST_F(HAIntegrationTest, StopReleasesLifecycleLockBeforeJoiningHttp) {
    auto config = lifecycle_config_();
    config.enable_http_server = true;
    config.http_port = 0;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    const auto base =
        "http://127.0.0.1:" + std::to_string(client->get_http_port());
    std::optional<InflightTracker::Guard> request{
        client->acquire_inflight_guard_()};
    auto stopped = std::async(std::launch::async, [&] { client->stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (client->local_inflight_tracker_.is_running() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(client->local_inflight_tracker_.is_running());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPING);
    auto late = std::async(std::launch::async, [&] {
        coro_http::coro_http_client http;
        const auto type = coro_http::req_content_type::octet_stream;
        EXPECT_EQ(http.post(base + "/register", "", type).status, 503);
        EXPECT_EQ(http.get(base + "/get?key=late").status, 503);
        EXPECT_EQ(http.post(base + "/put?key=late", "x", type).status, 503);
        auto read = client->get("late");
        ASSERT_FALSE(read);
        EXPECT_EQ(read.error(), ErrorCode::SHUTTING_DOWN);
    });
    EXPECT_EQ(late.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(client->local_inflight_tracker_.inflight(), 1);
    // Unblock Stop before joining a late request even on timeout.
    request.reset();
    late.get();
    stopped.get();
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
}

TEST_F(HAIntegrationTest, MissingMasterPoolReturnsRpcErrors) {
    P2PMasterClient client(GenerateUuid());
    P2PHeartbeatRequest heartbeat;
    auto result = client.heartbeat(heartbeat);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
    auto single = client.exist_key("no_pool");
    ASSERT_FALSE(single.has_value());
    EXPECT_EQ(single.error(), ErrorCode::RPC_FAIL);
    auto batch = client.batch_exist_key({"first", "second"});
    ASSERT_EQ(batch.size(), 2);
    for (const auto& entry : batch) {
        ASSERT_FALSE(entry.has_value());
        EXPECT_EQ(entry.error(), ErrorCode::RPC_FAIL);
    }
    EXPECT_TRUE(client.batch_exist_key({}).empty());
}

TEST_F(HAIntegrationTest, ServiceStateSurvivesHeartbeatFailureAndReplyLoss) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.async_sender_thread_count = 1;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    auto meta = master_.get_wrapped()
                    .get_master_service()
                    .get_client_manager()
                    .get_client(client->get_client_id());
    ASSERT_NE(meta, nullptr);
    EXPECT_FALSE(meta->is_ready());
    auto failed = client->get_master_client().heartbeat(
        client->build_heartbeat_request_());
    EXPECT_FALSE(failed.has_value());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_FALSE(meta->is_ready());

    endpoint.forward_heartbeats_ = true;
    endpoint.lose_heartbeat_reply_ = true;
    auto lost = client->get_master_client().heartbeat(
        client->build_heartbeat_request_());
    EXPECT_FALSE(lost.has_value());
    EXPECT_TRUE(meta->is_ready());
    EXPECT_TRUE(client->async_route_notifier_->running_.load());
    endpoint.lose_heartbeat_reply_ = false;
    EXPECT_TRUE(client->get_master_client()
                    .heartbeat(client->build_heartbeat_request_())
                    .has_value());
    EXPECT_TRUE(meta->is_ready());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
}

TEST_F(HAIntegrationTest, DiscoveryFailureStartsDegradedWithoutRpcPool) {
    auto config = lifecycle_config_();
    config.master_server_entry = "redis://127.0.0.1:0";
    // Fail discovery before any network connection, with or without Redis.
    config.redis_db_index = -1;
    auto real = RealClient::create();
    ASSERT_EQ(real->setup(config), 0);
    auto client = RealClientTestHelper::native_client(*real);
    ASSERT_NE(client, nullptr);
    stop_heartbeat_for_manual_events_(client);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    EXPECT_EQ(real->get_service_state(), "DEGRADED");
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_TRUE(client->client_rpc_service_->is_ready());
    EXPECT_EQ(client->master_client_.client_accessor_.get_client_pool(),
              nullptr);
    auto result =
        client->master_client_.heartbeat(client->build_heartbeat_request_());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(HAIntegrationTest, MasterInternalErrorStillAllowsDegradedStartup) {
    StartupMaster endpoint(master_.get_wrapped());
    endpoint.reject_registration_ = true;
    endpoint.registration_error_ = ErrorCode::INTERNAL_ERROR;
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    EXPECT_TRUE(client->heartbeat_thread_.joinable());
    ASSERT_TRUE(put_data_(client, "initial-master-error", "value").has_value());
}

TEST_F(HAIntegrationTest, InitialRegistrationFailureRetriesFromHeartbeat) {
    // Cover both an absent registration (UNDEFINED heartbeat) and a lost reply
    // after the master accepted it (HEALTH while Service has not entered
    // ONLINE).
    for (bool lost_reply : {false, true}) {
        SCOPED_TRACE(lost_reply);
        StartupMaster endpoint(master_.get_wrapped());
        endpoint.reject_registration_ = !lost_reply;
        endpoint.lose_registration_reply_ = lost_reply;
        ASSERT_TRUE(endpoint.start());
        auto config = lifecycle_config_();
        config.master_server_entry = endpoint.address();
        config.async_sender_thread_count = 1;
        auto created = P2PClientService::create(config);
        ASSERT_TRUE(created.has_value());
        auto client = *created;
        stop_heartbeat_for_manual_events_(client);
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::DEGRADED);
        EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
        EXPECT_EQ(client->build_heartbeat_request_().service_state,
                  P2PClientServiceState::DEGRADED);
        EXPECT_FALSE(client->async_route_notifier_->running_.load());
        EXPECT_FALSE(client->recovery_worker_->recovery_thread_.joinable());

        endpoint.reject_registration_ = false;
        endpoint.lose_registration_reply_ = false;
        handle_healthy_master_(client);
        EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
        // The heartbeat worker must not start a second heartbeat thread.
        EXPECT_FALSE(client->heartbeat_thread_.joinable());
        auto meta = master_.get_wrapped()
                        .get_master_service()
                        .get_client_manager()
                        .get_client(client->get_client_id());
        ASSERT_NE(meta, nullptr);
        EXPECT_TRUE(meta->is_ready());
    }
}

TEST_F(HAIntegrationTest, LostReregistrationReplyKeepsServiceDegraded) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.async_sender_thread_count = 1;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    auto& master = master_.get_wrapped().get_master_service();
    ASSERT_TRUE(master.unregister_client(client->get_client_id()).has_value());
    endpoint.lose_registration_reply_ = true;
    handle_one_heartbeat_(client);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    auto meta = master.get_client_manager().get_client(client->get_client_id());
    ASSERT_NE(meta, nullptr);
    EXPECT_FALSE(meta->is_ready());
    EXPECT_FALSE(client->async_route_notifier_->running_.load());
    endpoint.lose_registration_reply_ = false;
    handle_healthy_master_(client);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_TRUE(meta->is_ready());
}

TEST_F(HAIntegrationTest, LocalOnlyParksHeartbeatAndRejoinUsesSameThread) {
    StartupMaster endpoint(master_.get_wrapped());
    endpoint.forward_heartbeats_ = true;
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    const auto heartbeat_id = client->heartbeat_thread_.get_id();
    ASSERT_NE(heartbeat_id, std::thread::id{});
    ASSERT_TRUE(client->unregister_client().has_value());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::LOCAL_ONLY);
    const auto heartbeats = endpoint.heartbeat_calls_.load();
    const auto registrations = endpoint.registration_calls_.load();
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_EQ(endpoint.heartbeat_calls_.load(), heartbeats);
    EXPECT_EQ(endpoint.registration_calls_.load(), registrations);
    EXPECT_EQ(client->heartbeat_thread_.get_id(), heartbeat_id);
    EXPECT_EQ(master_.get_wrapped()
                  .get_master_service()
                  .get_client_manager()
                  .get_client(client->get_client_id()),
              nullptr);
    ASSERT_TRUE(client->register_client_().has_value());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_EQ(client->heartbeat_thread_.get_id(), heartbeat_id);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (endpoint.heartbeat_calls_.load() == heartbeats &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_GT(endpoint.heartbeat_calls_.load(), heartbeats);
    ASSERT_TRUE(client->register_client_().has_value());
    EXPECT_EQ(client->heartbeat_thread_.get_id(), heartbeat_id);
    client->stop();
    EXPECT_FALSE(client->heartbeat_thread_.joinable());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
    client->destroy();
    client->stop();
    client->destroy();
}

TEST_F(HAIntegrationTest, RegistrationRpcHasNoLifecycleSideEffects) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    ASSERT_TRUE(client->get_master_client()
                    .unregister_client(client->get_client_id())
                    .has_value());
    {
        MutexLocker lk(&client->lifecycle_mutex_);
        ASSERT_TRUE(client->inner_register_client_().has_value());
    }
    EXPECT_FALSE(client->recovery_worker_->recovery_thread_.joinable());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_FALSE(client->heartbeat_thread_.joinable());
}

TEST_F(HAIntegrationTest, MemcpyLocalModePublishesForwardTransferEndpoints) {
    auto config = lifecycle_config_();
    config.start_local_only = true;
    config.transfer_direction_mode = TransferDirectionMode::FORWARD;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    ASSERT_TRUE(put_data_(client, "forward-source", "value").has_value());
    auto& rpc = *client->client_rpc_service_;
    auto pin = rpc.pin_key({"forward-source", std::nullopt});
    ASSERT_TRUE(pin.has_value());
    EXPECT_FALSE(pin->remote_buffer.segment_endpoint.empty());
    EXPECT_EQ(pin->remote_buffer.segment_endpoint, client->te_endpoint_);
    EXPECT_TRUE(
        rpc.unpin_key({"forward-source", pin->read_operation_id}).has_value());
    auto write = rpc.pre_write({"forward-destination", 5, std::nullopt});
    ASSERT_TRUE(write.has_value());
    EXPECT_FALSE(write->remote_buffer.segment_endpoint.empty());
    EXPECT_EQ(write->remote_buffer.segment_endpoint, client->te_endpoint_);
    EXPECT_TRUE(
        rpc.write_revoke({"forward-destination", write->write_operation_id})
            .has_value());
}

TEST_F(HAIntegrationTest, PeerAdmissionDoesNotDependOnServiceMode) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    client->recovery_worker_->stop();
    for (auto state :
         {P2PClientServiceState::ONLINE, P2PClientServiceState::DEGRADED,
          P2PClientServiceState::LOCAL_ONLY}) {
        // Background recovery is stopped so each state remains deterministic.
        client->service_state_.store(state);
        auto prewrite = client->client_rpc_service_->pre_write(
            {"peer_admission_ha", 64, std::nullopt});
        EXPECT_TRUE(prewrite.has_value()) << ToString(state);
        if (prewrite) {
            EXPECT_TRUE(client->client_rpc_service_
                            ->write_revoke({"peer_admission_ha",
                                            prewrite->write_operation_id})
                            .has_value());
        }
    }
    // Restore the actual lifecycle mode after the isolated peer-admission
    // checks.
    client->service_state_.store(P2PClientServiceState::ONLINE);
}

TEST_F(HAIntegrationTest, StopEventReportsFailureAfterCompletingCleanup) {
    StartupMaster endpoint(master_.get_wrapped());
    endpoint.reject_unregistration_ = true;
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    EXPECT_EQ(handle_event_(client, ClientEvent::STOP_REQUESTED),
              ErrorCode::RPC_FAIL);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
    EXPECT_FALSE(client->heartbeat_thread_.joinable());
    EXPECT_FALSE(client->client_rpc_service_->is_ready());
    EXPECT_FALSE(client->local_inflight_tracker_.is_running());
    EXPECT_EQ(handle_event_(client, ClientEvent::STOP_REQUESTED),
              ErrorCode::OK);
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 1);
}

TEST_F(HAIntegrationTest, ConcurrentStopWaitsForOneShutdown) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    std::optional<InflightTracker::Guard> request{
        client->acquire_inflight_guard_()};
    auto first = std::async(std::launch::async, [&] { client->stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (client->get_service_state_() != P2PClientServiceState::STOPPING &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPING);
    auto second = std::async(std::launch::async, [&] { client->stop(); });
    EXPECT_EQ(first.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    EXPECT_EQ(second.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    request.reset();
    first.get();
    second.get();
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 1);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);
    EXPECT_FALSE(client->heartbeat_thread_.joinable());
}

TEST_F(HAIntegrationTest, ClientEventsAreExplicitAndIdempotentAcrossStates) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.start_local_only = true;
    config.master_server_entry = endpoint.address();
    auto client = std::make_shared<P2PClientService>(
        config.metadata_connstring, config.http_port, false, config.labels);
    EXPECT_EQ(handle_event_(client, ClientEvent::REGISTER_REQUESTED),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(handle_event_(client, ClientEvent::UNREGISTER_REQUESTED),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_EQ(client->init(config), ErrorCode::OK);
    stop_heartbeat_for_manual_events_(client);
    for (auto event :
         {ClientEvent::HEARTBEAT_HEALTHY, ClientEvent::MASTER_UNREACHABLE,
          ClientEvent::REGISTRATION_REQUIRED,
          ClientEvent::UNREGISTER_REQUESTED}) {
        EXPECT_EQ(handle_event_(client, event), ErrorCode::OK);
        EXPECT_EQ(client->get_service_state_(),
                  P2PClientServiceState::LOCAL_ONLY);
    }
    EXPECT_EQ(endpoint.registration_calls_.load(), 0);
    ASSERT_EQ(handle_event_(client, ClientEvent::REGISTER_REQUESTED),
              ErrorCode::OK);
    const auto registrations = endpoint.registration_calls_.load();
    EXPECT_EQ(handle_event_(client, ClientEvent::REGISTER_REQUESTED),
              ErrorCode::OK);
    EXPECT_EQ(handle_event_(client, ClientEvent::HEARTBEAT_HEALTHY),
              ErrorCode::OK);
    EXPECT_EQ(endpoint.registration_calls_.load(), registrations);
    EXPECT_EQ(handle_event_(client, ClientEvent::MASTER_UNREACHABLE),
              ErrorCode::OK);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::DEGRADED);
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
    EXPECT_EQ(handle_event_(client, ClientEvent::HEARTBEAT_HEALTHY),
              ErrorCode::OK);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::ONLINE);
    client->stop();
    EXPECT_EQ(handle_event_(client, ClientEvent::REGISTER_REQUESTED),
              ErrorCode::SHUTTING_DOWN);
    EXPECT_EQ(handle_event_(client, ClientEvent::UNREGISTER_REQUESTED),
              ErrorCode::SHUTTING_DOWN);
    EXPECT_EQ(handle_event_(client, ClientEvent::HEARTBEAT_HEALTHY),
              ErrorCode::OK);
    EXPECT_EQ(handle_event_(client, ClientEvent::STOP_REQUESTED),
              ErrorCode::OK);
    EXPECT_EQ(endpoint.unregistration_calls_.load(), 1);
}

TEST_F(HAIntegrationTest, StopWaitsForCallsBeforeSequentialDestroy) {
    auto created = P2PClientService::create(lifecycle_config_());
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    EXPECT_TRUE(client->client_rpc_service_->is_ready());
    auto& rpc = *client->client_rpc_service_;
    auto prewrite = rpc.pre_write({"concurrent_close", 64, std::nullopt});
    ASSERT_TRUE(prewrite.has_value());
    std::optional<InflightTracker::Guard> local_call{
        client->acquire_inflight_guard_()};
    std::optional<InflightTracker::Guard> completion_call{
        rpc.finish_op_tracker_.enter()};
    ASSERT_TRUE(local_call->is_valid());
    ASSERT_TRUE(completion_call->is_valid());
    auto stopped = std::async(std::launch::async, [client] { client->stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (client->local_inflight_tracker_.is_running() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(client->local_inflight_tracker_.is_running());
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPING);
    EXPECT_TRUE(rpc.is_ready());
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    // Lifecycle reports that cleanup is still in progress.
    EXPECT_EQ(client->get_health_status(), "STOPPING");
    auto registration = client->register_client_();
    EXPECT_FALSE(registration.has_value());
    if (!registration) {
        EXPECT_EQ(registration.error(), ErrorCode::SHUTTING_DOWN);
    }
    auto unregistration = client->unregister_client();
    EXPECT_FALSE(unregistration.has_value());
    if (!unregistration) {
        EXPECT_EQ(unregistration.error(), ErrorCode::SHUTTING_DOWN);
    }
    local_call.reset();
    const auto peer_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (rpc.is_ready() && std::chrono::steady_clock::now() < peer_deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(rpc.is_ready());
    EXPECT_EQ(master_.get_wrapped()
                  .get_master_service()
                  .get_client_manager()
                  .get_client(client->get_client_id()),
              nullptr);
    auto rejected = rpc.pre_write({"after_close", 64, std::nullopt});
    EXPECT_FALSE(rejected.has_value());
    if (!rejected) {
        EXPECT_EQ(rejected.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    EXPECT_TRUE(
        rpc.write_revoke({"concurrent_close", prewrite->write_operation_id})
            .has_value());
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    // The outstanding completion handler still owns access to DataManager.
    completion_call.reset();
    stopped.get();
    EXPECT_EQ(client->get_health_status(), "STOPPED");
    client->destroy();
    EXPECT_EQ(client->data_manager_, nullptr);
    EXPECT_FALSE(client->client_rpc_service_.has_value());
    EXPECT_EQ(client->client_rpc_server_, nullptr);
    client->stop();
    client->destroy();
}

TEST_F(HAIntegrationTest, StopJoinsMetricReaderBeforeDestroy) {
    auto config = lifecycle_config_();
    config.start_local_only = true;
    config.metric_report_interval_seconds = 0;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    // Retain metrics so its destructor cannot supply the missing Stop join.
    auto metrics = client->metrics_;
    ASSERT_NE(metrics, nullptr);

    struct Gate {
        std::promise<void> entered;
        std::promise<void> release;
        std::shared_future<void> released = release.get_future().share();
        std::atomic<bool> armed{false};
        std::atomic<bool> signaled{false};
    };
    auto gate = std::make_shared<Gate>();
    auto entered = gate->entered.get_future();
    // RegisterTier polls once during initialization. Block only the subsequent
    // read from the real reporting thread, with no sleeps used to create
    // overlap.
    metrics->tier_metric->register_tier(
        UUID{0xdeadbeef, 0xbeefdead}, "shutdown_gate", MemoryType::DRAM, 0, 1,
        [gate] {
            if (gate->armed.load()) {
                if (!gate->signaled.exchange(true)) gate->entered.set_value();
                gate->released.wait();
            }
            return size_t{0};
        });
    gate->armed = true;
    metrics->start_metric_reporting(1);
    if (entered.wait_for(std::chrono::seconds(3)) !=
        std::future_status::ready) {
        gate->release.set_value();
        metrics->stop_metric_reporting();
        FAIL() << "Metrics reporter did not enter the usage callback";
    }

    auto stopped = std::async(std::launch::async, [client] { client->stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (client->get_service_state_() == P2PClientServiceState::LOCAL_ONLY &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPING);
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    gate->release.set_value();
    stopped.get();
    EXPECT_EQ(metrics->get_reporting_interval(), 0u);
    EXPECT_EQ(client->get_service_state_(), P2PClientServiceState::STOPPED);

    // Also clean up safely when exercising the pre-fix implementation.
    metrics->stop_metric_reporting();
    client->destroy();
    EXPECT_EQ(client->data_manager_, nullptr);
}

TEST_F(HAIntegrationTest, RejectsOccupiedPeerPortBeforeRegistration) {
    coro_rpc::coro_rpc_server occupied(1, 0);
    auto started = occupied.async_start();
    ASSERT_FALSE(started.hasResult());
    auto config = lifecycle_config_(occupied.port());
    auto client = std::make_shared<P2PClientService>(
        config.metadata_connstring, config.http_port, false, config.labels);
    EXPECT_EQ(client->init(config), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(client->get_health_status(), "INITIALIZING");
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    ASSERT_NE(client->recovery_worker_, nullptr);
    EXPECT_EQ(client->recovery_worker_->get_status(),
              MetadataRecoveryWorker::Status::IDLE);
    EXPECT_EQ(client->get_service_state_(),
              P2PClientServiceState::INITIALIZING);
    ASSERT_TRUE(client->client_rpc_service_.has_value());
    EXPECT_FALSE(client->client_rpc_service_->is_ready());
    client->stop();
    client->destroy();
    EXPECT_FALSE(client->local_inflight_tracker_.is_running());
    occupied.stop();
}

TEST_F(HAIntegrationTest, InvalidRuntimeFailsBeforeResourceCreation) {
    auto config = lifecycle_config_();
    config.runtime_config_json = Json::Value(Json::objectValue);
    config.runtime_config_json["write"] = "invalid-write-object";
    auto client = std::make_shared<P2PClientService>(
        config.metadata_connstring, config.http_port, false, config.labels);
    EXPECT_EQ(client->init(config), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(client->get_service_state_(),
              P2PClientServiceState::INITIALIZING);
    EXPECT_EQ(client->transfer_engine_, nullptr);
    EXPECT_EQ(client->data_manager_, nullptr);
    EXPECT_EQ(client->client_rpc_server_, nullptr);
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    client->stop();
    client->destroy();
}

TEST_F(HAIntegrationTest, InjectedEngineRemainsUsableAfterDestroy) {
    auto config = lifecycle_config_();
    config.local_hostname = "127.0.0.1";
    P2PClientService owner(config.metadata_connstring, 0, false, {}, false);
    ASSERT_EQ(owner.init_transfer_engine_(config), ErrorCode::OK);
    auto engine = owner.transfer_engine_;
    ASSERT_NE(engine, nullptr);
    const auto endpoint = engine->getLocalIpAndPort();
    config.metadata_connstring.clear();
    config.transfer_engine = engine;
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    EXPECT_EQ(client->transfer_engine_, engine);
    EXPECT_EQ(client->metadata_connstring_, "P2PHANDSHAKE");
    EXPECT_EQ(client->te_endpoint_, endpoint);
    EXPECT_EQ(client->port_binder_, nullptr);
    // Production releases resources through the destructor's Stop -> Destroy.
    created.reset();
    client.reset();
    EXPECT_EQ(engine->getLocalIpAndPort(), endpoint);
    std::array<char, 4096> buffer{};
    ASSERT_EQ(engine->registerLocalMemory(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(engine->unregisterLocalMemory(buffer.data()), 0);
}

TEST_F(HAIntegrationTest, MastersBindDistinctEphemeralPorts) {
    InProcP2PMaster first;
    InProcP2PMaster second;
    ASSERT_TRUE(first.start());
    ASSERT_TRUE(second.start());
    EXPECT_GT(first.rpc_port(), 0);
    EXPECT_GT(second.rpc_port(), 0);
    EXPECT_NE(first.rpc_port(), second.rpc_port());
    P2PMasterClient first_client(GenerateUuid());
    P2PMasterClient second_client(GenerateUuid());
    EXPECT_EQ(first_client.connect(first.master_address()), ErrorCode::OK);
    EXPECT_EQ(second_client.connect(second.master_address()), ErrorCode::OK);
}

TEST_F(HAIntegrationTest, UnregisterFailureDoesNotReopenAdmission) {
    InProcP2PMaster isolated_master;
    ASSERT_TRUE(isolated_master.start());
    auto config = lifecycle_config_();
    config.master_server_entry = isolated_master.master_address();
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    client->recovery_worker_->stop();
    // An unreachable Master must not prevent local shutdown.
    client->service_state_.store(P2PClientServiceState::DEGRADED);
    isolated_master.stop();
    client->stop();
    EXPECT_EQ(client->get_health_status(), "STOPPED");
    EXPECT_NE(client->get_service_state_(), P2PClientServiceState::ONLINE);
    EXPECT_FALSE(client->client_rpc_service_->is_ready());
    auto rejected = client->client_rpc_service_->pre_write(
        {"after_failed_unregister", 64, std::nullopt});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    client->destroy();
}

// A2: Degraded mode — local Put/Get/IsExist all work; remote-only keys
//     and nonexistent keys return false for IsExist.
TEST_F(HAIntegrationTest, DegradedModeLocalOps) {
    // Write locally on client1 (default helper config forces a local write).
    auto put_a = put_data_(client1_, "a2_client1_local", "local_data");
    ASSERT_TRUE(put_a.has_value());

    // Write locally on client2 (client1's cache never populated)
    auto put_b = put_data_(client2_, "a2_client2_remote_only", "remote_data");
    ASSERT_TRUE(put_b.has_value());

    force_degraded_(client1_);
    EXPECT_EQ(client1_->get_service_status(), DummyClientStatus::HEALTH);

    // Degraded Put falls back to PutLocal
    auto put_c =
        put_data_(client1_, "a2_client1_degraded_put", "degraded_data");
    ASSERT_TRUE(put_c.has_value())
        << "Degraded PutLocal failed: " << static_cast<int>(put_c.error());

    // Local Get works for pre-existing and degraded-mode keys
    auto get_a = get_data_(client1_, "a2_client1_local", 10);
    ASSERT_TRUE(get_a.has_value());
    EXPECT_EQ(get_a.value(), "local_data");

    auto get_c = get_data_(client1_, "a2_client1_degraded_put", 13);
    ASSERT_TRUE(get_c.has_value());
    EXPECT_EQ(get_c.value(), "degraded_data");

    // IsExist: local key → true
    auto exist_local = client1_->is_exist("a2_client1_local");
    ASSERT_TRUE(exist_local.has_value());
    EXPECT_TRUE(exist_local.value());

    // IsExist: key only on client2 → false (local miss, degraded skip)
    auto exist_remote = client1_->is_exist("a2_client2_remote_only");
    ASSERT_TRUE(exist_remote.has_value());
    EXPECT_FALSE(exist_remote.value());

    // IsExist: nonexistent key → false
    auto exist_none = client1_->is_exist("a2_nonexistent_key");
    ASSERT_TRUE(exist_none.has_value());
    EXPECT_FALSE(exist_none.value());

    auto removed = client1_->remove_by_regex("degraded_put$|remote_only$");
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 1);
    EXPECT_TRUE(client1_->data_manager_->exist("a2_client1_local"));
    EXPECT_FALSE(client1_->data_manager_->exist("a2_client1_degraded_put"));
    EXPECT_TRUE(client2_->data_manager_->exist("a2_client2_remote_only"));

    force_recover_(client1_);
    stop_heartbeat_for_manual_events_(client1_);
}

// A3: Degraded mode — remote Get returns OBJECT_NOT_FOUND;
TEST_F(HAIntegrationTest, DegradedModeRemoteOpsFail) {
    // Write on client2 — client1's route cache not populated
    auto put = put_data_(client2_, "a3_client2_key", "remote_val");
    ASSERT_TRUE(put.has_value());

    // Verify data is accessible before degradation (client1 → master →
    // client2). Use retry: async BatchSyncRoutes may not have reached master
    // yet.
    auto get_before = get_data_with_retry_(client1_, "a3_client2_key", 10);
    ASSERT_TRUE(get_before.has_value()) << "Pre-degradation get failed: "
                                        << static_cast<int>(get_before.error());
    EXPECT_EQ(get_before.value(), "remote_val");

    force_degraded_(client1_);

    // Get: local miss → degraded check → OBJECT_NOT_FOUND (master unreachable)
    std::vector<char> buf(100, 0);
    auto get =
        client1_->get("a3_client2_key", {(void*)buf.data()}, {buf.size()});
    EXPECT_FALSE(get.has_value());
    EXPECT_EQ(get.error(), ErrorCode::OBJECT_NOT_FOUND);

    // Query: local-first + master fallback; degraded + local miss → 404.
    auto query = client1_->query("a3_client1_query_key");
    EXPECT_FALSE(query.has_value());
    EXPECT_EQ(query.error(), ErrorCode::OBJECT_NOT_FOUND);

    force_recover_(client1_);
}

// A4: Recovery — after degraded, remote data on client2 becomes accessible.
TEST_F(HAIntegrationTest, RecoverFromDegradedRemoteGet) {
    auto put = put_data_(client2_, "a4_client2_key", "recoverable");
    ASSERT_TRUE(put.has_value());

    // Verify data is accessible before degradation (client1 → master →
    // client2). Use retry: async BatchSyncRoutes may not have reached master
    // yet.
    auto get_before = get_data_with_retry_(client1_, "a4_client2_key", 11);
    ASSERT_TRUE(get_before.has_value()) << "Pre-degradation get failed: "
                                        << static_cast<int>(get_before.error());
    EXPECT_EQ(get_before.value(), "recoverable");

    force_degraded_(client1_);

    // Verify Get fails during degradation (local miss → OBJECT_NOT_FOUND)
    std::vector<char> buf(11, 0);
    auto get_fail =
        client1_->get("a4_client2_key", {(void*)buf.data()}, {buf.size()});
    EXPECT_FALSE(get_fail.has_value());
    EXPECT_EQ(get_fail.error(), ErrorCode::OBJECT_NOT_FOUND);

    force_recover_(client1_);

    // After recovery, Get succeeds via master routing to client2
    auto get_ok = get_data_(client1_, "a4_client2_key", 11);
    ASSERT_TRUE(get_ok.has_value())
        << "Post-recovery get failed: " << static_cast<int>(get_ok.error());
    EXPECT_EQ(get_ok.value(), "recoverable");
}

// A5: Degraded writes are synced to master after recovery,
//     allowing the other client to read them.
TEST_F(HAIntegrationTest, RecoverDegradedWritesSyncToMaster) {
    force_degraded_(client1_);

    // Write during degraded mode → PutLocal with metadata skip.
    // The add_replica_callback detects degraded mode and skips notifier
    // enqueue, so the local write succeeds without master involvement.
    auto put = put_data_(client1_, "a5_client1_degraded_write", "synced_data");
    ASSERT_TRUE(put.has_value())
        << "Degraded PutLocal failed: " << static_cast<int>(put.error());

    // Recovery: notifier syncs all local metadata to master
    force_recover_(client1_);

    // client2 reads data written by client1 during degradation.
    // master now has the route (synced by recovery pipeline).
    auto get = get_data_(client2_, "a5_client1_degraded_write", 11);
    ASSERT_TRUE(get.has_value())
        << "Cross-client get after recovery sync failed: "
        << static_cast<int>(get.error());
    EXPECT_EQ(get.value(), "synced_data");
}

// A6: Eviction (Delete) during degraded mode succeeds locally without
//     failing on master notification.
TEST_F(HAIntegrationTest, DegradedModeEvictionSkipsMasterSync) {
    // Write a key locally on client1 while READY
    auto put = put_data_(client1_, "a6_client1_evict_key", "evict_data");
    ASSERT_TRUE(put.has_value());

    // Verify key exists before degradation
    auto exist_before = client1_->is_exist("a6_client1_evict_key");
    ASSERT_TRUE(exist_before.has_value());
    EXPECT_TRUE(exist_before.value());

    force_degraded_(client1_);

    // Simulate eviction: delete the key via data_manager while degraded.
    // Without the degraded skip fix in remove_replica_callback, this would
    // fail with ASYNC_ENQUEUE_FAILED because the notifier is stopped.
    auto del = client1_->data_manager_->delete_key("a6_client1_evict_key");
    ASSERT_TRUE(del.has_value())
        << "Degraded Delete failed: " << static_cast<int>(del.error());

    // Verify key is gone locally
    auto exist_after = client1_->is_exist("a6_client1_evict_key");
    ASSERT_TRUE(exist_after.has_value());
    EXPECT_FALSE(exist_after.value());

    // A retained route must not make the deleted replica readable.
    force_recover_(client1_);

    // client2 tries to read the deleted key — should fail (key doesn't exist)
    std::vector<char> buf(100, 0);
    auto get = client2_->get("a6_client1_evict_key", {(void*)buf.data()},
                             {buf.size()});
    EXPECT_FALSE(get.has_value());
}

// A7: Rapid degraded/recovery cycles are consistent.
TEST_F(HAIntegrationTest, RapidDegradedRecoveryCycle) {
    for (int i = 0; i < 5; ++i) {
        handle_event_(client1_, ClientEvent::MASTER_UNREACHABLE);
        EXPECT_EQ(client1_->get_service_state_(),
                  P2PClientServiceState::DEGRADED);

        handle_healthy_master_(client1_);
        auto state = client1_->get_service_state_();
        EXPECT_EQ(state, P2PClientServiceState::ONLINE);

        wait_for_recovery_(client1_);
    }
    EXPECT_EQ(client1_->get_service_state_(), P2PClientServiceState::ONLINE);
}

// A7: Master-side state verification.
TEST_F(HAIntegrationTest, MasterSideState) {
    send_manual_heartbeat_(client1_);
    send_manual_heartbeat_(client2_);

    // Both clients should be ready on the Master side
    auto& svc = master_.get_wrapped().get_master_service();
    for (auto* client : {&client1_, &client2_}) {
        auto client_meta =
            svc.get_client_manager().get_client((*client)->get_client_id());
        ASSERT_NE(client_meta, nullptr);

        auto p2p_meta = std::dynamic_pointer_cast<P2PClientMeta>(client_meta);
        ASSERT_NE(p2p_meta, nullptr);
        EXPECT_TRUE(p2p_meta->is_ready());
    }
}

// A8: Re-registration reports current local tier segments to the master.
TEST_F(HAIntegrationTest, ReRegisterReportsCurrentTierSegments) {
    auto expected_segments = client1_->collect_tier_segments_();
    ASSERT_FALSE(expected_segments.empty());

    auto& svc = master_.get_wrapped().get_master_service();
    auto unreg_result = svc.unregister_client(client1_->get_client_id());
    ASSERT_TRUE(unreg_result.has_value())
        << "UnregisterClient failed: " << unreg_result.error();

    handle_healthy_master_(client1_);

    auto registered_segments =
        svc.get_client_manager().get_client_segments(client1_->get_client_id());
    ASSERT_TRUE(registered_segments.has_value())
        << "GetClientSegments failed: " << registered_segments.error();
    EXPECT_EQ(registered_segments.value().size(), expected_segments.size());

    for (const auto& segment : expected_segments) {
        auto registered = svc.get_client_manager().query_segment(
            client1_->get_client_id(), segment.id);
        ASSERT_TRUE(registered.has_value())
            << "Missing registered segment: " << segment.name;
        EXPECT_EQ(registered->name, segment.name);
        EXPECT_EQ(registered->size, segment.size);
        EXPECT_EQ(registered->memory_type, segment.memory_type);
    }

    force_recover_(client1_);
}

TEST_F(HAIntegrationTest, HeartbeatRepairsMissingTierSegment) {
    StartupMaster endpoint(master_.get_wrapped());
    ASSERT_TRUE(endpoint.start());
    auto config = lifecycle_config_();
    config.master_server_entry = endpoint.address();
    config.te_async_poll_worker_num = 1;
    config.local_io_worker_num = 1;
    config.tiered_backend_config["tiers"][0]["capacity"] = 8u << 20;
    auto second_tier = config.tiered_backend_config["tiers"][0];
    second_tier["priority"] = 10;
    config.tiered_backend_config["tiers"].append(second_tier);
    auto created = P2PClientService::create(config);
    ASSERT_TRUE(created.has_value());
    auto client = *created;
    stop_heartbeat_for_manual_events_(client);
    endpoint.forward_heartbeats_ = true;

    auto& service = master_.get_wrapped().get_master_service();
    auto& manager = service.get_client_manager();
    auto original_client = manager.get_client(client->get_client_id());
    ASSERT_NE(original_client, nullptr);
    const auto segments = client->collect_tier_segments_();
    ASSERT_EQ(segments.size(), 2u);
    ASSERT_TRUE(
        service.unmount_segment(segments.back().id, client->get_client_id())
            .has_value());

    // Failed repairs must stay degraded and leave the client registered.
    for (bool reject : {true, false}) {
        endpoint.reject_registration_ = reject;
        auto response = client->get_master_client().heartbeat(
            client->build_heartbeat_request_());
        ASSERT_TRUE(response.has_value());
        ASSERT_EQ(response->status, P2PClientStatus::HEALTH);
        const auto event = client->handle_heartbeat_response_(*response);
        ASSERT_EQ(event, ClientEvent::REGISTRATION_REQUIRED);
        EXPECT_EQ(handle_event_(client, *event),
                  reject ? ErrorCode::RPC_FAIL : ErrorCode::OK);
        EXPECT_EQ(client->get_service_state_(),
                  reject ? P2PClientServiceState::DEGRADED
                         : P2PClientServiceState::ONLINE);
        EXPECT_EQ(manager.get_client(client->get_client_id()), original_client);
        EXPECT_EQ(endpoint.unregistration_calls_.load(), 0);
    }
    wait_for_recovery_(client);

    auto registered = manager.get_client_segments(client->get_client_id());
    ASSERT_TRUE(registered.has_value());
    ASSERT_EQ(registered->size(), segments.size());
    for (const auto& segment : segments) {
        auto found = manager.query_segment(client->get_client_id(), segment.id);
        ASSERT_TRUE(found.has_value());
        EXPECT_EQ(found->name, segment.name);
        EXPECT_EQ(found->size, segment.size);
        EXPECT_EQ(found->memory_type, segment.memory_type);
    }
    auto response = client->get_master_client().heartbeat(
        client->build_heartbeat_request_());
    ASSERT_TRUE(response.has_value());
    EXPECT_EQ(client->handle_heartbeat_response_(*response),
              ClientEvent::HEARTBEAT_HEALTHY);
    ASSERT_FALSE(response->task_results.empty());
    const auto* sync = std::get_if<SyncSegmentMetaResult>(
        &response->task_results.front().detail);
    ASSERT_NE(sync, nullptr);
    ASSERT_EQ(sync->sub_results.size(), segments.size());
    for (const auto& sub : sync->sub_results) {
        EXPECT_EQ(sub.error, ErrorCode::OK);
    }
    client->stop();
}

// ============================================================================
// Group B: End-to-end failure scenario tests
// ============================================================================

// B1: Master crashes and restarts — both clients recover.
TEST_F(HAIntegrationTest, MasterRestartRecovery) {
    // Write data locally on client1 before master crash
    auto put = put_data_(client1_, "b1_client1_before_crash", "persistent");
    ASSERT_TRUE(put.has_value());

    int port = master_.rpc_port();

    // Stop master (simulates crash)
    master_.stop();

    // Both clients detect master down → DEGRADED
    force_degraded_(client1_);
    force_degraded_(client2_);

    // Restart master on the same port
    InProcP2PMasterConfigBuilder builder;
    builder.set_rpc_port(port);
    builder.set_client_live_ttl_sec(3600);
    builder.set_client_crashed_ttl_sec(7200);
    ASSERT_TRUE(master_.start(builder.build())) << "Failed to restart master";

    // Reconnect RPC clients to the restarted master (old connections are
    // stale). Retry with backoff since the restarted RPC server may not
    // be fully accepting connections immediately.
    // Each client has its own connection pool, so both need to clear stale
    // connections independently.
    for (int attempt = 0; attempt < 10; ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        auto err = client1_->get_master_client().connect(master_address_);
        if (err == ErrorCode::OK) break;
        if (attempt == 9) FAIL() << "Reconnect client1 failed after retries";
    }
    for (int attempt = 0; attempt < 10; ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        auto err = client2_->get_master_client().connect(master_address_);
        if (err == ErrorCode::OK) break;
        if (attempt == 9) FAIL() << "Reconnect client2 failed after retries";
    }

    // Re-register clients with the restarted master. Duplicate P2P
    // registration is handled as an idempotent HA re-register by the master.
    ErrorCode reg1_error = ErrorCode::OK;
    ASSERT_TRUE(register_client_for_recovery_(client1_, reg1_error))
        << "Re-register client1 failed: " << static_cast<int>(reg1_error);
    ErrorCode reg2_error = ErrorCode::OK;
    ASSERT_TRUE(register_client_for_recovery_(client2_, reg2_error))
        << "Re-register client2 failed: " << static_cast<int>(reg2_error);

    // Recovery: DEGRADED -> READY with background metadata replay
    force_recover_(client1_);
    force_recover_(client2_);

    // After recovery, verify the system is functional:
    // new Put + Get should work through the restarted master.
    auto put2 = put_data_(client1_, "b1_client1_after_restart", "works");
    ASSERT_TRUE(put2.has_value())
        << "Post-restart put failed: " << static_cast<int>(put2.error());
    auto get = get_data_(client1_, "b1_client1_after_restart", 5);
    ASSERT_TRUE(get.has_value())
        << "Post-restart get failed: " << static_cast<int>(get.error());
    EXPECT_EQ(get.value(), "works");
}

// B2: Single client disconnects (network failure), master marks it
//     DISCONNECTION, then client recovers via heartbeat.
//     Uses independent short-TTL master to avoid affecting other tests.
TEST_F(HAIntegrationTest, ClientDisconnectAndRecover) {
    // Start an independent master with short TTL
    InProcP2PMaster short_ttl_master;
    InProcP2PMasterConfigBuilder builder;
    builder.set_client_live_ttl_sec(2);
    builder.set_client_crashed_ttl_sec(20);
    ASSERT_TRUE(short_ttl_master.start(builder.build()));

    std::string short_master_addr = short_ttl_master.master_address();

    // Create two temporary clients on the short-TTL master
    auto tmp1 = create_p2p_client_("localhost:19001", short_master_addr);
    ASSERT_NE(tmp1, nullptr);
    auto tmp2 = create_p2p_client_("localhost:19002", short_master_addr);
    ASSERT_NE(tmp2, nullptr);

    // Verify both are HEALTH initially
    {
        auto res = short_ttl_master.get_wrapped()
                       .get_master_service()
                       .query_client_status(tmp1->get_client_id());
        ASSERT_TRUE(res.has_value());
        ASSERT_EQ(res.value(), P2PClientStatus::HEALTH);
    }

    // Simulate client1 network failure: stop its heartbeat
    stop_heartbeat_for_manual_events_(tmp1);

    // Wait for master to mark tmp1 as DISCONNECTION (TTL=2s)
    std::this_thread::sleep_for(std::chrono::seconds(3));

    // Verify master side: tmp1 is DISCONNECTION
    {
        auto res = short_ttl_master.get_wrapped()
                       .get_master_service()
                       .query_client_status(tmp1->get_client_id());
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res.value(), P2PClientStatus::DISCONNECTION)
            << "Master should have marked disconnected client";
    }

    // Verify tmp2 is still HEALTH
    {
        auto res = short_ttl_master.get_wrapped()
                       .get_master_service()
                       .query_client_status(tmp2->get_client_id());
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res.value(), P2PClientStatus::HEALTH);
    }

    // Recover: manually send heartbeat from tmp1
    {
        P2PHeartbeatRequest req;
        req.client_id = tmp1->get_client_id();
        req.service_state = tmp1->get_service_state_();
        auto hb_res = tmp1->get_master_client().heartbeat(req);
        ASSERT_TRUE(hb_res.has_value()) << "Recovery heartbeat failed";
        EXPECT_EQ(hb_res.value().status, P2PClientStatus::HEALTH)
            << "Client should recover to HEALTH after heartbeat";
    }

    // Verify master side: tmp1 is HEALTH again
    {
        auto res = short_ttl_master.get_wrapped()
                       .get_master_service()
                       .query_client_status(tmp1->get_client_id());
        ASSERT_TRUE(res.has_value());
        EXPECT_EQ(res.value(), P2PClientStatus::HEALTH)
            << "Client should be HEALTH after recovery heartbeat";
    }

    // Cleanup
    tmp1->stop();
    tmp1->destroy();
    tmp2->stop();
    tmp2->destroy();
    short_ttl_master.stop();
}

}  // namespace testing
}  // namespace mooncake
