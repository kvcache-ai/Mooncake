#include <glog/logging.h>
#include <gtest/gtest.h>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <optional>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client_buffer.h"
#include "transfer_engine.h"
#include "client/p2p_client_config_builder.h"
#include "client/p2p_kvcs_driver.h"
#include "client/p2p_kvcs_peer.h"
#include "client/peer_client.h"
#include "client/shm_helper.h"
#include "data_manager/drain_test_helper.h"

#define private public
#include "client/p2p_client_service.h"
#undef private

#include "real_client_test_helper.h"
#include "test_p2p_server_helpers.h"

namespace mooncake {

struct RealClientColdPeerTestAccess {
    // Install a service initialized with a fake driver. The regular setup
    // path has no runtime driver injection and owns the Dummy/IPC lifecycle.
    static void install(RealClient& client,
                        std::shared_ptr<P2PClientService> service,
                        const P2PClientConfig& config) {
        client.protocol_ = config.protocol;
        std::atomic_store(&client.client_service_, std::move(service));
        client.state_.store(RealClient::State::READY);
    }
};

namespace testing {
namespace {

using namespace std::chrono_literals;
constexpr auto COLD_TEST_TIMEOUT = 5s;

template <typename Predicate>
bool WaitForColdCondition(Predicate ready) {
    const auto deadline = std::chrono::steady_clock::now() + COLD_TEST_TIMEOUT;
    do {
        if (ready()) return true;
        std::this_thread::sleep_for(10ms);
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

double PeerPhaseCount(const std::string& metrics, std::string_view op,
                      std::string_view phase) {
    std::string prefix =
        "p2p_kvcs_cold_peer_phase_duration_seconds_count{op=\"";
    prefix.append(op).append("\",phase=\"").append(phase).append("\"} ");
    const auto pos = metrics.find(prefix);
    return pos == std::string::npos
               ? 0
               : std::stod(metrics.substr(pos + prefix.size()));
}

class ScopedTestEnv {
   public:
    ScopedTestEnv(const char* name, const char* value) : name_(name) {
        if (const char* previous = std::getenv(name_)) previous_ = previous;
        setenv(name_, value, 1);
    }

    ~ScopedTestEnv() {
        if (previous_) {
            setenv(name_, previous_->c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

   private:
    const char* name_;
    std::optional<std::string> previous_;
};

struct FakeColdStorage {
    bool wait_for_get() {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, COLD_TEST_TIMEOUT,
                                [&] { return get_started; });
    }

    void release_get() {
        std::lock_guard lock(mutex);
        get_released = true;
        changed.notify_all();
    }

    bool wait_for_get_completion() {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, COLD_TEST_TIMEOUT,
                                [&] { return get_finished; });
    }

    bool wait_for_put() {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, COLD_TEST_TIMEOUT,
                                [&] { return put_started; });
    }

    void release_put() {
        std::lock_guard lock(mutex);
        put_released = true;
        changed.notify_all();
    }

    bool wait_for_value(std::string_view expected) {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, COLD_TEST_TIMEOUT, [&] {
            return std::any_of(
                objects.begin(), objects.end(),
                [&](const auto& entry) { return entry.second == expected; });
        });
    }

    bool wait_for_failed_put() {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, COLD_TEST_TIMEOUT,
                                [&] { return put_failed; });
    }

    std::pair<size_t, size_t> read_counts() {
        std::lock_guard lock(mutex);
        return {queried_keys, read_keys};
    }

    // Configured before installing any drivers; zero disables size matching.
    bool hold_put = false;
    bool hold_get = false;
    size_t failed_put_size = 0;
    size_t uncertain_query_size = 0;
    size_t failed_get_size = 0;

    // One fake driver per opted-in peer shares this backend. The mutex
    // protects the gate, counters and objects keyed by physical KVCS names.
    std::mutex mutex;
    std::condition_variable changed;
    bool put_started = false;
    bool put_released = false;
    bool put_failed = false;
    bool get_started = false;
    bool get_released = false;
    bool get_finished = false;
    size_t queried_keys = 0;
    size_t read_keys = 0;
    std::unordered_map<std::string, std::string> objects;
};

class RecordingColdDriver final : public P2PKvcsDriver {
   public:
    explicit RecordingColdDriver(std::shared_ptr<FakeColdStorage> storage)
        : storage_(std::move(storage)) {}

    std::vector<ErrorCode> get(const std::vector<P2PKvcsIo>& io,
                               Deadline) override {
        std::unique_lock lock(storage_->mutex);
        storage_->read_keys += io.size();
        storage_->get_started = true;
        storage_->changed.notify_all();
        if (storage_->hold_get && !storage_->changed.wait_for(lock, 15s, [&] {
                return storage_->get_released;
            })) {
            return {io.size(), ErrorCode::RPC_FAIL};
        }
        std::vector<ErrorCode> results;
        for (const auto& item : io) {
            const auto it = storage_->objects.find(item.root_key);
            if (it == storage_->objects.end()) {
                results.push_back(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            const auto& value = it->second;
            size_t offset = 0;
            for (const auto& slice : item.slices) {
                const size_t size = std::min(slice.size, value.size() - offset);
                if (size > 0) {
                    std::memcpy(slice.ptr, value.data() + offset, size);
                    offset += size;
                }
            }
            // Violate caller-visible atomicity if the service passed its
            // caller's buffers to the driver instead of staging the bytes.
            results.push_back(
                value.size() == storage_->failed_get_size
                    ? ErrorCode::RPC_FAIL
                    : (offset == value.size() && offset == item.object_size
                           ? ErrorCode::OK
                           : ErrorCode::INVALID_READ));
        }
        storage_->get_finished = true;
        storage_->changed.notify_all();
        return results;
    }

    std::vector<ErrorCode> put(const std::vector<P2PKvcsIo>& io,
                               Deadline) override {
        std::unique_lock lock(storage_->mutex);
        storage_->put_started = true;
        storage_->changed.notify_all();
        if (storage_->hold_put && !storage_->changed.wait_for(lock, 15s, [&] {
                return storage_->put_released;
            })) {
            return {io.size(), ErrorCode::RPC_FAIL};
        }
        std::vector<ErrorCode> results;
        for (const auto& item : io) {
            if (item.object_size == storage_->failed_put_size) {
                storage_->put_failed = true;
                results.push_back(ErrorCode::RPC_FAIL);
                continue;
            }
            std::string value;
            for (const auto& slice : item.slices) {
                if (slice.size > 0) {
                    value.append(static_cast<const char*>(slice.ptr),
                                 slice.size);
                }
            }
            if (value.size() != item.object_size) {
                results.push_back(ErrorCode::INVALID_PARAMS);
                continue;
            }
            const bool inserted =
                storage_->objects.try_emplace(item.root_key, std::move(value))
                    .second;
            results.push_back(inserted ? ErrorCode::OK
                                       : ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        storage_->changed.notify_all();
        return results;
    }

    std::vector<ErrorCode> read_values(const std::vector<std::string>& keys,
                                       Deadline,
                                       const ValueSink& sink) override {
        std::unique_lock lock(storage_->mutex);
        storage_->read_keys += keys.size();
        storage_->get_started = true;
        storage_->changed.notify_all();
        if (storage_->hold_get && !storage_->changed.wait_for(lock, 15s, [&] {
                return storage_->get_released;
            })) {
            return {keys.size(), ErrorCode::RPC_FAIL};
        }
        std::vector<ErrorCode> results;
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto it = storage_->objects.find(keys[i]);
            if (it == storage_->objects.end()) {
                results.push_back(ErrorCode::OBJECT_NOT_FOUND);
            } else {
                const auto& value = it->second;
                const auto bytes = std::as_bytes(std::span(value));
                const auto status = sink(i, bytes);
                results.push_back(value.size() == storage_->failed_get_size
                                      ? ErrorCode::RPC_FAIL
                                      : status);
            }
        }
        storage_->get_finished = true;
        storage_->changed.notify_all();
        return results;
    }

    std::vector<ErrorCode> query(const std::vector<std::string>& keys,
                                 Deadline) override {
        std::lock_guard lock(storage_->mutex);
        storage_->queried_keys += keys.size();
        std::vector<ErrorCode> results;
        for (const auto& key : keys) {
            const auto it = storage_->objects.find(key);
            if (it == storage_->objects.end()) {
                results.push_back(ErrorCode::OBJECT_NOT_FOUND);
            } else if (it->second.size() == storage_->uncertain_query_size) {
                results.push_back(ErrorCode::RPC_FAIL);
            } else {
                results.push_back(ErrorCode::OK);
            }
        }
        return results;
    }

   private:
    const std::shared_ptr<FakeColdStorage> storage_;
};

}  // namespace

class P2PRealClientTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("P2PRealClientTest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void start_clients_(
        size_t count = 2, const std::string& host = "127.0.0.1",
        int default_read_priority = 0,
        TransferDirectionMode direction = TransferDirectionMode::REVERSE,
        LocalTransferMode local_mode = LocalTransferMode::TE,
        size_t route_cache_max_memory_bytes = 0,
        std::shared_ptr<FakeColdStorage> storage = nullptr,
        std::chrono::milliseconds write_timeout = 30s,
        bool collect_metrics = true) {
        ASSERT_TRUE(master_.start());
        P2PMasterClient observer(GenerateUuid());
        ASSERT_EQ(observer.connect(master_.master_address()), ErrorCode::OK);

        for (size_t i = 0; i < count; ++i) {
            auto config =
                P2PClientConfigBuilder::build_p2p_real_client(
                    host, "P2PHANDSHAKE", "tcp", std::nullopt,
                    master_.master_address(),
                    R"({"tiers":[{"type":"DRAM","capacity":67108864,"priority":100}]})",
                    /*local_buffer_size=*/16 * 1024 * 1024, nullptr, "",
                    /*client_rpc_port=*/0)
                    .value();
            config.enable_http_server = false;
            config.enable_metric_collection = storage && collect_metrics;
            config.async_sender_thread_count = 0;
            config.te_async_poll_worker_num = 2;
            config.transfer_direction_mode = direction;
            config.local_transfer_mode = local_mode;
            config.route_cache_max_memory_bytes = route_cache_max_memory_bytes;
            // A non-default runtime policy makes dropping nullopt observable.
            config.runtime_config_json["write"]["remote_weight"] = 1.0;
            config.runtime_config_json["write"]["local_write_waterline"] = 0.0;
            config.runtime_config_json["read"]["p2p_config"]["priority_limit"] =
                default_read_priority;

            auto client = RealClient::create();
            clients_.push_back(client);
            if (storage) {
                auto service = std::make_shared<P2PClientService>(
                    config.metadata_connstring, config.http_port,
                    config.enable_http_server, config.labels,
                    config.enable_metric_collection);
                service->kvcs_peer_ = std::make_unique<P2PKvcsPeer>(
                    [native = service.get()] {
                        return !native->is_local_service_();
                    },
                    [storage](const P2PKvcsDriverConfig&)
                        -> tl::expected<std::unique_ptr<P2PKvcsDriver>,
                                        ErrorCode> {
                        return std::unique_ptr<P2PKvcsDriver>(
                            std::make_unique<RecordingColdDriver>(storage));
                    },
                    write_timeout, config.enable_metric_collection);
                ASSERT_EQ(service->init(config), ErrorCode::OK);
                RealClientColdPeerTestAccess::install(
                    *client, std::move(service), config);
            } else {
                ASSERT_EQ(client->setup(config), 0);
            }

            // Discover identity through the public RealClient descriptor API,
            // then wait for the initial heartbeat to make this peer routable.
            const auto key = "ready_" + std::to_string(i);
            const std::string value = "ready";
            P2PWriteRouteConfig local;
            local.remote_weight = 0.0;
            ASSERT_EQ(client->put(key, value, local), 0);
            auto descriptors = client->get_replica_desc(key);
            ASSERT_EQ(descriptors.size(), 1);
            client_ids_.push_back(descriptors.front().client_id);
            ASSERT_TRUE(WaitForRoutableClient(observer, client_ids_.back()));
        }
    }

    void TearDown() override {
        for (auto& client : clients_) {
            EXPECT_EQ(client->tear_down_all(), 0);
        }
        clients_.clear();
        master_.stop();
    }

    void expect_value_(const std::shared_ptr<BufferHandle>& buffer,
                       const std::string& value) {
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->size(), value.size());
        EXPECT_EQ(std::string(static_cast<const char*>(buffer->ptr()),
                              buffer->size()),
                  value);
    }

    void expect_owner_(const std::string& key, const UUID& client_id,
                       size_t object_size) {
        const auto descriptors = clients_[0]->get_replica_desc(key);
        ASSERT_EQ(descriptors.size(), 1);
        EXPECT_EQ(descriptors.front().client_id, client_id);
        EXPECT_EQ(descriptors.front().object_size, object_size);
        EXPECT_NE(descriptors.front().rpc_port, 0);
    }

    void start_cold_clients_(
        const std::shared_ptr<FakeColdStorage>& storage, size_t count,
        TransferDirectionMode direction = TransferDirectionMode::REVERSE,
        size_t route_cache_max_memory_bytes = 0) {
        start_clients_(count, "127.0.0.1", 0, direction, LocalTransferMode::TE,
                       route_cache_max_memory_bytes, storage);
    }

    void enable_fake_cold_peer_(size_t peer) {
        auto service = RealClientTestHelper::native_client(*clients_[peer]);
        ASSERT_NE(service, nullptr);
        ASSERT_FALSE(service->kvcs_peer_->is_enabled());
        DrainDataManagerForTest(*service->data_manager_);
        ASSERT_EQ(service->kvcs_peer_->set_enabled(true), ErrorCode::OK);
    }

    static bool wait_for_ordinary_removal_(P2PMasterClient& observer,
                                           const std::string& key) {
        return WaitForColdCondition([&] {
            const auto routes =
                observer.get_read_route(key, P2PReadRouteConfig{});
            return !routes && routes.error() == ErrorCode::OBJECT_NOT_FOUND;
        });
    }

    void check_receiver_cold_write_(TransferDirectionMode direction) {
        auto storage = std::make_shared<FakeColdStorage>();
        ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 2, direction));
        // Only the receiving DataManager can populate the cold copy.
        ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(1));
        P2PMasterClient observer(GenerateUuid());
        ASSERT_EQ(observer.connect(master_.master_address()), ErrorCode::OK);
        const std::string key = "receiver_cold_write";
        const std::string value = std::string(129, 'r') + '\0' + "receiver";

        ASSERT_EQ(clients_[0]->put(key, value), 0);
        expect_owner_(key, client_ids_[1], value.size());
        // The sender is not opted in, so this read cannot use the cold copy.
        expect_value_(clients_[0]->get_buffer(key), value);
        ASSERT_TRUE(storage->wait_for_value(value));

        ASSERT_EQ(clients_[1]->remove(key), 0);
        ASSERT_TRUE(wait_for_ordinary_removal_(observer, key));
        expect_value_(clients_[1]->get_buffer(key), value);
    }

    static void expect_sentinel_(const BufferHandle& buffer,
                                 size_t offset = 0) {
        const auto* begin = static_cast<const unsigned char*>(buffer.ptr());
        EXPECT_TRUE(std::all_of(begin + offset, begin + buffer.size(),
                                [](unsigned char c) { return c == 0x5a; }));
    }

    void check_read_into_capacities_() {
        constexpr size_t BUFFER_CAPACITY = 1024 * 1024;
        const std::vector<std::string> keys = {"capacity_a", "capacity_b"};
        const std::vector<std::string> values = {std::string(3000, 'a'),
                                                 std::string(5100, 'b')};
        P2PWriteRouteConfig local;
        local.remote_weight = 0.0;
        ASSERT_EQ(clients_[0]->put_batch(keys, {values[0], values[1]}, local),
                  0);
        for (size_t reader = 0; reader < clients_.size(); ++reader) {
            SCOPED_TRACE(reader == 0 ? "local" : "remote");
            auto service =
                RealClientTestHelper::native_client(*clients_[reader]);
            ASSERT_NE(service, nullptr);
            const auto& allocator = service->local_buffer_allocator_;
            ASSERT_NE(allocator, nullptr);
            auto first = allocator->allocate(BUFFER_CAPACITY);
            auto second = allocator->allocate(BUFFER_CAPACITY);
            ASSERT_TRUE(first.has_value());
            ASSERT_TRUE(second.has_value());
            std::memset(first->ptr(), 0x5a, BUFFER_CAPACITY);
            ASSERT_EQ(clients_[reader]->get_into(keys[0], first->ptr(),
                                                 BUFFER_CAPACITY),
                      values[0].size());
            EXPECT_EQ(
                std::memcmp(first->ptr(), values[0].data(), values[0].size()),
                0);
            expect_sentinel_(*first, values[0].size());

            std::memset(first->ptr(), 0x5a, BUFFER_CAPACITY);
            std::memset(second->ptr(), 0x5a, BUFFER_CAPACITY);
            EXPECT_EQ(clients_[reader]->batch_get_into(
                          keys, {first->ptr(), second->ptr()},
                          {BUFFER_CAPACITY, BUFFER_CAPACITY}),
                      (std::vector<int64_t>{3000, 5100}));
            EXPECT_EQ(
                std::memcmp(first->ptr(), values[0].data(), values[0].size()),
                0);
            EXPECT_EQ(
                std::memcmp(second->ptr(), values[1].data(), values[1].size()),
                0);
            expect_sentinel_(*first, values[0].size());
            expect_sentinel_(*second, values[1].size());

            std::memset(first->ptr(), 0x5a, BUFFER_CAPACITY);
            EXPECT_EQ(clients_[reader]->get_into(keys[0], first->ptr(),
                                                 values[0].size() - 1),
                      ToInt(ErrorCode::INVALID_PARAMS));
            expect_sentinel_(*first);
            std::memset(second->ptr(), 0x5a, BUFFER_CAPACITY);
            EXPECT_EQ(
                clients_[reader]->batch_get_into(
                    keys, {first->ptr(), second->ptr()},
                    {values[0].size() - 1, BUFFER_CAPACITY}),
                (std::vector<int64_t>{ToInt(ErrorCode::INVALID_PARAMS), 5100}));
            expect_sentinel_(*first);
            EXPECT_EQ(
                std::memcmp(second->ptr(), values[1].data(), values[1].size()),
                0);
            expect_sentinel_(*second, values[1].size());
        }
    }

    InProcP2PMaster master_;
    std::vector<std::shared_ptr<RealClient>> clients_;
    std::vector<UUID> client_ids_;
};

TEST_F(P2PRealClientTest, SetupAndIdempotentClose) {
    ASSERT_NO_FATAL_FAILURE(start_clients_(1));
    auto& client = clients_[0];
    EXPECT_TRUE(client->is_initialized());
    EXPECT_EQ(client->get_deployment_mode(), DeploymentMode::P2P);
    EXPECT_FALSE(client->get_hostname().empty());
    {
        auto service = RealClientTestHelper::native_client(*client);
        ASSERT_NE(service, nullptr);
        ASSERT_NE(service->local_buffer_allocator_, nullptr);
    }
    ASSERT_TRUE(client->service_ready_internal());

    EXPECT_EQ(client->tear_down_all(), 0);
    EXPECT_FALSE(client->is_initialized());
    EXPECT_EQ(client->get_deployment_mode(), DeploymentMode::P2P);
    EXPECT_TRUE(client->get_hostname().empty());
    EXPECT_EQ(client->tear_down_all(), 0);
    auto readiness = client->service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::SHUTTING_DOWN);
    const std::string value = "closed";
    EXPECT_LT(client->put("after_close", value), 0);
}

#ifdef MOONCAKE_P2P_WITH_KVCS
TEST_F(P2PRealClientTest, StartupOptInColdWritesFirstOrdinaryPut) {
    const ScopedTestEnv opt_in("MC_RUNTIME_CONFIG", R"({"kvcs_enabled":true})");
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    ASSERT_TRUE(service->kvcs_peer_->is_enabled());
    ASSERT_TRUE(storage->wait_for_value("ready"));
    ASSERT_EQ(client.remove("ready_0"), 0);
    ASSERT_TRUE(
        wait_for_ordinary_removal_(service->get_master_client(), "ready_0"));
    EXPECT_EQ(client.is_exist("ready_0"), 1);
    expect_value_(client.get_buffer("ready_0"), "ready");
}

TEST_F(P2PRealClientTest, ColdMetadataRequiresPeerOptIn) {
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 2));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto service = RealClientTestHelper::native_client(*clients_[0]);
    ASSERT_NE(service, nullptr);
    const std::string value(128, 'k');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put("cold", value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(clients_[0]->remove("cold"), 0);
    ASSERT_TRUE(
        wait_for_ordinary_removal_(service->get_master_client(), "cold"));

    const std::vector<std::string> keys{"cold", "ready_0", "missing", "cold"};
    EXPECT_EQ(clients_[0]->batch_is_exist(keys),
              (std::vector<int>{1, 1, 0, 1}));
    EXPECT_EQ(clients_[0]->is_exist("cold"), 1);
    const auto before_size = storage->read_counts().second;
    EXPECT_EQ(clients_[0]->get_size("cold"), ToInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_EQ(storage->read_counts().second, before_size);
    EXPECT_TRUE(clients_[0]->get_replica_desc("cold").empty());

    const auto before_disabled = storage->read_counts();
    EXPECT_EQ(clients_[1]->batch_is_exist(keys),
              (std::vector<int>{0, 1, 0, 0}));
    EXPECT_EQ(clients_[1]->is_exist("cold"), 0);
    EXPECT_EQ(clients_[1]->get_size("ready_0"), 5);
    EXPECT_EQ(clients_[1]->get_size("cold"),
              ToInt(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(clients_[1]->get_buffer("cold"), nullptr);
    EXPECT_EQ(storage->read_counts(), before_disabled);
    expect_value_(clients_[0]->get_buffer("cold"), value);

    const auto before_unknown = storage->read_counts();
    std::string unknown(144, '\0');
    const auto not_found = ToInt(ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(clients_[0]->get_into("cold", unknown.data(), unknown.size()),
              not_found);
    EXPECT_EQ(clients_[0]->batch_get_into({"cold"}, {unknown.data()},
                                          {unknown.size()}),
              (std::vector<int64_t>{not_found}));
    EXPECT_EQ(unknown, std::string(144, '\0'));
    EXPECT_EQ(storage->read_counts(), before_unknown);

    auto known = service->local_buffer_allocator_->allocate(144);
    ASSERT_TRUE(known);
    std::memset(known->ptr(), 0, 144);
    EXPECT_EQ(clients_[0]->batch_get_into({"cold"}, {known->ptr()}, {144}),
              (std::vector<int64_t>{128}));
    EXPECT_EQ(std::string_view(static_cast<const char*>(known->ptr()), 144),
              std::string(128, 'k') + std::string(16, '\0'));
    ASSERT_TRUE(service->unregister_client());
    const auto before_local_only = storage->read_counts();
    EXPECT_EQ(clients_[0]->batch_is_exist(keys),
              (std::vector<int>{0, 1, 0, 0}));
    EXPECT_EQ(clients_[0]->get_size("cold"), not_found);
    EXPECT_EQ(clients_[0]->get_buffer("cold"), nullptr);
    EXPECT_EQ(clients_[0]->get_size("ready_0"), 5);
    EXPECT_EQ(storage->read_counts(), before_local_only);
}

TEST_F(P2PRealClientTest, OrdinaryWriteAndRemoveAreIndependentOfColdWrite) {
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_put = true;
    ASSERT_NO_FATAL_FAILURE(
        start_cold_clients_(storage, 2, TransferDirectionMode::REVERSE,
                            /*route_cache_max_memory_bytes=*/64 * 1024));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(1));
    P2PMasterClient observer(GenerateUuid());
    ASSERT_EQ(observer.connect(master_.master_address()), ErrorCode::OK);

    const std::string key = "independent_cold_write";
    const std::string value = std::string(257, 'v') + '\0' + "payload";
    auto writer = RealClientTestHelper::native_client(*clients_[0]);
    ASSERT_NE(writer, nullptr);
    ASSERT_NE(writer->local_buffer_allocator_, nullptr);
    auto reader = RealClientTestHelper::native_client(*clients_[1]);
    ASSERT_NE(reader, nullptr);
    auto source = writer->local_buffer_allocator_->allocate(value.size());
    ASSERT_TRUE(source.has_value());
    std::memcpy(source->ptr(), value.data(), value.size());
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put_from(key, source->ptr(), value.size(), local),
              0);
    ASSERT_TRUE(storage->wait_for_put());

    expect_owner_(key, client_ids_[0], value.size());
    expect_value_(clients_[1]->get_buffer(key), value);
    ASSERT_FALSE(reader->load_cached_routes_(key).empty());

    // The fake has not touched its slices yet. Reusing the caller's buffer
    // before releasing it exposes a borrowed source instead of an owned copy.
    std::memset(source->ptr(), 'x', value.size());
    storage->release_put();
    ASSERT_TRUE(storage->wait_for_value(value));
    source.reset();

    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(observer, key));
    ASSERT_FALSE(reader->load_cached_routes_(key).empty());
    expect_value_(clients_[1]->get_buffer(key), value);
}

TEST_F(P2PRealClientTest, ForwardTcpReceiverRecordsColdWrite) {
    check_receiver_cold_write_(TransferDirectionMode::FORWARD);
}

TEST_F(P2PRealClientTest, ReverseTcpReceiverRecordsColdWrite) {
    check_receiver_cold_write_(TransferDirectionMode::REVERSE);
}

TEST_F(P2PRealClientTest, RejectedDuplicateCannotPopulateColdTier) {
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    P2PMasterClient observer(GenerateUuid());
    ASSERT_EQ(observer.connect(master_.master_address()), ErrorCode::OK);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    const std::string key = "ready_0";
    const std::string rejected = "duplicate";
    // Public PUT acknowledges duplicates without replacing the ordinary value.
    ASSERT_EQ(clients_[0]->put(key, rejected, local), 0);
    const std::string marker = "marker";
    ASSERT_EQ(clients_[0]->put("duplicate_test_marker", marker, local), 0);
    ASSERT_TRUE(storage->wait_for_value(marker));
    expect_value_(clients_[0]->get_buffer(key), "ready");
    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(observer, key));
    EXPECT_EQ(clients_[0]->get_buffer(key), nullptr);
}

TEST_F(P2PRealClientTest, FailedColdWriteLeavesOrdinaryReplicaReadable) {
    const std::string key = "failed_cold_write";
    const std::string value = "ordinary survives a failed cold write";
    auto storage = std::make_shared<FakeColdStorage>();
    storage->failed_put_size = value.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto service = RealClientTestHelper::native_client(*clients_[0]);
    ASSERT_NE(service, nullptr);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_failed_put());
    expect_owner_(key, client_ids_[0], value.size());
    expect_value_(clients_[0]->get_buffer(key), value);
    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(), key));
    EXPECT_EQ(clients_[0]->get_buffer(key), nullptr);
}

TEST_F(P2PRealClientTest, ColdDirectGetChecksShmBoundsAndCapacity) {
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    const auto invalid = ToInt(ErrorCode::INVALID_PARAMS);
    std::string external(256, 'z');
    ASSERT_EQ(client.register_buffer(external.data(), external.size()), 0);
    ASSERT_EQ(client.unregister_buffer(external.data()), 0);
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    EXPECT_EQ(client.register_buffer(external.data(), external.size()),
              invalid);

    const std::string key = "registered_shm";
    const std::string value(128, 'r');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(client.remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(), key));

    auto* shm = ShmHelper::get_instance();
    auto free_shm = [shm](void* ptr) { EXPECT_EQ(shm->free(ptr), 0); };
    std::unique_ptr<void, decltype(free_shm)> allocation(shm->allocate(256),
                                                         free_shm);
    ASSERT_TRUE(allocation);
    auto* base = static_cast<char*>(allocation.get());
    auto* first = base + 16;
    auto* second = base + 192;
    EXPECT_EQ(client.register_buffer(first, 0), invalid);
    EXPECT_EQ(client.register_buffer(first, 241), invalid);
    ASSERT_EQ(client.register_buffer(first, 128), 0);
    ASSERT_EQ(client.register_buffer(second, 64), 0);
    std::memset(base, 'z', 256);

    // A large supplied capacity is fine only if the actual copy fits.
    EXPECT_EQ(client.get_into(key, first, 144), 128);
    EXPECT_EQ(std::string_view(first, 144), value + std::string(16, 'z'));
    std::memset(base, 'z', 256);
    EXPECT_EQ(client.get_into(key, first, 127), invalid);
    EXPECT_EQ(client.get_into(key, second, 128), invalid);
    EXPECT_EQ(client.batch_get_into_multi_buffers({key}, {{first, second + 1}},
                                                  {{64, 64}}, false),
              (std::vector<int>{invalid}));
    EXPECT_EQ(std::string_view(base, 256), std::string(256, 'z'));
    EXPECT_EQ(client.batch_get_into_multi_buffers({key}, {{first, second}},
                                                  {{64, 64}}, false),
              (std::vector<int>{128}));
    EXPECT_EQ(std::string_view(first, 64), std::string(64, 'r'));
    EXPECT_EQ(std::string_view(second, 64), std::string(64, 'r'));
    EXPECT_EQ(std::string_view(first + 64, 64), std::string(64, 'z'));

    // Transfer-engine registration alone does not authorize a KVCS CPU copy.
    auto custom =
        ClientBufferAllocator::create(external.data(), external.size());
    ASSERT_TRUE(custom);
    ASSERT_TRUE(service->register_transfer_buffer(
        external.data(), external.size(), kWildcardLocation));
    EXPECT_EQ(service->get(key, std::nullopt, *custom),
              tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(external, std::string(256, 'z'));
    EXPECT_TRUE(service->unregister_local_memory(external.data()));
    EXPECT_EQ(client.unregister_buffer(first), 0);
    EXPECT_EQ(client.unregister_buffer(second), 0);
}

TEST_F(P2PRealClientTest, ColdDirectGetUsesRemainingRegistrationReference) {
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    ASSERT_EQ(service->transfer_engine_->enableMemoryRegistrationReuse(), 0);
    const std::string key = "reused_registration";
    const std::string value(128, 'r');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(client.remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(), key));

    auto* shm = ShmHelper::get_instance();
    auto free_shm = [shm](void* ptr) { EXPECT_EQ(shm->free(ptr), 0); };
    std::unique_ptr<void, decltype(free_shm)> allocation(shm->allocate(256),
                                                         free_shm);
    ASSERT_TRUE(allocation);
    auto* const addr = static_cast<char*>(allocation.get());
    std::memset(addr, 'z', 256);
    ASSERT_EQ(client.register_buffer(addr, 256), 0);
    EXPECT_EQ(client.register_buffer(addr, 256), 0);
    EXPECT_EQ(client.unregister_buffer(addr), 0);
    EXPECT_EQ(client.get_into(key, addr, value.size()), value.size());
    EXPECT_EQ(std::string_view(addr, value.size()), value);

    auto* const child = addr + 64;
    EXPECT_EQ(client.register_buffer(child, value.size()), 0);
    EXPECT_EQ(client.get_into(key, child, value.size()), value.size());
    EXPECT_EQ(client.unregister_buffer(addr), 0);
    std::memset(child, 'z', value.size());
    EXPECT_EQ(client.get_into(key, child, value.size()), value.size());
    EXPECT_EQ(std::string_view(child, value.size()), value);
    EXPECT_EQ(client.unregister_buffer(child), 0);
}

TEST_F(P2PRealClientTest, ColdDummyGetUsesTranslatedShmAndAllocator) {
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    const std::string key = "dummy_shm_get";
    const std::string value(128, 'd');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(client.remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(), key));

    constexpr size_t BUFFER_CAPACITY = 64 * 1024;
    auto* shm = ShmHelper::get_instance();
    auto free_shm = [shm](void* ptr) { EXPECT_EQ(shm->free(ptr), 0); };
    std::unique_ptr<void, decltype(free_shm)> allocation(
        shm->allocate(BUFFER_CAPACITY), free_shm);
    ASSERT_TRUE(allocation);
    auto* base = static_cast<char*>(allocation.get());
    const auto segment = shm->get_shm(base);
    ASSERT_TRUE(segment);
    const int fd = dup(segment->fd);
    ASSERT_GE(fd, 0);
    const auto id = GenerateUuid();
    const auto dummy_base = reinterpret_cast<uint64_t>(base);
    ASSERT_TRUE(RealClientTestHelper::map_shm(client, fd, dummy_base,
                                              BUFFER_CAPACITY,
                                              /*local=*/true, id));

    auto owned = client.get_dummy_helper(key, std::nullopt, id);
    ASSERT_TRUE(owned);
    EXPECT_EQ(*owned, value);
    auto batch = client.get_batch_dummy_helper({"missing_dummy_key", key},
                                               std::nullopt, id);
    ASSERT_EQ(batch.size(), 2);
    EXPECT_EQ(batch.front(), tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    ASSERT_TRUE(batch.back());
    EXPECT_EQ(*batch.back(), value);

    const size_t offset = BUFFER_CAPACITY - value.size();
    std::memset(base + offset, 'z', value.size());
    auto too_large = client.batch_get_into_dummy_helper(
        {key}, {dummy_base + offset}, {value.size() + 1}, std::nullopt, id);
    EXPECT_EQ(too_large.at(0), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(std::string_view(base + offset, value.size()),
              std::string(value.size(), 'z'));
    auto into = client.batch_get_into_dummy_helper(
        {key}, {dummy_base + offset}, {value.size()}, std::nullopt, id);
    ASSERT_TRUE(into.at(0));
    EXPECT_EQ(*into[0], value.size());
    EXPECT_EQ(std::string_view(base + offset, value.size()), value);
    EXPECT_TRUE(client.unmap_shm_internal(id));
}

TEST_F(P2PRealClientTest, ColdBatchPreservesOrdinaryErrorsAndReadDestinations) {
    const std::string good(128, 'g');
    const std::string query_failure(140, 'q');
    const std::string get_failure(152, 'f');
    auto storage = std::make_shared<FakeColdStorage>();
    storage->uncertain_query_size = query_failure.size();
    storage->failed_get_size = get_failure.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    ASSERT_NE(service, nullptr);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    const std::vector<std::string> cold_keys{"good", "query_fail", "get_fail"};
    const std::vector<std::span<const char>> values{good, query_failure,
                                                    get_failure};
    ASSERT_EQ(client.put_batch(cold_keys, values, local), 0);
    for (size_t i = 0; i < cold_keys.size(); ++i) {
        ASSERT_TRUE(storage->wait_for_value(
            std::string_view(values[i].data(), values[i].size())));
        ASSERT_EQ(client.remove(cold_keys[i]), 0);
        ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(),
                                               cold_keys[i]));
    }
    const auto miss = ToInt(ErrorCode::OBJECT_NOT_FOUND);
    const auto failed_query = ToInt(ErrorCode::RPC_FAIL);
    EXPECT_EQ(client.batch_is_exist({"query_fail", "good", "get_fail",
                                     "missing", "ready_0", "good"}),
              (std::vector<int>{failed_query, 1, 1, 0, 1, 1}));
    const auto reads_before_size = storage->read_counts().second;
    EXPECT_EQ(client.get_size("query_fail"), failed_query);
    EXPECT_EQ(client.get_size("get_fail"), ToInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_EQ(storage->read_counts().second, reads_before_size);
    auto owned = client.batch_get_buffer(
        {"query_fail", "good", "get_fail", "missing", "ready_0", "good"});
    ASSERT_EQ(owned.size(), 6u);
    EXPECT_EQ(owned[0], nullptr);
    expect_value_(owned[1], good);
    EXPECT_EQ(owned[2], nullptr);
    EXPECT_EQ(owned[3], nullptr);
    expect_value_(owned[4], "ready");
    expect_value_(owned[5], good);

    auto first = service->local_buffer_allocator_->allocate(64);
    auto second = service->local_buffer_allocator_->allocate(160);
    auto failed = service->local_buffer_allocator_->allocate(160);
    auto short_buffer = service->local_buffer_allocator_->allocate(64);
    auto ordinary = service->local_buffer_allocator_->allocate(64);
    ASSERT_TRUE(first && second && failed && short_buffer && ordinary);
    for (const auto* buffer :
         {&*first, &*second, &*failed, &*short_buffer, &*ordinary}) {
        std::memset(buffer->ptr(), 0x5a, buffer->size());
    }
    const auto into = client.batch_get_into_multi_buffers(
        {"get_fail", "good", "ready_0", "good", "missing"},
        {{failed->ptr()},
         {first->ptr(), second->ptr()},
         {ordinary->ptr()},
         {short_buffer->ptr()},
         {failed->ptr()}},
        {{160}, {64, 160}, {1}, {64}, {160}}, false);
    const auto invalid = ToInt(ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(into, (std::vector<int>{ToInt(ErrorCode::RPC_FAIL), 128, invalid,
                                      invalid, miss}));
    expect_sentinel_(*failed);
    expect_sentinel_(*short_buffer);
    expect_sentinel_(*ordinary);
    EXPECT_EQ(std::memcmp(first->ptr(), good.data(), 64), 0);
    EXPECT_EQ(std::memcmp(second->ptr(), good.data() + 64, 64), 0);
    expect_sentinel_(*second, 64);

    // A known first slice does not make the following range safe. Validate the
    // complete destination before touching either slice.
    std::memset(first->ptr(), 0x5a, first->size());
    std::string unknown(64, 'z');
    EXPECT_EQ(
        client.batch_get_into_multi_buffers(
            {"good"}, {{first->ptr(), unknown.data()}}, {{64, 64}}, false),
        (std::vector<int>{invalid}));
    expect_sentinel_(*first);
    EXPECT_EQ(unknown, std::string(64, 'z'));

    const auto& pool = service->local_buffer_allocator_;
    owned.clear();
    ordinary.reset();
    short_buffer.reset();
    failed.reset();
    second.reset();
    first.reset();
    auto held = pool->allocate(pool->size());
    ASSERT_TRUE(held);
    const auto without_handle = service->batch_get({"good"});
    ASSERT_EQ(without_handle.size(), 1u);
    EXPECT_EQ(without_handle[0],
              tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));

    const auto metrics = service->kvcs_peer_->metrics();
    EXPECT_NE(metrics.find("p2p_kvcs_cold_read_copy_memcpy_ns_count 3\n"),
              std::string::npos);
}

TEST_F(P2PRealClientTest, ColdMetricsFollowClientCollectionSetting) {
    P2PClientService disabled("P2PHANDSHAKE", 0, false, {}, false);
    P2PClientService enabled("P2PHANDSHAKE", 0, false, {}, true);
    EXPECT_TRUE(disabled.kvcs_peer_->metrics().empty());
    EXPECT_FALSE(enabled.kvcs_peer_->metrics().empty());

    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(
        start_clients_(1, "127.0.0.1", 0, TransferDirectionMode::REVERSE,
                       LocalTransferMode::TE, 0, storage, 30s, false));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string key = "cold_without_metrics";
    const std::string value(128, 'm');
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(client.remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(), key));
    EXPECT_EQ(client.is_exist(key), 1);
    expect_value_(client.get_buffer(key), value);
    EXPECT_TRUE(service->kvcs_peer_->metrics().empty());
}

TEST_F(P2PRealClientTest, ColdWriteTimesOutWhileSdkStillOwnsTheBuffer) {
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_put = true;
    ASSERT_NO_FATAL_FAILURE(
        start_clients_(1, "127.0.0.1", 0, TransferDirectionMode::REVERSE,
                       LocalTransferMode::TE, 0, storage, 250ms));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string first(257, 'w');
    const std::string second(129, 'n');
    const auto metric_is = [&](std::string_view name, size_t count) {
        return service->kvcs_peer_->metrics().find(
                   std::string("p2p_kvcs_cold_") + std::string(name) + " " +
                   std::to_string(count) + "\n") != std::string::npos;
    };
    ASSERT_EQ(client.put("blocked_sdk", first, local), 0);
    EXPECT_TRUE(storage->wait_for_put());
    EXPECT_TRUE(WaitForColdCondition(
        [&] { return metric_is("write_timeouts_total", 1); }));
    EXPECT_TRUE(metric_is("write_inflight", 1));
    EXPECT_TRUE(metric_is("write_buffer_bytes", first.size()));
    EXPECT_EQ(client.put("while_draining", second, local), 0);
    expect_value_(client.get_buffer("while_draining"), second);
    EXPECT_TRUE(WaitForColdCondition([&] {
        return metric_is("write_dropped_total{reason=\"unavailable\"}", 1);
    }));
    storage->release_put();
    EXPECT_TRUE(storage->wait_for_value(first));
    EXPECT_TRUE(
        WaitForColdCondition([&] { return metric_is("write_inflight", 0); }));
    EXPECT_TRUE(metric_is("write_buffer_bytes", 0));
    EXPECT_TRUE(metric_is("write_timeouts_total", 1));
    EXPECT_TRUE(metric_is("write_errors_total", 1));
    EXPECT_TRUE(metric_is("write_written_total", 0));
}

TEST_F(P2PRealClientTest, WriteOnlyColdPeerCanRecoverAfterCircuitOpens) {
    const std::string failing = "fail this cold write";
    const std::string recovered = "write recovery trial";
    ASSERT_EQ(failing.size(), recovered.size());
    auto storage = std::make_shared<FakeColdStorage>();
    storage->failed_put_size = failing.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const auto metric_is = [&](std::string_view name, unsigned count) {
        const auto sample = std::string("p2p_kvcs_cold_") + std::string(name) +
                            " " + std::to_string(count) + "\n";
        return service->kvcs_peer_->metrics().find(sample) != std::string::npos;
    };
    for (unsigned i = 1; i <= 3; ++i) {
        ASSERT_EQ(client.put("failure_" + std::to_string(i), failing, local),
                  0);
        ASSERT_TRUE(WaitForColdCondition(
            [&] { return metric_is("write_errors_total", i); }));
    }
    ASSERT_TRUE(WaitForColdCondition(
        [&] { return metric_is("circuit_opened_total", 1); }));
    {
        std::lock_guard lock(storage->mutex);
        storage->failed_put_size = 0;
    }
    size_t i = 0;
    ASSERT_TRUE(WaitForColdCondition([&] {
        {
            std::lock_guard lock(storage->mutex);
            if (!storage->objects.empty()) return true;
        }
        EXPECT_EQ(
            client.put("recovery_" + std::to_string(i++), recovered, local), 0);
        return false;
    }));
    EXPECT_EQ(storage->read_counts(), (std::pair<size_t, size_t>{0, 0}));
}

namespace {

bool ColdMetricIs(const P2PKvcsPeer& peer, std::string_view name,
                  size_t count) {
    return peer.metrics().find(std::string("p2p_kvcs_cold_") +
                               std::string(name) + " " + std::to_string(count) +
                               "\n") != std::string::npos;
}

}  // namespace

TEST_F(P2PRealClientTest, ManifestGetCircuitIgnoresInterleavedQueryOutcomes) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "5000");
    auto storage = std::make_shared<FakeColdStorage>();
    const std::string multipart(4 * 1024 * 1024 + 37, 'm');
    const std::string uncertain(129, 'q');
    storage->failed_get_size = sizeof(uint64_t);
    storage->uncertain_query_size = uncertain.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto& peer = *RealClientTestHelper::native_client(client)->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(client.put("manifest", multipart, local), 0);
    ASSERT_EQ(client.put("uncertain", uncertain, local), 0);
    ASSERT_TRUE(WaitForColdCondition(
        [&] { return ColdMetricIs(peer, "write_written_total", 2); }));

    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(peer.check_exists({"uncertain"}).at(0),
                  tl::make_unexpected(ErrorCode::RPC_FAIL));
        EXPECT_EQ(peer.check_exists({"missing"}).at(0),
                  tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
        EXPECT_EQ(peer.read({"manifest"}).at(0),
                  tl::make_unexpected(ErrorCode::RPC_FAIL));
        if (i == 0) {
            ASSERT_EQ(client.put("fresh_put", std::string(127, 'p'), local), 0);
            ASSERT_TRUE(WaitForColdCondition(
                [&] { return ColdMetricIs(peer, "write_written_total", 3); }));
        } else if (i == 1) {
            // A duplicate PUT's successful verification GET must not erase
            // the two manifest GET failures.
            ASSERT_EQ(client.remove("uncertain"), 0);
            ASSERT_TRUE(wait_for_ordinary_removal_(
                RealClientTestHelper::native_client(client)
                    ->get_master_client(),
                "uncertain"));
            const auto read_keys = storage->read_counts().second;
            ASSERT_EQ(client.put("uncertain", uncertain, local), 0);
            ASSERT_TRUE(WaitForColdCondition(
                [&] { return ColdMetricIs(peer, "write_written_total", 4); }));
            EXPECT_EQ(storage->read_counts().second, read_keys + 1);
        }
    }
    ASSERT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 1));
    const auto dispatched = storage->read_counts();
    EXPECT_EQ(peer.read({"missing"}).at(0),
              tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(storage->read_counts().second, dispatched.second);
    EXPECT_EQ(peer.check_exists({"uncertain"}).at(0),
              tl::make_unexpected(ErrorCode::RPC_FAIL));

    {
        std::lock_guard lock(storage->mutex);
        storage->failed_get_size = 0;
    }
    ASSERT_TRUE(WaitForColdCondition([&] {
        const auto result = peer.check_exists({"manifest"}).at(0);
        if (result) return *result;
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        return false;
    }));
    // Exists can recover the manifest circuit without reading the payload.
    const auto read = peer.read({"manifest"});
    ASSERT_TRUE(read.at(0));
    EXPECT_EQ((*read.at(0))->size(), multipart.size());
    EXPECT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 1));
}

TEST_F(P2PRealClientTest, PayloadGetCircuitIgnoresMultipartMetadataReads) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "5000");
    auto storage = std::make_shared<FakeColdStorage>();
    const std::string key = "payload_circuit";
    constexpr size_t TAIL_SIZE = 37;
    const std::string value(4 * 1024 * 1024 + TAIL_SIZE, 'm');
    storage->failed_get_size = TAIL_SIZE;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    auto& peer = *service->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(WaitForColdCondition(
        [&] { return ColdMetricIs(peer, "write_written_total", 1); }));
    ASSERT_EQ(client.remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(), key));
    auto destination = service->local_buffer_allocator_->allocate(value.size());
    ASSERT_TRUE(destination);
    const auto get = [&] {
        return client.get_into(key, destination->ptr(), destination->size());
    };
    const auto bytes = static_cast<int64_t>(value.size());
    const auto failure = ToInt(ErrorCode::RPC_FAIL);
    const auto unavailable = ToInt(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);

    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(client.is_exist(key), 1);
        EXPECT_EQ(client.get_size(key), bytes);
        EXPECT_EQ(get(), failure);
    }
    ASSERT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 1));
    EXPECT_EQ(get(), unavailable);

    ASSERT_TRUE(WaitForColdCondition([&] {
        EXPECT_EQ(client.is_exist(key), 1);
        EXPECT_EQ(client.get_size(key), bytes);
        const auto result = get();
        if (result == failure) return true;
        EXPECT_EQ(result, unavailable);
        return false;
    }));
    ASSERT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 2));

    {
        std::lock_guard lock(storage->mutex);
        storage->failed_get_size = 0;
    }
    ASSERT_TRUE(WaitForColdCondition([&] {
        const auto result = get();
        if (result == bytes) return true;
        EXPECT_EQ(result, unavailable);
        return false;
    }));
    ASSERT_EQ(get(), bytes);
    EXPECT_EQ(std::string_view(static_cast<const char*>(destination->ptr()),
                               destination->size()),
              value);
    EXPECT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 2));
}

TEST_F(P2PRealClientTest, PartQueryAndPutCircuitsOpenAndRecoverIndependently) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "5000");
    auto storage = std::make_shared<FakeColdStorage>();
    constexpr size_t TAIL_SIZE = 37;
    const std::string multipart(4 * 1024 * 1024 + TAIL_SIZE, 'm');
    const std::string failed_put(257, 'f');
    storage->uncertain_query_size = TAIL_SIZE;
    storage->failed_put_size = failed_put.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto& peer = *RealClientTestHelper::native_client(client)->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(client.put("multipart_query", multipart, local), 0);
    ASSERT_TRUE(WaitForColdCondition(
        [&] { return ColdMetricIs(peer, "write_written_total", 1); }));

    for (size_t i = 1; i <= 3; ++i) {
        EXPECT_EQ(peer.check_exists({"multipart_query"}).at(0),
                  tl::make_unexpected(ErrorCode::RPC_FAIL));
        ASSERT_EQ(
            client.put("put_fault_" + std::to_string(i), failed_put, local), 0);
        ASSERT_TRUE(WaitForColdCondition(
            [&] { return ColdMetricIs(peer, "write_errors_total", i); }));
    }
    ASSERT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 2));
    {
        std::lock_guard lock(storage->mutex);
        storage->uncertain_query_size = 0;
    }
    ASSERT_TRUE(WaitForColdCondition([&] {
        const auto result = peer.check_exists({"multipart_query"}).at(0);
        if (result) return *result;
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        return false;
    }));
    EXPECT_TRUE(ColdMetricIs(peer, "write_written_total", 1));
    {
        std::lock_guard lock(storage->mutex);
        storage->failed_put_size = 0;
    }
    // A new PUT, rather than the successful query, is the PUT trial.
    size_t attempt = 0;
    const std::string recovered = "put recovery after query";
    ASSERT_TRUE(WaitForColdCondition([&] {
        {
            std::lock_guard lock(storage->mutex);
            if (std::any_of(storage->objects.begin(), storage->objects.end(),
                            [&](const auto& entry) {
                                return entry.second == recovered;
                            })) {
                return true;
            }
        }
        EXPECT_EQ(client.put("put_recovery_" + std::to_string(attempt++),
                             recovered, local),
                  0);
        return false;
    }));
    EXPECT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 2));
}

TEST_F(P2PRealClientTest, MissingPartDoesNotTripColdCircuits) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "5000");
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto& peer = *RealClientTestHelper::native_client(client)->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string multipart(4 * 1024 * 1024 + 37, 'm');
    ASSERT_EQ(client.put("missing_part", multipart, local), 0);
    ASSERT_TRUE(WaitForColdCondition(
        [&] { return ColdMetricIs(peer, "write_written_total", 1); }));
    {
        std::lock_guard lock(storage->mutex);
        ASSERT_EQ(std::erase_if(storage->objects,
                                [](const auto& entry) {
                                    return entry.first.ends_with(".part_1");
                                }),
                  1u);
    }
    const auto miss = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(peer.check_exists({"missing_part"}).at(0), miss);
        EXPECT_EQ(peer.lookup_sizes({"missing_part"}).at(0), miss);
        EXPECT_EQ(peer.read({"missing_part"}).at(0), miss);
    }
    EXPECT_TRUE(ColdMetricIs(peer, "circuit_opened_total", 0));
}

TEST_F(P2PRealClientTest, ColdWriteRecoversWhileReadTrialStillDrains) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "1000");
    auto storage = std::make_shared<FakeColdStorage>();
    const std::string failed(257, 'f');
    const std::string seed(128, 'r');
    storage->failed_put_size = failed.size();
    storage->failed_get_size = seed.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    auto& peer = *service->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const auto metric_is = [&](std::string_view name, size_t count) {
        return peer.metrics().find(
                   std::string("p2p_kvcs_cold_") + std::string(name) + " " +
                   std::to_string(count) + "\n") != std::string::npos;
    };
    const std::string key = "read_trial";
    ASSERT_EQ(client.put(key, seed, local), 0);
    ASSERT_TRUE(storage->wait_for_value(seed));
    for (size_t i = 1; i <= 3; ++i) {
        EXPECT_EQ(peer.read({key}).at(0),
                  tl::make_unexpected(ErrorCode::RPC_FAIL));
        ASSERT_EQ(client.put("failure_" + std::to_string(i), failed, local), 0);
        ASSERT_TRUE(WaitForColdCondition(
            [&] { return metric_is("write_errors_total", i); }));
    }
    ASSERT_TRUE(metric_is("circuit_opened_total", 2));
    const auto initial_reads = storage->read_counts().second;
    {
        std::lock_guard lock(storage->mutex);
        storage->hold_get = true;
        storage->failed_get_size = 0;
    }
    EXPECT_TRUE(WaitForColdCondition([&] {
        const auto result = peer.read({key});
        if (storage->read_counts().second == initial_reads) return false;
        EXPECT_EQ(result.at(0),
                  tl::make_unexpected(ErrorCode::OPERATION_TIMEOUT));
        return true;
    }));
    EXPECT_TRUE(metric_is("read_inflight", 1));
    EXPECT_TRUE(metric_is("read_timeouts_total", 1));

    const std::string recovered = "cold write recovery";
    size_t attempt = 0;
    EXPECT_TRUE(WaitForColdCondition([&] {
        {
            std::lock_guard lock(storage->mutex);
            if (std::any_of(storage->objects.begin(), storage->objects.end(),
                            [&](const auto& entry) {
                                return entry.second == recovered;
                            })) {
                return true;
            }
        }
        EXPECT_EQ(client.put("recovery_" + std::to_string(attempt++), recovered,
                             local),
                  0);
        return false;
    })) << "Cold PUT must recover before the SDK read returns";
    EXPECT_TRUE(metric_is("read_inflight", 1));
    storage->release_get();
    EXPECT_TRUE(
        WaitForColdCondition([&] { return metric_is("read_inflight", 0); }));
    EXPECT_TRUE(metric_is("circuit_opened_total", 3));
    EXPECT_TRUE(WaitForColdCondition([&] {
        const auto result = peer.read({key}).at(0);
        if (!result) {
            EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            return false;
        }
        EXPECT_EQ((*result)->size(), seed.size());
        return true;
    }));
    EXPECT_TRUE(metric_is("circuit_opened_total", 3));
}

TEST_F(P2PRealClientTest, MultipartColdObjectCanBeRepairedByAnotherPeer) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "5000");
    constexpr size_t CHUNK = 4 * 1024 * 1024;
    const std::string body(CHUNK, 'b');
    const std::string tail(37, 't');
    const std::string value = body + tail;
    const std::string key = "multipart_repair";
    auto storage = std::make_shared<FakeColdStorage>();
    storage->failed_put_size = tail.size();
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 2));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(1));
    P2PMasterClient observer(GenerateUuid());
    ASSERT_EQ(observer.connect(master_.master_address()), ErrorCode::OK);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_failed_put());
    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(observer, key));
    EXPECT_EQ(clients_[1]->is_exist(key), 0);
    {
        std::lock_guard lock(storage->mutex);
        EXPECT_EQ(storage->objects.size(), 1u);
        storage->failed_put_size = 0;
    }
    ASSERT_EQ(clients_[1]->put(key, value, local), 0);
    ASSERT_TRUE(WaitForColdCondition([&] {
        std::lock_guard lock(storage->mutex);
        return storage->objects.size() == 3;
    }));
    ASSERT_EQ(clients_[1]->remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(observer, key));
    EXPECT_EQ(clients_[0]->get_size(key), value.size());
    expect_value_(clients_[0]->get_buffer(key), value);

    {
        std::lock_guard lock(storage->mutex);
        const auto dropped = std::erase_if(
            storage->objects,
            [](const auto& entry) { return entry.first.ends_with(".part_1"); });
        EXPECT_EQ(dropped, 1u);
    }
    EXPECT_EQ(clients_[0]->is_exist(key), 0);
    EXPECT_EQ(clients_[0]->get_size(key), ToInt(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(clients_[0]->get_buffer(key), nullptr);
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(tail));
    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(observer, key));
    expect_value_(clients_[1]->get_buffer(key), value);
}

TEST_F(P2PRealClientTest, ColdTimeoutDoesNotWriteToReusedHostBuffer) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "1000");
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_get = true;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto client = clients_[0];
    auto service = RealClientTestHelper::native_client(*client);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string value(128, 'c');
    ASSERT_EQ(client->put("timeout_cold", value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(client->remove("timeout_cold"), 0);
    ASSERT_TRUE(wait_for_ordinary_removal_(service->get_master_client(),
                                           "timeout_cold"));
    auto* shm = ShmHelper::get_instance();
    auto free_shm = [shm](void* ptr) { EXPECT_EQ(shm->free(ptr), 0); };
    std::unique_ptr<void, decltype(free_shm)> cold(shm->allocate(128),
                                                   free_shm);
    auto ordinary = service->local_buffer_allocator_->allocate(128);
    ASSERT_TRUE(cold && ordinary);
    ASSERT_EQ(client->register_buffer(cold.get(), 128), 0);
    auto* cold_buffer = static_cast<char*>(cold.get());
    std::memset(cold_buffer, 'Z', 128);

    auto result = std::async(std::launch::async, [&] {
        return client->batch_get_into({"ready_0", "timeout_cold"},
                                      {ordinary->ptr(), cold_buffer},
                                      {128, 128});
    });
    EXPECT_TRUE(storage->wait_for_get());
    const auto before_release = result.wait_for(3s);
    EXPECT_EQ(before_release, std::future_status::ready);
    if (before_release == std::future_status::ready) {
        EXPECT_EQ(std::string_view(cold_buffer, 128), std::string(128, 'Z'));
        std::memset(cold_buffer, 'k', 128);
    }
    storage->release_get();
    EXPECT_EQ(result.get(),
              (std::vector<int64_t>{5, ToInt(ErrorCode::OPERATION_TIMEOUT)}));
    EXPECT_EQ(std::memcmp(ordinary->ptr(), "ready", 5), 0);
    EXPECT_TRUE(storage->wait_for_get_completion());
    EXPECT_EQ(std::string_view(cold_buffer, 128), std::string(128, 'k'));
    EXPECT_EQ(client->unregister_buffer(cold_buffer), 0);
}

TEST_F(P2PRealClientTest, QueuedColdReadTimeoutsDoNotTripCircuit) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "1000");
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_get = true;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    auto& peer = *service->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string key = "queued_timeout_cold";
    const std::string value(128, 'q');
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    const auto metric_is = [&](std::string_view name, unsigned count) {
        return peer.metrics().find(
                   std::string("p2p_kvcs_cold_") + std::string(name) + " " +
                   std::to_string(count) + "\n") != std::string::npos;
    };
    auto active =
        std::async(std::launch::async, [&] { return peer.read({key}); });
    EXPECT_TRUE(storage->wait_for_get());
    const auto dispatched = storage->read_counts();
    const auto lookup = [&] { return peer.check_exists({key}); };
    auto queued1 = std::async(std::launch::async, lookup);
    EXPECT_TRUE(
        WaitForColdCondition([&] { return metric_is("read_queue", 1); }));
    EXPECT_EQ(active.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(queued1.wait_for(2s), std::future_status::ready);

    EXPECT_EQ(lookup().at(0),
              tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE));
    EXPECT_TRUE(metric_is(
        "read_rejected_by_reason_total{reason=\"active_read_timeout\"}", 1));
    EXPECT_EQ(storage->read_counts(), dispatched);
    EXPECT_TRUE(metric_is("read_inflight", 1));
    EXPECT_TRUE(metric_is("read_queue", 0));
    EXPECT_TRUE(metric_is("read_timeouts_total", 2));
    EXPECT_TRUE(metric_is("circuit_opened_total", 0));
    const auto pending = peer.metrics();
    EXPECT_EQ(PeerPhaseCount(pending, "get", "read_total"), 1);
    EXPECT_EQ(PeerPhaseCount(pending, "exists", "read_total"), 2);
    EXPECT_EQ(PeerPhaseCount(pending, "get", "read_queue_wait"), 1);
    EXPECT_EQ(PeerPhaseCount(pending, "exists", "read_queue_timeout"), 1);
    EXPECT_EQ(PeerPhaseCount(pending, "get", "read_timeout_drain"), 0);
    EXPECT_EQ(PeerPhaseCount(pending, "exists", "read_queue_wait"), 0);
    storage->release_get();
    const auto timeout_error =
        tl::make_unexpected(ErrorCode::OPERATION_TIMEOUT);
    EXPECT_EQ(active.get().at(0), timeout_error);
    EXPECT_EQ(queued1.get().at(0), timeout_error);
    ASSERT_TRUE(WaitForColdCondition([&] {
        return PeerPhaseCount(peer.metrics(), "get", "read_timeout_drain") == 1;
    }));
    const auto drained = peer.metrics();
    EXPECT_EQ(PeerPhaseCount(drained, "exists", "read_timeout_drain"), 0);
    EXPECT_TRUE(metric_is("read_inflight", 0));
    const auto available = lookup();
    ASSERT_TRUE(available.at(0));
    EXPECT_TRUE(*available.at(0));

    {
        std::lock_guard lock(storage->mutex);
        storage->failed_get_size = value.size();
    }
    // The Query did not reset the active GET timeout. Two more GET failures
    // trip the circuit; the queued timeout must not count as a third failure.
    EXPECT_EQ(peer.read({key}).at(0), tl::make_unexpected(ErrorCode::RPC_FAIL));
    EXPECT_TRUE(metric_is("circuit_opened_total", 0));
    EXPECT_EQ(peer.read({key}).at(0), tl::make_unexpected(ErrorCode::RPC_FAIL));
    EXPECT_TRUE(metric_is("circuit_opened_total", 1));
}

TEST_F(P2PRealClientTest, ConcurrentColdReadsShareOnlyTheInFlightResult) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "30000");
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_get = true;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto& peer = *RealClientTestHelper::native_client(client)->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string key = "shared_cold_read";
    const std::string value(128, 's');
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    const auto read = [&] { return peer.read({key}); };
    auto first = std::async(std::launch::async, read);
    EXPECT_TRUE(storage->wait_for_get());
    const auto dispatched = storage->read_counts();
    auto second = std::async(std::launch::async, read);
    EXPECT_TRUE(WaitForColdCondition([&] {
        return peer.metrics().find("p2p_kvcs_cold_read_joined_total 1\n") !=
               std::string::npos;
    }));
    storage->release_get();
    const auto a = first.get();
    const auto b = second.get();
    ASSERT_TRUE(a.at(0) && *a[0]);
    ASSERT_TRUE(b.at(0) && *b[0]);
    EXPECT_EQ(*a[0], *b[0]);
    EXPECT_EQ(storage->read_counts(), dispatched);
    const auto metrics = peer.metrics();
    EXPECT_EQ(PeerPhaseCount(metrics, "get", "read_total"), 2);
    EXPECT_EQ(PeerPhaseCount(metrics, "get", "read_queue_wait"), 1);
    EXPECT_EQ(PeerPhaseCount(metrics, "get", "inline_alloc_lock_wait"), 1);

    const auto reread = read();
    ASSERT_TRUE(reread.at(0) && *reread[0]);
    EXPECT_EQ(**reread[0], **a[0]);
    EXPECT_EQ(storage->read_counts().second, dispatched.second + 1);
}

TEST_F(P2PRealClientTest, ColdReadsShareQueuedIdenticalJobs) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "30000");
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_get = true;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto& peer = *RealClientTestHelper::native_client(client)->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string active_key = "active_cold_read";
    const std::string queued_key = "queued_shared_cold_read";
    const std::string active_value(128, 'a');
    const std::string queued_value(128, 'q');
    ASSERT_EQ(client.put(active_key, active_value, local), 0);
    ASSERT_EQ(client.put(queued_key, queued_value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(active_value));
    ASSERT_TRUE(storage->wait_for_value(queued_value));

    auto active =
        std::async(std::launch::async, [&] { return peer.read({active_key}); });
    EXPECT_TRUE(storage->wait_for_get());
    const auto dispatched = storage->read_counts();
    const auto read = [&] { return peer.read({queued_key}); };
    auto first = std::async(std::launch::async, read);
    EXPECT_TRUE(WaitForColdCondition([&] {
        return peer.metrics().find("p2p_kvcs_cold_read_queue 1\n") !=
               std::string::npos;
    }));
    auto second = std::async(std::launch::async, read);
    EXPECT_TRUE(WaitForColdCondition([&] {
        return peer.metrics().find("p2p_kvcs_cold_read_joined_total 1\n") !=
               std::string::npos;
    }));
    storage->release_get();
    EXPECT_TRUE(active.get().at(0));
    const auto a = first.get();
    const auto b = second.get();
    ASSERT_TRUE(a.at(0) && *a[0]);
    ASSERT_TRUE(b.at(0) && *b[0]);
    EXPECT_EQ(*a[0], *b[0]);
    EXPECT_EQ(storage->read_counts().second, dispatched.second + 1);
}

TEST_F(P2PRealClientTest, ColdReadsWithInvalidKeysDoNotShareResults) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "30000");
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_get = true;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto& client = *clients_[0];
    auto& peer = *RealClientTestHelper::native_client(client)->kvcs_peer_;
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string key = "cold_read_with_invalid_keys";
    const std::string value(128, 's');
    ASSERT_EQ(client.put(key, value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));

    auto first =
        std::async(std::launch::async, [&] { return peer.read({key, ""}); });
    EXPECT_TRUE(storage->wait_for_get());
    const auto dispatched = storage->read_counts();
    auto second = std::async(std::launch::async, [&] {
        return peer.read({key, std::string(4097, 'x')});
    });
    EXPECT_TRUE(WaitForColdCondition([&] {
        return peer.metrics().find("p2p_kvcs_cold_read_queue 1\n") !=
               std::string::npos;
    }));
    storage->release_get();
    for (const auto& items : {first.get(), second.get()}) {
        ASSERT_TRUE(items.at(0) && *items[0]);
        EXPECT_EQ(items.at(1), tl::make_unexpected(ErrorCode::INVALID_KEY));
    }
    EXPECT_EQ(storage->read_counts().second, dispatched.second + 1);
}

TEST_F(P2PRealClientTest, StoppingColdPeerWakesReadBeforeSdkReturns) {
    const ScopedTestEnv timeout("MOONCAKE_KVCS_COLD_TIMEOUT_MS", "30000");
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_get = true;
    ASSERT_NO_FATAL_FAILURE(start_cold_clients_(storage, 1));
    ASSERT_NO_FATAL_FAILURE(enable_fake_cold_peer_(0));
    auto client = clients_[0];
    auto service = RealClientTestHelper::native_client(*client);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string value(128, 's');
    ASSERT_EQ(client->put("stop_cold", value, local), 0);
    ASSERT_TRUE(storage->wait_for_value(value));
    ASSERT_EQ(client->remove("stop_cold"), 0);
    ASSERT_TRUE(
        wait_for_ordinary_removal_(service->get_master_client(), "stop_cold"));

    auto read = std::async(std::launch::async, [client] {
        return client->get_buffer("stop_cold");
    });
    EXPECT_TRUE(storage->wait_for_get());
    auto stop = std::async(std::launch::async, [service] { service->stop(); });
    EXPECT_EQ(read.wait_for(COLD_TEST_TIMEOUT), std::future_status::ready);
    EXPECT_EQ(stop.wait_for(COLD_TEST_TIMEOUT), std::future_status::ready);
    storage->release_get();
    stop.get();
    EXPECT_EQ(read.get(), nullptr);
    EXPECT_TRUE(storage->wait_for_get_completion());
}

#endif

TEST_F(P2PRealClientTest, LegacyInitAllReportsNotImplemented) {
    RealClient client;
    auto readiness = client.service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(client.init_all("tcp", "", 16 * 1024 * 1024),
              ToInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_FALSE(client.is_initialized());
}

TEST_F(P2PRealClientTest, OmittedConfigsUseRuntimeDefaultsForSingleAndBatch) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    const std::string value("single\0payload", 14);
    ASSERT_EQ(clients_[0]->put("default_single", value), 0);
    expect_owner_("default_single", client_ids_[1], value.size());
    expect_value_(clients_[0]->get_buffer("default_single"), value);
    EXPECT_EQ(clients_[0]->is_exist("default_single"), 1);
    EXPECT_EQ(clients_[0]->get_size("default_single"), value.size());

    const std::vector<std::string> keys = {"default_batch_a",
                                           "default_batch_b"};
    const std::vector<std::string> values = {"first", "second batch value"};
    const std::vector<std::span<const char>> spans = {values[0], values[1]};
    ASSERT_EQ(clients_[0]->put_batch(keys, spans), 0);
    const auto buffers = clients_[0]->batch_get_buffer(keys);
    ASSERT_EQ(buffers.size(), keys.size());
    const auto descriptors = clients_[0]->batch_get_replica_desc(keys);
    ASSERT_EQ(descriptors.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        SCOPED_TRACE(keys[i]);
        expect_value_(buffers[i], values[i]);
        ASSERT_TRUE(descriptors.contains(keys[i]));
        ASSERT_EQ(descriptors.at(keys[i]).size(), 1);
        EXPECT_EQ(descriptors.at(keys[i]).front().client_id, client_ids_[1]);
        EXPECT_EQ(descriptors.at(keys[i]).front().object_size,
                  values[i].size());
    }
    EXPECT_EQ(clients_[0]->batch_is_exist(keys), (std::vector<int>{1, 1}));
}

TEST_F(P2PRealClientTest, ExplicitConfigsOverrideRuntimeDefaults) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    P2PReadRouteConfig read;
    read.max_candidates = 1;

    const std::string value = "explicit configuration";
    ASSERT_EQ(clients_[0]->put("explicit_single", value, local), 0);
    expect_owner_("explicit_single", client_ids_[0], value.size());
    expect_value_(clients_[1]->get_buffer("explicit_single", read), value);

    const std::vector<std::string> keys = {"explicit_batch_a",
                                           "explicit_batch_b"};
    const std::vector<std::string> values = {"explicit first",
                                             "explicit second"};
    const std::vector<std::span<const char>> spans = {values[0], values[1]};
    ASSERT_EQ(clients_[0]->put_batch(keys, spans, local), 0);
    const auto buffers = clients_[1]->batch_get_buffer(keys, read);
    ASSERT_EQ(buffers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        SCOPED_TRACE(keys[i]);
        expect_owner_(keys[i], client_ids_[0], values[i].size());
        expect_value_(buffers[i], values[i]);
    }
}

TEST_F(P2PRealClientTest,
       ReadConfigsPreserveRuntimeDefaultsAndExplicitOverrides) {
    ASSERT_NO_FATAL_FAILURE(start_clients_(2, "127.0.0.1", 101));
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    P2PReadRouteConfig allowed;
    allowed.priority_limit = 0;

    // Store on the other client and read each fresh key with restrictive
    // defaults first. A local hit or an already cached route bypasses the
    // master's route filter, so neither can validate read config forwarding.
    const std::string single_key = "read_config_single";
    const std::string single_value = "filtered remote single";
    ASSERT_EQ(clients_[0]->put(single_key, single_value, local), 0);
    expect_owner_(single_key, client_ids_[0], single_value.size());
    EXPECT_EQ(clients_[1]->get_buffer(single_key), nullptr);
    expect_value_(clients_[1]->get_buffer(single_key, allowed), single_value);

    const std::vector<std::string> keys = {"read_config_batch_a",
                                           "read_config_batch_b"};
    const std::vector<std::string> values = {"filtered first",
                                             "filtered second"};
    const std::vector<std::span<const char>> spans = {values[0], values[1]};
    ASSERT_EQ(clients_[0]->put_batch(keys, spans, local), 0);
    const auto filtered = clients_[1]->batch_get_buffer(keys);
    ASSERT_EQ(filtered.size(), keys.size());
    for (const auto& buffer : filtered) EXPECT_EQ(buffer, nullptr);

    const auto buffers = clients_[1]->batch_get_buffer(keys, allowed);
    ASSERT_EQ(buffers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        SCOPED_TRACE(keys[i]);
        expect_value_(buffers[i], values[i]);
    }
}

TEST_F(P2PRealClientTest, RegisteredBufferSingleAndBatchRoundTrips) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    auto service = RealClientTestHelper::native_client(*clients_[0]);
    ASSERT_NE(service, nullptr);
    const auto& allocator = service->local_buffer_allocator_;
    ASSERT_NE(allocator, nullptr);
    auto source = allocator->allocate(32);
    auto destination = allocator->allocate(32);
    ASSERT_TRUE(source.has_value());
    ASSERT_TRUE(destination.has_value());
    const std::string value = "registered buffer payload";
    std::memcpy(source->ptr(), value.data(), value.size());
    ASSERT_EQ(
        clients_[0]->put_from("buffer_single", source->ptr(), value.size()), 0);
    ASSERT_EQ(clients_[0]->get_into("buffer_single", destination->ptr(),
                                    value.size()),
              value.size());
    EXPECT_EQ(std::memcmp(destination->ptr(), value.data(), value.size()), 0);

    const std::vector<std::string> keys = {"buffer_batch"};
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    P2PReadRouteConfig read;
    read.max_candidates = 1;
    EXPECT_EQ(clients_[0]->batch_put_from(keys, {source->ptr()}, {value.size()},
                                          local),
              (std::vector<int>{0}));
    std::memset(destination->ptr(), 0, value.size());
    EXPECT_EQ(clients_[0]->batch_get_into(keys, {destination->ptr()},
                                          {value.size()}, read),
              (std::vector<int64_t>{static_cast<int64_t>(value.size())}));
    EXPECT_EQ(std::memcmp(destination->ptr(), value.data(), value.size()), 0);
}

TEST_F(P2PRealClientTest, PutFromWithMetadataPreservesNonEmptyParts) {
    ASSERT_NO_FATAL_FAILURE(
        start_clients_(2, "127.0.0.1", 0, TransferDirectionMode::FORWARD));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    ASSERT_NE(service, nullptr);
    const auto& allocator = service->local_buffer_allocator_;
    ASSERT_NE(allocator, nullptr);
    const std::string metadata("m\0d", 3);
    const std::string data = "payload";
    auto header = allocator->allocate(metadata.size());
    auto body = allocator->allocate(data.size());
    ASSERT_TRUE(header.has_value());
    ASSERT_TRUE(body.has_value());
    std::memcpy(header->ptr(), metadata.data(), metadata.size());
    std::memcpy(body->ptr(), data.data(), data.size());

    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(
        client.put_from_with_metadata("metadata_only", nullptr, header->ptr(),
                                      0, metadata.size(), local),
        0);
    expect_value_(client.get_buffer("metadata_only"), metadata);
    ASSERT_EQ(client.put_from_with_metadata("data_only", body->ptr(), nullptr,
                                            data.size(), 0, local),
              0);
    expect_value_(client.get_buffer("data_only"), data);
    ASSERT_EQ(
        client.put_from_with_metadata("combined", body->ptr(), header->ptr(),
                                      data.size(), metadata.size(), local),
        0);
    expect_value_(client.get_buffer("combined"), metadata + data);
    EXPECT_EQ(
        client.put_from_with_metadata("empty", nullptr, nullptr, 0, 0, local),
        0);
    EXPECT_EQ(client.is_exist("empty"), 0);

    // The runtime defaults force a remote write. FORWARD accepts one slice.
    ASSERT_EQ(client.put_from_with_metadata("remote_metadata", nullptr,
                                            header->ptr(), 0, metadata.size()),
              0);
    expect_value_(clients_[1]->get_buffer("remote_metadata"), metadata);
    EXPECT_EQ(client.put_from_with_metadata("remote_combined", body->ptr(),
                                            header->ptr(), data.size(),
                                            metadata.size()),
              -ToInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_EQ(client.is_exist("remote_combined"), 0);
}

TEST_F(P2PRealClientTest, PutFromWithMetadataRejectsInvalidInputs) {
    RealClient uninitialized;
    EXPECT_EQ(
        uninitialized.put_from_with_metadata("empty", nullptr, nullptr, 0, 0),
        -1);

    ASSERT_NO_FATAL_FAILURE(start_clients_(1));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::native_client(client);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->local_buffer_allocator_, nullptr);
    auto header = service->local_buffer_allocator_->allocate(1);
    ASSERT_TRUE(header.has_value());
    std::memset(header->ptr(), 'm', 1);

    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    EXPECT_EQ(client.put_from_with_metadata("null_data", nullptr, header->ptr(),
                                            1, 1, local),
              -1);
    EXPECT_EQ(client.put_from_with_metadata("null_metadata", nullptr, nullptr,
                                            0, 1, local),
              -1);
    auto invalid = local;
    invalid.local_write_waterline = 0.0;
    EXPECT_EQ(client.put_from_with_metadata("invalid_config", nullptr,
                                            header->ptr(), 0, 1, invalid),
              -ToInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(
        client.batch_is_exist({"null_data", "null_metadata", "invalid_config"}),
        (std::vector<int>{0, 0, 0}));
}

TEST_F(P2PRealClientTest, ReadIntoAcceptsCapacityAndRejectsShortBuffers) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    check_read_into_capacities_();
}

TEST_F(P2PRealClientTest,
       ForwardReadIntoAcceptsCapacityAndRejectsShortBuffers) {
    ASSERT_NO_FATAL_FAILURE(
        start_clients_(2, "127.0.0.1", 0, TransferDirectionMode::FORWARD));
    check_read_into_capacities_();
}

TEST_F(P2PRealClientTest, MemcpyReadIntoAcceptsCapacityAndRejectsShortBuffers) {
    ASSERT_NO_FATAL_FAILURE(start_clients_(2, "127.0.0.1", 0,
                                           TransferDirectionMode::REVERSE,
                                           LocalTransferMode::MEMCPY));
    check_read_into_capacities_();
}

TEST_F(P2PRealClientTest, ScatterReadPreservesUnusedDestinationBytes) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    const std::string key = "scatter_capacity";
    const std::string value = std::string(1024, 'a') + std::string(1976, 'b');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    for (size_t reader = 0; reader < clients_.size(); ++reader) {
        SCOPED_TRACE(reader == 0 ? "local" : "remote");
        auto service = RealClientTestHelper::native_client(*clients_[reader]);
        ASSERT_NE(service, nullptr);
        const auto& allocator = service->local_buffer_allocator_;
        ASSERT_NE(allocator, nullptr);
        auto first = allocator->allocate(1024);
        auto second = allocator->allocate(8192);
        auto unused = allocator->allocate(256);
        ASSERT_TRUE(first.has_value());
        ASSERT_TRUE(second.has_value());
        ASSERT_TRUE(unused.has_value());
        for (const auto* buffer : {&*first, &*second, &*unused}) {
            std::memset(buffer->ptr(), 0x5a, buffer->size());
        }
        EXPECT_EQ(clients_[reader]->batch_get_into_multi_buffers(
                      {key}, {{first->ptr(), second->ptr(), unused->ptr()}},
                      {{1024, 8192, 256}}, false),
                  (std::vector<int>{3000}));
        EXPECT_EQ(std::memcmp(first->ptr(), value.data(), 1024), 0);
        EXPECT_EQ(std::memcmp(second->ptr(), value.data() + 1024, 1976), 0);
        expect_sentinel_(*second, 1976);
        expect_sentinel_(*unused);

        std::memset(first->ptr(), 0x5a, first->size());
        std::memset(second->ptr(), 0x5a, second->size());
        EXPECT_EQ(
            clients_[reader]->batch_get_into_multi_buffers(
                {key}, {{first->ptr(), second->ptr()}}, {{1024, 1975}}, false),
            (std::vector<int>{ToInt(ErrorCode::INVALID_PARAMS)}));
        expect_sentinel_(*first);
        expect_sentinel_(*second);
    }
}

TEST_F(P2PRealClientTest, ScatterReadRejectsMismatchedInnerSizes) {
    ASSERT_NO_FATAL_FAILURE(start_clients_(1));
    const std::string key = "scatter_shape";
    const std::string value = "shape validation";
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    auto native = RealClientTestHelper::native_client(*clients_[0]);
    ASSERT_NE(native, nullptr);
    ASSERT_NE(native->local_buffer_allocator_, nullptr);
    auto buffer = native->local_buffer_allocator_->allocate(4096);
    ASSERT_TRUE(buffer.has_value());
    std::memset(buffer->ptr(), 0x5a, buffer->size());

    for (const auto& sizes :
         std::vector<std::vector<size_t>>{{}, {4096, 4096}}) {
        SCOPED_TRACE(sizes.size());
        EXPECT_EQ(clients_[0]->batch_get_into_multi_buffers(
                      {key}, {{buffer->ptr()}}, {sizes}, false),
                  (std::vector<int>{ToInt(ErrorCode::INVALID_PARAMS)}));
        expect_sentinel_(*buffer);
    }

    // Reject the entire batch before writing even the valid first entry.
    auto results = native->batch_get(
        {key, key}, {{buffer->ptr()}, {buffer->ptr()}}, {{4096}, {}});
    ASSERT_EQ(results.size(), 2);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    expect_sentinel_(*buffer);
}

TEST_F(P2PRealClientTest, PeerReadRequiresExactTransferLength) {
    ASSERT_NO_FATAL_FAILURE(start_clients_(1));
    const std::string key = "peer_capacity";
    const std::string value(3000, 'p');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    const auto descriptors = clients_[0]->get_replica_desc(key);
    ASSERT_EQ(descriptors.size(), 1);
    PeerClient peer;
    ASSERT_TRUE(peer.connect(descriptors.front().ip_address + ":" +
                             std::to_string(descriptors.front().rpc_port)));
    auto pool = ClientBufferAllocator::create(2 * 1024 * 1024, "tcp");
    auto destination = pool->allocate(1024 * 1024);
    ASSERT_TRUE(destination.has_value());
    // Keep the allocation alive through engine teardown on assertion failure.
    TransferEngine receiver;
    ASSERT_EQ(receiver.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!receiver.isUsingTent()) {
        ASSERT_NE(receiver.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(receiver.registerLocalMemory(pool->get_base(), pool->size(), "*",
                                           /*remote_accessible=*/false),
              0);
    RemoteReadRequest request;
    request.key = key;
    request.dest_buffers = {{receiver.getLocalIpAndPort(),
                             reinterpret_cast<uint64_t>(destination->ptr()),
                             value.size()}};
    // Public Get clips capacity using metadata. The peer RPC retains exact
    // lengths so a stale route cannot report bytes that the owner never wrote.
    std::memset(destination->ptr(), 0x5a, destination->size());
    ASSERT_TRUE(peer.read_remote_data(request));
    EXPECT_EQ(std::memcmp(destination->ptr(), value.data(), value.size()), 0);
    expect_sentinel_(*destination, value.size());

    for (const auto size : {value.size() - 1, destination->size()}) {
        SCOPED_TRACE(size);
        std::memset(destination->ptr(), 0x5a, destination->size());
        request.dest_buffers.front().size = size;
        auto result = peer.read_remote_data(request);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        expect_sentinel_(*destination);
    }
    EXPECT_EQ(receiver.unregisterLocalMemory(pool->get_base()), 0);
}

TEST_F(P2PRealClientTest, StaleReadRouteCannotReportUnwrittenBytes) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    const std::string key = "replaced_object_size";
    const std::string original(3000, 'a');
    const std::string replacement(1000, 'b');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, original, local), 0);
    auto service = RealClientTestHelper::native_client(*clients_[1]);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->local_buffer_allocator_, nullptr);
    auto destination = service->local_buffer_allocator_->allocate(4096);
    ASSERT_TRUE(destination.has_value());
    // Populate the reader's route cache before replacing the owner's object.
    ASSERT_EQ(
        clients_[1]->get_into(key, destination->ptr(), destination->size()),
        original.size());
    ASSERT_EQ(clients_[0]->remove_local(key), 0);
    ASSERT_EQ(clients_[0]->put(key, replacement, local), 0);
    std::memset(destination->ptr(), 0x5a, destination->size());
    const int64_t size =
        clients_[1]->get_into(key, destination->ptr(), destination->size());
    EXPECT_TRUE(size < 0 || size == static_cast<int64_t>(replacement.size()));
    if (size < 0) {
        expect_sentinel_(*destination);
    } else if (size == static_cast<int64_t>(replacement.size())) {
        EXPECT_EQ(std::memcmp(destination->ptr(), replacement.data(),
                              replacement.size()),
                  0);
        expect_sentinel_(*destination, replacement.size());
    }

    auto buffer = clients_[1]->get_buffer(key);
    if (buffer) {
        expect_value_(buffer, replacement);
    }
}

TEST_F(P2PRealClientTest, IPv6LoopbackPutGet) {
    // TE reads its address-family setting once per process. CTest runs this
    // case separately with MC_USE_IPV6=1, without IPv4 fixtures in that
    // process.
    const char* use_ipv6 = std::getenv("MC_USE_IPV6");
    if (!use_ipv6 || std::string(use_ipv6) != "1") {
        GTEST_SKIP()
            << "Run this case in a separate process with MC_USE_IPV6=1";
    }
    const int fd = socket(AF_INET6, SOCK_STREAM, 0);
    if (fd < 0) {
        const int error = errno;
        LOG(WARNING) << "IPv6 socket unavailable: " << std::strerror(error);
        GTEST_SKIP() << "IPv6 socket unavailable: " << std::strerror(error);
    }
    sockaddr_in6 address{};
    address.sin6_family = AF_INET6;
    address.sin6_addr = in6addr_loopback;
    const int bind_result =
        bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    const int error = errno;
    close(fd);
    if (bind_result != 0) {
        LOG(WARNING) << "IPv6 loopback unavailable: " << std::strerror(error);
        GTEST_SKIP() << "IPv6 loopback unavailable: " << std::strerror(error);
    }

    ASSERT_NO_FATAL_FAILURE(start_clients_(2, "[::1]"));
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string value = "P2P RealClient IPv6 loopback";
    ASSERT_EQ(clients_[0]->put("ipv6_loopback", value, local), 0);
    expect_value_(clients_[0]->get_buffer("ipv6_loopback"), value);
    // The second client must contact the published IPv6 peer RPC endpoint.
    expect_value_(clients_[1]->get_buffer("ipv6_loopback"), value);
    const auto descriptors = clients_[0]->get_replica_desc("ipv6_loopback");
    ASSERT_EQ(descriptors.size(), 1);
    EXPECT_EQ(descriptors.front().ip_address, "::1");
    EXPECT_NE(descriptors.front().rpc_port, 0);
    EXPECT_EQ(descriptors.front().object_size, value.size());
}

}  // namespace testing
}  // namespace mooncake
