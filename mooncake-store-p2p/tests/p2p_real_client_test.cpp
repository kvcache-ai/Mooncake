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
#include <memory>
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

#define private public
#include "client/p2p_client_service.h"
#undef private

#include "real_client_test_helper.h"
#include "test_p2p_server_helpers.h"

namespace mooncake {
namespace testing {
namespace {

using namespace std::chrono_literals;
constexpr auto kColdTestTimeout = 5s;

template <typename Predicate>
bool WaitForColdCondition(Predicate ready) {
    const auto deadline = std::chrono::steady_clock::now() + kColdTestTimeout;
    do {
        if (ready()) return true;
        std::this_thread::sleep_for(10ms);
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}

struct FakeColdStorage {
    bool WaitForPut() {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock, kColdTestTimeout,
                                [&] { return put_started; });
    }

    void ReleasePut() {
        std::lock_guard lock(mutex);
        put_released = true;
        changed.notify_all();
    }

    // Configured before installing any drivers; zero disables size matching.
    bool hold_put = false;
    size_t failed_put_size = 0;
    size_t confirmed_missing_size = 0;

    // One fake driver per opted-in peer shares this backend.
    // mutex protects the gate and the objects map.
    std::mutex mutex;
    std::condition_variable changed;
    bool put_started = false;
    bool put_released = false;
    std::unordered_map<std::string, std::string> objects;
};

class RecordingColdDriver final : public P2PKvcsDriver {
   public:
    explicit RecordingColdDriver(std::shared_ptr<FakeColdStorage> storage)
        : storage_(std::move(storage)) {}

    std::vector<ErrorCode> Get(const std::vector<P2PKvcsIo>& io,
                               Deadline) override {
        std::lock_guard lock(storage_->mutex);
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
            results.push_back(offset == value.size()
                                  ? ErrorCode::OK
                                  : ErrorCode::INVALID_PARAMS);
        }
        return results;
    }

    std::vector<ErrorCode> Put(const std::vector<P2PKvcsIo>& io,
                               Deadline deadline) override {
        std::unique_lock lock(storage_->mutex);
        storage_->put_started = true;
        storage_->changed.notify_all();
        if (storage_->hold_put &&
            !storage_->changed.wait_until(
                lock,
                std::min(deadline,
                         std::chrono::steady_clock::now() + kColdTestTimeout),
                [&] { return storage_->put_released; })) {
            return {io.size(), ErrorCode::RPC_FAIL};
        }
        std::vector<ErrorCode> results;
        for (const auto& item : io) {
            if (item.object_size == storage_->failed_put_size) {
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
            storage_->objects.insert_or_assign(item.root_key, std::move(value));
            results.push_back(ErrorCode::OK);
        }
        return results;
    }

    std::vector<ErrorCode> Probe(const std::vector<P2PKvcsIo>& io,
                                 Deadline) override {
        const auto missing_size = storage_->confirmed_missing_size;
        if (missing_size == 0) return {io.size(), ErrorCode::OK};
        std::vector<ErrorCode> results;
        for (const auto& item : io) {
            results.push_back(item.object_size == missing_size
                                  ? ErrorCode::OBJECT_NOT_FOUND
                                  : ErrorCode::RPC_FAIL);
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

    void StartClients(
        size_t count = 2, const std::string& host = "127.0.0.1",
        int default_read_priority = 0,
        TransferDirectionMode direction = TransferDirectionMode::REVERSE,
        LocalTransferMode local_mode = LocalTransferMode::TE,
        bool enable_kvcs_on_master = false,
        size_t route_cache_max_memory_bytes = 0) {
        InProcP2PMasterConfig master_config;
        if (enable_kvcs_on_master) {
            master_config.kvcs_index_max_bytes = 1024;
            master_config.kvcs_enabled = true;
        }
        ASSERT_TRUE(master_.Start(master_config));
        P2PMasterClient observer(generate_uuid());
        ASSERT_EQ(observer.Connect(master_.master_address()), ErrorCode::OK);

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
            config.enable_metric_collection = false;
            config.async_sender_thread_count = 0;
            config.te_async_poll_worker_num = 2;
            config.transfer_direction_mode = direction;
            config.local_transfer_mode = local_mode;
            config.route_cache_max_memory_bytes = route_cache_max_memory_bytes;
            // A non-default runtime policy makes dropping nullopt observable.
            config.runtime_config_json = Json::Value(Json::objectValue);
            config.runtime_config_json["write"]["remote_weight"] = 1.0;
            config.runtime_config_json["write"]["local_write_waterline"] = 0.0;
            config.runtime_config_json["read"]["p2p_config"]["priority_limit"] =
                default_read_priority;

            auto client = RealClient::create();
            clients_.push_back(client);
            ASSERT_EQ(client->setup(config), 0);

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
            EXPECT_EQ(client->tearDownAll(), 0);
        }
        clients_.clear();
        master_.Stop();
    }

    void ExpectValue(const std::shared_ptr<BufferHandle>& buffer,
                     const std::string& value) {
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->size(), value.size());
        EXPECT_EQ(std::string(static_cast<const char*>(buffer->ptr()),
                              buffer->size()),
                  value);
    }

    void ExpectOwner(const std::string& key, const UUID& client_id,
                     size_t object_size) {
        const auto descriptors = clients_[0]->get_replica_desc(key);
        ASSERT_EQ(descriptors.size(), 1);
        EXPECT_EQ(descriptors.front().client_id, client_id);
        EXPECT_EQ(descriptors.front().object_size, object_size);
        EXPECT_NE(descriptors.front().rpc_port, 0);
    }

    void EnableFakeColdPeer(size_t peer, P2PKvcsPeer::DriverFactory factory) {
        auto service = RealClientTestHelper::NativeClient(*clients_[peer]);
        ASSERT_NE(service, nullptr);
        ASSERT_FALSE(service->kvcs_peer_->IsEnabled());
        service->kvcs_peer_ = std::make_unique<P2PKvcsPeer>(
            service->GetMasterClient(), [] { return true; },
            std::move(factory));
        ASSERT_EQ(service->kvcs_peer_->SetEnabled(true), ErrorCode::OK);
    }

    void EnableFakeColdPeer(size_t peer,
                            const std::shared_ptr<FakeColdStorage>& storage) {
        EnableFakeColdPeer(
            peer,
            [storage](const P2PKvcsDriverConfig&)
                -> tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode> {
                return std::unique_ptr<P2PKvcsDriver>(
                    std::make_unique<RecordingColdDriver>(storage));
            });
    }

    static bool WaitForColdLayout(P2PMasterClient& observer,
                                  const std::string& key, size_t size) {
        return WaitForColdCondition([&] {
            const auto layouts = observer.BatchGetKvcsLayout({key});
            return layouts.size() == 1 && layouts.front() &&
                   layouts.front()->object_size == size;
        });
    }

    static bool WaitForOrdinaryRemoval(P2PMasterClient& observer,
                                       const std::string& key) {
        return WaitForColdCondition([&] {
            const auto routes =
                observer.GetReadRoute(key, P2PReadRouteConfig{});
            return !routes && routes.error() == ErrorCode::OBJECT_NOT_FOUND;
        });
    }

    void CheckReceiverColdWrite(TransferDirectionMode direction) {
        ASSERT_NO_FATAL_FAILURE(StartClients(2, "127.0.0.1", 0, direction,
                                             LocalTransferMode::TE,
                                             /*enable_kvcs_on_master=*/true));
        auto storage = std::make_shared<FakeColdStorage>();
        // If only the sender offers cold writes, no layout can appear.
        ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(1, storage));
        P2PMasterClient observer(generate_uuid());
        ASSERT_EQ(observer.Connect(master_.master_address()), ErrorCode::OK);
        const std::string key = "receiver_cold_write";
        const std::string value = std::string(129, 'r') + '\0' + "receiver";

        ASSERT_EQ(clients_[0]->put(key, value), 0);
        ExpectOwner(key, client_ids_[1], value.size());
        // The sender is not opted in, so this read cannot use the cold copy.
        ExpectValue(clients_[0]->get_buffer(key), value);
        ASSERT_TRUE(WaitForColdLayout(observer, key, value.size()));

        ASSERT_EQ(clients_[1]->remove(key), 0);
        ASSERT_TRUE(WaitForOrdinaryRemoval(observer, key));
        ExpectValue(clients_[1]->get_buffer(key), value);
    }

    static void ExpectSentinel(const BufferHandle& buffer, size_t offset = 0) {
        const auto* begin = static_cast<const unsigned char*>(buffer.ptr());
        EXPECT_TRUE(std::all_of(begin + offset, begin + buffer.size(),
                                [](unsigned char c) { return c == 0x5a; }));
    }

    void CheckReadIntoCapacities() {
        constexpr size_t capacity = 1024 * 1024;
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
                RealClientTestHelper::NativeClient(*clients_[reader]);
            ASSERT_NE(service, nullptr);
            const auto& allocator = service->local_buffer_allocator_;
            ASSERT_NE(allocator, nullptr);
            auto first = allocator->allocate(capacity);
            auto second = allocator->allocate(capacity);
            ASSERT_TRUE(first.has_value());
            ASSERT_TRUE(second.has_value());
            std::memset(first->ptr(), 0x5a, capacity);
            ASSERT_EQ(
                clients_[reader]->get_into(keys[0], first->ptr(), capacity),
                values[0].size());
            EXPECT_EQ(
                std::memcmp(first->ptr(), values[0].data(), values[0].size()),
                0);
            ExpectSentinel(*first, values[0].size());

            std::memset(first->ptr(), 0x5a, capacity);
            std::memset(second->ptr(), 0x5a, capacity);
            EXPECT_EQ(
                clients_[reader]->batch_get_into(
                    keys, {first->ptr(), second->ptr()}, {capacity, capacity}),
                (std::vector<int64_t>{3000, 5100}));
            EXPECT_EQ(
                std::memcmp(first->ptr(), values[0].data(), values[0].size()),
                0);
            EXPECT_EQ(
                std::memcmp(second->ptr(), values[1].data(), values[1].size()),
                0);
            ExpectSentinel(*first, values[0].size());
            ExpectSentinel(*second, values[1].size());

            std::memset(first->ptr(), 0x5a, capacity);
            EXPECT_EQ(clients_[reader]->get_into(keys[0], first->ptr(),
                                                 values[0].size() - 1),
                      toInt(ErrorCode::INVALID_PARAMS));
            ExpectSentinel(*first);
            std::memset(second->ptr(), 0x5a, capacity);
            EXPECT_EQ(
                clients_[reader]->batch_get_into(
                    keys, {first->ptr(), second->ptr()},
                    {values[0].size() - 1, capacity}),
                (std::vector<int64_t>{toInt(ErrorCode::INVALID_PARAMS), 5100}));
            ExpectSentinel(*first);
            EXPECT_EQ(
                std::memcmp(second->ptr(), values[1].data(), values[1].size()),
                0);
            ExpectSentinel(*second, values[1].size());
        }
    }

    InProcP2PMaster master_;
    std::vector<std::shared_ptr<RealClient>> clients_;
    std::vector<UUID> client_ids_;
};

TEST_F(P2PRealClientTest, SetupAndIdempotentClose) {
    ASSERT_NO_FATAL_FAILURE(StartClients(1));
    auto& client = clients_[0];
    EXPECT_TRUE(client->is_initialized());
    EXPECT_EQ(client->deployment_mode(), DeploymentMode::P2P);
    EXPECT_FALSE(client->get_hostname().empty());
    {
        auto service = RealClientTestHelper::NativeClient(*client);
        ASSERT_NE(service, nullptr);
        ASSERT_NE(service->local_buffer_allocator_, nullptr);
    }
    ASSERT_TRUE(client->service_ready_internal());

    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(client->is_initialized());
    EXPECT_EQ(client->deployment_mode(), DeploymentMode::P2P);
    EXPECT_TRUE(client->get_hostname().empty());
    EXPECT_EQ(client->tearDownAll(), 0);
    auto readiness = client->service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::SHUTTING_DOWN);
    const std::string value = "closed";
    EXPECT_LT(client->put("after_close", value), 0);
}

TEST_F(P2PRealClientTest, ColdMetadataRequiresPeerOptIn) {
    class FakeColdDriver final : public P2PKvcsDriver {
       public:
        std::vector<ErrorCode> Get(const std::vector<P2PKvcsIo>& io,
                                   Deadline) override {
            for (const auto& item : io) {
                for (const auto& slice : item.slices) {
                    std::memset(slice.ptr, 0x6b, slice.size);
                }
            }
            return std::vector<ErrorCode>(io.size(), ErrorCode::OK);
        }
        std::vector<ErrorCode> Put(const std::vector<P2PKvcsIo>& io,
                                   Deadline) override {
            return std::vector<ErrorCode>(io.size(), ErrorCode::RPC_FAIL);
        }
        std::vector<ErrorCode> Probe(const std::vector<P2PKvcsIo>& io,
                                     Deadline) override {
            return std::vector<ErrorCode>(io.size(), ErrorCode::OK);
        }
    };
    ASSERT_NO_FATAL_FAILURE(StartClients(2, "127.0.0.1", 0,
                                         TransferDirectionMode::REVERSE,
                                         LocalTransferMode::TE,
                                         /*enable_kvcs_on_master=*/true));
    ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(
        0,
        [](const P2PKvcsDriverConfig&)
            -> tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode> {
            return std::unique_ptr<P2PKvcsDriver>(
                std::make_unique<FakeColdDriver>());
        }));
    auto service = RealClientTestHelper::NativeClient(*clients_[0]);
    ASSERT_NE(service, nullptr);
    P2PMasterClient publisher(generate_uuid());
    ASSERT_EQ(publisher.Connect(master_.master_address()), ErrorCode::OK);
    const auto registrations =
        publisher.RegisterKvcsObjects({{"cold", {128, 32, {1, 2}}}});
    ASSERT_EQ(registrations.size(), 1u);
    ASSERT_TRUE(registrations.front());

    const std::vector<std::string> keys{"cold", "ready_0", "missing", "cold"};
    EXPECT_EQ(clients_[0]->batchIsExist(keys), (std::vector<int>{1, 1, 0, 1}));
    EXPECT_EQ(clients_[0]->isExist("cold"), 1);
    EXPECT_EQ(clients_[0]->getSize("cold"), 128);
    EXPECT_TRUE(clients_[0]->get_replica_desc("cold").empty());

    EXPECT_EQ(clients_[1]->batchIsExist(keys), (std::vector<int>{0, 1, 0, 0}));
    EXPECT_EQ(clients_[1]->isExist("cold"), 0);
    EXPECT_EQ(clients_[1]->getSize("ready_0"), 5);
    EXPECT_EQ(clients_[1]->getSize("cold"), toInt(ErrorCode::OBJECT_NOT_FOUND));
    ExpectValue(clients_[0]->get_buffer("cold"), std::string(128, 'k'));

    std::string unknown(144, '\0');
    const auto not_found = toInt(ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(clients_[0]->get_into("cold", unknown.data(), unknown.size()),
              not_found);
    EXPECT_EQ(clients_[0]->batch_get_into({"cold"}, {unknown.data()},
                                          {unknown.size()}),
              (std::vector<int64_t>{not_found}));
    EXPECT_EQ(unknown, std::string(144, '\0'));

    auto known = service->local_buffer_allocator_->allocate(144);
    ASSERT_TRUE(known);
    std::memset(known->ptr(), 0, 144);
    EXPECT_EQ(clients_[0]->batch_get_into({"cold"}, {known->ptr()}, {144}),
              (std::vector<int64_t>{128}));
    EXPECT_EQ(std::string_view(static_cast<const char*>(known->ptr()), 144),
              std::string(128, 'k') + std::string(16, '\0'));
    ASSERT_EQ(service->kvcs_peer_->SetEnabled(false), ErrorCode::OK);
    EXPECT_EQ(clients_[0]->getSize("cold"), toInt(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(clients_[0]->getSize("ready_0"), 5);
}

TEST_F(P2PRealClientTest, OrdinaryWriteAndRemoveAreIndependentOfColdWrite) {
    ASSERT_NO_FATAL_FAILURE(
        StartClients(2, "127.0.0.1", 0, TransferDirectionMode::REVERSE,
                     LocalTransferMode::TE,
                     /*enable_kvcs_on_master=*/true,
                     /*route_cache_max_memory_bytes=*/64 * 1024));
    auto storage = std::make_shared<FakeColdStorage>();
    storage->hold_put = true;
    ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(0, storage));
    ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(1, storage));
    P2PMasterClient observer(generate_uuid());
    ASSERT_EQ(observer.Connect(master_.master_address()), ErrorCode::OK);

    const std::string key = "independent_cold_write";
    const std::string value = std::string(257, 'v') + '\0' + "payload";
    auto writer = RealClientTestHelper::NativeClient(*clients_[0]);
    ASSERT_NE(writer, nullptr);
    ASSERT_NE(writer->local_buffer_allocator_, nullptr);
    auto reader = RealClientTestHelper::NativeClient(*clients_[1]);
    ASSERT_NE(reader, nullptr);
    auto source = writer->local_buffer_allocator_->allocate(value.size());
    ASSERT_TRUE(source.has_value());
    std::memcpy(source->ptr(), value.data(), value.size());
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put_from(key, source->ptr(), value.size(), local),
              0);
    ASSERT_TRUE(storage->WaitForPut());

    const auto pending = observer.BatchGetKvcsLayout({key});
    ASSERT_EQ(pending.size(), 1u);
    ASSERT_FALSE(pending.front());
    EXPECT_EQ(pending.front().error(), ErrorCode::OBJECT_NOT_FOUND);
    ExpectOwner(key, client_ids_[0], value.size());
    ExpectValue(clients_[1]->get_buffer(key), value);
    ASSERT_FALSE(reader->LoadCachedRoutes(key).empty());

    // The fake has not touched its slices yet. Reusing the caller's buffer
    // before releasing it exposes a borrowed source instead of an owned copy.
    std::memset(source->ptr(), 'x', value.size());
    storage->ReleasePut();
    ASSERT_TRUE(WaitForColdLayout(observer, key, value.size()));
    source.reset();

    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(WaitForOrdinaryRemoval(observer, key));
    ASSERT_FALSE(reader->LoadCachedRoutes(key).empty());
    ExpectValue(clients_[1]->get_buffer(key), value);
}

TEST_F(P2PRealClientTest, ForwardTcpReceiverRecordsColdWrite) {
    CheckReceiverColdWrite(TransferDirectionMode::FORWARD);
}

TEST_F(P2PRealClientTest, ReverseTcpReceiverRecordsColdWrite) {
    CheckReceiverColdWrite(TransferDirectionMode::REVERSE);
}

TEST_F(P2PRealClientTest, RejectedDuplicateCannotPopulateColdTier) {
    ASSERT_NO_FATAL_FAILURE(StartClients(1, "127.0.0.1", 0,
                                         TransferDirectionMode::REVERSE,
                                         LocalTransferMode::TE,
                                         /*enable_kvcs_on_master=*/true));
    auto storage = std::make_shared<FakeColdStorage>();
    ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(0, storage));
    P2PMasterClient observer(generate_uuid());
    ASSERT_EQ(observer.Connect(master_.master_address()), ErrorCode::OK);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    const std::string key = "ready_0";
    const std::string rejected = "duplicate";
    // Public PUT acknowledges duplicates without replacing the ordinary value.
    ASSERT_EQ(clients_[0]->put(key, rejected, local), 0);
    const std::string marker = "marker";
    ASSERT_EQ(clients_[0]->put("duplicate_test_marker", marker, local), 0);
    ASSERT_TRUE(
        WaitForColdLayout(observer, "duplicate_test_marker", marker.size()));
    ExpectValue(clients_[0]->get_buffer(key), "ready");
    ASSERT_EQ(clients_[0]->remove(key), 0);
    ASSERT_TRUE(WaitForOrdinaryRemoval(observer, key));
    EXPECT_EQ(clients_[0]->get_buffer(key), nullptr);
}

TEST_F(P2PRealClientTest, FailedColdWriteLeavesOrdinaryReplicaReadable) {
    ASSERT_NO_FATAL_FAILURE(StartClients(1, "127.0.0.1", 0,
                                         TransferDirectionMode::REVERSE,
                                         LocalTransferMode::TE,
                                         /*enable_kvcs_on_master=*/true));
    const std::string key = "failed_cold_write";
    const std::string value = "ordinary survives a failed cold write";
    auto storage = std::make_shared<FakeColdStorage>();
    storage->failed_put_size = value.size();
    ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(0, storage));
    P2PMasterClient observer(generate_uuid());
    ASSERT_EQ(observer.Connect(master_.master_address()), ErrorCode::OK);
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    ASSERT_TRUE(storage->WaitForPut());
    const std::string marker = "marker";
    ASSERT_EQ(clients_[0]->put("cold_write_marker", marker, local), 0);
    // The same write worker must process the failed Put before this one can
    // publish. A lookup alone could race the handling of the failed result.
    ASSERT_TRUE(
        WaitForColdLayout(observer, "cold_write_marker", marker.size()));
    const auto layouts = observer.BatchGetKvcsLayout({key});
    ASSERT_EQ(layouts.size(), 1u);
    ASSERT_FALSE(layouts.front());
    EXPECT_EQ(layouts.front().error(), ErrorCode::OBJECT_NOT_FOUND);
    ExpectOwner(key, client_ids_[0], value.size());
    ExpectValue(clients_[0]->get_buffer(key), value);
}

TEST_F(P2PRealClientTest, ColdProbeDeletesOnlyConfirmedMissingLayout) {
    ASSERT_NO_FATAL_FAILURE(StartClients(1, "127.0.0.1", 0,
                                         TransferDirectionMode::REVERSE,
                                         LocalTransferMode::TE,
                                         /*enable_kvcs_on_master=*/true));
    P2PMasterClient observer(generate_uuid());
    ASSERT_EQ(observer.Connect(master_.master_address()), ErrorCode::OK);
    const P2PKvcsLayout uncertain{128, 32, {1, 2}};
    const P2PKvcsLayout missing{256, 64, {3, 4}};
    const std::vector<std::string_view> keys{"ambiguous_probe",
                                             "confirmed_probe"};
    const auto registered = observer.RegisterKvcsObjects(
        {{keys[0], uncertain}, {keys[1], missing}});
    ASSERT_EQ(registered.size(), keys.size());
    ASSERT_TRUE(registered[0]);
    ASSERT_TRUE(registered[1]);

    auto storage = std::make_shared<FakeColdStorage>();
    storage->confirmed_missing_size = missing.object_size;
    ASSERT_NO_FATAL_FAILURE(EnableFakeColdPeer(0, storage));
    // Seed both keys before starting the only probe worker so the ambiguous
    // error and the fake definitive miss are handled in the same batch.
    ASSERT_TRUE(WaitForColdCondition([&] {
        const auto layouts = observer.BatchGetKvcsLayout(keys);
        return layouts.size() == keys.size() && !layouts[1] &&
               layouts[1].error() == ErrorCode::OBJECT_NOT_FOUND;
    }));
    const auto layouts = observer.BatchGetKvcsLayout(keys);
    ASSERT_EQ(layouts.size(), keys.size());
    ASSERT_TRUE(layouts[0]);
    EXPECT_EQ(*layouts[0], uncertain);
    ASSERT_FALSE(layouts[1]);
    EXPECT_EQ(layouts[1].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(P2PRealClientTest, LegacyInitAllReportsNotImplemented) {
    RealClient client;
    auto readiness = client.service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(client.initAll("tcp", "", 16 * 1024 * 1024),
              toInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_FALSE(client.is_initialized());
}

TEST_F(P2PRealClientTest, OmittedConfigsUseRuntimeDefaultsForSingleAndBatch) {
    ASSERT_NO_FATAL_FAILURE(StartClients());
    const std::string value("single\0payload", 14);
    ASSERT_EQ(clients_[0]->put("default_single", value), 0);
    ExpectOwner("default_single", client_ids_[1], value.size());
    ExpectValue(clients_[0]->get_buffer("default_single"), value);
    EXPECT_EQ(clients_[0]->isExist("default_single"), 1);
    EXPECT_EQ(clients_[0]->getSize("default_single"), value.size());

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
        ExpectValue(buffers[i], values[i]);
        ASSERT_TRUE(descriptors.contains(keys[i]));
        ASSERT_EQ(descriptors.at(keys[i]).size(), 1);
        EXPECT_EQ(descriptors.at(keys[i]).front().client_id, client_ids_[1]);
        EXPECT_EQ(descriptors.at(keys[i]).front().object_size,
                  values[i].size());
    }
    EXPECT_EQ(clients_[0]->batchIsExist(keys), (std::vector<int>{1, 1}));
}

TEST_F(P2PRealClientTest, ExplicitConfigsOverrideRuntimeDefaults) {
    ASSERT_NO_FATAL_FAILURE(StartClients());
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    P2PReadRouteConfig read;
    read.max_candidates = 1;

    const std::string value = "explicit configuration";
    ASSERT_EQ(clients_[0]->put("explicit_single", value, local), 0);
    ExpectOwner("explicit_single", client_ids_[0], value.size());
    ExpectValue(clients_[1]->get_buffer("explicit_single", read), value);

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
        ExpectOwner(keys[i], client_ids_[0], values[i].size());
        ExpectValue(buffers[i], values[i]);
    }
}

TEST_F(P2PRealClientTest,
       ReadConfigsPreserveRuntimeDefaultsAndExplicitOverrides) {
    ASSERT_NO_FATAL_FAILURE(StartClients(2, "127.0.0.1", 101));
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
    ExpectOwner(single_key, client_ids_[0], single_value.size());
    EXPECT_EQ(clients_[1]->get_buffer(single_key), nullptr);
    ExpectValue(clients_[1]->get_buffer(single_key, allowed), single_value);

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
        ExpectValue(buffers[i], values[i]);
    }
}

TEST_F(P2PRealClientTest, RegisteredBufferSingleAndBatchRoundTrips) {
    ASSERT_NO_FATAL_FAILURE(StartClients());
    auto service = RealClientTestHelper::NativeClient(*clients_[0]);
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
        StartClients(2, "127.0.0.1", 0, TransferDirectionMode::FORWARD));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::NativeClient(client);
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
    ExpectValue(client.get_buffer("metadata_only"), metadata);
    ASSERT_EQ(client.put_from_with_metadata("data_only", body->ptr(), nullptr,
                                            data.size(), 0, local),
              0);
    ExpectValue(client.get_buffer("data_only"), data);
    ASSERT_EQ(
        client.put_from_with_metadata("combined", body->ptr(), header->ptr(),
                                      data.size(), metadata.size(), local),
        0);
    ExpectValue(client.get_buffer("combined"), metadata + data);
    EXPECT_EQ(
        client.put_from_with_metadata("empty", nullptr, nullptr, 0, 0, local),
        0);
    EXPECT_EQ(client.isExist("empty"), 0);

    // The runtime defaults force a remote write. FORWARD accepts one slice.
    ASSERT_EQ(client.put_from_with_metadata("remote_metadata", nullptr,
                                            header->ptr(), 0, metadata.size()),
              0);
    ExpectValue(clients_[1]->get_buffer("remote_metadata"), metadata);
    EXPECT_EQ(client.put_from_with_metadata("remote_combined", body->ptr(),
                                            header->ptr(), data.size(),
                                            metadata.size()),
              -toInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_EQ(client.isExist("remote_combined"), 0);
}

TEST_F(P2PRealClientTest, PutFromWithMetadataRejectsInvalidInputs) {
    RealClient uninitialized;
    EXPECT_EQ(
        uninitialized.put_from_with_metadata("empty", nullptr, nullptr, 0, 0),
        -1);

    ASSERT_NO_FATAL_FAILURE(StartClients(1));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::NativeClient(client);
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
              -toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(
        client.batchIsExist({"null_data", "null_metadata", "invalid_config"}),
        (std::vector<int>{0, 0, 0}));
}

TEST_F(P2PRealClientTest, ReadIntoAcceptsCapacityAndRejectsShortBuffers) {
    ASSERT_NO_FATAL_FAILURE(StartClients());
    CheckReadIntoCapacities();
}

TEST_F(P2PRealClientTest,
       ForwardReadIntoAcceptsCapacityAndRejectsShortBuffers) {
    ASSERT_NO_FATAL_FAILURE(
        StartClients(2, "127.0.0.1", 0, TransferDirectionMode::FORWARD));
    CheckReadIntoCapacities();
}

TEST_F(P2PRealClientTest, MemcpyReadIntoAcceptsCapacityAndRejectsShortBuffers) {
    ASSERT_NO_FATAL_FAILURE(StartClients(2, "127.0.0.1", 0,
                                         TransferDirectionMode::REVERSE,
                                         LocalTransferMode::MEMCPY));
    CheckReadIntoCapacities();
}

TEST_F(P2PRealClientTest, ScatterReadPreservesUnusedDestinationBytes) {
    ASSERT_NO_FATAL_FAILURE(StartClients());
    const std::string key = "scatter_capacity";
    const std::string value = std::string(1024, 'a') + std::string(1976, 'b');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    for (size_t reader = 0; reader < clients_.size(); ++reader) {
        SCOPED_TRACE(reader == 0 ? "local" : "remote");
        auto service = RealClientTestHelper::NativeClient(*clients_[reader]);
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
        ExpectSentinel(*second, 1976);
        ExpectSentinel(*unused);

        std::memset(first->ptr(), 0x5a, first->size());
        std::memset(second->ptr(), 0x5a, second->size());
        EXPECT_EQ(
            clients_[reader]->batch_get_into_multi_buffers(
                {key}, {{first->ptr(), second->ptr()}}, {{1024, 1975}}, false),
            (std::vector<int>{toInt(ErrorCode::INVALID_PARAMS)}));
        ExpectSentinel(*first);
        ExpectSentinel(*second);
    }
}

TEST_F(P2PRealClientTest, ScatterReadRejectsMismatchedInnerSizes) {
    ASSERT_NO_FATAL_FAILURE(StartClients(1));
    const std::string key = "scatter_shape";
    const std::string value = "shape validation";
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    auto native = RealClientTestHelper::NativeClient(*clients_[0]);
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
                  (std::vector<int>{toInt(ErrorCode::INVALID_PARAMS)}));
        ExpectSentinel(*buffer);
    }

    // Reject the entire batch before writing even the valid first entry.
    auto results = native->BatchGet(
        {key, key}, {{buffer->ptr()}, {buffer->ptr()}}, {{4096}, {}});
    ASSERT_EQ(results.size(), 2);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    ExpectSentinel(*buffer);
}

TEST_F(P2PRealClientTest, PeerReadRequiresExactTransferLength) {
    ASSERT_NO_FATAL_FAILURE(StartClients(1));
    const std::string key = "peer_capacity";
    const std::string value(3000, 'p');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, value, local), 0);
    const auto descriptors = clients_[0]->get_replica_desc(key);
    ASSERT_EQ(descriptors.size(), 1);
    PeerClient peer;
    ASSERT_TRUE(peer.Connect(descriptors.front().ip_address + ":" +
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
    ASSERT_EQ(receiver.registerLocalMemory(pool->getBase(), pool->size(), "*",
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
    ASSERT_TRUE(peer.ReadRemoteData(request));
    EXPECT_EQ(std::memcmp(destination->ptr(), value.data(), value.size()), 0);
    ExpectSentinel(*destination, value.size());

    for (const auto size : {value.size() - 1, destination->size()}) {
        SCOPED_TRACE(size);
        std::memset(destination->ptr(), 0x5a, destination->size());
        request.dest_buffers.front().size = size;
        auto result = peer.ReadRemoteData(request);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        ExpectSentinel(*destination);
    }
    EXPECT_EQ(receiver.unregisterLocalMemory(pool->getBase()), 0);
}

TEST_F(P2PRealClientTest, StaleReadRouteCannotReportUnwrittenBytes) {
    ASSERT_NO_FATAL_FAILURE(StartClients());
    const std::string key = "replaced_object_size";
    const std::string original(3000, 'a');
    const std::string replacement(1000, 'b');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->put(key, original, local), 0);
    auto service = RealClientTestHelper::NativeClient(*clients_[1]);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->local_buffer_allocator_, nullptr);
    auto destination = service->local_buffer_allocator_->allocate(4096);
    ASSERT_TRUE(destination.has_value());
    // Populate the reader's route cache before replacing the owner's object.
    ASSERT_EQ(
        clients_[1]->get_into(key, destination->ptr(), destination->size()),
        original.size());
    ASSERT_EQ(clients_[0]->removeLocal(key), 0);
    ASSERT_EQ(clients_[0]->put(key, replacement, local), 0);
    std::memset(destination->ptr(), 0x5a, destination->size());
    const int64_t size =
        clients_[1]->get_into(key, destination->ptr(), destination->size());
    EXPECT_TRUE(size < 0 || size == static_cast<int64_t>(replacement.size()));
    if (size < 0) {
        ExpectSentinel(*destination);
    } else if (size == static_cast<int64_t>(replacement.size())) {
        EXPECT_EQ(std::memcmp(destination->ptr(), replacement.data(),
                              replacement.size()),
                  0);
        ExpectSentinel(*destination, replacement.size());
    }

    auto buffer = clients_[1]->get_buffer(key);
    if (buffer) {
        ExpectValue(buffer, replacement);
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

    ASSERT_NO_FATAL_FAILURE(StartClients(2, "[::1]"));
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    const std::string value = "P2P RealClient IPv6 loopback";
    ASSERT_EQ(clients_[0]->put("ipv6_loopback", value, local), 0);
    ExpectValue(clients_[0]->get_buffer("ipv6_loopback"), value);
    // The second client must contact the published IPv6 peer RPC endpoint.
    ExpectValue(clients_[1]->get_buffer("ipv6_loopback"), value);
    const auto descriptors = clients_[0]->get_replica_desc("ipv6_loopback");
    ASSERT_EQ(descriptors.size(), 1);
    EXPECT_EQ(descriptors.front().ip_address, "::1");
    EXPECT_NE(descriptors.front().rpc_port, 0);
    EXPECT_EQ(descriptors.front().object_size, value.size());
}

}  // namespace testing
}  // namespace mooncake
