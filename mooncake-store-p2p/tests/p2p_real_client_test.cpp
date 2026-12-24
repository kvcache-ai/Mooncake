#include <glog/logging.h>
#include <gtest/gtest.h>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "client_buffer.h"
#include "transfer_engine.h"
#include "client/p2p_client_config_builder.h"
#include "client/peer_client.h"

#define private public
#include "client/p2p_client_service.h"
#undef private

#include "real_client_test_helper.h"
#include "test_p2p_server_helpers.h"

namespace mooncake {
namespace testing {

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
        LocalTransferMode local_mode = LocalTransferMode::TE) {
        ASSERT_TRUE(master_.Start());
        P2PMasterClient observer(GenerateUuid());
        ASSERT_EQ(observer.Connect(master_.MasterAddress()), ErrorCode::OK);

        for (size_t i = 0; i < count; ++i) {
            auto config =
                P2PClientConfigBuilder::BuildP2PRealClient(
                    host, "P2PHANDSHAKE", "tcp", std::nullopt,
                    master_.MasterAddress(),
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
            // A non-default runtime policy makes dropping nullopt observable.
            config.runtime_config_json = Json::Value(Json::objectValue);
            config.runtime_config_json["write"]["remote_weight"] = 1.0;
            config.runtime_config_json["write"]["local_write_waterline"] = 0.0;
            config.runtime_config_json["read"]["p2p_config"]["priority_limit"] =
                default_read_priority;

            auto client = RealClient::Create();
            clients_.push_back(client);
            ASSERT_EQ(client->Setup(config), 0);

            // Discover identity through the public RealClient descriptor API,
            // then wait for the initial heartbeat to make this peer routable.
            const auto key = "ready_" + std::to_string(i);
            const std::string value = "ready";
            P2PWriteRouteConfig local;
            local.remote_weight = 0.0;
            ASSERT_EQ(client->Put(key, value, local), 0);
            auto descriptors = client->get_replica_desc(key);
            ASSERT_EQ(descriptors.size(), 1);
            client_ids_.push_back(descriptors.front().client_id);
            ASSERT_TRUE(WaitForRoutableClient(observer, client_ids_.back()));
        }
    }

    void TearDown() override {
        for (auto& client : clients_) {
            EXPECT_EQ(client->TearDownAll(), 0);
        }
        clients_.clear();
        master_.Stop();
    }

    void expect_value_(const std::shared_ptr<BufferHandle>& buffer,
                       const std::string& value) {
        ASSERT_NE(buffer, nullptr);
        EXPECT_EQ(buffer->size(), value.size());
        EXPECT_EQ(std::string(static_cast<const char*>(buffer->Ptr()),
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

    static void expect_sentinel_(const BufferHandle& buffer,
                                 size_t offset = 0) {
        const auto* begin = static_cast<const unsigned char*>(buffer.Ptr());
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
        ASSERT_EQ(clients_[0]->PutBatch(keys, {values[0], values[1]}, local),
                  0);
        for (size_t reader = 0; reader < clients_.size(); ++reader) {
            SCOPED_TRACE(reader == 0 ? "local" : "remote");
            auto service =
                RealClientTestHelper::NativeClient(*clients_[reader]);
            ASSERT_NE(service, nullptr);
            const auto& allocator = service->local_buffer_allocator_;
            ASSERT_NE(allocator, nullptr);
            auto first = allocator->Allocate(BUFFER_CAPACITY);
            auto second = allocator->Allocate(BUFFER_CAPACITY);
            ASSERT_TRUE(first.has_value());
            ASSERT_TRUE(second.has_value());
            std::memset(first->Ptr(), 0x5a, BUFFER_CAPACITY);
            ASSERT_EQ(clients_[reader]->GetInto(keys[0], first->Ptr(),
                                                BUFFER_CAPACITY),
                      values[0].size());
            EXPECT_EQ(
                std::memcmp(first->Ptr(), values[0].data(), values[0].size()),
                0);
            expect_sentinel_(*first, values[0].size());

            std::memset(first->Ptr(), 0x5a, BUFFER_CAPACITY);
            std::memset(second->Ptr(), 0x5a, BUFFER_CAPACITY);
            EXPECT_EQ(clients_[reader]->BatchGetInto(
                          keys, {first->Ptr(), second->Ptr()},
                          {BUFFER_CAPACITY, BUFFER_CAPACITY}),
                      (std::vector<int64_t>{3000, 5100}));
            EXPECT_EQ(
                std::memcmp(first->Ptr(), values[0].data(), values[0].size()),
                0);
            EXPECT_EQ(
                std::memcmp(second->Ptr(), values[1].data(), values[1].size()),
                0);
            expect_sentinel_(*first, values[0].size());
            expect_sentinel_(*second, values[1].size());

            std::memset(first->Ptr(), 0x5a, BUFFER_CAPACITY);
            EXPECT_EQ(clients_[reader]->GetInto(keys[0], first->Ptr(),
                                                values[0].size() - 1),
                      ToInt(ErrorCode::INVALID_PARAMS));
            expect_sentinel_(*first);
            std::memset(second->Ptr(), 0x5a, BUFFER_CAPACITY);
            EXPECT_EQ(
                clients_[reader]->BatchGetInto(
                    keys, {first->Ptr(), second->Ptr()},
                    {values[0].size() - 1, BUFFER_CAPACITY}),
                (std::vector<int64_t>{ToInt(ErrorCode::INVALID_PARAMS), 5100}));
            expect_sentinel_(*first);
            EXPECT_EQ(
                std::memcmp(second->Ptr(), values[1].data(), values[1].size()),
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
    EXPECT_TRUE(client->IsInitialized());
    EXPECT_EQ(client->GetDeploymentMode(), DeploymentMode::P2P);
    EXPECT_FALSE(client->GetHostname().empty());
    {
        auto service = RealClientTestHelper::NativeClient(*client);
        ASSERT_NE(service, nullptr);
        ASSERT_NE(service->local_buffer_allocator_, nullptr);
    }
    ASSERT_TRUE(client->service_ready_internal());

    EXPECT_EQ(client->TearDownAll(), 0);
    EXPECT_FALSE(client->IsInitialized());
    EXPECT_EQ(client->GetDeploymentMode(), DeploymentMode::P2P);
    EXPECT_TRUE(client->GetHostname().empty());
    EXPECT_EQ(client->TearDownAll(), 0);
    auto readiness = client->service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::SHUTTING_DOWN);
    const std::string value = "closed";
    EXPECT_LT(client->Put("after_close", value), 0);
}

TEST_F(P2PRealClientTest, LegacyInitAllReportsNotImplemented) {
    RealClient client;
    auto readiness = client.service_ready_internal();
    ASSERT_FALSE(readiness);
    EXPECT_EQ(readiness.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(client.InitAll("tcp", "", 16 * 1024 * 1024),
              ToInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_FALSE(client.IsInitialized());
}

TEST_F(P2PRealClientTest, OmittedConfigsUseRuntimeDefaultsForSingleAndBatch) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    const std::string value("single\0payload", 14);
    ASSERT_EQ(clients_[0]->Put("default_single", value), 0);
    expect_owner_("default_single", client_ids_[1], value.size());
    expect_value_(clients_[0]->GetBuffer("default_single"), value);
    EXPECT_EQ(clients_[0]->IsExist("default_single"), 1);
    EXPECT_EQ(clients_[0]->GetSize("default_single"), value.size());

    const std::vector<std::string> keys = {"default_batch_a",
                                           "default_batch_b"};
    const std::vector<std::string> values = {"first", "second batch value"};
    const std::vector<std::span<const char>> spans = {values[0], values[1]};
    ASSERT_EQ(clients_[0]->PutBatch(keys, spans), 0);
    const auto buffers = clients_[0]->BatchGetBuffer(keys);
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
    EXPECT_EQ(clients_[0]->BatchIsExist(keys), (std::vector<int>{1, 1}));
}

TEST_F(P2PRealClientTest, ExplicitConfigsOverrideRuntimeDefaults) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    P2PReadRouteConfig read;
    read.max_candidates = 1;

    const std::string value = "explicit configuration";
    ASSERT_EQ(clients_[0]->Put("explicit_single", value, local), 0);
    expect_owner_("explicit_single", client_ids_[0], value.size());
    expect_value_(clients_[1]->GetBuffer("explicit_single", read), value);

    const std::vector<std::string> keys = {"explicit_batch_a",
                                           "explicit_batch_b"};
    const std::vector<std::string> values = {"explicit first",
                                             "explicit second"};
    const std::vector<std::span<const char>> spans = {values[0], values[1]};
    ASSERT_EQ(clients_[0]->PutBatch(keys, spans, local), 0);
    const auto buffers = clients_[1]->BatchGetBuffer(keys, read);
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
    ASSERT_EQ(clients_[0]->Put(single_key, single_value, local), 0);
    expect_owner_(single_key, client_ids_[0], single_value.size());
    EXPECT_EQ(clients_[1]->GetBuffer(single_key), nullptr);
    expect_value_(clients_[1]->GetBuffer(single_key, allowed), single_value);

    const std::vector<std::string> keys = {"read_config_batch_a",
                                           "read_config_batch_b"};
    const std::vector<std::string> values = {"filtered first",
                                             "filtered second"};
    const std::vector<std::span<const char>> spans = {values[0], values[1]};
    ASSERT_EQ(clients_[0]->PutBatch(keys, spans, local), 0);
    const auto filtered = clients_[1]->BatchGetBuffer(keys);
    ASSERT_EQ(filtered.size(), keys.size());
    for (const auto& buffer : filtered) EXPECT_EQ(buffer, nullptr);

    const auto buffers = clients_[1]->BatchGetBuffer(keys, allowed);
    ASSERT_EQ(buffers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        SCOPED_TRACE(keys[i]);
        expect_value_(buffers[i], values[i]);
    }
}

TEST_F(P2PRealClientTest, RegisteredBufferSingleAndBatchRoundTrips) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    auto service = RealClientTestHelper::NativeClient(*clients_[0]);
    ASSERT_NE(service, nullptr);
    const auto& allocator = service->local_buffer_allocator_;
    ASSERT_NE(allocator, nullptr);
    auto source = allocator->Allocate(32);
    auto destination = allocator->Allocate(32);
    ASSERT_TRUE(source.has_value());
    ASSERT_TRUE(destination.has_value());
    const std::string value = "registered buffer payload";
    std::memcpy(source->Ptr(), value.data(), value.size());
    ASSERT_EQ(
        clients_[0]->PutFrom("buffer_single", source->Ptr(), value.size()), 0);
    ASSERT_EQ(
        clients_[0]->GetInto("buffer_single", destination->Ptr(), value.size()),
        value.size());
    EXPECT_EQ(std::memcmp(destination->Ptr(), value.data(), value.size()), 0);

    const std::vector<std::string> keys = {"buffer_batch"};
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    P2PReadRouteConfig read;
    read.max_candidates = 1;
    EXPECT_EQ(
        clients_[0]->BatchPutFrom(keys, {source->Ptr()}, {value.size()}, local),
        (std::vector<int>{0}));
    std::memset(destination->Ptr(), 0, value.size());
    EXPECT_EQ(clients_[0]->BatchGetInto(keys, {destination->Ptr()},
                                        {value.size()}, read),
              (std::vector<int64_t>{static_cast<int64_t>(value.size())}));
    EXPECT_EQ(std::memcmp(destination->Ptr(), value.data(), value.size()), 0);
}

TEST_F(P2PRealClientTest, PutFromWithMetadataPreservesNonEmptyParts) {
    ASSERT_NO_FATAL_FAILURE(
        start_clients_(2, "127.0.0.1", 0, TransferDirectionMode::FORWARD));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::NativeClient(client);
    ASSERT_NE(service, nullptr);
    const auto& allocator = service->local_buffer_allocator_;
    ASSERT_NE(allocator, nullptr);
    const std::string metadata("m\0d", 3);
    const std::string data = "payload";
    auto header = allocator->Allocate(metadata.size());
    auto body = allocator->Allocate(data.size());
    ASSERT_TRUE(header.has_value());
    ASSERT_TRUE(body.has_value());
    std::memcpy(header->Ptr(), metadata.data(), metadata.size());
    std::memcpy(body->Ptr(), data.data(), data.size());

    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(
        client.PutFromWithMetadata("metadata_only", nullptr, header->Ptr(), 0,
                                   metadata.size(), local),
        0);
    expect_value_(client.GetBuffer("metadata_only"), metadata);
    ASSERT_EQ(client.PutFromWithMetadata("data_only", body->Ptr(), nullptr,
                                         data.size(), 0, local),
              0);
    expect_value_(client.GetBuffer("data_only"), data);
    ASSERT_EQ(client.PutFromWithMetadata("combined", body->Ptr(), header->Ptr(),
                                         data.size(), metadata.size(), local),
              0);
    expect_value_(client.GetBuffer("combined"), metadata + data);
    EXPECT_EQ(
        client.PutFromWithMetadata("empty", nullptr, nullptr, 0, 0, local), 0);
    EXPECT_EQ(client.IsExist("empty"), 0);

    // The runtime defaults force a remote write. FORWARD accepts one slice.
    ASSERT_EQ(client.PutFromWithMetadata("remote_metadata", nullptr,
                                         header->Ptr(), 0, metadata.size()),
              0);
    expect_value_(clients_[1]->GetBuffer("remote_metadata"), metadata);
    EXPECT_EQ(
        client.PutFromWithMetadata("remote_combined", body->Ptr(),
                                   header->Ptr(), data.size(), metadata.size()),
        -ToInt(ErrorCode::NOT_IMPLEMENTED));
    EXPECT_EQ(client.IsExist("remote_combined"), 0);
}

TEST_F(P2PRealClientTest, PutFromWithMetadataRejectsInvalidInputs) {
    RealClient uninitialized;
    EXPECT_EQ(
        uninitialized.PutFromWithMetadata("empty", nullptr, nullptr, 0, 0), -1);

    ASSERT_NO_FATAL_FAILURE(start_clients_(1));
    auto& client = *clients_[0];
    auto service = RealClientTestHelper::NativeClient(client);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->local_buffer_allocator_, nullptr);
    auto header = service->local_buffer_allocator_->Allocate(1);
    ASSERT_TRUE(header.has_value());
    std::memset(header->Ptr(), 'm', 1);

    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    EXPECT_EQ(client.PutFromWithMetadata("null_data", nullptr, header->Ptr(), 1,
                                         1, local),
              -1);
    EXPECT_EQ(client.PutFromWithMetadata("null_metadata", nullptr, nullptr, 0,
                                         1, local),
              -1);
    auto invalid = local;
    invalid.local_write_waterline = 0.0;
    EXPECT_EQ(client.PutFromWithMetadata("invalid_config", nullptr,
                                         header->Ptr(), 0, 1, invalid),
              -ToInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(
        client.BatchIsExist({"null_data", "null_metadata", "invalid_config"}),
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
    ASSERT_EQ(clients_[0]->Put(key, value, local), 0);
    for (size_t reader = 0; reader < clients_.size(); ++reader) {
        SCOPED_TRACE(reader == 0 ? "local" : "remote");
        auto service = RealClientTestHelper::NativeClient(*clients_[reader]);
        ASSERT_NE(service, nullptr);
        const auto& allocator = service->local_buffer_allocator_;
        ASSERT_NE(allocator, nullptr);
        auto first = allocator->Allocate(1024);
        auto second = allocator->Allocate(8192);
        auto unused = allocator->Allocate(256);
        ASSERT_TRUE(first.has_value());
        ASSERT_TRUE(second.has_value());
        ASSERT_TRUE(unused.has_value());
        for (const auto* buffer : {&*first, &*second, &*unused}) {
            std::memset(buffer->Ptr(), 0x5a, buffer->size());
        }
        EXPECT_EQ(clients_[reader]->BatchGetIntoMultiBuffers(
                      {key}, {{first->Ptr(), second->Ptr(), unused->Ptr()}},
                      {{1024, 8192, 256}}, false),
                  (std::vector<int>{3000}));
        EXPECT_EQ(std::memcmp(first->Ptr(), value.data(), 1024), 0);
        EXPECT_EQ(std::memcmp(second->Ptr(), value.data() + 1024, 1976), 0);
        expect_sentinel_(*second, 1976);
        expect_sentinel_(*unused);

        std::memset(first->Ptr(), 0x5a, first->size());
        std::memset(second->Ptr(), 0x5a, second->size());
        EXPECT_EQ(
            clients_[reader]->BatchGetIntoMultiBuffers(
                {key}, {{first->Ptr(), second->Ptr()}}, {{1024, 1975}}, false),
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
    ASSERT_EQ(clients_[0]->Put(key, value, local), 0);
    auto native = RealClientTestHelper::NativeClient(*clients_[0]);
    ASSERT_NE(native, nullptr);
    ASSERT_NE(native->local_buffer_allocator_, nullptr);
    auto buffer = native->local_buffer_allocator_->Allocate(4096);
    ASSERT_TRUE(buffer.has_value());
    std::memset(buffer->Ptr(), 0x5a, buffer->size());

    for (const auto& sizes :
         std::vector<std::vector<size_t>>{{}, {4096, 4096}}) {
        SCOPED_TRACE(sizes.size());
        EXPECT_EQ(clients_[0]->BatchGetIntoMultiBuffers(
                      {key}, {{buffer->Ptr()}}, {sizes}, false),
                  (std::vector<int>{ToInt(ErrorCode::INVALID_PARAMS)}));
        expect_sentinel_(*buffer);
    }

    // Reject the entire batch before writing even the valid first entry.
    auto results = native->BatchGet(
        {key, key}, {{buffer->Ptr()}, {buffer->Ptr()}}, {{4096}, {}});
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
    ASSERT_EQ(clients_[0]->Put(key, value, local), 0);
    const auto descriptors = clients_[0]->get_replica_desc(key);
    ASSERT_EQ(descriptors.size(), 1);
    PeerClient peer;
    ASSERT_TRUE(peer.Connect(descriptors.front().ip_address + ":" +
                             std::to_string(descriptors.front().rpc_port)));
    auto pool = ClientBufferAllocator::Create(2 * 1024 * 1024, "tcp");
    auto destination = pool->Allocate(1024 * 1024);
    ASSERT_TRUE(destination.has_value());
    // Keep the allocation alive through engine teardown on assertion failure.
    TransferEngine receiver;
    ASSERT_EQ(receiver.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!receiver.isUsingTent()) {
        ASSERT_NE(receiver.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(receiver.registerLocalMemory(pool->GetBase(), pool->size(), "*",
                                           /*remote_accessible=*/false),
              0);
    RemoteReadRequest request;
    request.key = key;
    request.dest_buffers = {{receiver.getLocalIpAndPort(),
                             reinterpret_cast<uint64_t>(destination->Ptr()),
                             value.size()}};
    // Public Get clips capacity using metadata. The peer RPC retains exact
    // lengths so a stale route cannot report bytes that the owner never wrote.
    std::memset(destination->Ptr(), 0x5a, destination->size());
    ASSERT_TRUE(peer.ReadRemoteData(request));
    EXPECT_EQ(std::memcmp(destination->Ptr(), value.data(), value.size()), 0);
    expect_sentinel_(*destination, value.size());

    for (const auto size : {value.size() - 1, destination->size()}) {
        SCOPED_TRACE(size);
        std::memset(destination->Ptr(), 0x5a, destination->size());
        request.dest_buffers.front().size = size;
        auto result = peer.ReadRemoteData(request);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        expect_sentinel_(*destination);
    }
    EXPECT_EQ(receiver.unregisterLocalMemory(pool->GetBase()), 0);
}

TEST_F(P2PRealClientTest, StaleReadRouteCannotReportUnwrittenBytes) {
    ASSERT_NO_FATAL_FAILURE(start_clients_());
    const std::string key = "replaced_object_size";
    const std::string original(3000, 'a');
    const std::string replacement(1000, 'b');
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_EQ(clients_[0]->Put(key, original, local), 0);
    auto service = RealClientTestHelper::NativeClient(*clients_[1]);
    ASSERT_NE(service, nullptr);
    ASSERT_NE(service->local_buffer_allocator_, nullptr);
    auto destination = service->local_buffer_allocator_->Allocate(4096);
    ASSERT_TRUE(destination.has_value());
    // Populate the reader's route cache before replacing the owner's object.
    ASSERT_EQ(
        clients_[1]->GetInto(key, destination->Ptr(), destination->size()),
        original.size());
    ASSERT_EQ(clients_[0]->RemoveLocal(key), 0);
    ASSERT_EQ(clients_[0]->Put(key, replacement, local), 0);
    std::memset(destination->Ptr(), 0x5a, destination->size());
    const int64_t size =
        clients_[1]->GetInto(key, destination->Ptr(), destination->size());
    EXPECT_TRUE(size < 0 || size == static_cast<int64_t>(replacement.size()));
    if (size < 0) {
        expect_sentinel_(*destination);
    } else if (size == static_cast<int64_t>(replacement.size())) {
        EXPECT_EQ(std::memcmp(destination->Ptr(), replacement.data(),
                              replacement.size()),
                  0);
        expect_sentinel_(*destination, replacement.size());
    }

    auto buffer = clients_[1]->GetBuffer(key);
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
    ASSERT_EQ(clients_[0]->Put("ipv6_loopback", value, local), 0);
    expect_value_(clients_[0]->GetBuffer("ipv6_loopback"), value);
    // The second client must contact the published IPv6 peer RPC endpoint.
    expect_value_(clients_[1]->GetBuffer("ipv6_loopback"), value);
    const auto descriptors = clients_[0]->get_replica_desc("ipv6_loopback");
    ASSERT_EQ(descriptors.size(), 1);
    EXPECT_EQ(descriptors.front().ip_address, "::1");
    EXPECT_NE(descriptors.front().rpc_port, 0);
    EXPECT_EQ(descriptors.front().object_size, value.size());
}

}  // namespace testing
}  // namespace mooncake
