// Focused EventManager, HTTP contract, registration lifecycle, event adapter,
// static configuration, and one ingest-to-query integration test.

#include <gtest/gtest.h>
#include <glog/logging.h>
#include <asio.hpp>
#include <json/json.h>
#include <msgpack.hpp>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/coro_http/coro_http_server.hpp>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "conductor/zmq/transport.h"
#include "conductor/common/types.h"
#include "conductor/kvevent/config.h"
#include "conductor/kvevent/event_manager.h"
#include "conductor/prefixindex/hash_strategy.h"
#include "event_manager_test_peer.h"
#include "prefix_indexer_test_peer.h"
#include "test_fixtures.h"

namespace transport = mooncake::conductor::zmq::detail;

namespace mooncake::conductor::kvevent {

uint16_t EventManagerTestPeer::HttpPort(EventManager& manager) {
    return manager.http_server_ ? manager.http_server_->port() : 0;
}

}  // namespace mooncake::conductor::kvevent

namespace {

using mooncake::conductor::common::PublisherKind;
using mooncake::conductor::common::ServiceConfig;
using mooncake::conductor::kvevent::EventManager;
using mooncake::conductor::kvevent::EventManagerTestPeer;
using mooncake::conductor::kvevent::KVEventHandler;
using mooncake::conductor::kvevent::KVEventHandlerTestPeer;
using mooncake::conductor::kvevent::MakeServiceKey;
using mooncake::conductor::prefixindex::ContextKey;
using mooncake::conductor::prefixindex::CreateHashStrategy;
using mooncake::conductor::prefixindex::EngineMutation;
using mooncake::conductor::prefixindex::EngineOwner;
using mooncake::conductor::prefixindex::EngineRegistration;
using mooncake::conductor::prefixindex::HashBlock;
using mooncake::conductor::prefixindex::HashProfile;
using mooncake::conductor::prefixindex::PrefixCacheTable;
using mooncake::conductor::prefixindex::PrefixCacheTableTestPeer;
using mooncake::conductor::prefixindex::ProjectedPrefix;
using mooncake::conductor::prefixindex::ResolveHashProfile;
using mooncake::conductor::prefixindex::SharedMutation;
using mooncake::conductor::prefixindex::SharedObjectOwner;
using mooncake::conductor::prefixindex::StorageTier;
using mooncake::conductor::zmq::DecodedBatch;
using mooncake::conductor::zmq::MemcacheClearedEvent;
using mooncake::conductor::zmq::MemcacheEvent;
using mooncake::conductor::zmq::MemcacheEventBatch;
using mooncake::conductor::zmq::MemcacheRemovedEvent;
using mooncake::conductor::zmq::MemcacheStoredEvent;
using mooncake::conductor::zmq::MessageMetadata;
using mooncake::conductor::zmq::MooncakeClearedEvent;
using mooncake::conductor::zmq::MooncakeEvent;
using mooncake::conductor::zmq::MooncakeEventBatch;
using mooncake::conductor::zmq::MooncakeRemovedEvent;
using mooncake::conductor::zmq::MooncakeStoredEvent;
using mooncake::conductor::zmq::VllmClearedEvent;
using mooncake::conductor::zmq::VllmEvent;
using mooncake::conductor::zmq::VllmEventBatch;
using mooncake::conductor::zmq::VllmRemovedEvent;
using mooncake::conductor::zmq::VllmStoredEvent;

constexpr std::string_view kRootDigest =
    "4e1195df020de59e0d65a33a4279f1183e7ae4e5d980e309f8b55adff2e61c3e";
constexpr std::string_view kPickleRootDigest =
    "1973e23848344dc43a988a9b478663803cfffe1243480253f9a3cf004b14aa7c";
constexpr std::string_view kOtherRootDigest =
    "0000000000000000000000000000000000000000000000000000000000000000";

HashProfile TestProfile(std::string python_hash_seed = "0",
                        std::string algorithm = "sha256_cbor") {
    const mooncake::conductor::common::HashProfileConfig source{
        .strategy = "vllm_v1",
        .algorithm = std::move(algorithm),
        .python_hash_seed = std::move(python_hash_seed),
        .index_projection = "low64_be",
    };
    HashProfile profile;
    EXPECT_EQ(ResolveHashProfile(source, &profile), "");
    return profile;
}

ContextKey ContextFor(const ServiceConfig& service) {
    return {.tenant_id = service.tenant_id,
            .model_name = service.model_name,
            .lora_name = service.lora_name,
            .block_size = service.block_size};
}

EngineRegistration RegistrationFor(const ServiceConfig& service) {
    return {.context = ContextFor(service),
            .profile = service.hash_profile,
            .instance_id = service.instance_id,
            .dp_rank = service.dp_rank,
            .effective_block_size = service.block_size,
            .cache_group = service.cache_group,
            .publisher_kind = service.publisher_kind};
}

ServiceConfig VllmService(const std::string& instance_id = "instance-1",
                          const std::string& tenant_id = "default",
                          int dp_rank = 0, int64_t block_size = 16) {
    ServiceConfig service;
    uint32_t endpoint_hash = 2166136261u;
    for (const unsigned char character :
         instance_id + "|" + tenant_id + "|" + std::to_string(dp_rank)) {
        endpoint_hash = (endpoint_hash ^ character) * 16777619u;
    }
    const uint16_t port = static_cast<uint16_t>(20000 + endpoint_hash % 15000);
    service.endpoint = "tcp://127.0.0.1:" + std::to_string(port);
    service.replay_endpoint = "tcp://127.0.0.1:" + std::to_string(port + 20000);
    service.publisher_kind = PublisherKind::kVllm;
    service.model_name = "test-model";
    service.instance_id = instance_id;
    service.tenant_id = tenant_id;
    service.dp_rank = dp_rank;
    service.block_size = block_size;
    service.hash_profile = TestProfile();
    return service;
}

ServiceConfig MooncakeService(const ServiceConfig& engine) {
    ServiceConfig service = engine;
    service.endpoint = "tcp://127.0.0.1:60999";
    service.replay_endpoint = "tcp://127.0.0.1:60998";
    service.publisher_kind = PublisherKind::kMooncake;
    service.instance_id = "shared-pool";
    service.dp_rank = 0;
    return service;
}

ServiceConfig MemcacheService(const ServiceConfig& engine) {
    ServiceConfig service = engine;
    service.endpoint = "tcp://127.0.0.1:61099";
    service.replay_endpoint.clear();
    service.publisher_kind = PublisherKind::kMemcache;
    service.instance_id = "memcache-pool";
    service.dp_rank = 0;
    return service;
}

std::vector<int32_t> Sequence(int32_t first, size_t count) {
    std::vector<int32_t> values;
    values.reserve(count);
    for (size_t index = 0; index < count; ++index) {
        values.push_back(first + static_cast<int32_t>(index));
    }
    return values;
}

std::vector<ProjectedPrefix> ProjectedFor(
    const ContextKey& context, const HashProfile& profile,
    const std::vector<int32_t>& tokens,
    std::optional<std::string> cache_salt = std::nullopt) {
    std::string error;
    auto strategy = CreateHashStrategy(profile, &error);
    EXPECT_NE(strategy, nullptr) << error;
    if (!strategy) {
        return {};
    }
    std::vector<HashBlock> blocks;
    error = strategy->Compute(context, tokens, std::move(cache_salt), &blocks);
    EXPECT_TRUE(error.empty()) << error;
    std::vector<ProjectedPrefix> prefixes;
    prefixes.reserve(blocks.size());
    for (const auto& block : blocks) {
        prefixes.push_back(block.projected);
    }
    return prefixes;
}

struct HttpResponse {
    int status = 0;
    std::string body;
    std::map<std::string, std::string> headers;
};

std::string LowerAscii(std::string_view value) {
    std::string out(value);
    std::transform(out.begin(), out.end(), out.begin(),
                   [](unsigned char value) {
                       return static_cast<char>(std::tolower(value));
                   });
    return out;
}

template <typename Result>
HttpResponse ToHttpResponse(const Result& result) {
    HttpResponse response;
    response.status = result.status;
    response.body = std::string(result.resp_body);
    for (const auto& header : result.resp_headers) {
        response.headers[LowerAscii(header.name)] = std::string(header.value);
    }
    return response;
}

// The conductor HTTP layer is msgpack-only. Tests still build bodies as
// Json::Value for readability; MsgpackDocument converts them on the way out.
void MsgpackPackValue(const Json::Value& value,
                      msgpack::packer<msgpack::sbuffer>& packer) {
    switch (value.type()) {
        case Json::nullValue:
            packer.pack_nil();
            return;
        case Json::intValue:
            packer.pack(value.asInt64());
            return;
        case Json::uintValue:
            packer.pack(value.asUInt64());
            return;
        case Json::realValue:
            packer.pack(value.asDouble());
            return;
        case Json::stringValue:
            packer.pack(value.asString());
            return;
        case Json::booleanValue:
            packer.pack(value.asBool());
            return;
        case Json::arrayValue:
            packer.pack_array(static_cast<uint32_t>(value.size()));
            for (const auto& element : value) {
                MsgpackPackValue(element, packer);
            }
            return;
        case Json::objectValue:
            packer.pack_map(
                static_cast<uint32_t>(value.getMemberNames().size()));
            for (const auto& name : value.getMemberNames()) {
                packer.pack(name);
                MsgpackPackValue(value[name], packer);
            }
            return;
    }
}

std::string MsgpackDocument(const Json::Value& value) {
    msgpack::sbuffer buffer;
    msgpack::packer<msgpack::sbuffer> packer(&buffer);
    MsgpackPackValue(value, packer);
    return std::string(buffer.data(), buffer.size());
}

HttpResponse HttpPostMsgpack(uint16_t port, const std::string& path,
                             const std::string& body) {
    coro_http::coro_http_client client;
    const std::string url = "http://127.0.0.1:" + std::to_string(port) + path;
    return ToHttpResponse(
        client.post(url, body, coro_http::req_content_type::none,
                    {{"Content-Type", "application/msgpack"}}));
}

HttpResponse HttpGet(uint16_t port, const std::string& path) {
    coro_http::coro_http_client client;
    const std::string url = "http://127.0.0.1:" + std::to_string(port) + path;
    return ToHttpResponse(client.get(url));
}

bool ParseJsonDocument(const std::string& document, Json::Value* value,
                       std::string* errors) {
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    return reader->parse(document.data(), document.data() + document.size(),
                         value, errors);
}

Json::Value TokenArray(const std::vector<int32_t>& tokens) {
    Json::Value values(Json::arrayValue);
    for (const int32_t token : tokens) {
        values.append(Json::Value::Int64(token));
    }
    return values;
}

Json::Value QueryJson(const ContextKey& context,
                      const std::vector<int32_t>& tokens) {
    Json::Value query(Json::objectValue);
    query["model"] = context.model_name;
    query["block_size"] = Json::Value::Int64(context.block_size);
    query["token_ids"] = TokenArray(tokens);
    if (context.tenant_id != "default") {
        query["tenant_id"] = context.tenant_id;
    }
    if (!context.lora_name.empty()) {
        query["lora_name"] = context.lora_name;
    }
    return query;
}

void ExpectRankMapsAligned(const Json::Value& instance) {
    EXPECT_EQ(
        instance.getMemberNames(),
        (std::vector<std::string>{"cpu_local", "cpu_share", "device", "disk",
                                  "dp", "longest_matched", "rank_matches"}));
    ASSERT_TRUE(instance["dp"].isObject());
    ASSERT_TRUE(instance["rank_matches"].isObject());
    const auto ranks = instance["dp"].getMemberNames();
    EXPECT_EQ(ranks, instance["rank_matches"].getMemberNames());
    for (const auto& rank : ranks) {
        const Json::Value& match = instance["rank_matches"][rank];
        ASSERT_TRUE(match.isObject());
        EXPECT_EQ(match.getMemberNames(),
                  (std::vector<std::string>{"cpu_local", "cpu_share", "device",
                                            "disk"}));
        EXPECT_EQ(instance["dp"][rank].asInt64(), match["device"].asInt64());
    }
}

Json::Value ServiceJson(const ServiceConfig& service) {
    Json::Value value(Json::objectValue);
    value["endpoint"] = service.endpoint;
    value["replay_endpoint"] = service.replay_endpoint;
    value["type"] = std::string(
        mooncake::conductor::common::PublisherKindName(service.publisher_kind));
    value["modelname"] = service.model_name;
    value["lora_name"] = service.lora_name;
    value["tenant_id"] = service.tenant_id;
    value["instance_id"] = service.instance_id;
    value["block_size"] = Json::Value::Int64(service.block_size);
    value["dp_rank"] = service.dp_rank;
    if (service.cache_group.has_value()) {
        value["cache_group"] = Json::Value::Int64(*service.cache_group);
    }
    Json::Value profile(Json::objectValue);
    profile["strategy"] = service.hash_profile.strategy;
    profile["algorithm"] = service.hash_profile.algorithm;
    profile["python_hash_seed"] = service.hash_profile.python_hash_seed;
    profile["index_projection"] = service.hash_profile.index_projection;
    value["hash_profile"] = profile;
    return value;
}

// Decodes a msgpack response body into Json::Value so assertions stay
// readable. The conductor HTTP layer is msgpack-only; Json::Value is used
// here purely as a convenient assertion representation.
Json::Value MsgpackObjectToJson(const msgpack::object& object) {
    switch (object.type) {
        case msgpack::type::NIL:
            return Json::Value(Json::nullValue);
        case msgpack::type::BOOLEAN:
            return Json::Value(object.via.boolean);
        case msgpack::type::POSITIVE_INTEGER:
            // Match JsonCpp literal parsing, which produces intValue for
            // in-range positives, so EXPECT_EQ stays type-consistent.
            return Json::Value(Json::Int64(object.via.u64));
        case msgpack::type::NEGATIVE_INTEGER:
            return Json::Value(Json::Int64(object.via.i64));
        case msgpack::type::FLOAT32:
        case msgpack::type::FLOAT64:
            return Json::Value(object.via.f64);
        case msgpack::type::STR:
            return Json::Value(
                std::string(object.via.str.ptr, object.via.str.size));
        case msgpack::type::BIN:
            return Json::Value(
                std::string(object.via.bin.ptr, object.via.bin.size));
        case msgpack::type::ARRAY: {
            Json::Value array(Json::arrayValue);
            for (uint32_t i = 0; i < object.via.array.size; ++i) {
                array.append(MsgpackObjectToJson(object.via.array.ptr[i]));
            }
            return array;
        }
        case msgpack::type::MAP: {
            Json::Value map(Json::objectValue);
            for (uint32_t i = 0; i < object.via.map.size; ++i) {
                const auto& kv = object.via.map.ptr[i];
                std::string key;
                if (kv.key.type == msgpack::type::STR) {
                    key.assign(kv.key.via.str.ptr, kv.key.via.str.size);
                } else {
                    key = "<non-string-key>";
                }
                map[key] = MsgpackObjectToJson(kv.val);
            }
            return map;
        }
        default:
            return Json::Value(Json::nullValue);
    }
}

Json::Value ParseMsgpackResponse(const HttpResponse& response) {
    try {
        const auto handle =
            msgpack::unpack(response.body.data(), response.body.size());
        return MsgpackObjectToJson(handle.get());
    } catch (const std::exception& e) {
        ADD_FAILURE() << "failed to decode msgpack response: " << e.what();
        return Json::Value(Json::nullValue);
    }
}

TEST(MakeServiceKey, IncludesRank) {
    EXPECT_EQ(MakeServiceKey("instance-1", "tenant-1", 2),
              "instance-1|tenant-1|2");
}

TEST(EventManager, InitialState) {
    EventManager manager({}, 13333);
    EXPECT_NE(manager.GetIndexer(), nullptr);
    EXPECT_EQ(EventManagerTestPeer::ServicesLen(manager), 0u);
    EXPECT_FALSE(manager.IsStopped());
}

TEST(EventManager, AppliesMaxBlocksPerContextToTheIndex) {
    EventManager manager({}, /*http_server_port=*/0, /*rpc_server_port=*/0,
                         /*max_blocks_per_context=*/4);
    const ServiceConfig service = VllmService();
    PrefixCacheTable* index = manager.GetIndexer();
    ASSERT_EQ(index->Register(RegistrationFor(service)).error, "");
    for (uint64_t value = 1; value <= 10; ++value) {
        ASSERT_EQ(
            index->StoreEngine({.context = ContextFor(service),
                                .prefixes = {{.value = value}},
                                .owner = {.source_stream = "stream",
                                          .instance_id = service.instance_id,
                                          .dp_rank = service.dp_rank},
                                .effective_block_size = service.block_size,
                                .cache_group = service.cache_group}),
            "");
    }
    const auto sizes =
        PrefixCacheTableTestPeer::Order(*index, ContextFor(service));
    EXPECT_LE(sizes.blocks, 4u);
    EXPECT_GT(sizes.evicted_by_capacity, 0);
}

TEST(SubscribeToService, ExactDuplicateIsIdempotent) {
    EventManager manager({}, 0);
    const auto service = VllmService();
    const auto first = EventManagerTestPeer::Subscribe(manager, service);
    ASSERT_TRUE(first.first) << first.second;
    const auto duplicate = EventManagerTestPeer::Subscribe(manager, service);
    EXPECT_FALSE(duplicate.first);
    EXPECT_TRUE(duplicate.second.empty());
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(manager), 1u);
    EXPECT_EQ(manager.GetIndexer()->Query(ContextFor(service), {}).size(), 1u);
}

TEST(SubscribeToService, ConflictingDuplicateIsRejectedWithoutIndexChange) {
    EventManager manager({}, 0);
    const auto service = VllmService();
    ASSERT_TRUE(EventManagerTestPeer::Subscribe(manager, service).first);

    auto conflicting = service;
    conflicting.model_name = "other-model";
    const auto result = EventManagerTestPeer::Subscribe(manager, conflicting);
    EXPECT_FALSE(result.first);
    EXPECT_NE(result.second.find("conflicting registration"),
              std::string::npos);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 1);
    EXPECT_EQ(manager.GetIndexer()->Query(ContextFor(service), {}).size(), 1u);
    EXPECT_TRUE(
        manager.GetIndexer()->Query(ContextFor(conflicting), {}).empty());
}

TEST(SubscribeToService, ConflictingLiveEndpointIsRejectedAcrossPublishers) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine-a");
    ASSERT_TRUE(EventManagerTestPeer::Subscribe(manager, service).first);

    auto conflicting = MooncakeService(service);
    conflicting.endpoint = service.endpoint;
    const auto result = EventManagerTestPeer::Subscribe(manager, conflicting);
    EXPECT_FALSE(result.first);
    EXPECT_NE(result.second.find("endpoint"), std::string::npos);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(manager), 1u);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 1);
}

TEST(SubscribeToService, InvalidRegistrationCreatesNoState) {
    EventManager manager({}, 0);
    auto service = VllmService();
    service.endpoint.clear();
    service.cache_group = 1;

    const auto result = EventManagerTestPeer::Subscribe(manager, service);
    EXPECT_FALSE(result.first);
    EXPECT_FALSE(result.second.empty());
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(manager), 0u);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);
}

// A registration whose ZMQ client fails to start must not leave its context
// behind, or a corrected retry with another hash profile is rejected (#6140).
TEST(SubscribeToService, FailedClientStartCreatesNoState) {
    EventManager manager({}, 0);
    auto unreachable = VllmService();
    unreachable.endpoint = "x";
    const auto failed = EventManagerTestPeer::Subscribe(manager, unreachable);
    ASSERT_FALSE(failed.first);
    EXPECT_NE(failed.second.find("ZMQ client"), std::string::npos);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(manager), 0u);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);

    auto retry = VllmService();
    retry.hash_profile = TestProfile("1");
    EXPECT_TRUE(EventManagerTestPeer::Subscribe(manager, retry).first);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 1);
}

TEST(SubscribeToService, ForgedResolvedProfileCreatesNoState) {
    EventManager manager({}, 0);
    auto service = VllmService();
    service.hash_profile.root_digest = std::string(kOtherRootDigest);

    const auto result = EventManagerTestPeer::Subscribe(manager, service);
    EXPECT_FALSE(result.first);
    EXPECT_NE(result.second.find("root_digest"), std::string::npos);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(manager), 0u);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);
}

TEST(SubscribeToService, ManagerStoppedCreatesNoState) {
    EventManager manager({}, 0);
    manager.Stop();
    const auto service = VllmService();
    const auto result = EventManagerTestPeer::Subscribe(manager, service);
    EXPECT_FALSE(result.first);
    EXPECT_EQ(result.second, "manager stopped");
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);
}

TEST(RegistrationLifecycle, StaticServicesRegisterEveryRank) {
    auto rank_zero = VllmService("instance-1", "default", 0);
    auto rank_one = VllmService("instance-1", "default", 1);
    EventManager manager({rank_zero, rank_one}, 0);
    manager.Start();

    const auto results = manager.GetIndexer()->Query(ContextFor(rank_zero), {});
    ASSERT_EQ(results.size(), 1u);
    EXPECT_EQ(results.at("instance-1").dp,
              (std::map<int64_t, int64_t>{{0, 0}, {1, 0}}));
}

TEST(RegistrationLifecycle, PartialUnregisterPreservesRemainingRank) {
    EventManager manager({}, 0);
    auto rank_zero = VllmService("instance-1", "default", 0);
    auto rank_one = VllmService("instance-1", "default", 1);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, rank_zero).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, rank_one).first);

    const auto removed_zero =
        EventManagerTestPeer::Unsubscribe(manager, "instance-1", "default", 0);
    ASSERT_TRUE(removed_zero.first) << removed_zero.second;
    ASSERT_TRUE(removed_zero.second.empty());
    const auto after_zero =
        manager.GetIndexer()->Query(ContextFor(rank_zero), {});
    ASSERT_EQ(after_zero.size(), 1u);
    EXPECT_EQ(after_zero.at("instance-1").dp,
              (std::map<int64_t, int64_t>{{1, 0}}));
    EXPECT_EQ(EventManagerTestPeer::ServicesLen(manager), 1u);

    const auto removed_one =
        EventManagerTestPeer::Unsubscribe(manager, "instance-1", "default", 1);
    ASSERT_TRUE(removed_one.first) << removed_one.second;
    EXPECT_TRUE(manager.GetIndexer()->Query(ContextFor(rank_zero), {}).empty());
    EXPECT_EQ(EventManagerTestPeer::ServicesLen(manager), 0u);
}

TEST(RegistrationLifecycle,
     LastUnsubscribeDiscardsContextAndAllowsProfileChange) {
    EventManager manager({}, 0);
    const auto service = VllmService("instance-1", "default", 0);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, service).first);
    ASSERT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 1);

    const auto removed = EventManagerTestPeer::Unsubscribe(
        manager, service.instance_id, service.tenant_id, service.dp_rank);
    ASSERT_TRUE(removed.first) << removed.second;
    ASSERT_TRUE(removed.second.empty());
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);

    auto retry = VllmService("instance-1", "default", 0);
    retry.hash_profile = TestProfile("1");
    const auto registered = EventManagerTestPeer::Register(manager, retry);
    ASSERT_TRUE(registered.first) << registered.second;
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 1);
}

TEST(EventManager, StopIsIdempotent) {
    EventManager manager({}, 0);
    manager.Stop();
    manager.Stop();
    EXPECT_TRUE(manager.IsStopped());
}

TEST(EventManager, StopWaitsForHttpServerShutdown) {
    auto manager = std::make_unique<EventManager>(
        std::vector<mooncake::conductor::common::ServiceConfig>{}, 0);
    ASSERT_TRUE(manager->StartHTTPServer());
    const uint16_t port = EventManagerTestPeer::HttpPort(*manager);
    ASSERT_NE(port, 0);

    asio::io_context io_context;
    const asio::ip::tcp::endpoint endpoint(asio::ip::make_address("127.0.0.1"),
                                           port);
    asio::ip::tcp::socket client(io_context);
    asio::error_code error;
    client.connect(endpoint, error);
    ASSERT_FALSE(error) << error.message();
    client.close();

    manager->Stop();
    manager.reset();

    asio::ip::tcp::socket after_stop(io_context);
    error.clear();
    after_stop.connect(endpoint, error);
    EXPECT_TRUE(error);
}

class QueryHttpTest : public ::testing::Test {
   protected:
    void SetUp() override {
        manager_ = std::make_unique<EventManager>(
            std::vector<mooncake::conductor::common::ServiceConfig>{}, 0);
        ASSERT_TRUE(manager_->StartHTTPServer());
        port_ = EventManagerTestPeer::HttpPort(*manager_);
        ASSERT_NE(port_, 0);

        instance_one_ = VllmService("1", "default", 0, 16);
        instance_two_ = VllmService("2", "default", 1, 16);
        ASSERT_TRUE(manager_->GetIndexer()
                        ->Register(RegistrationFor(instance_one_))
                        .error.empty());
        ASSERT_TRUE(manager_->GetIndexer()
                        ->Register(RegistrationFor(instance_two_))
                        .error.empty());

        tokens_ = Sequence(1, 48);
        const auto prefixes =
            ProjectedFor(ContextFor(instance_one_), TestProfile(), tokens_);
        ASSERT_EQ(prefixes.size(), 3u);
        ASSERT_TRUE(manager_->GetIndexer()
                        ->StoreEngine({.context = ContextFor(instance_one_),
                                       .prefixes = {prefixes[0], prefixes[1]},
                                       .owner = {.source_stream = "engine-1",
                                                 .instance_id = "1",
                                                 .dp_rank = 0},
                                       .effective_block_size = 16})
                        .empty());
        ASSERT_TRUE(manager_->GetIndexer()
                        ->StoreShared({.context = ContextFor(instance_one_),
                                       .prefixes = prefixes,
                                       .tier = StorageTier::kCpuShare,
                                       .owner = {.source_stream = "pool",
                                                 .backend_id = "cpu-backend",
                                                 .object_id = "cpu-object"},
                                       .effective_block_size = 16})
                        .empty());
        ASSERT_TRUE(manager_->GetIndexer()
                        ->StoreShared({.context = ContextFor(instance_one_),
                                       .prefixes = prefixes,
                                       .tier = StorageTier::kDisk,
                                       .owner = {.source_stream = "pool",
                                                 .backend_id = "disk-backend",
                                                 .object_id = "disk-object"},
                                       .effective_block_size = 16})
                        .empty());
    }

    void TearDown() override {
        if (manager_) {
            manager_->Stop();
        }
    }

    HttpResponse Post(const Json::Value& body,
                      const std::string& path = "/query") const {
        return HttpPostMsgpack(port_, path, MsgpackDocument(body));
    }

    Json::Value ValidQuery() const {
        return QueryJson(ContextFor(instance_one_), tokens_);
    }

    void ExpectMsgpackStatus(const HttpResponse& response, int status,
                             Json::Value* body) const {
        EXPECT_EQ(response.status, status);
        const auto content_type = response.headers.find("content-type");
        ASSERT_NE(content_type, response.headers.end());
        EXPECT_EQ(content_type->second, "application/msgpack");
        *body = ParseMsgpackResponse(response);
        ASSERT_TRUE(body->isObject());
    }

    std::unique_ptr<EventManager> manager_;
    uint16_t port_ = 0;
    ServiceConfig instance_one_;
    ServiceConfig instance_two_;
    std::vector<int32_t> tokens_;
};

TEST_F(QueryHttpTest, VllmSharedCpuSuppressesLocalInHttpResponse) {
    const auto context = ContextFor(instance_one_);
    const auto prefixes =
        ProjectedFor(context, instance_one_.hash_profile, tokens_);
    ASSERT_TRUE(
        manager_->GetIndexer()
            ->StoreEngine({.context = context,
                           .prefixes = prefixes,
                           .owner = {.source_stream = instance_one_.endpoint,
                                     .instance_id = "1",
                                     .dp_rank = 0},
                           .effective_block_size = context.block_size,
                           .tier = StorageTier::kCpuLocal})
            .empty());
    const auto response = Post(ValidQuery());
    ASSERT_EQ(response.status, 200);
    const auto result = ParseMsgpackResponse(response);
    const auto& one = result["instances"]["1"];
    const auto& two = result["instances"]["2"];
    EXPECT_TRUE(PrefixCacheTableTestPeer::Presence(*manager_->GetIndexer(),
                                                   context, prefixes[2])
                    ->cpu_local_owners.empty());
    for (const auto* value : {&one, &two}) {
        EXPECT_FALSE(value->isMember("gpu"));
        EXPECT_FALSE(value->isMember("cpu"));
        EXPECT_TRUE(value->isMember("device"));
        EXPECT_TRUE(value->isMember("cpu_local"));
        EXPECT_TRUE(value->isMember("cpu_share"));
        EXPECT_EQ((*value)["cpu_share"].asInt64(), 48);
        EXPECT_EQ((*value)["disk"].asInt64(), 48);
    }
    EXPECT_EQ(one["cpu_local"].asInt64(), 32);
    EXPECT_EQ(two["cpu_local"].asInt64(), 0);
    EXPECT_EQ(one["rank_matches"]["0"]["cpu_local"].asInt64(), 32);
    EXPECT_EQ(two["rank_matches"]["1"]["cpu_share"].asInt64(), 48);
}

TEST_F(QueryHttpTest, ReturnsExactSharedCacheResponse) {
    Json::Value body;
    ASSERT_NO_FATAL_FAILURE(
        ExpectMsgpackStatus(Post(ValidQuery()), 200, &body));

    Json::Value expected;
    std::string errors;
    ASSERT_TRUE(ParseJsonDocument(
        R"({"instances":{"1":{"longest_matched":48,"device":32,"cpu_local":32,"dp":{"0":32},"cpu_share":48,"disk":48,"rank_matches":{"0":{"device":32,"cpu_local":32,"cpu_share":48,"disk":48}}},"2":{"longest_matched":48,"device":0,"cpu_local":0,"dp":{"1":0},"cpu_share":48,"disk":48,"rank_matches":{"1":{"device":0,"cpu_local":0,"cpu_share":48,"disk":48}}}}})",
        &expected, &errors))
        << errors;
    EXPECT_EQ(body, expected);
    EXPECT_EQ(body.getMemberNames(), (std::vector<std::string>{"instances"}));
    EXPECT_EQ(body["instances"].getMemberNames(),
              (std::vector<std::string>{"1", "2"}));
    ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(body["instances"]["1"]));
    ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(body["instances"]["2"]));
}

TEST_F(QueryHttpTest, PickleProfileResolvesQueryHashes) {
    auto service = VllmService("pickle", "default", 0, 16);
    service.model_name = "pickle-model";
    service.hash_profile = TestProfile("0", "sha256");
    ASSERT_TRUE(manager_->GetIndexer()
                    ->Register(RegistrationFor(service))
                    .error.empty());

    const ContextKey context = ContextFor(service);
    const auto prefixes =
        ProjectedFor(context, TestProfile("0", "sha256"), tokens_);
    ASSERT_EQ(prefixes.size(), 3u);
    ASSERT_TRUE(manager_->GetIndexer()
                    ->StoreEngine({.context = context,
                                   .prefixes = {prefixes[0], prefixes[1]},
                                   .owner = {.source_stream = "engine-pickle",
                                             .instance_id = "pickle",
                                             .dp_rank = 0},
                                   .effective_block_size = 16})
                    .empty());

    Json::Value body;
    ASSERT_NO_FATAL_FAILURE(
        ExpectMsgpackStatus(Post(QueryJson(context, tokens_)), 200, &body));
    ASSERT_TRUE(body["instances"].isMember("pickle"));
    const Json::Value& instance = body["instances"]["pickle"];
    EXPECT_EQ(instance["longest_matched"].asInt64(), 32);
    EXPECT_EQ(instance["device"].asInt64(), 32);
    EXPECT_EQ(instance["dp"]["0"].asInt64(), 32);
    ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(instance));

    // The CBOR-bound context is unaffected: its instances still resolve with
    // their own registered profile.
    Json::Value cbor_body;
    ASSERT_NO_FATAL_FAILURE(
        ExpectMsgpackStatus(Post(ValidQuery()), 200, &cbor_body));
    EXPECT_EQ(cbor_body["instances"]["1"]["device"].asInt64(), 32);
}

TEST_F(QueryHttpTest, ReturnsOrderedFourBlockTierBoundaries) {
    auto service = VllmService("ordered", "default", 0, 16);
    service.model_name = "ordered-model";
    ASSERT_TRUE(manager_->GetIndexer()
                    ->Register(RegistrationFor(service))
                    .error.empty());

    const std::vector<int32_t> tokens = Sequence(1000, 64);
    const auto prefixes =
        ProjectedFor(ContextFor(service), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 4u);
    ASSERT_TRUE(manager_->GetIndexer()
                    ->StoreEngine({.context = ContextFor(service),
                                   .prefixes = {prefixes[0], prefixes[1]},
                                   .owner = {.source_stream = "ordered-engine",
                                             .instance_id = "ordered",
                                             .dp_rank = 0},
                                   .effective_block_size = 16})
                    .empty());
    ASSERT_TRUE(manager_->GetIndexer()
                    ->StoreShared({.context = ContextFor(service),
                                   .prefixes = {prefixes[2]},
                                   .tier = StorageTier::kCpuShare,
                                   .owner = {.source_stream = "ordered-pool",
                                             .backend_id = "cpu-backend",
                                             .object_id = "cpu-object"},
                                   .effective_block_size = 16})
                    .empty());
    ASSERT_TRUE(manager_->GetIndexer()
                    ->StoreShared({.context = ContextFor(service),
                                   .prefixes = {prefixes[3]},
                                   .tier = StorageTier::kDisk,
                                   .owner = {.source_stream = "ordered-pool",
                                             .backend_id = "disk-backend",
                                             .object_id = "disk-object"},
                                   .effective_block_size = 16})
                    .empty());

    const Json::Value body =
        ParseMsgpackResponse(Post(QueryJson(ContextFor(service), tokens)));
    Json::Value expected;
    std::string errors;
    ASSERT_TRUE(ParseJsonDocument(
        R"({"instances":{"ordered":{"longest_matched":64,"device":32,"cpu_local":32,"dp":{"0":32},"cpu_share":48,"disk":64,"rank_matches":{"0":{"device":32,"cpu_local":32,"cpu_share":48,"disk":64}}}}})",
        &expected, &errors))
        << errors;
    EXPECT_EQ(body, expected);
    ASSERT_NO_FATAL_FAILURE(
        ExpectRankMapsAligned(body["instances"]["ordered"]));
}

TEST_F(QueryHttpTest, FiltersCompatibleInstanceAndDropsUnknownFilter) {
    const Json::Value unfiltered = ParseMsgpackResponse(Post(ValidQuery()));
    Json::Value query = ValidQuery();
    query["instance_id"] = "1";
    const Json::Value selected = ParseMsgpackResponse(Post(query));
    ASSERT_EQ(selected["instances"].getMemberNames(),
              (std::vector<std::string>{"1"}));
    EXPECT_EQ(selected["instances"]["1"], unfiltered["instances"]["1"]);
    ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(selected["instances"]["1"]));

    query["instance_id"] = "missing";
    const Json::Value missing = ParseMsgpackResponse(Post(query));
    EXPECT_TRUE(missing["instances"].isObject());
    EXPECT_TRUE(missing["instances"].empty());
}

TEST_F(QueryHttpTest, KeepsZeroHitRegisteredRanksInBothRankMaps) {
    const std::vector<int32_t> miss_tokens = Sequence(5000, 16);
    const Json::Value body = ParseMsgpackResponse(
        Post(QueryJson(ContextFor(instance_one_), miss_tokens)));
    ASSERT_EQ(body["instances"].getMemberNames(),
              (std::vector<std::string>{"1", "2"}));

    for (const auto& [instance_id, rank] :
         std::vector<std::pair<std::string, std::string>>{{"1", "0"},
                                                          {"2", "1"}}) {
        const Json::Value& instance = body["instances"][instance_id];
        ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(instance));
        EXPECT_EQ(instance["longest_matched"].asInt64(), 0);
        EXPECT_EQ(instance["device"].asInt64(), 0);
        EXPECT_EQ(instance["cpu_share"].asInt64(), 0);
        EXPECT_EQ(instance["disk"].asInt64(), 0);
        EXPECT_EQ(instance["dp"][rank].asInt64(), 0);
        EXPECT_EQ(instance["rank_matches"][rank]["device"].asInt64(), 0);
        EXPECT_EQ(instance["rank_matches"][rank]["cpu_share"].asInt64(), 0);
        EXPECT_EQ(instance["rank_matches"][rank]["disk"].asInt64(), 0);
    }
}

TEST_F(QueryHttpTest, MissingContextReturnsEmptyWithoutCreatingState) {
    Json::Value query = ValidQuery();
    query["model"] = "missing-model";
    const auto before = manager_->GetIndexer()->GetGlobalView().context_count;
    const Json::Value response = ParseMsgpackResponse(Post(query));
    EXPECT_TRUE(response["instances"].empty());
    EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, before);

    query = ValidQuery();
    query["tenant_id"] = "other-tenant";
    EXPECT_TRUE(ParseMsgpackResponse(Post(query))["instances"].empty());
    query = ValidQuery();
    query["lora_name"] = "other-lora";
    EXPECT_TRUE(ParseMsgpackResponse(Post(query))["instances"].empty());
    query = ValidQuery();
    query["block_size"] = 32;
    EXPECT_TRUE(ParseMsgpackResponse(Post(query))["instances"].empty());
    EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, before);
}

TEST_F(QueryHttpTest, SaltIsRequestOnlyAndNullEmptyOmittedMeanNoSalt) {
    auto salted_service = VllmService("salted", "default", 0, 4);
    salted_service.model_name = "salt-model";
    ASSERT_TRUE(manager_->GetIndexer()
                    ->Register(RegistrationFor(salted_service))
                    .error.empty());
    const std::vector<int32_t> tokens = Sequence(100, 8);
    const auto salted_prefixes = ProjectedFor(ContextFor(salted_service),
                                              TestProfile(), tokens, "pepper");
    ASSERT_TRUE(manager_->GetIndexer()
                    ->StoreEngine({.context = ContextFor(salted_service),
                                   .prefixes = salted_prefixes,
                                   .owner = {.source_stream = "salt-engine",
                                             .instance_id = "salted",
                                             .dp_rank = 0},
                                   .effective_block_size = 4})
                    .empty());

    Json::Value query = QueryJson(ContextFor(salted_service), tokens);
    query["cache_salt"] = "pepper";
    EXPECT_EQ(ParseMsgpackResponse(Post(query))["instances"]["salted"]["device"]
                  .asInt64(),
              8);

    query.removeMember("cache_salt");
    EXPECT_EQ(ParseMsgpackResponse(Post(query))["instances"]["salted"]["device"]
                  .asInt64(),
              0);
    query["cache_salt"] = "";
    EXPECT_EQ(ParseMsgpackResponse(Post(query))["instances"]["salted"]["device"]
                  .asInt64(),
              0);
    query["cache_salt"] = Json::Value(Json::nullValue);
    EXPECT_EQ(ParseMsgpackResponse(Post(query))["instances"]["salted"]["device"]
                  .asInt64(),
              0);
}

TEST_F(QueryHttpTest, RejectsMalformedInputsBeforeLookup) {
    struct Case {
        const char* name;
        std::string body;
        const char* reason;
    };

    Json::Value missing_model = ValidQuery();
    missing_model.removeMember("model");
    Json::Value empty_model = ValidQuery();
    empty_model["model"] = "";
    Json::Value wrong_model = ValidQuery();
    wrong_model["model"] = 7;
    Json::Value missing_block = ValidQuery();
    missing_block.removeMember("block_size");
    Json::Value zero_block = ValidQuery();
    zero_block["block_size"] = 0;
    Json::Value fractional_block = ValidQuery();
    fractional_block["block_size"] = 16.5;
    Json::Value missing_tokens = ValidQuery();
    missing_tokens.removeMember("token_ids");
    Json::Value string_token = ValidQuery();
    string_token["token_ids"] = Json::Value(Json::arrayValue);
    string_token["token_ids"].append("1");
    Json::Value large_token = ValidQuery();
    large_token["token_ids"] = Json::Value(Json::arrayValue);
    large_token["token_ids"].append(Json::Value::Int64(2147483648LL));
    Json::Value small_token = ValidQuery();
    small_token["token_ids"] = Json::Value(Json::arrayValue);
    small_token["token_ids"].append(Json::Value::Int64(-2147483649LL));
    Json::Value bad_salt = ValidQuery();
    bad_salt["cache_salt"] = 42;
    Json::Value bad_tenant = ValidQuery();
    bad_tenant["tenant_id"] = Json::Value(Json::nullValue);
    Json::Value bad_lora = ValidQuery();
    bad_lora["lora_name"] = false;
    Json::Value bad_instance = ValidQuery();
    bad_instance["instance_id"] = 3;
    Json::Value override_seed = ValidQuery();
    override_seed["python_hash_seed"] = "0";
    Json::Value override_root = ValidQuery();
    override_root["root_digest"] = std::string(kRootDigest);

    const std::vector<Case> cases = {
        {"malformed msgpack", std::string("\xc1", 1), "invalid_msgpack"},
        {"missing model", MsgpackDocument(missing_model), "missing"},
        {"empty model", MsgpackDocument(empty_model), "invalid_value"},
        {"wrong model", MsgpackDocument(wrong_model), "invalid_type"},
        {"missing block", MsgpackDocument(missing_block), "missing"},
        {"zero block", MsgpackDocument(zero_block), "out_of_range"},
        {"fractional block", MsgpackDocument(fractional_block), "invalid_type"},
        {"missing tokens", MsgpackDocument(missing_tokens), "missing"},
        {"string token", MsgpackDocument(string_token), "invalid_type"},
        {"large token", MsgpackDocument(large_token), "out_of_range"},
        {"small token", MsgpackDocument(small_token), "out_of_range"},
        {"bad salt", MsgpackDocument(bad_salt), "invalid_type"},
        {"bad tenant", MsgpackDocument(bad_tenant), "invalid_type"},
        {"bad lora", MsgpackDocument(bad_lora), "invalid_type"},
        {"bad instance", MsgpackDocument(bad_instance), "invalid_type"},
        {"seed override", MsgpackDocument(override_seed), "unknown_field"},
        {"root override", MsgpackDocument(override_root), "unknown_field"},
    };

    const auto before = manager_->GetIndexer()->GetGlobalView();
    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        const HttpResponse response =
            HttpPostMsgpack(port_, "/query", test_case.body);
        EXPECT_EQ(response.status, 400);
        const Json::Value error = ParseMsgpackResponse(response);
        EXPECT_EQ(error["reason"].asString(), test_case.reason);
        const auto after = manager_->GetIndexer()->GetGlobalView();
        EXPECT_EQ(after.context_count, before.context_count);
        ASSERT_EQ(after.contexts.size(), before.contexts.size());
        EXPECT_EQ(after.contexts[0].prefix_count,
                  before.contexts[0].prefix_count);
        EXPECT_EQ(after.contexts[0].instance_ranks,
                  before.contexts[0].instance_ranks);
    }
}

TEST_F(QueryHttpTest, AcceptsEmptyTokensAndSignedInt32Boundaries) {
    Json::Value query = ValidQuery();
    query["token_ids"] = Json::Value(Json::arrayValue);
    Json::Value empty = ParseMsgpackResponse(Post(query));
    EXPECT_EQ(empty["instances"]["1"]["dp"]["0"].asInt64(), 0);
    EXPECT_EQ(empty["instances"]["2"]["dp"]["1"].asInt64(), 0);
    ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(empty["instances"]["1"]));
    ASSERT_NO_FATAL_FAILURE(ExpectRankMapsAligned(empty["instances"]["2"]));

    query["token_ids"].append(
        Json::Value::Int64(std::numeric_limits<int32_t>::min()));
    query["token_ids"].append(
        Json::Value::Int64(std::numeric_limits<int32_t>::max()));
    EXPECT_EQ(Post(query).status, 200);
}

TEST_F(QueryHttpTest, GetIsMethodNotAllowedAndV2IsAbsent) {
    EXPECT_EQ(HttpGet(port_, "/query").status, 405);
    EXPECT_EQ(Post(ValidQuery(), "/v2/query").status, 404);
}

class RegistrationHttpTest : public ::testing::Test {
   protected:
    void SetUp() override {
        manager_ = std::make_unique<EventManager>(
            std::vector<mooncake::conductor::common::ServiceConfig>{}, 0);
        ASSERT_TRUE(manager_->StartHTTPServer());
        port_ = EventManagerTestPeer::HttpPort(*manager_);
        ASSERT_NE(port_, 0);
    }

    void TearDown() override {
        if (manager_) {
            manager_->Stop();
        }
    }

    HttpResponse Register(const ServiceConfig& service) const {
        return HttpPostMsgpack(port_, "/register",
                               MsgpackDocument(ServiceJson(service)));
    }

    HttpResponse Unregister(const std::string& instance_id, int dp_rank) const {
        Json::Value body(Json::objectValue);
        body["instance_id"] = instance_id;
        body["tenant_id"] = "default";
        body["dp_rank"] = dp_rank;
        return HttpPostMsgpack(port_, "/unregister", MsgpackDocument(body));
    }

    Json::Value QueryEmpty(const ServiceConfig& service) const {
        return ParseMsgpackResponse(HttpPostMsgpack(
            port_, "/query",
            MsgpackDocument(QueryJson(ContextFor(service), {}))));
    }

    std::unique_ptr<EventManager> manager_;
    uint16_t port_ = 0;
};

TEST_F(RegistrationHttpTest, ResolvesReportsAndRetriesSeedProfile) {
    const auto service = VllmService();
    ASSERT_EQ(Register(service).status, 200);
    ASSERT_EQ(Register(service).status, 200);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 1u);

    const HttpResponse services_response = HttpGet(port_, "/services");
    ASSERT_EQ(services_response.status, 200);
    const Json::Value services = ParseMsgpackResponse(services_response);
    ASSERT_EQ(services["count"].asInt(), 1);
    ASSERT_EQ(services["services"].size(), 1u);
    const Json::Value& service_profile = services["services"][0]["HashProfile"];
    EXPECT_EQ(service_profile["strategy"].asString(), "vllm_v1");
    EXPECT_EQ(service_profile["algorithm"].asString(), "sha256_cbor");
    EXPECT_EQ(service_profile["python_hash_seed"].asString(), "0");
    EXPECT_EQ(service_profile["root_digest"].asString(), kRootDigest);
    EXPECT_EQ(service_profile["index_projection"].asString(), "low64_be");

    const HttpResponse view_response = HttpGet(port_, "/global_view");
    ASSERT_EQ(view_response.status, 200);
    const Json::Value view = ParseMsgpackResponse(view_response);
    ASSERT_EQ(view["context_count"].asInt(), 1);
    ASSERT_EQ(view["contexts"].size(), 1u);
    const Json::Value& context_profile = view["contexts"][0]["hash_profile"];
    EXPECT_EQ(context_profile["python_hash_seed"].asString(), "0");
    EXPECT_EQ(context_profile["root_digest"].asString(), kRootDigest);
}

TEST_F(RegistrationHttpTest, ResolvesAndReportsPickleProfile) {
    auto service = VllmService();
    service.hash_profile = TestProfile("0", "sha256");
    ASSERT_EQ(Register(service).status, 200);
    ASSERT_EQ(Register(service).status, 200);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 1u);

    const HttpResponse services_response = HttpGet(port_, "/services");
    ASSERT_EQ(services_response.status, 200);
    const Json::Value services = ParseMsgpackResponse(services_response);
    ASSERT_EQ(services["count"].asInt(), 1);
    ASSERT_EQ(services["services"].size(), 1u);
    const Json::Value& service_profile = services["services"][0]["HashProfile"];
    EXPECT_EQ(service_profile["strategy"].asString(), "vllm_v1");
    EXPECT_EQ(service_profile["algorithm"].asString(), "sha256");
    EXPECT_EQ(service_profile["python_hash_seed"].asString(), "0");
    EXPECT_EQ(service_profile["root_digest"].asString(), kPickleRootDigest);
    EXPECT_EQ(service_profile["index_projection"].asString(), "low64_be");

    const HttpResponse view_response = HttpGet(port_, "/global_view");
    ASSERT_EQ(view_response.status, 200);
    const Json::Value view = ParseMsgpackResponse(view_response);
    ASSERT_EQ(view["context_count"].asInt(), 1);
    ASSERT_EQ(view["contexts"].size(), 1u);
    const Json::Value& context_profile = view["contexts"][0]["hash_profile"];
    EXPECT_EQ(context_profile["algorithm"].asString(), "sha256");
    EXPECT_EQ(context_profile["python_hash_seed"].asString(), "0");
    EXPECT_EQ(context_profile["root_digest"].asString(), kPickleRootDigest);

    // The registered ContextKey resolves the query profile: an empty query
    // for the registered context succeeds.
    const Json::Value query = QueryEmpty(service);
    EXPECT_TRUE(query.isMember("instances"));
}

TEST_F(RegistrationHttpTest, SglangSeedIsOptionalAndCanonical) {
    for (const auto* recipe : {"sglang", "sglang_bigram"}) {
        auto service = VllmService(recipe);
        service.publisher_kind = PublisherKind::kSglang;
        service.model_name = recipe;
        ASSERT_TRUE(ResolveHashProfile({.strategy = recipe,
                                        .algorithm = "sha256_raw",
                                        .python_hash_seed = "0",
                                        .index_projection = "first64_be"},
                                       &service.hash_profile)
                        .empty());
        auto body = ServiceJson(service);
        body["hash_profile"].removeMember("python_hash_seed");
        ASSERT_EQ(
            HttpPostMsgpack(port_, "/register", MsgpackDocument(body)).status,
            200);
        for (const auto* seed : {"", "1"}) {
            body["hash_profile"]["python_hash_seed"] = seed;
            ASSERT_EQ(HttpPostMsgpack(port_, "/register", MsgpackDocument(body))
                          .status,
                      200);
        }
        auto other = service;
        other.instance_id += "-other";
        other.endpoint = VllmService(other.instance_id).endpoint;
        auto other_body = ServiceJson(other);
        other_body["hash_profile"]["python_hash_seed"] = "1";
        ASSERT_EQ(
            HttpPostMsgpack(port_, "/register", MsgpackDocument(other_body))
                .status,
            200);
        EXPECT_EQ(QueryEmpty(service)["instances"].size(), 2u);
    }
    const auto services = ParseMsgpackResponse(HttpGet(port_, "/services"));
    ASSERT_EQ(services["count"].asInt(), 4);
    for (const auto& service : services["services"]) {
        EXPECT_EQ(service["HashProfile"]["python_hash_seed"].asString(), "0");
    }
}

TEST_F(RegistrationHttpTest, SglangSelectorErrorsIdentifyActualField) {
    for (const auto* field : {"algorithm", "index_projection", "strategy"}) {
        auto body = ServiceJson(VllmService());
        body["type"] = "SGLang";
        body["hash_profile"]["strategy"] = "sglang";
        body["hash_profile"]["algorithm"] = "sha256_raw";
        body["hash_profile"]["index_projection"] = "first64_be";
        body["hash_profile"][field] = "invalid";
        const auto response =
            HttpPostMsgpack(port_, "/register", MsgpackDocument(body));
        ASSERT_EQ(response.status, 400);
        EXPECT_EQ(ParseMsgpackResponse(response)["field"].asString(), field);
        EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 0u);
    }
}

TEST_F(RegistrationHttpTest, RejectsUnsupportedAlgorithmWithoutMutation) {
    for (const std::string algorithm : {"md5", "sha512", "xxhash", "SHA256"}) {
        SCOPED_TRACE(algorithm);
        Json::Value body = ServiceJson(VllmService());
        body["hash_profile"]["algorithm"] = algorithm;
        const HttpResponse response =
            HttpPostMsgpack(port_, "/register", MsgpackDocument(body));
        EXPECT_EQ(response.status, 400);
        const Json::Value error = ParseMsgpackResponse(response);
        EXPECT_EQ(error["reason"].asString(), "invalid_value");
        EXPECT_EQ(error["field"].asString(), "algorithm");
        EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 0u);
        EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, 0);
    }
}

TEST_F(RegistrationHttpTest, MixedAlgorithmConflictIsAtomic) {
    const auto original = VllmService("instance-1");
    ASSERT_EQ(Register(original).status, 200);

    auto conflicting = VllmService("instance-2");
    conflicting.hash_profile = TestProfile("0", "sha256");
    const HttpResponse response = Register(conflicting);
    ASSERT_EQ(response.status, 400);
    EXPECT_EQ(ParseMsgpackResponse(response)["reason"].asString(),
              "invalid_registration");

    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 1u);
    const auto view = manager_->GetIndexer()->GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].profile, TestProfile());
    EXPECT_EQ(view.contexts[0].instance_ranks.size(), 1u);
    EXPECT_TRUE(view.contexts[0].instance_ranks.contains("instance-1"));
    EXPECT_FALSE(view.contexts[0].instance_ranks.contains("instance-2"));
}

TEST_F(RegistrationHttpTest, RejectsInvalidSeedProfilesWithoutMutation) {
    struct Case {
        const char* name;
        Json::Value body;
        const char* reason;
        const char* field;
    };

    const Json::Value valid = ServiceJson(VllmService());
    std::vector<Case> cases;
    auto add = [&](const char* name, Json::Value body, const char* reason,
                   const char* field) {
        cases.push_back({name, std::move(body), reason, field});
    };

    Json::Value legacy = valid;
    legacy["hash_profile"]["root_digest"] = std::string(kRootDigest);
    add("legacy root", std::move(legacy), "unknown_field", "root_digest");
    Json::Value missing = valid;
    missing["hash_profile"].removeMember("python_hash_seed");
    add("missing seed", std::move(missing), "missing", "python_hash_seed");
    Json::Value misspelled = valid;
    misspelled["hash_profile"].removeMember("python_hash_seed");
    misspelled["hash_profile"]["python_hash_sead"] = "0";
    add("misspelled seed", std::move(misspelled), "unknown_field",
        "python_hash_sead");
    Json::Value numeric = valid;
    numeric["hash_profile"]["python_hash_seed"] = 0;
    add("numeric seed", std::move(numeric), "invalid_type", "python_hash_seed");
    Json::Value null_seed = valid;
    null_seed["hash_profile"]["python_hash_seed"] =
        Json::Value(Json::nullValue);
    add("null seed", std::move(null_seed), "invalid_type", "python_hash_seed");
    Json::Value boolean_seed = valid;
    boolean_seed["hash_profile"]["python_hash_seed"] = true;
    add("boolean seed", std::move(boolean_seed), "invalid_type",
        "python_hash_seed");
    Json::Value array_seed = valid;
    array_seed["hash_profile"]["python_hash_seed"] =
        Json::Value(Json::arrayValue);
    add("array seed", std::move(array_seed), "invalid_type",
        "python_hash_seed");
    Json::Value object_seed = valid;
    object_seed["hash_profile"]["python_hash_seed"] =
        Json::Value(Json::objectValue);
    add("object seed", std::move(object_seed), "invalid_type",
        "python_hash_seed");
    for (const char* seed : {"", "-1", "+1", " 0", "0 ", "4294967296"}) {
        Json::Value malformed = valid;
        malformed["hash_profile"]["python_hash_seed"] = seed;
        add(seed[0] == '\0' ? "empty seed" : seed, std::move(malformed),
            "invalid_value", "python_hash_seed");
    }

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.name);
        const HttpResponse response = HttpPostMsgpack(
            port_, "/register", MsgpackDocument(test_case.body));
        EXPECT_EQ(response.status, 400);
        const Json::Value error = ParseMsgpackResponse(response);
        EXPECT_EQ(error["reason"].asString(), test_case.reason);
        EXPECT_EQ(error["field"].asString(), test_case.field);
        EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 0u);
        EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, 0);
    }
}

TEST_F(RegistrationHttpTest, ContextProfileConflictIsAtomic) {
    const auto original = VllmService("instance-1");
    ASSERT_EQ(Register(original).status, 200);

    auto conflicting = VllmService("instance-2");
    conflicting.hash_profile = TestProfile("1");
    const HttpResponse response = Register(conflicting);
    ASSERT_EQ(response.status, 400);
    EXPECT_EQ(ParseMsgpackResponse(response)["reason"].asString(),
              "invalid_registration");

    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 1u);
    const auto view = manager_->GetIndexer()->GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].profile, TestProfile());
    EXPECT_EQ(view.contexts[0].instance_ranks.size(), 1u);
    EXPECT_TRUE(view.contexts[0].instance_ranks.contains("instance-1"));
    EXPECT_FALSE(view.contexts[0].instance_ranks.contains("instance-2"));
}

TEST_F(RegistrationHttpTest, RegistersMemcacheAndRejectsIncompatibleStrategy) {
    auto valid = ServiceJson(MemcacheService(VllmService("mc-http")));
    ASSERT_EQ(
        HttpPostMsgpack(port_, "/register", MsgpackDocument(valid)).status,
        200);

    const Json::Value services =
        ParseMsgpackResponse(HttpGet(port_, "/services"));
    ASSERT_EQ(services["count"].asInt(), 1);
    EXPECT_EQ(services["services"][0]["Type"].asString(), "MemCache");
    EXPECT_EQ(services["services"][0]["InstanceID"].asString(),
              "memcache-pool");
    EXPECT_EQ(services["services"][0]["HashProfile"]["strategy"].asString(),
              "vllm_v1");

    for (const char* strategy : {"sglang", "sglang_bigram"}) {
        Json::Value invalid = valid;
        invalid["endpoint"] = std::string("tcp://127.0.0.1:2951") +
                              (std::string(strategy) == "sglang" ? "8" : "9");
        invalid["instance_id"] = std::string("mc-bad-") + strategy;
        invalid["hash_profile"]["strategy"] = strategy;
        invalid["hash_profile"]["algorithm"] = "sha256_raw";
        invalid["hash_profile"]["index_projection"] = "first64_be";
        const HttpResponse response =
            HttpPostMsgpack(port_, "/register", MsgpackDocument(invalid));
        EXPECT_EQ(response.status, 400);
        EXPECT_EQ(ParseMsgpackResponse(response)["reason"].asString(),
                  "invalid_registration");
    }
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 1u);
}

TEST_F(RegistrationHttpTest, PartialUnregisterKeepsInstanceUntilLastRank) {
    auto rank_zero = VllmService("instance-1", "default", 0);
    auto rank_one = VllmService("instance-1", "default", 1);
    ASSERT_EQ(Register(rank_zero).status, 200);
    ASSERT_EQ(Register(rank_one).status, 200);

    Json::Value registered = QueryEmpty(rank_zero);
    EXPECT_TRUE(registered["instances"]["instance-1"]["dp"].isMember("0"));
    EXPECT_TRUE(registered["instances"]["instance-1"]["dp"].isMember("1"));
    ASSERT_NO_FATAL_FAILURE(
        ExpectRankMapsAligned(registered["instances"]["instance-1"]));

    ASSERT_EQ(Unregister("instance-1", 0).status, 200);
    Json::Value partial = QueryEmpty(rank_zero);
    EXPECT_FALSE(partial["instances"]["instance-1"]["dp"].isMember("0"));
    EXPECT_TRUE(partial["instances"]["instance-1"]["dp"].isMember("1"));
    ASSERT_NO_FATAL_FAILURE(
        ExpectRankMapsAligned(partial["instances"]["instance-1"]));

    ASSERT_EQ(Unregister("instance-1", 1).status, 200);
    EXPECT_TRUE(QueryEmpty(rank_zero)["instances"].empty());
}

TEST_F(RegistrationHttpTest, RejectsProfileConflictAndMalformedGroup) {
    auto service = VllmService();
    ASSERT_EQ(Register(service).status, 200);

    auto conflict = service;
    conflict.hash_profile = TestProfile("1");
    EXPECT_EQ(Register(conflict).status, 400);
    const auto view = manager_->GetIndexer()->GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].profile, TestProfile());

    Json::Value invalid = ServiceJson(VllmService("bad-group"));
    invalid["cache_group"] = 1;
    EXPECT_EQ(
        HttpPostMsgpack(port_, "/register", MsgpackDocument(invalid)).status,
        400);
    EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, 1);

    invalid = ServiceJson(VllmService("mixed-group"));
    invalid["cache_group"] = Json::Value(Json::arrayValue);
    invalid["cache_group"].append(0);
    invalid["cache_group"].append(1);
    EXPECT_EQ(
        HttpPostMsgpack(port_, "/register", MsgpackDocument(invalid)).status,
        400);
    EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, 1);

    invalid = ServiceJson(VllmService("bad-profile"));
    invalid["hash_profile"]["python_hash_seed"] = "not-a-seed";
    EXPECT_EQ(
        HttpPostMsgpack(port_, "/register", MsgpackDocument(invalid)).status,
        400);
    EXPECT_EQ(manager_->GetIndexer()->GetGlobalView().context_count, 1);
}

TEST_F(RegistrationHttpTest, MooncakeSubscriptionIsNotQueryInstance) {
    auto engine = VllmService("engine");
    ASSERT_EQ(Register(engine).status, 200);
    ASSERT_EQ(Register(MooncakeService(engine)).status, 200);

    const Json::Value response = QueryEmpty(engine);
    ASSERT_EQ(response["instances"].getMemberNames(),
              (std::vector<std::string>{"engine"}));
}

TEST_F(RegistrationHttpTest, RejectsConflictingMooncakeProfileBeforeStart) {
    auto engine = VllmService("engine");
    ASSERT_EQ(Register(engine).status, 200);

    auto pool = MooncakeService(engine);
    pool.hash_profile = TestProfile("1");
    EXPECT_EQ(Register(pool).status, 400);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(*manager_), 1u);

    const auto view = manager_->GetIndexer()->GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].profile, TestProfile());
}

MessageMetadata MetadataFor(const ServiceConfig& service,
                            std::string topic = "", int64_t sequence = 7) {
    return {.publisher_kind = service.publisher_kind,
            .endpoint = service.endpoint,
            .topic = std::move(topic),
            .sequence = sequence};
}

std::string DispatchVllm(KVEventHandler& handler, const ServiceConfig& service,
                         std::vector<VllmEvent> events,
                         std::optional<int64_t> dp_rank = std::nullopt,
                         std::string topic = "") {
    VllmEventBatch batch{
        .timestamp_seconds = 1.25, .events = {}, .data_parallel_rank = dp_rank};
    for (auto& event : events) {
        batch.events.push_back({.event = std::move(event), .error = ""});
    }
    return handler.HandleBatch(DecodedBatch(std::move(batch)),
                               MetadataFor(service, std::move(topic)));
}

std::string DispatchMooncake(KVEventHandler& handler,
                             const ServiceConfig& service,
                             std::vector<MooncakeEvent> events,
                             std::string topic = "") {
    MooncakeEventBatch batch{.timestamp_milliseconds = 1700000000123,
                             .events = {},
                             .data_parallel_rank = 4};
    for (auto& event : events) {
        batch.events.push_back({.event = std::move(event), .error = ""});
    }
    return handler.HandleBatch(DecodedBatch(std::move(batch)),
                               MetadataFor(service, std::move(topic)));
}

VllmStoredEvent VllmStored(uint64_t prefix, int64_t block_size,
                           std::string medium = "GPU") {
    return {.block_hashes = {prefix},
            .parent_block_hash = std::nullopt,
            .token_ids = std::vector<int32_t>{999, 998},
            .block_size = block_size,
            .lora_id = std::nullopt,
            .medium = std::move(medium),
            .lora_name = std::nullopt,
            .extra_keys_present = false,
            .group_idx = 0};
}

std::string ConnectorHashFor(uint64_t prefix, char leading = '0') {
    char low64[17];
    std::snprintf(low64, sizeof(low64), "%016llx",
                  static_cast<unsigned long long>(prefix));
    return std::string(48, leading) + low64;
}

MooncakeStoredEvent MooncakeStored(const ServiceConfig& engine, uint64_t prefix,
                                   std::string object_key,
                                   std::string medium = "CPU",
                                   std::string backend = "backend-a") {
    MooncakeStoredEvent event;
    event.fields = {.event_id = 1,
                    .timestamp_milliseconds = 1700000000123,
                    .model_name = engine.model_name,
                    .block_size = engine.block_size,
                    .additional_salt = std::nullopt,
                    .lora_name = engine.lora_name.empty()
                                     ? std::optional<std::string>{}
                                     : engine.lora_name,
                    .tenant_id = engine.tenant_id,
                    .backend_id = std::move(backend),
                    .medium = std::move(medium),
                    .data_parallel_rank = 9};
    event.object.group_id = "0";
    event.object.object_key = std::move(object_key);
    event.object.connector_block_hash = ConnectorHashFor(prefix);
    event.object.seq_hashes = {prefix};
    event.object.base_block_idx = std::nullopt;
    event.parent_hash = std::nullopt;
    event.token_ids = std::nullopt;
    return event;
}

MooncakeRemovedEvent MooncakeRemoved(const MooncakeStoredEvent& stored) {
    return {.fields = stored.fields, .object = stored.object};
}

MooncakeClearedEvent MooncakeCleared(const ServiceConfig& context,
                                     std::string backend = "backend-a") {
    return {.fields = {.event_id = 3,
                       .timestamp_milliseconds = 1700000000123,
                       .model_name = context.model_name,
                       .block_size = context.block_size,
                       .additional_salt = std::nullopt,
                       .lora_name = std::nullopt,
                       .tenant_id = context.tenant_id,
                       .backend_id = std::move(backend),
                       .medium = std::nullopt,
                       .data_parallel_rank = 9}};
}

ServiceConfig SglangScopeService(const std::string& instance, int rank = 0,
                                 const std::string& strategy = "sglang") {
    auto service = VllmService(instance, "default", rank, 4);
    service.publisher_kind = PublisherKind::kSglang;
    EXPECT_TRUE(ResolveHashProfile({.strategy = strategy,
                                    .algorithm = "sha256_raw",
                                    .index_projection = "first64_be"},
                                   &service.hash_profile)
                    .empty());
    return service;
}

std::string DispatchSglang(
    KVEventHandler& handler, const ServiceConfig& service,
    std::vector<mooncake::conductor::zmq::SglangEvent> events) {
    mooncake::conductor::zmq::SglangEventBatch batch;
    batch.data_parallel_rank = service.dp_rank;
    for (auto& event : events) {
        batch.events.push_back({.event = std::move(event), .error = ""});
    }
    return handler.HandleBatch(DecodedBatch(std::move(batch)),
                               MetadataFor(service));
}

TEST(KVEventHandlerTest, SglangHostIsLocalToInstanceAndRank) {
    EventManager manager({}, 0);
    const auto engine = SglangScopeService("p0");
    for (const auto& service :
         {engine, SglangScopeService("p0", 1), SglangScopeService("p1")}) {
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register(RegistrationFor(service))
                        .error.empty());
    }
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(engine), engine.hash_profile, tokens);
    mooncake::conductor::zmq::SglangStoredEvent stored;
    stored.block_hashes = {prefixes.at(0).value};
    stored.block_size = 4;
    stored.medium = "CPU_PINNED";
    KVEventHandler handler(&manager, engine);
    ASSERT_TRUE(DispatchSglang(handler, engine, {stored, stored}).empty());
    const auto hits = manager.GetIndexer()->Query(ContextFor(engine), tokens);
    EXPECT_EQ(hits.at("p0").rank_matches.at(0).cpu_share, 4);
    EXPECT_EQ(hits.at("p0").rank_matches.at(0).cpu_local, 4);
    EXPECT_EQ(hits.at("p0").rank_matches.at(1).cpu_share, 0);
    EXPECT_EQ(hits.at("p0").rank_matches.at(1).cpu_local, 0);
    EXPECT_EQ(hits.at("p1").cpu_share, 0);
    const auto presence = PrefixCacheTableTestPeer::Presence(
        *manager.GetIndexer(), ContextFor(engine), prefixes.at(0));
    ASSERT_TRUE(presence.has_value());
    EXPECT_EQ(presence->cpu_local_owners.size(), 1u);
    EXPECT_TRUE(presence->cpu_share_owners.empty());
}

TEST(KVEventHandlerTest, SglangLocalAndMooncakeSharedLifecyclesAreIndependent) {
    for (const auto* medium : {"CPU", "CPU_PINNED"}) {
        SCOPED_TRACE(medium);
        EventManager manager({}, 0);
        const auto engine = SglangScopeService("p0");
        const auto pool = MooncakeService(engine);
        for (const auto& service : {engine, SglangScopeService("p1")}) {
            ASSERT_TRUE(manager.GetIndexer()
                            ->Register(RegistrationFor(service))
                            .error.empty());
        }
        KVEventHandler native(&manager, engine);
        KVEventHandler storage(&manager, pool);
        const auto tokens = Sequence(1, 4);
        std::string error;
        auto hasher = CreateHashStrategy(engine.hash_profile, &error);
        ASSERT_NE(hasher, nullptr) << error;
        std::vector<HashBlock> hashes;
        ASSERT_TRUE(
            hasher->Compute(ContextFor(engine), tokens, std::nullopt, &hashes)
                .empty());
        ASSERT_EQ(hashes.size(), 1u);
        const auto prefix = hashes[0].projected;
        mooncake::conductor::zmq::SglangStoredEvent local;
        local.block_hashes = {prefix.value};
        local.block_size = 4;
        local.medium = medium;
        auto shared = MooncakeStored(
            engine, prefix.value,
            mooncake::conductor::prefixindex::DigestToHex(hashes[0].digest) +
                "__k");
        shared.object.connector_block_hash.reset();
        auto expect = [&](int64_t host, int64_t share, int64_t disk) {
            const auto hits =
                manager.GetIndexer()->Query(ContextFor(engine), tokens);
            EXPECT_EQ(hits.at("p0").device, 0);
            EXPECT_EQ(hits.at("p0").cpu_local, host);
            EXPECT_EQ(hits.at("p0").cpu_share, std::max(host, share));
            EXPECT_EQ(hits.at("p1").cpu_local, 0);
            EXPECT_EQ(hits.at("p1").cpu_share, share);
            EXPECT_EQ(hits.at("p1").disk, std::max(share, disk));
        };
        ASSERT_TRUE(DispatchSglang(native, engine, {local, local}).empty());
        ASSERT_TRUE(DispatchMooncake(storage, pool, {shared, shared}).empty());
        expect(4, 4, 4);
        // Store medium migration must leave the engine's Host copy intact.
        auto disk = shared;
        disk.fields.medium = "disk";
        ASSERT_TRUE(
            DispatchMooncake(storage, pool, {MooncakeRemoved(shared), disk})
                .empty());
        expect(4, 0, 4);
        ASSERT_TRUE(
            DispatchSglang(native, engine,
                           {mooncake::conductor::zmq::SglangClearedEvent{}})
                .empty());
        expect(0, 0, 4);
        ASSERT_TRUE(DispatchSglang(native, engine, {local}).empty());
        ASSERT_TRUE(
            DispatchMooncake(storage, pool, {MooncakeCleared(engine)}).empty());
        expect(4, 0, 0);
    }
}

TEST(KVEventHandlerTest, SglangLocalRepeatRestoresCapacityEvictedPrefix) {
    using mooncake::conductor::zmq::SglangStoredEvent;
    for (const auto* medium : {"CPU_PINNED", "DISK"}) {
        SCOPED_TRACE(medium);
        EventManager manager({}, 0);
        ASSERT_TRUE(PrefixCacheTableTestPeer::SetBlockLimitBeforeRegistration(
            *manager.GetIndexer(), 1));
        const auto engine = SglangScopeService("p0");
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register(RegistrationFor(engine))
                        .error.empty());
        KVEventHandler handler(&manager, engine);
        const auto tokens = Sequence(1, 4);
        const auto prefix =
            ProjectedFor(ContextFor(engine), engine.hash_profile, tokens).at(0);
        SglangStoredEvent stored;
        stored.block_hashes = {prefix.value};
        stored.block_size = 4;
        stored.medium = medium;
        ASSERT_TRUE(DispatchSglang(handler, engine, {stored}).empty());
        auto other = stored;
        other.block_hashes = {ProjectedFor(ContextFor(engine),
                                           engine.hash_profile, Sequence(10, 4))
                                  .at(0)
                                  .value};
        ASSERT_TRUE(DispatchSglang(handler, engine, {other}).empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  0);
        ASSERT_TRUE(DispatchSglang(handler, engine, {stored, stored}).empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  4);
        EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
    }
}

TEST(KVEventHandlerTest, MooncakeSglangProfileDoesNotRegisterEngine) {
    for (const auto* strategy : {"sglang", "sglang_bigram"}) {
        SCOPED_TRACE(strategy);
        EventManager manager({}, 0);
        const auto engine = SglangScopeService("p0", 0, strategy);
        const auto pool = MooncakeService(engine);
        ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine).first);
        ASSERT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
        EXPECT_EQ(EventManagerTestPeer::ServicesLen(manager), 2u);
        EXPECT_EQ(manager.GetIndexer()->Query(ContextFor(engine), {}).size(),
                  1u);
        auto handler = EventManagerTestPeer::HandlerFor(
            manager,
            MakeServiceKey(pool.instance_id, pool.tenant_id, pool.dp_rank));
        ASSERT_NE(handler, nullptr);
        std::string error;
        auto hasher = CreateHashStrategy(engine.hash_profile, &error);
        ASSERT_NE(hasher, nullptr) << error;
        const auto tokens = Sequence(1, 4);
        std::vector<HashBlock> blocks;
        ASSERT_TRUE(
            hasher->Compute(ContextFor(engine), tokens, std::nullopt, &blocks)
                .empty());
        ASSERT_FALSE(blocks.empty());
        auto stored = MooncakeStored(
            engine, blocks[0].projected.value,
            mooncake::conductor::prefixindex::DigestToHex(blocks[0].digest) +
                "__k");
        stored.object.connector_block_hash.reset();
        ASSERT_TRUE(DispatchMooncake(*handler, pool, {stored}).empty());
        EXPECT_GT(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .cpu_share,
                  0);
        ASSERT_TRUE(DispatchMooncake(*handler, pool, {MooncakeRemoved(stored)})
                        .empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .cpu_share,
                  0);
    }
}

TEST(KVEventHandlerTest, SglangLocalLifecyclePreservesIndependentStore) {
    using namespace mooncake::conductor::zmq;
    for (const auto* medium : {"CPU_PINNED", "DISK"}) {
        SCOPED_TRACE(medium);
        EventManager manager({}, 0);
        const auto engine = SglangScopeService("p0");
        const auto other = SglangScopeService("p1");
        const auto pool = MooncakeService(engine);
        for (const auto& svc : {engine, other, pool}) {
            ASSERT_TRUE(EventManagerTestPeer::Register(manager, svc).first);
        }
        auto handler = EventManagerTestPeer::HandlerFor(
            manager, MakeServiceKey("p0", "default", 0));
        const auto tokens = Sequence(1, 4);
        const auto prefix =
            ProjectedFor(ContextFor(engine), engine.hash_profile, tokens).at(0);
        SglangStoredEvent stored;
        stored.block_hashes = {prefix.value};
        stored.block_size = 4;
        stored.medium = medium;
        const auto tier = std::string(medium) == "DISK"
                              ? StorageTier::kDisk
                              : StorageTier::kCpuShare;
        const SharedMutation shared{.context = ContextFor(engine),
                                    .prefixes = {prefix},
                                    .tier = tier,
                                    .owner = {.source_stream = pool.endpoint,
                                              .backend_id = "store",
                                              .object_id = "object"},
                                    .effective_block_size = 4};
        ASSERT_TRUE(manager.GetIndexer()->StoreShared(shared).empty());
        ASSERT_TRUE(DispatchSglang(*handler, engine, {stored}).empty());
        EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(*handler), 0u);
        ASSERT_TRUE(manager.GetIndexer()->RemoveShared(shared).empty());
        auto hits = manager.GetIndexer()->Query(ContextFor(engine), tokens);
        EXPECT_EQ(hits.at("p0").disk, 4);
        EXPECT_EQ(hits.at("p1").disk, 0);
        ASSERT_TRUE(manager.GetIndexer()->StoreShared(shared).empty());
        ASSERT_TRUE(
            DispatchSglang(*handler, engine, {SglangClearedEvent{}}).empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  4);
        ASSERT_TRUE(manager.GetIndexer()->RemoveShared(shared).empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  0);
        ASSERT_TRUE(DispatchSglang(*handler, engine, {stored}).empty());
        SglangRemovedEvent removed{.block_hashes = {prefix.value},
                                   .medium = medium};
        KVEventHandler other_handler(&manager, other);
        ASSERT_TRUE(DispatchSglang(other_handler, other, {stored}).empty());
        ASSERT_TRUE(manager.GetIndexer()->StoreShared(shared).empty());
        ASSERT_TRUE(
            DispatchSglang(*handler, engine, {removed, removed}).empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  4);
        ASSERT_TRUE(manager.GetIndexer()->RemoveShared(shared).empty());
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  0);
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p1")
                      .disk,
                  4);
        ASSERT_TRUE(DispatchSglang(*handler, engine, {stored}).empty());
        handler->OnSourceStale("test", MetadataFor(engine),
                               "unrecoverable test gap");
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  0);
        ASSERT_TRUE(
            EventManagerTestPeer::Unsubscribe(manager, "p0", "default", 0)
                .first);
        ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine).first);
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(engine), tokens)
                      .at("p0")
                      .disk,
                  0);
        EXPECT_TRUE(manager.GetIndexer()
                        ->Query(ContextFor(engine), tokens, std::nullopt,
                                pool.instance_id)
                        .empty());
    }
}

class LevelSink : public google::LogSink {
   public:
    explicit LevelSink(google::LogSeverity level) : level_(level) {
        google::AddLogSink(this);
    }
    ~LevelSink() override { google::RemoveLogSink(this); }

    // Older glog requires this overload; newer releases forward to it.
    void send(google::LogSeverity severity, const char*, const char*, int,
              const std::tm*, const char* message,
              size_t message_len) override {
        if (severity != level_) {
            return;
        }
        std::lock_guard lock(mu_);
        messages_.emplace_back(message, message_len);
    }

    bool Contains(std::string_view needle) const {
        std::lock_guard lock(mu_);
        return std::any_of(messages_.begin(), messages_.end(),
                           [&](const std::string& message) {
                               return message.find(needle) != std::string::npos;
                           });
    }

   private:
    google::LogSeverity level_;
    mutable std::mutex mu_;
    std::vector<std::string> messages_;
};

class WarningSink : public LevelSink {
   public:
    WarningSink() : LevelSink(google::GLOG_WARNING) {}
};

// VLOG(1) and below are reported to sinks as GLOG_INFO.
class InfoSink : public LevelSink {
   public:
    InfoSink() : LevelSink(google::GLOG_INFO) {}
};

TEST(RegistrationLifecycle,
     PoolFirstSubscriptionDoesNotReserveProfileAndRejectsLaterMismatch) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    auto pool = MooncakeService(engine);
    pool.hash_profile = TestProfile("1");

    ASSERT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 0);
    auto handler = EventManagerTestPeer::HandlerFor(
        manager,
        MakeServiceKey(pool.instance_id, pool.tenant_id, pool.dp_rank));
    ASSERT_NE(handler, nullptr);

    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine).first);
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    WarningSink warnings;
    EXPECT_TRUE(DispatchMooncake(
                    *handler, pool,
                    {MooncakeStored(engine, prefix.value, "mismatched-object")})
                    .empty());

    EXPECT_TRUE(warnings.Contains("Mooncake profile binding rejected"));
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(*handler), 0u);
    const auto result =
        manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(result.cpu_share, 0);
    EXPECT_EQ(result.disk, 0);
    const auto view = manager.GetIndexer()->GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].profile, TestProfile());
    EXPECT_EQ(view.contexts[0].prefix_count, 0u);
    EXPECT_EQ(EventManagerTestPeer::SubscriberCount(manager), 2u);
}

TEST(KVEventHandlerTest, VllmBatchDpConflictRejectsEveryEvent) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 2, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(service), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 1u);

    EXPECT_FALSE(
        DispatchVllm(handler, service, {VllmStored(prefixes[0].value, 4)}, 1)
            .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), tokens)
                  .at("engine")
                  .device,
              0);
}

TEST(KVEventHandlerTest, VllmAdmissionFailureDoesNotBlockValidSiblings) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(service), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 1u);

    auto invalid = VllmStored(prefixes[0].value, 8);
    auto invalid_lora = VllmStored(prefixes[0].value, 4);
    invalid_lora.lora_name = "other-lora";
    auto invalid_cache_spec = VllmStored(prefixes[0].value, 4);
    invalid_cache_spec.kv_cache_spec_kind = "sliding_window";
    invalid_cache_spec.kv_cache_spec_sliding_window = 128;
    auto valid = VllmStored(prefixes[0].value, 4, "gPu");
    EXPECT_TRUE(DispatchVllm(handler, service,
                             {std::move(invalid), std::move(invalid_lora),
                              std::move(invalid_cache_spec), std::move(valid)},
                             0, "mooncake")
                    .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), tokens)
                  .at("engine")
                  .device,
              4);

    VllmRemovedEvent removed{
        .block_hashes = {prefixes[0].value}, .medium = "GPU", .group_idx = 0};
    EXPECT_TRUE(DispatchVllm(handler, service, {removed, removed}, 0).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), tokens)
                  .at("engine")
                  .device,
              0);
}

TEST(KVEventHandlerTest, VllmIdOnlyLoraIsRejectedWithoutBlockingSibling) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 8);
    const auto prefixes =
        ProjectedFor(ContextFor(service), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 2u);

    auto untrusted_lora = VllmStored(prefixes[0].value, 4);
    untrusted_lora.lora_id = 7;
    auto valid = VllmStored(prefixes[1].value, 4);
    WarningSink warnings;
    EXPECT_TRUE(DispatchVllm(handler, service,
                             {std::move(untrusted_lora), std::move(valid)}, 0)
                    .empty());

    const auto view = manager.GetIndexer()->GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_EQ(view.contexts[0].prefix_count, 1u);
    EXPECT_TRUE(
        warnings.Contains("lora_name is required when lora_id is provided"));
}

TEST(KVEventHandlerTest, VllmNamedLoraLifecycleKeepsContextsIsolated) {
    for (const auto* algorithm : {"sha256", "sha256_cbor"}) {
        SCOPED_TRACE(algorithm);
        EventManager manager({}, 0);
        auto service = VllmService("adapter-engine", "default", 0, 4);
        service.lora_name = "adapter-a";
        service.hash_profile = TestProfile("0", algorithm);
        auto other = VllmService("other-engine", "default", 0, 4);
        other.lora_name = "adapter-b";
        other.hash_profile = service.hash_profile;
        auto base = VllmService("base-engine", "default", 0, 4);
        base.hash_profile = service.hash_profile;
        for (const auto& registered : {service, other, base}) {
            ASSERT_TRUE(manager.GetIndexer()
                            ->Register(RegistrationFor(registered))
                            .error.empty());
        }
        KVEventHandler handler(&manager, service);
        KVEventHandler other_handler(&manager, other);
        KVEventHandler base_handler(&manager, base);
        const auto tokens = Sequence(1, 8);
        const auto prefixes =
            ProjectedFor(ContextFor(service), service.hash_profile, tokens);
        ASSERT_EQ(prefixes.size(), 2u);
        auto make_event = [&](const ServiceConfig& registered) {
            const auto hashes = ProjectedFor(ContextFor(registered),
                                             registered.hash_profile, tokens);
            auto event = VllmStored(hashes.at(0).value, 4);
            event.block_hashes = {hashes.at(0).value, hashes.at(1).value};
            event.token_ids = tokens;
            if (!registered.lora_name.empty()) {
                event.lora_name = registered.lora_name;
            }
            return event;
        };
        auto named = make_event(service);
        named.lora_id = 7;
        // Modern vLLM includes extra_keys; query identity uses registration.
        named.extra_keys_present = true;
        auto other_named = make_event(other);
        // The same numeric ID can name a different adapter on another engine.
        other_named.lora_id = 7;
        ASSERT_TRUE(DispatchVllm(handler, service, {named}, 0).empty());
        ASSERT_TRUE(
            DispatchVllm(other_handler, other, {other_named}, 0).empty());
        ASSERT_TRUE(
            DispatchVllm(base_handler, base, {make_event(base)}, 0).empty());
        auto matched = [&](const ServiceConfig& registered) {
            return manager.GetIndexer()
                ->Query(ContextFor(registered), tokens)
                .at(registered.instance_id)
                .device;
        };
        EXPECT_EQ(matched(service), 8);
        EXPECT_EQ(matched(other), 8);
        EXPECT_EQ(matched(base), 8);

        // A named adapter event must not populate a base-model registration.
        ASSERT_TRUE(
            DispatchVllm(base_handler, base, {VllmClearedEvent{}}, 0).empty());
        ASSERT_TRUE(DispatchVllm(base_handler, base, {named}, 0).empty());
        EXPECT_EQ(matched(base), 0);
        ASSERT_TRUE(
            DispatchVllm(base_handler, base, {make_event(base)}, 0).empty());
        EXPECT_EQ(matched(base), 8);

        // Repeated announcements and an engine-local ID change do not create
        // another owner for the same name and hash.
        named.lora_id = 19;
        ASSERT_TRUE(DispatchVllm(handler, service, {named, named}, 0).empty());
        VllmRemovedEvent tail{.block_hashes = {prefixes[1].value},
                              .medium = "GPU",
                              .group_idx = 0};
        ASSERT_TRUE(DispatchVllm(handler, service, {tail, tail}, 0).empty());
        EXPECT_EQ(matched(service), 4);
        EXPECT_EQ(matched(other), 8);
        EXPECT_EQ(matched(base), 8);

        // Name-based publishers may omit the deprecated ID entirely.
        named.lora_id = std::nullopt;
        ASSERT_TRUE(DispatchVllm(handler, service, {named}, 0).empty());
        EXPECT_EQ(matched(service), 8);
        ASSERT_TRUE(
            DispatchVllm(handler, service, {VllmClearedEvent{}}, 0).empty());
        EXPECT_EQ(matched(service), 0);
        EXPECT_EQ(matched(other), 8);
        EXPECT_EQ(matched(base), 8);
    }
}

TEST(KVEventHandlerTest, VllmNamedLoraRejectsAmbiguousAndConflictingIdentity) {
    EventManager manager({}, 0);
    auto service = VllmService("adapter-engine", "default", 0, 4);
    service.lora_name = "adapter-a";
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(service), service.hash_profile, tokens);
    ASSERT_EQ(prefixes.size(), 1u);
    const auto prefix = prefixes.front();
    auto valid = VllmStored(prefix.value, 4);
    valid.lora_id = 7;
    valid.lora_name = service.lora_name;
    std::vector<VllmStoredEvent> invalid;
    auto candidate = valid;
    candidate.lora_name = std::nullopt;
    invalid.push_back(candidate);
    candidate.lora_name = "";
    invalid.push_back(candidate);
    candidate.lora_name = "adapter-b";
    invalid.push_back(candidate);
    candidate = valid;
    candidate.lora_id = 0;
    invalid.push_back(candidate);
    candidate.lora_id = -1;
    invalid.push_back(candidate);
    for (const auto& event : invalid) {
        ASSERT_TRUE(DispatchVllm(handler, service, {event}, 0).empty());
        const auto view = manager.GetIndexer()->GetGlobalView();
        ASSERT_EQ(view.contexts.size(), 1u);
        EXPECT_EQ(view.contexts[0].prefix_count, 0u);
    }
    // An event-local rejection must not prevent a valid sibling from indexing.
    ASSERT_TRUE(
        DispatchVllm(handler, service, {invalid.front(), valid}, 0).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), tokens)
                  .at(service.instance_id)
                  .device,
              4);
}

TEST(KVEventHandlerTest, VllmFullPrefixSpecsSupportStoreRemoveAndClear) {
    const std::vector<std::optional<std::string>> kinds{
        std::nullopt, "full_attention", "mla_attention", "sink_full_attention"};
    for (const auto& kind : kinds) {
        SCOPED_TRACE(kind.value_or("omitted"));
        EventManager manager({}, 0);
        const auto service = VllmService("engine", "default", 0, 4);
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register(RegistrationFor(service))
                        .error.empty());
        KVEventHandler handler(&manager, service);
        const auto tokens = Sequence(1, 8);
        const auto prefixes =
            ProjectedFor(ContextFor(service), service.hash_profile, tokens);
        ASSERT_EQ(prefixes.size(), 2u);
        auto event = VllmStored(prefixes[0].value, 4);
        event.block_hashes = {prefixes[0].value, prefixes[1].value};
        event.token_ids = tokens;
        event.kv_cache_spec_kind = kind;
        ASSERT_TRUE(DispatchVllm(handler, service, {event, event}, 0).empty());
        auto matched = [&] {
            return manager.GetIndexer()
                ->Query(ContextFor(service), tokens)
                .at(service.instance_id)
                .device;
        };
        EXPECT_EQ(matched(), 8);
        VllmRemovedEvent first{.block_hashes = {prefixes[0].value},
                               .medium = "GPU",
                               .group_idx = 0};
        ASSERT_TRUE(DispatchVllm(handler, service, {first}, 0).empty());
        EXPECT_EQ(matched(), 0);
        auto view = manager.GetIndexer()->GetGlobalView();
        ASSERT_EQ(view.contexts.size(), 1u);
        EXPECT_EQ(view.contexts[0].prefix_count, 1u);
        ASSERT_TRUE(DispatchVllm(handler, service, {event}, 0).empty());
        EXPECT_EQ(matched(), 8);
        ASSERT_TRUE(
            DispatchVllm(handler, service, {VllmClearedEvent{}}, 0).empty());
        EXPECT_EQ(matched(), 0);
        view = manager.GetIndexer()->GetGlobalView();
        ASSERT_EQ(view.contexts.size(), 1u);
        EXPECT_EQ(view.contexts[0].prefix_count, 0u);
    }
}

TEST(KVEventHandlerTest, VllmFullPrefixSpecsKeepLayoutAndWindowGuards) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(service), service.hash_profile, tokens);
    ASSERT_EQ(prefixes.size(), 1u);
    const auto prefix = prefixes.front();
    auto valid = VllmStored(prefix.value, 4);
    valid.kv_cache_spec_kind = "mla_attention";
    std::vector<VllmStoredEvent> invalid;
    for (const auto* kind : {"sliding_window", "sliding_window_mla", "mamba",
                             "chunked_local_attention", "cross_attention",
                             "encoder_only_attention", "unknown"}) {
        auto event = valid;
        event.kv_cache_spec_kind = kind;
        invalid.push_back(event);
    }
    for (const auto& kind : std::vector<std::optional<std::string>>{
             std::nullopt, "full_attention", "mla_attention",
             "sink_full_attention"}) {
        auto event = valid;
        event.kv_cache_spec_kind = kind;
        event.kv_cache_spec_sliding_window = 128;
        invalid.push_back(event);
    }
    auto candidate = valid;
    candidate.group_idx = 1;
    invalid.push_back(candidate);
    candidate.group_idx = -1;
    invalid.push_back(candidate);
    candidate = valid;
    candidate.block_size = 2;
    invalid.push_back(candidate);
    candidate.block_size = 8;
    invalid.push_back(candidate);
    for (const auto& event : invalid) {
        ASSERT_TRUE(DispatchVllm(handler, service, {event}, 0).empty());
        const auto view = manager.GetIndexer()->GetGlobalView();
        ASSERT_EQ(view.contexts.size(), 1u);
        EXPECT_EQ(view.contexts[0].prefix_count, 0u);
    }
    ASSERT_TRUE(
        DispatchVllm(handler, service, {invalid.front(), valid}, 0).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), tokens)
                  .at(service.instance_id)
                  .device,
              4);
}

TEST(KVEventHandlerTest, VllmBinaryHashUsesFinalEightBytesWithoutRehashing) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(service), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 1u);

    std::vector<uint8_t> full_hash(32, 0x55);
    for (int shift = 56, index = 24; shift >= 0; shift -= 8, ++index) {
        full_hash[index] = static_cast<uint8_t>(prefixes[0].value >> shift);
    }
    auto stored = VllmStored(prefixes[0].value, 4);
    stored.block_hashes = {full_hash};
    stored.token_ids = std::vector<int32_t>{-1, -2, -3, -4};
    auto short_hash = VllmStored(prefixes[0].value, 4);
    short_hash.block_hashes = {std::vector<uint8_t>(7, 0xff)};
    EXPECT_TRUE(DispatchVllm(handler, service,
                             {std::move(short_hash), std::move(stored)}, 0)
                    .empty());
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().contexts[0].prefix_count,
              1u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), tokens)
                  .at("engine")
                  .device,
              4);
}

TEST(KVEventHandlerTest, VllmLookaheadHashesMatchQueries) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const Json::Value fixture =
        mooncake::conductor::test::LoadJsonFixture("hash_golden_vectors.json");
    const Json::Value& golden = fixture["lookahead_cases"][0];
    auto stored = VllmStored(mooncake::conductor::test::ParseU64(
                                 golden["expected"][0]["projected_decimal"]),
                             4);
    stored.hash_lookahead_tokens = golden["lookahead_tokens"].asUInt64();
    ASSERT_EQ(DispatchVllm(handler, service, {std::move(stored)}, 0), "");
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(service), Sequence(1, 5))
                  .at("engine")
                  .device,
              4);
}

TEST(KVEventHandlerTest, VllmCpuAndGpuAreIndexedWhileDiskIsIgnored) {
    EventManager manager({}, 0);
    const auto service = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(service)).error.empty());
    KVEventHandler handler(&manager, service);
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(service), TestProfile(), tokens);

    const std::array<std::string, 2> ignored_media = {"DISK", "disk"};
    std::vector<VllmEvent> events{VllmStored(prefixes[0].value, 4, "CPU"),
                                  VllmStored(prefixes[0].value, 4, "cpu"),
                                  VllmStored(prefixes[0].value, 4, "GPU")};
    for (const auto& medium : ignored_media) {
        events.emplace_back(VllmStored(prefixes[0].value, 4, medium));
    }

    InfoSink info;
    WarningSink warnings;
    EXPECT_TRUE(DispatchVllm(handler, service, std::move(events), 0).empty());
    auto result =
        manager.GetIndexer()->Query(ContextFor(service), tokens).at("engine");
    EXPECT_EQ(result.device, 4);
    EXPECT_EQ(result.cpu_local, 4);
    EXPECT_EQ(result.cpu_share, 4);
    EXPECT_EQ(result.disk, 4);

    const auto snapshot =
        PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& presence =
        snapshot.contexts.at(ContextFor(service)).blocks.at(prefixes[0]);
    EXPECT_FALSE(presence.device_owners.empty());
    EXPECT_EQ(presence.cpu_local_owners.size(), 1u);
    EXPECT_TRUE(presence.cpu_share_owners.empty());
    EXPECT_TRUE(presence.disk_owners.empty());

    std::vector<VllmEvent> removals{
        VllmRemovedEvent{.block_hashes = {prefixes[0].value},
                         .medium = "CPU",
                         .group_idx = 0},
        VllmRemovedEvent{.block_hashes = {prefixes[0].value},
                         .medium = "cpu",
                         .group_idx = 0}};
    for (const auto& medium : ignored_media) {
        removals.emplace_back(
            VllmRemovedEvent{.block_hashes = {prefixes[0].value},
                             .medium = medium,
                             .group_idx = 0});
    }
    EXPECT_TRUE(DispatchVllm(handler, service, std::move(removals), 0).empty());
    result =
        manager.GetIndexer()->Query(ContextFor(service), tokens).at("engine");
    EXPECT_EQ(result.device, 4);
    EXPECT_EQ(result.cpu_local, 4);
    EXPECT_TRUE(PrefixCacheTableTestPeer::Presence(
                    *manager.GetIndexer(), ContextFor(service), prefixes[0])
                    ->cpu_local_owners.empty());
    if (VLOG_IS_ON(1)) {
        EXPECT_TRUE(info.Contains("endpoint=" + service.endpoint));
        EXPECT_TRUE(info.Contains("publisher_kind=vLLM"));
        EXPECT_TRUE(info.Contains("instance=engine"));
        EXPECT_TRUE(info.Contains("dp_rank=0"));
        for (const auto& medium : ignored_media) {
            EXPECT_TRUE(
                info.Contains("event_type=BlockStored medium=" + medium));
            EXPECT_TRUE(
                info.Contains("event_type=BlockRemoved medium=" + medium));
        }
        EXPECT_TRUE(info.Contains("hash_count=1"));
    }
    for (const auto& medium : ignored_media) {
        EXPECT_FALSE(
            warnings.Contains("event_type=BlockStored medium=" + medium));
        EXPECT_FALSE(
            warnings.Contains("event_type=BlockRemoved medium=" + medium));
    }
}

TEST(KVEventHandlerTest, VllmCpuLocalYieldsToMooncakeAndClearPreservesShared) {
    EventManager manager({}, 0);
    const auto engine_a = VllmService("engine-a", "default", 0, 4);
    const auto engine_b = VllmService("engine-b", "default", 0, 4);
    for (const auto& service : {engine_a, engine_b}) {
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register(RegistrationFor(service))
                        .error.empty());
    }
    KVEventHandler handler_a(&manager, engine_a);
    KVEventHandler handler_b(&manager, engine_b);
    const auto pool = MooncakeService(engine_a);
    KVEventHandler pool_handler(&manager, pool);
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine_a), TestProfile(), tokens).front();
    const auto local = VllmStored(prefix.value, 4, "CPU");
    const auto shared = MooncakeStored(engine_a, prefix.value, "shared-object");

    ASSERT_TRUE(DispatchVllm(handler_a, engine_a,
                             {local, VllmStored(prefix.value, 4)}, 0)
                    .empty());
    ASSERT_TRUE(DispatchVllm(handler_b, engine_b, {local}, 0).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_a), tokens)
                  .at("engine-b")
                  .cpu_local,
              4);
    ASSERT_TRUE(DispatchMooncake(pool_handler, pool, {shared}).empty());
    auto presence = PrefixCacheTableTestPeer::Presence(
        *manager.GetIndexer(), ContextFor(engine_a), prefix);
    ASSERT_TRUE(presence.has_value());
    EXPECT_TRUE(presence->cpu_local_owners.empty());
    EXPECT_EQ(presence->device_owners.size(), 1u);
    EXPECT_EQ(presence->cpu_share_owners.size(), 1u);

    ASSERT_TRUE(DispatchVllm(handler_b, engine_b, {local}, 0).empty());
    ASSERT_TRUE(
        DispatchVllm(handler_a, engine_a, {VllmClearedEvent{}}, 0).empty());
    auto hits = manager.GetIndexer()->Query(ContextFor(engine_a), tokens);
    EXPECT_EQ(hits.at("engine-a").device, 0);
    EXPECT_EQ(hits.at("engine-a").cpu_local, 0);
    EXPECT_EQ(hits.at("engine-b").cpu_local, 0);
    EXPECT_EQ(hits.at("engine-b").cpu_share, 4);

    ASSERT_TRUE(DispatchMooncake(pool_handler, pool, {MooncakeRemoved(shared)})
                    .empty());
    hits = manager.GetIndexer()->Query(ContextFor(engine_a), tokens);
    EXPECT_EQ(hits.at("engine-b").cpu_local, 0);
    EXPECT_EQ(hits.at("engine-b").cpu_share, 0);
    ASSERT_TRUE(DispatchVllm(handler_b, engine_b, {local}, 0).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_a), tokens)
                  .at("engine-b")
                  .cpu_local,
              4);
    handler_b.OnSourceStale("test", MetadataFor(engine_b), "source stale");
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_a), tokens)
                  .at("engine-b")
                  .cpu_local,
              0);
}

TEST(KVEventHandlerTest, VllmClearPreservesOtherEngineAndSharedOwners) {
    EventManager manager({}, 0);
    const auto engine_a = VllmService("engine-a", "default", 0, 4);
    const auto engine_b = VllmService("engine-b", "default", 0, 4);
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(RegistrationFor(engine_a))
                    .error.empty());
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(RegistrationFor(engine_b))
                    .error.empty());
    KVEventHandler handler_a(&manager, engine_a);
    KVEventHandler handler_b(&manager, engine_b);
    auto pool = MooncakeService(engine_a);
    KVEventHandler pool_handler(&manager, pool);
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine_a), TestProfile(), tokens).front();

    EXPECT_TRUE(
        DispatchVllm(handler_a, engine_a, {VllmStored(prefix.value, 4)}, 0)
            .empty());
    EXPECT_TRUE(
        DispatchVllm(handler_b, engine_b, {VllmStored(prefix.value, 4)}, 0)
            .empty());
    EXPECT_TRUE(DispatchMooncake(
                    pool_handler, pool,
                    {MooncakeStored(engine_a, prefix.value, "shared-object")})
                    .empty());
    EXPECT_TRUE(DispatchVllm(handler_a, engine_a,
                             {mooncake::conductor::zmq::VllmClearedEvent{}}, 0)
                    .empty());

    const auto results =
        manager.GetIndexer()->Query(ContextFor(engine_a), tokens);
    ASSERT_EQ(results.size(), 2u);
    EXPECT_EQ(results.at("engine-a").device, 0);
    EXPECT_EQ(results.at("engine-a").cpu_share, 4);
    EXPECT_EQ(results.at("engine-a").disk, 4);
    EXPECT_EQ(results.at("engine-b").device, 4);
    EXPECT_EQ(results.at("engine-b").cpu_share, 4);
    EXPECT_EQ(results.at("engine-b").disk, 4);
    EXPECT_FALSE(results.contains(pool.instance_id));

    const auto snapshot =
        PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& presence =
        snapshot.contexts.at(ContextFor(engine_a)).blocks.at(prefix);
    ASSERT_EQ(presence.device_owners.size(), 1u);
    EXPECT_EQ(presence.device_owners.begin()->instance_id, "engine-b");
    EXPECT_FALSE(presence.cpu_share_owners.empty());
    EXPECT_TRUE(presence.disk_owners.empty());
}

TEST(KVEventHandlerTest, MooncakeAscendRawKeyTracksSharedPrefix) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto pool = MooncakeService(engine);
    KVEventHandler handler(&manager, pool);
    const auto context = ContextFor(engine);
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(context, engine.hash_profile, tokens).at(0);
    auto stored =
        MooncakeStored(engine, prefix.value,
                       engine.model_name +
                           "@dcp:0@head_or_tp_rank:0@pp_rank:0@group:0@"
                           "cache_role:kv@cache_family:default@" +
                           ConnectorHashFor(prefix.value));
    // The Store master forwards only the raw object key for block identity.
    stored.object.group_id.reset();
    stored.object.connector_block_hash.reset();
    stored.object.seq_hashes.clear();
    ASSERT_TRUE(DispatchMooncake(handler, pool, {stored}).empty());
    const auto hit = manager.GetIndexer()->Query(context, tokens).at("engine");
    EXPECT_EQ(hit.device, 0);
    EXPECT_EQ(hit.cpu_share, 4);
    ASSERT_TRUE(
        DispatchMooncake(handler, pool, {MooncakeRemoved(stored)}).empty());
    EXPECT_EQ(
        manager.GetIndexer()->Query(context, tokens).at("engine").cpu_share, 0);
}

TEST(KVEventHandlerTest, MooncakeExactBindingsSurviveLow64Collision) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefixes =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens);
    auto pool = MooncakeService(engine);
    KVEventHandler handler(&manager, pool);

    auto first = MooncakeStored(engine, prefixes[0].value, "object-a");
    first.fields.additional_salt = "diagnostic-only";
    auto second = MooncakeStored(engine, prefixes[0].value, "object-b");
    second.object.connector_block_hash =
        ConnectorHashFor(prefixes[0].value, 'a');
    EXPECT_TRUE(
        DispatchMooncake(handler, pool, {first, first, second}).empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 2u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);
    auto snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_EQ(snapshot.contexts.at(ContextFor(engine))
                  .blocks.at(prefixes[0])
                  .cpu_share_owners.size(),
              2u);

    EXPECT_TRUE(
        DispatchMooncake(handler, pool, {MooncakeRemoved(first)}).empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 1u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);
    snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_EQ(snapshot.contexts.at(ContextFor(engine))
                  .blocks.at(prefixes[0])
                  .cpu_share_owners.size(),
              1u);
    EXPECT_TRUE(
        DispatchMooncake(handler, pool, {MooncakeRemoved(first)}).empty());

    EXPECT_TRUE(
        DispatchMooncake(handler, pool, {MooncakeRemoved(second)}).empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              0);
    snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_TRUE(snapshot.contexts.at(ContextFor(engine)).blocks.empty());
}

TEST(KVEventHandlerTest, MooncakeMediumMigrationAndTenantClearAreScoped) {
    EventManager manager({}, 0);
    const auto tenant_a = VllmService("engine-a", "tenant-a", 0, 4);
    auto tenant_b = VllmService("engine-b", "tenant-b", 0, 4);
    tenant_b.model_name = tenant_a.model_name;
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(RegistrationFor(tenant_a))
                    .error.empty());
    ASSERT_TRUE(manager.GetIndexer()
                    ->Register(RegistrationFor(tenant_b))
                    .error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix_a =
        ProjectedFor(ContextFor(tenant_a), TestProfile(), tokens).front();
    const auto prefix_b =
        ProjectedFor(ContextFor(tenant_b), TestProfile(), tokens).front();
    auto pool = MooncakeService(tenant_a);
    KVEventHandler handler(&manager, pool);
    KVEventHandler engine_handler(&manager, tenant_a);

    auto cpu_a = MooncakeStored(tenant_a, prefix_a.value, "tenant-a-object");
    auto disk_a = cpu_a;
    disk_a.fields.medium = "DISK";
    auto other_backend = MooncakeStored(
        tenant_a, prefix_a.value, "other-backend-object", "CPU", "backend-b");
    auto cpu_b = MooncakeStored(tenant_b, prefix_b.value, "tenant-b-object");
    EXPECT_TRUE(DispatchVllm(engine_handler, tenant_a,
                             {VllmStored(prefix_a.value, 4)}, 0)
                    .empty());
    EXPECT_TRUE(DispatchMooncake(handler, pool,
                                 {cpu_a, MooncakeRemoved(cpu_a), disk_a,
                                  other_backend, cpu_b})
                    .empty());
    auto result_a = manager.GetIndexer()
                        ->Query(ContextFor(tenant_a), tokens)
                        .at("engine-a");
    EXPECT_EQ(result_a.device, 4);
    EXPECT_EQ(result_a.cpu_share, 4);
    EXPECT_EQ(result_a.disk, 4);
    auto snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& before_clear =
        snapshot.contexts.at(ContextFor(tenant_a)).blocks.at(prefix_a);
    EXPECT_FALSE(before_clear.device_owners.empty());
    EXPECT_FALSE(before_clear.cpu_share_owners.empty());
    EXPECT_FALSE(before_clear.disk_owners.empty());

    EXPECT_TRUE(
        DispatchMooncake(handler, pool, {MooncakeCleared(tenant_a)}).empty());
    result_a = manager.GetIndexer()
                   ->Query(ContextFor(tenant_a), tokens)
                   .at("engine-a");
    const auto result_b = manager.GetIndexer()
                              ->Query(ContextFor(tenant_b), tokens)
                              .at("engine-b");
    EXPECT_EQ(result_a.device, 4);
    EXPECT_EQ(result_a.cpu_share, 4);
    EXPECT_EQ(result_a.disk, 4);
    EXPECT_EQ(result_b.cpu_share, 4);
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 2u);
    snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& after_clear =
        snapshot.contexts.at(ContextFor(tenant_a)).blocks.at(prefix_a);
    EXPECT_FALSE(after_clear.device_owners.empty());
    EXPECT_FALSE(after_clear.cpu_share_owners.empty());
    EXPECT_TRUE(after_clear.disk_owners.empty());
    EXPECT_FALSE(snapshot.contexts.at(ContextFor(tenant_b))
                     .blocks.at(prefix_b)
                     .cpu_share_owners.empty());
}

// A shared object is re-announced on every batch, so the event stream repeats
// itself.  The prefix index, unlike pool_bindings_, drops the oldest entries
// when a context exceeds its block limit; re-announcing an object whose index
// entry was evicted has to write it back.
TEST(KVEventHandlerTest, SglangMooncakeRepeatRestoresCapacityEvictedPrefix) {
    for (const auto* medium : {"CPU", "DISK"}) {
        SCOPED_TRACE(medium);
        EventManager manager({}, 0);
        ASSERT_TRUE(PrefixCacheTableTestPeer::SetBlockLimitBeforeRegistration(
            *manager.GetIndexer(), 4));
        auto service = VllmService("sglang-engine", "default", 0, 4);
        service.publisher_kind = PublisherKind::kSglang;
        ASSERT_TRUE(ResolveHashProfile({.strategy = "sglang",
                                        .algorithm = "sha256_raw",
                                        .python_hash_seed = "",
                                        .index_projection = "first64_be"},
                                       &service.hash_profile)
                        .empty());
        ASSERT_TRUE(manager.GetIndexer()
                        ->Register(RegistrationFor(service))
                        .error.empty());
        const auto engine_instance = service.instance_id;
        service = MooncakeService(service);
        EXPECT_FALSE(PrefixCacheTableTestPeer::SetBlockLimitBeforeRegistration(
            *manager.GetIndexer(), 2));
        KVEventHandler handler(&manager, service);
        std::string error;
        auto strategy = CreateHashStrategy(service.hash_profile, &error);
        ASSERT_NE(strategy, nullptr) << error;
        const auto tokens = Sequence(1, 4);
        std::vector<HashBlock> hashes;
        ASSERT_TRUE(
            strategy
                ->Compute(ContextFor(service), tokens, std::nullopt, &hashes)
                .empty());
        ASSERT_EQ(hashes.size(), 1u);
        const auto prefix = hashes[0].projected;
        const auto hash =
            mooncake::conductor::prefixindex::DigestToHex(hashes[0].digest);
        auto stored =
            MooncakeStored(service, prefix.value, hash + "_0_k", medium);
        stored.object.connector_block_hash.reset();
        ASSERT_TRUE(DispatchMooncake(handler, service, {stored}).empty());
        for (int i = 1; i <= 4; ++i) {
            std::vector<HashBlock> other_hashes;
            ASSERT_TRUE(strategy
                            ->Compute(ContextFor(service), Sequence(10 * i, 4),
                                      std::nullopt, &other_hashes)
                            .empty());
            ASSERT_EQ(other_hashes.size(), 1u);
            auto other =
                MooncakeStored(service, other_hashes[0].projected.value,
                               mooncake::conductor::prefixindex::DigestToHex(
                                   other_hashes[0].digest) +
                                   "_0_k",
                               medium);
            other.object.connector_block_hash.reset();
            ASSERT_TRUE(DispatchMooncake(handler, service, {other}).empty());
        }
        EXPECT_GT(PrefixCacheTableTestPeer::Order(*manager.GetIndexer(),
                                                  ContextFor(service))
                      .evicted_by_capacity,
                  0);
        EXPECT_FALSE(PrefixCacheTableTestPeer::Presence(
                         *manager.GetIndexer(), ContextFor(service), prefix)
                         .has_value());
        EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 5u);

        ASSERT_TRUE(
            DispatchMooncake(handler, service, {stored, stored}).empty());
        const auto presence = PrefixCacheTableTestPeer::Presence(
            *manager.GetIndexer(), ContextFor(service), prefix);
        ASSERT_TRUE(presence.has_value());
        EXPECT_EQ(
            presence->cpu_share_owners.size() + presence->disk_owners.size(),
            1u);
        const auto match = manager.GetIndexer()
                               ->Query(ContextFor(service), tokens)
                               .at(engine_instance);
        EXPECT_EQ(match.disk, 4);
        EXPECT_EQ(match.cpu_share, std::string(medium) == "CPU" ? 4 : 0);
        EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 5u);
        const auto sizes = PrefixCacheTableTestPeer::Order(
            *manager.GetIndexer(), ContextFor(service));
        EXPECT_EQ(sizes.blocks, sizes.write_order);
        EXPECT_EQ(sizes.blocks, sizes.order_pos);

        auto value = stored;
        value.object.object_key = hash + "_0_v";
        ASSERT_TRUE(DispatchMooncake(handler, service, {value, value}).empty());
        EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 5u);
        ASSERT_TRUE(
            DispatchMooncake(handler, service,
                             {MooncakeRemoved(stored), MooncakeRemoved(stored)})
                .empty());
        EXPECT_TRUE(PrefixCacheTableTestPeer::Presence(
                        *manager.GetIndexer(), ContextFor(service), prefix)
                        .has_value());
        ASSERT_TRUE(DispatchMooncake(handler, service, {MooncakeRemoved(value)})
                        .empty());
        EXPECT_FALSE(PrefixCacheTableTestPeer::Presence(
                         *manager.GetIndexer(), ContextFor(service), prefix)
                         .has_value());
        ASSERT_TRUE(DispatchMooncake(handler, service,
                                     {stored, MooncakeCleared(service)})
                        .empty());
        EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
        EXPECT_EQ(manager.GetIndexer()
                      ->Query(ContextFor(service), tokens)
                      .at(engine_instance)
                      .disk,
                  0);
    }
}

TEST(KVEventHandlerTest, MooncakeHashConflictDoesNotBlockValidSibling) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    auto pool = MooncakeService(engine);
    KVEventHandler handler(&manager, pool);
    auto invalid = MooncakeStored(engine, prefix.value, "invalid");
    invalid.object.seq_hashes = {prefix.value + 1};
    auto missing_object = MooncakeStored(engine, prefix.value, "missing");
    missing_object.object.object_key.reset();
    auto wrong_model = MooncakeStored(engine, prefix.value, "wrong-model");
    wrong_model.fields.model_name = "other-model";
    auto wrong_lora = MooncakeStored(engine, prefix.value, "wrong-lora");
    wrong_lora.fields.lora_name = "other-lora";
    auto wrong_block = MooncakeStored(engine, prefix.value, "wrong-block");
    wrong_block.fields.block_size = 8;
    auto valid = MooncakeStored(engine, prefix.value, "valid");

    EXPECT_TRUE(DispatchMooncake(handler, pool,
                                 {invalid, missing_object, wrong_model,
                                  wrong_lora, wrong_block, valid})
                    .empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 1u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);
}

TEST(KVEventHandlerTest, MooncakeMissingBackendCreatesNoOwnerOrBinding) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    auto pool = MooncakeService(engine);
    KVEventHandler handler(&manager, pool);
    auto missing_backend =
        MooncakeStored(engine, prefix.value, "missing-backend");
    missing_backend.fields.backend_id.clear();

    WarningSink warnings;
    EXPECT_TRUE(
        DispatchMooncake(handler, pool, {std::move(missing_backend)}).empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              0);
    EXPECT_TRUE(warnings.Contains("backend_id is required"));
}

TEST(KVEventHandlerTest, UnsupportedGroupsAreEventLocalForBothSources) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    KVEventHandler engine_handler(&manager, engine);
    auto bad_vllm = VllmStored(prefix.value, 4);
    bad_vllm.group_idx = 1;
    EXPECT_TRUE(DispatchVllm(engine_handler, engine,
                             {bad_vllm, VllmStored(prefix.value, 4)}, 0)
                    .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .device,
              4);

    auto pool = MooncakeService(engine);
    KVEventHandler pool_handler(&manager, pool);
    auto bad_mooncake =
        MooncakeStored(engine, prefix.value, "bad-group-object");
    bad_mooncake.object.group_id = "1";
    auto valid_mooncake =
        MooncakeStored(engine, prefix.value, "valid-group-object");
    EXPECT_TRUE(
        DispatchMooncake(pool_handler, pool, {bad_mooncake, valid_mooncake})
            .empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(pool_handler), 1u);
}

TEST(KVEventHandlerTest, MooncakeUnsupportedMediaAreWarningsAndNoOps) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    auto pool = MooncakeService(engine);
    KVEventHandler handler(&manager, pool);
    WarningSink warnings;

    EXPECT_TRUE(DispatchMooncake(
                    handler, pool,
                    {MooncakeStored(engine, prefix.value, "gpu", "GPU"),
                     MooncakeStored(engine, prefix.value, "empty", ""),
                     MooncakeStored(engine, prefix.value, "unknown", "tape"),
                     MooncakeStored(engine, prefix.value, "cpu", "cpu")})
                    .empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 1u);
    const auto result =
        manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(result.device, 0);
    EXPECT_EQ(result.cpu_share, 4);
    EXPECT_EQ(result.disk, 4);
    const auto snapshot =
        PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& presence =
        snapshot.contexts.at(ContextFor(engine)).blocks.at(prefix);
    EXPECT_TRUE(presence.device_owners.empty());
    EXPECT_FALSE(presence.cpu_share_owners.empty());
    EXPECT_TRUE(presence.disk_owners.empty());
    EXPECT_TRUE(warnings.Contains("event_type=stored"));
    EXPECT_TRUE(warnings.Contains("publisher_kind=Mooncake"));
    EXPECT_TRUE(warnings.Contains("event_dp=9"));
    EXPECT_TRUE(warnings.Contains("medium=GPU"));
    EXPECT_TRUE(warnings.Contains("medium=tape"));
}

TEST(KVEventHandlerTest, MooncakeDiskOnlyHitUsesDiskBoundary) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    auto pool = MooncakeService(engine);
    KVEventHandler handler(&manager, pool);

    EXPECT_TRUE(
        DispatchMooncake(handler, pool,
                         {MooncakeStored(engine, prefix.value, "disk", "DISK")})
            .empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 1u);
    const auto result =
        manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(result.device, 0);
    EXPECT_EQ(result.cpu_share, 0);
    EXPECT_EQ(result.disk, 4);
    EXPECT_EQ(result.longest_match_tokens, 4);
    ASSERT_TRUE(result.rank_matches.contains(0));
    EXPECT_EQ(result.rank_matches.at(0).device, 0);
    EXPECT_EQ(result.rank_matches.at(0).cpu_share, 0);
    EXPECT_EQ(result.rank_matches.at(0).disk, 4);

    const auto snapshot =
        PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& presence =
        snapshot.contexts.at(ContextFor(engine)).blocks.at(prefix);
    EXPECT_TRUE(presence.device_owners.empty());
    EXPECT_TRUE(presence.cpu_share_owners.empty());
    EXPECT_FALSE(presence.disk_owners.empty());
}

std::string DispatchMemcache(KVEventHandler& handler,
                             const ServiceConfig& service,
                             std::vector<MemcacheEvent> events,
                             std::string topic = "kv@test-model") {
    MemcacheEventBatch batch;
    for (auto& event : events) {
        batch.events.push_back({.event = std::move(event), .error = ""});
    }
    return handler.HandleBatch(DecodedBatch(std::move(batch)),
                               MetadataFor(service, std::move(topic)));
}

MemcacheStoredEvent MemcacheStored(const ServiceConfig& engine,
                                   std::string object_key,
                                   std::vector<uint64_t> seq_hashes,
                                   std::string medium = "cpu",
                                   std::string backend = "10.0.0.1") {
    MemcacheStoredEvent event;
    event.fields = {.event_id = 1,
                    .timestamp_milliseconds = 1700000000001LL,
                    .model_name = engine.model_name,
                    .block_size = engine.block_size,
                    .additional_salt = std::nullopt,
                    .lora_name = engine.lora_name.empty()
                                     ? std::optional<std::string>{}
                                     : engine.lora_name,
                    .tenant_id = engine.tenant_id,
                    .backend_id = std::move(backend),
                    .medium = std::move(medium),
                    .data_parallel_rank = std::nullopt};
    event.object.object_keys = {std::move(object_key)};
    event.object.seq_hashes = std::move(seq_hashes);
    return event;
}

MemcacheRemovedEvent MemcacheRemoved(const MemcacheStoredEvent& stored) {
    return {.fields = stored.fields, .object = stored.object};
}

MemcacheClearedEvent MemcacheCleared(
    const ServiceConfig& engine, std::string backend = "10.0.0.1",
    std::optional<std::string> medium = std::nullopt) {
    return {.fields = {.event_id = 10,
                       .timestamp_milliseconds = 1700000000100LL,
                       .model_name = engine.model_name,
                       .block_size = engine.block_size,
                       .additional_salt = std::nullopt,
                       .lora_name = std::nullopt,
                       .tenant_id = engine.tenant_id,
                       .backend_id = std::move(backend),
                       .medium = std::move(medium),
                       .data_parallel_rank = std::nullopt}};
}

TEST(KVEventHandlerTest, MemcacheCrossNodeMultiReplicaAndSameNodeRefcount) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 12);
    const auto prefixes =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 3u);

    const auto pool = MemcacheService(engine);
    KVEventHandler handler(&manager, pool);

    // Block 0: whole-block PoolKey (@dcp:0), stored on two distinct nodes.
    const std::string key0 =
        "test-model@dcp:0@head_or_tp_rank:0@pp_rank:0@group:0@cache_role:kv@"
        "cache_family:default@" +
        ConnectorHashFor(prefixes[0].value);
    // Block 1: LayerPoolKey (@layer_id:3), stored twice on the same node.
    const std::string key1 =
        "test-model@dcp:0@head_or_tp_rank:0@group:0@cache_role:kv@"
        "cache_family:default@layer_id:3@" +
        ConnectorHashFor(prefixes[1].value);
    // Block 2: MemCache GVA + CP suffix with empty seq_hashes.
    const std::string key2 =
        "test-model@0@pp1@" + ConnectorHashFor(prefixes[2].value) +
        "@0@layout:memcache-cp-v2:" + std::string(64, 'a') +
        "@pcp_size:2@pcp_rank:0@dcp_size:2@dcp_rank:1";

    const auto b0_n1 =
        MemcacheStored(engine, key0, {prefixes[0].value}, "cpu", "10.0.0.1");
    const auto b0_n2 =
        MemcacheStored(engine, key0, {prefixes[0].value}, "cpu", "10.0.0.2");
    const auto b1_n1 =
        MemcacheStored(engine, key1, {prefixes[1].value}, "cpu", "10.0.0.1");
    const auto b2_n1 = MemcacheStored(engine, key2, {}, "cpu", "10.0.0.1");

    ASSERT_TRUE(
        DispatchMemcache(handler, pool, {b0_n1, b0_n2, b1_n1, b1_n1, b2_n1})
            .empty());
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 3u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              12);

    // Owner backend_id is unified to the MemCache pool identity (instance_id),
    // not individual storage node IPs.
    const auto presence = PrefixCacheTableTestPeer::Presence(
        *manager.GetIndexer(), ContextFor(engine), prefixes[0]);
    ASSERT_TRUE(presence.has_value());
    ASSERT_EQ(presence->cpu_share_owners.size(), 1u);
    EXPECT_EQ(presence->cpu_share_owners.begin()->backend_id, pool.instance_id);

    // Removing node 1's replica of block 0 preserves block 0 via node 2;
    // unmatched extra removals on node 1 or node 3 do not evict node 2.
    auto b0_n3 = b0_n1;
    b0_n3.fields.backend_id = "10.0.0.3";
    ASSERT_TRUE(
        DispatchMemcache(handler, pool,
                         {MemcacheRemoved(b0_n1), MemcacheRemoved(b0_n1),
                          MemcacheRemoved(b0_n3)})
            .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              12);

    // Same-node refcount on block 1: first remove leaves count 1 (still hits).
    ASSERT_TRUE(
        DispatchMemcache(handler, pool, {MemcacheRemoved(b1_n1)}).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              12);

    // Second remove drops block 1 to 0 -> prefix breaks after block 0 (4).
    ASSERT_TRUE(
        DispatchMemcache(handler, pool,
                         {MemcacheRemoved(b1_n1), MemcacheRemoved(b1_n1)})
            .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);

    // Removing node 2's surviving replica of block 0 retracts block 0 too.
    ASSERT_TRUE(
        DispatchMemcache(handler, pool, {MemcacheRemoved(b0_n2)}).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              0);
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 1u);
}

TEST(KVEventHandlerTest, MemcacheClearedHonorsMediumScopeAndUnscopedNode) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 8);
    const auto prefixes =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens);
    ASSERT_EQ(prefixes.size(), 2u);

    const auto pool = MemcacheService(engine);
    KVEventHandler handler(&manager, pool);

    const std::string key0 =
        "test-model@" + ConnectorHashFor(prefixes[0].value) + "@0";
    const std::string key1 =
        "test-model@" + ConnectorHashFor(prefixes[1].value) + "@0";

    // 10.0.0.1 holds key0 on cpu and key1 on disk; 10.0.0.2 holds key0 on cpu
    // and key1 on cpu.
    ASSERT_TRUE(
        DispatchMemcache(handler, pool,
                         {MemcacheStored(engine, key0, {prefixes[0].value},
                                         "cpu", "10.0.0.1"),
                          MemcacheStored(engine, key1, {prefixes[1].value},
                                         "disk", "10.0.0.1"),
                          MemcacheStored(engine, key0, {prefixes[0].value},
                                         "cpu", "10.0.0.2"),
                          MemcacheStored(engine, key1, {prefixes[1].value},
                                         "cpu", "10.0.0.2")})
            .empty());

    // Scoped CLEARED(10.0.0.1, disk): removes 10.0.0.1's disk hold on key1,
    // preserving cpu holds on both 10.0.0.1 and 10.0.0.2.
    ASSERT_TRUE(DispatchMemcache(handler, pool,
                                 {MemcacheCleared(engine, "10.0.0.1", "disk")})
                    .empty());
    auto hit =
        manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(hit.cpu_share, 8);
    EXPECT_EQ(hit.disk, 8);
    const auto p1 = PrefixCacheTableTestPeer::Presence(
        *manager.GetIndexer(), ContextFor(engine), prefixes[1]);
    ASSERT_TRUE(p1.has_value());
    EXPECT_TRUE(p1->disk_owners.empty());
    EXPECT_FALSE(p1->cpu_share_owners.empty());

    // Unscoped CLEARED(10.0.0.1, nil): removes 10.0.0.1's remaining cpu hold on
    // key0, but 10.0.0.2 still holds key0 and key1 on cpu.
    ASSERT_TRUE(
        DispatchMemcache(handler, pool,
                         {MemcacheCleared(engine, "10.0.0.1", std::nullopt)})
            .empty());
    hit = manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(hit.cpu_share, 8);

    // Unscoped CLEARED(10.0.0.2, nil): retracts remaining holds.
    ASSERT_TRUE(
        DispatchMemcache(handler, pool,
                         {MemcacheCleared(engine, "10.0.0.2", std::nullopt)})
            .empty());
    hit = manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(hit.cpu_share, 0);
    EXPECT_EQ(hit.disk, 0);
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
}

TEST(KVEventHandlerTest,
     MemcacheIgnoresXpuPartialHandlesEmptyBackendAndOnSourceReset) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    ASSERT_TRUE(
        manager.GetIndexer()->Register(RegistrationFor(engine)).error.empty());
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    const auto pool = MemcacheService(engine);
    KVEventHandler handler(&manager, pool);

    const std::string key =
        "test-model@" + ConnectorHashFor(prefix.value) + "@0";

    // xpu (any case) and @partial@ keys produce zero mutations and zero
    // warnings.
    {
        WarningSink warnings;
        const auto xpu_store =
            MemcacheStored(engine, key, {prefix.value}, "xpu", "10.0.0.1");
        const auto xpu_upper =
            MemcacheStored(engine, key, {prefix.value}, "XPU", "10.0.0.1");
        const auto partial_store = MemcacheStored(
            engine, "test-model@partial@req1@0@4@128@0", {}, "cpu", "10.0.0.1");
        ASSERT_TRUE(
            DispatchMemcache(handler, pool,
                             {xpu_store, xpu_upper, MemcacheRemoved(xpu_store),
                              MemcacheCleared(engine, "10.0.0.1", "xpu"),
                              partial_store, MemcacheRemoved(partial_store)})
                .empty());
        EXPECT_FALSE(warnings.Contains("Rejected"));
        EXPECT_FALSE(warnings.Contains("Ignoring MemCache unsupported-medium"));
    }
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
    auto hit =
        manager.GetIndexer()->Query(ContextFor(engine), tokens).at("engine");
    EXPECT_EQ(hit.device, 0);
    EXPECT_EQ(hit.cpu_local, 0);
    EXPECT_EQ(hit.cpu_share, 0);
    EXPECT_EQ(hit.disk, 0);

    // Empty backend_id maps to a deterministic fallback bucket and supports
    // store + remove cleanly.
    const auto empty_backend_store =
        MemcacheStored(engine, key, {prefix.value}, "cpu", "");
    ASSERT_TRUE(DispatchMemcache(handler, pool, {empty_backend_store}).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);
    ASSERT_TRUE(
        DispatchMemcache(handler, pool, {MemcacheRemoved(empty_backend_store)})
            .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              0);

    // Re-store, then trigger OnSourceReset: retracts indexed state while
    // keeping handler available for subsequent batches.
    ASSERT_TRUE(DispatchMemcache(handler, pool, {empty_backend_store}).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);
    handler.OnSourceReset("memcache-pool|default|0", MetadataFor(pool),
                          "failover reset");
    EXPECT_TRUE(KVEventHandlerTestPeer::IsAvailable(handler));
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              0);

    // Subsequent batches after reset ingest normally.
    ASSERT_TRUE(DispatchMemcache(handler, pool, {empty_backend_store}).empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              4);

    // InvalidateEndpoint retracts all state and marks handler unavailable.
    ASSERT_TRUE(handler.InvalidateEndpoint().empty());
    EXPECT_FALSE(KVEventHandlerTestPeer::IsAvailable(handler));
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(handler), 0u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at("engine")
                  .cpu_share,
              0);
}

TEST(RegistrationLifecycle, MooncakeUnregisterCleansEndpointBindings) {
    EventManager manager({}, 0);
    const auto engine_a = VllmService("engine-a", "default", 0, 4);
    auto engine_b = VllmService("engine-b", "tenant-b", 0, 4);
    engine_b.model_name = engine_a.model_name;
    auto pool = MooncakeService(engine_a);
    auto other_pool = pool;
    other_pool.instance_id = "shared-pool-2";
    other_pool.endpoint = "tcp://127.0.0.1:61001";
    other_pool.replay_endpoint.clear();
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine_a).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine_b).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, other_pool).first);
    auto handler = EventManagerTestPeer::HandlerFor(
        manager,
        MakeServiceKey(pool.instance_id, pool.tenant_id, pool.dp_rank));
    auto other_handler = EventManagerTestPeer::HandlerFor(
        manager, MakeServiceKey(other_pool.instance_id, other_pool.tenant_id,
                                other_pool.dp_rank));
    ASSERT_NE(handler, nullptr);
    ASSERT_NE(other_handler, nullptr);
    const auto tokens = Sequence(1, 4);
    const auto prefix_a =
        ProjectedFor(ContextFor(engine_a), TestProfile(), tokens).front();
    const auto prefix_b =
        ProjectedFor(ContextFor(engine_b), TestProfile(), tokens).front();
    EXPECT_TRUE(
        DispatchMooncake(*handler, pool,
                         {MooncakeStored(engine_a, prefix_a.value, "pool-a"),
                          MooncakeStored(engine_b, prefix_b.value, "pool-b")})
            .empty());
    EXPECT_TRUE(DispatchMooncake(
                    *other_handler, other_pool,
                    {MooncakeStored(engine_a, prefix_a.value, "other-pool")})
                    .empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_a), tokens)
                  .at("engine-a")
                  .cpu_share,
              4);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_b), tokens)
                  .at("engine-b")
                  .cpu_share,
              4);
    auto snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_EQ(snapshot.contexts.at(ContextFor(engine_a))
                  .blocks.at(prefix_a)
                  .cpu_share_owners.size(),
              2u);
    EXPECT_EQ(snapshot.contexts.at(ContextFor(engine_b))
                  .blocks.at(prefix_b)
                  .cpu_share_owners.size(),
              1u);

    const auto removed = EventManagerTestPeer::Unsubscribe(
        manager, pool.instance_id, pool.tenant_id, pool.dp_rank);
    ASSERT_TRUE(removed.first) << removed.second;
    EXPECT_TRUE(removed.second.empty());
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_a), tokens)
                  .at("engine-a")
                  .cpu_share,
              4);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine_b), tokens)
                  .at("engine-b")
                  .cpu_share,
              0);
    snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_EQ(snapshot.contexts.at(ContextFor(engine_a))
                  .blocks.at(prefix_a)
                  .cpu_share_owners.size(),
              1u);
    EXPECT_TRUE(snapshot.contexts.at(ContextFor(engine_b)).blocks.empty());
    EXPECT_FALSE(DispatchMooncake(
                     *handler, pool,
                     {MooncakeStored(engine_a, prefix_a.value, "late-object")})
                     .empty());
    EXPECT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
}

TEST(RegistrationLifecycle,
     DrainedSharedPublisherDoesNotBlockNewContextProfile) {
    EventManager manager({}, 0);
    const auto engine_a = VllmService("engine-a", "default", 0, 4);
    auto engine_b = VllmService("engine-b", "tenant-b", 0, 4);
    engine_b.model_name = engine_a.model_name;
    const auto pool = MooncakeService(engine_a);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine_a).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine_b).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
    auto pool_handler = EventManagerTestPeer::HandlerFor(
        manager,
        MakeServiceKey(pool.instance_id, pool.tenant_id, pool.dp_rank));
    ASSERT_NE(pool_handler, nullptr);
    const auto tokens = Sequence(1, 4);
    const auto prefix_b =
        ProjectedFor(ContextFor(engine_b), TestProfile(), tokens).front();
    ASSERT_TRUE(
        DispatchMooncake(*pool_handler, pool,
                         {MooncakeStored(engine_b, prefix_b.value, "pool-b")})
            .empty());

    const auto removed_engine = EventManagerTestPeer::Unsubscribe(
        manager, engine_b.instance_id, engine_b.tenant_id, engine_b.dp_rank);
    ASSERT_TRUE(removed_engine.first) << removed_engine.second;
    ASSERT_TRUE(removed_engine.second.empty());
    const auto removed_pool = EventManagerTestPeer::Unsubscribe(
        manager, pool.instance_id, pool.tenant_id, pool.dp_rank);
    ASSERT_TRUE(removed_pool.first) << removed_pool.second;
    ASSERT_TRUE(removed_pool.second.empty());

    auto retry = engine_b;
    retry.hash_profile = TestProfile("1");
    const auto registered = EventManagerTestPeer::Register(manager, retry);
    ASSERT_TRUE(registered.first) << registered.second;
    EXPECT_TRUE(registered.second.empty());
    EXPECT_EQ(manager.GetIndexer()->GetGlobalView().context_count, 2);
}

TEST(RegistrationLifecycle,
     CleanupFailureQuarantinesBindingsAndEndpointUntilRetry) {
    EventManager manager({}, 0);
    const auto engine = VllmService("engine", "default", 0, 4);
    const auto pool = MooncakeService(engine);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, pool).first);

    const std::string pool_key =
        MakeServiceKey(pool.instance_id, pool.tenant_id, pool.dp_rank);
    auto handler = EventManagerTestPeer::HandlerFor(manager, pool_key);
    ASSERT_NE(handler, nullptr);
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine), TestProfile(), tokens).front();
    ASSERT_TRUE(DispatchMooncake(*handler, pool,
                                 {MooncakeStored(engine, prefix.value,
                                                 "quarantined-object")})
                    .empty());
    ASSERT_EQ(KVEventHandlerTestPeer::BindingCount(*handler), 1u);

    ASSERT_TRUE(
        KVEventHandlerTestPeer::SetFirstBindingOwnerSource(*handler, ""));
    const auto failed = EventManagerTestPeer::Unsubscribe(
        manager, pool.instance_id, pool.tenant_id, pool.dp_rank);
    EXPECT_TRUE(failed.first);
    EXPECT_FALSE(failed.second.empty());
    EXPECT_EQ(EventManagerTestPeer::CleanupQuarantinedCount(manager), 1u);
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(*handler), 1u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at(engine.instance_id)
                  .cpu_share,
              4);
    auto snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_FALSE(snapshot.contexts.at(ContextFor(engine))
                     .blocks.at(prefix)
                     .cpu_share_owners.empty());

    const auto exact_retry = EventManagerTestPeer::Register(manager, pool);
    EXPECT_FALSE(exact_retry.first);
    EXPECT_NE(exact_retry.second.find("quarantined"), std::string::npos);
    auto endpoint_conflict = pool;
    endpoint_conflict.instance_id = "replacement-pool";
    const auto conflicting_retry =
        EventManagerTestPeer::Register(manager, endpoint_conflict);
    EXPECT_FALSE(conflicting_retry.first);
    EXPECT_NE(conflicting_retry.second.find("endpoint"), std::string::npos);

    ASSERT_TRUE(KVEventHandlerTestPeer::SetFirstBindingOwnerSource(
        *handler, pool.endpoint));
    const auto retried = EventManagerTestPeer::Unsubscribe(
        manager, pool.instance_id, pool.tenant_id, pool.dp_rank);
    EXPECT_TRUE(retried.first) << retried.second;
    EXPECT_TRUE(retried.second.empty());
    EXPECT_EQ(EventManagerTestPeer::CleanupQuarantinedCount(manager), 0u);
    EXPECT_EQ(KVEventHandlerTestPeer::BindingCount(*handler), 0u);
    EXPECT_EQ(manager.GetIndexer()
                  ->Query(ContextFor(engine), tokens)
                  .at(engine.instance_id)
                  .cpu_share,
              0);
    snapshot = PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    EXPECT_TRUE(snapshot.contexts.at(ContextFor(engine)).blocks.empty());
    EXPECT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
}

TEST(RegistrationLifecycle, VllmUnregisterPreservesOtherAndSharedOwners) {
    EventManager manager({}, 0);
    const auto engine_a = VllmService("engine-a", "default", 0, 4);
    const auto engine_b = VllmService("engine-b", "default", 0, 4);
    auto pool = MooncakeService(engine_a);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine_a).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, engine_b).first);
    ASSERT_TRUE(EventManagerTestPeer::Register(manager, pool).first);
    auto handler_a = EventManagerTestPeer::HandlerFor(
        manager, MakeServiceKey(engine_a.instance_id, engine_a.tenant_id,
                                engine_a.dp_rank));
    auto handler_b = EventManagerTestPeer::HandlerFor(
        manager, MakeServiceKey(engine_b.instance_id, engine_b.tenant_id,
                                engine_b.dp_rank));
    auto pool_handler = EventManagerTestPeer::HandlerFor(
        manager,
        MakeServiceKey(pool.instance_id, pool.tenant_id, pool.dp_rank));
    ASSERT_NE(handler_a, nullptr);
    ASSERT_NE(handler_b, nullptr);
    ASSERT_NE(pool_handler, nullptr);
    const auto tokens = Sequence(1, 4);
    const auto prefix =
        ProjectedFor(ContextFor(engine_a), TestProfile(), tokens).front();
    EXPECT_TRUE(
        DispatchVllm(*handler_a, engine_a, {VllmStored(prefix.value, 4)}, 0)
            .empty());
    EXPECT_TRUE(
        DispatchVllm(*handler_b, engine_b, {VllmStored(prefix.value, 4)}, 0)
            .empty());
    EXPECT_TRUE(DispatchMooncake(
                    *pool_handler, pool,
                    {MooncakeStored(engine_a, prefix.value, "shared-object")})
                    .empty());

    const auto removed = EventManagerTestPeer::Unsubscribe(
        manager, engine_a.instance_id, engine_a.tenant_id, engine_a.dp_rank);
    ASSERT_TRUE(removed.first) << removed.second;
    EXPECT_TRUE(removed.second.empty());
    auto results = manager.GetIndexer()->Query(ContextFor(engine_a), tokens);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_EQ(results.at("engine-b").device, 4);
    EXPECT_EQ(results.at("engine-b").cpu_share, 4);
    const auto snapshot =
        PrefixCacheTableTestPeer::Snapshot(*manager.GetIndexer());
    const auto& presence =
        snapshot.contexts.at(ContextFor(engine_a)).blocks.at(prefix);
    ASSERT_EQ(presence.device_owners.size(), 1u);
    EXPECT_EQ(presence.device_owners.begin()->instance_id, "engine-b");
    EXPECT_FALSE(presence.cpu_share_owners.empty());
    EXPECT_TRUE(presence.disk_owners.empty());
    EXPECT_FALSE(
        DispatchVllm(*handler_a, engine_a, {VllmStored(prefix.value, 4)}, 0)
            .empty());

    EXPECT_TRUE(EventManagerTestPeer::Register(manager, engine_a).first);
    results = manager.GetIndexer()->Query(ContextFor(engine_a), tokens);
    ASSERT_EQ(results.size(), 2u);
    EXPECT_EQ(results.at("engine-a").device, 0);
    EXPECT_EQ(results.at("engine-a").cpu_share, 4);
    EXPECT_EQ(results.at("engine-b").device, 4);
}

class ConfigEnvGuard {
   public:
    ConfigEnvGuard() { unsetenv("CONDUCTOR_CONFIG_PATH"); }
    ~ConfigEnvGuard() { unsetenv("CONDUCTOR_CONFIG_PATH"); }
    void SetPath(const std::string& path) {
        setenv("CONDUCTOR_CONFIG_PATH", path.c_str(), 1);
    }
};

TEST(ParseConfig, MissingFileReturnsEmptyList) {
    ConfigEnvGuard guard;
    for (const char* path : {"/nonexistent/conductor_config.json",
                             "/nonexistent/conductor_config.yaml"}) {
        SCOPED_TRACE(path);
        guard.SetPath(path);
        int port = 13333;
        int rpc_port = 13334;
        const auto services =
            mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
        EXPECT_TRUE(services.empty());
        EXPECT_EQ(port, 13333);
        EXPECT_EQ(rpc_port, 13334);
    }
}

TEST(ParseConfig, LoadsProfilesAndSkipsInvalidEntries) {
    ConfigEnvGuard guard;
    const std::string path = ::testing::TempDir() + "conductor_cfg_test.json";
    {
        std::ofstream out(path);
        out << R"({
          "http_server_port": 14444,
          "kvevent_instance": {
            "inst-vllm": {"endpoint": "tcp://127.0.0.1:5557",
                           "replay_endpoint": "tcp://127.0.0.1:5558",
                           "type": "vLLM", "modelname": "m1",
                           "block_size": 16, "dp_rank": 2,
                           "tenant_id": "", "cache_group": 0,
                           "hash_profile": {
                             "strategy": "vllm_v1",
                             "algorithm": "sha256_cbor",
                             "python_hash_seed": "0",
                             "index_projection": "low64_be"}},
            "inst-moon": {"endpoint": "tcp://127.0.0.1:6557",
                           "engine_http_base_url": "http://127.0.0.1:8000",
                           "type": "Mooncake", "modelname": "m1",
                           "block_size": 16, "dp_rank": 0,
                           "hash_profile": {
                             "strategy": "vllm_v1",
                             "algorithm": "sha256_cbor",
                             "python_hash_seed": "0",
                             "index_projection": "low64_be"}},
            "bad-group": {"endpoint": "tcp://127.0.0.1:7557",
                           "type": "vLLM", "modelname": "m1",
                           "block_size": 16, "dp_rank": 0,
                           "cache_group": 1},
            "bad-tenant": {"endpoint": "tcp://127.0.0.1:7558",
                           "type": "vLLM", "modelname": "m1",
                           "block_size": 16, "dp_rank": 0,
                           "tenant_id": 7},
            "bad-lora": {"endpoint": "tcp://127.0.0.1:7559",
                           "type": "vLLM", "modelname": "m1",
                           "block_size": 16, "dp_rank": 0,
                           "lora_name": null},
            "bad-type": {"endpoint": "tcp://127.0.0.1:8557",
                          "type": "SGLang", "modelname": "m1"}
          }
        })";
    }
    guard.SetPath(path);

    int port = 13333;
    int rpc_port = 0;
    auto services = mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    EXPECT_EQ(port, 14444);
    ASSERT_EQ(services.size(), 2u);
    std::sort(services.begin(), services.end(),
              [](const auto& left, const auto& right) {
                  return left.service.instance_id < right.service.instance_id;
              });
    EXPECT_EQ(services[0].service.instance_id, "inst-moon");
    EXPECT_FALSE(services[0].engine_http_base_url.has_value());
    const auto& engine = services[1];
    EXPECT_EQ(engine.service.instance_id, "inst-vllm");
    EXPECT_EQ(engine.service.tenant_id, "default");
    EXPECT_EQ(engine.service.dp_rank, 2);
    EXPECT_EQ(engine.service.cache_group, std::optional<int64_t>(0));
    EXPECT_EQ(engine.service.hash_profile, TestProfile());
    EXPECT_FALSE(engine.engine_http_base_url.has_value());
    std::remove(path.c_str());
}

TEST(ParseConfig, RejectsLegacyMissingMalformedAndUnknownProfiles) {
    ConfigEnvGuard guard;
    const std::string path =
        ::testing::TempDir() + "conductor_cfg_strict_profile.json";
    {
        std::ofstream out(path);
        out << R"({
          "kvevent_instance": {
            "valid": {
              "endpoint": "tcp://127.0.0.1:5551", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_seed": "00", "index_projection": "low64_be"}},
            "legacy-root": {
              "endpoint": "tcp://127.0.0.1:5552", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_seed": "0", "index_projection": "low64_be",
                "root_digest": "4e1195df020de59e0d65a33a4279f1183e7ae4e5d980e309f8b55adff2e61c3e"}},
            "missing-seed": {
              "endpoint": "tcp://127.0.0.1:5553", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "index_projection": "low64_be"}},
            "malformed-seed": {
              "endpoint": "tcp://127.0.0.1:5554", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_seed": " 0", "index_projection": "low64_be"}},
            "numeric-seed": {
              "endpoint": "tcp://127.0.0.1:5555", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_seed": 0, "index_projection": "low64_be"}},
            "misspelled": {
              "endpoint": "tcp://127.0.0.1:5556", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_sead": "0", "index_projection": "low64_be"}}
          }
        })";
    }
    guard.SetPath(path);

    int port = 13333;
    int rpc_port = 0;
    const auto services =
        mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    ASSERT_EQ(services.size(), 1u);
    const auto& service = services.front().service;
    EXPECT_EQ(service.instance_id, "valid");
    EXPECT_EQ(service.hash_profile, TestProfile("00"));
    EXPECT_NE(service.hash_profile.root_digest, kRootDigest);
    std::remove(path.c_str());
}

TEST(ParseConfig, AcceptsPickleAlgorithmAndRejectsUnsupportedAlgorithms) {
    ConfigEnvGuard guard;
    const std::string path =
        ::testing::TempDir() + "conductor_cfg_pickle_profile.json";
    {
        std::ofstream out(path);
        out << R"({
          "kvevent_instance": {
            "pickle": {
              "endpoint": "tcp://127.0.0.1:5561", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256",
                "python_hash_seed": "0", "index_projection": "low64_be"}},
            "bad-md5": {
              "endpoint": "tcp://127.0.0.1:5562", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "md5",
                "python_hash_seed": "0", "index_projection": "low64_be"}},
            "bad-xxhash": {
              "endpoint": "tcp://127.0.0.1:5563", "type": "vLLM",
              "modelname": "m1", "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "xxhash",
                "python_hash_seed": "0", "index_projection": "low64_be"}}
          }
        })";
    }
    guard.SetPath(path);

    int port = 13333;
    int rpc_port = 0;
    const auto services =
        mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    ASSERT_EQ(services.size(), 1u);
    const auto& service = services.front().service;
    EXPECT_EQ(service.instance_id, "pickle");
    // Static configuration and HTTP registration must resolve identical
    // profiles from identical fields.
    EXPECT_EQ(service.hash_profile, TestProfile("0", "sha256"));
    EXPECT_EQ(service.hash_profile.root_digest, kPickleRootDigest);
    std::remove(path.c_str());
}

TEST(ParseConfig, ExplicitInstanceIdSupportsMultipleStaticRanks) {
    ConfigEnvGuard guard;
    const std::string path =
        ::testing::TempDir() + "conductor_cfg_multi_rank.json";
    {
        std::ofstream out(path);
        out << R"({
          "kvevent_instance": {
            "stream-rank-0": {
              "endpoint": "tcp://127.0.0.1:5557", "type": "vLLM",
              "engine_http_base_url": "http://127.0.0.1:8000",
              "modelname": "m1", "instance_id": "engine-a",
              "block_size": 16, "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_seed": "0",
                "index_projection": "low64_be"}},
            "stream-rank-1": {
              "endpoint": "tcp://127.0.0.1:5558", "type": "vLLM",
              "engine_http_base_url": 8000,
              "modelname": "m1", "instance_id": "engine-a",
              "block_size": 16, "dp_rank": 1,
              "hash_profile": {
                "strategy": "vllm_v1", "algorithm": "sha256_cbor",
                "python_hash_seed": "0",
                "index_projection": "low64_be"}}
          }
        })";
    }
    guard.SetPath(path);

    int port = 13333;
    int rpc_port = 0;
    auto services = mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    ASSERT_EQ(services.size(), 2u);
    std::sort(services.begin(), services.end(),
              [](const auto& left, const auto& right) {
                  return left.service.dp_rank < right.service.dp_rank;
              });
    for (int rank = 0; rank < 2; ++rank) {
        const auto& service = services[rank].service;
        EXPECT_EQ(service.instance_id, "engine-a");
        EXPECT_EQ(service.dp_rank, rank);
        EXPECT_EQ(service.tenant_id, "default");
    }
    EXPECT_EQ(services[0].engine_http_base_url, "http://127.0.0.1:8000");
    // A wrong-typed address is configured but invalid, not an old config.
    EXPECT_EQ(services[1].engine_http_base_url, std::optional<std::string>(""));
    std::remove(path.c_str());
}

TEST(ParseConfig, SglangSeedMayBeOmittedWithoutWeakeningVllm) {
    ConfigEnvGuard guard;
    const auto path = ::testing::TempDir() + "conductor_sglang_seed.json";
    Json::Value config(Json::objectValue);
    for (const auto* recipe : {"sglang", "sglang_bigram", "vllm_v1"}) {
        auto entry = ServiceJson(VllmService(recipe));
        entry["hash_profile"].removeMember("python_hash_seed");
        if (std::string(recipe) != "vllm_v1") {
            entry["type"] = "SGLang";
            entry["hash_profile"]["strategy"] = recipe;
            entry["hash_profile"]["algorithm"] = "sha256_raw";
            entry["hash_profile"]["index_projection"] = "first64_be";
        }
        config["kvevent_instance"][recipe] = entry;
    }
    {
        std::ofstream out(path);
        out << config;
    }
    guard.SetPath(path);
    int port = 0;
    int rpc_port = 0;
    const auto services =
        mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    std::remove(path.c_str());
    ASSERT_EQ(services.size(), 2u);
    for (const auto& entry : services) {
        EXPECT_EQ(entry.service.publisher_kind, PublisherKind::kSglang);
        EXPECT_EQ(entry.service.hash_profile.python_hash_seed, "0");
    }
}

TEST(ParseConfig, ParsesMemcacheAndRejectsIncompatibleStrategy) {
    ConfigEnvGuard guard;
    const auto json_path = ::testing::TempDir() + "conductor_cfg_memcache.json";
    {
        std::ofstream out(json_path);
        out << R"({
          "kvevent_instance": {
            "memcache-valid": {
              "endpoint": "tcp://127.0.0.1:7558",
              "type": "MemCache",
              "engine_http_base_url": "http://127.0.0.1:8000",
              "modelname": "qwen2.5",
              "block_size": 16,
              "dp_rank": 0,
              "hash_profile": {
                "strategy": "vllm_v1",
                "algorithm": "sha256_cbor",
                "python_hash_seed": "0",
                "index_projection": "low64_be"
              }
            },
            "memcache-bad-sglang": {
              "endpoint": "tcp://127.0.0.1:7560",
              "type": "MemCache",
              "modelname": "qwen2.5",
              "block_size": 16,
              "dp_rank": 0,
              "hash_profile": {
                "strategy": "sglang",
                "algorithm": "sha256_raw",
                "index_projection": "first64_be"
              }
            }
          }
        })";
    }
    guard.SetPath(json_path);
    int json_port = 0;
    int json_rpc_port = 0;
    const auto json_services =
        mooncake::conductor::kvevent::ParseConfig(&json_port, &json_rpc_port);
    std::remove(json_path.c_str());
    ASSERT_EQ(json_services.size(), 1u);

    const auto yaml_path = ::testing::TempDir() + "conductor_cfg_memcache.yaml";
    {
        std::ofstream out(yaml_path);
        out << R"(kvevent_instance:
  memcache-valid:
    endpoint: "tcp://127.0.0.1:7558"
    type: MemCache
    engine_http_base_url: "http://127.0.0.1:8000"
    modelname: qwen2.5
    block_size: 16
    dp_rank: 0
    hash_profile:
      strategy: vllm_v1
      algorithm: sha256_cbor
      python_hash_seed: "0"
      index_projection: low64_be
  memcache-bad-sglang:
    endpoint: "tcp://127.0.0.1:7560"
    type: MemCache
    modelname: qwen2.5
    block_size: 16
    dp_rank: 0
    hash_profile:
      strategy: sglang
      algorithm: sha256_raw
      index_projection: first64_be
)";
    }
    guard.SetPath(yaml_path);
    int yaml_port = 0;
    int yaml_rpc_port = 0;
    const auto yaml_services =
        mooncake::conductor::kvevent::ParseConfig(&yaml_port, &yaml_rpc_port);
    std::remove(yaml_path.c_str());
    ASSERT_EQ(yaml_services.size(), 1u);

    EXPECT_EQ(yaml_services[0].service, json_services[0].service);
    EXPECT_FALSE(json_services[0].engine_http_base_url.has_value());
    EXPECT_FALSE(yaml_services[0].engine_http_base_url.has_value());
    EXPECT_EQ(json_services[0].service.publisher_kind,
              PublisherKind::kMemcache);
    EXPECT_EQ(json_services[0].service.instance_id, "memcache-valid");
    EXPECT_EQ(json_services[0].service.dp_rank, 0);
    EXPECT_EQ(json_services[0].service.hash_profile, TestProfile());
}

TEST(ParseConfig, ExampleConfiguresEnginesAndMooncakeStore) {
    ConfigEnvGuard guard;
    guard.SetPath(CONDUCTOR_EXAMPLE_CONFIG_DIR
                  "/conductor_config.example.jsonc");
    int port = 0;
    int rpc_port = 0;
    size_t max_blocks = 0;
    const auto services = mooncake::conductor::kvevent::ParseConfig(
        &port, &rpc_port, &max_blocks);
    ASSERT_EQ(services.size(), 3u);
    const auto& store = services[0];
    const auto& sglang = services[1];
    const auto& vllm = services[2];
    EXPECT_EQ(store.service.publisher_kind, PublisherKind::kMooncake);
    EXPECT_FALSE(store.engine_http_base_url);
    EXPECT_EQ(ContextFor(store.service), ContextFor(vllm.service));
    EXPECT_EQ(store.service.hash_profile, vllm.service.hash_profile);
    EXPECT_EQ(sglang.service.publisher_kind, PublisherKind::kSglang);
    EXPECT_EQ(sglang.engine_http_base_url, "http://127.0.0.1:30000");
    EXPECT_EQ(vllm.service.publisher_kind, PublisherKind::kVllm);
    EXPECT_EQ(vllm.engine_http_base_url, "http://127.0.0.1:8000");

    guard.SetPath(CONDUCTOR_EXAMPLE_CONFIG_DIR
                  "/conductor_config.example.yaml");
    int yaml_port = 0;
    int yaml_rpc_port = 0;
    size_t yaml_max_blocks = 0;
    const auto yaml_services = mooncake::conductor::kvevent::ParseConfig(
        &yaml_port, &yaml_rpc_port, &yaml_max_blocks);
    EXPECT_EQ(yaml_port, port);
    EXPECT_EQ(yaml_rpc_port, rpc_port);
    EXPECT_EQ(yaml_max_blocks, max_blocks);
    ASSERT_EQ(yaml_services.size(), services.size());
    for (size_t i = 0; i < services.size(); ++i) {
        SCOPED_TRACE(services[i].service.instance_id);
        EXPECT_EQ(yaml_services[i].service, services[i].service);
        EXPECT_EQ(yaml_services[i].engine_http_base_url,
                  services[i].engine_http_base_url);
    }
}

TEST(ParseConfig, YmlPreservesQuotedSeedsAndRejectsWrongFieldTypes) {
    ConfigEnvGuard guard;
    const std::string path = ::testing::TempDir() + "conductor_cfg_scalars.yml";
    {
        std::ofstream out(path);
        out << R"(kvevent_instance:
  valid:
    type: vLLM
    endpoint: tcp://127.0.0.1:5551
    modelname: m1
    block_size: 16
    dp_rank: 0
    cache_group: null
    engine_http_base_url: false
    hash_profile: {strategy: vllm_v1, algorithm: sha256_cbor,
                   python_hash_seed: "00", index_projection: low64_be}
  numeric-seed:
    type: vLLM
    endpoint: tcp://127.0.0.1:5552
    modelname: m1
    block_size: 16
    dp_rank: 0
    hash_profile: {strategy: vllm_v1, algorithm: sha256_cbor,
                   python_hash_seed: 00, index_projection: low64_be}
  quoted-block-size:
    type: vLLM
    endpoint: tcp://127.0.0.1:5553
    modelname: m1
    block_size: "16"
    dp_rank: 0
    hash_profile: {strategy: vllm_v1, algorithm: sha256_cbor,
                   python_hash_seed: "0", index_projection: low64_be}
)";
    }
    guard.SetPath(path);
    int port = 13333;
    int rpc_port = 13334;
    const auto services =
        mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    std::remove(path.c_str());
    EXPECT_EQ(port, 0);
    EXPECT_EQ(rpc_port, 13334);
    ASSERT_EQ(services.size(), 1u);
    const auto& engine = services.front();
    EXPECT_EQ(engine.service.instance_id, "valid");
    EXPECT_FALSE(engine.service.cache_group.has_value());
    EXPECT_EQ(engine.service.hash_profile, TestProfile("00"));
    EXPECT_NE(engine.service.hash_profile.root_digest, kRootDigest);
    EXPECT_EQ(engine.engine_http_base_url, std::optional<std::string>(""));
}

TEST(ParseConfig, MissingPortFieldZeroesPort) {
    ConfigEnvGuard guard;
    const std::string path = ::testing::TempDir() + "conductor_cfg_np.json";
    {
        std::ofstream out(path);
        out << R"({"kvevent_instance": {}})";
    }
    guard.SetPath(path);
    int port = 13333;
    int rpc_port = 0;
    mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port);
    EXPECT_EQ(port, 0);
    std::remove(path.c_str());
}

TEST(ParseConfigDeathTest, MalformedJsonExits) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ConfigEnvGuard guard;
    const std::string path = ::testing::TempDir() + "conductor_cfg_bad.json";
    {
        std::ofstream out(path);
        out << "{not json";
    }
    guard.SetPath(path);
    int port = 0;
    int rpc_port = 0;
    EXPECT_EXIT(mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port),
                ::testing::ExitedWithCode(1), "");
    std::remove(path.c_str());
}

TEST(ParseConfigDeathTest, InvalidYamlExits) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ConfigEnvGuard guard;
    const std::string path = ::testing::TempDir() + "conductor_cfg_bad.yaml";
    guard.SetPath(path);
    int port = 0;
    int rpc_port = 0;
    for (const char* yaml : {"kvevent_instance: [", "- not-a-mapping",
                             "kvevent_instance: {}\n---\nkvevent_instance: {}",
                             "rpc_server_port: 0\nrpc_server_port: 13334",
                             "kvevent_instance: &loop {loop: *loop}"}) {
        SCOPED_TRACE(yaml);
        {
            std::ofstream out(path);
            out << yaml;
        }
        EXPECT_EXIT(mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port),
                    ::testing::ExitedWithCode(1),
                    "Failed to parse YAML config");
    }
    std::remove(path.c_str());
}

TEST(ParseConfig, MaxBlocksPerContextKeepsDefaultAndParsesOverrides) {
    ConfigEnvGuard guard;
    const std::string path = ::testing::TempDir() + "conductor_cfg_blocks.json";
    guard.SetPath(path);
    int port = 0;
    int rpc_port = 0;
    size_t max_blocks = 200000;

    {
        std::ofstream out(path);
        out << R"({"kvevent_instance": {}})";
    }
    mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port, &max_blocks);
    EXPECT_EQ(max_blocks, 200000u);

    {
        std::ofstream out(path);
        out << R"({"max_blocks_per_context": 5000, "kvevent_instance": {}})";
    }
    mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port, &max_blocks);
    EXPECT_EQ(max_blocks, 5000u);

    {
        std::ofstream out(path);
        out << R"({"max_blocks_per_context": 0, "kvevent_instance": {}})";
    }
    mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port, &max_blocks);
    EXPECT_EQ(max_blocks, 0u);
    std::remove(path.c_str());
}

TEST(ParseConfigDeathTest, InvalidMaxBlocksPerContextExits) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ConfigEnvGuard guard;
    const std::string path =
        ::testing::TempDir() + "conductor_cfg_blocks_bad.json";
    guard.SetPath(path);
    int port = 0;
    int rpc_port = 0;
    size_t max_blocks = 0;
    for (const char* value : {"-1", "1.5", "\"5000\""}) {
        SCOPED_TRACE(value);
        {
            std::ofstream out(path);
            out << R"({"max_blocks_per_context": )" << value
                << R"(, "kvevent_instance": {}})";
        }
        EXPECT_EXIT(mooncake::conductor::kvevent::ParseConfig(&port, &rpc_port,
                                                              &max_blocks),
                    ::testing::ExitedWithCode(1), "");
    }
    std::remove(path.c_str());
}

// Real upstream msgspec bytes and hashes traverse ZMQ, the handler and HTTP.
// This tests the event-to-query contract without starting an inference engine.
class RealZmqPublisher {
   public:
    RealZmqPublisher() : context_(1), pub_(context_, ZMQ_XPUB) {
        pub_.set(ZMQ_LINGER, 0);
        pub_.set(ZMQ_RCVTIMEO, 5000);
        pub_.bind("tcp://127.0.0.1:*");
    }

    std::string Endpoint() { return pub_.Endpoint(); }

    bool WaitForSubscriber() {
        transport::Message subscription;
        const auto size = pub_.recv(subscription);
        return size && *size > 0 &&
               static_cast<const unsigned char*>(subscription.data())[0] == 1;
    }

    void Publish(const std::string& hex) {
        std::string payload;
        for (size_t index = 0; index < hex.size(); index += 2) {
            payload.push_back(static_cast<char>(
                std::stoul(hex.substr(index, 2), nullptr, 16)));
        }
        uint64_t sequence = ++sequence_;
        unsigned char sequence_bytes[8];
        for (int index = 7; index >= 0; --index) {
            sequence_bytes[index] = static_cast<unsigned char>(sequence & 0xFF);
            sequence >>= 8;
        }
        std::array<std::string_view, 3> frames = {
            transport::Buffer(std::string_view("")),
            transport::Buffer(sequence_bytes, sizeof(sequence_bytes)),
            transport::Buffer(payload),
        };
        transport::SendMultipart(pub_, frames);
    }

   private:
    transport::Context context_;
    transport::Socket pub_;
    uint64_t sequence_ = 0;
};

TEST(SglangIngestToQuery, UpstreamMapsPreserveLocalLifecycle) {
    const auto fixture = mooncake::conductor::test::LoadJsonFixture(
        "sglang_map_event_vectors.json");
    ASSERT_TRUE(fixture.isMember("integration"));
    const auto& data = fixture["integration"];
    const auto& tiers = data["tier_publishes"];
    ASSERT_EQ(tiers.size(), 3u);
    std::vector<int32_t> tokens;
    for (const auto& token : data["token_ids"]) {
        tokens.push_back(token.asInt());
    }

    RealZmqPublisher publisher;
    RealZmqPublisher sibling_publisher;
    EventManager manager({}, 0);
    ASSERT_TRUE(manager.StartHTTPServer());
    const auto port = EventManagerTestPeer::HttpPort(manager);
    auto engine = SglangScopeService("sg-e2e");
    engine.block_size = data["block_size"].asInt64();
    engine.endpoint = publisher.Endpoint();
    engine.replay_endpoint.clear();
    auto sibling = engine;
    sibling.instance_id = "sg-sibling";
    sibling.endpoint = sibling_publisher.Endpoint();
    for (const auto* service : {&engine, &sibling}) {
        ASSERT_EQ(HttpPostMsgpack(port, "/register",
                                  MsgpackDocument(ServiceJson(*service)))
                      .status,
                  200);
    }
    ASSERT_TRUE(publisher.WaitForSubscriber());
    ASSERT_TRUE(sibling_publisher.WaitForSubscriber());

    const auto query = [&](const std::string& instance) {
        const auto response = HttpPostMsgpack(
            port, "/query",
            MsgpackDocument(QueryJson(ContextFor(engine), tokens)));
        EXPECT_EQ(response.status, 200);
        return ParseMsgpackResponse(response)["instances"][instance];
    };
    const auto wait_for = [&](auto predicate) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            if (predicate()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return false;
    };

    for (const auto& tier : tiers) {
        publisher.Publish(tier["payload_hex"].asString());
    }
    const auto& expected = data["expected_cumulative_tokens"];
    ASSERT_TRUE(wait_for(
        [&] { return query(engine.instance_id)["disk"] == expected["disk"]; }));
    const auto before = query(engine.instance_id);
    for (const auto* field : {"device", "cpu_local", "cpu_share", "disk"}) {
        EXPECT_EQ(before[field], expected[field]) << field;
    }
    // Local Host/disk presence must not leak to another registered engine.
    EXPECT_EQ(query(sibling.instance_id)["disk"].asInt64(), 0);
    sibling_publisher.Publish(tiers[0]["payload_hex"].asString());
    ASSERT_TRUE(wait_for([&] {
        return query(sibling.instance_id)["device"].asInt64() ==
               engine.block_size;
    }));

    for (const auto& tier : tiers) {
        publisher.Publish(tier["payload_hex"].asString());
    }
    // Ordered remove is a processing barrier for the repeated stores. Unlike
    // a fixed sleep plus unchanged counts, it proves the stream progressed.
    publisher.Publish(data["remove_first_block_hex"].asString());
    ASSERT_TRUE(wait_for(
        [&] { return query(engine.instance_id)["device"].asInt64() == 0; }));
    const auto removed = query(engine.instance_id);
    for (const auto* field : {"cpu_local", "cpu_share", "disk"}) {
        EXPECT_EQ(removed[field], before[field]) << field;
    }

    publisher.Publish(data["clear_all_hex"].asString());
    ASSERT_TRUE(wait_for(
        [&] { return query(engine.instance_id)["disk"].asInt64() == 0; }));
    const auto cleared = query(engine.instance_id);
    for (const auto* field : {"device", "cpu_local", "cpu_share", "disk"}) {
        EXPECT_EQ(cleared[field].asInt64(), 0) << field;
    }
    EXPECT_EQ(query(sibling.instance_id)["device"].asInt64(),
              engine.block_size);
}

}  // namespace
