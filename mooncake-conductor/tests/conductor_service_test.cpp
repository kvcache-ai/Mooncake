#include "conductor/kvevent/conductor_service.h"

#include <gtest/gtest.h>

#include "conductor/kvevent/event_manager.h"
#include "event_manager_test_peer.h"

namespace mooncake::conductor::kvevent {
namespace {

TEST(ConductorServiceTest, QueryOnEmptyIndexReturnsEmpty) {
    EventManager manager({}, /*http_server_port=*/0);
    QueryRequest req;
    req.context.model_name = "m";
    req.context.block_size = 16;
    req.token_ids = {1, 2, 3};
    auto result = manager.GetService().Query(req);
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(result->instances.empty());
}

TEST(ConductorServiceTest, ListServicesReflectsActiveConfigs) {
    EventManager manager({}, /*http_server_port=*/0);
    EXPECT_TRUE(manager.GetService().ListServices().empty());

    common::ServiceConfig svc;
    svc.instance_id = "inst-1";
    svc.tenant_id = "default";
    EventManagerTestPeer::FakeActiveService(
        manager, MakeServiceKey("inst-1", "default", 0), svc);
    auto services = manager.GetService().ListServices();
    ASSERT_EQ(services.size(), 1u);
    EXPECT_EQ(services[0].instance_id, "inst-1");
}

TEST(ConductorServiceTest, GlobalViewInitiallyEmpty) {
    EventManager manager({}, /*http_server_port=*/0);
    EXPECT_EQ(manager.GetService().GetGlobalView().context_count, 0);
}

TEST(ConductorServiceTest, RegisterRejectsInvalidConfig) {
    EventManager manager({}, /*http_server_port=*/0);
    common::ServiceConfig svc;  // missing instance_id/endpoint/block_size etc.
    auto result = manager.GetService().Register(svc);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST(ConductorServiceTest, RegisterNormalizesEmptyTenantId) {
    EventManager manager({}, /*http_server_port=*/0);
    // The RPC channel reaches the service layer directly, bypassing the HTTP
    // parsing layer, so Register must normalize an empty tenant_id to
    // "default" (matching the HTTP and static-config channels). The endpoint
    // just needs to point at a free port: ZMQ connect is lazy.
    common::ServiceConfig svc;
    svc.endpoint = "tcp://127.0.0.1:29987";
    svc.publisher_kind = common::PublisherKind::kVllm;
    svc.model_name = "m";
    svc.instance_id = "inst-no-tenant";
    svc.tenant_id = "";
    svc.dp_rank = 0;
    svc.block_size = 16;
    svc.hash_profile.strategy = "vllm_v1";
    svc.hash_profile.algorithm = "sha256_cbor";
    svc.hash_profile.python_hash_seed = "0";
    svc.hash_profile.index_projection = "low64_be";

    auto result = manager.GetService().Register(svc);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->instance_id, "inst-no-tenant");
    EXPECT_TRUE(result->is_new);

    const auto services = manager.GetService().ListServices();
    ASSERT_EQ(services.size(), 1u);
    EXPECT_EQ(services[0].instance_id, "inst-no-tenant");
    EXPECT_EQ(services[0].tenant_id, "default");
    manager.Stop();
}

TEST(ConductorServiceTest, UnregisterMissingServiceReturnsNotFound) {
    EventManager manager({}, /*http_server_port=*/0);
    auto result =
        manager.GetService().Unregister("no-such-instance", "default", 0);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::SERVICE_NOT_FOUND);
}

TEST(ConductorServiceTest, RpcServerStartsAndReportsPort) {
    EventManager manager({}, /*http_server_port=*/0, /*rpc_server_port=*/0);
    // rpc_port=0 disables RPC, so StartRPCServer is a no-op.
    EXPECT_TRUE(manager.StartRPCServer());
    EXPECT_EQ(manager.RpcPort(), 0);
    manager.Stop();
}

TEST(ConductorServiceTest, UnregisterRemovesFakedService) {
    EventManager manager({}, /*http_server_port=*/0);
    // UnsubscribeFromService runs indexer cleanup with the stored config, so
    // the faked service must be field-valid (same as the /unregister HTTP
    // cases in event_manager_test.cpp).
    common::ServiceConfig svc;
    svc.endpoint = "tcp://127.0.0.1:20001";
    svc.model_name = "m";
    svc.instance_id = "inst-1";
    svc.tenant_id = "default";
    svc.dp_rank = 0;
    svc.block_size = 16;
    const std::string key = MakeServiceKey("inst-1", "default", 0);
    EventManagerTestPeer::FakeSubscriber(manager, key);
    EventManagerTestPeer::FakeActiveService(manager, key, svc);

    auto result = manager.GetService().Unregister("inst-1", "default", 0);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->removed_key, key);
    EXPECT_TRUE(manager.GetService().ListServices().empty());
}

TEST(ConductorServiceTest,
     RegisterMemcacheVllmOnlyAndSingleSharedStorePerHybridContext) {
    EventManager manager({}, /*http_server_port=*/0);

    common::ServiceConfig memcache;
    memcache.endpoint = "tcp://127.0.0.1:29995";
    memcache.publisher_kind = common::PublisherKind::kMemcache;
    memcache.model_name = "GLM-5.3-Flash";
    memcache.instance_id = "memcache-pool-1";
    memcache.block_size = 16;
    memcache.dp_rank = 0;
    memcache.hash_profile.strategy = "vllm_v1";
    memcache.hash_profile.algorithm = "sha256_cbor";
    memcache.hash_profile.python_hash_seed = "0";
    memcache.hash_profile.index_projection = "low64_be";

    auto first = manager.GetService().Register(memcache);
    ASSERT_TRUE(first.has_value());
    EXPECT_TRUE(first->is_new);

    const auto services = manager.GetService().ListServices();
    ASSERT_EQ(services.size(), 1u);
    EXPECT_EQ(services[0].publisher_kind, common::PublisherKind::kMemcache);
    EXPECT_EQ(services[0].dp_rank, 0);
    EXPECT_EQ(services[0].tenant_id, "default");
    EXPECT_EQ(services[0].hash_profile.strategy, "vllm_v1");
    EXPECT_EQ(services[0].hash_profile.root_digest.size(), 64u);
    // Shared-store publisher does not register as an inference engine reader.
    const auto view = manager.GetService().GetGlobalView();
    ASSERT_EQ(view.contexts.size(), 1u);
    EXPECT_TRUE(view.contexts[0].instance_ranks.empty());

    // Incompatible SGLang strategy (both unresolved and pre-resolved) is
    // rejected for MemCache.
    common::ServiceConfig bad_sglang = memcache;
    bad_sglang.endpoint = "tcp://127.0.0.1:29996";
    bad_sglang.instance_id = "memcache-bad-sglang";
    bad_sglang.model_name = "plain-model";
    bad_sglang.hash_profile.strategy = "sglang";
    bad_sglang.hash_profile.algorithm = "sha256_raw";
    bad_sglang.hash_profile.index_projection = "first64_be";
    bad_sglang.hash_profile.python_hash_seed = "0";
    bad_sglang.hash_profile.root_digest.clear();
    auto bad_res = manager.GetService().Register(bad_sglang);
    ASSERT_FALSE(bad_res.has_value());
    EXPECT_EQ(bad_res.error(), ErrorCode::INVALID_PARAMS);

    bad_sglang.hash_profile.root_digest = std::string(64, '0');
    auto bad_resolved_res = manager.GetService().Register(bad_sglang);
    ASSERT_FALSE(bad_resolved_res.has_value());
    EXPECT_EQ(bad_resolved_res.error(), ErrorCode::INVALID_PARAMS);

    // A second shared-store publisher (either MemCache or Mooncake) for the
    // same hybrid context is rejected.
    common::ServiceConfig second_memcache = memcache;
    second_memcache.endpoint = "tcp://127.0.0.1:29997";
    second_memcache.instance_id = "memcache-pool-2";
    auto dup_mc = manager.GetService().Register(second_memcache);
    ASSERT_FALSE(dup_mc.has_value());
    EXPECT_EQ(dup_mc.error(), ErrorCode::INVALID_PARAMS);

    common::ServiceConfig conflicting_mooncake = memcache;
    conflicting_mooncake.endpoint = "tcp://127.0.0.1:29998";
    conflicting_mooncake.publisher_kind = common::PublisherKind::kMooncake;
    conflicting_mooncake.instance_id = "mooncake-pool-conflict";
    auto dup_store = manager.GetService().Register(conflicting_mooncake);
    ASSERT_FALSE(dup_store.has_value());
    EXPECT_EQ(dup_store.error(), ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(manager.GetService().ListServices().size(), 1u);
    manager.Stop();
}

}  // namespace
}  // namespace mooncake::conductor::kvevent
