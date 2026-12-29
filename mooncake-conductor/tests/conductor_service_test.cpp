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

TEST(ConductorServiceTest, RegisterResolvesVllmDefaultsAndIsIdempotent) {
    EventManager manager({}, /*http_server_port=*/0);
    common::ServiceConfig minimal;
    minimal.endpoint = "tcp://127.0.0.1:29988";
    minimal.publisher_kind = common::PublisherKind::kVllm;
    minimal.model_name = "m";
    minimal.instance_id = "inst-default-vllm";
    minimal.block_size = 16;

    auto first = manager.GetService().Register(minimal);
    ASSERT_TRUE(first.has_value());
    EXPECT_TRUE(first->is_new);

    const auto services = manager.GetService().ListServices();
    ASSERT_EQ(services.size(), 1u);
    EXPECT_EQ(services[0].dp_rank, 0);
    EXPECT_EQ(services[0].tenant_id, "default");
    EXPECT_EQ(services[0].hash_profile.strategy, "vllm_v1");
    EXPECT_EQ(services[0].hash_profile.algorithm, "sha256");
    EXPECT_EQ(services[0].hash_profile.index_projection, "low64_be");
    EXPECT_EQ(services[0].hash_profile.python_hash_seed, "vllm-none-hash");
    EXPECT_EQ(services[0].hash_profile.root_digest.size(), 64u);

    // Re-registering with the equivalent explicit fields is idempotent.
    common::ServiceConfig explicit_cfg = minimal;
    explicit_cfg.tenant_id = "default";
    explicit_cfg.dp_rank = 0;
    explicit_cfg.hash_profile.strategy = "vllm_v1";
    explicit_cfg.hash_profile.algorithm = "sha256";
    explicit_cfg.hash_profile.index_projection = "low64_be";
    explicit_cfg.hash_profile.python_hash_seed = "vllm-none-hash";
    auto second = manager.GetService().Register(explicit_cfg);
    ASSERT_TRUE(second.has_value());
    EXPECT_FALSE(second->is_new);
    EXPECT_EQ(manager.GetService().ListServices().size(), 1u);
    manager.Stop();
}

TEST(ConductorServiceTest, RegisterSupportsPartialOverridesAndSglangDefaults) {
    EventManager manager({}, /*http_server_port=*/0);

    common::ServiceConfig partial_vllm;
    partial_vllm.endpoint = "tcp://127.0.0.1:29989";
    partial_vllm.publisher_kind = common::PublisherKind::kVllm;
    partial_vllm.model_name = "m-cbor";
    partial_vllm.instance_id = "inst-partial-vllm";
    partial_vllm.block_size = 16;
    partial_vllm.hash_profile.algorithm = "sha256_cbor";
    partial_vllm.hash_profile.python_hash_seed = "0";
    ASSERT_TRUE(manager.GetService().Register(partial_vllm).has_value());

    common::ServiceConfig minimal_sglang;
    minimal_sglang.endpoint = "tcp://127.0.0.1:29990";
    minimal_sglang.publisher_kind = common::PublisherKind::kSglang;
    minimal_sglang.model_name = "m-sglang";
    minimal_sglang.instance_id = "inst-default-sglang";
    minimal_sglang.block_size = 16;
    ASSERT_TRUE(manager.GetService().Register(minimal_sglang).has_value());

    common::ServiceConfig mooncake_strategy_only;
    mooncake_strategy_only.endpoint = "tcp://127.0.0.1:29991";
    mooncake_strategy_only.publisher_kind = common::PublisherKind::kMooncake;
    mooncake_strategy_only.model_name = "m-sglang";
    mooncake_strategy_only.instance_id = "inst-mooncake";
    mooncake_strategy_only.block_size = 16;
    mooncake_strategy_only.hash_profile.strategy = "sglang";
    ASSERT_TRUE(
        manager.GetService().Register(mooncake_strategy_only).has_value());

    const auto services = manager.GetService().ListServices();
    ASSERT_EQ(services.size(), 3u);
    for (const auto& svc : services) {
        if (svc.instance_id == "inst-partial-vllm") {
            EXPECT_EQ(svc.hash_profile.strategy, "vllm_v1");
            EXPECT_EQ(svc.hash_profile.algorithm, "sha256_cbor");
            EXPECT_EQ(svc.hash_profile.index_projection, "low64_be");
            EXPECT_EQ(svc.hash_profile.python_hash_seed, "0");
        } else if (svc.instance_id == "inst-default-sglang" ||
                   svc.instance_id == "inst-mooncake") {
            EXPECT_EQ(svc.hash_profile.strategy, "sglang");
            EXPECT_EQ(svc.hash_profile.algorithm, "sha256_raw");
            EXPECT_EQ(svc.hash_profile.index_projection, "first64_be");
            EXPECT_EQ(svc.hash_profile.python_hash_seed, "0");
        }
    }
    manager.Stop();
}

TEST(ConductorServiceTest, RegisterRejectsMooncakeMissingStrategyAndMismatch) {
    EventManager manager({}, /*http_server_port=*/0);

    common::ServiceConfig mooncake_missing;
    mooncake_missing.endpoint = "tcp://127.0.0.1:29992";
    mooncake_missing.publisher_kind = common::PublisherKind::kMooncake;
    mooncake_missing.model_name = "m";
    mooncake_missing.instance_id = "inst-mc-empty";
    mooncake_missing.block_size = 16;
    auto mc_result = manager.GetService().Register(mooncake_missing);
    ASSERT_FALSE(mc_result.has_value());
    EXPECT_EQ(mc_result.error(), ErrorCode::INVALID_PARAMS);

    common::ServiceConfig vllm_mismatch;
    vllm_mismatch.endpoint = "tcp://127.0.0.1:29993";
    vllm_mismatch.publisher_kind = common::PublisherKind::kVllm;
    vllm_mismatch.model_name = "m";
    vllm_mismatch.instance_id = "inst-vllm-bad";
    vllm_mismatch.block_size = 16;
    vllm_mismatch.hash_profile.strategy = "sglang";
    auto vllm_result = manager.GetService().Register(vllm_mismatch);
    ASSERT_FALSE(vllm_result.has_value());
    EXPECT_EQ(vllm_result.error(), ErrorCode::INVALID_PARAMS);

    common::ServiceConfig sglang_mismatch;
    sglang_mismatch.endpoint = "tcp://127.0.0.1:29994";
    sglang_mismatch.publisher_kind = common::PublisherKind::kSglang;
    sglang_mismatch.model_name = "m";
    sglang_mismatch.instance_id = "inst-sglang-bad";
    sglang_mismatch.block_size = 16;
    sglang_mismatch.hash_profile.strategy = "vllm_v1";
    auto sglang_result = manager.GetService().Register(sglang_mismatch);
    ASSERT_FALSE(sglang_result.has_value());
    EXPECT_EQ(sglang_result.error(), ErrorCode::INVALID_PARAMS);

    EXPECT_TRUE(manager.GetService().ListServices().empty());
    manager.Stop();
}

}  // namespace
}  // namespace mooncake::conductor::kvevent
