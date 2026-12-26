#include <gtest/gtest.h>

#include <async_simple/coro/SyncAwait.h>

#include <chrono>
#include <memory>
#include <string>

#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "embedded_master.h"
#include "ha/leadership/leadership_lease.h"
#include "master_client.h"
#include "master_config.h"
#include "master_rpc_contract.h"
#include "rpc_service.h"
#include "rpc_worker_pool.h"
#include "sibling_rpc_services.h"
#include "types.h"

namespace mooncake {
namespace {

EngramControlRequest MakeEngramJoin(const std::string& node,
                                    const std::string& incarnation) {
    EngramControlRequest req;
    req.action = "join";
    req.pool = "contract-test-pool";
    req.node = node;
    req.incarnation = incarnation;
    req.mode = "auto";
    req.group_size = 1;
    req.num_callers = 1;
    return req;
}

void VerifySiblingServicesEndToEnd(bool use_worker_pool) {
    SiblingRpcServices siblings;
    std::unique_ptr<RpcWorkerPool> worker_pool;
    if (use_worker_pool) {
        worker_pool = std::make_unique<RpcWorkerPool>(2);
    }

    coro_rpc::coro_rpc_server server(2, /*port=*/0, "127.0.0.1",
                                     std::chrono::seconds(0), true);
    RegisterSiblingRpcServices(server, siblings, worker_pool.get());
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    const std::string port_str = std::to_string(server.port());

    coro_rpc::coro_rpc_client client;
    auto ec =
        async_simple::coro::syncAwait(client.connect("127.0.0.1", port_str));
    ASSERT_EQ(ec, coro_rpc::errc::ok);

    // GatherReadDirectory works without any MasterService /
    // WrappedMasterService.
    auto pub = async_simple::coro::syncAwait(
        client.call<&store::GatherReadDirectory::Publish>(
            std::string("owner-a"), std::string("127.0.0.1:9101"), false));
    ASSERT_TRUE(pub.has_value());
    ASSERT_TRUE(pub.value().has_value());

    auto resolved = async_simple::coro::syncAwait(
        client.call<&store::GatherReadDirectory::Resolve>(
            std::string("owner-a")));
    ASSERT_TRUE(resolved.has_value());
    ASSERT_TRUE(resolved.value().has_value());
    EXPECT_EQ(resolved.value().value(), "127.0.0.1:9101");

    auto unpub = async_simple::coro::syncAwait(
        client.call<&store::GatherReadDirectory::Publish>(
            std::string("owner-a"), std::string("127.0.0.1:9101"), true));
    ASSERT_TRUE(unpub.has_value());
    ASSERT_TRUE(unpub.value().has_value());

    auto after_remove = async_simple::coro::syncAwait(
        client.call<&store::GatherReadDirectory::Resolve>(
            std::string("owner-a")));
    ASSERT_TRUE(after_remove.has_value());
    ASSERT_TRUE(after_remove.value().has_value());
    EXPECT_TRUE(after_remove.value().value().empty());

    // EngramCoordinator works over the preserved legacy wire route key.
    auto join_req = MakeEngramJoin("node-0", "inc-1");
    auto join_resp = async_simple::coro::syncAwait(
        client.call<&EngramCoordinator::EngramControl>(join_req));
    ASSERT_TRUE(join_resp.has_value());
    EXPECT_TRUE(join_resp->error.empty());
    EXPECT_TRUE(join_resp->full);
    EXPECT_EQ(join_resp->shard, 0);

    auto put_req = join_req;
    put_req.action = "put";
    put_req.boot = join_resp->boot;
    put_req.generation = join_resp->generation;
    put_req.key = "k1";
    put_req.value = "v1";
    auto put_resp = async_simple::coro::syncAwait(
        client.call<&EngramCoordinator::EngramControl>(put_req));
    ASSERT_TRUE(put_resp.has_value());
    EXPECT_TRUE(put_resp->error.empty());

    auto get_req = put_req;
    get_req.action = "get";
    get_req.value.clear();
    auto get_resp = async_simple::coro::syncAwait(
        client.call<&EngramCoordinator::EngramControl>(get_req));
    ASSERT_TRUE(get_resp.has_value());
    EXPECT_TRUE(get_resp->found);
    EXPECT_EQ(get_resp->value, "v1");

    // Master RPCs are NOT registered on a sibling-only server.
    auto exist =
        async_simple::coro::syncAwait(client.call<&MasterRpcContract::ExistKey>(
            std::string("any-key"), std::string("default")));
    ASSERT_FALSE(exist.has_value());
    EXPECT_EQ(exist.error().code, coro_rpc::errc::function_not_registered);

    server.stop();
    worker_pool.reset();
}

TEST(MasterRpcContractAndSiblingsTest,
     SiblingServicesServeWithoutMasterInline) {
    VerifySiblingServicesEndToEnd(/*use_worker_pool=*/false);
}

TEST(MasterRpcContractAndSiblingsTest,
     SiblingServicesServeWithoutMasterPooled) {
    VerifySiblingServicesEndToEnd(/*use_worker_pool=*/true);
}

TEST(MasterRpcContractAndSiblingsTest,
     MasterRpcRegistrationExcludesSiblingServices) {
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.enable_metric_reporting = false;
    WrappedMasterService service(config);
    service.MarkReadyForServing();
    service.ActivateServing();

    RpcWorkerPool worker_pool(2);
    coro_rpc::coro_rpc_server server(2, /*port=*/0, "127.0.0.1",
                                     std::chrono::seconds(0), true);
    RegisterRpcService(server, service, &worker_pool);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    const std::string address = "127.0.0.1:" + std::to_string(server.port());

    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(address), ErrorCode::OK);

    // MasterClient (bound to MasterRpcContract) talks cleanly to
    // WrappedMasterService.
    auto exist = client.ExistKey("missing-key");
    ASSERT_TRUE(exist.has_value());
    EXPECT_FALSE(exist.value());

    // Sibling services are no longer bundled inside RegisterRpcService.
    auto engram = client.EngramControl(MakeEngramJoin("node-0", "inc-1"));
    ASSERT_FALSE(engram.has_value());
    EXPECT_EQ(engram.error(), ErrorCode::RPC_NOT_SUPPORTED);

    auto publish =
        client.PublishGatherEndpoint("owner-a", "127.0.0.1:9102", false);
    ASSERT_FALSE(publish.has_value());
    EXPECT_EQ(publish.error(), ErrorCode::RPC_NOT_SUPPORTED);

    server.stop();
}

TEST(MasterRpcContractAndSiblingsTest,
     EmbeddedMasterWiresBothAndResetsEphemeralSiblingsOnRestart) {
    EmbeddedMaster master;
    InProcMasterConfig cfg;
    ASSERT_TRUE(master.Start(cfg));

    std::string first_boot;
    {
        MasterClient client(generate_uuid());
        ASSERT_EQ(client.Connect(master.master_address()), ErrorCode::OK);

        auto exist = client.ExistKey("missing-key");
        ASSERT_TRUE(exist.has_value());
        EXPECT_FALSE(exist.value());

        ASSERT_TRUE(
            client.PublishGatherEndpoint("owner-x", "127.0.0.1:9200", false));
        auto resolved = client.ResolveGatherEndpoint("owner-x");
        ASSERT_TRUE(resolved.has_value());
        EXPECT_EQ(resolved.value(), "127.0.0.1:9200");

        auto join_req = MakeEngramJoin("node-x", "inc-1");
        auto join = client.EngramControl(join_req);
        ASSERT_TRUE(join.has_value());
        EXPECT_TRUE(join->error.empty());
        first_boot = join->boot;

        auto put_req = join_req;
        put_req.action = "put";
        put_req.boot = join->boot;
        put_req.generation = join->generation;
        put_req.key = "ephemeral-key";
        put_req.value = "ephemeral-val";
        auto put = client.EngramControl(put_req);
        ASSERT_TRUE(put.has_value());
        EXPECT_TRUE(put->error.empty());
    }

    master.Stop();
    ASSERT_TRUE(master.Start(cfg));

    {
        MasterClient client(generate_uuid());
        ASSERT_EQ(client.Connect(master.master_address()), ErrorCode::OK);

        auto resolved = client.ResolveGatherEndpoint("owner-x");
        ASSERT_TRUE(resolved.has_value());
        EXPECT_TRUE(resolved.value().empty());

        auto join_req = MakeEngramJoin("node-x", "inc-1");
        auto join = client.EngramControl(join_req);
        ASSERT_TRUE(join.has_value());
        EXPECT_TRUE(join->error.empty());
        EXPECT_NE(join->boot, first_boot);

        auto get_req = join_req;
        get_req.action = "get";
        get_req.boot = join->boot;
        get_req.generation = join->generation;
        get_req.key = "ephemeral-key";
        auto get = client.EngramControl(get_req);
        ASSERT_TRUE(get.has_value());
        EXPECT_TRUE(get->error.empty());
        EXPECT_FALSE(get->found);
    }

    master.Stop();
}

TEST(MasterRpcContractAndSiblingsTest,
     ExpiredLeadershipLeaseFencesMasterAndSiblingRpcs) {
    auto lease = std::make_shared<ha::LeadershipLease>();
    lease->Confirm(ha::LeadershipLease::Clock::now(), std::chrono::seconds(60));

    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.enable_metric_reporting = false;
    config.leadership_lease = lease;
    WrappedMasterService service(config);
    service.MarkReadyForServing();
    service.ActivateServing();

    SiblingRpcServices siblings;
    RpcWorkerPool worker_pool(2, lease);
    coro_rpc::coro_rpc_server server(2, /*port=*/0, "127.0.0.1",
                                     std::chrono::seconds(0), true);
    RegisterRpcService(server, service, &worker_pool);
    RegisterSiblingRpcServices(server, siblings, &worker_pool);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    const std::string address = "127.0.0.1:" + std::to_string(server.port());

    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(address), ErrorCode::OK);
    ASSERT_TRUE(client.Ping().has_value());
    ASSERT_TRUE(client.ExistKey("k1").has_value());
    ASSERT_TRUE(client.PublishGatherEndpoint("owner-f", "127.0.0.1:9300", false)
                    .has_value());
    ASSERT_TRUE(
        client.EngramControl(MakeEngramJoin("node-f", "inc-f")).has_value());

    lease->Invalidate();

    EXPECT_EQ(client.Connect(address), ErrorCode::RPC_FAIL);
    auto ping = client.Ping();
    ASSERT_FALSE(ping.has_value());
    EXPECT_EQ(ping.error(), ErrorCode::RPC_FAIL);
    auto exist = client.ExistKey("k1");
    ASSERT_FALSE(exist.has_value());
    EXPECT_EQ(exist.error(), ErrorCode::RPC_FAIL);
    ReplicateConfig rep_cfg;
    auto put_start = client.PutStart("k1", {64}, rep_cfg);
    ASSERT_FALSE(put_start.has_value());
    EXPECT_EQ(put_start.error(), ErrorCode::RPC_FAIL);
    auto remove_all = client.RemoveAll();
    ASSERT_FALSE(remove_all.has_value());
    EXPECT_EQ(remove_all.error(), ErrorCode::RPC_FAIL);
    auto publish =
        client.PublishGatherEndpoint("owner-f", "127.0.0.1:9301", false);
    ASSERT_FALSE(publish.has_value());
    EXPECT_EQ(publish.error(), ErrorCode::RPC_FAIL);
    auto engram = client.EngramControl(MakeEngramJoin("node-f", "inc-f"));
    ASSERT_FALSE(engram.has_value());
    EXPECT_EQ(engram.error(), ErrorCode::RPC_FAIL);

    // PutStart must not have mutated service state.
    auto direct_exist = service.ExistKey("k1");
    ASSERT_TRUE(direct_exist.has_value());
    EXPECT_FALSE(direct_exist.value());

    server.stop();
}

}  // namespace
}  // namespace mooncake
