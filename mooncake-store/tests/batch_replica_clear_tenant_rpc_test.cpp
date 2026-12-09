#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "common/network.h"
#include "master_client.h"
#include "master_config.h"
#include "master_rpc_server.h"
#include "rpc_service.h"
#include "tenant/quota_policy_store.h"
#include "types.h"

namespace mooncake {
namespace {

class ScopedPolicyFile {
   public:
    ScopedPolicyFile() {
        const UUID suffix = generate_uuid();
        path_ = std::filesystem::temp_directory_path() /
                ("batch_replica_clear_tenants_" + std::to_string(suffix.first) +
                 "_" + std::to_string(suffix.second) + ".yaml");
    }

    ~ScopedPolicyFile() {
        std::error_code ignored;
        std::filesystem::remove(path_, ignored);
    }

    const std::filesystem::path& path() const { return path_; }

   private:
    std::filesystem::path path_;
};

TEST(BatchReplicaClearTenantRpcTest, UsesClientTenantAndKeepsTenantsIsolated) {
    constexpr char kTenant[] = "tenant-a";
    constexpr char kSharedKey[] = "shared-batch-clear-key";
    constexpr uint64_t kObjectSize = 1024;

    ScopedPolicyFile policy_file;
    TenantQuotaPolicySnapshot policy;
    policy.tenant_quotas = {
        {std::string(TenantId::kDefaultValue), 64 * 1024 * 1024},
        {kTenant, 64 * 1024 * 1024},
    };
    {
        std::ofstream output(policy_file.path());
        ASSERT_TRUE(output.is_open());
        output << FormatTenantQuotaPolicyYaml(policy);
        ASSERT_TRUE(output.good());
    }

    WrappedMasterServiceConfig service_config;
    service_config.master.lease.default_kv_lease_ttl = 0;
    service_config.master.metrics.bootstrap.enabled = false;
    service_config.master.storage.enable_multi_tenants = true;
    service_config.master.storage.tenant_quota_connector_type = "file";
    service_config.master.storage.tenant_quota_connector_uri =
        policy_file.path().string();
    auto service = std::make_shared<WrappedMasterService>(service_config);

    MasterRpcServer server;
    ASSERT_TRUE(server.RegisterService(*service));
    MasterRpcServer::Options rpc_opts;
    rpc_opts.address = "127.0.0.1";
    rpc_opts.port = 0;
    rpc_opts.num_threads = 2;
    ASSERT_TRUE(server.Start(rpc_opts));
    const std::string server_addr =
        "127.0.0.1:" + std::to_string(server.port());

    const UUID client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "batch_replica_clear_tenant_segment";
    segment.base = 0x300000000;
    segment.size = 16 * 1024 * 1024;
    ASSERT_TRUE(
        service->MountSegments({segment}, client_id, false).has_value());

    ReplicateConfig replicate_config;
    replicate_config.replica_num = 1;
    for (const std::string& tenant :
         {std::string(kTenant), std::string(TenantId::kDefaultValue)}) {
        auto put_start = service->BatchPutStart(
            client_id, {PutStartItem{kSharedKey, kObjectSize, {}}},
            replicate_config, false, tenant);
        ASSERT_EQ(put_start.size(), 1u);
        ASSERT_TRUE(put_start.front().has_value())
            << toString(put_start.front().error());
        auto put_end = service->BatchPutEnd(
            client_id, {ObjectMeta{kSharedKey, std::nullopt}},
            ReplicaType::MEMORY, false, tenant);
        ASSERT_EQ(put_end.size(), 1u);
        ASSERT_TRUE(put_end.front().has_value())
            << toString(put_end.front().error());
    }

    {
        MasterClient tenant_client(client_id, nullptr, kTenant);
        ASSERT_EQ(tenant_client.Connect(server_addr), ErrorCode::OK);
        auto cleared =
            tenant_client.BatchReplicaClear({kSharedKey}, client_id, "");
        ASSERT_TRUE(cleared.has_value()) << toString(cleared.error());
        EXPECT_EQ(cleared.value(), std::vector<std::string>{kSharedKey});
    }

    auto tenant_exists = service->BatchExistKey(
        {kSharedKey}, GrantLeasePolicy{ProbeLeaseMode::All, 1}, kTenant);
    ASSERT_EQ(tenant_exists.size(), 1u);
    ASSERT_TRUE(tenant_exists.front().has_value());
    EXPECT_FALSE(tenant_exists.front().value());
    auto default_exists = service->BatchExistKey(
        {kSharedKey}, GrantLeasePolicy{ProbeLeaseMode::All, 1},
        std::string(TenantId::kDefaultValue));
    ASSERT_EQ(default_exists.size(), 1u);
    ASSERT_TRUE(default_exists.front().has_value());
    EXPECT_TRUE(default_exists.front().value());

    {
        MasterClient default_client(client_id);
        ASSERT_EQ(default_client.Connect(server_addr), ErrorCode::OK);
        auto cleared =
            default_client.BatchReplicaClear({kSharedKey}, client_id, "");
        ASSERT_TRUE(cleared.has_value()) << toString(cleared.error());
        EXPECT_EQ(cleared.value(), std::vector<std::string>{kSharedKey});
    }

    default_exists = service->BatchExistKey(
        {kSharedKey}, GrantLeasePolicy{ProbeLeaseMode::All, 1},
        std::string(TenantId::kDefaultValue));
    ASSERT_EQ(default_exists.size(), 1u);
    ASSERT_TRUE(default_exists.front().has_value());
    EXPECT_FALSE(default_exists.front().value());

    server.RequestStop();
    server.Join();
}

TEST(BatchReplicaClearTenantRpcTest,
     MultiTenantRejectsEmptyAndUnregisteredTenant) {
    ScopedPolicyFile policy_file;
    TenantQuotaPolicySnapshot policy;
    policy.tenant_quotas = {
        {std::string(TenantId::kDefaultValue), 64 * 1024 * 1024},
        {"tenant-a", 64 * 1024 * 1024},
    };
    {
        std::ofstream output(policy_file.path());
        ASSERT_TRUE(output.is_open());
        output << FormatTenantQuotaPolicyYaml(policy);
        ASSERT_TRUE(output.good());
    }

    WrappedMasterServiceConfig service_config;
    service_config.master.lease.default_kv_lease_ttl = 0;
    service_config.master.metrics.bootstrap.enabled = false;
    service_config.master.storage.enable_multi_tenants = true;
    service_config.master.storage.tenant_quota_connector_type = "file";
    service_config.master.storage.tenant_quota_connector_uri =
        policy_file.path().string();
    auto service = std::make_shared<WrappedMasterService>(service_config);

    const UUID client_id = generate_uuid();
    ReplicateConfig replicate_config;
    replicate_config.replica_num = 1;

    // Empty tenant_id must NOT be silently rewritten to "default" in
    // multi-tenant mode.
    auto empty_res = service->BatchPutStart(
        client_id, {PutStartItem{"empty-tenant-key", 1024, {}}},
        replicate_config, false, "");
    ASSERT_EQ(empty_res.size(), 1u);
    ASSERT_FALSE(empty_res.front().has_value());
    EXPECT_EQ(empty_res.front().error(), ErrorCode::TENANT_NOT_REGISTERED);

    // Same isolation through MasterRpcServer for an unregistered tenant.
    MasterRpcServer server;
    ASSERT_TRUE(server.RegisterService(*service));
    MasterRpcServer::Options rpc_opts;
    rpc_opts.address = "127.0.0.1";
    rpc_opts.port = 0;
    rpc_opts.num_threads = 2;
    ASSERT_TRUE(server.Start(rpc_opts));
    const std::string server_addr =
        "127.0.0.1:" + std::to_string(server.port());

    MasterClient rogue_client(client_id, nullptr, "unregistered-tenant");
    ASSERT_EQ(rogue_client.Connect(server_addr), ErrorCode::OK);
    auto rpc_res = rogue_client.BatchPutStart(
        {PutStartItem{"unregistered-key", 1024, {}}}, replicate_config);
    ASSERT_EQ(rpc_res.size(), 1u);
    ASSERT_FALSE(rpc_res.front().has_value());
    EXPECT_EQ(rpc_res.front().error(), ErrorCode::TENANT_NOT_REGISTERED);

    server.RequestStop();
    server.Join();
}

TEST(BatchReplicaClearTenantRpcTest,
     PingSucceedsWhileNonHealthRpcsSaturateConcurrencyGate) {
    WrappedMasterServiceConfig service_config;
    service_config.master.lease.default_kv_lease_ttl = 0;
    service_config.master.metrics.bootstrap.enabled = false;
    auto service = std::make_shared<WrappedMasterService>(service_config);

    std::promise<void> release_promise;
    std::shared_future<void> release_future = release_promise.get_future();

    std::mutex mu;
    std::condition_variable cv;
    int entered_hooks = 0;

    MasterRpcKvHooks hooks;
    hooks.batch_put_start =
        [&](const UUID&, const std::vector<PutStartItem>& items,
            const ReplicateConfig&, bool, const std::string&) {
            {
                std::lock_guard<std::mutex> lock(mu);
                ++entered_hooks;
            }
            cv.notify_all();
            // Pthread-blocking wait mimicking contended MasterService mutex.
            release_future.wait();
            return std::vector<
                tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>(
                items.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        };

    MasterRpcServer server;
    ASSERT_TRUE(server.RegisterService(*service, std::move(hooks)));
    MasterRpcServer::Options rpc_opts;
    rpc_opts.address = "127.0.0.1";
    rpc_opts.port = 0;
    // Small worker pool to prove the non-health gate reserves workers for Ping.
    rpc_opts.num_threads = 4;
    ASSERT_TRUE(server.Start(rpc_opts));
    const std::string server_addr =
        "127.0.0.1:" + std::to_string(server.port());

    const UUID client_id = generate_uuid();
    MasterClient data_client(client_id);
    ASSERT_EQ(data_client.Connect(server_addr), ErrorCode::OK);
    MasterClient ping_client(generate_uuid());
    ASSERT_EQ(ping_client.Connect(server_addr), ErrorCode::OK);

    // Launch more blocking BatchPutStart RPCs than num_threads.
    constexpr int kBlockedCallers = 8;
    std::vector<std::thread> workers;
    workers.reserve(kBlockedCallers);
    for (int i = 0; i < kBlockedCallers; ++i) {
        workers.emplace_back([&, i] {
            ReplicateConfig cfg;
            cfg.replica_num = 1;
            (void)data_client.BatchPutStart(
                {PutStartItem{"blocked-" + std::to_string(i), 1024, {}}}, cfg);
        });
    }

    {
        std::unique_lock<std::mutex> lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&] {
            return entered_hooks >= 2;
        })) << "blocking BatchPutStart RPCs did not enter the server hook";
    }

    // Ping must bypass the non-health gate and complete promptly even while
    // non-health calls saturate the concurrency gate.
    const auto ping_start = std::chrono::steady_clock::now();
    auto ping_res = ping_client.Ping();
    const auto ping_elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - ping_start)
            .count();

    release_promise.set_value();
    for (auto& t : workers) {
        t.join();
    }

    ASSERT_TRUE(ping_res.has_value()) << toString(ping_res.error());
    EXPECT_LT(ping_elapsed, 2000)
        << "Ping was starved by pthread-blocking non-health RPCs";

    server.RequestStop();
    server.Join();
}

}  // namespace
}  // namespace mooncake
