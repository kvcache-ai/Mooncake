#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "common/network.h"
#include "master_client.h"
#include "master_config.h"
#include "master_metric_manager.h"
#include "master_rpc_server.h"
#include "rpc_service.h"
#include "tenant/quota_policy_store.h"
#include "types.h"

namespace mooncake {
namespace {

class SoftPinRpcTest : public ::testing::Test {
   protected:
    void SetUp() override {
        policy_path_ =
            std::filesystem::temp_directory_path() /
            ("soft_pin_rpc_" + UuidToString(generate_uuid()) + ".yaml");
        TenantQuotaPolicySnapshot policy;
        policy.tenant_quotas = {{"default", 64 * 1024 * 1024},
                                {"tenant-a", 64 * 1024 * 1024}};
        {
            std::ofstream output(policy_path_);
            ASSERT_TRUE(output.is_open());
            output << FormatTenantQuotaPolicyYaml(policy);
            ASSERT_TRUE(output.good());
        }
        WrappedMasterServiceConfig config;
        config.master.lease.default_kv_lease_ttl = 0;
        config.master.metrics.bootstrap.enabled = false;
        config.master.storage.enable_multi_tenants = true;
        config.master.storage.tenant_quota_connector_type = "file";
        config.master.storage.tenant_quota_connector_uri =
            policy_path_.string();
        config.master.lease.default_kv_soft_pin_ttl = 1000;
        config.master.lease.max_kv_soft_pin_ttl = 60000;
        service_ = std::make_unique<WrappedMasterService>(config);

        server_ = std::make_unique<MasterRpcServer>();
        ASSERT_TRUE(server_->RegisterService(*service_));
        MasterRpcServer::Options rpc_opts;
        rpc_opts.address = "127.0.0.1";
        rpc_opts.port = 0;
        rpc_opts.num_threads = 2;
        ASSERT_TRUE(server_->Start(rpc_opts));
        address_ = "127.0.0.1:" + std::to_string(server_->port());

        Segment segment;
        segment.id = generate_uuid();
        segment.name = "soft_pin_rpc_segment";
        segment.base = 0x300000000;
        segment.size = 16 * 1024 * 1024;
        ASSERT_TRUE(service_->MountSegments({segment}, client_id_, false));
        for (const std::string tenant : {"default", "tenant-a"}) {
            auto ps = service_->BatchPutStart(client_id_,
                                              {PutStartItem{"key", 1024, {}}},
                                              ReplicateConfig{}, false, tenant);
            ASSERT_EQ(ps.size(), 1u);
            ASSERT_TRUE(ps.front());
            auto pe = service_->BatchPutEnd(client_id_, {{"key", std::nullopt}},
                                            ReplicaType::MEMORY, false, tenant);
            ASSERT_EQ(pe.size(), 1u);
            ASSERT_TRUE(pe.front());
        }
        auto psw = service_->BatchPutStart(
            client_id_, {PutStartItem{"writing", 1024, {}}}, ReplicateConfig{},
            false, "tenant-a");
        ASSERT_EQ(psw.size(), 1u);
        ASSERT_TRUE(psw.front());
    }

    void TearDown() override {
        if (server_) {
            server_->RequestStop();
            server_->Join();
            server_.reset();
        }
        service_.reset();
        std::error_code ignored;
        std::filesystem::remove(policy_path_, ignored);
    }

    int64_t PinCount() {
        return MasterMetricManager::instance().get_soft_pin_key_count();
    }

    UUID client_id_ = generate_uuid();
    std::filesystem::path policy_path_;
    std::unique_ptr<WrappedMasterService> service_;
    std::unique_ptr<MasterRpcServer> server_;
    std::string address_;
};

TEST_F(SoftPinRpcTest, PinRenewUnpinAndTenantIsolation) {
    MasterClient tenant(client_id_, nullptr, "tenant-a");
    MasterClient defaults(client_id_);
    ASSERT_EQ(tenant.Connect(address_), ErrorCode::OK);
    ASSERT_EQ(defaults.Connect(address_), ErrorCode::OK);
    const auto baseline = PinCount();

    auto results =
        tenant.BatchUpdateSoftPin({"key", "missing", "", "writing"}, 30000);
    ASSERT_EQ(results.size(), 4u);
    ASSERT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_FALSE(results[2]);
    EXPECT_EQ(results[2].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_FALSE(results[3]);
    EXPECT_EQ(results[3].error(), ErrorCode::REPLICA_IS_NOT_READY);
    EXPECT_EQ(PinCount(), baseline + 1);

    // Updating the TTL must not double-count the same pinned object.
    results = tenant.BatchUpdateSoftPin({"key"}, 60000);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(PinCount(), baseline + 1);

    results = defaults.BatchUpdateSoftPin({"key"}, 0);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(PinCount(), baseline + 1);
    results = defaults.BatchUpdateSoftPin({"key"}, 30000);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(PinCount(), baseline + 2);

    for (int i = 0; i < 2; ++i) {
        results = tenant.BatchUpdateSoftPin({"key"}, 0);
        ASSERT_EQ(results.size(), 1u);
        EXPECT_TRUE(results[0]);
        EXPECT_EQ(PinCount(), baseline + 1);
    }
    results = defaults.BatchUpdateSoftPin({"key"}, 0);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(PinCount(), baseline);
    auto exists = service_->BatchExistKey(
        {"key"}, GrantLeasePolicy{ProbeLeaseMode::All, 1}, "tenant-a");
    ASSERT_EQ(exists.size(), 1u);
    ASSERT_TRUE(exists.front());
    EXPECT_TRUE(*exists.front());
}

TEST_F(SoftPinRpcTest,
       RejectsInvalidTtlWithoutChangingPinAndAcceptsEmptyBatch) {
    MasterClient tenant(client_id_, nullptr, "tenant-a");
    ASSERT_EQ(tenant.Connect(address_), ErrorCode::OK);
    const auto baseline = PinCount();
    auto results = tenant.BatchUpdateSoftPin({"key"}, 30000);
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0]);
    results = tenant.BatchUpdateSoftPin({"key", "missing"}, 60001);
    ASSERT_EQ(results.size(), 2u);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(PinCount(), baseline + 1);
    EXPECT_TRUE(tenant.BatchUpdateSoftPin({}, 0).empty());
    results = tenant.BatchUpdateSoftPin({"key"}, 0);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(PinCount(), baseline);
}

}  // namespace
}  // namespace mooncake
