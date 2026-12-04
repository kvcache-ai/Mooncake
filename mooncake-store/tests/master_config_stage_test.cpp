#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <set>
#include <string>

#include "../src/config/master_config_stage.h"
#include "default_config.h"
#include "environ.h"
#include "master_metric_manager.h"
#include "master_service.h"

namespace mooncake::test {
namespace {

class MasterConfigStageTest : public ::testing::Test {
   protected:
    void SetUp() override {
        std::string pattern = (std::filesystem::temp_directory_path() /
                               "master_config_stage_test_XXXXXX")
                                  .string();
        char* directory = mkdtemp(pattern.data());
        ASSERT_NE(directory, nullptr);
        temp_dir_ = directory;
    }

    void TearDown() override {
        if (!temp_dir_.empty()) {
            std::filesystem::remove_all(temp_dir_);
        }
    }

    std::unique_ptr<DefaultConfig> LoadConfigFile(const std::string& extension,
                                                  const std::string& contents) {
        const auto path = temp_dir_ / ("config" + extension);
        {
            std::ofstream file(path);
            EXPECT_TRUE(file.is_open());
            file << contents;
        }
        auto config = std::make_unique<DefaultConfig>();
        config->SetPath(path.string());
        config->Load();
        return config;
    }

    static MasterConfigInput MakeBaseInput(const Environ& env) {
        MasterConfigInput input;
        input.env = &env;
        input.hardware_concurrency = 8;
        return input;
    }

    std::filesystem::path temp_dir_;
};

TEST_F(MasterConfigStageTest, DefaultsResolveCleanlyWithEmptyInputs) {
    MapEnvironSource source;
    Environ env(source);
    auto result = BuildMasterConfig(MakeBaseInput(env));
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;
    EXPECT_TRUE(result->warnings.empty());

    const auto& cfg = result->config;
    EXPECT_EQ(cfg.rpc.port, 50051u);
    EXPECT_EQ(cfg.rpc.thread_num, 8u);
    EXPECT_EQ(cfg.rpc.handler_worker_thread_num, 8u);
    EXPECT_EQ(cfg.rpc.address, "0.0.0.0");
    EXPECT_FALSE(cfg.rpc.protocol.use_rdma);
    EXPECT_EQ(cfg.metrics.bootstrap.port, 9003u);
    EXPECT_TRUE(cfg.metrics.bootstrap.enabled);
    EXPECT_EQ(cfg.lease.client_active_ttl_sec, DEFAULT_CLIENT_LIVE_TTL_SEC);
    EXPECT_EQ(cfg.lease.client_suspicion_ttl_sec,
              DEFAULT_CLIENT_SUSPICION_TTL_SEC);
    EXPECT_EQ(cfg.storage.memory_allocator, BufferAllocatorType::OFFSET);
    EXPECT_EQ(cfg.storage.allocation_strategy, AllocationStrategyType::RANDOM);
    EXPECT_EQ(cfg.http_metadata.prefix, "mooncake/");
    EXPECT_FALSE(cfg.storage.dfs_enabled);
    EXPECT_FALSE(cfg.offload_and_promotion.EffectivePromotionOnHit());
    EXPECT_FALSE(cfg.EffectiveEnableOpLog());
}

TEST_F(MasterConfigStageTest, FileDefaultsAndExplicitCliPrecedence) {
    MapEnvironSource source;
    Environ env(source);
    auto file = LoadConfigFile(".yaml",
                               "rpc_port: 50060\n"
                               "eviction_ratio: 0.25\n"
                               "eviction_high_watermark_ratio: 0.75\n"
                               "default_kv_lease_ttl: 30s\n"
                               "default_kv_soft_pin_ttl: 2m\n"
                               "max_kv_soft_pin_ttl: 1h\n"
                               "ha_leader_lease_ttl_sec: 17\n"
                               "metrics_key_groups: \"kv:suffix:_k\"\n");

    auto input = MakeBaseInput(env);
    input.file = file.get();
    // Explicit CLI overrides only rpc_port and eviction_ratio; absent CLI
    // overrides must preserve the YAML file values.
    input.cli.Set("rpc_port", 50070);
    input.cli.Set("eviction_ratio", 0.4);

    auto result = BuildMasterConfig(input);
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;
    const auto& cfg = result->config;
    EXPECT_EQ(cfg.rpc.port, 50070u);
    EXPECT_DOUBLE_EQ(cfg.eviction.eviction_ratio, 0.4);
    EXPECT_DOUBLE_EQ(cfg.eviction.eviction_high_watermark_ratio, 0.75);
    EXPECT_EQ(cfg.lease.default_kv_lease_ttl, 30'000u);
    EXPECT_EQ(cfg.lease.default_kv_soft_pin_ttl, 120'000u);
    EXPECT_EQ(cfg.lease.max_kv_soft_pin_ttl, 3'600'000u);
    EXPECT_EQ(cfg.ha.leader_lease_ttl_sec, 17);
    EXPECT_EQ(cfg.metrics.key_groups, "kv:suffix:_k");
    // Config file omitted rpc_thread_num, so it falls back to CPU count (8).
    EXPECT_EQ(cfg.rpc.thread_num, 8u);
    EXPECT_EQ(cfg.rpc.handler_worker_thread_num, 8u);
}

TEST_F(MasterConfigStageTest, RejectsInvalidValuesFromConfigFileFailFast) {
    MapEnvironSource source;
    Environ env(source);

    const std::vector<std::pair<std::string, std::string>> bad_yaml_cases = {
        {"eviction_ratio: 1.5\n", "eviction_ratio"},
        {"eviction_high_watermark_ratio: -0.1\n",
         "eviction_high_watermark_ratio"},
        {"tenant_eviction_high_watermark_ratio: 1.2\n",
         "tenant_eviction_high_watermark_ratio"},
        {"eviction_worker_threads: 999\n", "eviction_worker_threads"},
        {"nof_eviction_ratio: 2.0\n", "nof_eviction_ratio"},
        {"nof_eviction_high_watermark_ratio: -0.5\n",
         "nof_eviction_high_watermark_ratio"},
        {"offload_cap_ratio: -0.1\n", "offload_cap_ratio"},
        {"offloading_queue_limit: 0\n", "offloading_queue_limit"},
        {"default_kv_soft_pin_ttl: 2h\nmax_kv_soft_pin_ttl: 1h\n",
         "default_kv_soft_pin_ttl"},
        {"put_start_discard_timeout_sec: 100\n"
         "put_start_release_timeout_sec: 100\n",
         "put_start_release_timeout_sec"},
        {"weight_migration_max_members_per_round: 0\n",
         "weight_migration_max_members_per_round"},
        {"weight_migration_max_bytes_per_round: 0\n",
         "weight_migration_max_bytes_per_round"},
        {"weight_import_idle_timeout_ms: 0\n", "weight_import_idle_timeout_ms"},
        {"dynamic_replication_mode: bogus\n", "dynamic_replication_mode"},
        {"dynamic_replication_admission_qps_threshold: 0.0\n",
         "dynamic_replication_admission_qps_threshold"},
        {"memory_allocator: invalid\n", "memory_allocator"},
        {"etcd_max_send_message_bytes: 0\n", "etcd_max_send_message_bytes"},
        {"metrics_port: 70000\n", "metrics_port"},
        {"metrics_key_groups: \"bad_rule_without_colons\"\n",
         "metrics_key_groups"},
        {"http_metadata_server_port: 70000\n", "http_metadata_server_port"},
        {"rpc_port: 70000\n", "rpc_port"},
        {"oplog_standby_max_batches_per_poll: 0\n",
         "oplog_standby_max_batches_per_poll"},
    };

    for (const auto& [yaml, expected_path] : bad_yaml_cases) {
        auto file = LoadConfigFile(".yaml", yaml);
        auto input = MakeBaseInput(env);
        input.file = file.get();
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value()) << "Expected failure for:\n" << yaml;
        EXPECT_EQ(result.error().path, expected_path)
            << "Unexpected error path for:\n"
            << yaml << " message=" << result.error().message;
    }

    // Negative CLI integers for unsigned port fields must fail fast as well.
    for (const char* port_flag :
         {"metrics_port", "http_metadata_server_port"}) {
        auto input = MakeBaseInput(env);
        input.cli.Set(port_flag, -1);
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value())
            << "Expected failure for " << port_flag;
        EXPECT_EQ(result.error().path, port_flag);
    }
}

TEST_F(MasterConfigStageTest, RejectsInvalidHaLeaseTtlWithExpectedMessage) {
    MapEnvironSource source;
    Environ env(source);

    auto input = MakeBaseInput(env);
    input.cli.Set("ha_leader_lease_ttl_sec", 61);
    auto result = BuildMasterConfig(input);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().path, "ha_leader_lease_ttl_sec");
    EXPECT_NE(result.error().message.find(
                  "ha_leader_lease_ttl_sec must be in [2, 60]"),
              std::string::npos);
}

TEST_F(MasterConfigStageTest, RejectsInvalidHaAndOpLogCombinations) {
    MapEnvironSource source;
    Environ env(source);

    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_ha", true);
        input.cli.Set("ha_backend_type", "unknown_backend");
        input.cli.Set("ha_backend_connstring", "127.0.0.1:2379");
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "ha_backend_type");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_ha", true);
        input.cli.Set("ha_backend_type", "redis");
        input.cli.Set("ha_backend_connstring", "redis://127.0.0.1:6379");
        input.cli.Set("ha_redis_expected_replicas_per_shard", 0u);
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "ha_redis_expected_replicas_per_shard");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_ha", true);
        input.cli.Set("ha_backend_type", "etcd");
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "ha_backend_connstring");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_oplog", true);
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "enable_oplog");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_ha", true);
        input.cli.Set("ha_backend_type", "k8s");
        input.cli.Set("ha_backend_connstring", "default/lease");
        input.cli.Set("enable_oplog", true);
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "enable_oplog");
    }
}

TEST_F(MasterConfigStageTest, RejectsDfsRecoveryIncompatibilityUpfront) {
    MapEnvironSource source{
        {"MOONCAKE_ENABLE_DFS", "1"},
        {"MOONCAKE_DFS_FS_ADAPTER", "posix"},
        {"MOONCAKE_DFS_ROOT_DIR", temp_dir_.string()},
    };
    Environ env(source);

    auto input = MakeBaseInput(env);
    input.cli.Set("enable_ha", true);
    input.cli.Set("ha_backend_type", "etcd");
    input.cli.Set("etcd_endpoints", "127.0.0.1:2379");
    input.cli.Set("enable_oplog", true);

    auto result = BuildMasterConfig(input);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().path, "dfs");
}

TEST_F(MasterConfigStageTest, NormalizesBoundedKnobsAndEmitsWarnings) {
    MapEnvironSource source;
    Environ env(source);

    auto input = MakeBaseInput(env);
    input.cli.Set("port", 50099);
    input.cli.Set("rpc_port", 50088);
    input.cli.Set("max_threads", 4);
    input.cli.Set("rpc_thread_num", 6);
    input.cli.Set("promotion_on_hit", true);
    input.cli.Set("promotion_admission_threshold", 999u);
    input.cli.Set("promotion_max_per_heartbeat", 0u);
    input.cli.Set("dynamic_replication_heat_window_seconds", 0u);
    input.cli.Set("dynamic_replication_max_memory_replicas", uint64_t{0});
    input.cli.Set("allocation_strategy", "nonexistent_strategy");
    input.cli.Set("enable_cxl", true);

    auto result = BuildMasterConfig(input);
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;
    const auto& cfg = result->config;
    EXPECT_EQ(cfg.rpc.port, 50088u);
    EXPECT_EQ(cfg.rpc.thread_num, 6u);
    EXPECT_EQ(cfg.offload_and_promotion.promotion_admission_threshold, 255u);
    EXPECT_EQ(cfg.offload_and_promotion.promotion_max_per_heartbeat, 1u);
    EXPECT_FALSE(cfg.offload_and_promotion.EffectivePromotionOnHit());
    EXPECT_EQ(cfg.dynamic_replication.heat_window_seconds, 1u);
    EXPECT_EQ(cfg.dynamic_replication.max_memory_replicas, 1u);
    EXPECT_EQ(cfg.storage.memory_allocator, BufferAllocatorType::CACHELIB);
    EXPECT_EQ(cfg.storage.allocation_strategy, AllocationStrategyType::CXL);
    EXPECT_GE(result->warnings.size(), 6u);

    // Direct adapter construction preserves CXL overrides cleanly without
    // shadow fields.
    const MasterServiceSupervisorConfig supervisor(cfg);
    EXPECT_EQ(supervisor.master.storage.memory_allocator,
              BufferAllocatorType::CACHELIB);
    EXPECT_EQ(supervisor.master.storage.allocation_strategy,
              AllocationStrategyType::CXL);
    const WrappedMasterServiceConfig from_supervisor(supervisor, 7);
    const MasterServiceConfig ha_service_cfg(from_supervisor);
    EXPECT_EQ(ha_service_cfg.memory_allocator, BufferAllocatorType::CACHELIB);
    EXPECT_EQ(ha_service_cfg.allocation_strategy_type,
              AllocationStrategyType::CXL);
}

TEST_F(MasterConfigStageTest,
       LegacyRpcPortAndMaxThreadsOverrideFileConsistently) {
    MapEnvironSource source;
    Environ env(source);
    auto file = LoadConfigFile(".yaml",
                               "rpc_port: 50060\n"
                               "rpc_thread_num: 12\n");

    for (const auto canonical_rpc_port :
         std::vector<std::optional<int32_t>>{std::nullopt, 0}) {
        auto input = MakeBaseInput(env);
        input.file = file.get();
        if (canonical_rpc_port.has_value()) {
            input.cli.Set("rpc_port", *canonical_rpc_port);
        }
        input.cli.Set("port", 50070);
        auto result = BuildMasterConfig(input);
        ASSERT_TRUE(result.has_value()) << result.error().message;
        EXPECT_EQ(result->config.rpc.port, 50070u);
    }

    for (const auto canonical_threads :
         std::vector<std::optional<int32_t>>{std::nullopt, 0}) {
        auto input = MakeBaseInput(env);
        input.file = file.get();
        if (canonical_threads.has_value()) {
            input.cli.Set("rpc_thread_num", *canonical_threads);
        }
        input.cli.Set("max_threads", 4);
        auto result = BuildMasterConfig(input);
        ASSERT_TRUE(result.has_value()) << result.error().message;
        EXPECT_EQ(result->config.rpc.thread_num, 4u);
    }

    {
        auto input = MakeBaseInput(env);
        input.file = file.get();
        input.cli.Set("rpc_port", 0);
        input.cli.Set("rpc_thread_num", 0);
        auto result = BuildMasterConfig(input);
        ASSERT_TRUE(result.has_value()) << result.error().message;
        EXPECT_EQ(result->config.rpc.port, 50060u);
        EXPECT_EQ(result->config.rpc.thread_num, 12u);
    }
}

TEST_F(MasterConfigStageTest, RejectsNonFiniteQpsAndInvalidMultiTenantConfig) {
    MapEnvironSource source;
    Environ env(source);

    for (const double bad_qps : {std::numeric_limits<double>::infinity(),
                                 std::numeric_limits<double>::quiet_NaN()}) {
        auto input = MakeBaseInput(env);
        input.cli.Set("dynamic_replication_admission_qps_threshold", bad_qps);
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path,
                  "dynamic_replication_admission_qps_threshold");
    }

    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_multi_tenants", true);
        input.cli.Set("tenant_quota_connector_type", "bogus");
        input.cli.Set("tenant_quota_connector_uri", "/tmp/quotas.yaml");
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "tenant_quota_connector_type");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_multi_tenants", true);
        input.cli.Set("tenant_quota_connector_type", "file");
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "tenant_quota_connector_uri");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_multi_tenants", true);
        input.cli.Set("tenant_quota_connector_type", "etcd");
        input.cli.Set("tenant_quota_connector_uri", "127.0.0.1:2379");
        input.cli.Set("cluster_id", "bad/cluster");
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "cluster_id");
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("enable_multi_tenants", true);
        input.cli.Set("tenant_quota_connector_type", "file");
        input.cli.Set("tenant_quota_connector_uri", "/tmp/quotas.yaml");
        auto result = BuildMasterConfig(input);
        ASSERT_TRUE(result.has_value()) << result.error().message;
    }
}

TEST_F(MasterConfigStageTest, ResolvesRpcInterfaceAndFailsFastOnLookupError) {
    MapEnvironSource source;
    Environ env(source);

    {
        auto input = MakeBaseInput(env);
        input.cli.Set("rpc_address", "10.0.0.1");
        input.cli.Set("rpc_interface", "eth0");
        input.interface_resolver = [](const std::string& iface)
            -> tl::expected<std::string, std::string> {
            EXPECT_EQ(iface, "eth0");
            return std::string("192.168.10.20");
        };
        auto result = BuildMasterConfig(input);
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->config.rpc.address, "192.168.10.20");
        ASSERT_FALSE(result->warnings.empty());
    }
    {
        auto input = MakeBaseInput(env);
        input.cli.Set("rpc_interface", "bad0");
        input.interface_resolver =
            [](const std::string&) -> tl::expected<std::string, std::string> {
            return tl::make_unexpected(std::string("interface not found"));
        };
        auto result = BuildMasterConfig(input);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error().path, "rpc_interface");
    }
}

TEST_F(MasterConfigStageTest,
       FreezesInjectedEnvConfigsAndPropagatesToAdapters) {
    MapEnvironSource source{
        {"POD_NAME", "master-pod-0"},
        {"POD_NAMESPACE", "mooncake-ns"},
        {"MC_METADATA_CLUSTER_ID", "cluster_alpha"},
        {"MOONCAKE_TE_META_DATA_SERVER", "http://10.1.2.3:8080/metadata"},
        {"MOONCAKE_ENABLE_DFS", "0"},
    };
    Environ env(source);

    auto input = MakeBaseInput(env);
    input.cli.Set("enable_metadata_cleanup_on_timeout", true);
    input.cli.Set("enable_http_metadata_server", false);

    auto result = BuildMasterConfig(input);
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;
    const auto& cfg = result->config;
    EXPECT_EQ(cfg.ha.pod_name, "master-pod-0");
    EXPECT_EQ(cfg.ha.pod_namespace, "mooncake-ns");
    EXPECT_EQ(cfg.http_metadata.prefix, "mooncake/cluster_alpha/");
    EXPECT_EQ(cfg.http_metadata.remote_url, "http://10.1.2.3:8080/metadata");
    EXPECT_TRUE(cfg.http_metadata.enable_cleanup_on_timeout);
    EXPECT_FALSE(cfg.storage.dfs_enabled);

    const MasterServiceSupervisorConfig supervisor(cfg);
    ASSERT_TRUE(supervisor.has_frozen_env);
    EXPECT_EQ(supervisor.master.http_metadata.prefix,
              "mooncake/cluster_alpha/");
    EXPECT_FALSE(supervisor.master.storage.dfs_enabled);
    EXPECT_EQ(supervisor.master.http_metadata.remote_url,
              "http://10.1.2.3:8080/metadata");

    // Verify HA adapter path preserves all startup-frozen env configs.
    const WrappedMasterServiceConfig ha_wrapped(supervisor, 99);
    const MasterServiceConfig ha_service_cfg(ha_wrapped);
    ASSERT_TRUE(ha_service_cfg.http_metadata_prefix.has_value());
    EXPECT_EQ(*ha_service_cfg.http_metadata_prefix, "mooncake/cluster_alpha/");
    ASSERT_TRUE(ha_service_cfg.dfs_enabled.has_value());
    EXPECT_FALSE(*ha_service_cfg.dfs_enabled);
    ASSERT_TRUE(ha_service_cfg.distributed_storage.has_value());

    const WrappedMasterServiceConfig wrapped(cfg, /*view_version=*/42);
    const MasterServiceConfig service_cfg(wrapped);
    ASSERT_TRUE(service_cfg.http_metadata_prefix.has_value());
    EXPECT_EQ(*service_cfg.http_metadata_prefix, "mooncake/cluster_alpha/");
    ASSERT_TRUE(service_cfg.dfs_enabled.has_value());
    EXPECT_FALSE(*service_cfg.dfs_enabled);

    // MasterService constructs cleanly using the frozen config without
    // consulting the process environment.
    MasterService service(service_cfg);
    (void)service;
}

TEST_F(MasterConfigStageTest, FormatMasterConfigDisplaysAndRedactsSecrets) {
    MapEnvironSource source{
        {"MC_METADATA_CLUSTER_ID", "prod-c1"},
        {"MOONCAKE_TE_META_DATA_SERVER",
         "http://admin:supersecret@10.0.0.9:8080/metadata"},
    };
    Environ env(source);

    auto input = MakeBaseInput(env);
    input.cli.Set("rpc_port", 50055);
    input.cli.Set("enable_ha", true);
    input.cli.Set("ha_backend_type", "redis");
    input.cli.Set("ha_backend_connstring",
                  "redis://default:topsecretpass@10.0.0.2:6379");
    input.cli.Set("ha_redis_expected_replicas_per_shard", 2u);
    input.cli.Set("ha_leader_lease_ttl_sec", 19);
    input.cli.Set("enable_metadata_cleanup_on_timeout", true);
    input.cli.Set("tenant_quota_connector_uri",
                  "https://svc:tokensecret@quota.internal/v1");
    input.cli.Set("kv_events_additional_salt", "never_log_this_salt");

    auto result = BuildMasterConfig(input);
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;
    EXPECT_EQ(result->config.kv_events.additional_salt, "never_log_this_salt");
    const std::string formatted = FormatMasterConfig(*result);

    EXPECT_EQ(formatted.find("Master service started on port 50055"), 0u);
    EXPECT_NE(formatted.find("ha_leader_lease_ttl_sec=19"), std::string::npos);
    EXPECT_NE(formatted.find("ha_backend_connstring=<Redis endpoints>"),
              std::string::npos);
    EXPECT_NE(formatted.find("http_metadata_prefix=mooncake/prod-c1/"),
              std::string::npos);
    EXPECT_NE(formatted.find("http://<redacted>@10.0.0.9:8080/metadata"),
              std::string::npos);
    EXPECT_NE(formatted.find("https://<redacted>@quota.internal/v1"),
              std::string::npos);
    EXPECT_EQ(formatted.find("topsecretpass"), std::string::npos);
    EXPECT_EQ(formatted.find("supersecret"), std::string::npos);
    EXPECT_EQ(formatted.find("tokensecret"), std::string::npos);
    EXPECT_EQ(formatted.find("never_log_this_salt"), std::string::npos);
}

TEST_F(MasterConfigStageTest, RedactsMultiEndpointAndQueryAtUris) {
    MapEnvironSource source{
        {"MOONCAKE_TE_META_DATA_SERVER",
         "https://meta.internal:8080?owner=ops@example.com"},
    };
    Environ env(source);

    auto input = MakeBaseInput(env);
    input.cli.Set("enable_ha", true);
    input.cli.Set("ha_backend_type", "etcd");
    input.cli.Set("etcd_endpoints",
                  "http://etcd1:2379;https://u1:secret1@etcd2:2379,"
                  "https://u2:p@ss2@etcd3:2379/v3");
    input.cli.Set("enable_metadata_cleanup_on_timeout", true);
    input.cli.Set("tenant_quota_connector_uri",
                  "https://svc:qsecret1@q1.internal:2379;"
                  "https://svc:qsecret2@q2.internal:2379?tag=a@b");

    auto result = BuildMasterConfig(input);
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;
    const std::string formatted = FormatMasterConfig(*result);

    EXPECT_NE(formatted.find("http://etcd1:2379;https://<redacted>@etcd2:2379,"
                             "https://<redacted>@etcd3:2379/v3"),
              std::string::npos);
    EXPECT_NE(
        formatted.find("https://meta.internal:8080?owner=ops@example.com"),
        std::string::npos);
    EXPECT_NE(formatted.find("https://<redacted>@q1.internal:2379;"
                             "https://<redacted>@q2.internal:2379?tag=a@b"),
              std::string::npos);
    EXPECT_EQ(formatted.find("secret1"), std::string::npos);
    EXPECT_EQ(formatted.find("p@ss2"), std::string::npos);
    EXPECT_EQ(formatted.find("qsecret1"), std::string::npos);
    EXPECT_EQ(formatted.find("qsecret2"), std::string::npos);
}

TEST_F(MasterConfigStageTest, DistributedStorageReadsSilentEmptyDoubleFromEnv) {
    MapEnvironSource source{
        {"MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", ""},
        {"MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.42"},
    };
    Environ env(source);

    const auto cfg = DistributedStorageConfig::FromEnvironment(env);
    EXPECT_DOUBLE_EQ(cfg.eviction_high_watermark,
                     DistributedStorageConfig{}.eviction_high_watermark);
    EXPECT_DOUBLE_EQ(cfg.eviction_low_watermark, 0.42);
}

TEST_F(MasterConfigStageTest, KeyGroupsValidationMatchesParserRules) {
    EXPECT_FALSE(
        MasterMetricManager::ValidateKeyGroupsSpec("kv:prefix:k_,s:suffix:_s")
            .has_value());
    EXPECT_TRUE(MasterMetricManager::ValidateKeyGroupsSpec("missing_colons")
                    .has_value());
    EXPECT_TRUE(MasterMetricManager::ValidateKeyGroupsSpec("other:prefix:k_")
                    .has_value());
    EXPECT_TRUE(
        MasterMetricManager::ValidateKeyGroupsSpec("kv:regex:k_").has_value());
}

TEST_F(MasterConfigStageTest,
       SchemaRegistryProjectsSourcesAndConstraintsFromLiveOptions) {
    const auto schema = GetMasterConfigSchema();
    ASSERT_GT(schema.size(), 100u);

    std::set<std::string> seen;
    auto find_spec = [&](std::string_view name) -> const ConfigOptionMeta* {
        for (const auto& spec : schema) {
            if (spec.name == name) return &spec;
        }
        return nullptr;
    };

    for (const auto& spec : schema) {
        EXPECT_FALSE(spec.section.empty());
        EXPECT_FALSE(spec.name.empty());
        EXPECT_TRUE(seen.insert(spec.name).second)
            << "Duplicate schema field: " << spec.name;
        const bool has_source = !spec.file_key.empty() ||
                                !spec.cli_flag.empty() ||
                                !spec.env_vars.empty();
        EXPECT_TRUE(has_source)
            << "Field without declared source: " << spec.name;
    }

    const auto* pod_name = find_spec("pod_name");
    ASSERT_NE(pod_name, nullptr);
    EXPECT_EQ(pod_name->file_key, "pod_name");
    EXPECT_EQ(pod_name->cli_flag, "--pod_name");
    EXPECT_EQ(pod_name->env_vars, "POD_NAME");

    const auto* rpc_protocol = find_spec("rpc_protocol");
    ASSERT_NE(rpc_protocol, nullptr);
    EXPECT_TRUE(rpc_protocol->file_key.empty());
    EXPECT_TRUE(rpc_protocol->cli_flag.empty());
    EXPECT_EQ(rpc_protocol->env_vars, "MC_RPC_PROTOCOL");

    const auto* client_active = find_spec("client_active_ttl_sec");
    ASSERT_NE(client_active, nullptr);
    EXPECT_NE(client_active->legacy_aliases.find("client_live_ttl_sec"),
              std::string::npos);
    EXPECT_NE(client_active->legacy_aliases.find("--client_ttl"),
              std::string::npos);

    const auto* eviction_ratio = find_spec("eviction_ratio");
    ASSERT_NE(eviction_ratio, nullptr);
    EXPECT_EQ(eviction_ratio->constraints, "ratio [0.0, 1.0]");

    const auto* lease_ttl = find_spec("ha_leader_lease_ttl_sec");
    ASSERT_NE(lease_ttl, nullptr);
    EXPECT_EQ(lease_ttl->constraints, "range [2, 60]");

    const auto* promo_thresh = find_spec("promotion_admission_threshold");
    ASSERT_NE(promo_thresh, nullptr);
    EXPECT_EQ(promo_thresh->constraints, "clamp [1, 255]");

    const auto* dyn_mode = find_spec("dynamic_replication_mode");
    ASSERT_NE(dyn_mode, nullptr);
    EXPECT_EQ(dyn_mode->constraints, "one_of {off, observe, enforce}");

    const auto* allocator = find_spec("memory_allocator");
    ASSERT_NE(allocator, nullptr);
    EXPECT_EQ(allocator->constraints, "one_of {cachelib, offset}");
}

TEST_F(MasterConfigStageTest, TracksAndFormatsProvenanceAcrossAllOrigins) {
    MapEnvironSource source{
        {"POD_NAME", "master-pod-7"},
        {"MC_METADATA_CLUSTER_ID", "prod-c2"},
        {"MOONCAKE_TE_META_DATA_SERVER", "http://10.0.0.8:8080/metadata"},
    };
    Environ env(source);
    auto file = LoadConfigFile(".yaml",
                               "eviction_ratio: 0.25\n"
                               "client_live_ttl_sec: 45\n");

    auto input = MakeBaseInput(env);
    input.file = file.get();
    input.cli.Set("port", 50077);
    input.cli.Set("rpc_interface", "eth0");
    input.interface_resolver =
        [](const std::string&) -> tl::expected<std::string, std::string> {
        return std::string("10.20.30.40");
    };
    input.cli.Set("enable_ha", true);
    input.cli.Set("ha_backend_type", "etcd");
    input.cli.Set("etcd_endpoints", "127.0.0.1:2379");
    input.cli.Set("enable_metadata_cleanup_on_timeout", true);
    input.cli.Set("promotion_admission_threshold", 999u);
    input.cli.Set("enable_cxl", true);

    auto result = BuildMasterConfig(input);
    ASSERT_TRUE(result.has_value())
        << result.error().path << ": " << result.error().message;

    // Default
    EXPECT_EQ(result->ProvenanceOf("quota_bytes").origin,
              ConfigOrigin::kDefault);

    // File (canonical & legacy alias)
    EXPECT_EQ(result->ProvenanceOf("eviction_ratio").origin,
              ConfigOrigin::kFile);
    EXPECT_EQ(result->ProvenanceOf("client_active_ttl_sec").origin,
              ConfigOrigin::kFile);
    EXPECT_EQ(result->ProvenanceOf("client_active_ttl_sec").detail,
              "client_live_ttl_sec");

    // CLI (canonical & legacy alias)
    EXPECT_EQ(result->ProvenanceOf("enable_ha").origin, ConfigOrigin::kCli);
    EXPECT_EQ(result->ProvenanceOf("rpc_port").origin, ConfigOrigin::kCli);
    EXPECT_EQ(result->ProvenanceOf("rpc_port").detail, "--port");

    // Env
    EXPECT_EQ(result->ProvenanceOf("pod_name").origin, ConfigOrigin::kEnv);
    EXPECT_EQ(result->ProvenanceOf("pod_name").detail, "POD_NAME");
    EXPECT_EQ(result->ProvenanceOf("http_metadata_prefix").origin,
              ConfigOrigin::kEnv);
    EXPECT_EQ(result->ProvenanceOf("http_metadata_prefix").detail,
              "MC_METADATA_CLUSTER_ID");
    EXPECT_EQ(result->ProvenanceOf("http_metadata_remote_url").origin,
              ConfigOrigin::kEnv);
    EXPECT_EQ(result->ProvenanceOf("http_metadata_remote_url").detail,
              "MOONCAKE_TE_META_DATA_SERVER");

    // Derived
    EXPECT_EQ(result->ProvenanceOf("rpc_address").origin,
              ConfigOrigin::kDerived);
    EXPECT_EQ(result->ProvenanceOf("rpc_address").detail, "rpc_interface=eth0");
    EXPECT_EQ(result->ProvenanceOf("rpc_thread_num").origin,
              ConfigOrigin::kDerived);
    EXPECT_EQ(result->ProvenanceOf("rpc_thread_num").detail, "hw_concurrency");
    EXPECT_EQ(result->ProvenanceOf("handler_worker_thread_num").origin,
              ConfigOrigin::kDerived);
    EXPECT_EQ(result->ProvenanceOf("handler_worker_thread_num").detail,
              "rpc_thread_num");
    EXPECT_EQ(result->ProvenanceOf("ha_backend_connstring").origin,
              ConfigOrigin::kDerived);
    EXPECT_EQ(result->ProvenanceOf("ha_backend_connstring").detail,
              "etcd_endpoints");
    EXPECT_EQ(result->ProvenanceOf("client_suspicion_ttl_sec").origin,
              ConfigOrigin::kDerived);
    EXPECT_EQ(result->ProvenanceOf("client_suspicion_ttl_sec").detail,
              "client_active_ttl_sec");

    // Normalized
    EXPECT_EQ(result->ProvenanceOf("promotion_admission_threshold").origin,
              ConfigOrigin::kNormalized);
    EXPECT_EQ(result->ProvenanceOf("promotion_admission_threshold").detail,
              "clamped");
    EXPECT_EQ(result->ProvenanceOf("memory_allocator").origin,
              ConfigOrigin::kNormalized);
    EXPECT_EQ(result->ProvenanceOf("memory_allocator").detail, "enable_cxl");

    // Startup summary keeps clean key=value entries in each section and
    // collects non-default origins under [origins] without emitting default.
    const std::string formatted = FormatMasterConfig(*result);
    EXPECT_NE(formatted.find("rpc_port=50077,"), std::string::npos);
    EXPECT_NE(formatted.find("eviction_ratio=0.25,"), std::string::npos);
    EXPECT_NE(formatted.find("pod_name=master-pod-7,"), std::string::npos);
    EXPECT_NE(formatted.find("rpc_address=10.20.30.40,"), std::string::npos);
    EXPECT_NE(formatted.find("memory_allocator=cachelib,"), std::string::npos);
    const auto origins_pos = formatted.find("[origins]");
    ASSERT_NE(origins_pos, std::string::npos);
    const std::string origins_line = formatted.substr(origins_pos);
    EXPECT_NE(origins_line.find("rpc_port=cli:--port"), std::string::npos);
    EXPECT_NE(origins_line.find("eviction_ratio=file"), std::string::npos);
    EXPECT_NE(origins_line.find("pod_name=env:POD_NAME"), std::string::npos);
    EXPECT_NE(origins_line.find("rpc_address=derived:rpc_interface=eth0"),
              std::string::npos);
    EXPECT_NE(origins_line.find("memory_allocator=normalized:enable_cxl"),
              std::string::npos);
    EXPECT_EQ(origins_line.find("=default"), std::string::npos);
}

TEST_F(MasterConfigStageTest, ParsesArgvFlagsWithGflagsCompatibleSyntax) {
    struct ArgvBuf {
        std::vector<std::string> storage;
        std::vector<char*> ptrs;

        explicit ArgvBuf(std::initializer_list<const char*> args)
            : storage(args.begin(), args.end()) {
            ptrs.reserve(storage.size());
            for (auto& s : storage) {
                ptrs.push_back(s.data());
            }
        }

        auto Parse() {
            return ParseMasterCliFlags(static_cast<int>(ptrs.size()),
                                       ptrs.data());
        }
    };

    {
        ArgvBuf args({
            "mooncake_master",
            "--config_path",
            "/tmp/master.yaml",
            "--rpc_port",
            "50080",
            "-eviction_ratio=0.3",
            "--enable-ha=true",
            "--etcd-endpoints=127.0.0.1:2379",
            "--client-ttl=45",
            "--enable_offload",
            "--noenable_disk_eviction",
            "--default_kv_lease_ttl=30s",
            "--memory_allocator=cachelib",
            "--log_dir=/tmp/logs",
        });
        auto parsed = args.Parse();
        ASSERT_TRUE(parsed.has_value())
            << parsed.error().path << ": " << parsed.error().message;
        EXPECT_FALSE(parsed->help_requested);
        ASSERT_EQ(parsed->remaining_argv.size(), 4u);
        EXPECT_STREQ(parsed->remaining_argv[0], "mooncake_master");
        EXPECT_STREQ(parsed->remaining_argv[1], "--config_path");
        EXPECT_STREQ(parsed->remaining_argv[2], "/tmp/master.yaml");
        EXPECT_STREQ(parsed->remaining_argv[3], "--log_dir=/tmp/logs");

        MapEnvironSource source;
        Environ env(source);
        auto input = MakeBaseInput(env);
        input.cli = std::move(parsed->flags);
        auto built = BuildMasterConfig(input);
        ASSERT_TRUE(built.has_value())
            << built.error().path << ": " << built.error().message;
        const auto& cfg = built->config;
        EXPECT_EQ(cfg.rpc.port, 50080u);
        EXPECT_DOUBLE_EQ(cfg.eviction.eviction_ratio, 0.3);
        EXPECT_TRUE(cfg.ha.enable_ha);
        EXPECT_EQ(cfg.ha.etcd_endpoints, "127.0.0.1:2379");
        EXPECT_EQ(cfg.ha.backend_connstring, "127.0.0.1:2379");
        EXPECT_EQ(cfg.lease.client_active_ttl_sec, 45);
        EXPECT_TRUE(cfg.offload_and_promotion.offload.enable_offload);
        EXPECT_FALSE(cfg.storage.enable_disk_eviction);
        EXPECT_EQ(cfg.lease.default_kv_lease_ttl, 30'000u);
        EXPECT_EQ(cfg.storage.memory_allocator, BufferAllocatorType::CACHELIB);
    }

    {
        ArgvBuf args({"mooncake_master", "--help"});
        auto parsed = args.Parse();
        ASSERT_TRUE(parsed.has_value());
        EXPECT_TRUE(parsed->help_requested);

        const std::string help = FormatMasterConfigHelp("0.3.14-test");
        EXPECT_NE(help.find("mooncake_master 0.3.14-test"), std::string::npos);
        EXPECT_NE(help.find("--config_path"), std::string::npos);
        EXPECT_NE(help.find("--rpc_port <int32> (default: 50051)"),
                  std::string::npos);
        EXPECT_NE(help.find("[legacy: --port (cli)]"), std::string::npos);
        EXPECT_NE(help.find("[ratio [0.0, 1.0]]"), std::string::npos);
        EXPECT_NE(help.find("[env: POD_NAME]"), std::string::npos);
        EXPECT_NE(help.find("[one_of {cachelib, offset}]"), std::string::npos);
    }

    {
        ArgvBuf missing_args({"mooncake_master", "--rpc_port"});
        auto missing = missing_args.Parse();
        ASSERT_FALSE(missing.has_value());
        EXPECT_EQ(missing.error().path, "rpc_port");

        ArgvBuf bad_int_args({"mooncake_master", "--rpc_port=notanint"});
        auto bad_int = bad_int_args.Parse();
        ASSERT_FALSE(bad_int.has_value());
        EXPECT_EQ(bad_int.error().path, "rpc_port");

        ArgvBuf neg_uint_args(
            {"mooncake_master", "--eviction_worker_threads=-1"});
        auto neg_uint = neg_uint_args.Parse();
        ASSERT_FALSE(neg_uint.has_value());
        EXPECT_EQ(neg_uint.error().path, "eviction_worker_threads");

        ArgvBuf bad_bool_args({"mooncake_master", "--enable_ha=maybe"});
        auto bad_bool = bad_bool_args.Parse();
        ASSERT_FALSE(bad_bool.has_value());
        EXPECT_EQ(bad_bool.error().path, "enable_ha");

        ArgvBuf bad_neg_bool_args({"mooncake_master", "--noenable_ha=true"});
        auto bad_neg_bool = bad_neg_bool_args.Parse();
        ASSERT_FALSE(bad_neg_bool.has_value());
        EXPECT_EQ(bad_neg_bool.error().path, "enable_ha");

        ArgvBuf bad_double_args({"mooncake_master", "--eviction_ratio=nope"});
        auto bad_double = bad_double_args.Parse();
        ASSERT_FALSE(bad_double.has_value());
        EXPECT_EQ(bad_double.error().path, "eviction_ratio");
    }
}

}  // namespace
}  // namespace mooncake::test
