#include <gtest/gtest.h>

#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>

#include "../src/config/metrics_bootstrap_config_loader.h"
#include "default_config.h"
#include "ha/snapshot/batch_oplog/config.h"
#include "master_config.h"

namespace mooncake::test {

class MetricsBootstrapConfigTest : public ::testing::Test {
   protected:
    void SetUp() override {
        std::string pattern = (std::filesystem::temp_directory_path() /
                               "metrics_bootstrap_config_test_XXXXXX")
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

    std::unique_ptr<DefaultConfig> LoadConfig(const std::string& extension,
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

    std::filesystem::path temp_dir_;
};

TEST_F(MetricsBootstrapConfigTest, UsesOwnerDefaultsWithoutSources) {
    const auto resolved = ResolveMetricsBootstrapConfig(nullptr, {});

    EXPECT_TRUE(resolved.enabled);
    EXPECT_EQ(resolved.port, 9003u);
    EXPECT_EQ(resolved.host, "0.0.0.0");
}

TEST_F(MetricsBootstrapConfigTest, LoadsExistingFlatYamlAndJsonKeys) {
    const auto yaml =
        LoadConfig(".yaml",
                   "enable_metric_reporting: false\nmetrics_port: 9101\n"
                   "metrics_host: 127.0.0.1\n");
    const auto from_yaml = ResolveMetricsBootstrapConfig(yaml.get(), {});
    EXPECT_FALSE(from_yaml.enabled);
    EXPECT_EQ(from_yaml.port, 9101u);
    EXPECT_EQ(from_yaml.host, "127.0.0.1");

    const auto json = LoadConfig(
        ".json",
        R"({"enable_metric_reporting":false,"metrics_port":9102,"metrics_host":"127.0.0.2"})");
    const auto from_json = ResolveMetricsBootstrapConfig(json.get(), {});
    EXPECT_FALSE(from_json.enabled);
    EXPECT_EQ(from_json.port, 9102u);
    EXPECT_EQ(from_json.host, "127.0.0.2");
}

TEST_F(MetricsBootstrapConfigTest, AcceptsPortRangeBoundaries) {
    const auto yaml = LoadConfig(".yaml", "metrics_port: 0\n");
    EXPECT_EQ(ResolveMetricsBootstrapConfig(yaml.get(), {}).port, 0u);

    const auto json = LoadConfig(".json", R"({"metrics_port":65535})");
    EXPECT_EQ(ResolveMetricsBootstrapConfig(json.get(), {}).port, 65535u);

    MetricsBootstrapCommandLineOverrides command_line;
    command_line.port = 0;
    EXPECT_EQ(ResolveMetricsBootstrapConfig(nullptr, command_line).port, 0u);
    command_line.port = 65535;
    EXPECT_EQ(ResolveMetricsBootstrapConfig(nullptr, command_line).port,
              65535u);
}

TEST_F(MetricsBootstrapConfigTest, RejectsOutOfRangeYamlAndJsonPorts) {
    const auto yaml = LoadConfig(".yaml", "metrics_port: 65536\n");
    EXPECT_THROW(ResolveMetricsBootstrapConfig(yaml.get(), {}),
                 std::invalid_argument);

    const auto json = LoadConfig(".json", R"({"metrics_port":4294967295})");
    EXPECT_THROW(ResolveMetricsBootstrapConfig(json.get(), {}),
                 std::invalid_argument);
}

TEST_F(MetricsBootstrapConfigTest,
       ExplicitCommandLineValuesOverrideFileValues) {
    const auto file =
        LoadConfig(".yaml",
                   "enable_metric_reporting: true\nmetrics_port: 9401\n"
                   "metrics_host: configured-host\n");
    const MetricsBootstrapCommandLineOverrides command_line{
        .enabled = false,
        .port = 0,
        .host = "",
    };

    const auto resolved =
        ResolveMetricsBootstrapConfig(file.get(), command_line);

    EXPECT_FALSE(resolved.enabled);
    EXPECT_EQ(resolved.port, 0u);
    EXPECT_TRUE(resolved.host.empty());
}

TEST_F(MetricsBootstrapConfigTest, AbsentCommandLineValuesPreserveFileValues) {
    const auto file =
        LoadConfig(".yaml",
                   "enable_metric_reporting: false\nmetrics_port: 9501\n"
                   "metrics_host: configured-host\n");

    const auto resolved = ResolveMetricsBootstrapConfig(file.get(), {});

    EXPECT_FALSE(resolved.enabled);
    EXPECT_EQ(resolved.port, 9501u);
    EXPECT_EQ(resolved.host, "configured-host");
}

TEST_F(MetricsBootstrapConfigTest, RejectsOutOfRangeCommandLinePort) {
    MetricsBootstrapCommandLineOverrides command_line;
    command_line.port = 65536;
    EXPECT_THROW(ResolveMetricsBootstrapConfig(nullptr, command_line),
                 std::invalid_argument);

    // A negative int32 flag becomes UINT32_MAX at the existing CLI bridge.
    command_line.port = UINT32_MAX;
    EXPECT_THROW(ResolveMetricsBootstrapConfig(nullptr, command_line),
                 std::invalid_argument);
}

TEST(MasterServiceConfigTest, StandbyPollPageSizeDefaultsAndPropagates) {
    MasterConfig master_config{};
    EXPECT_EQ(256u, master_config.oplog_standby_max_batches_per_poll);

    MasterServiceSupervisorConfig defaults(master_config);
    EXPECT_EQ(256u, defaults.oplog_standby_max_batches_per_poll);

    master_config.oplog_standby_max_batches_per_poll = 256;
    MasterServiceSupervisorConfig configured(master_config);
    EXPECT_EQ(256u, configured.oplog_standby_max_batches_per_poll);

    WrappedMasterServiceConfig wrapped(configured, 1);
    MasterServiceConfig service_config(wrapped);
    EXPECT_EQ(256u, wrapped.oplog_standby_max_batches_per_poll);
    EXPECT_EQ(256u, service_config.oplog_standby_max_batches_per_poll);

    const auto built = MasterServiceConfig::builder()
                           .set_oplog_standby_max_batches_per_poll(64)
                           .build();
    EXPECT_EQ(64u, built.oplog_standby_max_batches_per_poll);
}

TEST(MasterServiceConfigTest, OpLogPruningDefaultsPropagateToSupervisor) {
    MasterConfig master_config{};
    EXPECT_EQ(10u, master_config.oplog_prune_chunk_batch_count);
    EXPECT_EQ(50u, master_config.oplog_prune_max_batches_per_second);

    MasterServiceSupervisorConfig supervisor_config(master_config);
    EXPECT_EQ(10u, supervisor_config.oplog_prune_chunk_batch_count);
    EXPECT_EQ(50u, supervisor_config.oplog_prune_max_batches_per_second);

    WrappedMasterServiceConfig wrapped(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped);
    EXPECT_EQ(10u, wrapped.oplog_prune_chunk_batch_count);
    EXPECT_EQ(50u, wrapped.oplog_prune_max_batches_per_second);
    EXPECT_EQ(10u, service_config.oplog_prune_chunk_batch_count);
    EXPECT_EQ(50u, service_config.oplog_prune_max_batches_per_second);

    const auto built = MasterServiceConfig::builder()
                           .set_oplog_prune_chunk_batch_count(7)
                           .set_oplog_prune_max_batches_per_second(19)
                           .build();
    EXPECT_EQ(7u, built.oplog_prune_chunk_batch_count);
    EXPECT_EQ(19u, built.oplog_prune_max_batches_per_second);
}

TEST(MasterServiceConfigTest, OplogSnapshotDefaultsAndOverridesPropagate) {
    MasterConfig master_config{};
    EXPECT_FALSE(master_config.enable_oplog_snapshot);
    EXPECT_EQ(1000000u, master_config.snapshot_chunk_object_count);

    master_config.enable_oplog_snapshot = true;
    master_config.snapshot_chunk_object_count = 17;
    MasterServiceSupervisorConfig supervisor_config(master_config);
    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped_config);

    EXPECT_TRUE(service_config.enable_oplog_snapshot);
    EXPECT_EQ(17u, service_config.snapshot_chunk_object_count);
}

TEST(MasterServiceConfigTest,
     WeightImportTimeoutPropagatesThroughConfiguration) {
    MasterConfig master_config{};
    EXPECT_EQ(300'000u, master_config.weight_import_idle_timeout_ms);
    master_config.weight_import_idle_timeout_ms = 1234;
    MasterServiceSupervisorConfig supervisor_config(master_config);
    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped_config);
    EXPECT_EQ(1234u, service_config.weight_import_idle_timeout_ms);
    EXPECT_EQ(1234u, WrappedMasterServiceConfig(master_config, 1)
                         .weight_import_idle_timeout_ms);
    EXPECT_EQ(2345u, MasterServiceConfig::builder()
                         .set_weight_import_idle_timeout_ms(2345)
                         .build()
                         .weight_import_idle_timeout_ms);
}

TEST(MasterServiceConfigTest, ValidatesOplogSnapshotConfiguration) {
    MasterConfig config{};
    EXPECT_FALSE(ValidateBatchOpLogSnapshotConfig(config).has_value());

    config.enable_oplog_snapshot = true;
    EXPECT_TRUE(ValidateBatchOpLogSnapshotConfig(config).has_value());
    config.enable_oplog = true;
    config.enable_ha = true;
    config.ha_backend_type = "etcd";
    config.cluster_id = "snapshot-config-test";
    config.snapshot_object_store_type = "local";
    EXPECT_FALSE(ValidateBatchOpLogSnapshotConfig(config).has_value());

    config.ha_backend_type = "redis";
    EXPECT_TRUE(ValidateBatchOpLogSnapshotConfig(config).has_value());
    config.ha_backend_type = "etcd";

    config.snapshot_chunk_object_count = 0;
    EXPECT_TRUE(ValidateBatchOpLogSnapshotConfig(config).has_value());
    config.snapshot_chunk_object_count = 1;
    config.oplog_prune_chunk_batch_count = 0;
    EXPECT_TRUE(ValidateBatchOpLogSnapshotConfig(config).has_value());
    config.oplog_prune_chunk_batch_count = 10;
    config.oplog_prune_max_batches_per_second = 0;
    EXPECT_TRUE(ValidateBatchOpLogSnapshotConfig(config).has_value());
    config.oplog_prune_max_batches_per_second = 50;
    config.snapshot_object_store_type.clear();
    EXPECT_TRUE(ValidateBatchOpLogSnapshotConfig(config).has_value());
}

TEST(MasterServiceConfigTest, OplogEnablementPropagatesToServingConfig) {
    MasterConfig master_config{};
    master_config.enable_oplog = true;
    MasterServiceSupervisorConfig supervisor_config(master_config);

    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped_config);

    EXPECT_TRUE(supervisor_config.enable_oplog);
    EXPECT_TRUE(wrapped_config.enable_oplog);
    EXPECT_TRUE(service_config.enable_oplog);
}

TEST(MasterServiceConfigTest, WeightCapabilityConfirmationPropagates) {
    MasterConfig master_config{};
    EXPECT_FALSE(master_config.weight_management_oplog_capability_confirmed);
    EXPECT_FALSE(
        MasterServiceConfig{}.weight_management_oplog_capability_confirmed);
    master_config.weight_management_oplog_capability_confirmed = true;
    MasterServiceSupervisorConfig supervisor_config(master_config);
    WrappedMasterServiceConfig wrapped_config(supervisor_config, 1);
    MasterServiceConfig service_config(wrapped_config);
    EXPECT_TRUE(supervisor_config.weight_management_oplog_capability_confirmed);
    EXPECT_TRUE(wrapped_config.weight_management_oplog_capability_confirmed);
    EXPECT_TRUE(service_config.weight_management_oplog_capability_confirmed);
    const auto built =
        MasterServiceConfig::builder()
            .set_weight_management_oplog_capability_confirmed(true)
            .build();
    EXPECT_TRUE(built.weight_management_oplog_capability_confirmed);
}

TEST(MasterServiceConfigTest, EvictionWorkerThreadsPropagates) {
    EXPECT_EQ(DEFAULT_EVICTION_WORKER_THREADS,
              MasterServiceConfig{}.eviction_worker_threads);
    EXPECT_EQ(DEFAULT_EVICTION_WORKER_THREADS,
              MasterServiceConfig::builder().build().eviction_worker_threads);
    EXPECT_EQ(8u, MasterServiceConfig::builder()
                      .set_eviction_worker_threads(8)
                      .build()
                      .eviction_worker_threads);

    MasterConfig master_config{};
    EXPECT_EQ(DEFAULT_EVICTION_WORKER_THREADS,
              master_config.eviction_worker_threads);
    master_config.eviction_worker_threads = 8;
    const WrappedMasterServiceConfig from_master(master_config, 1);
    const MasterServiceSupervisorConfig supervisor_config(master_config);
    const WrappedMasterServiceConfig from_supervisor(supervisor_config, 1);

    EXPECT_EQ(8u, supervisor_config.eviction_worker_threads);
    EXPECT_EQ(8u, from_master.eviction_worker_threads);
    EXPECT_EQ(8u, from_supervisor.eviction_worker_threads);
    EXPECT_EQ(8u, MasterServiceConfig(from_master).eviction_worker_threads);
    EXPECT_EQ(8u, MasterServiceConfig(from_supervisor).eviction_worker_threads);
}

TEST(MasterServiceConfigTest, OffloadOrderedBucketsPropagates) {
    EXPECT_FALSE(MasterConfig{}.offload_ordered_buckets);
    EXPECT_FALSE(MasterServiceConfig{}.offload_config.offload_ordered_buckets);

    MasterConfig master_config{};
    master_config.offload_ordered_buckets = true;
    const WrappedMasterServiceConfig from_master(master_config, 1);
    const MasterServiceSupervisorConfig supervisor_config(master_config);
    const WrappedMasterServiceConfig from_supervisor(supervisor_config, 1);

    EXPECT_TRUE(supervisor_config.offload_ordered_buckets);
    EXPECT_TRUE(from_master.offload_ordered_buckets);
    EXPECT_TRUE(from_supervisor.offload_ordered_buckets);
    EXPECT_TRUE(MasterServiceConfig(from_master)
                    .offload_config.offload_ordered_buckets);
    EXPECT_TRUE(MasterServiceConfig(from_supervisor)
                    .offload_config.offload_ordered_buckets);
}

TEST(MasterServiceConfigTest, MetricsBootstrapConfigPropagatesToSupervisor) {
    MasterConfig master_config{};
    master_config.metrics = {
        .enabled = false,
        .port = 65535,
        .host = "127.0.0.7",
    };

    const MasterServiceSupervisorConfig supervisor_config(master_config);
    const auto metrics = supervisor_config.metrics.Get();

    EXPECT_FALSE(metrics.enabled);
    EXPECT_EQ(metrics.port, 65535u);
    EXPECT_EQ(metrics.host, "127.0.0.7");
}

TEST(MasterServiceConfigTest, HandlerWorkerThreadNumPropagatesToSupervisor) {
    EXPECT_EQ(0u, MasterServiceSupervisorConfig{}.handler_worker_thread_num);

    MasterConfig master_config{};
    master_config.handler_worker_thread_num = 7;
    const MasterServiceSupervisorConfig supervisor_config(master_config);

    EXPECT_EQ(7u, supervisor_config.handler_worker_thread_num);
}

TEST(MasterServiceConfigTest,
     MetricsBootstrapConfigPreservesWrappedCompatibility) {
    MasterConfig master_config{};
    master_config.metrics = {
        .enabled = false,
        .port = 65535,
        .host = "127.0.0.8",
    };

    const WrappedMasterServiceConfig from_master(master_config, 1);
    const MasterServiceSupervisorConfig supervisor_config(master_config);
    const WrappedMasterServiceConfig from_supervisor(supervisor_config, 1);

    EXPECT_FALSE(from_master.enable_metric_reporting);
    EXPECT_EQ(from_master.http_port, UINT16_MAX);
    EXPECT_FALSE(from_supervisor.enable_metric_reporting);
    EXPECT_EQ(from_supervisor.http_port, UINT16_MAX);
}

TEST(MasterServiceConfigTest, KvcsProbeDefaultsAndAllServingPathsPropagate) {
    MasterConfig master{};
    EXPECT_EQ(master.kvcs_probe_batch_size, 4096);
    EXPECT_EQ(master.kvcs_probe_keys_per_second, 10000);
    EXPECT_EQ(master.kvcs_probe_timeout_ms, 5000);
    EXPECT_EQ(master.kvcs_probe_max_retries, 2);
    const auto defaults = MasterServiceConfig::builder().build();
    EXPECT_EQ(defaults.kvcs_probe_batch_size, 4096);
    EXPECT_EQ(defaults.kvcs_probe_keys_per_second, 10000);
    EXPECT_EQ(defaults.kvcs_probe_timeout_ms, 5000);
    EXPECT_EQ(defaults.kvcs_probe_max_retries, 2);
    master.kvcs_probe_batch_size = 17;
    master.kvcs_probe_keys_per_second = 12345;
    master.kvcs_probe_timeout_ms = 2345;
    master.kvcs_probe_max_retries = 3;
    const MasterServiceSupervisorConfig supervisor(master);
    const WrappedMasterServiceConfig direct(master, 1), ha(supervisor, 2);
    const MasterServiceConfig direct_service(direct), ha_service(ha);
    const auto built = MasterServiceConfig::builder()
                           .set_kvcs_probe_batch_size(17)
                           .set_kvcs_probe_keys_per_second(12345)
                           .set_kvcs_probe_timeout_ms(2345)
                           .set_kvcs_probe_max_retries(3)
                           .build();
    EXPECT_EQ(supervisor.kvcs_probe_batch_size, 17);
    EXPECT_EQ(supervisor.kvcs_probe_keys_per_second, 12345);
    EXPECT_EQ(supervisor.kvcs_probe_timeout_ms, 2345);
    EXPECT_EQ(supervisor.kvcs_probe_max_retries, 3);
    for (const auto* config : {&direct_service, &ha_service, &built}) {
        EXPECT_EQ(config->kvcs_probe_batch_size, 17);
        EXPECT_EQ(config->kvcs_probe_keys_per_second, 12345);
        EXPECT_EQ(config->kvcs_probe_timeout_ms, 2345);
        EXPECT_EQ(config->kvcs_probe_max_retries, 3);
    }
}

TEST(MasterServiceConfigTest, KvcsProbeStrictBoundariesAndNegativeValues) {
    EXPECT_NO_THROW(ValidateKvcsProbeConfig(1, 1, 1, 0));
    EXPECT_NO_THROW(ValidateKvcsProbeConfig(4096, 1000000, 30000, 10));
    for (const auto value :
         {INT64_MIN, int64_t{-1}, int64_t{0}, int64_t{4097}, INT64_MAX}) {
        EXPECT_THROW(MasterServiceConfig::builder()
                         .set_kvcs_probe_batch_size(value)
                         .build(),
                     std::invalid_argument);
    }
    for (const auto value :
         {INT64_MIN, int64_t{-1}, int64_t{0}, int64_t{1000001}, INT64_MAX}) {
        EXPECT_THROW(MasterServiceConfig::builder()
                         .set_kvcs_probe_keys_per_second(value)
                         .build(),
                     std::invalid_argument);
    }
    for (const auto value :
         {INT64_MIN, int64_t{-1}, int64_t{0}, int64_t{30001}, INT64_MAX}) {
        EXPECT_THROW(MasterServiceConfig::builder()
                         .set_kvcs_probe_timeout_ms(value)
                         .build(),
                     std::invalid_argument);
    }
    for (const auto value : {INT64_MIN, int64_t{-1}, int64_t{11}, INT64_MAX}) {
        EXPECT_THROW(MasterServiceConfig::builder()
                         .set_kvcs_probe_max_retries(value)
                         .build(),
                     std::invalid_argument);
    }
    MasterConfig master{};
    master.kvcs_probe_batch_size = 0;
    EXPECT_THROW((MasterServiceSupervisorConfig(master)),
                 std::invalid_argument);
    EXPECT_THROW((WrappedMasterServiceConfig(master, 1)),
                 std::invalid_argument);
    WrappedMasterServiceConfig wrapped;
    wrapped.default_kv_lease_ttl = 0;
    wrapped.kvcs_probe_max_retries = 11;
    EXPECT_THROW((MasterServiceConfig(wrapped)), std::invalid_argument);
}

TEST_F(MetricsBootstrapConfigTest, KvcsProbeFileValuesPropagateAndValidate) {
    for (const auto& extension : {".yaml", ".json"}) {
        const auto file = LoadConfig(
            extension,
            std::string(extension) == ".yaml"
                ? "kvcs_probe_batch_size: 4096\nkvcs_probe_keys_per_second: "
                  "12345\n"
                  "kvcs_probe_timeout_ms: 30000\nkvcs_probe_max_retries: 0\n"
                : R"({"kvcs_probe_batch_size":4096,"kvcs_probe_keys_per_second":12345,"kvcs_probe_timeout_ms":30000,"kvcs_probe_max_retries":0})");
        MasterConfig master{};
        file->GetInt64("kvcs_probe_batch_size", &master.kvcs_probe_batch_size);
        file->GetInt64("kvcs_probe_keys_per_second",
                       &master.kvcs_probe_keys_per_second);
        file->GetInt64("kvcs_probe_timeout_ms", &master.kvcs_probe_timeout_ms);
        file->GetInt64("kvcs_probe_max_retries",
                       &master.kvcs_probe_max_retries);
        const MasterServiceSupervisorConfig supervisor(master);
        const MasterServiceConfig service(
            WrappedMasterServiceConfig(supervisor, 1));
        EXPECT_EQ(service.kvcs_probe_batch_size, 4096);
        EXPECT_EQ(service.kvcs_probe_keys_per_second, 12345);
        EXPECT_EQ(service.kvcs_probe_timeout_ms, 30000);
        EXPECT_EQ(service.kvcs_probe_max_retries, 0);
    }
    const auto invalid =
        LoadConfig(".yaml", "kvcs_probe_keys_per_second: -1\n");
    MasterConfig master{};
    invalid->GetInt64("kvcs_probe_keys_per_second",
                      &master.kvcs_probe_keys_per_second);
    EXPECT_THROW(ValidateKvcsProbeConfig(master), std::invalid_argument);
}

}  // namespace mooncake::test
