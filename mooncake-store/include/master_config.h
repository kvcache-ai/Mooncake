#pragma once

#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>

#include <glog/logging.h>

#include "config/distributed_storage_config.h"
#include "config/metrics_bootstrap_config.h"
#include "config/offload_config.h"
#include "config/rpc_protocol_config.h"
#include "config_helper.h"
#include "ha/ha_types.h"
#include "ha/oplog/oplog_batch_config.h"
#include "types.h"

namespace mooncake {

inline constexpr uint64_t DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND = 64;
inline constexpr uint64_t DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND = 1ULL
                                                                         << 30;

// Allowed range of ha_leader_lease_ttl_sec.
inline constexpr int64_t kMinHaLeaderLeaseTtlSec = 2;
inline constexpr int64_t kMaxHaLeaderLeaseTtlSec = 60;

// Legacy CLI flag defaults shared with deprecated --port / --max_threads.
inline constexpr int32_t kDefaultMasterLegacyPort = 50051;
inline constexpr int32_t kDefaultMasterLegacyMaxThreads = 16;

struct ClientLivenessConfigSource {
    std::optional<int64_t> active_ttl_sec;
    std::optional<int64_t> legacy_ttl_sec;
    std::optional<int64_t> suspicion_ttl_sec;
};

struct ResolvedClientLivenessConfig {
    int64_t active_ttl_sec;
    int64_t suspicion_ttl_sec;
    bool config_active_conflict;
    bool command_line_active_conflict;
};

inline ResolvedClientLivenessConfig ResolveClientLivenessConfig(
    const ClientLivenessConfigSource& config_file,
    const ClientLivenessConfigSource& command_line,
    int64_t default_active_ttl_sec = DEFAULT_CLIENT_LIVE_TTL_SEC,
    int64_t default_suspicion_ttl_sec = DEFAULT_CLIENT_SUSPICION_TTL_SEC) {
    const auto validate_source = [](const ClientLivenessConfigSource& source) {
        for (const auto value : {source.active_ttl_sec, source.legacy_ttl_sec,
                                 source.suspicion_ttl_sec}) {
            if (value.has_value() && *value <= 0) {
                throw std::invalid_argument(
                    "Client liveness TTLs must be positive");
            }
        }
    };
    validate_source(config_file);
    validate_source(command_line);
    if (default_active_ttl_sec <= 0 || default_suspicion_ttl_sec <= 0) {
        throw std::invalid_argument(
            "Default Client liveness TTLs must be positive");
    }

    const bool config_conflict =
        config_file.active_ttl_sec.has_value() &&
        config_file.legacy_ttl_sec.has_value() &&
        config_file.active_ttl_sec != config_file.legacy_ttl_sec;
    const bool command_line_conflict =
        command_line.active_ttl_sec.has_value() &&
        command_line.legacy_ttl_sec.has_value() &&
        command_line.active_ttl_sec != command_line.legacy_ttl_sec;

    const int64_t config_active = config_file.active_ttl_sec.value_or(
        config_file.legacy_ttl_sec.value_or(default_active_ttl_sec));
    const int64_t active = command_line.active_ttl_sec.value_or(
        command_line.legacy_ttl_sec.value_or(config_active));
    const bool active_explicitly_configured =
        command_line.active_ttl_sec.has_value() ||
        command_line.legacy_ttl_sec.has_value() ||
        config_file.active_ttl_sec.has_value() ||
        config_file.legacy_ttl_sec.has_value();
    const int64_t suspicion = command_line.suspicion_ttl_sec.value_or(
        config_file.suspicion_ttl_sec.value_or(
            active_explicitly_configured ? active : default_suspicion_ttl_sec));

    return {
        .active_ttl_sec = active,
        .suspicion_ttl_sec = suspicion,
        .config_active_conflict = config_conflict,
        .command_line_active_conflict = command_line_conflict,
    };
}

// Forwarded to the HA serve phase via MasterServiceSupervisorConfig.
class HttpMetadataServer;

inline std::string ResolveConfiguredHABackendConnstring(
    std::string_view ha_backend_type, std::string_view ha_backend_connstring,
    std::string_view etcd_endpoints) {
    if (!ha_backend_connstring.empty()) {
        return std::string(ha_backend_connstring);
    }
    if (ha_backend_type == "etcd") {
        return std::string(etcd_endpoints);
    }
    return {};
}

// Domain sub-configurations composed into MasterConfig (single startup config
// model; no redundant raw/resolved shadow fields).
struct MasterRpcConfig {
    uint32_t port = static_cast<uint32_t>(kDefaultMasterLegacyPort);
    uint32_t thread_num = 0;
    uint32_t handler_worker_thread_num = 0;
    std::string address = "0.0.0.0";
    std::string interface_name;
    int32_t conn_timeout_seconds = 0;
    bool enable_tcp_no_delay = true;
    RpcProtocolConfig protocol{};
};

struct MasterMetricsConfig {
    MetricsBootstrapConfig bootstrap{};
    std::string key_groups;
};

struct MasterHaConfig {
    bool enable_ha = false;
    std::string backend_type = "etcd";
    std::string backend_connstring;
    uint32_t redis_expected_replicas_per_shard = 0;
    int64_t leader_lease_ttl_sec = DEFAULT_MASTER_VIEW_LEASE_TTL_SEC;
    std::string etcd_endpoints;
    int32_t etcd_max_send_message_bytes = 2 * 1024 * 1024;
    std::string cluster_id = DEFAULT_CLUSTER_ID;
    std::string pod_name;
    std::string pod_namespace;
};

struct MasterOpLogConfig {
    bool enable_oplog = false;
    bool weight_management_capability_confirmed = false;
    bool enable_snapshot = false;
    uint64_t snapshot_chunk_object_count = 1000000;
    uint64_t snapshot_interval_seconds = DEFAULT_SNAPSHOT_INTERVAL_SEC;
    std::string snapshot_object_store_type;
    int poll_interval_ms = 1000;
    uint32_t batch_max_entries = 1024;
    uint32_t standby_max_batches_per_poll =
        kDefaultOpLogStandbyMaxBatchesPerPoll;
    uint32_t batch_retry_timeout_sec = 180;
    uint64_t prune_chunk_batch_count = 10;
    uint64_t prune_max_batches_per_second = 50;
};

struct MasterHttpMetadataConfig {
    bool enable_server = false;
    uint32_t port = 8080;
    std::string host = "0.0.0.0";
    bool enable_cleanup_on_timeout = false;
    std::string remote_url;
    std::string prefix = "mooncake/";
};

struct MasterLeaseConfig {
    int64_t client_active_ttl_sec = DEFAULT_CLIENT_LIVE_TTL_SEC;
    int64_t client_suspicion_ttl_sec = DEFAULT_CLIENT_SUSPICION_TTL_SEC;
    uint64_t default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    uint64_t default_kv_soft_pin_ttl = DEFAULT_KV_SOFT_PIN_TTL_MS;
    uint64_t max_kv_soft_pin_ttl = DEFAULT_MAX_KV_SOFT_PIN_TTL_MS;
    uint64_t put_start_discard_timeout_sec = DEFAULT_PUT_START_DISCARD_TIMEOUT;
    uint64_t put_start_release_timeout_sec = DEFAULT_PUT_START_RELEASE_TIMEOUT;
};

struct MasterStorageConfig {
    BufferAllocatorType memory_allocator = BufferAllocatorType::OFFSET;
    AllocationStrategyType allocation_strategy = AllocationStrategyType::RANDOM;
    bool enable_cxl = false;
    std::string cxl_path = DEFAULT_CXL_PATH;
    size_t cxl_size = DEFAULT_CXL_SIZE;
    std::string root_fs_dir = DEFAULT_ROOT_FS_DIR;
    int64_t global_file_segment_size = DEFAULT_GLOBAL_FILE_SEGMENT_SIZE;
    bool enable_disk_eviction = true;
    uint64_t quota_bytes = 0;
    bool enable_multi_tenants = false;
    std::string tenant_quota_connector_type = "file";
    std::string tenant_quota_connector_uri;
    bool dfs_enabled = false;
    DistributedStorageConfig distributed_storage{};
};

struct MasterEvictionConfig {
    bool allow_evict_soft_pinned_objects =
        DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS;
    // KIND=CONTROL list. Empty leaves every KV cache kind on NORMAL eviction.
    // Kinds: UNSPECIFIED, FULL, SWA, DSA, INDEXER, MLA, MAMBA, LINEAR.
    // Controls: NORMAL, DEFER, PROTECT.
    std::string kv_cache_kind_evict;
    double eviction_ratio = DEFAULT_EVICTION_RATIO;
    double eviction_high_watermark_ratio =
        DEFAULT_EVICTION_HIGH_WATERMARK_RATIO;
    double tenant_eviction_high_watermark_ratio =
        DEFAULT_TENANT_EVICTION_HIGH_WATERMARK_RATIO;
    uint32_t eviction_worker_threads = DEFAULT_EVICTION_WORKER_THREADS;
    double nof_eviction_ratio = DEFAULT_NOF_EVICTION_RATIO;
    double nof_eviction_high_watermark_ratio =
        DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO;
    int64_t nof_heartbeat_interval_sec = DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC;
    uint32_t nof_heartbeat_probe_timeout_ms =
        DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS;
    uint32_t nof_heartbeat_failures_threshold =
        DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD;
};

struct MasterOffloadAndPromotionConfig {
    OffloadConfig offload{};
    bool promotion_on_hit = false;
    uint32_t promotion_admission_threshold = 2;
    uint32_t promotion_queue_limit = 50000;
    uint32_t promotion_max_per_heartbeat = 1;

    bool EffectivePromotionOnHit() const {
        return offload.enable_offload && promotion_on_hit;
    }
};

struct MasterDynamicReplicationConfig {
    std::string mode = "off";
    uint32_t heat_window_seconds = 10;
    double admission_qps_threshold = 0.8;
    size_t max_memory_replicas = 2;
};

struct MasterWeightConfig {
    uint64_t migration_max_members_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND;
    uint64_t migration_max_bytes_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND;
    uint64_t import_idle_timeout_ms = 5 * 60 * 1000;
};

struct MasterKvEventsConfig {
    bool enable = false;
    std::string bind_endpoint;
    std::string model_name;
    std::string backend_id;
    std::string tenant_id = "default";
    std::string additional_salt;
    std::string lora_name;
    uint32_t block_size = 0;
    uint32_t dp_rank = 0;
    bool emit_legacy_compat = true;
    bool emit_object_key = true;
    uint32_t queue_capacity = 65536;
};

struct TaskManagerConfig {
    uint32_t max_total_finished_tasks = DEFAULT_MAX_TOTAL_FINISHED_TASKS;
    uint32_t max_total_pending_tasks = DEFAULT_MAX_TOTAL_PENDING_TASKS;
    uint32_t max_total_processing_tasks = DEFAULT_MAX_TOTAL_PROCESSING_TASKS;
    uint64_t pending_task_timeout_sec = DEFAULT_PENDING_TASK_TIMEOUT_SEC;
    uint64_t processing_task_timeout_sec = DEFAULT_PROCESSING_TASK_TIMEOUT_SEC;
    uint32_t max_retry_attempts = DEFAULT_MAX_RETRY_ATTEMPTS;
};

// Frozen, validated configuration for the master server, organized by domain.
struct MasterConfig {
    MasterRpcConfig rpc{};
    MasterMetricsConfig metrics{};
    MasterHaConfig ha{};
    MasterOpLogConfig oplog{};
    MasterHttpMetadataConfig http_metadata{};
    MasterLeaseConfig lease{};
    MasterStorageConfig storage{};
    MasterEvictionConfig eviction{};
    MasterOffloadAndPromotionConfig offload_and_promotion{};
    MasterDynamicReplicationConfig dynamic_replication{};
    MasterWeightConfig weight{};
    MasterKvEventsConfig kv_events{};
    TaskManagerConfig tasks{};

    bool EffectiveEnableOpLog() const {
        return ha.enable_ha && oplog.enable_oplog &&
               ha::HaBackendSupportsOpLog(ha.backend_type);
    }
};

// Supervisor runtime configuration composed directly over MasterConfig.
struct MasterServiceSupervisorConfig {
    MasterConfig master{};
    std::string local_hostname;
    HttpMetadataServer* http_metadata_server = nullptr;
    // Set when built from a resolved startup MasterConfig so supervisor and
    // MasterService consume startup-frozen env snapshots without re-reading
    // Environ::Process().
    bool has_frozen_env = false;

    MasterServiceSupervisorConfig() = default;

    explicit MasterServiceSupervisorConfig(
        const MasterConfig& config,
        HttpMetadataServer* metadata_server_ptr = nullptr)
        : master(config),
          local_hostname(config.rpc.address + ":" +
                         std::to_string(config.rpc.port)),
          http_metadata_server(metadata_server_ptr),
          has_frozen_env(true) {
        master.ha.backend_connstring = ResolveConfiguredHABackendConnstring(
            master.ha.backend_type, master.ha.backend_connstring,
            master.ha.etcd_endpoints);
        validate();
    }

    void validate() const { master.offload_and_promotion.offload.Validate(); }
};

// WrappedMasterService configuration composed directly over MasterConfig.
struct WrappedMasterServiceConfig {
    MasterConfig master{};
    ViewVersionId view_version = 0;
    bool has_frozen_env = false;

    WrappedMasterServiceConfig() = default;

    WrappedMasterServiceConfig(const MasterConfig& config,
                               ViewVersionId view_version_param)
        : master(config),
          view_version(view_version_param),
          has_frozen_env(true) {
        master.ha.backend_connstring = ResolveConfiguredHABackendConnstring(
            master.ha.backend_type, master.ha.backend_connstring,
            master.ha.etcd_endpoints);
    }

    // From MasterServiceSupervisorConfig, enable_ha is set to true.
    WrappedMasterServiceConfig(const MasterServiceSupervisorConfig& config,
                               ViewVersionId view_version_param)
        : master(config.master),
          view_version(view_version_param),
          has_frozen_env(config.has_frozen_env) {
        master.ha.enable_ha = true;
        master.ha.backend_connstring = ResolveConfiguredHABackendConnstring(
            master.ha.backend_type, master.ha.backend_connstring,
            master.ha.etcd_endpoints);
    }
};
// Forward declarations
class MasterServiceConfig;

// Builder class for MasterServiceConfig
class MasterServiceConfigBuilder {
   private:
    uint64_t default_kv_lease_ttl_ = DEFAULT_DEFAULT_KV_LEASE_TTL;
    uint64_t default_kv_soft_pin_ttl_ = DEFAULT_KV_SOFT_PIN_TTL_MS;
    uint64_t max_kv_soft_pin_ttl_ = DEFAULT_MAX_KV_SOFT_PIN_TTL_MS;
    uint64_t weight_migration_max_members_per_round_ =
        DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND;
    uint64_t weight_migration_max_bytes_per_round_ =
        DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND;
    bool allow_evict_soft_pinned_objects_ =
        DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS;
    double eviction_ratio_ = DEFAULT_EVICTION_RATIO;
    double eviction_high_watermark_ratio_ =
        DEFAULT_EVICTION_HIGH_WATERMARK_RATIO;
    double tenant_eviction_high_watermark_ratio_ =
        DEFAULT_TENANT_EVICTION_HIGH_WATERMARK_RATIO;
    uint32_t eviction_worker_threads_ = DEFAULT_EVICTION_WORKER_THREADS;
    double nof_eviction_ratio_ = DEFAULT_NOF_EVICTION_RATIO;
    double nof_eviction_high_watermark_ratio_ =
        DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO;
    ViewVersionId view_version_ = 0;
    int64_t client_active_ttl_sec_ = DEFAULT_CLIENT_LIVE_TTL_SEC;
    bool client_active_ttl_explicitly_set_ = false;
    std::optional<int64_t> client_suspicion_ttl_sec_;
    int64_t nof_heartbeat_interval_sec_ = DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC;
    uint32_t nof_heartbeat_probe_timeout_ms_ =
        DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS;
    uint32_t nof_heartbeat_failures_threshold_ =
        DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD;
    bool enable_ha_ = false;
    bool enable_offload_ = false;
    std::string ha_backend_type_ = "etcd";
    std::string ha_backend_connstring_;
    uint32_t ha_redis_expected_replicas_per_shard_ = 0;
    // OpLog store configuration
    bool enable_oplog_ = false;
    bool weight_management_oplog_capability_confirmed_ = false;
    uint64_t weight_import_idle_timeout_ms_ = 5 * 60 * 1000;
    bool enable_oplog_snapshot_ = false;
    uint64_t snapshot_chunk_object_count_ = 1000000;
    uint64_t oplog_prune_chunk_batch_count_ = 10;
    uint64_t oplog_prune_max_batches_per_second_ = 50;
    int oplog_poll_interval_ms_ = 1000;
    uint32_t oplog_batch_max_entries_ = 1024;
    uint32_t oplog_standby_max_batches_per_poll_ =
        kDefaultOpLogStandbyMaxBatchesPerPoll;
    uint64_t restore_repair_durable_timeout_ms_ =
        DEFAULT_RESTORE_REPAIR_DURABLE_TIMEOUT_MS;
    std::string cluster_id_ = DEFAULT_CLUSTER_ID;
    std::string root_fs_dir_ = DEFAULT_ROOT_FS_DIR;
    int64_t global_file_segment_size_ = DEFAULT_GLOBAL_FILE_SEGMENT_SIZE;
    BufferAllocatorType memory_allocator_ = BufferAllocatorType::OFFSET;
    AllocationStrategyType allocation_strategy_type_ =
        AllocationStrategyType::RANDOM;
    bool enable_disk_eviction_ = true;
    uint64_t quota_bytes_ = 0;
    bool enable_multi_tenants_ = false;
    std::string tenant_quota_connector_type_ = "file";
    std::string tenant_quota_connector_uri_;
    uint64_t put_start_discard_timeout_sec_ = DEFAULT_PUT_START_DISCARD_TIMEOUT;
    uint64_t put_start_release_timeout_sec_ = DEFAULT_PUT_START_RELEASE_TIMEOUT;
    uint64_t snapshot_interval_seconds_ = DEFAULT_SNAPSHOT_INTERVAL_SEC;
    std::string snapshot_object_store_type_;
    std::string kv_cache_kind_evict_;
    uint32_t max_total_finished_tasks_ = DEFAULT_MAX_TOTAL_FINISHED_TASKS;
    uint32_t max_total_pending_tasks_ = DEFAULT_MAX_TOTAL_PENDING_TASKS;
    uint32_t max_total_processing_tasks_ = DEFAULT_MAX_TOTAL_PROCESSING_TASKS;
    uint64_t pending_task_timeout_sec_ = DEFAULT_PENDING_TASK_TIMEOUT_SEC;
    uint64_t processing_task_timeout_sec_ = DEFAULT_PROCESSING_TASK_TIMEOUT_SEC;
    uint32_t max_retry_attempts_ = DEFAULT_MAX_RETRY_ATTEMPTS;

    std::string cxl_path_ = DEFAULT_CXL_PATH;
    size_t cxl_size_ = DEFAULT_CXL_SIZE;
    bool enable_cxl_ = false;

   public:
    MasterServiceConfigBuilder() = default;

    MasterServiceConfigBuilder& set_default_kv_lease_ttl(uint64_t ttl) {
        default_kv_lease_ttl_ = ttl;
        return *this;
    }

    MasterServiceConfigBuilder& set_default_kv_soft_pin_ttl(uint64_t ttl) {
        default_kv_soft_pin_ttl_ = ttl;
        return *this;
    }

    MasterServiceConfigBuilder& set_max_kv_soft_pin_ttl(uint64_t ttl) {
        max_kv_soft_pin_ttl_ = ttl;
        return *this;
    }

    MasterServiceConfigBuilder& set_weight_migration_max_members_per_round(
        uint64_t max_members) {
        weight_migration_max_members_per_round_ = max_members;
        return *this;
    }

    MasterServiceConfigBuilder& set_weight_migration_max_bytes_per_round(
        uint64_t max_bytes) {
        weight_migration_max_bytes_per_round_ = max_bytes;
        return *this;
    }

    MasterServiceConfigBuilder& set_allow_evict_soft_pinned_objects(
        bool allow) {
        allow_evict_soft_pinned_objects_ = allow;
        return *this;
    }

    MasterServiceConfigBuilder& set_kv_cache_kind_evict(std::string policy) {
        kv_cache_kind_evict_ = std::move(policy);
        return *this;
    }

    MasterServiceConfigBuilder& set_eviction_ratio(double ratio) {
        eviction_ratio_ = ratio;
        return *this;
    }

    MasterServiceConfigBuilder& set_eviction_high_watermark_ratio(
        double ratio) {
        eviction_high_watermark_ratio_ = ratio;
        return *this;
    }

    MasterServiceConfigBuilder& set_tenant_eviction_high_watermark_ratio(
        double ratio) {
        tenant_eviction_high_watermark_ratio_ = ratio;
        return *this;
    }

    MasterServiceConfigBuilder& set_eviction_worker_threads(uint32_t threads) {
        eviction_worker_threads_ = threads;
        return *this;
    }

    MasterServiceConfigBuilder& set_nof_eviction_ratio(double ratio) {
        nof_eviction_ratio_ = ratio;
        return *this;
    }

    MasterServiceConfigBuilder& set_nof_eviction_high_watermark_ratio(
        double ratio) {
        nof_eviction_high_watermark_ratio_ = ratio;
        return *this;
    }

    MasterServiceConfigBuilder& set_view_version(ViewVersionId version) {
        view_version_ = version;
        return *this;
    }

    MasterServiceConfigBuilder& set_client_live_ttl_sec(int64_t ttl) {
        client_active_ttl_sec_ = ttl;
        client_active_ttl_explicitly_set_ = true;
        return *this;
    }

    MasterServiceConfigBuilder& set_client_active_ttl_sec(int64_t ttl) {
        client_active_ttl_sec_ = ttl;
        client_active_ttl_explicitly_set_ = true;
        return *this;
    }

    MasterServiceConfigBuilder& set_client_suspicion_ttl_sec(int64_t ttl) {
        client_suspicion_ttl_sec_ = ttl;
        return *this;
    }

    MasterServiceConfigBuilder& set_nof_heartbeat_interval_sec(int64_t ttl) {
        nof_heartbeat_interval_sec_ = ttl;
        return *this;
    }

    MasterServiceConfigBuilder& set_nof_heartbeat_probe_timeout_ms(
        uint32_t timeout_ms) {
        nof_heartbeat_probe_timeout_ms_ = timeout_ms;
        return *this;
    }

    MasterServiceConfigBuilder& set_nof_heartbeat_failures_threshold(
        uint32_t threshold) {
        nof_heartbeat_failures_threshold_ = threshold;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_ha(bool enable) {
        enable_ha_ = enable;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_offload(bool enable) {
        enable_offload_ = enable;
        return *this;
    }

    MasterServiceConfigBuilder& set_ha_backend_type(
        const std::string& backend_type) {
        ha_backend_type_ = backend_type;
        return *this;
    }

    MasterServiceConfigBuilder& set_ha_redis_expected_replicas_per_shard(
        uint32_t replicas) {
        ha_redis_expected_replicas_per_shard_ = replicas;
        return *this;
    }

    MasterServiceConfigBuilder& set_ha_backend_connstring(
        const std::string& connstring) {
        ha_backend_connstring_ = connstring;
        return *this;
    }

    MasterServiceConfigBuilder& set_weight_import_idle_timeout_ms(
        uint64_t timeout_ms) {
        weight_import_idle_timeout_ms_ = timeout_ms;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_oplog(bool enable) {
        enable_oplog_ = enable;
        return *this;
    }

    MasterServiceConfigBuilder&
    set_weight_management_oplog_capability_confirmed(bool confirmed) {
        weight_management_oplog_capability_confirmed_ = confirmed;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_oplog_snapshot(bool enable) {
        enable_oplog_snapshot_ = enable;
        return *this;
    }

    MasterServiceConfigBuilder& set_snapshot_chunk_object_count(
        uint64_t count) {
        snapshot_chunk_object_count_ = count;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_prune_chunk_batch_count(
        uint64_t count) {
        oplog_prune_chunk_batch_count_ = count;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_prune_max_batches_per_second(
        uint64_t rate) {
        oplog_prune_max_batches_per_second_ = rate;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_poll_interval_ms(int interval_ms) {
        oplog_poll_interval_ms_ = interval_ms;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_batch_max_entries(uint32_t entries) {
        oplog_batch_max_entries_ = entries;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_standby_max_batches_per_poll(
        uint32_t batches) {
        oplog_standby_max_batches_per_poll_ = batches;
        return *this;
    }

    MasterServiceConfigBuilder& set_restore_repair_durable_timeout_ms(
        uint64_t timeout_ms) {
        restore_repair_durable_timeout_ms_ = timeout_ms;
        return *this;
    }

    MasterServiceConfigBuilder& set_cluster_id(const std::string& id) {
        cluster_id_ = id;
        return *this;
    }

    MasterServiceConfigBuilder& set_root_fs_dir(const std::string& dir) {
        root_fs_dir_ = dir;
        return *this;
    }

    MasterServiceConfigBuilder& set_global_file_segment_size(
        int64_t segment_size) {
        global_file_segment_size_ = segment_size;
        return *this;
    }

    MasterServiceConfigBuilder& set_memory_allocator(
        BufferAllocatorType allocator) {
        memory_allocator_ = allocator;
        return *this;
    }

    MasterServiceConfigBuilder& set_allocation_strategy_type(
        AllocationStrategyType type) {
        allocation_strategy_type_ = type;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_multi_tenants(bool enable) {
        enable_multi_tenants_ = enable;
        return *this;
    }

    MasterServiceConfigBuilder& set_tenant_quota_connector_type(
        const std::string& type) {
        tenant_quota_connector_type_ = type;
        return *this;
    }

    MasterServiceConfigBuilder& set_tenant_quota_connector_uri(
        const std::string& uri) {
        tenant_quota_connector_uri_ = uri;
        return *this;
    }

    MasterServiceConfigBuilder& set_put_start_discard_timeout_sec(
        uint64_t put_start_discard_timeout_sec) {
        put_start_discard_timeout_sec_ = put_start_discard_timeout_sec;
        return *this;
    }

    MasterServiceConfigBuilder& set_put_start_release_timeout_sec(
        uint64_t put_start_release_timeout_sec) {
        put_start_release_timeout_sec_ = put_start_release_timeout_sec;
        return *this;
    }

    MasterServiceConfigBuilder& set_snapshot_interval_seconds(
        uint64_t seconds) {
        snapshot_interval_seconds_ = seconds;
        return *this;
    }

    MasterServiceConfigBuilder& set_snapshot_object_store_type(
        const std::string& type) {
        snapshot_object_store_type_ = type;
        return *this;
    }

    MasterServiceConfigBuilder& set_max_total_finished_tasks(
        uint32_t max_total_finished_tasks) {
        max_total_finished_tasks_ = max_total_finished_tasks;
        return *this;
    }

    MasterServiceConfigBuilder& set_max_total_pending_tasks(
        uint32_t max_total_pending_tasks) {
        max_total_pending_tasks_ = max_total_pending_tasks;
        return *this;
    }

    MasterServiceConfigBuilder& set_max_total_processing_tasks(
        uint32_t max_total_processing_tasks) {
        max_total_processing_tasks_ = max_total_processing_tasks;
        return *this;
    }

    MasterServiceConfigBuilder& set_pending_task_timeout_sec(uint64_t sec) {
        pending_task_timeout_sec_ = sec;
        return *this;
    }

    MasterServiceConfigBuilder& set_processing_task_timeout_sec(uint64_t sec) {
        processing_task_timeout_sec_ = sec;
        return *this;
    }

    MasterServiceConfigBuilder& set_max_retry_attempts(
        uint32_t max_retry_attempts) {
        max_retry_attempts_ = max_retry_attempts;
        return *this;
    }

    MasterServiceConfigBuilder& set_cxl_path(const std::string& path) {
        cxl_path_ = path;
        return *this;
    }

    MasterServiceConfigBuilder& set_cxl_size(size_t size) {
        cxl_size_ = size;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_cxl(bool enable) {
        enable_cxl_ = enable;
        return *this;
    }

    MasterServiceConfig build() const;
};

// Configuration for Task manager
class MasterServiceConfig {
   public:
    // Parallel eviction workers. Callbacks that do not support concurrent
    // execution stay serial. Default 0 = ceil(filed keys / 16M), clamped
    // to [1, 64] each round; explicit counts [1, 64] override automatic sizing.
    // Set from the master's -eviction_worker_threads flag or config key.
    uint32_t eviction_worker_threads = DEFAULT_EVICTION_WORKER_THREADS;
    uint64_t default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    uint64_t default_kv_soft_pin_ttl = DEFAULT_KV_SOFT_PIN_TTL_MS;
    uint64_t max_kv_soft_pin_ttl = DEFAULT_MAX_KV_SOFT_PIN_TTL_MS;
    uint64_t weight_migration_max_members_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND;
    uint64_t weight_migration_max_bytes_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND;
    bool allow_evict_soft_pinned_objects =
        DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS;
    double eviction_ratio = DEFAULT_EVICTION_RATIO;
    double eviction_high_watermark_ratio =
        DEFAULT_EVICTION_HIGH_WATERMARK_RATIO;
    double tenant_eviction_high_watermark_ratio =
        DEFAULT_TENANT_EVICTION_HIGH_WATERMARK_RATIO;
    double nof_eviction_ratio = DEFAULT_NOF_EVICTION_RATIO;
    double nof_eviction_high_watermark_ratio =
        DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO;
    // Zero denotes a directly constructed, supervisor-unmanaged service;
    // HA supervisor serving paths always inject the acquired non-zero view.
    ViewVersionId view_version = 0;
    int64_t client_active_ttl_sec = DEFAULT_CLIENT_LIVE_TTL_SEC;
    int64_t client_suspicion_ttl_sec = DEFAULT_CLIENT_SUSPICION_TTL_SEC;
    int64_t nof_heartbeat_interval_sec = DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC;
    uint32_t nof_heartbeat_probe_timeout_ms =
        DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS;
    uint32_t nof_heartbeat_failures_threshold =
        DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD;
    bool enable_ha = false;
    OffloadConfig offload_config;
    bool promotion_on_hit = false;
    uint32_t promotion_admission_threshold = 2;
    uint32_t promotion_queue_limit = 50000;
    uint32_t promotion_max_per_heartbeat = 1;
    std::string dynamic_replication_mode = "off";
    uint32_t dynamic_replication_heat_window_seconds = 10;
    double dynamic_replication_admission_qps_threshold = 0.8;
    size_t dynamic_replication_max_memory_replicas = 2;
    bool enable_kv_events = false;
    std::string kv_events_bind_endpoint;
    std::string kv_events_model_name;
    std::string kv_events_backend_id;
    std::string kv_events_tenant_id = "default";
    std::string kv_events_additional_salt;
    std::string kv_events_lora_name;
    uint32_t kv_events_block_size = 0;
    uint32_t kv_events_dp_rank = 0;
    bool kv_events_emit_legacy_compat = true;
    bool kv_events_emit_object_key = true;
    uint32_t kv_events_queue_capacity = 65536;
    std::string ha_backend_type = "etcd";
    std::string ha_backend_connstring;
    uint32_t ha_redis_expected_replicas_per_shard = 0;
    // OpLog store configuration
    bool enable_oplog = false;
    bool weight_management_oplog_capability_confirmed = false;
    uint64_t weight_import_idle_timeout_ms = 5 * 60 * 1000;
    bool enable_oplog_snapshot = false;
    uint64_t snapshot_chunk_object_count = 1000000;
    uint64_t oplog_prune_chunk_batch_count = 10;
    uint64_t oplog_prune_max_batches_per_second = 50;
    int oplog_poll_interval_ms = 1000;
    uint32_t oplog_batch_max_entries = 1024;
    uint32_t oplog_standby_max_batches_per_poll =
        kDefaultOpLogStandbyMaxBatchesPerPoll;
    uint64_t restore_repair_durable_timeout_ms =
        DEFAULT_RESTORE_REPAIR_DURABLE_TIMEOUT_MS;
    std::string cluster_id = DEFAULT_CLUSTER_ID;
    std::string root_fs_dir = DEFAULT_ROOT_FS_DIR;
    int64_t global_file_segment_size = DEFAULT_GLOBAL_FILE_SEGMENT_SIZE;
    BufferAllocatorType memory_allocator = BufferAllocatorType::OFFSET;
    AllocationStrategyType allocation_strategy_type =
        AllocationStrategyType::RANDOM;
    uint64_t put_start_discard_timeout_sec = DEFAULT_PUT_START_DISCARD_TIMEOUT;
    uint64_t put_start_release_timeout_sec = DEFAULT_PUT_START_RELEASE_TIMEOUT;
    bool enable_disk_eviction = true;
    uint64_t quota_bytes = 0;
    bool enable_multi_tenants = false;
    std::string tenant_quota_connector_type = "file";
    std::string tenant_quota_connector_uri;

    uint64_t snapshot_interval_seconds = DEFAULT_SNAPSHOT_INTERVAL_SEC;
    std::string snapshot_object_store_type;
    std::string kv_cache_kind_evict;
    TaskManagerConfig task_manager_config = {
        .max_total_finished_tasks = DEFAULT_MAX_TOTAL_FINISHED_TASKS,
        .max_total_pending_tasks = DEFAULT_MAX_TOTAL_PENDING_TASKS,
        .max_total_processing_tasks = DEFAULT_MAX_TOTAL_PROCESSING_TASKS,
        .pending_task_timeout_sec = DEFAULT_PENDING_TASK_TIMEOUT_SEC,
        .processing_task_timeout_sec = DEFAULT_PROCESSING_TASK_TIMEOUT_SEC,
        .max_retry_attempts = DEFAULT_MAX_RETRY_ATTEMPTS,
    };

    std::string cxl_path = DEFAULT_CXL_PATH;
    size_t cxl_size = DEFAULT_CXL_SIZE;
    bool enable_cxl = false;

    // Optional startup-frozen environment configs populated by the Master
    // config stage. When unset (e.g., direct unit-test construction),
    // MasterService falls back to reading from Environ::Process().
    std::optional<std::string> http_metadata_prefix;
    std::optional<bool> dfs_enabled;
    std::optional<DistributedStorageConfig> distributed_storage;
    MasterServiceConfig() = default;

    // Single boundary adapter from domain-structured MasterConfig (via
    // WrappedMasterServiceConfig) into flat MasterServiceConfig.
    MasterServiceConfig(const WrappedMasterServiceConfig& config) {
        const MasterConfig& m = config.master;
        default_kv_lease_ttl = m.lease.default_kv_lease_ttl;
        default_kv_soft_pin_ttl = m.lease.default_kv_soft_pin_ttl;
        max_kv_soft_pin_ttl = m.lease.max_kv_soft_pin_ttl;
        weight_migration_max_members_per_round =
            m.weight.migration_max_members_per_round;
        weight_migration_max_bytes_per_round =
            m.weight.migration_max_bytes_per_round;
        allow_evict_soft_pinned_objects =
            m.eviction.allow_evict_soft_pinned_objects;
        kv_cache_kind_evict = m.eviction.kv_cache_kind_evict;
        eviction_ratio = m.eviction.eviction_ratio;
        eviction_high_watermark_ratio =
            m.eviction.eviction_high_watermark_ratio;
        tenant_eviction_high_watermark_ratio =
            m.eviction.tenant_eviction_high_watermark_ratio;
        eviction_worker_threads = m.eviction.eviction_worker_threads;
        nof_eviction_ratio = m.eviction.nof_eviction_ratio;
        nof_eviction_high_watermark_ratio =
            m.eviction.nof_eviction_high_watermark_ratio;
        view_version = config.view_version;
        client_active_ttl_sec = m.lease.client_active_ttl_sec;
        client_suspicion_ttl_sec = m.lease.client_suspicion_ttl_sec;
        nof_heartbeat_interval_sec = m.eviction.nof_heartbeat_interval_sec;
        nof_heartbeat_probe_timeout_ms =
            m.eviction.nof_heartbeat_probe_timeout_ms;
        nof_heartbeat_failures_threshold =
            m.eviction.nof_heartbeat_failures_threshold;
        enable_ha = m.ha.enable_ha;
        offload_config = m.offload_and_promotion.offload;
        promotion_on_hit = m.offload_and_promotion.promotion_on_hit;
        promotion_admission_threshold =
            m.offload_and_promotion.promotion_admission_threshold;
        promotion_queue_limit = m.offload_and_promotion.promotion_queue_limit;
        promotion_max_per_heartbeat =
            m.offload_and_promotion.promotion_max_per_heartbeat;
        dynamic_replication_mode = m.dynamic_replication.mode;
        dynamic_replication_heat_window_seconds =
            m.dynamic_replication.heat_window_seconds;
        dynamic_replication_admission_qps_threshold =
            m.dynamic_replication.admission_qps_threshold;
        dynamic_replication_max_memory_replicas =
            m.dynamic_replication.max_memory_replicas;
        enable_kv_events = m.kv_events.enable;
        kv_events_bind_endpoint = m.kv_events.bind_endpoint;
        kv_events_model_name = m.kv_events.model_name;
        kv_events_backend_id = m.kv_events.backend_id;
        kv_events_tenant_id = m.kv_events.tenant_id;
        kv_events_additional_salt = m.kv_events.additional_salt;
        kv_events_lora_name = m.kv_events.lora_name;
        kv_events_block_size = m.kv_events.block_size;
        kv_events_dp_rank = m.kv_events.dp_rank;
        kv_events_emit_legacy_compat = m.kv_events.emit_legacy_compat;
        kv_events_emit_object_key = m.kv_events.emit_object_key;
        kv_events_queue_capacity = m.kv_events.queue_capacity;
        ha_backend_type = m.ha.backend_type;
        ha_redis_expected_replicas_per_shard =
            m.ha.redis_expected_replicas_per_shard;
        ha_backend_connstring = ResolveConfiguredHABackendConnstring(
            m.ha.backend_type, m.ha.backend_connstring, m.ha.etcd_endpoints);
        enable_oplog = m.oplog.enable_oplog;
        weight_management_oplog_capability_confirmed =
            m.oplog.weight_management_capability_confirmed;
        weight_import_idle_timeout_ms = m.weight.import_idle_timeout_ms;
        enable_oplog_snapshot = m.oplog.enable_snapshot;
        snapshot_chunk_object_count = m.oplog.snapshot_chunk_object_count;
        oplog_prune_chunk_batch_count = m.oplog.prune_chunk_batch_count;
        oplog_prune_max_batches_per_second =
            m.oplog.prune_max_batches_per_second;
        oplog_poll_interval_ms = m.oplog.poll_interval_ms;
        oplog_batch_max_entries = m.oplog.batch_max_entries;
        oplog_standby_max_batches_per_poll =
            m.oplog.standby_max_batches_per_poll;
        cluster_id = m.ha.cluster_id;
        root_fs_dir = m.storage.root_fs_dir;
        global_file_segment_size = m.storage.global_file_segment_size;
        memory_allocator = m.storage.enable_cxl ? BufferAllocatorType::CACHELIB
                                                : m.storage.memory_allocator;
        allocation_strategy_type = m.storage.allocation_strategy;
        enable_disk_eviction = m.storage.enable_disk_eviction;
        quota_bytes = m.storage.quota_bytes;
        enable_multi_tenants = m.storage.enable_multi_tenants;
        tenant_quota_connector_type = m.storage.tenant_quota_connector_type;
        tenant_quota_connector_uri = m.storage.tenant_quota_connector_uri;
        put_start_discard_timeout_sec = m.lease.put_start_discard_timeout_sec;
        put_start_release_timeout_sec = m.lease.put_start_release_timeout_sec;
        snapshot_interval_seconds = m.oplog.snapshot_interval_seconds;
        snapshot_object_store_type = m.oplog.snapshot_object_store_type;
        task_manager_config = m.tasks;
        cxl_path = m.storage.cxl_path;
        cxl_size = m.storage.cxl_size;
        enable_cxl = m.storage.enable_cxl;
        if (config.has_frozen_env) {
            http_metadata_prefix = m.http_metadata.prefix;
            dfs_enabled = m.storage.dfs_enabled;
            distributed_storage = m.storage.distributed_storage;
        }
    }
    void Validate() const { offload_config.Validate(); }

    // Static factory method to create a builder
    static MasterServiceConfigBuilder builder();
};

// Implementation of MasterServiceConfigBuilder::build()
inline MasterServiceConfig MasterServiceConfigBuilder::build() const {
    const int64_t suspicion_ttl = client_suspicion_ttl_sec_.value_or(
        client_active_ttl_explicitly_set_ ? client_active_ttl_sec_
                                          : DEFAULT_CLIENT_SUSPICION_TTL_SEC);
    if (client_active_ttl_sec_ <= 0 || suspicion_ttl <= 0) {
        throw std::invalid_argument("Client liveness TTLs must be positive");
    }

    MasterServiceConfig config;
    config.default_kv_lease_ttl = default_kv_lease_ttl_;
    config.default_kv_soft_pin_ttl = default_kv_soft_pin_ttl_;
    config.max_kv_soft_pin_ttl = max_kv_soft_pin_ttl_;
    config.weight_migration_max_members_per_round =
        weight_migration_max_members_per_round_;
    config.weight_migration_max_bytes_per_round =
        weight_migration_max_bytes_per_round_;
    config.allow_evict_soft_pinned_objects = allow_evict_soft_pinned_objects_;
    config.eviction_ratio = eviction_ratio_;
    config.eviction_high_watermark_ratio = eviction_high_watermark_ratio_;
    config.tenant_eviction_high_watermark_ratio =
        tenant_eviction_high_watermark_ratio_;
    config.eviction_worker_threads = eviction_worker_threads_;
    config.nof_eviction_ratio = nof_eviction_ratio_;
    config.nof_eviction_high_watermark_ratio =
        nof_eviction_high_watermark_ratio_;
    config.view_version = view_version_;
    config.client_active_ttl_sec = client_active_ttl_sec_;
    config.client_suspicion_ttl_sec = suspicion_ttl;
    config.nof_heartbeat_interval_sec = nof_heartbeat_interval_sec_;
    config.nof_heartbeat_probe_timeout_ms = nof_heartbeat_probe_timeout_ms_;
    config.nof_heartbeat_failures_threshold = nof_heartbeat_failures_threshold_;
    config.enable_ha = enable_ha_;
    config.offload_config.enable_offload = enable_offload_;
    config.ha_backend_type = ha_backend_type_;
    config.ha_backend_connstring = ha_backend_connstring_;
    config.ha_redis_expected_replicas_per_shard =
        ha_redis_expected_replicas_per_shard_;
    config.enable_oplog = enable_oplog_;
    config.weight_management_oplog_capability_confirmed =
        weight_management_oplog_capability_confirmed_;
    config.weight_import_idle_timeout_ms = weight_import_idle_timeout_ms_;
    config.enable_oplog_snapshot = enable_oplog_snapshot_;
    config.snapshot_chunk_object_count = snapshot_chunk_object_count_;
    config.oplog_prune_chunk_batch_count = oplog_prune_chunk_batch_count_;
    config.oplog_prune_max_batches_per_second =
        oplog_prune_max_batches_per_second_;
    config.oplog_poll_interval_ms = oplog_poll_interval_ms_;
    config.oplog_batch_max_entries = oplog_batch_max_entries_;
    config.oplog_standby_max_batches_per_poll =
        oplog_standby_max_batches_per_poll_;
    config.restore_repair_durable_timeout_ms =
        restore_repair_durable_timeout_ms_;
    config.cluster_id = cluster_id_;
    config.root_fs_dir = root_fs_dir_;
    config.global_file_segment_size = global_file_segment_size_;
    config.memory_allocator = memory_allocator_;
    config.allocation_strategy_type = allocation_strategy_type_;
    config.put_start_discard_timeout_sec = put_start_discard_timeout_sec_;
    config.put_start_release_timeout_sec = put_start_release_timeout_sec_;
    config.enable_disk_eviction = enable_disk_eviction_;
    config.quota_bytes = quota_bytes_;
    config.enable_multi_tenants = enable_multi_tenants_;
    config.tenant_quota_connector_type = tenant_quota_connector_type_;
    config.tenant_quota_connector_uri = tenant_quota_connector_uri_;
    config.snapshot_interval_seconds = snapshot_interval_seconds_;
    config.snapshot_object_store_type = snapshot_object_store_type_;
    config.kv_cache_kind_evict = kv_cache_kind_evict_;
    config.task_manager_config.max_total_finished_tasks =
        max_total_finished_tasks_;
    config.task_manager_config.max_total_pending_tasks =
        max_total_pending_tasks_;
    config.task_manager_config.max_total_processing_tasks =
        max_total_processing_tasks_;
    config.task_manager_config.pending_task_timeout_sec =
        pending_task_timeout_sec_;
    config.task_manager_config.processing_task_timeout_sec =
        processing_task_timeout_sec_;
    config.task_manager_config.max_retry_attempts = max_retry_attempts_;
    config.cxl_path = cxl_path_;
    config.cxl_size = cxl_size_;
    config.enable_cxl = enable_cxl_;
    return config;
}

// Implementation of MasterServiceConfig::builder()
inline MasterServiceConfigBuilder MasterServiceConfig::builder() {
    return MasterServiceConfigBuilder();
}

// Configuration for InProcMaster (in-process master server for testing)
struct InProcMasterConfig {
    std::optional<int> rpc_port;
    std::optional<int> http_metrics_port;
    std::optional<int> http_metadata_port;
    std::optional<uint64_t> default_kv_lease_ttl;
    std::optional<bool> enable_offload;
    std::optional<bool> enable_cxl;
    std::optional<std::string> cxl_path;
    std::optional<size_t> cxl_size;
    std::optional<double> eviction_high_watermark_ratio;
    std::optional<std::string> root_fs_dir;
    std::optional<bool> enable_disk_eviction;
    std::optional<uint64_t> quota_bytes;
    std::optional<bool> enable_multi_tenants;
    std::optional<std::string> tenant_quota_connector_uri;
};

// Builder class for InProcMasterConfig
class InProcMasterConfigBuilder {
   private:
    std::optional<int> rpc_port_ = std::nullopt;
    std::optional<int> http_metrics_port_ = std::nullopt;
    std::optional<int> http_metadata_port_ = std::nullopt;
    std::optional<uint64_t> default_kv_lease_ttl_ = std::nullopt;
    std::optional<bool> enable_offload_ = std::nullopt;
    std::optional<bool> enable_cxl_ = std::nullopt;
    std::optional<std::string> cxl_path_ = std::nullopt;
    std::optional<size_t> cxl_size_ = std::nullopt;
    std::optional<double> eviction_high_watermark_ratio_ = std::nullopt;
    std::optional<std::string> root_fs_dir_ = std::nullopt;
    std::optional<bool> enable_disk_eviction_ = std::nullopt;
    std::optional<uint64_t> quota_bytes_ = std::nullopt;
    std::optional<bool> enable_multi_tenants_ = std::nullopt;
    std::optional<std::string> tenant_quota_connector_uri_ = std::nullopt;

   public:
    InProcMasterConfigBuilder() = default;

    InProcMasterConfigBuilder& set_rpc_port(int port) {
        rpc_port_ = port;
        return *this;
    }

    InProcMasterConfigBuilder& set_http_metrics_port(int port) {
        http_metrics_port_ = port;
        return *this;
    }

    InProcMasterConfigBuilder& set_http_metadata_port(int port) {
        http_metadata_port_ = port;
        return *this;
    }

    InProcMasterConfigBuilder& set_default_kv_lease_ttl(uint64_t ttl) {
        default_kv_lease_ttl_ = ttl;
        return *this;
    }

    InProcMasterConfigBuilder& set_enable_offload(bool enable) {
        enable_offload_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_enable_cxl(bool enable) {
        enable_cxl_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_cxl_path(const std::string& path) {
        cxl_path_ = path;
        return *this;
    }

    InProcMasterConfigBuilder& set_cxl_size(size_t size) {
        cxl_size_ = size;
        return *this;
    }

    InProcMasterConfigBuilder& set_eviction_high_watermark_ratio(double ratio) {
        if (ratio < 0.0 || ratio > 1.0) {
            throw std::invalid_argument(
                "eviction_high_watermark_ratio must be between 0.0 and 1.0");
        }
        eviction_high_watermark_ratio_ = ratio;
        return *this;
    }

    InProcMasterConfigBuilder& set_root_fs_dir(const std::string& dir) {
        root_fs_dir_ = dir;
        return *this;
    }

    InProcMasterConfigBuilder& set_enable_disk_eviction(bool enable) {
        enable_disk_eviction_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_quota_bytes(uint64_t bytes) {
        quota_bytes_ = bytes;
        return *this;
    }

    InProcMasterConfigBuilder& set_enable_multi_tenants(bool enable) {
        enable_multi_tenants_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_tenant_quota_connector_uri(
        const std::string& uri) {
        tenant_quota_connector_uri_ = uri;
        return *this;
    }

    InProcMasterConfig build() const;
};

// Implementation of InProcMasterConfigBuilder::build()
inline InProcMasterConfig InProcMasterConfigBuilder::build() const {
    InProcMasterConfig config;
    config.rpc_port = rpc_port_;
    config.http_metrics_port = http_metrics_port_;
    config.http_metadata_port = http_metadata_port_;
    config.default_kv_lease_ttl = default_kv_lease_ttl_;
    config.enable_offload = enable_offload_;
    config.enable_cxl = enable_cxl_;
    config.cxl_path = cxl_path_;
    config.cxl_size = cxl_size_;
    config.eviction_high_watermark_ratio = eviction_high_watermark_ratio_;
    config.root_fs_dir = root_fs_dir_;
    config.enable_disk_eviction = enable_disk_eviction_;
    config.quota_bytes = quota_bytes_;
    config.enable_multi_tenants = enable_multi_tenants_;
    config.tenant_quota_connector_uri = tenant_quota_connector_uri_;
    return config;
}

}  // namespace mooncake
