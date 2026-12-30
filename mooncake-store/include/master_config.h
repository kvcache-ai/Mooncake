#pragma once

#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>

#include <glog/logging.h>

#include "config/metrics_bootstrap_config.h"
#include "config/offload_config.h"
#include "config_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_config.h"
#include "types.h"

namespace mooncake {

inline constexpr uint64_t DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND = 64;
inline constexpr uint64_t DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND = 1ULL
                                                                         << 30;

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
    if (ha_backend_type == "etcd") {
        auto connstring = ha_backend_connstring.empty() ? etcd_endpoints
                                                        : ha_backend_connstring;
        if (connstring.starts_with("etcd://")) {
            connstring.remove_prefix(std::string_view("etcd://").size());
        }
        return std::string(connstring);
    }
    return ha_backend_connstring.empty() ? std::string{}
                                         : std::string(ha_backend_connstring);
}

inline OpLogBatchEncoding ResolveOpLogBatchEncodingOrThrow(
    std::string_view value) {
    if (const auto parsed = ParseOpLogBatchEncoding(value)) {
        return *parsed;
    }
    throw std::invalid_argument("Invalid oplog_batch_encoding: '" +
                                std::string(value) +
                                "' (expected json_v1, v1, binary_v2, or v2)");
}

// The configuration for the master server
struct MasterConfig {
    MetricsBootstrapConfig metrics;
    uint32_t rpc_port;
    uint32_t rpc_thread_num;
    uint32_t handler_worker_thread_num;
    std::string rpc_address;
    std::string rpc_interface;
    int32_t rpc_conn_timeout_seconds;
    bool rpc_enable_tcp_no_delay;

    uint64_t default_kv_lease_ttl;
    uint64_t default_kv_soft_pin_ttl;
    uint64_t max_kv_soft_pin_ttl = DEFAULT_MAX_KV_SOFT_PIN_TTL_MS;
    uint64_t weight_migration_max_members_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND;
    uint64_t weight_migration_max_bytes_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND;
    bool allow_evict_soft_pinned_objects;
    double eviction_ratio;
    double eviction_high_watermark_ratio;
    double tenant_eviction_high_watermark_ratio;
    uint32_t eviction_worker_threads = DEFAULT_EVICTION_WORKER_THREADS;
    double eviction_age_ms_per_prefix_token =
        DEFAULT_EVICTION_AGE_MS_PER_PREFIX_TOKEN;
    double nof_eviction_ratio;
    double nof_eviction_high_watermark_ratio;
    int64_t client_active_ttl_sec;
    int64_t client_suspicion_ttl_sec;
    int64_t nof_heartbeat_interval_sec;
    uint32_t nof_heartbeat_probe_timeout_ms;
    uint32_t nof_heartbeat_failures_threshold;

    bool enable_ha;
    bool enable_offload;
    std::string ha_backend_type;
    std::string ha_backend_connstring;
    uint32_t ha_redis_expected_replicas_per_shard = 0;
    int64_t ha_leader_lease_ttl_sec = DEFAULT_MASTER_VIEW_LEASE_TTL_SEC;
    std::string etcd_endpoints;
    int32_t etcd_max_send_message_bytes = 2 * 1024 * 1024;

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
    uint32_t oplog_max_pending_entries = 0;
    uint64_t oplog_batch_max_bytes = 0;
    uint32_t oplog_batch_linger_ms = 0;
    uint32_t oplog_max_inflight_uploads = 0;
    std::string oplog_batch_encoding = "json_v1";
    bool enable_oplog_external_body = false;
    size_t oplog_external_body_threshold_bytes = 0;
    uint32_t oplog_standby_max_batches_per_poll =
        kDefaultOpLogStandbyMaxBatchesPerPoll;
    uint32_t batch_oplog_retry_timeout_sec = 180;

    std::string cluster_id;
    std::string root_fs_dir;
    int64_t global_file_segment_size;
    std::string memory_allocator;
    std::string allocation_strategy;

    // HTTP metadata server configuration
    bool enable_http_metadata_server;
    uint32_t http_metadata_server_port;
    std::string http_metadata_server_host;
    // Enable cleanup of HTTP metadata (mooncake/ram/*, mooncake/rpc_meta/*)
    // when client heartbeat times out. Works in two modes: (1) co-located
    // (enable_http_metadata_server=true) via in-process removal, or
    // (2) separately-deployed metadata server via async HTTP DELETE.
    bool enable_metadata_cleanup_on_timeout;

    // Pod identity for K8s label-based routing
    std::string pod_name;
    std::string pod_namespace;

    uint64_t put_start_discard_timeout_sec;
    uint64_t put_start_release_timeout_sec;

    // Storage backend eviction configuration
    bool enable_disk_eviction;
    uint64_t quota_bytes;
    bool enable_multi_tenants = false;
    std::string tenant_quota_connector_type = "file";
    std::string tenant_quota_connector_uri;

    uint64_t snapshot_interval_seconds;

    // Snapshot object store type: "local" or "s3", required when
    // batch OpLog snapshot is enabled
    std::string snapshot_object_store_type;
    // KIND=CONTROL list. Empty leaves every KV cache kind on NORMAL eviction.
    // Kinds: UNSPECIFIED, FULL, SWA, DSA, INDEXER, MLA, MAMBA, LINEAR.
    // Controls: NORMAL, DEFER, PROTECT.
    std::string kv_cache_kind_evict;

    // Task manager configuration
    uint32_t max_total_finished_tasks;
    uint32_t max_total_pending_tasks;
    uint32_t max_total_processing_tasks;
    uint64_t pending_task_timeout_sec;
    uint64_t processing_task_timeout_sec;
    uint32_t max_retry_attempts;
    std::string cxl_path;
    size_t cxl_size;
    bool enable_cxl = false;

    // Offload-on-evict: defer LOCAL_DISK offload to eviction time
    bool offload_on_evict = false;
    bool offload_force_evict = false;
    size_t offloading_queue_limit = 50000;
    double offload_cap_ratio = 0.5;
    // Async offload-on-evict (docs/source/deployment/ssd/ssd-offload.md):
    // needs offload_on_evict and no OpLog.
    bool offload_on_evict_async = false;
    // A store that has reported none of its copies in flight for this long
    // is stalled.
    uint64_t offload_on_evict_stall_ms = 30000;
    // How long a round that made no progress holds the next one back.
    uint64_t offload_on_evict_backoff_ms = 200;
    // Hand each client its offload tasks in enqueue order instead of hash
    // order; clients pack buckets in the order they get them, so objects
    // queued together share a bucket. Only takes effect with enable_offload.
    bool offload_ordered_buckets = false;

    // Route qualifying single-replica KV puts directly to writer local SSD.
    bool direct_ssd_mode = false;

    // Promotion-on-hit: when Get observes a LOCAL_DISK-only key, queue an
    // async copy back to MEMORY so the next Get is fast.
    bool promotion_on_hit = false;
    uint32_t promotion_admission_threshold = 2;
    uint32_t promotion_queue_limit = 50000;
    // Max promotion tasks PromotionObjectHeartbeat returns to a single
    // client per call. Each task is a synchronous SSD-read + RDMA-write
    // on the client; serializing them avoids blocking past the client-
    // liveness window. Default 1 is conservative; small-object or RDMA-
    // rich clusters may safely raise it.
    uint32_t promotion_max_per_heartbeat = 1;

    // Dynamic MEMORY replica fanout for hot read-only objects.
    // Kept intentionally small: mode + frequency window + max replicas.
    std::string dynamic_replication_mode = "off";
    uint32_t dynamic_replication_heat_window_seconds = 10;
    double dynamic_replication_admission_qps_threshold = 0.8;
    size_t dynamic_replication_max_memory_replicas = 2;

    // KV Events publisher (RFC #1527) for cache-aware indexers.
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
};

class MasterServiceSupervisorConfig {
   public:
    // no default values (required parameters) - using RequiredParam
    RequiredParam<MetricsBootstrapConfig> metrics{"metrics"};
    RequiredParam<int64_t> default_kv_lease_ttl{"default_kv_lease_ttl"};
    RequiredParam<int64_t> default_kv_soft_pin_ttl{"default_kv_soft_pin_ttl"};
    RequiredParam<bool> allow_evict_soft_pinned_objects{
        "allow_evict_soft_pinned_objects"};
    RequiredParam<double> eviction_ratio{"eviction_ratio"};
    RequiredParam<double> eviction_high_watermark_ratio{
        "eviction_high_watermark_ratio"};
    RequiredParam<double> nof_eviction_ratio{"nof_eviction_ratio"};
    RequiredParam<double> nof_eviction_high_watermark_ratio{
        "nof_eviction_high_watermark_ratio"};
    RequiredParam<int64_t> client_active_ttl_sec{"client_active_ttl_sec"};
    RequiredParam<int64_t> client_suspicion_ttl_sec{"client_suspicion_ttl_sec"};
    RequiredParam<int64_t> nof_heartbeat_interval_sec{
        "nof_heartbeat_interval_sec"};
    RequiredParam<uint32_t> nof_heartbeat_probe_timeout_ms{
        "nof_heartbeat_probe_timeout_ms"};
    RequiredParam<uint32_t> nof_heartbeat_failures_threshold{
        "nof_heartbeat_failures_threshold"};
    RequiredParam<bool> enable_offload{"enable_offload"};
    RequiredParam<int> rpc_port{"rpc_port"};
    RequiredParam<size_t> rpc_thread_num{"rpc_thread_num"};

    // Parameters with default values (optional parameters)
    double tenant_eviction_high_watermark_ratio =
        DEFAULT_TENANT_EVICTION_HIGH_WATERMARK_RATIO;
    uint32_t eviction_worker_threads = DEFAULT_EVICTION_WORKER_THREADS;
    double eviction_age_ms_per_prefix_token =
        DEFAULT_EVICTION_AGE_MS_PER_PREFIX_TOKEN;
    uint64_t max_kv_soft_pin_ttl = DEFAULT_MAX_KV_SOFT_PIN_TTL_MS;
    uint64_t weight_migration_max_members_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND;
    uint64_t weight_migration_max_bytes_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND;
    std::string rpc_address = "0.0.0.0";
    std::chrono::steady_clock::duration rpc_conn_timeout = std::chrono::seconds(
        0);  // Client connection timeout. 0 = no timeout (infinite)
    bool rpc_enable_tcp_no_delay = true;
    // 0 = as many as rpc_thread_num.
    uint32_t handler_worker_thread_num = 0;
    std::string ha_backend_type = "etcd";
    std::string ha_backend_connstring;
    uint32_t ha_redis_expected_replicas_per_shard = 0;
    int64_t ha_leader_lease_ttl_sec = DEFAULT_MASTER_VIEW_LEASE_TTL_SEC;
    std::string etcd_endpoints = "0.0.0.0:2379";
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
    uint32_t oplog_max_pending_entries = 0;
    uint64_t oplog_batch_max_bytes = 0;
    uint32_t oplog_batch_linger_ms = 0;
    uint32_t oplog_max_inflight_uploads = 0;
    OpLogBatchEncoding oplog_batch_encoding = OpLogBatchEncoding::kJsonV1;
    bool enable_oplog_external_body = false;
    size_t oplog_external_body_threshold_bytes = 0;
    uint32_t oplog_standby_max_batches_per_poll =
        kDefaultOpLogStandbyMaxBatchesPerPoll;
    uint32_t batch_oplog_retry_timeout_sec = 180;
    std::string local_hostname = "0.0.0.0:50051";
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
    uint32_t max_total_finished_tasks = DEFAULT_MAX_TOTAL_FINISHED_TASKS;
    uint32_t max_total_pending_tasks = DEFAULT_MAX_TOTAL_PENDING_TASKS;
    uint32_t max_total_processing_tasks = DEFAULT_MAX_TOTAL_PROCESSING_TASKS;
    uint64_t pending_task_timeout_sec =
        DEFAULT_PENDING_TASK_TIMEOUT_SEC;  // 0 = no timeout(infinite)
    uint64_t processing_task_timeout_sec =
        DEFAULT_PROCESSING_TASK_TIMEOUT_SEC;  // 0 = no timeout(infinite)
    uint32_t max_retry_attempts = DEFAULT_MAX_RETRY_ATTEMPTS;

    uint64_t snapshot_interval_seconds = DEFAULT_SNAPSHOT_INTERVAL_SEC;
    std::string snapshot_object_store_type;
    std::string kv_cache_kind_evict;

    std::string cxl_path = DEFAULT_CXL_PATH;
    size_t cxl_size = DEFAULT_CXL_SIZE;
    bool enable_cxl = false;
    bool offload_on_evict = false;
    bool offload_force_evict = false;
    size_t offloading_queue_limit = 50000;
    double offload_cap_ratio = 0.5;
    bool offload_on_evict_async = false;
    uint64_t offload_on_evict_stall_ms = 30000;
    uint64_t offload_on_evict_backoff_ms = 200;
    bool offload_ordered_buckets = false;
    bool direct_ssd_mode = false;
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

    // Pod identity for K8s label-based routing
    std::string pod_name;
    std::string pod_namespace;

    // Metadata cleanup on client timeout. Resolved in main() (not from
    // MasterConfig) and forwarded to the serving primary's
    // WrappedMasterService. Co-located: in-process server pointer; separate:
    // derived http(s) URL.
    HttpMetadataServer* http_metadata_server = nullptr;
    std::string http_metadata_remote_url;

    MasterServiceSupervisorConfig() = default;

    // From MasterConfig
    MasterServiceSupervisorConfig(const MasterConfig& config) {
        // Set required parameters using RequiredParam
        metrics = config.metrics;
        default_kv_lease_ttl = config.default_kv_lease_ttl;
        default_kv_soft_pin_ttl = config.default_kv_soft_pin_ttl;
        max_kv_soft_pin_ttl = config.max_kv_soft_pin_ttl;
        weight_migration_max_members_per_round =
            config.weight_migration_max_members_per_round;
        weight_migration_max_bytes_per_round =
            config.weight_migration_max_bytes_per_round;
        allow_evict_soft_pinned_objects =
            config.allow_evict_soft_pinned_objects;
        eviction_ratio = config.eviction_ratio;
        eviction_high_watermark_ratio = config.eviction_high_watermark_ratio;
        tenant_eviction_high_watermark_ratio =
            config.tenant_eviction_high_watermark_ratio;
        eviction_worker_threads = config.eviction_worker_threads;
        eviction_age_ms_per_prefix_token =
            config.eviction_age_ms_per_prefix_token;
        nof_eviction_ratio = config.nof_eviction_ratio;
        nof_eviction_high_watermark_ratio =
            config.nof_eviction_high_watermark_ratio;
        client_active_ttl_sec = config.client_active_ttl_sec;
        client_suspicion_ttl_sec = config.client_suspicion_ttl_sec;
        nof_heartbeat_interval_sec = config.nof_heartbeat_interval_sec;
        nof_heartbeat_probe_timeout_ms = config.nof_heartbeat_probe_timeout_ms;
        nof_heartbeat_failures_threshold =
            config.nof_heartbeat_failures_threshold;
        enable_offload = config.enable_offload;
        offload_on_evict = config.offload_on_evict;
        offload_force_evict = config.offload_force_evict;
        offloading_queue_limit = config.offloading_queue_limit;
        offload_cap_ratio = config.offload_cap_ratio;
        offload_on_evict_async = config.offload_on_evict_async;
        offload_on_evict_stall_ms = config.offload_on_evict_stall_ms;
        offload_on_evict_backoff_ms = config.offload_on_evict_backoff_ms;
        offload_ordered_buckets = config.offload_ordered_buckets;
        direct_ssd_mode = config.direct_ssd_mode;
        promotion_on_hit = config.promotion_on_hit;
        promotion_admission_threshold = config.promotion_admission_threshold;
        promotion_queue_limit = config.promotion_queue_limit;
        promotion_max_per_heartbeat = config.promotion_max_per_heartbeat;
        dynamic_replication_mode = config.dynamic_replication_mode;
        dynamic_replication_heat_window_seconds =
            config.dynamic_replication_heat_window_seconds;
        dynamic_replication_admission_qps_threshold =
            config.dynamic_replication_admission_qps_threshold;
        dynamic_replication_max_memory_replicas =
            config.dynamic_replication_max_memory_replicas;
        enable_kv_events = config.enable_kv_events;
        kv_events_bind_endpoint = config.kv_events_bind_endpoint;
        kv_events_model_name = config.kv_events_model_name;
        kv_events_backend_id = config.kv_events_backend_id;
        kv_events_tenant_id = config.kv_events_tenant_id;
        kv_events_additional_salt = config.kv_events_additional_salt;
        kv_events_lora_name = config.kv_events_lora_name;
        kv_events_block_size = config.kv_events_block_size;
        kv_events_dp_rank = config.kv_events_dp_rank;
        kv_events_emit_legacy_compat = config.kv_events_emit_legacy_compat;
        kv_events_emit_object_key = config.kv_events_emit_object_key;
        kv_events_queue_capacity = config.kv_events_queue_capacity;
        rpc_port = static_cast<int>(config.rpc_port);
        rpc_thread_num = static_cast<size_t>(config.rpc_thread_num);

        // Set optional parameters (these have default values)
        rpc_address = config.rpc_address;
        rpc_conn_timeout =
            std::chrono::seconds(config.rpc_conn_timeout_seconds);
        rpc_enable_tcp_no_delay = config.rpc_enable_tcp_no_delay;
        handler_worker_thread_num = config.handler_worker_thread_num;
        ha_backend_type = config.ha_backend_type;
        ha_leader_lease_ttl_sec = config.ha_leader_lease_ttl_sec;
        etcd_endpoints = config.etcd_endpoints;
        ha_redis_expected_replicas_per_shard =
            config.ha_redis_expected_replicas_per_shard;
        ha_backend_connstring = ResolveConfiguredHABackendConnstring(
            ha_backend_type, config.ha_backend_connstring, etcd_endpoints);
        enable_oplog = config.enable_oplog;
        weight_management_oplog_capability_confirmed =
            config.weight_management_oplog_capability_confirmed;
        weight_import_idle_timeout_ms = config.weight_import_idle_timeout_ms;
        enable_oplog_snapshot = config.enable_oplog_snapshot;
        snapshot_chunk_object_count = config.snapshot_chunk_object_count;
        oplog_prune_chunk_batch_count = config.oplog_prune_chunk_batch_count;
        oplog_prune_max_batches_per_second =
            config.oplog_prune_max_batches_per_second;
        oplog_poll_interval_ms = config.oplog_poll_interval_ms;
        oplog_batch_max_entries = config.oplog_batch_max_entries;
        oplog_max_pending_entries = config.oplog_max_pending_entries;
        oplog_batch_max_bytes = config.oplog_batch_max_bytes;
        oplog_batch_linger_ms = config.oplog_batch_linger_ms;
        oplog_max_inflight_uploads = config.oplog_max_inflight_uploads;
        oplog_batch_encoding =
            ResolveOpLogBatchEncodingOrThrow(config.oplog_batch_encoding);
        enable_oplog_external_body = config.enable_oplog_external_body;
        oplog_external_body_threshold_bytes =
            config.oplog_external_body_threshold_bytes;
        oplog_standby_max_batches_per_poll =
            config.oplog_standby_max_batches_per_poll;
        batch_oplog_retry_timeout_sec = config.batch_oplog_retry_timeout_sec;
        local_hostname = rpc_address + ":" + std::to_string(rpc_port);
        cluster_id = config.cluster_id;
        root_fs_dir = config.root_fs_dir;
        global_file_segment_size = config.global_file_segment_size;

        // Convert string memory_allocator to BufferAllocatorType enum
        if (config.memory_allocator == "cachelib") {
            memory_allocator = BufferAllocatorType::CACHELIB;
        } else {
            memory_allocator = BufferAllocatorType::OFFSET;
        }

        // Convert string allocation_strategy to AllocationStrategyType enum
        if (config.allocation_strategy == "free_ratio_first") {
            allocation_strategy_type = AllocationStrategyType::FREE_RATIO_FIRST;
        } else if (config.allocation_strategy == "cxl") {
            allocation_strategy_type = AllocationStrategyType::CXL;
        } else if (config.allocation_strategy == "random") {
            allocation_strategy_type = AllocationStrategyType::RANDOM;
        } else if (config.allocation_strategy == "ssd_free_ratio_first") {
            allocation_strategy_type =
                AllocationStrategyType::SSD_FREE_RATIO_FIRST;
        } else if (config.allocation_strategy == "local_first") {
            allocation_strategy_type = AllocationStrategyType::LOCAL_FIRST;
        } else {
            LOG(WARNING) << "Unrecognized allocation_strategy value: '"
                         << config.allocation_strategy
                         << "'. Defaulting to 'random'. "
                         << "Valid options are: random, free_ratio_first, cxl, "
                            "ssd_free_ratio_first, local_first "
                            "(case-sensitive)";
            allocation_strategy_type = AllocationStrategyType::RANDOM;
        }

        put_start_discard_timeout_sec = config.put_start_discard_timeout_sec;
        put_start_release_timeout_sec = config.put_start_release_timeout_sec;
        enable_disk_eviction = config.enable_disk_eviction;
        quota_bytes = config.quota_bytes;
        enable_multi_tenants = config.enable_multi_tenants;
        tenant_quota_connector_type = config.tenant_quota_connector_type;
        tenant_quota_connector_uri = config.tenant_quota_connector_uri;

        snapshot_interval_seconds = config.snapshot_interval_seconds;
        snapshot_object_store_type = config.snapshot_object_store_type;
        kv_cache_kind_evict = config.kv_cache_kind_evict;
        max_total_finished_tasks = config.max_total_finished_tasks;
        max_total_pending_tasks = config.max_total_pending_tasks;
        max_total_processing_tasks = config.max_total_processing_tasks;
        pending_task_timeout_sec = config.pending_task_timeout_sec;
        processing_task_timeout_sec = config.processing_task_timeout_sec;
        max_retry_attempts = config.max_retry_attempts;

        cxl_path = config.cxl_path;
        cxl_size = config.cxl_size;
        enable_cxl = config.enable_cxl;

        pod_name = config.pod_name;
        pod_namespace = config.pod_namespace;
        validate();
    }

    // Some of the parameters are not used in constructor but will be used in
    // the future. So we need to validate them at the beginning of the program
    // to avoid unexpected errors in the future.
    void validate() const {
        // Validate that all required parameters are set
        if (!metrics.IsSet()) {
            throw std::runtime_error("metrics is not set");
        }
        if (!default_kv_lease_ttl.IsSet()) {
            throw std::runtime_error("default_kv_lease_ttl is not set");
        }
        if (!default_kv_soft_pin_ttl.IsSet()) {
            throw std::runtime_error("default_kv_soft_pin_ttl is not set");
        }
        if (!allow_evict_soft_pinned_objects.IsSet()) {
            throw std::runtime_error(
                "allow_evict_soft_pinned_objects is not set");
        }
        if (!eviction_ratio.IsSet()) {
            throw std::runtime_error("eviction_ratio is not set");
        }
        if (!eviction_high_watermark_ratio.IsSet()) {
            throw std::runtime_error(
                "eviction_high_watermark_ratio is not set");
        }
        if (!nof_eviction_ratio.IsSet()) {
            throw std::runtime_error("nof_eviction_ratio is not set");
        }
        if (!nof_eviction_high_watermark_ratio.IsSet()) {
            throw std::runtime_error(
                "nof_eviction_high_watermark_ratio is not set");
        }
        if (!client_active_ttl_sec.IsSet()) {
            throw std::runtime_error("client_active_ttl_sec is not set");
        }
        if (!client_suspicion_ttl_sec.IsSet()) {
            throw std::runtime_error("client_suspicion_ttl_sec is not set");
        }
        if (!nof_heartbeat_interval_sec.IsSet()) {
            throw std::runtime_error("nof_heartbeat_interval_sec is not set");
        }
        if (!nof_heartbeat_probe_timeout_ms.IsSet()) {
            throw std::runtime_error(
                "nof_heartbeat_probe_timeout_ms is not set");
        }
        if (!nof_heartbeat_failures_threshold.IsSet()) {
            throw std::runtime_error(
                "nof_heartbeat_failures_threshold is not set");
        }
        if (!rpc_port.IsSet()) {
            throw std::runtime_error("rpc_port is not set");
        }
        if (!rpc_thread_num.IsSet()) {
            throw std::runtime_error("rpc_thread_num is not set");
        }
        OffloadConfig{
            .enable_offload =
                enable_offload.IsSet() ? bool(enable_offload) : false,
            .offload_on_evict = offload_on_evict,
            .offload_force_evict = offload_force_evict,
            .offloading_queue_limit = offloading_queue_limit,
            .offload_cap_ratio = offload_cap_ratio,
            .offload_on_evict_async = offload_on_evict_async,
            .offload_on_evict_stall_ms = offload_on_evict_stall_ms,
            .offload_on_evict_backoff_ms = offload_on_evict_backoff_ms,
        }
            .Validate();
    }
};

class WrappedMasterServiceConfig {
   public:
    // Required parameters (no default values) - using RequiredParam
    RequiredParam<uint64_t> default_kv_lease_ttl{"default_kv_lease_ttl"};

    // Optional parameters (with default values)
    uint64_t default_kv_soft_pin_ttl = DEFAULT_KV_SOFT_PIN_TTL_MS;
    uint64_t max_kv_soft_pin_ttl = DEFAULT_MAX_KV_SOFT_PIN_TTL_MS;
    uint64_t weight_migration_max_members_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_MEMBERS_PER_ROUND;
    uint64_t weight_migration_max_bytes_per_round =
        DEFAULT_WEIGHT_MIGRATION_MAX_BYTES_PER_ROUND;
    bool allow_evict_soft_pinned_objects =
        DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS;
    bool enable_metric_reporting = true;
    uint16_t http_port = 9003;
    double eviction_ratio = DEFAULT_EVICTION_RATIO;
    double eviction_high_watermark_ratio =
        DEFAULT_EVICTION_HIGH_WATERMARK_RATIO;
    double tenant_eviction_high_watermark_ratio =
        DEFAULT_TENANT_EVICTION_HIGH_WATERMARK_RATIO;
    uint32_t eviction_worker_threads = DEFAULT_EVICTION_WORKER_THREADS;
    double eviction_age_ms_per_prefix_token =
        DEFAULT_EVICTION_AGE_MS_PER_PREFIX_TOKEN;
    double nof_eviction_ratio = DEFAULT_NOF_EVICTION_RATIO;
    double nof_eviction_high_watermark_ratio =
        DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO;
    ViewVersionId view_version = 0;
    int64_t client_active_ttl_sec = DEFAULT_CLIENT_LIVE_TTL_SEC;
    int64_t client_suspicion_ttl_sec = DEFAULT_CLIENT_SUSPICION_TTL_SEC;
    int64_t nof_heartbeat_interval_sec = DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC;
    uint32_t nof_heartbeat_probe_timeout_ms =
        DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS;
    uint32_t nof_heartbeat_failures_threshold =
        DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD;
    bool enable_ha = false;
    bool enable_offload = false;
    bool offload_on_evict = false;
    bool offload_force_evict = false;
    size_t offloading_queue_limit = 50000;
    double offload_cap_ratio = 0.5;
    bool offload_on_evict_async = false;
    uint64_t offload_on_evict_stall_ms = 30000;
    uint64_t offload_on_evict_backoff_ms = 200;
    bool offload_ordered_buckets = false;
    bool direct_ssd_mode = false;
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
    // Background weight reconciliation cadence; default 30s, must be positive.
    uint64_t weight_reconciliation_interval_ms = 30000;
    bool enable_oplog_snapshot = false;
    uint64_t snapshot_chunk_object_count = 1000000;
    uint64_t oplog_prune_chunk_batch_count = 10;
    uint64_t oplog_prune_max_batches_per_second = 50;
    int oplog_poll_interval_ms = 1000;
    uint32_t oplog_batch_max_entries = 1024;
    uint32_t oplog_max_pending_entries = 0;
    uint64_t oplog_batch_max_bytes = 0;
    uint32_t oplog_batch_linger_ms = 0;
    uint32_t oplog_max_inflight_uploads = 0;
    OpLogBatchEncoding oplog_batch_encoding = OpLogBatchEncoding::kJsonV1;
    bool enable_oplog_external_body = false;
    size_t oplog_external_body_threshold_bytes = 0;
    uint32_t oplog_standby_max_batches_per_poll =
        kDefaultOpLogStandbyMaxBatchesPerPoll;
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
    uint32_t max_total_finished_tasks = DEFAULT_MAX_TOTAL_FINISHED_TASKS;
    uint32_t max_total_pending_tasks = DEFAULT_MAX_TOTAL_PENDING_TASKS;
    uint32_t max_total_processing_tasks = DEFAULT_MAX_TOTAL_PROCESSING_TASKS;
    uint64_t pending_task_timeout_sec =
        DEFAULT_PENDING_TASK_TIMEOUT_SEC;  // 0 = no timeout(infinite)
    uint64_t processing_task_timeout_sec =
        DEFAULT_PROCESSING_TASK_TIMEOUT_SEC;  // 0 = no timeout(infinite)
    uint32_t max_retry_attempts = DEFAULT_MAX_RETRY_ATTEMPTS;

    std::string cxl_path = DEFAULT_CXL_PATH;
    size_t cxl_size = DEFAULT_CXL_SIZE;
    bool enable_cxl = false;
    WrappedMasterServiceConfig() = default;

    // From MasterConfig
    WrappedMasterServiceConfig(const MasterConfig& config,
                               ViewVersionId view_version_param) {
        // Set required parameters using RequiredParam
        default_kv_lease_ttl = config.default_kv_lease_ttl;

        // Set optional parameters (these have default values)
        default_kv_soft_pin_ttl = config.default_kv_soft_pin_ttl;
        max_kv_soft_pin_ttl = config.max_kv_soft_pin_ttl;
        weight_migration_max_members_per_round =
            config.weight_migration_max_members_per_round;
        weight_migration_max_bytes_per_round =
            config.weight_migration_max_bytes_per_round;
        allow_evict_soft_pinned_objects =
            config.allow_evict_soft_pinned_objects;
        enable_metric_reporting = config.metrics.enabled;
        http_port = static_cast<uint16_t>(config.metrics.port);
        eviction_ratio = config.eviction_ratio;
        eviction_high_watermark_ratio = config.eviction_high_watermark_ratio;
        tenant_eviction_high_watermark_ratio =
            config.tenant_eviction_high_watermark_ratio;
        eviction_worker_threads = config.eviction_worker_threads;
        eviction_age_ms_per_prefix_token =
            config.eviction_age_ms_per_prefix_token;
        nof_eviction_ratio = config.nof_eviction_ratio;
        nof_eviction_high_watermark_ratio =
            config.nof_eviction_high_watermark_ratio;
        view_version = view_version_param;
        client_active_ttl_sec = config.client_active_ttl_sec;
        client_suspicion_ttl_sec = config.client_suspicion_ttl_sec;
        nof_heartbeat_interval_sec = config.nof_heartbeat_interval_sec;
        nof_heartbeat_probe_timeout_ms = config.nof_heartbeat_probe_timeout_ms;
        nof_heartbeat_failures_threshold =
            config.nof_heartbeat_failures_threshold;
        enable_ha = config.enable_ha;
        enable_offload = config.enable_offload;
        offload_on_evict = config.offload_on_evict;
        offload_force_evict = config.offload_force_evict;
        offloading_queue_limit = config.offloading_queue_limit;
        offload_cap_ratio = config.offload_cap_ratio;
        offload_on_evict_async = config.offload_on_evict_async;
        offload_on_evict_stall_ms = config.offload_on_evict_stall_ms;
        offload_on_evict_backoff_ms = config.offload_on_evict_backoff_ms;
        offload_ordered_buckets = config.offload_ordered_buckets;
        direct_ssd_mode = config.direct_ssd_mode;
        promotion_on_hit = config.promotion_on_hit;
        promotion_admission_threshold = config.promotion_admission_threshold;
        promotion_queue_limit = config.promotion_queue_limit;
        promotion_max_per_heartbeat = config.promotion_max_per_heartbeat;
        dynamic_replication_mode = config.dynamic_replication_mode;
        dynamic_replication_heat_window_seconds =
            config.dynamic_replication_heat_window_seconds;
        dynamic_replication_admission_qps_threshold =
            config.dynamic_replication_admission_qps_threshold;
        dynamic_replication_max_memory_replicas =
            config.dynamic_replication_max_memory_replicas;
        enable_kv_events = config.enable_kv_events;
        kv_events_bind_endpoint = config.kv_events_bind_endpoint;
        kv_events_model_name = config.kv_events_model_name;
        kv_events_backend_id = config.kv_events_backend_id;
        kv_events_tenant_id = config.kv_events_tenant_id;
        kv_events_additional_salt = config.kv_events_additional_salt;
        kv_events_lora_name = config.kv_events_lora_name;
        kv_events_block_size = config.kv_events_block_size;
        kv_events_dp_rank = config.kv_events_dp_rank;
        kv_events_emit_legacy_compat = config.kv_events_emit_legacy_compat;
        kv_events_emit_object_key = config.kv_events_emit_object_key;
        kv_events_queue_capacity = config.kv_events_queue_capacity;
        ha_backend_type = config.ha_backend_type;
        ha_redis_expected_replicas_per_shard =
            config.ha_redis_expected_replicas_per_shard;
        ha_backend_connstring = ResolveConfiguredHABackendConnstring(
            ha_backend_type, config.ha_backend_connstring,
            config.etcd_endpoints);
        enable_oplog = config.enable_oplog;
        weight_management_oplog_capability_confirmed =
            config.weight_management_oplog_capability_confirmed;
        weight_import_idle_timeout_ms = config.weight_import_idle_timeout_ms;
        enable_oplog_snapshot = config.enable_oplog_snapshot;
        snapshot_chunk_object_count = config.snapshot_chunk_object_count;
        oplog_prune_chunk_batch_count = config.oplog_prune_chunk_batch_count;
        oplog_prune_max_batches_per_second =
            config.oplog_prune_max_batches_per_second;
        oplog_poll_interval_ms = config.oplog_poll_interval_ms;
        oplog_batch_max_entries = config.oplog_batch_max_entries;
        oplog_max_pending_entries = config.oplog_max_pending_entries;
        oplog_batch_max_bytes = config.oplog_batch_max_bytes;
        oplog_batch_linger_ms = config.oplog_batch_linger_ms;
        oplog_max_inflight_uploads = config.oplog_max_inflight_uploads;
        oplog_batch_encoding =
            ResolveOpLogBatchEncodingOrThrow(config.oplog_batch_encoding);
        enable_oplog_external_body = config.enable_oplog_external_body;
        oplog_external_body_threshold_bytes =
            config.oplog_external_body_threshold_bytes;
        oplog_standby_max_batches_per_poll =
            config.oplog_standby_max_batches_per_poll;
        cluster_id = config.cluster_id;
        root_fs_dir = config.root_fs_dir;
        global_file_segment_size = config.global_file_segment_size;
        enable_disk_eviction = config.enable_disk_eviction;
        quota_bytes = config.quota_bytes;
        enable_multi_tenants = config.enable_multi_tenants;
        tenant_quota_connector_type = config.tenant_quota_connector_type;
        tenant_quota_connector_uri = config.tenant_quota_connector_uri;

        // Convert string memory_allocator to BufferAllocatorType enum
        if (config.memory_allocator == "cachelib") {
            memory_allocator = mooncake::BufferAllocatorType::CACHELIB;
        } else {
            memory_allocator = mooncake::BufferAllocatorType::OFFSET;
        }

        // Convert string allocation_strategy to AllocationStrategyType enum
        if (config.allocation_strategy == "free_ratio_first") {
            allocation_strategy_type = AllocationStrategyType::FREE_RATIO_FIRST;
        } else if (config.allocation_strategy == "cxl") {
            allocation_strategy_type = AllocationStrategyType::CXL;
        } else if (config.allocation_strategy == "random") {
            allocation_strategy_type = AllocationStrategyType::RANDOM;
        } else if (config.allocation_strategy == "ssd_free_ratio_first") {
            allocation_strategy_type =
                AllocationStrategyType::SSD_FREE_RATIO_FIRST;
        } else if (config.allocation_strategy == "local_first") {
            allocation_strategy_type = AllocationStrategyType::LOCAL_FIRST;
        } else {
            LOG(WARNING) << "Unrecognized allocation_strategy value: '"
                         << config.allocation_strategy
                         << "'. Defaulting to 'random'. "
                         << "Valid options are: random, free_ratio_first, cxl, "
                            "ssd_free_ratio_first, local_first "
                            "(case-sensitive)";
            allocation_strategy_type = AllocationStrategyType::RANDOM;
        }

        put_start_discard_timeout_sec = config.put_start_discard_timeout_sec;
        put_start_release_timeout_sec = config.put_start_release_timeout_sec;

        snapshot_interval_seconds = config.snapshot_interval_seconds;
        snapshot_object_store_type = config.snapshot_object_store_type;
        kv_cache_kind_evict = config.kv_cache_kind_evict;
        max_total_finished_tasks = config.max_total_finished_tasks;
        max_total_pending_tasks = config.max_total_pending_tasks;
        max_total_processing_tasks = config.max_total_processing_tasks;
        pending_task_timeout_sec = config.pending_task_timeout_sec;
        processing_task_timeout_sec = config.processing_task_timeout_sec;
        max_retry_attempts = config.max_retry_attempts;
        cxl_path = config.cxl_path;
        cxl_size = config.cxl_size;
        enable_cxl = config.enable_cxl;
    }

    // From MasterServiceSupervisorConfig, enable_ha is set to true
    WrappedMasterServiceConfig(const MasterServiceSupervisorConfig& config,
                               ViewVersionId view_version_param)
        : WrappedMasterServiceConfig() {
        const auto metrics = config.metrics.Get();

        // Set required parameters using assignment operator
        default_kv_lease_ttl = config.default_kv_lease_ttl;

        // Set optional parameters (these have default values)
        default_kv_soft_pin_ttl = config.default_kv_soft_pin_ttl;
        max_kv_soft_pin_ttl = config.max_kv_soft_pin_ttl;
        weight_migration_max_members_per_round =
            config.weight_migration_max_members_per_round;
        weight_migration_max_bytes_per_round =
            config.weight_migration_max_bytes_per_round;
        allow_evict_soft_pinned_objects =
            config.allow_evict_soft_pinned_objects;
        enable_metric_reporting = metrics.enabled;
        http_port = static_cast<uint16_t>(metrics.port);
        eviction_ratio = config.eviction_ratio;
        eviction_high_watermark_ratio = config.eviction_high_watermark_ratio;
        tenant_eviction_high_watermark_ratio =
            config.tenant_eviction_high_watermark_ratio;
        eviction_worker_threads = config.eviction_worker_threads;
        eviction_age_ms_per_prefix_token =
            config.eviction_age_ms_per_prefix_token;
        nof_eviction_ratio = config.nof_eviction_ratio;
        nof_eviction_high_watermark_ratio =
            config.nof_eviction_high_watermark_ratio;
        view_version = view_version_param;
        client_active_ttl_sec = config.client_active_ttl_sec;
        client_suspicion_ttl_sec = config.client_suspicion_ttl_sec;
        nof_heartbeat_interval_sec = config.nof_heartbeat_interval_sec;
        nof_heartbeat_probe_timeout_ms = config.nof_heartbeat_probe_timeout_ms;
        nof_heartbeat_failures_threshold =
            config.nof_heartbeat_failures_threshold;
        enable_ha =
            true;  // This is used in HA mode, so enable_ha should be true
        enable_offload = config.enable_offload;
        offload_on_evict = config.offload_on_evict;
        offload_force_evict = config.offload_force_evict;
        offloading_queue_limit = config.offloading_queue_limit;
        offload_cap_ratio = config.offload_cap_ratio;
        offload_on_evict_async = config.offload_on_evict_async;
        offload_on_evict_stall_ms = config.offload_on_evict_stall_ms;
        offload_on_evict_backoff_ms = config.offload_on_evict_backoff_ms;
        offload_ordered_buckets = config.offload_ordered_buckets;
        direct_ssd_mode = config.direct_ssd_mode;
        promotion_on_hit = config.promotion_on_hit;
        promotion_admission_threshold = config.promotion_admission_threshold;
        promotion_queue_limit = config.promotion_queue_limit;
        promotion_max_per_heartbeat = config.promotion_max_per_heartbeat;
        dynamic_replication_mode = config.dynamic_replication_mode;
        dynamic_replication_heat_window_seconds =
            config.dynamic_replication_heat_window_seconds;
        dynamic_replication_admission_qps_threshold =
            config.dynamic_replication_admission_qps_threshold;
        dynamic_replication_max_memory_replicas =
            config.dynamic_replication_max_memory_replicas;
        enable_kv_events = config.enable_kv_events;
        kv_events_bind_endpoint = config.kv_events_bind_endpoint;
        kv_events_model_name = config.kv_events_model_name;
        kv_events_backend_id = config.kv_events_backend_id;
        kv_events_tenant_id = config.kv_events_tenant_id;
        kv_events_additional_salt = config.kv_events_additional_salt;
        kv_events_lora_name = config.kv_events_lora_name;
        kv_events_block_size = config.kv_events_block_size;
        kv_events_dp_rank = config.kv_events_dp_rank;
        kv_events_emit_legacy_compat = config.kv_events_emit_legacy_compat;
        kv_events_emit_object_key = config.kv_events_emit_object_key;
        kv_events_queue_capacity = config.kv_events_queue_capacity;
        ha_backend_type = config.ha_backend_type;
        ha_redis_expected_replicas_per_shard =
            config.ha_redis_expected_replicas_per_shard;
        ha_backend_connstring = ResolveConfiguredHABackendConnstring(
            ha_backend_type, config.ha_backend_connstring,
            config.etcd_endpoints);
        enable_oplog = config.enable_oplog;
        weight_management_oplog_capability_confirmed =
            config.weight_management_oplog_capability_confirmed;
        weight_import_idle_timeout_ms = config.weight_import_idle_timeout_ms;
        enable_oplog_snapshot = config.enable_oplog_snapshot;
        snapshot_chunk_object_count = config.snapshot_chunk_object_count;
        oplog_prune_chunk_batch_count = config.oplog_prune_chunk_batch_count;
        oplog_prune_max_batches_per_second =
            config.oplog_prune_max_batches_per_second;
        oplog_poll_interval_ms = config.oplog_poll_interval_ms;
        oplog_batch_max_entries = config.oplog_batch_max_entries;
        oplog_max_pending_entries = config.oplog_max_pending_entries;
        oplog_batch_max_bytes = config.oplog_batch_max_bytes;
        oplog_batch_linger_ms = config.oplog_batch_linger_ms;
        oplog_max_inflight_uploads = config.oplog_max_inflight_uploads;
        oplog_batch_encoding = config.oplog_batch_encoding;
        enable_oplog_external_body = config.enable_oplog_external_body;
        oplog_external_body_threshold_bytes =
            config.oplog_external_body_threshold_bytes;
        oplog_standby_max_batches_per_poll =
            config.oplog_standby_max_batches_per_poll;
        cluster_id = config.cluster_id;
        root_fs_dir = config.root_fs_dir;
        global_file_segment_size = config.global_file_segment_size;
        memory_allocator = config.memory_allocator;
        allocation_strategy_type = config.allocation_strategy_type;
        enable_disk_eviction = config.enable_disk_eviction;
        quota_bytes = config.quota_bytes;
        enable_multi_tenants = config.enable_multi_tenants;
        tenant_quota_connector_type = config.tenant_quota_connector_type;
        tenant_quota_connector_uri = config.tenant_quota_connector_uri;
        put_start_discard_timeout_sec = config.put_start_discard_timeout_sec;
        put_start_release_timeout_sec = config.put_start_release_timeout_sec;

        snapshot_interval_seconds = config.snapshot_interval_seconds;
        snapshot_object_store_type = config.snapshot_object_store_type;
        kv_cache_kind_evict = config.kv_cache_kind_evict;
        max_total_finished_tasks = config.max_total_finished_tasks;
        max_total_pending_tasks = config.max_total_pending_tasks;
        max_total_processing_tasks = config.max_total_processing_tasks;
        pending_task_timeout_sec = config.pending_task_timeout_sec;
        processing_task_timeout_sec = config.processing_task_timeout_sec;
        max_retry_attempts = config.max_retry_attempts;

        cxl_path = config.cxl_path;
        cxl_size = config.cxl_size;
        enable_cxl = config.enable_cxl;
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
    double eviction_age_ms_per_prefix_token_ =
        DEFAULT_EVICTION_AGE_MS_PER_PREFIX_TOKEN;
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
    bool direct_ssd_mode_ = false;
    std::string ha_backend_type_ = "etcd";
    std::string ha_backend_connstring_;
    uint32_t ha_redis_expected_replicas_per_shard_ = 0;
    // OpLog store configuration
    bool enable_oplog_ = false;
    bool weight_management_oplog_capability_confirmed_ = false;
    uint64_t weight_import_idle_timeout_ms_ = 5 * 60 * 1000;
    uint64_t weight_reconciliation_interval_ms_ = 30000;
    bool enable_oplog_snapshot_ = false;
    uint64_t snapshot_chunk_object_count_ = 1000000;
    uint64_t oplog_prune_chunk_batch_count_ = 10;
    uint64_t oplog_prune_max_batches_per_second_ = 50;
    int oplog_poll_interval_ms_ = 1000;
    uint32_t oplog_batch_max_entries_ = 1024;
    uint32_t oplog_max_pending_entries_ = 0;
    uint64_t oplog_batch_max_bytes_ = 0;
    uint32_t oplog_batch_linger_ms_ = 0;
    uint32_t oplog_max_inflight_uploads_ = 0;
    OpLogBatchEncoding oplog_batch_encoding_ = OpLogBatchEncoding::kJsonV1;
    bool enable_oplog_external_body_ = false;
    size_t oplog_external_body_threshold_bytes_ = 0;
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

    MasterServiceConfigBuilder& set_eviction_age_ms_per_prefix_token(
        double ms) {
        eviction_age_ms_per_prefix_token_ = ms;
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

    MasterServiceConfigBuilder& set_direct_ssd_mode(bool enable) {
        direct_ssd_mode_ = enable;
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

    MasterServiceConfigBuilder& set_weight_reconciliation_interval_ms(
        uint64_t interval_ms) {
        weight_reconciliation_interval_ms_ = interval_ms;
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

    MasterServiceConfigBuilder& set_oplog_max_pending_entries(
        uint32_t entries) {
        oplog_max_pending_entries_ = entries;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_batch_max_bytes(uint64_t bytes) {
        oplog_batch_max_bytes_ = bytes;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_batch_linger_ms(uint32_t linger_ms) {
        oplog_batch_linger_ms_ = linger_ms;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_max_inflight_uploads(
        uint32_t uploads) {
        oplog_max_inflight_uploads_ = uploads;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_batch_encoding(
        OpLogBatchEncoding encoding) {
        oplog_batch_encoding_ = encoding;
        return *this;
    }

    MasterServiceConfigBuilder& set_enable_oplog_external_body(bool enable) {
        enable_oplog_external_body_ = enable;
        return *this;
    }

    MasterServiceConfigBuilder& set_oplog_external_body_threshold_bytes(
        size_t threshold_bytes) {
        oplog_external_body_threshold_bytes_ = threshold_bytes;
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
struct TaskManagerConfig {
    uint32_t max_total_finished_tasks;
    uint32_t max_total_pending_tasks;
    uint32_t max_total_processing_tasks;
    uint64_t pending_task_timeout_sec;
    uint64_t processing_task_timeout_sec;
    uint32_t max_retry_attempts;
};

class MasterServiceConfig {
   public:
    // Parallel eviction workers. Callbacks that do not support concurrent
    // execution stay serial. Default 0 = ceil(filed keys / 16M), clamped
    // to [1, 64] each round; explicit counts [1, 64] override automatic sizing.
    // Set from the master's -eviction_worker_threads flag or config key.
    uint32_t eviction_worker_threads = DEFAULT_EVICTION_WORKER_THREADS;
    double eviction_age_ms_per_prefix_token =
        DEFAULT_EVICTION_AGE_MS_PER_PREFIX_TOKEN;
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
    bool direct_ssd_mode = false;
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
    // Background weight reconciliation cadence; default 30s, must be positive.
    uint64_t weight_reconciliation_interval_ms = 30000;
    bool enable_oplog_snapshot = false;
    uint64_t snapshot_chunk_object_count = 1000000;
    uint64_t oplog_prune_chunk_batch_count = 10;
    uint64_t oplog_prune_max_batches_per_second = 50;
    int oplog_poll_interval_ms = 1000;
    uint32_t oplog_batch_max_entries = 1024;
    uint32_t oplog_max_pending_entries = 0;
    uint64_t oplog_batch_max_bytes = 0;
    uint32_t oplog_batch_linger_ms = 0;
    uint32_t oplog_max_inflight_uploads = 0;
    OpLogBatchEncoding oplog_batch_encoding = OpLogBatchEncoding::kJsonV1;
    bool enable_oplog_external_body = false;
    size_t oplog_external_body_threshold_bytes = 0;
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
    MasterServiceConfig() = default;

    // From WrappedMasterServiceConfig
    MasterServiceConfig(const WrappedMasterServiceConfig& config) {
        auto cxl_allocator_type = BufferAllocatorType::CACHELIB;

        default_kv_lease_ttl = config.default_kv_lease_ttl;
        default_kv_soft_pin_ttl = config.default_kv_soft_pin_ttl;
        max_kv_soft_pin_ttl = config.max_kv_soft_pin_ttl;
        weight_migration_max_members_per_round =
            config.weight_migration_max_members_per_round;
        weight_migration_max_bytes_per_round =
            config.weight_migration_max_bytes_per_round;
        allow_evict_soft_pinned_objects =
            config.allow_evict_soft_pinned_objects;
        eviction_ratio = config.eviction_ratio;
        eviction_high_watermark_ratio = config.eviction_high_watermark_ratio;
        tenant_eviction_high_watermark_ratio =
            config.tenant_eviction_high_watermark_ratio;
        eviction_worker_threads = config.eviction_worker_threads;
        eviction_age_ms_per_prefix_token =
            config.eviction_age_ms_per_prefix_token;
        nof_eviction_ratio = config.nof_eviction_ratio;
        nof_eviction_high_watermark_ratio =
            config.nof_eviction_high_watermark_ratio;
        view_version = config.view_version;
        client_active_ttl_sec = config.client_active_ttl_sec;
        client_suspicion_ttl_sec = config.client_suspicion_ttl_sec;
        nof_heartbeat_interval_sec = config.nof_heartbeat_interval_sec;
        nof_heartbeat_probe_timeout_ms = config.nof_heartbeat_probe_timeout_ms;
        nof_heartbeat_failures_threshold =
            config.nof_heartbeat_failures_threshold;
        enable_ha = config.enable_ha;
        offload_config.enable_offload = config.enable_offload;
        offload_config.offload_on_evict = config.offload_on_evict;
        offload_config.offload_force_evict = config.offload_force_evict;
        offload_config.offloading_queue_limit = config.offloading_queue_limit;
        offload_config.offload_cap_ratio = config.offload_cap_ratio;
        offload_config.offload_on_evict_async = config.offload_on_evict_async;
        offload_config.offload_on_evict_stall_ms =
            config.offload_on_evict_stall_ms;
        offload_config.offload_on_evict_backoff_ms =
            config.offload_on_evict_backoff_ms;
        offload_config.offload_ordered_buckets = config.offload_ordered_buckets;
        direct_ssd_mode = config.direct_ssd_mode;
        promotion_on_hit = config.promotion_on_hit;
        promotion_admission_threshold = config.promotion_admission_threshold;
        promotion_queue_limit = config.promotion_queue_limit;
        promotion_max_per_heartbeat = config.promotion_max_per_heartbeat;
        dynamic_replication_mode = config.dynamic_replication_mode;
        dynamic_replication_heat_window_seconds =
            config.dynamic_replication_heat_window_seconds;
        dynamic_replication_admission_qps_threshold =
            config.dynamic_replication_admission_qps_threshold;
        dynamic_replication_max_memory_replicas =
            config.dynamic_replication_max_memory_replicas;
        enable_kv_events = config.enable_kv_events;
        kv_events_bind_endpoint = config.kv_events_bind_endpoint;
        kv_events_model_name = config.kv_events_model_name;
        kv_events_backend_id = config.kv_events_backend_id;
        kv_events_tenant_id = config.kv_events_tenant_id;
        kv_events_additional_salt = config.kv_events_additional_salt;
        kv_events_lora_name = config.kv_events_lora_name;
        kv_events_block_size = config.kv_events_block_size;
        kv_events_dp_rank = config.kv_events_dp_rank;
        kv_events_emit_legacy_compat = config.kv_events_emit_legacy_compat;
        kv_events_emit_object_key = config.kv_events_emit_object_key;
        kv_events_queue_capacity = config.kv_events_queue_capacity;
        ha_backend_type = config.ha_backend_type;
        ha_redis_expected_replicas_per_shard =
            config.ha_redis_expected_replicas_per_shard;
        ha_backend_connstring = config.ha_backend_connstring;
        enable_oplog = config.enable_oplog;
        weight_management_oplog_capability_confirmed =
            config.weight_management_oplog_capability_confirmed;
        weight_import_idle_timeout_ms = config.weight_import_idle_timeout_ms;
        weight_reconciliation_interval_ms =
            config.weight_reconciliation_interval_ms;
        enable_oplog_snapshot = config.enable_oplog_snapshot;
        snapshot_chunk_object_count = config.snapshot_chunk_object_count;
        oplog_prune_chunk_batch_count = config.oplog_prune_chunk_batch_count;
        oplog_prune_max_batches_per_second =
            config.oplog_prune_max_batches_per_second;
        oplog_poll_interval_ms = config.oplog_poll_interval_ms;
        oplog_batch_max_entries = config.oplog_batch_max_entries;
        oplog_max_pending_entries = config.oplog_max_pending_entries;
        oplog_batch_max_bytes = config.oplog_batch_max_bytes;
        oplog_batch_linger_ms = config.oplog_batch_linger_ms;
        oplog_max_inflight_uploads = config.oplog_max_inflight_uploads;
        oplog_batch_encoding = config.oplog_batch_encoding;
        enable_oplog_external_body = config.enable_oplog_external_body;
        oplog_external_body_threshold_bytes =
            config.oplog_external_body_threshold_bytes;
        oplog_standby_max_batches_per_poll =
            config.oplog_standby_max_batches_per_poll;
        cluster_id = config.cluster_id;
        root_fs_dir = config.root_fs_dir;
        global_file_segment_size = config.global_file_segment_size;
        memory_allocator =
            config.enable_cxl ? cxl_allocator_type : config.memory_allocator;
        allocation_strategy_type = config.allocation_strategy_type;
        enable_disk_eviction = config.enable_disk_eviction;
        quota_bytes = config.quota_bytes;
        enable_multi_tenants = config.enable_multi_tenants;
        tenant_quota_connector_type = config.tenant_quota_connector_type;
        tenant_quota_connector_uri = config.tenant_quota_connector_uri;
        put_start_discard_timeout_sec = config.put_start_discard_timeout_sec;
        put_start_release_timeout_sec = config.put_start_release_timeout_sec;

        snapshot_interval_seconds = config.snapshot_interval_seconds;
        snapshot_object_store_type = config.snapshot_object_store_type;
        kv_cache_kind_evict = config.kv_cache_kind_evict;

        task_manager_config.max_total_finished_tasks =
            config.max_total_finished_tasks;
        task_manager_config.max_total_pending_tasks =
            config.max_total_pending_tasks;
        task_manager_config.max_total_processing_tasks =
            config.max_total_processing_tasks;
        task_manager_config.pending_task_timeout_sec =
            config.pending_task_timeout_sec;
        task_manager_config.processing_task_timeout_sec =
            config.processing_task_timeout_sec;
        task_manager_config.max_retry_attempts = config.max_retry_attempts;
        cxl_path = config.cxl_path;
        cxl_size = config.cxl_size;
        enable_cxl = config.enable_cxl;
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
    config.eviction_age_ms_per_prefix_token = eviction_age_ms_per_prefix_token_;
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
    config.direct_ssd_mode = direct_ssd_mode_;
    config.ha_backend_type = ha_backend_type_;
    config.ha_backend_connstring = ha_backend_connstring_;
    config.ha_redis_expected_replicas_per_shard =
        ha_redis_expected_replicas_per_shard_;
    config.enable_oplog = enable_oplog_;
    config.weight_management_oplog_capability_confirmed =
        weight_management_oplog_capability_confirmed_;
    config.weight_import_idle_timeout_ms = weight_import_idle_timeout_ms_;
    config.weight_reconciliation_interval_ms =
        weight_reconciliation_interval_ms_;
    config.enable_oplog_snapshot = enable_oplog_snapshot_;
    config.snapshot_chunk_object_count = snapshot_chunk_object_count_;
    config.oplog_prune_chunk_batch_count = oplog_prune_chunk_batch_count_;
    config.oplog_prune_max_batches_per_second =
        oplog_prune_max_batches_per_second_;
    config.oplog_poll_interval_ms = oplog_poll_interval_ms_;
    config.oplog_batch_max_entries = oplog_batch_max_entries_;
    config.oplog_max_pending_entries = oplog_max_pending_entries_;
    config.oplog_batch_max_bytes = oplog_batch_max_bytes_;
    config.oplog_batch_linger_ms = oplog_batch_linger_ms_;
    config.oplog_max_inflight_uploads = oplog_max_inflight_uploads_;
    config.oplog_batch_encoding = oplog_batch_encoding_;
    config.enable_oplog_external_body = enable_oplog_external_body_;
    config.oplog_external_body_threshold_bytes =
        oplog_external_body_threshold_bytes_;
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
    std::optional<bool> offload_on_evict;
    std::optional<bool> offload_on_evict_async;
    std::optional<bool> offload_ordered_buckets;
    std::optional<bool> direct_ssd_mode;
    std::optional<bool> enable_cxl;
    std::optional<std::string> cxl_path;
    std::optional<size_t> cxl_size;
    std::optional<double> eviction_high_watermark_ratio;
    std::optional<std::string> root_fs_dir;
    std::optional<bool> enable_disk_eviction;
    std::optional<uint64_t> quota_bytes;
    std::optional<bool> enable_multi_tenants;
    std::optional<std::string> tenant_quota_connector_uri;
    std::optional<uint64_t> weight_reconciliation_interval_ms;
};

// Builder class for InProcMasterConfig
class InProcMasterConfigBuilder {
   private:
    std::optional<int> rpc_port_ = std::nullopt;
    std::optional<int> http_metrics_port_ = std::nullopt;
    std::optional<int> http_metadata_port_ = std::nullopt;
    std::optional<uint64_t> default_kv_lease_ttl_ = std::nullopt;
    std::optional<bool> enable_offload_ = std::nullopt;
    std::optional<bool> offload_on_evict_ = std::nullopt;
    std::optional<bool> offload_on_evict_async_ = std::nullopt;
    std::optional<bool> offload_ordered_buckets_ = std::nullopt;
    std::optional<bool> direct_ssd_mode_ = std::nullopt;
    std::optional<bool> enable_cxl_ = std::nullopt;
    std::optional<std::string> cxl_path_ = std::nullopt;
    std::optional<size_t> cxl_size_ = std::nullopt;
    std::optional<double> eviction_high_watermark_ratio_ = std::nullopt;
    std::optional<std::string> root_fs_dir_ = std::nullopt;
    std::optional<bool> enable_disk_eviction_ = std::nullopt;
    std::optional<uint64_t> quota_bytes_ = std::nullopt;
    std::optional<bool> enable_multi_tenants_ = std::nullopt;
    std::optional<std::string> tenant_quota_connector_uri_ = std::nullopt;
    std::optional<uint64_t> weight_reconciliation_interval_ms_ = std::nullopt;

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

    InProcMasterConfigBuilder& set_offload_on_evict(bool enable) {
        offload_on_evict_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_offload_on_evict_async(bool enable) {
        offload_on_evict_async_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_offload_ordered_buckets(bool enable) {
        offload_ordered_buckets_ = enable;
        return *this;
    }

    InProcMasterConfigBuilder& set_direct_ssd_mode(bool enable) {
        direct_ssd_mode_ = enable;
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

    InProcMasterConfigBuilder& set_weight_reconciliation_interval_ms(
        uint64_t interval_ms) {
        weight_reconciliation_interval_ms_ = interval_ms;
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
    config.offload_on_evict = offload_on_evict_;
    config.offload_on_evict_async = offload_on_evict_async_;
    config.offload_ordered_buckets = offload_ordered_buckets_;
    config.direct_ssd_mode = direct_ssd_mode_;
    config.enable_cxl = enable_cxl_;
    config.cxl_path = cxl_path_;
    config.cxl_size = cxl_size_;
    config.eviction_high_watermark_ratio = eviction_high_watermark_ratio_;
    config.root_fs_dir = root_fs_dir_;
    config.enable_disk_eviction = enable_disk_eviction_;
    config.quota_bytes = quota_bytes_;
    config.enable_multi_tenants = enable_multi_tenants_;
    config.tenant_quota_connector_uri = tenant_quota_connector_uri_;
    config.weight_reconciliation_interval_ms =
        weight_reconciliation_interval_ms_;
    return config;
}

}  // namespace mooncake
