#pragma once

#include <cstdint>
#include <string>

#include "common/types.h"
#include "ha/oplog/redis_oplog_limits.h"

namespace mooncake {

struct P2PMasterConfig {
    struct Rpc {
        uint32_t port = 50051;
        uint32_t thread_num = 4;
        std::string address = "0.0.0.0";
        std::string interface;
        int32_t connection_timeout_seconds = 0;
        bool enable_tcp_no_delay = true;
        uint32_t heartbeat_port = 0;
        uint32_t heartbeat_thread_num = 1;
    } rpc;

    struct Metrics {
        bool enable_reporting = true;
        uint32_t http_port = 9003;
        std::string host = "0.0.0.0";
    } metrics;

    struct ClientLifecycle {
        int64_t live_ttl_seconds = DEFAULT_CLIENT_LIVE_TTL_SEC;
        int64_t crashed_ttl_seconds = DEFAULT_CLIENT_CRASHED_TTL_SEC;
    } client_lifecycle;

    struct Routes {
        uint64_t max_clients_per_key = 1;
    } routes;

    struct Redis {
        std::string endpoint;
        std::string username;
        std::string password;
        int db_index = 0;
        int master_view_ttl_seconds = 4;
        int heartbeat_interval_seconds = 1;
    } redis;

    struct OpLog {
        bool enabled = false;
        uint64_t election_max_standby_lag_entries = 0;
        std::string store_type = "localfs";
        std::string data_dir = "/tmp/mooncake_oplog";
        uint64_t async_queue_max_entries = 100000;
        uint32_t async_write_batch_size = kDefaultRedisOpLogWriteBatchSize;
        std::string async_queue_overflow_mode = "reject";
        uint64_t best_effort_max_retries = 3;
        uint32_t latest_stall_timeout_sec = 10;
        uint32_t catchup_stall_timeout_sec = 10;
        bool enable_auto_trim = false;
        uint32_t auto_trim_interval_sec = 10;
        uint64_t trim_retention_entries = 100000;
        uint64_t trim_delete_batch_size = 10000;
        uint32_t trim_min_snapshot_ready_standby_count = 1;
    } oplog;

    struct HA {
        bool enabled = false;
        ElectionBackend election_backend = ElectionBackend::ETCD;
        std::string etcd_endpoints;
        uint32_t snapshot_service_port = 0;
        std::string snapshot_service_endpoint;
        std::string snapshot_sources;
        uint32_t snapshot_chunk_size = 256;
        uint32_t standby_oplog_pending_max_entries = 1000;
        uint32_t standby_oplog_poll_batch_size = 1000;
    } ha;

    static constexpr uint32_t kMaxKvcsProbeBatchSize = 4096;
    // Runtime changes affect only this Master service instance.
    bool kvcs_enabled = false;
    // Key and layout bytes, excluding bookkeeping overhead. Zero disables KVCS.
    uint64_t kvcs_index_max_bytes = 0;
    // Startup setting, in [1, kMaxKvcsProbeBatchSize].
    uint32_t kvcs_probe_batch_size = kMaxKvcsProbeBatchSize;
    std::string cluster_id = DEFAULT_CLUSTER_ID;
};

}  // namespace mooncake
