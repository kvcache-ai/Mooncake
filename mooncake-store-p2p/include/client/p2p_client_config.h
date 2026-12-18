#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <json/value.h>

#include "common/types.h"

namespace mooncake {

class TransferEngine;

struct DummyClientConfig {
    // Size of the memory pool in bytes.
    size_t mem_pool_size = 0;

    // Size of the local buffer in bytes.
    // The local buffer will be registered as shm and shared to real client.
    size_t local_buffer_size = 0;

    // RPC connection string to real client ("ip:port").
    std::string real_client_addr;

    // The IPC socket path between dummy and real client.
    std::string ipc_socket_path;
};

enum class LocalTransferMode {
    MEMCPY = 0,
    TE = 1,
};

[[nodiscard]] inline bool IsP2PDataProtocol(std::string_view protocol) {
    return protocol == "tcp" || protocol == "rdma" || protocol == "ascend";
}

struct P2PClientConfig {
    // Original TE server name, including any transport-specific information.
    std::string local_hostname;

    // Connection string for metadata service
    std::string metadata_connstring;

    // Transport protocol (e.g., "tcp", "rdma", "ascend").
    std::string protocol = "tcp";

    // Comma-separated RDMA device names.
    // Optional with default auto-discovery.
    // Only required when auto-discovery is disabled
    // (set env `MC_MS_AUTO_DISC=0`).
    std::optional<std::string> rdma_devices = std::nullopt;

    // Master discovery entry, interpreted by the selected native client.
    std::string master_server_entry = "127.0.0.1:50051";

    // Size of the local buffer (0 to skip).
    // For the case which separately deploys real client and dummy client,
    // the `local_buffer_size` could be 0, which means the local buffer is
    // shared by dummy client.
    // For the case which integrates real client,
    // if the `local_buffer_size` is 0, some interfaces might fail to work.
    uint64_t local_buffer_size = 0;

    // Optional metric labels for the client
    std::map<std::string, std::string> labels = {};

    // Optional TransferEngine instance.
    // If not provided, it will be created by client_service.
    std::shared_ptr<TransferEngine> transfer_engine = nullptr;

    // The IPC socket path between dummy and real clients.
    // If use integrated deployment, this could be empty.
    std::string ipc_socket_path;

    // Dedicated master heartbeat port; must match --heartbeat_rpc_port.
    // Zero sends heartbeats to the main RPC port.
    uint16_t heartbeat_rpc_port = 0;
    // Client connection/request timeout for heartbeat RPCs; must be positive.
    int32_t heartbeat_rpc_timeout_ms = 1000;

    // Port for HTTP server.
    // Only used when enable_http_server is true.
    uint16_t http_port = 9003;

    // Whether to enable HTTP server.
    bool enable_http_server = true;

    // P2P metrics; centralized metrics use native environment controls.
    bool enable_metric_collection = true;
    uint64_t metric_report_interval_seconds = 60;

    // Master discovery cluster ID for both redis:// and etcd://.
    std::string redis_cluster_id = DEFAULT_CLUSTER_ID;

    // Redis-only discovery settings.
    std::string redis_username;
    std::string redis_password;
    int redis_db_index = 0;
    int redis_master_view_ttl_sec = 4;  // Redis master_view TTL in seconds.
    // Master-side Redis master_view refresh interval. Must be less than
    // redis_master_view_ttl_sec.
    int redis_heartbeat_interval_sec = 1;

    // Skip Master discovery/registration/heartbeat until an explicit /register.
    // Startup-only policy; master_server_entry is retained for the later join.
    bool start_local_only = false;

    // Parsed runtime read/write config JSON.
    // Loaded from file path, inline JSON string, or env MC_RUNTIME_CONFIG
    Json::Value runtime_config_json;

    // Port for P2P RPC service.
    uint16_t client_rpc_port = 12345;

    // Num threads for P2P RPC service.
    uint32_t rpc_thread_num = 2;

    // Parsed custom tiered backend configuration
    Json::Value tiered_backend_config;

    // Select the local data-plane implementation through the tier JSON.
    std::string data_manager_version = "v1";

    // Number of TieredBackend metadata index shards (and matching DataManager
    // pending-write/pinned-key lease shards). Higher values reduce contention.
    size_t lock_shard_count = 1024;

    // RouteCache is disabled by default
    // each size of route entry is about 240B:
    // Aligned Node(64B) + hash_bucket(8B) + Key(assume 64B)
    // + P2PRouteData(each item is 96B and count is 8B)
    size_t route_cache_max_memory_bytes = 0;  // 0 disables RouteCache.
    uint64_t route_cache_ttl_ms = 60 * 1000;  // 1min

    // Async route notification.
    // async_sender_thread_count > 0 enables async notifier.
    // async_route_queue_size controls queue capacity
    // (minimum async_max_batch_size * async_sender_thread_count).
    size_t async_sender_thread_count = 4;
    size_t async_max_batch_size = 2000;
    size_t async_route_queue_size = 0;

    // Local transfer mode for P2P local Get/Put path.
    // - MEMCPY: copy through local CPU memory path
    // - TE: transfer through local TransferEngine path
    LocalTransferMode local_transfer_mode = LocalTransferMode::TE;

    // Local I/O workers: both modes in V2, MEMCPY only in V1.
    // 0 defers local I/O until the caller waits on the task.
    size_t local_io_worker_num = 32;

    // Size of the dedicated coro_io pool for TE wait coroutines
    // (poll getTransferStatus, yield via sleep_for) in DataManager: local TE
    // Put/Get and remote forward TE (co_await) paths. Independent of
    // local_transfer_mode. 0 means synchronous TE wait on the caller thread.
    size_t te_async_poll_worker_num = 32;

    // Business coroutine pool, independent of TE polling.
    // 0 selects hardware_concurrency(), with a minimum of one worker.
    size_t business_coro_worker_num = 32;

    // PreWrite / PinKey key lease: maximum time (ms) a key may stay in
    // intermediate (lease-protected) state before expiring.
    static constexpr uint32_t kP2pDefaultKeyLeaseDurationMs = 5000;
    // Interval (ms) for the background scanner that removes expired leases.
    static constexpr uint32_t kP2pDefaultKeyLeaseScanIntervalMs = 1000;
    uint32_t p2p_key_lease_duration_ms = kP2pDefaultKeyLeaseDurationMs;
    uint32_t p2p_key_lease_scan_interval_ms = kP2pDefaultKeyLeaseScanIntervalMs;

    // Cross-node transfer direction (reverse = owner TE, forward = accessor
    // TE). Configured at client startup only.
    TransferDirectionMode transfer_direction_mode =
        TransferDirectionMode::REVERSE;
};

}  // namespace mooncake
