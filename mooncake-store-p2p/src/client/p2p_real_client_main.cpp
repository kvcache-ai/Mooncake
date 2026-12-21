#include "version.h"
#include <gflags/gflags.h>
#include <cstdint>
#include <limits>
#include <string>
#include <utility>

#include "client/p2p_client_config_builder.h"
#include "client/p2p_real_client.h"
#include "common/byte_size.h"

using namespace mooncake;

namespace {

template <typename T>
bool ValidatePort(const char* name, T value) {
    if (!std::in_range<uint16_t>(value)) {
        LOG(ERROR) << "--" << name << " must be between 0 and 65535, got "
                   << value;
        return false;
    }
    return true;
}

bool ValidateByteSize(const char* name, const std::string& value) {
    const auto parsed = try_string_to_byte_size(value);
    if (!parsed || *parsed == std::numeric_limits<uint64_t>::max()) {
        LOG(ERROR) << "Invalid byte size for --" << name << ": " << value;
        return false;
    }
    return true;
}

}  // namespace

DEFINE_string(host, "0.0.0.0", "Local hostname");
DEFINE_string(metadata_server, "http://127.0.0.1:8080/metadata",
              "Metadata server connection string");
DEFINE_string(device_names, "", "Device names");
DEFINE_string(master_server_address, "127.0.0.1:50051",
              "Master server address");
DEFINE_string(protocol, "tcp", "Protocol");
DEFINE_uint32(port, 50052, "Real Client service port");
DEFINE_validator(port, ValidatePort<uint32_t>);
DEFINE_uint32(dummy_heartbeat_rpc_port, 0,
              "Dedicated loopback port for Dummy heartbeats. Must match "
              "setup_dummy. Zero shares the Dummy business listener.");
DEFINE_validator(dummy_heartbeat_rpc_port, ValidatePort<uint32_t>);
DEFINE_string(redis_cluster_id, mooncake::DEFAULT_CLUSTER_ID,
              "Cluster ID for redis:// and etcd:// master discovery. "
              "Must match the master's --cluster_id.");
DEFINE_string(redis_username, "",
              "Redis ACL username for redis:// master discovery");
DEFINE_string(redis_password, "",
              "Redis AUTH password for redis:// master discovery");
DEFINE_int32(redis_db_index, 0,
             "Redis database index for redis:// master discovery");
DEFINE_int32(redis_master_view_ttl_sec, 4,
             "Redis master view TTL for redis:// master discovery");
DEFINE_int32(redis_heartbeat_interval_sec, 1,
             "Master-side Redis master view refresh interval for redis:// "
             "master discovery, must be < redis_master_view_ttl_sec");
DEFINE_uint32(
    heartbeat_rpc_port, 0,
    "Port of the master's dedicated heartbeat RPC server. When > 0, "
    "heartbeats are sent to <master host>:heartbeat_rpc_port instead of "
    "the main RPC port so heavy metadata RPCs cannot head-of-line-block "
    "them. Must match the master's --heartbeat_rpc_port. 0 = disabled.");
DEFINE_validator(heartbeat_rpc_port, ValidatePort<uint32_t>);
DEFINE_int32(heartbeat_rpc_timeout_ms, 1000,
             "Client heartbeat RPC connection/request timeout in milliseconds; "
             "must be greater than 0.");
DEFINE_validator(heartbeat_rpc_timeout_ms, [](const char* name, int32_t value) {
    if (value <= 0) {
        LOG(ERROR) << name << " must be greater than 0";
        return false;
    }
    return true;
});
DEFINE_string(local_buffer_size, "0", "Size of local buffer (e.g., 16MB, 1GB)");
DEFINE_validator(local_buffer_size, ValidateByteSize);
DEFINE_int32(threads, 1, "Number of rpc threads for dummy client");
DEFINE_string(tiered_backend_config,
              P2PClientConfigBuilder::kDefaultTieredBackendConfigPath,
              "DataManager configuration as inline JSON or a JSON file path.");
DEFINE_uint32(client_rpc_port, 12345, "Client RPC service port (P2P mode)");
DEFINE_validator(client_rpc_port, ValidatePort<uint32_t>);
DEFINE_uint32(rpc_thread_num, 16, "Number of threads for P2P RPC service");
DEFINE_string(route_cache_max_memory, "0",
              "Max memory for RouteCache (0 disables it; default: disabled)");
DEFINE_validator(route_cache_max_memory, ValidateByteSize);
DEFINE_uint64(route_cache_ttl_ms, 60 * 1000,
              "TTL for RouteCache entries in ms");
DEFINE_uint64(async_sender_thread_count, 4,
              "Async route notifier sender thread count. "
              "0=disabled (sync RPCs), >0=enable async notifier");
DEFINE_uint64(async_max_batch_size, 2000,
              "Max ops per batch in async route notifier.");
DEFINE_uint64(async_route_queue_size, 0,
              "Async route notifier queue size when async is enabled "
              "(min='async_max_batch_size * async_sender_thread_count').");
DEFINE_bool(
    p2p_start_local_only, false,
    "Start P2P locally without contacting Master; join via POST /register.");
DEFINE_string(p2p_local_transfer_mode, "te",
              "Local transfer mode for P2P local Get/Put path: memcpy|te");
DEFINE_string(p2p_transfer_direction_mode, "reverse",
              "Cross-node transfer direction for P2P: reverse|forward");
DEFINE_uint64(local_io_worker_num, 32,
              "Local I/O worker count for both TE and memcpy, "
              "0 defers work until Wait");
DEFINE_uint64(te_async_poll_worker_num, 32,
              "Worker number for async TE batch polling in DataManager (P2P), "
              "0 means synchronous TE wait");
DEFINE_uint64(
    business_coro_worker_num, 32,
    "Business coroutine worker count (P2P), independent of TE polling; "
    "0 selects hardware_concurrency with a minimum of 1");
DEFINE_uint32(http_port, 9003, "Port for client HTTP server");
DEFINE_validator(http_port, ValidatePort<uint32_t>);
DEFINE_bool(enable_http_server, true, "Enable client HTTP server");
DEFINE_uint32(
    p2p_key_lease_duration_ms, 0,
    "Maximum time (ms) a key may remain in PreWrite or PinKey "
    "lease-protected intermediate state. 0 uses the built-in default (5000).");
DEFINE_uint32(
    p2p_key_lease_scan_interval_ms, 0,
    "Interval (ms) for background scanning of expired key leases (PreWrite / "
    "PinKey). 0 uses the built-in default (1000).");
DEFINE_string(runtime_config, "",
              "Runtime read/write config: a JSON string or a path to a JSON "
              "file. Can also be set via env MC_RUNTIME_CONFIG. For example,"
              "conf/p2p_runtime_config.json.");
DEFINE_bool(enable_client_metric_collection, true,
            "Enable client metric collection. When false, no metrics are "
            "collected and the /metrics endpoint is unavailable.");
DEFINE_uint64(metric_report_interval_seconds, 60,
              "Interval (seconds) for periodic client metric reporting. "
              "0 disables periodic reporting (metrics are still collected).");

int main(int argc, char* argv[]) {
    gflags::SetVersionString(std::string(mooncake::MOONCAKE_DISPLAY_VERSION) +
                             " architecture=p2p");
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    // Attention !!!
    // Initialize ResourceTracker before any business threads are started.
    // Otherwise, the main thread will not apply signal mask before other
    // spawning threads, leading to missing signal processing.
    mooncake::ResourceTracker::getInstance();

    LOG(INFO) << "Using P2P client type"
              << ", client_rpc_port=" << FLAGS_client_rpc_port;

    const auto dummy_rpc_port = static_cast<uint16_t>(FLAGS_port);
    auto config = P2PClientConfigBuilder::build_p2p_real_client(
        FLAGS_host, FLAGS_metadata_server, FLAGS_protocol,
        FLAGS_device_names.empty()
            ? std::nullopt
            : std::optional<std::string>(FLAGS_device_names),
        FLAGS_master_server_address, FLAGS_tiered_backend_config,
        try_string_to_byte_size(FLAGS_local_buffer_size).value(), nullptr,
        "@mooncake_client_" + std::to_string(dummy_rpc_port) + ".sock",
        static_cast<uint16_t>(FLAGS_client_rpc_port),
        static_cast<uint32_t>(FLAGS_rpc_thread_num),
        try_string_to_byte_size(FLAGS_route_cache_max_memory).value(),
        FLAGS_route_cache_ttl_ms, FLAGS_p2p_local_transfer_mode,
        static_cast<size_t>(FLAGS_local_io_worker_num),
        static_cast<uint16_t>(FLAGS_http_port), FLAGS_enable_http_server,
        {},  // labels
        FLAGS_async_sender_thread_count, FLAGS_async_max_batch_size,
        FLAGS_async_route_queue_size, FLAGS_p2p_key_lease_duration_ms,
        FLAGS_p2p_key_lease_scan_interval_ms, FLAGS_p2p_transfer_direction_mode,
        FLAGS_runtime_config, FLAGS_enable_client_metric_collection,
        FLAGS_metric_report_interval_seconds, FLAGS_redis_cluster_id,
        FLAGS_redis_password, FLAGS_redis_db_index,
        FLAGS_redis_master_view_ttl_sec, FLAGS_redis_heartbeat_interval_sec,
        FLAGS_redis_username, static_cast<uint16_t>(FLAGS_heartbeat_rpc_port),
        static_cast<size_t>(FLAGS_te_async_poll_worker_num),
        FLAGS_p2p_start_local_only,
        static_cast<size_t>(FLAGS_business_coro_worker_num),
        FLAGS_heartbeat_rpc_timeout_ms);
    if (!config) {
        LOG(ERROR) << "Failed to build P2P client config: " << config.error();
        return -1;
    }

    auto client_inst = RealClient::create();
    auto res = client_inst->setup_internal(
        *config, /*enable_dummy_service=*/true, FLAGS_threads, dummy_rpc_port,
        static_cast<uint16_t>(FLAGS_dummy_heartbeat_rpc_port));
    if (!res) {
        LOG(FATAL) << "Failed to setup client: " << toString(res.error());
        return -1;
    }

    auto result = client_inst->wait_dummy_rpc_server();
    if (result != 0) {
        LOG(ERROR) << "P2P client RPC service failed: " << result;
    }
    return result;
}
