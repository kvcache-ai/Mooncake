#include <gflags/gflags.h>
#include <csignal>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "allocator_status.h"
#include "client_service.h"
#include "common.h"
#include "config.h"
#include "common/byte_size.h"
#include "glog_compat.h"
#include "real_client.h"
#include "version.h"

using namespace mooncake;

DEFINE_string(host, "0.0.0.0", "Local hostname");
DEFINE_string(metadata_server, "http://127.0.0.1:8080/metadata",
              "Metadata server connection string");
DEFINE_string(device_names, "", "Device names");
DEFINE_string(master_server_address, "127.0.0.1:50051",
              "Master server address");
DEFINE_string(protocol, "tcp", "Protocol");
DEFINE_int32(port, 50052, "Real Client service port");
DEFINE_string(global_segment_size, "4 GB", "Size of global segment");
DEFINE_string(local_buffer_size, "0", "Size of local buffer (e.g., 16MB, 1GB)");
DEFINE_int32(threads, 1, "Number of threads for client service");
DEFINE_string(tenant_id, "default", "Tenant identifier");
DEFINE_bool(enable_offload, false, "Enable offload availability");
DEFINE_bool(
    start_offload_rpc_server, true,
    "Expose TCP RPC for disk-tier reads "
    "(batch_get_offload_object / release_offload_buffer). "
    "Effective only when --enable_offload is true. "
    "Disable to serve offload requests on the main client RPC listener.");
DEFINE_bool(enable_ssd_prefetch, false,
            "Enable best-effort SSD-to-DRAM prefetch on exist probes and "
            "requests delegated by remote clients.");
DEFINE_int64(ssd_prefetch_cooldown_sec, DEFAULT_SSD_PREFETCH_COOLDOWN_SEC,
             "SSD prefetch memory-pressure backoff in seconds; 0 disables.");
DEFINE_int64(ssd_prefetch_dedup_ttl_sec, DEFAULT_SSD_PREFETCH_DEDUP_TTL_SEC,
             "SSD prefetch per-key dedup TTL in seconds; 0 disables.");
DECLARE_bool(enable_http_server);
DECLARE_int32(http_port);

namespace {

// string_to_byte_size() maps input it cannot parse to 0, and a global segment
// size of 0 means "pure client". Reject bad size flags at parse time instead.
bool ValidateByteSizeFlag(const char *flagname, const std::string &value) {
    if (!try_string_to_byte_size(value).has_value()) {
        LOG(ERROR) << "Invalid value for --" << flagname << ": '" << value
                   << "'. Expected a byte count, optionally followed by "
                      "B, K/KB, M/MB, G/GB or T/TB (case-insensitive, "
                      "1 KB = 1024 B), e.g. 4GB.";
        return false;
    }
    return true;
}

std::optional<size_t> ParseByteSizeFlag(const char *flag_name,
                                        const std::string &value) {
    auto parsed = try_string_to_byte_size(value);
    if (!parsed.has_value()) {
        LOG(ERROR) << "Invalid value for --" << flag_name << ": " << value;
        return std::nullopt;
    }
    return static_cast<size_t>(*parsed);
}

}  // namespace

DEFINE_validator(global_segment_size, ValidateByteSizeFlag);
DEFINE_validator(local_buffer_size, ValidateByteSizeFlag);

namespace mooncake {
void RegisterClientRpcService(coro_rpc::coro_rpc_server &server,
                              RealClient &real_client) {
    server.register_handler<&RealClient::put_dummy_helper>(&real_client);
    server.register_handler<&RealClient::put_batch_dummy_helper>(&real_client);
    server.register_handler<&RealClient::put_parts_dummy_helper>(&real_client);
    server.register_handler<&RealClient::remove_internal>(&real_client);
    server.register_handler<&RealClient::removeByRegex_internal>(&real_client);
    server.register_handler<&RealClient::removeAll_internal>(&real_client);
    server.register_handler<&RealClient::batchRemove_internal>(&real_client);
    server.register_handler<&RealClient::isExist_internal>(&real_client);
    server.register_handler<&RealClient::batchIsExist_internal>(&real_client);
    server.register_handler<&RealClient::isExistWithOptions_internal>(
        &real_client);
    server.register_handler<&RealClient::batchIsExistWithOptions_internal>(
        &real_client);
    server.register_handler<&RealClient::probeKey_internal>(&real_client);
    server.register_handler<&RealClient::batchProbeKey_internal>(&real_client);
    server.register_handler<&RealClient::getSize_internal>(&real_client);
    server.register_handler<&RealClient::get_replica_desc>(&real_client);
    server.register_handler<&RealClient::batch_get_replica_desc>(&real_client);
    server.register_handler<&RealClient::batch_get_query_results>(&real_client);
    server.register_handler<&RealClient::batch_put_from_dummy_helper>(
        &real_client);
    server.register_handler<
        &RealClient::batch_put_from_multi_buffers_dummy_helper>(&real_client);
    server.register_handler<&RealClient::batch_put_dummy_helper>(&real_client);
    server.register_handler<&RealClient::batch_put_from_cuda_ipc_dummy_helper>(
        &real_client);
    server
        .register_handler<&RealClient::batch_upsert_from_cuda_ipc_dummy_helper>(
            &real_client);
    server.register_handler<
        &RealClient::batch_upsert_from_multi_buffers_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::upsert_dummy_helper>(&real_client);
    server.register_handler<&RealClient::upsert_from_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::upsert_parts_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::batch_upsert_from_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::upsert_batch_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::batch_get_into_dummy_helper>(
        &real_client);
    server.register_handler<
        &RealClient::batch_get_into_multi_buffers_dummy_helper>(&real_client);
    server.register_handler<&RealClient::batch_get_into_cuda_ipc_dummy_helper>(
        &real_client);
    server.register_handler<&RealClient::get_into_range_shm_helper>(
        &real_client);
    server.register_handler<&RealClient::get_into_ranges_shm_helper>(
        &real_client);
    server.register_handler<&RealClient::get_into_ranges_staged_shm_helper>(
        &real_client);
    server.register_handler<&RealClient::map_shm_internal>(&real_client);
    server.register_handler<&RealClient::ascend_shm_internal>(&real_client);
    server.register_handler<&RealClient::ascend_ipc_shm_internal>(&real_client);
    server.register_handler<&RealClient::ascend_unmap_shm_internal>(
        &real_client);
    server.register_handler<&RealClient::is_shm_mapped_internal>(&real_client);
    server.register_handler<&RealClient::unmap_shm_internal>(&real_client);
    server.register_handler<&RealClient::unregister_shm_buffer_internal>(
        &real_client);
    server.register_handler<&RealClient::service_ready_internal>(&real_client);
    server.register_handler<&RealClient::ping>(&real_client);
    server.register_handler<&RealClient::acquire_hot_cache>(&real_client);
    server.register_handler<&RealClient::release_hot_cache>(&real_client);
    server.register_handler<&RealClient::batch_acquire_hot_cache>(&real_client);
    server.register_handler<&RealClient::batch_release_hot_cache>(&real_client);
    server.register_handler<&RealClient::acquire_buffer_dummy>(&real_client);
    server.register_handler<&RealClient::release_buffer_dummy>(&real_client);
    server.register_handler<&RealClient::batch_acquire_buffer_dummy>(
        &real_client);
    server.register_handler<&RealClient::allocate_buffer_dummy>(&real_client);
    server.register_handler<&RealClient::create_copy_task>(&real_client);
    server.register_handler<&RealClient::create_move_task>(&real_client);
    server.register_handler<&RealClient::create_drain_job>(&real_client);
    server.register_handler<&RealClient::create_timed_drain_job>(&real_client);
    server.register_handler<&RealClient::query_drain_job>(&real_client);
    server.register_handler<&RealClient::cancel_drain_job>(&real_client);
    server.register_handler<&RealClient::list_drain_jobs>(&real_client);
    server.register_handler<&RealClient::list_tasks>(&real_client);
    server.register_handler<&RealClient::cancel_task>(&real_client);
    server.register_handler<&RealClient::query_task>(&real_client);
    server.register_handler<&RealClient::batch_get_offload_object>(
        &real_client);
    server.register_handler<&RealClient::batch_get_offload_object_ranges>(
        &real_client);
    server.register_handler<&RealClient::release_offload_buffer>(&real_client);
    server.register_handler<&RealClient::verify_disk_replica>(&real_client);
    server.register_handler<&RealClient::prefetch_offload_object>(&real_client);
}
}  // namespace mooncake

int main(int argc, char *argv[]) {
    // Attention !!!
    // Initialization of ResourceTracker must be the most earliest.
    // Otherwise, the main thread will not apply signal mask before other
    // spawning threads, leading to missing signal processing.
    mooncake::ResourceTracker::getInstance();

    gflags::SetVersionString(mooncake::MOONCAKE_DISPLAY_VERSION);
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    if (!FLAGS_log_dir.empty()) {
        // MC_LOG_DIR may have initialized glog (and set FLAGS_log_dir) from
        // a static initializer before main — see glog_compat.h.
        mooncake::InitGoogleLoggingOnce(argv[0]);
    }
    mooncake::LogAllocatorStatus();
    mooncake::InstallAllocatorStatsCollector();

    LOG(INFO) << "Mooncake real client version: "
              << mooncake::MOONCAKE_DISPLAY_VERSION;

    // ValidateByteSizeFlag already rejects these during flag parsing; never
    // fall back to 0 here, since a global segment size of 0 means pure client.
    auto global_segment_size =
        ParseByteSizeFlag("global_segment_size", FLAGS_global_segment_size);
    auto local_buffer_size =
        ParseByteSizeFlag("local_buffer_size", FLAGS_local_buffer_size);
    if (!global_segment_size.has_value() || !local_buffer_size.has_value()) {
        return -1;
    }
#ifdef USE_ASCEND_DIRECT
    // just set to true, does not affect GPU process.
    globalConfig().ascend_agent_mode = true;
#endif

    auto client_inst = RealClient::create();
    auto res = client_inst->setup_internal(
        FLAGS_host, FLAGS_metadata_server, *global_segment_size,
        *local_buffer_size, FLAGS_protocol, FLAGS_device_names,
        FLAGS_master_server_address, nullptr,
        "@mooncake_client_" + std::to_string(FLAGS_port) + ".sock", FLAGS_port,
        FLAGS_enable_offload, FLAGS_start_offload_rpc_server, "",
        FLAGS_tenant_id, FLAGS_enable_http_server, FLAGS_http_port,
        /*enable_embedded_master=*/false, FLAGS_enable_ssd_prefetch,
        FLAGS_ssd_prefetch_cooldown_sec, FLAGS_ssd_prefetch_dedup_ttl_sec);
    if (!res) {
        LOG(FATAL) << "Failed to setup client: " << toString(res.error());
        return -1;
    }

    if (client_inst->start_dummy_client_monitor()) {
        LOG(FATAL) << "Failed to start dummy client monitor thread";
        return -1;
    }

    auto rpc_bind_host = getHostNameWithoutPort(FLAGS_host);
    coro_rpc::coro_rpc_server server(FLAGS_threads, FLAGS_port, rpc_bind_host);
    RegisterClientRpcService(server, *client_inst);

    LOG(INFO) << "Starting real client service on " << rpc_bind_host << ":"
              << FLAGS_port;

    return server.start();
}
