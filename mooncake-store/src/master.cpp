#include <gflags/gflags.h>
#include <glog/logging.h>

#include <atomic>  // For std::atomic
#include <chrono>  // For std::chrono
#include <csignal>
#include <iostream>
#include <memory>  // For std::unique_ptr
#include <string>
#include <thread>  // For std::thread
#include <utility>
#include <ylt/easylog/record.hpp>

#include "allocator_status.h"
#include "config/master_config_stage.h"
#include "default_config.h"
#include "etcd_helper.h"
#include "glog_compat.h"
#include "ha/leadership/master_service_supervisor.h"
#include "http_metadata_server.h"
#include "master_admin_service.h"
#include "master_config.h"
#include "master_metric_manager.h"
#include "master_rpc_server.h"
#include "rpc_service.h"
#include "shutdown_request.h"
#include "types.h"
#include "version.h"

// Only the bootstrap config-file meta-flag lives in gflags; every Master
// runtime option is declared once in config/master_config_spec.cpp.
DEFINE_string(config_path, "", "Master service config file path (YAML/JSON)");

namespace {

// Function to start HTTP metadata server
std::unique_ptr<mooncake::HttpMetadataServer> StartHttpMetadataServer(
    int port, const std::string& host) {
    LOG(INFO) << "Starting C++ HTTP metadata server on " << host << ":" << port;

    try {
        auto server =
            std::make_unique<mooncake::HttpMetadataServer>(port, host);
        server->start();

        // Check if server started successfully
        if (server->is_running()) {
            LOG(INFO) << "C++ HTTP metadata server started successfully";
            return server;
        } else {
            LOG(ERROR) << "Failed to start C++ HTTP metadata server";
            return nullptr;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start C++ HTTP metadata server: " << e.what();
        return nullptr;
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    mooncake::init_ylt_log_level();

    // Parse all declarative Master options directly from GetMasterConfigOptions
    // so CLI flags, defaults, constraints, and --help have one source of truth.
    auto cli_parse = mooncake::ParseMasterCliFlags(argc, argv);
    if (!cli_parse) {
        std::cerr << "Invalid command line flag [" << cli_parse.error().path
                  << "]: " << cli_parse.error().message << "\n";
        return 1;
    }
    if (cli_parse->help_requested) {
        std::cout << mooncake::FormatMasterConfigHelp(
            mooncake::MOONCAKE_DISPLAY_VERSION);
        return 0;
    }

    // Hand remaining bootstrap/glog flags (--config_path, --version, --log_dir,
    // --v, ...) and any unknown flags to gflags.
    gflags::SetVersionString(mooncake::MOONCAKE_DISPLAY_VERSION);
    cli_parse->remaining_argv.push_back(nullptr);
    int remaining_argc = static_cast<int>(cli_parse->remaining_argv.size()) - 1;
    char** remaining_argv = cli_parse->remaining_argv.data();
    gflags::ParseCommandLineFlags(&remaining_argc, &remaining_argv, true);

    if (!FLAGS_log_dir.empty()) {
        // MC_LOG_DIR may have initialized glog (and set FLAGS_log_dir) from
        // a static initializer before main — see glog_compat.h.
        mooncake::InitGoogleLoggingOnce(argv[0]);
        // Merge all master logs into a single journal file in --log_dir,
        // reusing glog: every record is already written to its own severity
        // file and all lower ones, so the INFO sink is a complete journal.
        // Disable the higher-severity files so everything lands in one file.
        const std::string log_base = FLAGS_log_dir + "/mooncake_master.";
        google::SetLogDestination(google::GLOG_INFO, log_base.c_str());
        google::SetLogDestination(google::GLOG_WARNING, "");
        google::SetLogDestination(google::GLOG_ERROR, "");
        google::SetLogDestination(google::GLOG_FATAL, "");
        google::SetLogSymlink(google::GLOG_INFO, "mooncake_master");
    }
    mooncake::LogAllocatorStatus();
    mooncake::InstallAllocatorStatsCollector();

    LOG(INFO) << "Mooncake master version: "
              << mooncake::MOONCAKE_DISPLAY_VERSION;

    // ------------------------------------------------------------------
    // Fixed startup configuration stage: Load -> Resolve -> Validate -> Display
    // ------------------------------------------------------------------
    mooncake::DefaultConfig default_config;
    const mooncake::DefaultConfig* loaded_default_config = nullptr;
    if (!FLAGS_config_path.empty()) {
        default_config.SetPath(FLAGS_config_path);
        try {
            default_config.Load();
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to load config file '" << FLAGS_config_path
                       << "': " << e.what();
            return 1;
        }
        loaded_default_config = &default_config;
    }

    mooncake::MasterConfigInput config_input;
    config_input.file = loaded_default_config;
    config_input.cli = std::move(cli_parse->flags);
    auto config_result = mooncake::BuildMasterConfig(config_input);
    if (!config_result) {
        LOG(ERROR) << "Invalid master configuration ["
                   << config_result.error().path
                   << "]: " << config_result.error().message;
        return 1;
    }

    for (const auto& warning : config_result->warnings) {
        LOG(WARNING) << "[" << warning.path << "] " << warning.message;
    }

    const mooncake::MasterConfig& master_config = config_result->config;

    LOG(INFO) << mooncake::FormatMasterConfig(*config_result);

    // ------------------------------------------------------------------
    // Apply validated process-level settings and launch runtime components
    // ------------------------------------------------------------------
    if (!master_config.metrics.key_groups.empty()) {
        mooncake::MasterMetricManager::instance().configure_key_groups(
            master_config.metrics.key_groups);
    }

    if (master_config.ha.enable_ha && master_config.ha.backend_type == "etcd" &&
        mooncake::EtcdHelper::SetMaxSendMessageBytes(
            master_config.ha.etcd_max_send_message_bytes) !=
            mooncake::ErrorCode::OK) {
        LOG(ERROR) << "Failed to configure etcd_max_send_message_bytes";
        return 1;
    }

    // Start HTTP metadata server if enabled
    std::unique_ptr<mooncake::HttpMetadataServer> http_metadata_server;
    if (master_config.http_metadata.enable_server) {
        http_metadata_server = StartHttpMetadataServer(
            master_config.http_metadata.port, master_config.http_metadata.host);

        if (!http_metadata_server) {
            LOG(ERROR) << "Failed to start HTTP metadata server";
            return 1;
        }

        // Give the server some time to start
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // Metadata cleanup on client timeout (used by both the HA and non-HA
    // paths): prefer the co-located in-process server, else the separate URL.
    mooncake::HttpMetadataServer* metadata_server_ptr = nullptr;
    if (master_config.http_metadata.enable_cleanup_on_timeout &&
        master_config.http_metadata.enable_server) {
        metadata_server_ptr = http_metadata_server.get();
    }

    if (master_config.ha.enable_ha) {
        // Arm the shutdown bound and the handlers before any lease can be
        // acquired; without them a SIGTERM kills a leader mid-term. This
        // call is serial and one-shot from main(): the check-then-store in
        // StartShutdownWatchdog assumes no concurrent caller.
        if (!mooncake::StartShutdownWatchdog(
                mooncake::ha::kHaShutdownDeadline)) {
            LOG(ERROR) << "Failed to start the shutdown watchdog, "
                          "refusing to start";
            return 1;
        }
        if (!mooncake::InstallShutdownSignalHandlers()) {
            PLOG(ERROR) << "Failed to install SIGINT/SIGTERM handlers, "
                           "refusing to start";
            return 1;
        }
        const mooncake::MasterServiceSupervisorConfig supervisor_config(
            master_config, metadata_server_ptr);
        mooncake::ha::MasterServiceSupervisor supervisor(supervisor_config);
        const int result = supervisor.Start();
        // Finish a requested process exit without further main/static
        // teardown; supervisor-owned cleanup may already have run on this
        // error path.
        if (mooncake::ShutdownRequested() || mooncake::ShutdownLatched()) {
            mooncake::ExitAfterShutdown(result);
        }
        return result;
    } else {
        // version is not used in non-HA mode, just pass a dummy value
        mooncake::ViewVersionId version = 0;
        if (master_config.rpc.protocol.use_rdma) {
            LOG(WARNING)
                << "RDMA Master RPC is not supported by brpc-fast; using TCP";
        }
        auto wrapped_master_service =
            std::make_shared<mooncake::WrappedMasterService>(
                mooncake::WrappedMasterServiceConfig(master_config, version),
                metadata_server_ptr, master_config.http_metadata.remote_url);
        mooncake::MasterAdminServer admin_server(
            static_cast<uint16_t>(master_config.metrics.bootstrap.port),
            master_config.metrics.bootstrap.enabled,
            master_config.metrics.bootstrap.host);
        if (!admin_server.Start()) {
            LOG(ERROR) << "Failed to start master admin server";
            return 1;
        }
        admin_server.SetRuntimeState(
            mooncake::ha::MasterRuntimeState::kServing);
        admin_server.SetServiceDelegate(wrapped_master_service);
        admin_server.SetServiceAvailable(true);

        // Open the restore lifecycle (RFC #4700, slice 1): the non-HA path
        // has no promotion restore, so it moves Constructed -> Ready ->
        // Serving explicitly, before the RPC service is registered.
        wrapped_master_service->MarkReadyForServing();
        wrapped_master_service->ActivateServing();

        mooncake::MasterRpcServer server;
        if (!server.RegisterService(*wrapped_master_service)) {
            LOG(ERROR) << "Failed to register master RPC services";
            return 1;
        }
        mooncake::MasterRpcServer::Options rpc_opts;
        rpc_opts.address = master_config.rpc.address;
        rpc_opts.port = master_config.rpc.port;
        rpc_opts.num_threads = static_cast<int>(
            std::max(master_config.rpc.thread_num,
                     master_config.rpc.handler_worker_thread_num));
        rpc_opts.idle_timeout_seconds =
            static_cast<int>(master_config.rpc.conn_timeout_seconds);
        if (!server.Start(rpc_opts)) {
            LOG(ERROR) << "Failed to start master RPC server";
            return 1;
        }

        static std::atomic<bool> shutdown_requested{false};
        auto signal_handler = [](int /* signum */) {
            shutdown_requested.store(true);
        };
        std::signal(SIGINT, signal_handler);
        std::signal(SIGTERM, signal_handler);

        std::thread signal_watcher([&server]() {
            while (!shutdown_requested.load(std::memory_order_acquire) &&
                   server.is_running()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            if (shutdown_requested.load(std::memory_order_acquire)) {
                server.RequestStop();
            }
        });

        server.Join();
        shutdown_requested.store(true, std::memory_order_release);
        signal_watcher.join();

        LOG(INFO) << "Shutdown signal received, exiting gracefully";
        return 0;
    }
}
