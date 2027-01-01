// mooncake_conductor entry point.

#include <glog/logging.h>

#include <atomic>
#include <condition_variable>
#include <csignal>
#include <mutex>
#include <utility>
#include <vector>

#include "conductor/common/utils.h"
#include "conductor/kvevent/config.h"
#include "conductor/kvevent/engine_version.h"
#include "conductor/kvevent/event_manager.h"
#include "conductor/prefixindex/prefix_indexer.h"

namespace {

std::atomic<int> g_signal{0};
std::mutex g_shutdown_mu;
std::condition_variable g_shutdown_cv;

void HandleSignal(int sig) {
    g_signal.store(sig);
    g_shutdown_cv.notify_one();
}

}  // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argc > 0 ? argv[0] : "mooncake_conductor");
    FLAGS_logtostderr = true;

    // TODO: support conductor metrics
    // ParseLogLevel already reports glog's own values, so they apply directly.
    const auto log_level = mooncake::conductor::common::ParseLogLevel();
    FLAGS_minloglevel = log_level.min_severity;
    FLAGS_v = log_level.verbosity;

    LOG(INFO) << "Starting Conductor KV Event Manager (C++)..."
              << " minLogLevel=" << log_level.min_severity
              << " verbosity=" << log_level.verbosity;

    // httpServerPort defaults to 13333, overwritten by the
    // config file whenever it parses.
    int http_server_port = 13333;
    // rpcServerPort defaults to 13334 (RPC channel on); the config file may
    // override it, and an explicit 0 disables the channel.
    int rpc_server_port = 13334;
    // The prefix index keeps at most kDefaultMaxBlocks entries per context;
    // the config file may override it, and 0 disables capacity eviction.
    size_t max_blocks_per_context =
        mooncake::conductor::prefixindex::kDefaultMaxBlocks;
    mooncake::conductor::kvevent::ConductorRuntimeOptions runtime_options;
    auto config = mooncake::conductor::kvevent::ParseConfig(
        &http_server_port, &rpc_server_port, &max_blocks_per_context,
        &runtime_options);
    LOG(INFO) << "Prefix index capacity max_blocks_per_context="
              << max_blocks_per_context
              << (max_blocks_per_context == 0 ? " (unlimited)" : "")
              << " require_vllm_metrics_for_mamba="
              << runtime_options.require_vllm_metrics_for_mamba
              << " require_sglang_server_info="
              << runtime_options.require_sglang_server_info;

    const auto probes = mooncake::conductor::kvevent::ProbeEngines(config);
    std::vector<mooncake::conductor::common::ServiceConfig> services;
    services.reserve(config.size());
    for (auto& entry : config) {
        services.push_back(std::move(entry.service));
    }
    mooncake::conductor::kvevent::EventManager manager(
        std::move(services), http_server_port, rpc_server_port,
        max_blocks_per_context, runtime_options);

    if (!manager.StartHTTPServer()) {
        LOG(ERROR) << "Failed to start HTTP server";
        return 1;
    }

    if (!manager.StartRPCServer()) {
        LOG(ERROR) << "Failed to start RPC server";
        return 1;
    }

    manager.Start(probes);

    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);

    LOG(INFO) << "Manager is running. Press Ctrl+C to stop.";
    {
        std::unique_lock<std::mutex> lk(g_shutdown_mu);
        g_shutdown_cv.wait(lk, [] { return g_signal.load() != 0; });
    }

    LOG(INFO) << "Shutting down...";
    manager.Stop();
    return 0;
}
