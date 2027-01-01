#pragma once

#include <atomic>
#include <csignal>
#include <cstdint>
#include <functional>
#include <string>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "common/p2p_master_config.h"

namespace mooncake {

class P2PMasterRpcService;
class OpLogManager;

class P2PMaster {
   public:
    explicit P2PMaster(const P2PMasterConfig& config);

    int run();

    // A process intentionally owns one P2P master instance. The signal
    // handler and focused tests shutdown through this static request.
    static void request_shutdown();
    static bool is_shutdown_requested();

   private:
    static void handle_signal_(int signal);
    int run_standalone_();
    int run_with_ha_();
    static bool drain_op_log_before_stop_(OpLogManager& manager,
                                          uint32_t timeout_ms,
                                          const char* reason = "stepdown");
    int run_active_rpc_servers_(coro_rpc::coro_rpc_server& server,
                                P2PMasterRpcService& service,
                                std::function<void()> after_start = {},
                                std::function<void()> after_stop = {},
                                std::function<bool()> stopping = {},
                                std::function<bool()> stepping_down = {},
                                std::string* startup_error = nullptr);

    P2PMasterConfig config_;
    static std::atomic<bool> shutdown_requested_;
};

}  // namespace mooncake
