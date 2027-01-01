#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <functional>
#include <string>
#include <mutex>
#include <optional>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include <boost/functional/hash.hpp>
#include <ylt/coro_http/coro_http_server.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "common/p2p_master_config.h"
#include "common/p2p_rpc_types.h"
#include "master/p2p_master_metric_manager.h"
#include "master/p2p_master_service.h"
#include "common/types.h"

namespace mooncake {

inline constexpr uint64_t P2P_METRIC_REPORT_INTERVAL_SECONDS = 10;

/**
 * @brief Standalone P2P master RPC service.
 *
 * P2P handlers use their native coro_rpc method IDs. Rolling-upgrade
 * compatibility is intentionally out of scope because this code is still
 * under development and has not been deployed.
 */
class P2PMasterRpcService final {
   public:
    struct StepdownRequest {
        uint32_t cooldown_sec;
        uint32_t drain_timeout_ms;
        // Both deadlines are fixed when the first request is accepted. Use the
        // monotonic deadline for waiting; the Unix timestamp is for callers.
        std::chrono::steady_clock::time_point election_paused_until{};
        int64_t election_paused_until_ms{0};
    };
    using StepdownCallback = std::function<void(const StepdownRequest&)>;

    explicit P2PMasterRpcService(const P2PMasterConfig& config,
                                 ViewVersionId view_version = 0);
    ~P2PMasterRpcService();

    P2PMasterRpcService(const P2PMasterRpcService&) = delete;
    P2PMasterRpcService& operator=(const P2PMasterRpcService&) = delete;

    [[nodiscard]] tl::expected<void, std::string> init();
    uint16_t get_http_port() const { return http_server_.port(); }
    // The embedding supervisor supplies this callback so that accepting a
    // stepdown request can stop the active RPC server, drain the OpLog, and
    // pause reelection until the accepted monotonic deadline.
    void set_stepdown_callback(StepdownCallback callback);
    P2PMasterService& get_master_service() { return master_service_; }
    const P2PMasterService& get_master_service() const {
        return master_service_;
    }

    tl::expected<bool, ErrorCode> exist_key(std::string_view key);

    std::vector<tl::expected<bool, ErrorCode>> batch_exist_key(
        const std::vector<std::string_view>& keys);

    tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    batch_query_ip(const std::vector<UUID>& client_ids);

    tl::expected<std::vector<P2PClientInfo>, ErrorCode> get_key_clients(
        std::string_view key);
    tl::expected<std::vector<P2PClientInfo>, ErrorCode> list_clients();

    tl::expected<
        std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
        ErrorCode>
    get_read_route_by_regex(std::string_view regex);

    tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode> get_read_route(
        const P2PGetReadRouteRequest& req);
    P2PBatchGetReadRouteResponse batch_get_read_route(
        const P2PBatchGetReadRouteRequest& req);

    tl::expected<void, ErrorCode> unmount_segment(
        const P2PUnmountSegmentRequest& req);
    tl::expected<void, ErrorCode> mount_segment(
        const P2PMountSegmentRequest& req);

    tl::expected<P2PHeartbeatResponse, ErrorCode> heartbeat(
        const P2PHeartbeatRequest& req);
    tl::expected<P2PClientStatus, ErrorCode> query_client_status(
        const UUID& client_id);
    tl::expected<ViewVersionId, ErrorCode> register_client(
        const P2PRegisterClientRequest& req);
    tl::expected<ViewVersionId, ErrorCode> unregister_client(
        const UUID& client_id);

    tl::expected<std::string, ErrorCode> service_ready();
    tl::expected<uint32_t, ErrorCode> heartbeat_service_ready();

    tl::expected<std::vector<P2PWriteCandidate>, ErrorCode> get_write_route(
        const P2PGetWriteRouteRequest& req);
    P2PBatchGetWriteRouteResponse batch_get_write_route(
        const P2PBatchGetWriteRouteRequest& req);

    tl::expected<void, ErrorCode> publish_route(
        const P2PPublishRouteRequest& req);
    tl::expected<void, ErrorCode> withdraw_route(
        const P2PWithdrawRouteRequest& req);
    std::vector<tl::expected<void, ErrorCode>> batch_withdraw_route(
        const P2PBatchWithdrawRouteRequest& req);
    P2PBatchSyncRoutesResponse batch_sync_routes(
        const P2PBatchSyncRoutesRequest& req);

   private:
    void register_http_handlers_();

    P2PMasterService master_service_;
    std::thread metric_report_thread_;
    coro_http::coro_http_server http_server_;
    std::atomic<bool> metric_report_running_;
    std::mutex metric_report_mutex_;
    std::condition_variable metric_report_cv_;
    StepdownCallback stepdown_callback_;
    // Publish the first request's parameters and deadlines together. Never hold
    // this mutex while invoking the supervisor, which may wait for active RPCs.
    std::mutex stepdown_mutex_;
    std::optional<StepdownRequest> stepdown_request_;
    uint32_t heartbeat_rpc_port_ = 0;
};

void RegisterP2PRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::P2PMasterRpcService& wrapped_master_service,
    bool include_heartbeat = true);

void RegisterP2PHeartbeatRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::P2PMasterRpcService& wrapped_master_service);

}  // namespace mooncake
