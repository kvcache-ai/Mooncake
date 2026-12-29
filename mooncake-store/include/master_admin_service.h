#pragma once

#include <csignal>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include <ylt/coro_http/coro_http_server.hpp>

#include "timer_scheduler.h"
#include "ha/ha_types.h"

namespace mooncake {

extern const uint64_t kMetricReportIntervalSeconds;

class WrappedMasterService;

class MasterAdminServer {
   public:
    MasterAdminServer(uint16_t http_port, bool enable_metric_reporting,
                      std::string http_host = "0.0.0.0");

    ~MasterAdminServer();

    uint16_t port() const { return http_server_.port(); }

    bool Start();

    void Stop();

    void SetRuntimeState(ha::MasterRuntimeState state);

    // Optional pull provider queried outside state_mutex_ by SnapshotState().
    // Cleared by SetRuntimeState(), Stop(), or an empty provider. Any object
    // referenced by `provider` must outlive Stop().
    void SetRuntimeStateProvider(
        std::function<ha::MasterRuntimeState()> provider);

    void SetObservedLeader(const std::optional<ha::MasterView>& leader_view);

    void SetServiceDelegate(std::shared_ptr<WrappedMasterService> service);

    void SetServiceAvailable(bool available);

    // Returns true when `remote_address` ("ip:port" as reported by the HTTP
    // connection) names a loopback peer.
    static bool IsLoopbackRemoteAddress(std::string_view remote_address);

    void WaitForActiveServiceRequests();

   private:
    struct RuntimeSnapshot {
        ha::MasterRuntimeState state = ha::MasterRuntimeState::kStarting;
        std::optional<ha::MasterView> leader_view;
        bool service_available = false;
    };

    RuntimeSnapshot SnapshotState() const;

    std::string BuildMetricsText() const;

    std::string BuildTenantQuotaMetricsText() const;

    std::string BuildMetricsSummaryText() const;

    std::shared_ptr<WrappedMasterService> AcquireActiveService() const;
    void ReleaseActiveServiceUser() const noexcept;

    template <typename Handler>
    void WithActiveService(coro_http::coro_http_response& resp,
                           Handler&& handler) const;

    void HandleMetrics(coro_http::coro_http_request& req,
                       coro_http::coro_http_response& resp);
    void HandleMetricsSummary(coro_http::coro_http_request& req,
                              coro_http::coro_http_response& resp);
    void HandleHealth(coro_http::coro_http_request& req,
                      coro_http::coro_http_response& resp);
    void HandleVersion(coro_http::coro_http_request& req,
                       coro_http::coro_http_response& resp);
    void HandleRole(coro_http::coro_http_request& req,
                    coro_http::coro_http_response& resp);
    void HandleHaStatus(coro_http::coro_http_request& req,
                        coro_http::coro_http_response& resp);
    void HandleLeader(coro_http::coro_http_request& req,
                      coro_http::coro_http_response& resp);
    void HandleQueryKey(coro_http::coro_http_request& req,
                        coro_http::coro_http_response& resp);
    void HandleGetAllKeys(coro_http::coro_http_request& req,
                          coro_http::coro_http_response& resp);
    void HandleGetAllSegments(coro_http::coro_http_request& req,
                              coro_http::coro_http_response& resp);
    void HandleGetSegmentsDetail(coro_http::coro_http_request& req,
                                 coro_http::coro_http_response& resp);
    void HandleQuerySegment(coro_http::coro_http_request& req,
                            coro_http::coro_http_response& resp);
    void HandleGetDfsShardCount(coro_http::coro_http_request& req,
                                coro_http::coro_http_response& resp);
    async_simple::coro::Lazy<void> HandleExpandDfsShards(
        coro_http::coro_http_request& req, coro_http::coro_http_response& resp);
    void HandleCreateDrainJob(coro_http::coro_http_request& req,
                              coro_http::coro_http_response& resp);
    void HandleQueryDrainJob(coro_http::coro_http_request& req,
                             coro_http::coro_http_response& resp);
    void HandleCancelDrainJob(coro_http::coro_http_request& req,
                              coro_http::coro_http_response& resp);
    void HandleSegmentStatus(coro_http::coro_http_request& req,
                             coro_http::coro_http_response& resp);
    void HandleSetSegmentStatus(coro_http::coro_http_request& req,
                                coro_http::coro_http_response& resp);
    void HandleBatchQueryKeys(coro_http::coro_http_request& req,
                              coro_http::coro_http_response& resp);
    void HandleKvEventsStatus(coro_http::coro_http_request& req,
                              coro_http::coro_http_response& resp);
    void HandleGetTenantQuotas(coro_http::coro_http_request& req,
                               coro_http::coro_http_response& resp);
    void HandleUpsertTenantQuota(coro_http::coro_http_request& req,
                                 coro_http::coro_http_response& resp);
    void HandleDeleteTenantQuota(coro_http::coro_http_request& req,
                                 coro_http::coro_http_response& resp);
    void HandleBatchRemove(coro_http::coro_http_request& req,
                           coro_http::coro_http_response& resp);

    void HandleRemoveAll(coro_http::coro_http_request& req,
                         coro_http::coro_http_response& resp);

    void HandleSoftPin(coro_http::coro_http_request& req,
                       coro_http::coro_http_response& resp, bool unpin);

    // Key-inspection routes expose raw object keys, which may embed
    // caller secrets (e.g. LMCache cache salts). With MC_MASTER_ADMIN_TOKEN
    // set they require "Authorization: Bearer <token>"; otherwise they are
    // limited to loopback peers unless MC_MASTER_ADMIN_ALLOW_INSECURE is set.
    bool AuthorizeKeyInspection(coro_http::coro_http_request& req,
                                coro_http::coro_http_response& resp) const;

    void RegisterHandler();
    void RefreshStorageMetrics() const;

    uint16_t http_port_;
    std::string http_host_;
    bool enable_metric_reporting_ = false;
    std::string admin_token_;
    bool allow_insecure_key_inspection_ = false;
    coro_http::coro_http_server http_server_;
    TimerScheduler metric_report_scheduler_{1};
    TimerScheduler::TimerPtr metric_report_timer_;
    std::atomic<bool> started_{false};
    // Retained by each handler across its blocking operation and completion.
    // Only one admin expansion may be pending, including disconnected requests.
    std::shared_ptr<std::atomic<bool>> dfs_expansion_running_{
        std::make_shared<std::atomic<bool>>(false)};
    // Serializes storage projection with service-plane handoff so a refresh
    // that sampled the old leader cannot publish after it becomes unavailable.
    mutable std::mutex storage_metrics_refresh_mutex_;
    mutable std::mutex state_mutex_;
    mutable std::condition_variable active_service_cv_;
    mutable size_t active_service_users_{0};
    ha::MasterRuntimeState state_{ha::MasterRuntimeState::kStarting};
    std::function<ha::MasterRuntimeState()> runtime_state_provider_;
    std::optional<ha::MasterView> leader_view_;
    std::shared_ptr<WrappedMasterService> service_;
    bool service_available_ = false;
};

}  // namespace mooncake
