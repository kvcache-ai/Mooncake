#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include <ylt/coro_http/coro_http_server.hpp>

#include "admin_runtime.h"

namespace mooncake {

class MetricsReporter;

class MasterAdminServer {
   public:
    MasterAdminServer(uint16_t http_port, AdminRuntime& runtime,
                      const MetricsReporter& reporter,
                      std::string http_host = "0.0.0.0");

    ~MasterAdminServer();

    uint16_t port() const { return http_server_.port(); }

    bool Start();

    void Stop();

    void SetRuntimeState(ha::MasterRuntimeState state) {
        runtime_.SetRuntimeState(state);
    }
    void SetRuntimeStateProvider(
        std::function<ha::MasterRuntimeState()> provider) {
        runtime_.SetRuntimeStateProvider(std::move(provider));
    }
    void SetObservedLeader(const std::optional<ha::MasterView>& leader_view) {
        runtime_.SetObservedLeader(leader_view);
    }
    std::future<void> SetServiceDelegate(
        std::shared_ptr<AdminServicePort> service) {
        return runtime_.SetServiceDelegate(std::move(service));
    }
    void SetServiceAvailable(bool available) {
        runtime_.SetServiceAvailable(available);
    }

   private:
    std::string BuildMetricsText() const;

    std::string BuildTenantQuotaMetricsText() const;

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

    void RegisterHandler();

    uint16_t http_port_;
    std::string http_host_;
    AdminRuntime& runtime_;
    const MetricsReporter& reporter_;
    coro_http::coro_http_server http_server_;
    std::atomic<bool> started_{false};
    // Retained by each handler across its blocking operation and completion.
    // Only one admin expansion may be pending, including disconnected requests.
    std::shared_ptr<std::atomic<bool>> dfs_expansion_running_{
        std::make_shared<std::atomic<bool>>(false)};
};

}  // namespace mooncake
