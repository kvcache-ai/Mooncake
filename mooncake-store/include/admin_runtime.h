#pragma once

#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>

#include "ha/ha_types.h"

namespace mooncake {

class AdminServicePort;
class StorageUsageProvider;

// One runtime per HTTP listener, shared by HTTP requests and periodic reports.
class AdminRuntime {
   public:
    struct RuntimeSnapshot {
        ha::MasterRuntimeState state;
        std::optional<ha::MasterView> leader_view;
        bool service_available;
    };

    struct UsageRead {
        std::unique_lock<std::mutex> projection_lock;
        std::shared_ptr<const StorageUsageProvider> provider;
    };

    RuntimeSnapshot SnapshotState() const;
    std::shared_ptr<AdminServicePort> GetActiveService() const;
    UsageRead AcquireUsage() const;

    void SetRuntimeState(ha::MasterRuntimeState state);

    // Optional pull provider queried outside state_mutex_ by SnapshotState().
    // Cleared by SetRuntimeState(), HTTP shutdown, or an empty provider. Any
    // object referenced by the provider must outlive HTTP and reporter
    // shutdown.
    void SetRuntimeStateProvider(
        std::function<ha::MasterRuntimeState()> provider);

    void SetObservedLeader(const std::optional<ha::MasterView>& leader_view);

    // The future becomes ready once the delegate is detached and the last
    // request (including asynchronous DFS work) has released this term.
    std::future<void> SetServiceDelegate(
        std::shared_ptr<AdminServicePort> service);

    void SetServiceAvailable(bool available);

   private:
    // Serializes storage projection with service-plane handoff so a refresh
    // that sampled the old leader cannot publish after it becomes unavailable.
    mutable std::mutex storage_metrics_refresh_mutex_;
    mutable std::mutex state_mutex_;
    ha::MasterRuntimeState state_{ha::MasterRuntimeState::kStarting};
    std::function<ha::MasterRuntimeState()> runtime_state_provider_;
    std::optional<ha::MasterView> leader_view_;
    std::shared_ptr<AdminServicePort> service_;
    bool service_available_ = false;
};

}  // namespace mooncake
