#include "admin_runtime.h"

#include <utility>

#include "admin_service_port.h"
#include "master_metric_manager.h"

namespace mooncake {

void AdminRuntime::SetRuntimeState(ha::MasterRuntimeState state) {
    std::function<ha::MasterRuntimeState()> prev_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        prev_provider = std::move(runtime_state_provider_);
        runtime_state_provider_ = {};
        state_ = state;
    }
}

void AdminRuntime::SetRuntimeStateProvider(
    std::function<ha::MasterRuntimeState()> provider) {
    std::function<ha::MasterRuntimeState()> prev_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        prev_provider = std::move(runtime_state_provider_);
        runtime_state_provider_ = std::move(provider);
    }
}

void AdminRuntime::SetObservedLeader(
    const std::optional<ha::MasterView>& leader_view) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    leader_view_ = leader_view;
}

std::future<void> AdminRuntime::SetServiceDelegate(
    std::shared_ptr<AdminServicePort> service) {
    std::future<void> drained;
    if (service) {
        // One shared ownership group per term, independent of the RPC
        // owner's lifetime. No per-request allocation or drain callback.
        struct Binding {
            std::shared_ptr<AdminServicePort> port;
            std::promise<void> done;
            ~Binding() {
                port.reset();
                done.set_value();
            }
        };
        auto binding = std::make_shared<Binding>();
        binding->port = std::move(service);
        drained = binding->done.get_future();
        service = {binding, binding->port.get()};
    }

    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    {
        std::lock_guard lock(state_mutex_);
        service_.swap(service);
        if (!service_) service_available_ = false;
    }
    // No segment labels may carry over to a replacement term.
    MasterMetricManager::instance().project_storage_usage({});
    return drained;
}

void AdminRuntime::SetServiceAvailable(bool available) {
    {
        std::lock_guard lock(state_mutex_);
        service_available_ = available && service_ != nullptr;
        if (service_available_) return;
    }
    // Reject new requests before waiting for an old leader's snapshot.
    // A concurrent promotion may have installed a new provider by now.
    std::lock_guard refresh_lock(storage_metrics_refresh_mutex_);
    if (!GetActiveService()) {
        MasterMetricManager::instance().project_storage_usage({});
    }
}

AdminRuntime::RuntimeSnapshot AdminRuntime::SnapshotState() const {
    RuntimeSnapshot snapshot;
    std::function<ha::MasterRuntimeState()> state_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        snapshot = RuntimeSnapshot{
            .state = state_,
            .leader_view = leader_view_,
            .service_available = service_available_,
        };
        state_provider = runtime_state_provider_;
    }
    if (state_provider) {
        snapshot.state = state_provider();
    }
    return snapshot;
}

std::shared_ptr<AdminServicePort> AdminRuntime::GetActiveService() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return service_available_ ? service_ : nullptr;
}

AdminRuntime::UsageRead AdminRuntime::AcquireUsage() const {
    std::unique_lock lock(storage_metrics_refresh_mutex_);
    return {std::move(lock), GetActiveService()};
}

}  // namespace mooncake
