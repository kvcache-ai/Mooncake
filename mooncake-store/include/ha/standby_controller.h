#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <optional>

#include <ylt/util/tl/expected.hpp>

#include "ha/ha_types.h"
#include "ha/promotion_context.h"
#include "master_config.h"
#include "types.h"

namespace mooncake {

class HaKvBackend;
class SnapshotMaintenanceLease;
class SnapshotObjectStore;

namespace ha {

class StandbyController {
   public:
    virtual ~StandbyController() = default;

    virtual ErrorCode StartStandby(
        const std::optional<MasterView>& observed_leader) = 0;

    virtual void StopStandby() = 0;

    /**
     * Promote standby and detach complete promotion context for the new
     * primary.
     *
     * @return PromotionContext on success, error code on failure
     */
    virtual tl::expected<PromotionContext, ErrorCode>
    PromoteStandbyAndExport() = 0;

    virtual void UpdateObservedLeader(
        const std::optional<MasterView>& observed_leader) = 0;

    MasterRuntimeState GetStandbyRuntimeState() const {
        return RuntimeStateCell()->load(std::memory_order_acquire);
    }

    // Shared atomic runtime state cell safe to observe from MasterAdminServer
    // without raw references or callbacks.
    virtual std::shared_ptr<const std::atomic<MasterRuntimeState>>
    RuntimeStateCell() const = 0;

    // Put a detached promotion handoff back onto the standby so the next
    // StartStandby resumes from that cursor instead of an older snapshot.
    virtual ErrorCode RestorePromotionBaseline(PromotionContext) {
        return ErrorCode::OK;
    }
};

// Optional dependency overrides for CreateStandbyController (used by tests to
// inject in-memory or fault-injecting storage/lease doubles).
struct StandbyControllerDependencies {
    std::shared_ptr<HaKvBackend> kv_backend;
    std::shared_ptr<SnapshotObjectStore> snapshot_object_store;
    std::function<std::unique_ptr<SnapshotMaintenanceLease>()>
        snapshot_lease_factory;
};

std::unique_ptr<StandbyController> CreateStandbyController(
    const HABackendSpec& spec, const MasterServiceSupervisorConfig& config,
    std::function<bool()> startup_cancelled = {},
    StandbyControllerDependencies dependencies = {});

}  // namespace ha
}  // namespace mooncake
