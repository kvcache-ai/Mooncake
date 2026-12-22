#pragma once

#include <functional>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "metadata/namespace_table.h"
#include "storage/deferred_release.h"

namespace mooncake {

void SyncCacheTotalAccounting(ObjectMetadata& metadata);

// The owner completes controller bookkeeping under the returned key lock.
// It must call EraseObject for an empty publication before releasing the lock.
// No journal, controller, scheduling or eviction policy lives here.
class ObjectReclaim {
   public:
    explicit ObjectReclaim(metadata::NamespaceTable& namespaces)
        : namespaces_(namespaces) {}

    struct Locked {
        metadata::Namespace& ns;
        route::WriteGuard guard;
    };

    [[nodiscard]] static std::vector<Replica> DetachReplicas(
        ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& select);

    // The caller owns release across unlock, including for FinalizeRemoved.
    static void EraseObject(const route::WriteGuard& guard,
                            ReleaseTarget target, DeferredRelease& release);

    // Only marked IDs can be detached. Return the IDs actually detached for
    // controller accounting, with the same publication still locked.
    [[nodiscard]] std::optional<Locked> FinalizeRemoved(
        const TenantId& tenant, std::string_view key,
        std::span<const ReplicaID> ids, ReleaseTarget target,
        DeferredRelease& release, std::vector<ReplicaID>& detached) const;

    // Pin this exact publication for teardown, bypassing new publications.
    [[nodiscard]] std::optional<Locked> FinalizeErase(
        const TenantId& tenant, const route::ObjectRef& object) const;

   private:
    metadata::NamespaceTable& namespaces_;
};

}  // namespace mooncake
