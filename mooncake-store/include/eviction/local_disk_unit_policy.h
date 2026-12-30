#pragma once

#include <functional>
#include <utility>

#include "eviction/policy.h"
#include "kv_cache_kind.h"
#include "types.h"

namespace mooncake::eviction {

// A physical bucket cannot release a pinned source, even if a different
// replica can serve readers. Object protections apply to the last copy.
class LocalDiskUnitPolicy final : public EvictionPolicy {
   public:
    struct Checks {
        std::function<bool(const std::string&)> managed_group;
        std::function<bool(const Replica&)> readable;
        std::function<KVCacheEvictControl(const ObjectMetadata&)> kind_control;
        std::function<bool(const Candidate&)> soft_pin_active;
        bool allow_soft_pinned;
    };

    LocalDiskUnitPolicy(UUID owner, Checks checks)
        : owner_(owner), checks_(std::move(checks)) {}

    bool Targets(const Replica& replica) const {
        // Only completed replicas belong to a physical bucket; a removed
        // replica is owned by a previous eviction, and a processing replica
        // is an uncommitted direct-SSD reservation.
        return replica.is_completed() &&
               replica.get_local_disk_client_id() == owner_;
    }

    tl::expected<Plan, SkipReason> Decide(
        const Candidate& candidate) const override {
        const auto& meta = candidate.metadata();
        Plan plan;
        bool removes_readable = false;
        bool keeps_readable = false;
        bool busy = false;
        meta.ForEachPart([&](size_t, const ObjectPart& part) {
            if (busy) {
                return;
            }
            for (const auto& replica : part.replicas()) {
                if (Targets(replica)) {
                    if (replica.is_busy()) {
                        busy = true;
                        return;
                    }
                    plan.release.push_back(replica.id());
                    removes_readable |= checks_.readable(replica);
                } else {
                    keeps_readable |= checks_.readable(replica);
                }
            }
        });
        if (busy) {
            return tl::make_unexpected(SkipReason::kReplicaBusy);
        }
        if (plan.release.empty()) {
            return tl::make_unexpected(SkipReason::kNothingToRelease);
        }
        if (meta.IsGrouped() && checks_.managed_group(meta.group_id)) {
            return tl::make_unexpected(SkipReason::kExternalEvict);
        }
        if (!removes_readable || keeps_readable) return plan;
        if (!meta.IsLeaseExpired(candidate.now)) {
            return tl::make_unexpected(SkipReason::kLeaseActive);
        }
        if (meta.IsHardPinned()) {
            return tl::make_unexpected(SkipReason::kHardPinned);
        }
        if (checks_.kind_control(meta) == KVCacheEvictControl::PROTECT) {
            return tl::make_unexpected(SkipReason::kKindProtected);
        }
        if (!checks_.allow_soft_pinned && checks_.soft_pin_active(candidate)) {
            return tl::make_unexpected(SkipReason::kSoftPinned);
        }
        return plan;
    }

   private:
    UUID owner_;
    Checks checks_;
};

}  // namespace mooncake::eviction
