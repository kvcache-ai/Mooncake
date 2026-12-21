#include "eviction/offloading_reclaimer.h"

#include <utility>

namespace mooncake {
namespace eviction {

long OffloadingReclaimer::TryReserveCapSlot(const Report& so_far) {
    if (options_.cap <= 0) {
        return 0;
    }
    if (static_cast<long>(so_far.Count(Outcome::kOffloadQueued)) >=
        options_.cap) {
        return 0;
    }
    long cur = run_queued_.load(std::memory_order_relaxed);
    while (cur < options_.cap) {
        if (run_queued_.compare_exchange_weak(cur, cur + 1,
                                              std::memory_order_relaxed)) {
            return cur + 1;
        }
    }
    return 0;
}

tl::expected<Effect, ErrorCode> OffloadingReclaimer::Apply(
    metadata::Namespace& ns, const route::WriteGuard& hold, const Plan& plan,
    const Report& so_far) {
    ObjectMetadata& metadata = hold.metadata();
    // A local-disk replica whose removal awaits durability no longer keeps
    // the data, so it does not spare the object its offload. Also check
    // whether any memory replica is pinned: every active offload holds a
    // ReplicaPin on its source, so unpinned objects skip OffloadQueue lookup.
    bool has_local_disk = false;
    bool has_pinned_memory = false;
    for (const Replica& replica : metadata.GetAllReplicas()) {
        if (replica.is_local_disk_replica() && replica.is_completed() &&
            !replica.has_invalid_local_disk_handle()) {
            has_local_disk = true;
            break;
        }
        if (replica.is_memory_replica() && replica.get_refcnt() > 0) {
            has_pinned_memory = true;
        }
    }
    if (has_local_disk) {
        consecutive_rejections_.store(0, std::memory_order_relaxed);
        return inner_.Apply(ns, hold, plan, so_far);
    }
    // The replica an offload in flight pinned keeps the data until it lands.
    if (has_pinned_memory && queue_.HasActiveOffload(ns.id(), hold.key())) {
        consecutive_rejections_.store(0, std::memory_order_relaxed);
        return inner_.Apply(ns, hold, plan, so_far);
    }

    const bool enforce_sync_cap =
        !options_.async && (options_.force_evict || options_.cap > 0);
    long reserved_slot = 0;
    if (enforce_sync_cap) {
        reserved_slot = TryReserveCapSlot(so_far);
        if (reserved_slot == 0) {
            if (options_.force_evict) {
                return WithoutOffload(ns, hold, plan, so_far,
                                      DropReason::kOffloadCap);
            }
            Effect kept;
            kept.exhausted = true;
            return kept;
        }
    }

    const bool pressure =
        options_.async && pressure_.load(std::memory_order_relaxed);
    // Drop what cannot be queued: always with force_evict, but async only
    // under pressure.
    const bool may_drop = options_.force_evict && (!options_.async || pressure);
    const Clock::time_point now = Clock::now();
    // A copy of this object failed or could not be queued a moment ago, or
    // the run queues nothing new.
    if (options_.async && (!queue_.IsRetryDue(ns.id(), hold.key(), now) ||
                           !queueing_.load(std::memory_order_relaxed))) {
        if (may_drop) {
            return WithoutOffload(ns, hold, plan, so_far,
                                  DropReason::kOffloadRejected);
        }
        return Effect{};
    }

    bool owner_full = false;
    bool rejected = false;
    for (const ReplicaID id : plan.release) {
        Replica* source = metadata.GetReplicaByID(id);
        if (source == nullptr) {
            continue;
        }
        OffloadQueue::Pushed pushed =
            queue_.Push(ns.id(), hold.key(), *source, now);
        if (!pushed.queued()) {
            (pushed.result == OffloadQueue::Pushed::Result::kOwnerFull
                 ? owner_full
                 : rejected) = true;
            continue;
        }
        consecutive_rejections_.store(0, std::memory_order_relaxed);

        Plan rest;
        for (const ReplicaID other : plan.release) {
            if (other != id) {
                rest.release.push_back(other);
            }
        }
        auto effect = rest.release.empty()
                          ? tl::expected<Effect, ErrorCode>(Effect{})
                          : inner_.Apply(ns, hold, rest, so_far);
        if (effect) {
            effect->outcome = Outcome::kOffloadQueued;
            effect->offload_bytes = metadata.TotalLength();
            if (!options_.async && !options_.force_evict && options_.cap > 0 &&
                reserved_slot >= options_.cap) {
                effect->exhausted = true;
            }
        }
        return effect;
    }

    if (reserved_slot != 0) {
        run_queued_.fetch_sub(1, std::memory_order_relaxed);
    }

    if (may_drop) {
        return WithoutOffload(ns, hold, plan, so_far,
                              DropReason::kOffloadRejected);
    }
    Effect kept;
    if (options_.async) {
        // A destination that refused for another reason than a full queue
        // (no disk, not serving) is not asked again for a while. A full one
        // is: the key keeps its place for the room that frees up next.
        if (rejected) {
            queue_.DelayRetry(ns.id(), hold.key(), now + kRetryBackoff);
        }
        // Every destination full and no pressure to free anything else:
        // nothing later in this run can be queued.
        kept.exhausted = owner_full && !pressure && queue_.AllFull();
    } else {
        const uint32_t streak =
            consecutive_rejections_.fetch_add(1, std::memory_order_relaxed) + 1;
        if (streak >= kMaxConsecutiveRejections) {
            kept.exhausted = true;
        }
    }
    return kept;
}

tl::expected<Effect, ErrorCode> OffloadingReclaimer::WithoutOffload(
    metadata::Namespace& ns, const route::WriteGuard& hold, const Plan& plan,
    const Report& so_far, DropReason reason) {
    auto effect = inner_.Apply(ns, hold, plan, so_far);
    if (effect) {
        effect->reason = reason;
    }
    return effect;
}

}  // namespace eviction
}  // namespace mooncake
