#include "client/data_manager/evict_engine.h"

#include <algorithm>
#include <utility>
#include <vector>

#include <glog/logging.h>

namespace mooncake {

EvictEngine::EvictEngine(MultiTiler* tilers, BlockRegistry* registry,
                         MetadataCallbacks* callbacks,
                         std::shared_ptr<Clock> clock,
                         std::function<void(const std::string&)> on_evicted)
    : tilers_(tilers),
      registry_(registry),
      callbacks_(callbacks),
      clock_(std::move(clock)),
      on_evicted_(std::move(on_evicted)) {
    CHECK(tilers_ != nullptr && registry_ != nullptr && clock_ != nullptr)
        << "EvictEngine requires tilers, a registry and a clock";
}

EvictEngine::EvictOutcome EvictEngine::evict_victim_(TilerManager& tiler,
                                                     const BlockToken& victim) {
    auto registration = victim.registration.lock();
    if (!registration.has_value() || registration->is_retired()) return {};
    if (!registry_->is_canonical(*registration)) return {};

    size_t size_bytes = 0;
    {
        // Under the key's mutation guard, so a concurrent Delete or migration
        // of the same key cannot interleave with this decision.
        auto guard = registration->lock_mutation();
        if (guard.is_retired() || !registry_->is_canonical(*registration)) {
            return {};
        }

        auto current = tiler.match(*registration);
        if (!current || !(current->id() == victim.block_id)) {
            // The token named a block that has since been replaced; removing
            // the current one on its behalf would drop live data.
            return {};
        }
        size_bytes = current->size();
        // Released before the erase, so the physical bytes can actually come
        // back rather than being held by this very function.
        current.value() = ImmutableBlock();

        // Unconditional. No walk of the other tilers, no "is this the last
        // copy" question, no demotion: reclamation is tier-local, and
        // durability is the offload pipeline's job. Asking the
        // question here would read every other tier under this key's mutation
        // guard, and acting on the answer would copy a whole block on a path a
        // request thread is waiting on.
        auto removed = tiler.delete_key(*registration, victim.block_id,
                                        /*defer_notify=*/true);
        if (!removed) return {};
    }

    // Outside the guard: a publish under the key's mutation guard can run a
    // whole inline fan-out while the key is locked. This is also what marks
    // the tier absent on the registration, so the presence read below sees
    // the world after this removal.
    tiler.notify_deleted(*registration, victim.block_id, size_bytes);

    // Observed, not consulted. The set of tiers holding this key lives on the
    // registration and is maintained by whoever inserts or deletes, so reading
    // it costs one lock on that registration and touches no other tier -- it
    // avoids a cross-tier index scan, and it comes after a
    // removal it could not have prevented. Two things need it: the access
    // tracker should stop tracking a key that no longer exists anywhere, and
    // the trade-off this design accepts has to be countable.
    bool sole_replica = true;
    for (const UUID& holder : registration->presence_hint()) {
        if (!(holder == tiler.id())) {
            sole_replica = false;
            break;
        }
    }
    if (sole_replica) {
        LOG(WARNING) << "Evicted the last replica of key="
                     << registration->key() << " from tier " << tiler.id()
                     << "; the object is gone. Offload had not copied it to a "
                        "slower tier before this tier filled up.";
    }

    {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.victims_detached;
        if (sole_replica) ++stats_.victims_sole_replica;
    }
    if (eviction_observer_) eviction_observer_(tiler.id());
    return EvictOutcome{size_bytes, sole_replica};
}

tl::expected<ReclaimResult, ErrorCode> EvictEngine::reclaim_one_round(
    const ReclaimRequest& request) {
    TilerManager* tiler = tilers_->find(request.tiler_id);
    if (tiler == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << "EvictEngine::reclaim_one_round unknown tier="
            << request.tiler_id << ", error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.rounds;
    }

    ReclaimResult result;
    result.free_bytes_before = tiler->free_bytes();

    // The unified backend supplies candidates from the live entries.
    const auto victims =
        tiler->index()->select_victims(request.reclaim_target_bytes);
    // Every eviction is now a plain removal, so every one of them has to be
    // reported to Master. orphaned_keys is the subset whose last replica went
    // with it, which is what the access tracker needs to hear about.
    std::vector<std::string> removed_keys;
    std::vector<std::string> orphaned_keys;
    for (const auto& victim : victims) {
        if (clock_->now() >= request.deadline) {
            // A request thread is waiting on this; overrunning the deadline
            // would turn a full tier into a latency cliff.
            result.deadline_reached = true;
            std::lock_guard<std::mutex> lock(stats_mu_);
            ++stats_.deadline_reached;
            break;
        }
        ++result.candidates_examined;
        const EvictOutcome outcome = evict_victim_(*tiler, victim);
        if (outcome.bytes == 0) {
            std::lock_guard<std::mutex> lock(stats_mu_);
            ++stats_.victims_stale;
            continue;
        }
        result.logically_detached_bytes += outcome.bytes;
        removed_keys.push_back(victim.key);
        if (outcome.was_sole_replica) orphaned_keys.push_back(victim.key);
        if (result.logically_detached_bytes >= request.reclaim_target_bytes) {
            break;
        }
    }

    // Callbacks outside every guard. Master tracks replicas per segment, so
    // every replica this engine deleted is reported -- including the ones that
    // were the object's last. Skipping the report for a destroyed object would
    // leave Master routing readers to a replica that no longer exists, which
    // turns accepted data loss into an unexplained read failure.
    if (callbacks_ != nullptr && callbacks_->remove_replica) {
        for (const auto& key : removed_keys) {
            auto notified = callbacks_->remove_replica(key, request.tiler_id);
            if (!notified) {
                LOG_EVERY_N(WARNING, 100)
                    << "Replica removal notification failed after eviction, "
                       "key="
                    << key << ", tier=" << request.tiler_id
                    << ", error=" << notified.error();
            }
        }
    }
    // The access tracker is per key, not per replica, so it only forgets a key
    // once nothing holds it any more.
    if (on_evicted_) {
        for (const auto& key : orphaned_keys) on_evicted_(key);
    }

    result.free_bytes_after = tiler->free_bytes();
    // Only what the pool actually gave back counts. A victim still held by a
    // reader or a pinned lease is detached but not yet free, and reporting it
    // as reclaimed would tell the caller to expect an allocation to succeed
    // when nothing was released.
    result.physically_reclaimed_bytes =
        result.free_bytes_after > result.free_bytes_before
            ? result.free_bytes_after - result.free_bytes_before
            : 0;
    return result;
}

tl::expected<void, ErrorCode> EvictEngine::evict_one(const BlockToken& token) {
    TilerManager* tiler = tilers_->find(token.tiler_id);
    if (tiler == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << "EvictEngine::evict_one unknown tier=" << token.tiler_id
            << ", key=" << token.key
            << ", error=" << ErrorCode::OBJECT_NOT_FOUND;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    const EvictOutcome outcome = evict_victim_(*tiler, token);
    if (outcome.bytes == 0) {
        std::lock_guard<std::mutex> lock(stats_mu_);
        ++stats_.victims_stale;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (callbacks_ != nullptr && callbacks_->remove_replica) {
        auto notified = callbacks_->remove_replica(token.key, token.tiler_id);
        if (!notified) {
            LOG_EVERY_N(WARNING, 100)
                << "Replica removal notification failed after eviction, key="
                << token.key << ", tier=" << token.tiler_id
                << ", error=" << notified.error();
        }
    }
    if (on_evicted_ && outcome.was_sole_replica) on_evicted_(token.key);
    return {};
}

EvictStats EvictEngine::stats() const {
    std::lock_guard<std::mutex> lock(stats_mu_);
    return stats_;
}

}  // namespace mooncake
