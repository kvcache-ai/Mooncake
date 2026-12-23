#pragma once

// ObjectMetadata: the per-object metadata envelope.
//
// Moved out of MasterService so the service and the per-object metadata
// module share one definition. The envelope owns the object's content, the
// authoritative read lease and the soft-pin state; its tenant and key are
// owned by the Namespace and route::KeySlot that hold it.
// The object's content and the replicas holding it live in the envelope's
// single ObjectPart.
//
// It has no ownership lock: whoever owns the envelope decides how the
// envelope as a whole is guarded. The `lock` member below is internal and
// narrower — it protects `soft_pin_timeout`, so a holder of the envelope can
// read or lazily expire it under a shared route lock without tearing. The
// lease union (`inline_lease_` / `group_lease_`) is only re-tagged via
// non-`const` `SetGroupLease()` under the key's exclusive route lock, and
// `Lease` itself is lock-free atomic, so all lease accessors are lock-free.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>

#include "common/heap_optional.h"
#include "lease.h"
#include "master_metric_manager.h"
#include "mutex.h"
#include "object_part.h"
#include "replica.h"
#include "types.h"

namespace mooncake {

struct ObjectMetadata {
    struct SoftPinEvaluation {
        bool active{false};
        int metric_delta{0};
        std::optional<std::chrono::system_clock::time_point> removed_deadline;
        std::optional<std::chrono::system_clock::time_point> deadline_to_index;
    };

    struct PendingSoftPinAction {
        SoftPinAction action{SoftPinAction::PRESERVE};
        std::chrono::milliseconds ttl{0};
        std::unordered_set<ReplicaID> eligible_replica_ids;
    };

    // RAII-style metric management
    ~ObjectMetadata() {
        MasterMetricManager::instance().dec_key_count(1);
        MasterMetricManager::instance().dec_key_group(key_group, TotalLength());
        if (soft_pin_timeout) {
            MasterMetricManager::instance().dec_soft_pin_key_count(1);
        }
        if (has_group_lease_) {
            std::destroy_at(&group_lease_);
        } else {
            std::destroy_at(&inline_lease_);
        }
    }

    // Non-owning key view passed by ObjectRoute::PublishLocked so key-group
    // classification and RAII metric accounting stay in ObjectMetadata without
    // duplicating the key string.
    struct KeyView {
        std::string_view value;
    };

    ObjectMetadata() = delete;

    ObjectMetadata(KeyView key_, const UUID& client_id_,
                   const std::chrono::system_clock::time_point put_start_time_,
                   size_t value_length, std::vector<Replica>&& reps,
                   std::optional<std::chrono::system_clock::time_point>
                       committed_soft_pin_timeout = std::nullopt,
                   bool enable_hard_pin = false,
                   ObjectDataType data_type_ = ObjectDataType::UNKNOWN,
                   std::string group_id_ = "",
                   std::string residency_affinity_id_ = "",
                   KVCacheKind kv_cache_kind_ = KVCacheKind::UNSPECIFIED)
        : client_id(client_id_),
          put_start_time(put_start_time_),
          group_id(std::move(group_id_)),
          residency_affinity_id(std::move(residency_affinity_id_)),
          data_type(data_type_),
          kv_cache_kind(kv_cache_kind_),
          key_group(
              MasterMetricManager::instance().classify_key_group(key_.value)),
          hard_pinned(enable_hard_pin),
          has_group_lease_(false),
          inline_lease_(),
          soft_pin_timeout(std::move(committed_soft_pin_timeout)) {
        parts_.emplace_back(value_length, std::move(reps));
        MasterMetricManager::instance().inc_key_count(1);
        MasterMetricManager::instance().inc_key_group(key_group, value_length);
        if (soft_pin_timeout) {
            MasterMetricManager::instance().inc_soft_pin_key_count(1);
        }
        MasterMetricManager::instance().observe_value_size(value_length);
    }

    // Standalone construction (e.g. unit tests outside a route).
    ObjectMetadata(const UUID& client_id_,
                   const std::chrono::system_clock::time_point put_start_time_,
                   size_t value_length, std::vector<Replica>&& reps,
                   std::optional<std::chrono::system_clock::time_point>
                       committed_soft_pin_timeout = std::nullopt,
                   bool enable_hard_pin = false,
                   ObjectDataType data_type_ = ObjectDataType::UNKNOWN,
                   std::string group_id_ = "",
                   std::string residency_affinity_id_ = "",
                   KVCacheKind kv_cache_kind_ = KVCacheKind::UNSPECIFIED)
        : ObjectMetadata(KeyView{}, client_id_, put_start_time_, value_length,
                         std::move(reps), std::move(committed_soft_pin_timeout),
                         enable_hard_pin, data_type_, std::move(group_id_),
                         std::move(residency_affinity_id_), kv_cache_kind_) {}

    ObjectMetadata(const ObjectMetadata&) = delete;
    ObjectMetadata& operator=(const ObjectMetadata&) = delete;
    ObjectMetadata(ObjectMetadata&&) = delete;
    ObjectMetadata& operator=(ObjectMetadata&&) = delete;

    // Only fresh writes opt in. Restored entries have unknown lifetimes
    // and must not acquire a fictitious short lifetime after master failover.
    void StartCacheEntryMetrics(bool sampled) {
        cache_entry_metrics_.reset();
        if (sampled) cache_entry_metrics_.emplace();
    }

    bool HasCacheStoreReplica() const {
        return HasReplica([](const Replica& replica) {
            return replica.is_completed() &&
                   !replica.has_invalid_mem_handle() &&
                   !replica.has_invalid_nof_handle() &&
                   !replica.has_stale_local_disk_client();
        });
    }

    // Called on write-guard release, even when KV events are disabled. The
    // disabled/unsampled path neither scans replicas nor reads the clock.
    void SyncCacheEntryMetrics() const {
        if (!cache_entry_metrics_) return;
        cache_entry_metrics_->Sync(HasCacheStoreReplica(),
                                   CacheEntryMetrics::Clock::now());
    }

    // A surviving replica in any tier keeps the store entry available.
    // Call only for successful eviction, before write-guard release.
    void RecordCacheEntryEviction() const {
        if (!cache_entry_metrics_ || HasCacheStoreReplica()) return;
        if (const auto lifetime =
                cache_entry_metrics_->Evict(CacheEntryMetrics::Clock::now()))
            MasterMetricManager::instance().observe_cache_entry_eviction(
                *lifetime);
    }

    // Updated by UpsertStart (Case B) to reflect the new writer.
    UUID client_id;
    // Updated by UpsertStart (Case B) to reset the discard timeout.
    std::chrono::system_clock::time_point put_start_time;
    // Fence completion/revocation even after the shared replica is removed.
    uint64_t shared_kv_allocation_id = 0;
    const std::string group_id;
    const std::string residency_affinity_id;

    // Committed attribution only; protected by the key's lock.
    std::string session_id;
    struct PendingSessionTag {
        std::string session_id;
        std::unordered_set<ReplicaID> eligible_replica_ids;
    };
    HeapOptional<PendingSessionTag> pending_session_tag;

    void BeginSessionTag(std::string id,
                         const std::unordered_set<ReplicaID>& replicas) {
        pending_session_tag.reset();
        if (!id.empty()) {
            pending_session_tag = PendingSessionTag{std::move(id), replicas};
        }
    }

    void CommitSessionTag(ReplicaID replica_id) {
        if (pending_session_tag &&
            pending_session_tag->eligible_replica_ids.contains(replica_id)) {
            session_id = std::move(pending_session_tag->session_id);
            pending_session_tag.reset();
        }
    }

    void ClearSessionTagIfNoViableReplica() {
        if (pending_session_tag && !HasReplica([this](const Replica& replica) {
                return pending_session_tag->eligible_replica_ids.contains(
                           replica.id()) &&
                       replica.is_processing() &&
                       !replica.has_invalid_mem_handle() &&
                       !replica.has_invalid_nof_handle();
            })) {
            pending_session_tag.reset();
        }
    }

    mutable SpinLock lock;
    // Same-size upsert may reclassify a KV cache object.
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    // Meaningful for KVCACHE objects. UNSPECIFIED keeps legacy eviction.
    KVCacheKind kv_cache_kind{KVCacheKind::UNSPECIFIED};
    const uint8_t key_group;
    const bool hard_pinned{false};  // immutable, set at creation
    bool memory_cache_total_accounted{false};
    bool disk_cache_total_accounted{false};
    // Occupies the existing 1-byte padding slot immediately before the 16-byte
    // lease union so the tag and `inline_lease_` share one cache line with zero
    // sizeof(ObjectMetadata) growth relative to a standalone shared_ptr<Lease>.
    // Mutated only under the key's exclusive route lock via `SetGroupLease()`.
    bool has_group_lease_{false};
    // Authoritative lease: `inline_lease_` is active for ungrouped objects (and
    // for grouped objects before PublishLocked / RebuildGroupState attaches a
    // shared lease); `group_lease_` is active only once attached via
    // `SetGroupLease()`. ObjectMetadata is non-movable, so `inline_lease_` has
    // a stable address for the envelope's lifetime.
    union {
        mutable Lease inline_lease_;
        std::shared_ptr<Lease> group_lease_;
    };
    // One pointer per object; the fixed-size tracking state exists only for
    // sampled entries. All access needs the key's exclusive lock.
    mutable HeapOptional<CacheEntryMetrics> cache_entry_metrics_;
    mutable std::optional<std::chrono::system_clock::time_point>
        soft_pin_timeout GUARDED_BY(lock);  // committed object soft-pin
                                            // deadline
    // Replica IDs scope this action to the current write. PutEnd does not
    // carry a generation token, so a stale End from the same client cannot
    // otherwise be distinguished from the current write.
    HeapOptional<PendingSoftPinAction> pending_soft_pin_action;

    struct DynamicReplicaRecord {
        std::chrono::system_clock::time_point created_at;
        std::string source_segment;
        std::string target_segment;
        std::string target_domain;
        bool complete{false};
    };

    // Invalidated by a later Mark, Forget, Set, or Reclaim on this object:
    // those calls may free the state. Use it only under the object lock,
    // before the next mutation.
    const std::unordered_map<ReplicaID, DynamicReplicaRecord>& DynamicReplicas()
        const {
        static const std::unordered_map<ReplicaID, DynamicReplicaRecord> kEmpty;
        return dynamic_replica_state_ ? dynamic_replica_state_->replicas
                                      : kEmpty;
    }

    // True while a replica record or a still-active recreate deadline is
    // stored on the heap.
    bool HasDynamicReplicaState() const {
        return static_cast<bool>(dynamic_replica_state_);
    }

    void MarkDynamicReplica(ReplicaID replica_id, DynamicReplicaRecord record) {
        EnsureDynamicReplicaState().replicas[replica_id] = std::move(record);
    }

    void MarkDynamicReplicasComplete(
        const std::vector<ReplicaID>& replica_ids) {
        if (!dynamic_replica_state_) {
            return;
        }
        auto& replicas = dynamic_replica_state_->replicas;
        for (const auto& replica_id : replica_ids) {
            auto it = replicas.find(replica_id);
            if (it != replicas.end()) {
                it->second.complete = true;
            }
        }
    }

    size_t ForgetDynamicReplicas(const std::vector<ReplicaID>& replica_ids) {
        if (!dynamic_replica_state_) {
            return 0;
        }
        auto& replicas = dynamic_replica_state_->replicas;
        size_t forgotten = 0;
        for (const auto& replica_id : replica_ids) {
            forgotten += replicas.erase(replica_id);
        }
        // erase() leaves the map's buckets behind. Drop them when the map is
        // empty, and drop the deadline too once it has expired.
        ReleaseDynamicReplicaStateIfIdle(std::chrono::steady_clock::now(),
                                         /*discard_buckets=*/true);
        return forgotten;
    }

    size_t DynamicReplicaCount() const {
        return dynamic_replica_state_ ? dynamic_replica_state_->replicas.size()
                                      : 0;
    }

    bool DynamicReplicationRecreateBlocked(
        std::chrono::steady_clock::time_point now) const {
        const auto recreate_after =
            dynamic_replica_state_ ? dynamic_replica_state_->recreate_after
                                   : std::chrono::steady_clock::time_point{};
        return now < recreate_after;
    }

    void SetDynamicReplicationRecreateAfter(
        std::chrono::steady_clock::time_point deadline) {
        if (!dynamic_replica_state_) {
            if (deadline == std::chrono::steady_clock::time_point{}) {
                return;
            }
            dynamic_replica_state_.emplace();
        }
        auto& recreate_after = dynamic_replica_state_->recreate_after;
        recreate_after = std::max(recreate_after, deadline);
        ReleaseDynamicReplicaStateIfIdle(std::chrono::steady_clock::now(),
                                         /*discard_buckets=*/false);
    }

    // Drops an empty state whose recreate deadline has expired. A deadline
    // still in the future is kept. Call under the object's exclusive lock.
    void ReclaimExpiredDynamicReplicaState(
        std::chrono::steady_clock::time_point now) {
        ReleaseDynamicReplicaStateIfIdle(now, /*discard_buckets=*/false);
    }

    // Read under the owner's shared lock, change under its exclusive lock. A
    // replica pointer taken from a part is invalidated by any add or pop on it.
    const ObjectPart& GetPart(size_t index) const { return parts_.at(index); }

    ObjectPart& MutablePart(size_t index) { return parts_.at(index); }

    size_t TotalLength() const {
        size_t total = 0;
        for (const auto& part : parts_) {
            total += part.length();
        }
        return total;
    }

    // Temporary: these operate on part 0. The multi-part work replaces them
    // with `parts()` and a flattened `replicas()` view, so each call site says
    // which it means.
    void AddReplicas(std::vector<Replica>&& replicas) {
        MutablePart(0).AddReplicas(std::move(replicas));
    }

    std::vector<Replica> PopReplicas(
        const std::function<bool(const Replica&)>& pred_fn) {
        return MutablePart(0).PopReplicas(pred_fn);
    }

    std::vector<Replica> PopReplicas() { return MutablePart(0).PopReplicas(); }

    size_t EraseReplicas(const std::function<bool(const Replica&)>& pred_fn) {
        return MutablePart(0).PopReplicas(pred_fn).size();
    }

    // visit_fn may modify the replica but must not add or pop replicas.
    size_t VisitReplicas(const std::function<bool(const Replica&)>& pred_fn,
                         const std::function<void(Replica&)>& visit_fn) {
        size_t num_visited = 0;

        for (auto& replica : MutablePart(0).replicas()) {
            if (pred_fn(replica)) {
                visit_fn(replica);
                num_visited++;
            }
        }

        return num_visited;
    }

    size_t VisitReplicas(
        const std::function<bool(const Replica&)>& pred_fn,
        const std::function<void(const Replica&)>& visit_fn) const {
        size_t num_visited = 0;

        for (const auto& replica : GetPart(0).replicas()) {
            if (pred_fn(replica)) {
                visit_fn(replica);
                num_visited++;
            }
        }

        return num_visited;
    }

    template <typename Pred>
    bool HasReplica(Pred&& pred_fn) const {
        return std::ranges::any_of(GetPart(0).replicas(),
                                   std::forward<Pred>(pred_fn));
    }

    bool AllReplicas(const std::function<bool(const Replica&)>& pred_fn) const {
        return std::ranges::all_of(GetPart(0).replicas(), pred_fn);
    }

    size_t CountReplicas(
        const std::function<bool(const Replica&)>& pred_fn) const {
        return static_cast<size_t>(
            std::ranges::count_if(GetPart(0).replicas(), pred_fn));
    }

    size_t CountReplicas() const { return GetPart(0).replicas().size(); }

    std::span<const Replica> GetAllReplicas() const {
        return GetPart(0).replicas();
    }

    Replica* GetFirstReplica(
        const std::function<bool(const Replica&)>& pred_fn) {
        auto replicas = MutablePart(0).replicas();
        const auto it = std::ranges::find_if(replicas, pred_fn);
        return it != replicas.end() ? &(*it) : nullptr;
    }

    Replica* GetReplicaByID(const ReplicaID& id) {
        return GetFirstReplica(
            [&id](const Replica& replica) { return replica.id() == id; });
    }

    Replica* GetReplicaBySegmentName(const std::string& segment_name) {
        return GetFirstReplica([&segment_name](const Replica& replica) {
            const auto names = replica.get_segment_names();
            return std::ranges::any_of(names,
                                       [&segment_name](const auto& name_opt) {
                                           return name_opt == segment_name;
                                       });
        });
    }

    // Assign or detach the shared group lease under the key's exclusive route
    // lock (non-`const` enforces exclusive access at compile time). Passing
    // nullptr reverts a grouped object back to a fresh `inline_lease_` (e.g.
    // when simulating snapshot restore before RebuildGroupState runs).
    void SetGroupLease(std::shared_ptr<Lease> lease) noexcept {
        assert(IsGrouped());
        if (lease) {
            if (has_group_lease_) {
                group_lease_ = std::move(lease);
            } else {
                std::destroy_at(&inline_lease_);
                std::construct_at(&group_lease_, std::move(lease));
                has_group_lease_ = true;
            }
        } else if (has_group_lease_) {
            std::destroy_at(&group_lease_);
            std::construct_at(&inline_lease_);
            has_group_lease_ = false;
        }
    }

    // Raw identity of the shared group lease, or nullptr when ungrouped (or
    // before RebuildGroupState attaches one). Caller holds the key's route lock
    // (shared or exclusive).
    [[nodiscard]] const Lease* GroupLeaseRaw() const noexcept {
        return has_group_lease_ ? group_lease_.get() : nullptr;
    }

    // Owning handle to the shared group lease, or nullptr when ungrouped (or
    // before RebuildGroupState attaches one). Caller holds the key's route lock
    // (shared or exclusive); copying an unmutated std::shared_ptr is
    // thread-safe.
    [[nodiscard]] std::shared_ptr<const Lease> GroupLeaseShared()
        const noexcept {
        return has_group_lease_ ? group_lease_ : nullptr;
    }

    // Grant a read lease at now() + ttl on the authoritative lease. Caller
    // holds the key's route lock (shared or exclusive); Lease is lock-free
    // atomic. A zero ttl is a no-op on a live lease (PutEnd cannot expire a
    // live group).
    void GrantReadLease(std::chrono::milliseconds ttl) const {
        ActiveLease().GrantReadLease(ttl);
    }

    // Extend the read lease to a precomputed deadline while the caller holds
    // the key's route lock (shared or exclusive).
    void ExtendReadLeaseTo(
        std::chrono::system_clock::time_point deadline) const {
        ActiveLease().ExtendTo(deadline);
    }

    // Overwrite the authoritative lease deadline (may lower it). Used by tests
    // and benchmarks to force a precise expiry.
    void SetLeaseDeadline(
        std::chrono::system_clock::time_point deadline) const {
        ActiveLease().SetDeadline(deadline);
    }

    // Whether the authoritative lease is expired.
    bool IsLeaseExpired() const {
        return IsLeaseExpired(std::chrono::system_clock::now());
    }

    bool IsLeaseExpired(std::chrono::system_clock::time_point now) const {
        return ActiveLease().IsExpired(now);
    }

    // Lease deadline eviction ranks the object by. Precondition: caller holds
    // the key's route lock (shared or exclusive).
    std::chrono::system_clock::time_point EvictionDeadline() const {
        return ActiveLease().ExpiresAt();
    }

    SoftPinEvaluation EvaluateSoftPin(
        const std::chrono::system_clock::time_point& now) const {
        SpinLocker locker(&lock);
        if (soft_pin_timeout && now >= *soft_pin_timeout) {
            const auto removed_deadline = *soft_pin_timeout;
            soft_pin_timeout.reset();
            return {.active = false,
                    .metric_delta = -1,
                    .removed_deadline = removed_deadline,
                    .deadline_to_index = std::nullopt};
        }
        return {.active = soft_pin_timeout.has_value(),
                .metric_delta = 0,
                .removed_deadline = std::nullopt,
                .deadline_to_index = std::nullopt};
    }

    bool ExpireSoftPinIfDeadlineMatches(
        const std::chrono::system_clock::time_point& expected_deadline,
        const std::chrono::system_clock::time_point& now) const {
        SpinLocker locker(&lock);
        if (!soft_pin_timeout || *soft_pin_timeout != expected_deadline ||
            now < expected_deadline) {
            return false;
        }
        soft_pin_timeout.reset();
        return true;
    }

    // Saturates at the clock's maximum rather than overflowing when the TTL
    // reaches past it. The comparison is done in milliseconds because
    // converting a huge TTL up to the clock's finer period would overflow.
    static std::chrono::system_clock::time_point ComputeSoftPinDeadline(
        const std::chrono::system_clock::time_point& now,
        std::chrono::milliseconds ttl) {
        if (ttl <= std::chrono::milliseconds::zero()) {
            return now;
        }
        const auto max_time = std::chrono::system_clock::time_point::max();
        const auto epoch = std::chrono::system_clock::time_point{};
        if (now >= epoch) {
            const auto headroom = max_time - now;
            const auto remaining =
                std::chrono::duration_cast<std::chrono::milliseconds>(headroom);
            return ttl > remaining ? max_time : now + ttl;
        }
        // For pre-epoch `now`, `max_time - now` would overflow rep. Step
        // toward `epoch` by at most `max_span` first so every subtraction stays
        // within representable range.
        const auto max_span =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                max_time.time_since_epoch());
        if (ttl <= max_span) {
            return now + ttl;
        }
        const auto advanced = now + max_span;
        const auto past_span = ttl - max_span;
        if (advanced >= epoch) {
            const auto remaining =
                std::chrono::duration_cast<std::chrono::milliseconds>(max_time -
                                                                      advanced);
            return past_span > remaining ? max_time : advanced + past_span;
        }
        // `advanced` can remain below `epoch` only by < 1ms when `now` is
        // within 1ms of `time_point::min()`.
        if (past_span <= std::chrono::milliseconds(1)) {
            return advanced + past_span;
        }
        const auto crossed = advanced + std::chrono::milliseconds(1);
        const auto rest = past_span - std::chrono::milliseconds(1);
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(max_time -
                                                                  crossed);
        return rest > remaining ? max_time : crossed + rest;
    }

    std::optional<std::chrono::system_clock::time_point>
    GetCommittedSoftPinTimeout() const {
        SpinLocker locker(&lock);
        return soft_pin_timeout;
    }

    void BeginSoftPinAction(
        const ResolvedSoftPinRequest& request,
        std::unordered_set<ReplicaID> eligible_replica_ids) {
        pending_soft_pin_action = PendingSoftPinAction{
            request.action, request.ttl, std::move(eligible_replica_ids)};
    }

    bool PendingSoftPinOwnsReplica(ReplicaID replica_id) const {
        if (!pending_soft_pin_action) {
            return false;
        }
        return pending_soft_pin_action->eligible_replica_ids.contains(
            replica_id);
    }

    void ClearPendingSoftPinAction() { pending_soft_pin_action.reset(); }

    SoftPinEvaluation CommitPendingSoftPin(
        const std::chrono::system_clock::time_point& now) {
        if (!pending_soft_pin_action) {
            return EvaluateSoftPin(now);
        }

        const PendingSoftPinAction pending =
            std::move(*pending_soft_pin_action);
        pending_soft_pin_action.reset();

        return ApplySoftPin({pending.action, pending.ttl}, now);
    }

    // Caller holds the object's metadata write lock. Independent commands do
    // not consume or replace a pending write's soft-pin action.
    SoftPinEvaluation ApplySoftPin(
        const ResolvedSoftPinRequest& request,
        const std::chrono::system_clock::time_point& now) {
        SpinLocker locker(&lock);
        int metric_delta = 0;
        std::optional<std::chrono::system_clock::time_point> removed_deadline;
        std::optional<std::chrono::system_clock::time_point> deadline_to_index;
        if (soft_pin_timeout && now >= *soft_pin_timeout) {
            removed_deadline = *soft_pin_timeout;
            soft_pin_timeout.reset();
            --metric_delta;
        }

        switch (request.action) {
            case SoftPinAction::PRESERVE:
                break;
            case SoftPinAction::ENABLE:
                if (request.ttl == std::chrono::milliseconds::zero()) {
                    if (soft_pin_timeout) {
                        removed_deadline = *soft_pin_timeout;
                        soft_pin_timeout.reset();
                        --metric_delta;
                    }
                } else {
                    if (!soft_pin_timeout) {
                        ++metric_delta;
                    }
                    soft_pin_timeout = ComputeSoftPinDeadline(now, request.ttl);
                    deadline_to_index = soft_pin_timeout;
                    // Upserting the latest registration supersedes any
                    // expired or previously active deadline.
                    removed_deadline.reset();
                }
                break;
            case SoftPinAction::DISABLE:
                if (soft_pin_timeout) {
                    removed_deadline = *soft_pin_timeout;
                    soft_pin_timeout.reset();
                    --metric_delta;
                }
                break;
        }
        return {.active = soft_pin_timeout.has_value(),
                .metric_delta = metric_delta,
                .removed_deadline = removed_deadline,
                .deadline_to_index = deadline_to_index};
    }

    void ClearPendingSoftPinIfNoViableReplica() {
        if (!pending_soft_pin_action) {
            return;
        }
        const auto& eligible = pending_soft_pin_action->eligible_replica_ids;
        const bool has_viable_replica =
            HasReplica([&eligible](const Replica& replica) {
                const bool belongs_to_write = eligible.contains(replica.id());
                const bool valid_handle = !replica.has_invalid_mem_handle() &&
                                          !replica.has_invalid_nof_handle();
                return belongs_to_write && replica.is_processing() &&
                       valid_handle;
            });
        if (!has_viable_replica) {
            pending_soft_pin_action.reset();
        }
    }

    bool IsHardPinned() const { return hard_pinned; }

    bool IsGrouped() const noexcept { return !group_id.empty(); }

    // Check if the metadata is valid
    // Valid means it has at least one valid replica and size is greater
    // than 0
    bool IsValid() const {
        return GetPart(0).length() > 0 &&
               HasReplica([](const Replica& replica) {
                   return !replica.is_memory_replica() ||
                          !replica.has_invalid_mem_handle();
               });
    }

    std::vector<std::string> GetReplicaSegmentNames() const {
        std::vector<std::string> segment_names;
        for (const auto& replica : GetPart(0).replicas()) {
            const auto& segment_name_options = replica.get_segment_names();
            for (const auto& segment_name_opt : segment_name_options) {
                if (segment_name_opt.has_value()) {
                    segment_names.push_back(segment_name_opt.value());
                }
            }
        }
        return segment_names;
    }

   private:
    // Heap node for dynamic replication. Empty while the key has no replica
    // record and no recreate deadline that is still in the future.
    struct DynamicReplicaState {
        std::unordered_map<ReplicaID, DynamicReplicaRecord> replicas;
        std::chrono::steady_clock::time_point recreate_after{};
    };
    HeapOptional<DynamicReplicaState> dynamic_replica_state_;

    DynamicReplicaState& EnsureDynamicReplicaState() {
        if (!dynamic_replica_state_) {
            dynamic_replica_state_.emplace();
        }
        return *dynamic_replica_state_;
    }

    // Map must be empty. An expired or unset deadline frees the node. A
    // deadline still in the future stays; discard_buckets replaces the map
    // so buckets left by erase() are freed.
    void ReleaseDynamicReplicaStateIfIdle(
        std::chrono::steady_clock::time_point now, bool discard_buckets) {
        if (!dynamic_replica_state_ ||
            !dynamic_replica_state_->replicas.empty()) {
            return;
        }
        const auto deadline = dynamic_replica_state_->recreate_after;
        if (now < deadline) {
            if (!discard_buckets) {
                return;
            }
            dynamic_replica_state_.reset();
            dynamic_replica_state_.emplace();
            dynamic_replica_state_->recreate_after = deadline;
            return;
        }
        dynamic_replica_state_.reset();
    }

    [[nodiscard]] Lease& ActiveLease() const noexcept {
        if (!has_group_lease_) [[likely]] {
            return inline_lease_;
        }
        return *group_lease_;
    }

    // The first part sits in the object itself: every object has one today.
    boost::container::small_vector<ObjectPart, 1> parts_;
};

static_assert(std::is_trivially_destructible_v<Lease> &&
                  std::is_nothrow_default_constructible_v<Lease>,
              "Lease must be trivially destructible and nothrow default "
              "constructible for union lifetime and SetGroupLease noexcept "
              "safety");
static_assert(!std::is_move_constructible_v<ObjectMetadata> &&
                  !std::is_copy_constructible_v<ObjectMetadata>,
              "ObjectMetadata must stay non-movable so inline_lease_ has a "
              "stable address for the envelope's lifetime");

}  // namespace mooncake
