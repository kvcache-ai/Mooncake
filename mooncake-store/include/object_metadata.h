#pragma once

// ObjectMetadata: the per-object metadata envelope.
//
// Moved out of MasterService so the service and the per-object metadata
// module share one definition. The envelope owns the object's content
// (inlined as a single ObjectPart), the authoritative read lease, and rare
// cold metadata (group/affinity/session identifiers, shared-KV allocation ID,
// group lease handle, soft-pin deadline, checksum, pending write tags, and
// dynamic replication state) allocated lazily on demand in ColdMetadata.
// Its tenant and key are owned by the Namespace and route::KeySlot that hold
// it.
//
// Concurrency and lifetime invariants (guarded by the owner's KeySlot lock):
// - `cold_` is allocated or freed ONLY under the key's exclusive lock (or in
//   construction/destruction). `const` / shared-lock methods MUST NEVER free
//   `cold_` (`ReleaseColdIfIdle()` is non-`const` to enforce this at compile
//   time).
// - `soft_pin_deadline` inside `ColdMetadata` is lock-free atomic so readers
//   under a shared route lock can read or lazily expire it via CAS without
//   taking a spinlock. When `cold_ == nullptr`, readers return immediately.
// - `has_group_lease_` is mutated ONLY under the key's exclusive route lock
//   via `SetGroupLease()`: attaching populates `cold_->group_lease` before
//   setting the tag; detaching clears the tag before releasing `group_lease`.
//   `ActiveLease()` is lock-free under shared or exclusive lock.

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/heap_optional.h"
#include "lease.h"
#include "master_metric_manager.h"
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

    struct PendingSessionTag {
        std::string session_id;
        std::unordered_set<ReplicaID> eligible_replica_ids;
    };

    struct DynamicReplicaRecord {
        std::chrono::system_clock::time_point created_at;
        std::string source_segment;
        std::string target_segment;
        std::string target_domain;
        bool complete{false};
    };

    // Non-owning key view passed by ObjectRoute::PublishLocked so key-group
    // classification and RAII metric accounting stay in ObjectMetadata without
    // duplicating the key string.
    struct KeyView {
        std::string_view value;
    };

    // RAII-style metric management
    ~ObjectMetadata() {
        MasterMetricManager::instance().dec_key_count(1);
        MasterMetricManager::instance().dec_key_group(key_group, TotalLength());
        if (HasSoftPinRaw()) {
            MasterMetricManager::instance().dec_soft_pin_key_count(1);
        }
    }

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
          data_type(data_type_),
          kv_cache_kind(kv_cache_kind_),
          key_group(
              MasterMetricManager::instance().classify_key_group(key_.value)),
          hard_pinned(enable_hard_pin),
          primary_part_(value_length, std::move(reps)) {
        if (!group_id_.empty()) {
            EnsureCold().group_id =
                std::make_unique<std::string>(std::move(group_id_));
        }
        if (!residency_affinity_id_.empty()) {
            EnsureCold().residency_affinity_id = std::make_unique<std::string>(
                std::move(residency_affinity_id_));
        }
        if (committed_soft_pin_timeout) {
            EnsureCold().soft_pin_deadline.store(
                EncodeSoftPin(*committed_soft_pin_timeout),
                std::memory_order_relaxed);
            MasterMetricManager::instance().inc_soft_pin_key_count(1);
        }
        MasterMetricManager::instance().inc_key_count(1);
        MasterMetricManager::instance().inc_key_group(key_group, value_length);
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

    // --- Hot fields (keep ObjectMetadata <= 120 B) -------------------------

    // Updated by UpsertStart (Case B) to reflect the new writer.
    UUID client_id;
    // Updated by UpsertStart (Case B) to reset the discard timeout.
    std::chrono::system_clock::time_point put_start_time;

   private:
    // Inline authoritative lease for ungrouped objects (and for grouped objects
    // before PublishLocked / RebuildGroupState attaches a shared lease).
    // Grouped objects with an attached shared lease store it in ColdMetadata.
    mutable Lease inline_lease_;

   public:
    // Same-size upsert may reclassify a KV cache object.
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    // Meaningful for KVCACHE objects. UNSPECIFIED keeps legacy eviction.
    KVCacheKind kv_cache_kind{KVCacheKind::UNSPECIFIED};
    const uint8_t key_group;
    const bool hard_pinned{false};  // immutable, set at creation
    bool memory_cache_total_accounted{false};
    bool disk_cache_total_accounted{false};

   private:
    // Mutated only under the key's exclusive route lock via `SetGroupLease()`.
    // True implies `cold_ != nullptr && cold_->group_lease != nullptr`.
    bool has_group_lease_{false};

   public:
    // --- Cold metadata accessors -------------------------------------------

    [[nodiscard]] bool HasColdMetadata() const noexcept {
        return cold_ != nullptr;
    }

    // Immutable after construction. View remains valid while the key lock is
    // held.
    [[nodiscard]] std::string_view group_id() const noexcept {
        return (cold_ && cold_->group_id) ? std::string_view(*cold_->group_id)
                                          : std::string_view{};
    }

    [[nodiscard]] bool IsGrouped() const noexcept {
        return cold_ && cold_->group_id && !cold_->group_id->empty();
    }

    // Immutable after construction. View remains valid while the key lock is
    // held.
    [[nodiscard]] std::string_view residency_affinity_id() const noexcept {
        return (cold_ && cold_->residency_affinity_id)
                   ? std::string_view(*cold_->residency_affinity_id)
                   : std::string_view{};
    }

    // Committed attribution only; protected by the key's lock. Do not retain
    // the returned view across `SetSessionId()` or `CommitSessionTag()`.
    [[nodiscard]] std::string_view session_id() const noexcept {
        return (cold_ && cold_->session_id)
                   ? std::string_view(*cold_->session_id)
                   : std::string_view{};
    }

    void SetSessionId(std::string id) {
        if (id.empty()) {
            if (cold_ && cold_->session_id) {
                cold_->session_id.reset();
                ReleaseColdIfIdle();
            }
            return;
        }
        auto& cold = EnsureCold();
        if (cold.session_id) {
            *cold.session_id = std::move(id);
        } else {
            cold.session_id = std::make_unique<std::string>(std::move(id));
        }
    }

    // Fence completion/revocation even after the shared replica is removed.
    [[nodiscard]] uint64_t shared_kv_allocation_id() const noexcept {
        return cold_ ? cold_->shared_kv_allocation_id : 0;
    }

    void SetSharedKvAllocationId(uint64_t id) {
        if (id == 0) {
            if (cold_ && cold_->shared_kv_allocation_id != 0) {
                cold_->shared_kv_allocation_id = 0;
                ReleaseColdIfIdle();
            }
            return;
        }
        EnsureCold().shared_kv_allocation_id = id;
    }

    [[nodiscard]] std::optional<uint64_t> object_checksum() const noexcept {
        return cold_ ? cold_->object_checksum : std::nullopt;
    }

    void SetObjectChecksum(std::optional<uint64_t> checksum) {
        if (!checksum.has_value()) {
            if (cold_ && cold_->object_checksum.has_value()) {
                cold_->object_checksum.reset();
                ReleaseColdIfIdle();
            }
            return;
        }
        EnsureCold().object_checksum = checksum;
    }

    void BeginSessionTag(std::string id,
                         const std::unordered_set<ReplicaID>& replicas) {
        if (cold_) {
            cold_->pending_session_tag.reset();
        }
        if (id.empty()) {
            ReleaseColdIfIdle();
            return;
        }
        EnsureCold().pending_session_tag =
            PendingSessionTag{std::move(id), replicas};
    }

    void ClearPendingSessionTag() noexcept {
        if (cold_ && cold_->pending_session_tag) {
            cold_->pending_session_tag.reset();
            ReleaseColdIfIdle();
        }
    }

    void CommitSessionTag(ReplicaID replica_id) {
        if (!cold_ || !cold_->pending_session_tag ||
            !cold_->pending_session_tag->eligible_replica_ids.contains(
                replica_id)) {
            return;
        }
        auto committed = std::move(cold_->pending_session_tag->session_id);
        cold_->pending_session_tag.reset();
        if (committed.empty()) {
            cold_->session_id.reset();
        } else if (cold_->session_id) {
            *cold_->session_id = std::move(committed);
        } else {
            cold_->session_id =
                std::make_unique<std::string>(std::move(committed));
        }
        ReleaseColdIfIdle();
    }

    void ClearSessionTagIfNoViableReplica() {
        if (!cold_ || !cold_->pending_session_tag) {
            return;
        }
        if (!HasReplica([this](const Replica& replica) {
                return cold_->pending_session_tag->eligible_replica_ids
                           .contains(replica.id()) &&
                       replica.is_processing() &&
                       !replica.has_invalid_mem_handle() &&
                       !replica.has_invalid_nof_handle() &&
                       !replica.has_invalid_local_disk_handle();
            })) {
            cold_->pending_session_tag.reset();
            ReleaseColdIfIdle();
        }
    }

    // Invalidated by a later Mark, Forget, Set, or Reclaim on this object:
    // those calls may free the state. Use it only under the object lock,
    // before the next mutation.
    const std::unordered_map<ReplicaID, DynamicReplicaRecord>& DynamicReplicas()
        const {
        static const std::unordered_map<ReplicaID, DynamicReplicaRecord> kEmpty;
        return (cold_ && cold_->dynamic_replica_state)
                   ? cold_->dynamic_replica_state->replicas
                   : kEmpty;
    }

    // True while a replica record or a still-active recreate deadline is
    // stored on the heap.
    bool HasDynamicReplicaState() const noexcept {
        return cold_ && static_cast<bool>(cold_->dynamic_replica_state);
    }

    void MarkDynamicReplica(ReplicaID replica_id, DynamicReplicaRecord record) {
        EnsureDynamicReplicaState().replicas[replica_id] = std::move(record);
    }

    void MarkDynamicReplicasComplete(
        const std::vector<ReplicaID>& replica_ids) {
        if (!cold_ || !cold_->dynamic_replica_state) {
            return;
        }
        auto& replicas = cold_->dynamic_replica_state->replicas;
        for (const auto& replica_id : replica_ids) {
            auto it = replicas.find(replica_id);
            if (it != replicas.end()) {
                it->second.complete = true;
            }
        }
    }

    size_t ForgetDynamicReplicas(const std::vector<ReplicaID>& replica_ids) {
        if (!cold_ || !cold_->dynamic_replica_state) {
            return 0;
        }
        auto& replicas = cold_->dynamic_replica_state->replicas;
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

    size_t DynamicReplicaCount() const noexcept {
        return (cold_ && cold_->dynamic_replica_state)
                   ? cold_->dynamic_replica_state->replicas.size()
                   : 0;
    }

    bool DynamicReplicationRecreateBlocked(
        std::chrono::steady_clock::time_point now) const noexcept {
        const auto recreate_after =
            (cold_ && cold_->dynamic_replica_state)
                ? cold_->dynamic_replica_state->recreate_after
                : std::chrono::steady_clock::time_point{};
        return now < recreate_after;
    }

    void SetDynamicReplicationRecreateAfter(
        std::chrono::steady_clock::time_point deadline) {
        if (!cold_ || !cold_->dynamic_replica_state) {
            if (deadline == std::chrono::steady_clock::time_point{}) {
                return;
            }
            EnsureCold().dynamic_replica_state.emplace();
        }
        auto& recreate_after = cold_->dynamic_replica_state->recreate_after;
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
    const ObjectPart& GetPart(size_t index) const {
        if (index != 0) {
            throw std::out_of_range("ObjectMetadata holds a single part");
        }
        return primary_part_;
    }

    ObjectPart& MutablePart(size_t index) {
        if (index != 0) {
            throw std::out_of_range("ObjectMetadata holds a single part");
        }
        return primary_part_;
    }

    size_t TotalLength() const noexcept { return primary_part_.length(); }

    // Temporary: these operate on part 0. The multi-part work replaces them
    // with `parts()` and a flattened `replicas()` view, so each call site says
    // which it means.
    void AddReplicas(std::vector<Replica>&& replicas) {
        primary_part_.AddReplicas(std::move(replicas));
    }

    std::vector<Replica> PopReplicas(
        const std::function<bool(const Replica&)>& pred_fn) {
        return primary_part_.PopReplicas(pred_fn);
    }

    std::vector<Replica> PopReplicas() { return primary_part_.PopReplicas(); }

    size_t EraseReplicas(const std::function<bool(const Replica&)>& pred_fn) {
        return primary_part_.PopReplicas(pred_fn).size();
    }

    // visit_fn may modify the replica but must not add or pop replicas.
    size_t VisitReplicas(const std::function<bool(const Replica&)>& pred_fn,
                         const std::function<void(Replica&)>& visit_fn) {
        size_t num_visited = 0;

        for (auto& replica : primary_part_.replicas()) {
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

        for (const auto& replica : primary_part_.replicas()) {
            if (pred_fn(replica)) {
                visit_fn(replica);
                num_visited++;
            }
        }

        return num_visited;
    }

    template <typename Pred>
    bool HasReplica(Pred&& pred_fn) const {
        return std::ranges::any_of(primary_part_.replicas(),
                                   std::forward<Pred>(pred_fn));
    }

    bool AllReplicas(const std::function<bool(const Replica&)>& pred_fn) const {
        return std::ranges::all_of(primary_part_.replicas(), pred_fn);
    }

    size_t CountReplicas(
        const std::function<bool(const Replica&)>& pred_fn) const {
        return static_cast<size_t>(
            std::ranges::count_if(primary_part_.replicas(), pred_fn));
    }

    size_t CountReplicas() const { return primary_part_.replicas().size(); }

    std::span<const Replica> GetAllReplicas() const {
        return primary_part_.replicas();
    }

    Replica* GetFirstReplica(
        const std::function<bool(const Replica&)>& pred_fn) {
        auto replicas = primary_part_.replicas();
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
    // nullptr reverts a grouped object back to `inline_lease_` (e.g. when
    // simulating snapshot restore before RebuildGroupState runs).
    void SetGroupLease(std::shared_ptr<Lease> lease) {
        assert(IsGrouped());
        if (lease) {
            EnsureCold().group_lease = std::move(lease);
            has_group_lease_ = true;
        } else if (has_group_lease_) {
            // Reset inline_lease_ to match prior placement-new semantics and
            // clear the tag before releasing group_lease so the invariant
            // `has_group_lease_ => cold_ && cold_->group_lease` holds.
            inline_lease_.SetDeadline(std::chrono::system_clock::time_point{});
            has_group_lease_ = false;
            if (cold_) {
                cold_->group_lease.reset();
                ReleaseColdIfIdle();
            }
        }
    }

    // Raw identity of the shared group lease, or nullptr when ungrouped (or
    // before RebuildGroupState attaches one). Caller holds the key's route lock
    // (shared or exclusive).
    [[nodiscard]] const Lease* GroupLeaseRaw() const noexcept {
        return has_group_lease_ ? cold_->group_lease.get() : nullptr;
    }

    // Owning handle to the shared group lease, or nullptr when ungrouped (or
    // before RebuildGroupState attaches one). Caller holds the key's route lock
    // (shared or exclusive); copying an unmutated std::shared_ptr is
    // thread-safe.
    [[nodiscard]] std::shared_ptr<const Lease> GroupLeaseShared()
        const noexcept {
        return has_group_lease_ ? cold_->group_lease : nullptr;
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

    // Safe under a shared route lock: never allocates or frees `cold_`.
    SoftPinEvaluation EvaluateSoftPin(
        const std::chrono::system_clock::time_point& now) const noexcept {
        if (!cold_) {
            return {.active = false,
                    .metric_delta = 0,
                    .removed_deadline = std::nullopt,
                    .deadline_to_index = std::nullopt};
        }
        const int64_t now_raw = EncodeSoftPin(now);
        int64_t raw = cold_->soft_pin_deadline.load(std::memory_order_relaxed);
        while (raw != kNoSoftPin && now_raw >= raw) {
            if (cold_->soft_pin_deadline.compare_exchange_weak(
                    raw, kNoSoftPin, std::memory_order_relaxed)) {
                return {.active = false,
                        .metric_delta = -1,
                        .removed_deadline = DecodeSoftPin(raw),
                        .deadline_to_index = std::nullopt};
            }
        }
        return {.active = raw != kNoSoftPin,
                .metric_delta = 0,
                .removed_deadline = std::nullopt,
                .deadline_to_index = std::nullopt};
    }

    // Safe under a shared route lock: never allocates or frees `cold_`.
    bool ExpireSoftPinIfDeadlineMatches(
        const std::chrono::system_clock::time_point& expected_deadline,
        const std::chrono::system_clock::time_point& now) const noexcept {
        if (!cold_ || now < expected_deadline) {
            return false;
        }
        int64_t expected = EncodeSoftPin(expected_deadline);
        return cold_->soft_pin_deadline.compare_exchange_strong(
            expected, kNoSoftPin, std::memory_order_relaxed);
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
    GetCommittedSoftPinTimeout() const noexcept {
        if (!cold_) {
            return std::nullopt;
        }
        const int64_t raw =
            cold_->soft_pin_deadline.load(std::memory_order_relaxed);
        if (raw == kNoSoftPin) {
            return std::nullopt;
        }
        return DecodeSoftPin(raw);
    }

    // Overwrites the committed soft-pin deadline directly without touching
    // metrics (mirrors prior direct writes in test fixtures/DSL). Caller holds
    // the key's exclusive lock.
    void SetSoftPinTimeoutForTest(
        std::optional<std::chrono::system_clock::time_point> deadline) {
        if (!deadline) {
            if (cold_) {
                cold_->soft_pin_deadline.store(kNoSoftPin,
                                               std::memory_order_relaxed);
                ReleaseColdIfIdle();
            }
            return;
        }
        EnsureCold().soft_pin_deadline.store(EncodeSoftPin(*deadline),
                                             std::memory_order_relaxed);
    }

    [[nodiscard]] bool HasPendingSoftPinAction() const noexcept {
        return cold_ && static_cast<bool>(cold_->pending_soft_pin_action);
    }

    void BeginSoftPinAction(
        const ResolvedSoftPinRequest& request,
        std::unordered_set<ReplicaID> eligible_replica_ids) {
        if (!HasSoftPinRaw() &&
            (request.action != SoftPinAction::ENABLE ||
             request.ttl == std::chrono::milliseconds::zero())) {
            ClearPendingSoftPinAction();
            return;
        }
        EnsureCold().pending_soft_pin_action = PendingSoftPinAction{
            request.action, request.ttl, std::move(eligible_replica_ids)};
    }

    bool PendingSoftPinOwnsReplica(ReplicaID replica_id) const {
        if (!cold_ || !cold_->pending_soft_pin_action) {
            return false;
        }
        return cold_->pending_soft_pin_action->eligible_replica_ids.contains(
            replica_id);
    }

    void ClearPendingSoftPinAction() noexcept {
        if (cold_ && cold_->pending_soft_pin_action) {
            cold_->pending_soft_pin_action.reset();
            ReleaseColdIfIdle();
        }
    }

    SoftPinEvaluation CommitPendingSoftPin(
        const std::chrono::system_clock::time_point& now) {
        if (!cold_ || !cold_->pending_soft_pin_action) {
            const auto result = EvaluateSoftPin(now);
            ReleaseColdIfIdle();
            return result;
        }

        const PendingSoftPinAction pending =
            std::move(*cold_->pending_soft_pin_action);
        cold_->pending_soft_pin_action.reset();

        return ApplySoftPin({pending.action, pending.ttl}, now);
    }

    // Caller holds the object's metadata write lock. Independent commands do
    // not consume or replace a pending write's soft-pin action.
    SoftPinEvaluation ApplySoftPin(
        const ResolvedSoftPinRequest& request,
        const std::chrono::system_clock::time_point& now) {
        if (!cold_ && (request.action != SoftPinAction::ENABLE ||
                       request.ttl == std::chrono::milliseconds::zero())) {
            return {.active = false,
                    .metric_delta = 0,
                    .removed_deadline = std::nullopt,
                    .deadline_to_index = std::nullopt};
        }

        auto& cold = EnsureCold();
        int64_t raw = cold.soft_pin_deadline.load(std::memory_order_relaxed);
        int metric_delta = 0;
        std::optional<std::chrono::system_clock::time_point> removed_deadline;
        std::optional<std::chrono::system_clock::time_point> deadline_to_index;
        const int64_t now_raw = EncodeSoftPin(now);
        if (raw != kNoSoftPin && now_raw >= raw) {
            removed_deadline = DecodeSoftPin(raw);
            raw = kNoSoftPin;
            --metric_delta;
        }

        switch (request.action) {
            case SoftPinAction::PRESERVE:
                break;
            case SoftPinAction::ENABLE:
                if (request.ttl == std::chrono::milliseconds::zero()) {
                    if (raw != kNoSoftPin) {
                        removed_deadline = DecodeSoftPin(raw);
                        raw = kNoSoftPin;
                        --metric_delta;
                    }
                } else {
                    if (raw == kNoSoftPin) {
                        ++metric_delta;
                    }
                    const auto deadline =
                        ComputeSoftPinDeadline(now, request.ttl);
                    raw = EncodeSoftPin(deadline);
                    deadline_to_index = deadline;
                    // Upserting the latest registration supersedes any
                    // expired or previously active deadline.
                    removed_deadline.reset();
                }
                break;
            case SoftPinAction::DISABLE:
                if (raw != kNoSoftPin) {
                    removed_deadline = DecodeSoftPin(raw);
                    raw = kNoSoftPin;
                    --metric_delta;
                }
                break;
        }
        cold.soft_pin_deadline.store(raw, std::memory_order_relaxed);
        ReleaseColdIfIdle();
        return {.active = raw != kNoSoftPin,
                .metric_delta = metric_delta,
                .removed_deadline = removed_deadline,
                .deadline_to_index = deadline_to_index};
    }

    void ClearPendingSoftPinIfNoViableReplica() {
        if (!cold_ || !cold_->pending_soft_pin_action) {
            return;
        }
        const auto& eligible =
            cold_->pending_soft_pin_action->eligible_replica_ids;
        const bool has_viable_replica =
            HasReplica([&eligible](const Replica& replica) {
                const bool belongs_to_write = eligible.contains(replica.id());
                const bool valid_handle =
                    !replica.has_invalid_mem_handle() &&
                    !replica.has_invalid_nof_handle() &&
                    !replica.has_invalid_local_disk_handle();
                return belongs_to_write && replica.is_processing() &&
                       valid_handle;
            });
        if (!has_viable_replica) {
            cold_->pending_soft_pin_action.reset();
            ReleaseColdIfIdle();
        }
    }

    bool IsHardPinned() const noexcept { return hard_pinned; }

    // Check if the metadata is valid
    // Valid means it has at least one valid replica and size is greater
    // than 0
    bool IsValid() const {
        return primary_part_.length() > 0 &&
               HasReplica([](const Replica& replica) {
                   return !replica.is_memory_replica() ||
                          !replica.has_invalid_mem_handle();
               });
    }

    std::vector<std::string> GetReplicaSegmentNames() const {
        std::vector<std::string> segment_names;
        for (const auto& replica : primary_part_.replicas()) {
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
    static constexpr int64_t kNoSoftPin = std::numeric_limits<int64_t>::min();

    static int64_t EncodeSoftPin(
        std::chrono::system_clock::time_point tp) noexcept {
        const int64_t raw = static_cast<int64_t>(tp.time_since_epoch().count());
        return raw == kNoSoftPin ? kNoSoftPin + 1 : raw;
    }

    static std::chrono::system_clock::time_point DecodeSoftPin(
        int64_t raw) noexcept {
        return std::chrono::system_clock::time_point(
            std::chrono::system_clock::duration(raw));
    }

    // Heap node for dynamic replication. Empty while the key has no replica
    // record and no recreate deadline that is still in the future.
    struct DynamicReplicaState {
        std::unordered_map<ReplicaID, DynamicReplicaRecord> replicas;
        std::chrono::steady_clock::time_point recreate_after{};
    };

    // Cold per-object metadata allocated lazily only when at least one cold
    // feature is used. Strings are heap-indirected so a single-feature cold key
    // (checksum, soft-pin, shared-KV, or one short ID) stays in the 96 B bin
    // instead of paying 192 B for three inline std::strings.
    struct ColdMetadata {
        std::unique_ptr<std::string> group_id;
        std::unique_ptr<std::string> residency_affinity_id;
        std::unique_ptr<std::string> session_id;
        uint64_t shared_kv_allocation_id{0};
        std::shared_ptr<Lease> group_lease;
        mutable std::atomic<int64_t> soft_pin_deadline{kNoSoftPin};
        std::optional<uint64_t> object_checksum;
        HeapOptional<PendingSessionTag> pending_session_tag;
        HeapOptional<PendingSoftPinAction> pending_soft_pin_action;
        HeapOptional<DynamicReplicaState> dynamic_replica_state;
    };
    static_assert(sizeof(ColdMetadata) <= 96,
                  "ColdMetadata grew past 96 B jemalloc bin");
    static_assert(std::is_same_v<std::chrono::system_clock::rep, int64_t> ||
                      sizeof(std::chrono::system_clock::rep) <= sizeof(int64_t),
                  "system_clock::rep must fit losslessly in int64_t");

    std::unique_ptr<ColdMetadata> cold_;
    // The single part lives inline; eliminates the 24 B small_vector header.
    ObjectPart primary_part_;

    ColdMetadata& EnsureCold() {
        if (!cold_) {
            cold_ = std::make_unique<ColdMetadata>();
        }
        return *cold_;
    }

    // Frees `cold_` once all cold fields are empty. Non-`const` so shared-lock
    // (`const`) methods cannot call it and cause concurrent-reader UAF.
    void ReleaseColdIfIdle() noexcept {
        if (!cold_) {
            return;
        }
        if (has_group_lease_ || cold_->group_id ||
            cold_->residency_affinity_id || cold_->session_id ||
            cold_->shared_kv_allocation_id != 0 || cold_->group_lease ||
            cold_->soft_pin_deadline.load(std::memory_order_relaxed) !=
                kNoSoftPin ||
            cold_->object_checksum.has_value() || cold_->pending_session_tag ||
            cold_->pending_soft_pin_action || cold_->dynamic_replica_state) {
            return;
        }
        cold_.reset();
    }

    bool HasSoftPinRaw() const noexcept {
        return cold_ && cold_->soft_pin_deadline.load(
                            std::memory_order_relaxed) != kNoSoftPin;
    }

    DynamicReplicaState& EnsureDynamicReplicaState() {
        auto& cold = EnsureCold();
        if (!cold.dynamic_replica_state) {
            cold.dynamic_replica_state.emplace();
        }
        return *cold.dynamic_replica_state;
    }

    // Map must be empty. An expired or unset deadline frees the node. A
    // deadline still in the future stays; discard_buckets replaces the map
    // so buckets left by erase() are freed.
    void ReleaseDynamicReplicaStateIfIdle(
        std::chrono::steady_clock::time_point now, bool discard_buckets) {
        if (!cold_ || !cold_->dynamic_replica_state ||
            !cold_->dynamic_replica_state->replicas.empty()) {
            return;
        }
        const auto deadline = cold_->dynamic_replica_state->recreate_after;
        if (now < deadline) {
            if (!discard_buckets) {
                return;
            }
            cold_->dynamic_replica_state.reset();
            cold_->dynamic_replica_state.emplace();
            cold_->dynamic_replica_state->recreate_after = deadline;
            return;
        }
        cold_->dynamic_replica_state.reset();
        ReleaseColdIfIdle();
    }

    [[nodiscard]] Lease& ActiveLease() const noexcept {
        if (!has_group_lease_) [[likely]] {
            return inline_lease_;
        }
        return *cold_->group_lease;
    }
};

static_assert(sizeof(ObjectMetadata) <= 120,
              "ObjectMetadata grew past 120 B; keep cold state in "
              "ColdMetadata");
static_assert(!std::is_move_constructible_v<ObjectMetadata> &&
                  !std::is_copy_constructible_v<ObjectMetadata>,
              "ObjectMetadata must stay non-movable so inline_lease_ has a "
              "stable address for the envelope's lifetime");

}  // namespace mooncake
