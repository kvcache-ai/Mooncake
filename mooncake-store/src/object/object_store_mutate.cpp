#include "object/object_access.h"

#include "master_metric_manager.h"
#include "eviction/local_disk_unit_policy.h"
#include "local_ssd/manager.h"
#include <deque>
#include <limits>

namespace mooncake {

namespace {
// Shard allocations are identified by (shard, offset). Immutable buckets
// also check their physical file and extent before removing a reference.
struct DfsExtent {
    int shard;
    uint64_t offset;
    const DistributedFSDescriptor* exact = nullptr;
    bool operator()(const Replica& r) const {
        if (!r.is_dfs_replica()) return false;
        const auto& d = r.get_dfs_descriptor();
        return d.shard_idx == shard && d.offset == offset &&
               (!exact || (d.object_size == exact->object_size &&
                           d.aligned_size == exact->aligned_size &&
                           d.file_path == exact->file_path));
    }
};
template <class Hold>
DfsEvictionDecision CheckDfs(const StorageEvictionHost::Hooks& hooks,
                             const metadata::Namespace& ns, const Hold& guard,
                             const DfsExtent& extent,
                             StorageEvictionHost::Time now, bool fallback) {
    const auto& metadata = guard.metadata();
    if (!metadata.HasReplica(extent)) return DfsEvictionDecision::kAccept;
    if (guard.state().is_processing || metadata.IsHardPinned() ||
        !metadata.IsLeaseExpired(now) ||
        metadata.HasReplica(
            [&](const Replica& r) { return extent(r) && r.is_processing(); }))
        return DfsEvictionDecision::kReject;
    return hooks.decide_dfs(ns.View(guard), now, fallback);
}
}  // namespace

DfsEvictionDecision StorageEvictionHost::ReclaimShard(std::string_view key,
                                                      int shard,
                                                      uint64_t offset, Time now,
                                                      bool fallback) const {
    auto* ns = table_->Lookup(TenantId::Default());
    if (!ns) return DfsEvictionDecision::kAccept;
    auto guard = ns->objects.Write(key);
    if (!guard) return DfsEvictionDecision::kAccept;
    const DfsExtent extent{shard, offset};
    const auto verdict = CheckDfs(hooks_, *ns, *guard, extent, now, fallback);
    if (verdict == DfsEvictionDecision::kAccept &&
        guard->metadata().EraseReplicas(extent) && !guard->metadata().IsValid())
        hooks_.tear_down(*ns, *guard);
    return verdict;
}

DfsEvictionDecision StorageEvictionHost::CheckBucketMember(
    std::string_view key, const DistributedFSDescriptor& allocation, Time now,
    bool fallback) const {
    const auto* ns = table_->Lookup(TenantId::Default());
    if (!ns) return DfsEvictionDecision::kAccept;
    auto guard = ns->objects.Read(key);
    if (!guard) return DfsEvictionDecision::kAccept;
    return CheckDfs(hooks_, *ns, *guard,
                    {allocation.shard_idx, allocation.offset, &allocation}, now,
                    fallback);
}

StorageEvictionHost::Time StorageEvictionHost::DetachBucketMember(
    std::string_view key, const DistributedFSDescriptor& allocation) const {
    auto* ns = table_->Lookup(TenantId::Default());
    if (!ns) return {};
    auto guard = ns->objects.Write(key);
    if (!guard) return {};
    auto& metadata = guard->metadata();
    const auto deadline = metadata.EvictionDeadline();
    if (!metadata.EraseReplicas(
            DfsExtent{allocation.shard_idx, allocation.offset, &allocation}))
        return {};
    if (!metadata.IsValid()) hooks_.tear_down(*ns, *guard);
    return deadline;
}

eviction::Evictor StorageEvictionHost::MakeKvcsEvictor(
    eviction::Reclaimer& reclaimer, eviction::EvictionObserver& metrics) const {
    assert(HasKvcsPolicy());
    return eviction::Evictor(*table_, *hooks_.policy, reclaimer, {&metrics});
}

void ObjectStore::InitializeEviction(
    const eviction::EvictionPolicy& policy, eviction::Reclaimer& immediate,
    eviction::Reclaimer* journaled, eviction::OffloadQueue* queue,
    eviction::OffloadingReclaimer::Options options,
    std::vector<eviction::EvictionObserver*> observers, uint32_t workers) {
    assert(!eviction_);
    auto* reclaim = journaled ? journaled : &immediate;
    if (!journaled && queue)
        reclaim = &offloading_.emplace(immediate, *queue, options);
    eviction_.emplace(namespaces_, policy, *reclaim, std::move(observers),
                      workers);
}

eviction::Report ObjectStore::BatchEvict(const EvictBudget& budget) {
    std::optional<eviction::OffloadingReclaimer::RunScope> scope;
    if (offloading_)
        scope.emplace(*offloading_, budget.pressure, budget.queue_offloads);
    return eviction_->Run(eviction::Scope::All(), budget.goal);
}

eviction::Report ObjectStore::BatchEvict(const TenantId& tenant,
                                         const eviction::ByteGoal& budget) {
    return eviction_->Run(tenant, budget);
}

void ObjectStore::SoftPinDeadlineIndex::MaybeCompactLocked() {
    const size_t live_count = registrations_.size();
    const size_t ratio_limit =
        live_count > std::numeric_limits<size_t>::max() / kCompactionRatio
            ? std::numeric_limits<size_t>::max()
            : live_count * kCompactionRatio;
    const size_t threshold = std::max(kMinCompactionThreshold, ratio_limit);
    if (heap_.size() <= threshold) {
        return;
    }

    decltype(heap_) rebuilt;
    for (const auto& [scoped_key, registration] : registrations_) {
        rebuilt.push(Entry{registration.deadline, scoped_key});
    }
    heap_.swap(rebuilt);
}

void ObjectStore::SoftPinDeadlineIndex::Upsert(std::string scoped_key,
                                               const TimePoint& deadline,
                                               route::Generation generation) {
    std::lock_guard lock(mutex_);
    const auto it = registrations_.find(scoped_key);
    if (it != registrations_.end() && it->second.deadline == deadline) {
        it->second.generation = generation;
        return;
    }

    auto [registration_it, inserted] = registrations_.insert_or_assign(
        scoped_key, Registration{deadline, generation});
    (void)inserted;
    heap_.push(Entry{deadline, registration_it->first});
    MaybeCompactLocked();
}

void ObjectStore::SoftPinDeadlineIndex::Remove(const std::string& scoped_key) {
    std::lock_guard lock(mutex_);
    if (registrations_.erase(scoped_key) > 0) {
        MaybeCompactLocked();
    }
}

void ObjectStore::SoftPinDeadlineIndex::RemoveIfMatches(
    const std::string& scoped_key, const TimePoint& deadline) {
    std::lock_guard lock(mutex_);
    const auto it = registrations_.find(scoped_key);
    if (it != registrations_.end() && it->second.deadline == deadline) {
        registrations_.erase(it);
        MaybeCompactLocked();
    }
}

std::vector<ObjectStore::SoftPinDeadlineIndex::Due>
ObjectStore::SoftPinDeadlineIndex::PopExpired(const TimePoint& now) {
    std::vector<Due> expired;
    std::lock_guard lock(mutex_);
    while (!heap_.empty() && heap_.top().deadline <= now) {
        Entry entry = heap_.top();
        heap_.pop();

        const auto it = registrations_.find(entry.scoped_key);
        if (it == registrations_.end() ||
            it->second.deadline != entry.deadline) {
            continue;
        }
        expired.push_back({std::move(entry), it->second.generation});
        registrations_.erase(it);
    }
    MaybeCompactLocked();
    return expired;
}

void ObjectStore::ApplySoftPinMetricDelta(int metric_delta) {
    if (metric_delta > 0) {
        MasterMetricManager::instance().inc_soft_pin_key_count(metric_delta);
    } else if (metric_delta < 0) {
        MasterMetricManager::instance().dec_soft_pin_key_count(-metric_delta);
    }
}

void ObjectStore::ApplySoftPinEvaluation(
    const metadata::ObjectView& object,
    const ObjectMetadata::SoftPinEvaluation& result,
    route::Generation generation) const {
    if (!result.deadline_to_index && !result.removed_deadline) {
        ApplySoftPinMetricDelta(result.metric_delta);
        return;
    }

    const auto scoped_key = object.tenant_id().MakeScopedKey(object.key());
    if (result.deadline_to_index) {
        soft_pin_deadline_index_.Upsert(scoped_key, *result.deadline_to_index,
                                        generation);
    } else if (result.removed_deadline) {
        soft_pin_deadline_index_.RemoveIfMatches(scoped_key,
                                                 *result.removed_deadline);
    }
    ApplySoftPinMetricDelta(result.metric_delta);
}

bool ObjectStore::IsSoftPinActive(
    const metadata::ObjectView& object,
    const std::chrono::system_clock::time_point& now) const {
    const auto evaluation = object.metadata().EvaluateSoftPin(now);
    ApplySoftPinEvaluation(object, evaluation);
    return evaluation.active;
}

void ObjectStore::CleanupExpiredSoftPins(
    const std::chrono::system_clock::time_point& now) {
    auto expired_entries = soft_pin_deadline_index_.PopExpired(now);

    // Each deadline is resolved on its own, under the key the scoped key
    // names: the key may have been republished since, and only the deadline
    // the index still holds may expire a soft pin.
    int expired_count = 0;
    for (const auto& [entry, generation] : expired_entries) {
        auto [tenant_id, key] = TenantId::ParseScopedKey(entry.scoped_key);
        const auto* ns = namespaces_.Lookup(tenant_id);
        if (!ns) continue;
        auto guard =
            ns->objects.Read(route::ObjectRef{std::move(key), generation});
        if (guard && guard->metadata().ExpireSoftPinIfDeadlineMatches(
                         entry.deadline, now)) {
            ++expired_count;
        }
    }
    if (expired_count > 0) {
        MasterMetricManager::instance().dec_soft_pin_key_count(expired_count);
    }
}

ObjectStore::DiscardedReplicas::DiscardedReplicas(
    std::vector<Replica>&& replicas, Clock::time_point deadline)
    : replicas_(std::move(replicas)), ttl_(deadline), mem_size_(0) {
    for (const auto& replica : replicas_) {
        if (replica.is_memory_replica())
            mem_size_ += replica.get_memory_buffer_size();
    }
    MasterMetricManager::instance().inc_put_start_discard_cnt(1, mem_size_);
}

ObjectStore::DiscardedReplicas::~DiscardedReplicas() {
    MasterMetricManager::instance().inc_put_start_release_cnt(1, mem_size_);
}

void ObjectStore::Defer(std::vector<Replica> replicas,
                        Clock::time_point deadline) {
    std::lock_guard lock(discarded_replicas_mutex_);
    discarded_replicas_.emplace_back(std::move(replicas), deadline);
}

void ObjectStore::Defer(DeferredBatch replicas) {
    std::lock_guard lock(discarded_replicas_mutex_);
    discarded_replicas_.splice(discarded_replicas_.end(), replicas);
}

bool ObjectStore::AbortPiecesAndCheckPending(
    const ClientSessionSharedPtr& session) {
    const auto pending = [&](const Replica& r) {
        return r.is_processing() && r.isAffiliatedWith(session);
    };
    for (const auto& tenant : ActiveTenants()) {
        const auto* ns = namespaces_.Lookup(tenant);
        std::vector<route::ObjectRef> rounds;
        for (auto object : ns->objects.ReadCursor()) {
            if (!object.metadata().HasReplica(pending)) continue;
            if (!object.state().piece_write()) return true;
            rounds.push_back(object.ref());
        }
        for (const auto& ref : rounds) {
            Write write(*this, tenant, ref);
            if (!write.IsPublished()) continue;
            const auto& metadata = write.View().metadata();
            if (write.HasPieceWrite()) {
                if (metadata.HasReplica(pending))
                    write.AbortPiece(ErrorCode::INVALID_VERSION, Clock::now());
            } else if (metadata.HasReplica([&](const Replica& r) {
                           return (r.is_processing() || r.is_completed()) &&
                                  r.isAffiliatedWith(session);
                       })) {
                // The write completed since the scan. Sweep it on retry.
                return true;
            }
        }
    }
    return false;
}

uint64_t ObjectStore::Reap(Clock::time_point now) {
    aborted_piece_writes_.Prune(now);
    DeferredBatch due;
    uint64_t released = 0;
    {
        std::lock_guard lock(discarded_replicas_mutex_);
        auto it = discarded_replicas_.begin();
        while (it != discarded_replicas_.end()) {
            auto item = it++;
            if (!item->isExpired(now)) continue;
            if (item->memSize() > 0) ++released;
            due.splice(due.end(), discarded_replicas_, item);
        }
    }
    // Destroy the detached physical owners after dropping the queue mutex.
    return released;
}

tl::expected<void, ErrorCode> ObjectStore::CheckRemovable(
    const ObjectMetadata& metadata, const route::ObjectState& state, bool force,
    std::chrono::system_clock::time_point now) {
    if (!force && !metadata.IsLeaseExpired(now)) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
    }
    /**
     * The reason the force operation here does not bypass the replica
     * check is that put operations (which could also be copy or move)
     * and remove operations might be happening concurrently, making it
     * extremely dangerous to perform a direct removal at this point.
     */
    if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    if (state.replication_task() ||
        (!state.offloading_task() && !state.promotion_task() &&
         metadata.HasReplica(&Replica::fn_is_busy))) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    return {};
}

tl::expected<void, ErrorCode> ObjectStore::Write::UpdatePin(
    const ResolvedSoftPinRequest& request, Clock::time_point now) {
    if (!Exists() || retiring_)
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    auto& metadata = guard_->metadata();
    if (metadata.shared_kv_allocation_id != 0 ||
        metadata.HasReplica(
            [](const Replica& r) { return r.is_shared_kv_replica(); })) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (InProcessing() || metadata.pending_soft_pin_action ||
        !metadata.HasReplica(&Replica::fn_is_completed)) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    store_.ApplySoftPinEvaluation(View(), metadata.ApplySoftPin(request, now),
                                  guard_->generation());
    return {};
}

bool ObjectStore::IsStale(const Replica& replica) {
    return replica.is_completed() && (replica.has_invalid_mem_handle() ||
                                      replica.has_invalid_nof_handle() ||
                                      replica.has_stale_local_disk_client());
}

ObjectStore::StaleHandleCleanupPlan ObjectStore::Write::PlanCleanup(
    const std::function<bool(const Replica&)>& is_stale) const {
    StaleHandleCleanupPlan plan;
    if (!IsPublished()) return plan;
    const auto& metadata = guard_->metadata();
    bool has_valid_after_cleanup = false;
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (is_stale(replica)) {
            plan.removed_ids.push_back(replica.id());
            continue;
        }
        if (!replica.is_memory_replica() || !replica.has_invalid_mem_handle()) {
            has_valid_after_cleanup = true;
        }
    }
    plan.would_invalidate =
        metadata.TotalLength() == 0 || !has_valid_after_cleanup;
    return plan;
}

namespace {
void AccountCacheTiers(ObjectMetadata& meta, bool memory, bool disk) {
    if (meta.memory_cache_total_accounted != memory) {
        auto& metrics = MasterMetricManager::instance();
        if (memory)
            metrics.inc_mem_cache_nums();
        else
            metrics.dec_mem_cache_nums();
        meta.memory_cache_total_accounted = memory;
    }
    if (meta.disk_cache_total_accounted != disk) {
        auto& metrics = MasterMetricManager::instance();
        if (disk)
            metrics.inc_file_cache_nums();
        else
            metrics.dec_file_cache_nums();
        meta.disk_cache_total_accounted = disk;
    }
}
}  // namespace

void ObjectStore::SyncCacheTotalAccounting(ObjectMetadata& metadata) {
    bool memory = false, disk = false;
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (!replica.is_completed()) continue;
        memory |= replica.is_memory_replica();
        disk |= replica.is_disk_replica() || replica.is_local_disk_replica();
        if (memory && disk) break;
    }
    AccountCacheTiers(metadata, memory, disk);
}

void ObjectStore::TearDownEvicted(metadata::Namespace& ns,
                                  const route::WriteGuard& hold) {
    assert(hold.BelongsTo(ns.objects));
    RetireUnfinishedPiece(hold);
    ns.BeforeTearDown(hold);
    TearDown(ns.id(), hold);
}

void ObjectStore::TearDown(const TenantId& tenant,
                           const route::WriteGuard& hold) {
    auto& metadata = hold.metadata();
    AccountCacheTiers(metadata, false, false);
    if (metadata.GetCommittedSoftPinTimeout()) {
        soft_pin_deadline_index_.Remove(tenant.MakeScopedKey(hold.key()));
    }
    hold.TearDown();
}

std::vector<Replica> ObjectStore::PopReplicasWithCacheTotalAccounting(
    ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& pred_fn) {
    auto replicas = metadata.PopReplicas(pred_fn);
    ObjectStore::SyncCacheTotalAccounting(metadata);
    return replicas;
}

std::vector<Replica> ObjectStore::Write::ReapWrite(Clock::time_point deadline) {
    // Both a direct expiry and its delayed durable completion must refer
    // to the original write. In-place Upsert can reuse the same generation.
    if (!MatchesProcessingWrite(deadline - store_.release_timeout_) ||
        HasPieceWrite() || retiring_)
        return {};
    auto& metadata = Get();
    auto replicas = PopReplicasWithCacheTotalAccounting(
        metadata, &Replica::fn_is_processing);
    metadata.ClearPendingSoftPinIfNoViableReplica();
    metadata.ClearSessionTagIfNoViableReplica();
    EraseFromProcessing();
    retiring_ = !metadata.IsValid();
    return replicas;
}

std::span<const Replica> ObjectStore::Write::DetachReplicas(
    const std::function<bool(const Replica&)>& matches) {
    return Retire(PopReplicasWithCacheTotalAccounting(Get(), matches));
}

std::vector<Replica> ObjectStore::TakePendingReplicas(
    ObjectMetadata& metadata, std::span<const ReplicaID> targets) {
    if (targets.empty()) return {};
    return PopReplicasWithCacheTotalAccounting(metadata, [&](const Replica& r) {
        return r.is_processing() && std::find(targets.begin(), targets.end(),
                                              r.id()) != targets.end();
    });
}

std::span<const Replica> ObjectStore::Write::CancelReplicas(
    std::span<const ReplicaID> targets) & {
    return Retire(TakePendingReplicas(Get(), targets));
}

std::span<const Replica> ObjectStore::Write::Retire(
    std::vector<Replica> detached) {
    if (detached.empty()) return {};
    const size_t first = retired_.size();
    for (auto& replica : detached) retired_.push_back(std::move(replica));
    return {retired_.data() + first, detached.size()};
}

void ObjectStore::RetireUnfinishedPiece(const route::WriteGuard& hold) {
    if (!hold.state().piece_write()) return;
    auto replicas = PopReplicasWithCacheTotalAccounting(hold.metadata());
    if (!replicas.empty())
        Defer(std::move(replicas), Clock::now() + release_timeout_);
    hold.state().ClearPieceWrite();
}

void ObjectStore::Write::Erase(bool replacing) {
    store_.RetireUnfinishedPiece(*guard_);
    if (!replacing) ns_->BeforeTearDown(*guard_);
    checked_.reset();
    retiring_ = false;
    for (auto& replica : Get().MutablePart(0).replicas()) {
        if (replica.is_memory_replica() || replica.is_nof_replica())
            retired_.push_back(std::move(replica));
    }
    store_.TearDown(ns_->id(), *guard_);
}

ObjectStore::PendingDrop::PendingDrop(
    ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& matches) {
    metadata.VisitReplicas(matches,
                           [this](Replica& r) { targets_.push_back(&r); });
}

std::vector<ReplicaID> ObjectStore::PendingDrop::Ids() const {
    std::vector<ReplicaID> ids;
    ids.reserve(targets_.size());
    for (const auto* target : targets_) ids.push_back(target->id());
    return ids;
}

tl::expected<size_t, ErrorCode> ObjectStore::PendingDrop::Commit(
    HaJournal& journal, const TenantId& tenant, const std::string& key,
    JournalImage&& image, HaJournal::DurableCallback on_durable) && {
    auto slot = journal.Reserve();
    if (!slot) {
        LOG(WARNING) << "OpLog reservation failed for key=" << key
                     << ", err=" << static_cast<int>(slot.error());
        return tl::make_unexpected(slot.error());
    }
    auto result = std::move(image).Append(journal, tenant, key,
                                          std::move(on_durable), &*slot);
    if (!result) {
        LOG(WARNING) << "OpLog persist failed for key=" << key
                     << ", err=" << static_cast<int>(result.error());
        return tl::make_unexpected(result.error());
    }
    for (auto* target : targets_) target->mark_removed();
    return targets_.size();
}

std::vector<tl::expected<bool, ErrorCode>> ObjectStore::LocalDisk::Register(
    const TenantId& tenant, const UUID& owner,
    std::span<const Landing> reports) const {
    auto* ns = store_.namespaces_.Lookup(tenant);
    std::vector<tl::expected<bool, ErrorCode>> results(reports.size());
    for (size_t i = 0; i < reports.size(); ++i) {
        const auto& report = reports[i];
        const auto& pin = report.source;
        if (!pin || &pin->ns_ != ns || !pin->targets_.empty() ||
            !report.replica.is_completed() ||
            report.replica.get_local_disk_client_id() != owner) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        Write write(store_, tenant, pin->ref_);
        if (!write.IsPublished() || !pin->pin_ ||
            !write.View().metadata().HasReplica([&](const Replica& r) {
                return r.id() == pin->pin_.replica_id() &&
                       r.is_live_memory_replica() && r.is_completed();
            })) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_VERSION);
            continue;
        }
        results[i] = write.RegisterLocalDisk(report.replica);
        if (results[i]) pin->pin_.Reset();
    }
    return results;
}

ObjectStore::MutationResult ObjectStore::LocalDisk::DropBucket(
    const UUID& owner, std::span<const TenantKey> entries_in) const {
    std::vector<TenantKey> keys(entries_in.begin(), entries_in.end());
    if (!store_.hooks_.is_protected || !store_.local_ssd_)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    const eviction::LocalDiskUnitPolicy policy(
        owner, {.managed_group = store_.hooks_.is_protected,
                .readable = [](const Replica& r) { return r.is_readable(); },
                .kind_control =
                    [this](const ObjectMetadata& meta) {
                        return store_.KindControl(meta);
                    },
                .soft_pin_active =
                    [this](const eviction::Candidate& c) {
                        return store_.IsSoftPinActive(c.object, c.now);
                    },
                .allow_soft_pinned = store_.allow_evict_soft_pinned_});
    const auto target = [&policy](const Replica& replica) {
        return policy.Targets(replica);
    };
    // Normalize before deduplication: different wire keys may name
    // the same slot when multi-tenancy is off.
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

    struct Victim final : Write {
        Victim(ObjectStore& store, const TenantId& tenant,
               const std::string& key, bool& busy)
            : Write(store, tenant, key, std::try_to_lock, busy) {}
    };
    std::deque<Victim> victims;
    for (const auto& [tenant, key] : keys) {
        bool busy;
        auto& victim = victims.emplace_back(store_, tenant, key, busy);
        if (busy) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        if (!victim.IsPublished() || !victim.Get().HasReplica(target)) {
            victims.pop_back();
        }
    }

    // Hold every target through commit. A concurrent lookup of any
    // target either grants its lease before this check or sees removal.
    if (victims.empty()) return {};
    const bool journal = store_.journal_ && store_.journal_->IsActive();
    std::vector<Removal> removed_ids;
    if (journal) removed_ids.reserve(victims.size());
    const auto now = eviction::Clock::now();
    for (auto& victim : victims) {
        auto plan = policy.Decide({victim.View(), now, /*fallback=*/false});
        if (!plan) {
            return tl::make_unexpected(
                plan.error() == eviction::SkipReason::kLeaseActive
                    ? ErrorCode::OBJECT_HAS_LEASE
                    : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        // Do not orphan a task owned by the tiering or transfer controller.
        if (victim.GetState().HasTaskFields() &&
            victim.Get().AllReplicas(target))
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        if (journal)
            removed_ids.push_back(
                {victim.Generation(), std::move(plan->release)});
    }
    if (!journal) {
        int64_t released = 0;
        for (auto& victim : victims) {
            auto removed = victim.DetachReplicas(target);
            for (const auto& replica : removed)
                released += replica.get_descriptor()
                                .get_local_disk_descriptor()
                                .object_size;
            if (!victim.Get().IsValid()) victim.Erase();
        }
        victims.clear();
        if (released) store_.local_ssd_->AdjustUsedBytes(owner, -released);
        return {};
    }
    // Admit the whole bucket to the journal before changing any replica.
    auto reservation = store_.journal_->Reserve(victims.size());
    if (!reservation) return tl::make_unexpected(reservation.error());
    std::vector<OpLogEntry> entries;
    entries.reserve(victims.size());
    for (auto& victim : victims) {
        const auto& meta = victim.Get();
        auto& entry = entries.emplace_back();
        entry.tenant_id = victim.GetTenantId().value();
        entry.object_key = victim.GetKey();
        auto image = ObjectStore::DescribeRemoval(meta, target);
        entry.op_type = image.type;
        entry.payload = std::move(image.payload);
    }
    // CommitBatch copies its callback per entry but invokes those copies
    // serially in journal order. Share one cursor for this bucket only.
    struct Cleanup {
        std::vector<Removal> ids;
        size_t next = 0;
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->ids = std::move(removed_ids);
    auto committed = reservation->Commit(
        std::move(entries),
        [&objects = store_, cleanup](const OpLogEntry& entry) {
            if (cleanup->next >= cleanup->ids.size()) {
                LOG(ERROR) << "Unexpected bucket eviction callback, sequence="
                           << entry.sequence_id;
                return;
            }
            objects.FinalizeRemoval(entry, cleanup->ids[cleanup->next++]);
        });
    if (!committed) return tl::make_unexpected(committed.error());
    // Durable callbacks take the same key locks and will see these marks.
    for (auto& victim : victims) {
        victim.Get().VisitReplicas(target,
                                   [](Replica& r) { r.mark_removed(); });
    }
    return {};
}

// Object-only removals carry the publication and selected ids across
// durability. Existing controller-owned removals keep their task cleanup.
void ObjectStore::FinalizeRemoval(const OpLogEntry& entry,
                                  const Removal& removal) {
    const TenantId tenant(entry.tenant_id);
    Write write(*this, tenant,
                route::ObjectRef{entry.object_key, removal.generation});
    const auto detached = write.Drop(removal.ids);
    for (const auto& replica : detached) {
        if (!replica.is_local_disk_replica()) continue;
        const auto disk = replica.get_descriptor().get_local_disk_descriptor();
        local_ssd_->AdjustUsedBytes(disk.client_id,
                                    -static_cast<int64_t>(disk.object_size));
    }
}

tl::expected<size_t, ErrorCode> ObjectStore::PersistRemoval(
    Write& write, const std::function<bool(const Replica&)>& matches,
    JournalImage&& image, HaJournal::DurableCallback finalize) {
    PendingDrop drop(write.Get(), matches);
    if (!finalize) {
        finalize = [this, removal = Removal{write.Generation(), drop.Ids()}](
                       const OpLogEntry& entry) {
            FinalizeRemoval(entry, removal);
        };
    }
    return std::move(drop).Commit(*journal_, write.GetTenantId(),
                                  write.GetKey(), std::move(image),
                                  std::move(finalize));
}

ObjectStore::BatchWriteResult ObjectStore::BatchDelete(
    const TenantId& tenant, std::span<const DeleteReq> requests) {
    BatchWriteResult result;
    result.items.resize(requests.size());
    auto* ns = namespaces_.Lookup(tenant);
    const auto now = Clock::now();
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& req = requests[i];
        auto& outcome = result.items[i];
        Write write(*this, ns, req.key, Write::Open::Existing);
        if (!write.IsPublished()) {
            outcome = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        } else if (req.expected_gen && write.Generation() != req.expected_gen) {
            outcome = tl::make_unexpected(ErrorCode::INVALID_VERSION);
        } else if (write.NeedsController()) {
            outcome =
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            result.external.push_back(i);
        } else if (journal_ && journal_->IsEnabled()) {
            outcome = write.CheckDrop(req.force, now);
            if (!outcome) continue;
            auto drop = PersistRemoval(write, &Replica::fn_is_completed,
                                       {OpType::REMOVE, {}});
            if (!drop) outcome = tl::make_unexpected(drop.error());
        } else {
            outcome = write.Drop(req.force, now);
        }
    }
    return result;
}

tl::expected<size_t, ErrorCode> ObjectStore::DropSelected(
    Write& write, const std::function<bool(const Replica&)>& selected) {
    auto& metadata = write.Get();
    if (!metadata.HasReplica(selected)) return 0;
    if (journal_ && journal_->IsActive())
        return PersistRemoval(write, selected,
                              DescribeRemoval(metadata, selected));
    return write.SettleDetached(selected).size();
}

ObjectStore::MutationResult ObjectStore::Weights::ReleaseHot(
    const TenantId& tenant, const std::string& group,
    std::span<const std::string> keys) const {
    if (group.empty()) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    for (const auto& key : keys) {
        Write member(store_, tenant, key);
        if (!member.IsPublished()) continue;
        const auto view = member.View();
        const auto& meta = view.metadata();
        const auto now = Clock::now();
        if (meta.group_id != group ||
            meta.data_type != ObjectDataType::WEIGHT ||
            !meta.IsLeaseExpired(now) ||
            store_.IsSoftPinActive(member.View(), now) ||
            !meta.HasReplica([](const Replica& r) {
                return !r.is_memory_replica() && r.is_readable();
            }))
            continue;
        auto removed = store_.DropSelected(member, [](const Replica& r) {
            return r.is_memory_replica() && r.is_readable() && !r.is_busy();
        });
        if (!removed) return tl::make_unexpected(removed.error());
    }
    return {};
}

tl::expected<uint64_t, ErrorCode> ObjectStore::Eviction::ReleaseNoF(
    const TenantId& tenant, const route::ObjectRef& ref, bool fallback) const {
    Write write(store_, tenant, ref);
    if (!write.IsPublished()) return 0;
    const auto view = write.View();
    const auto& meta = view.metadata();
    const auto control = store_.KindControl(meta);
    if ((store_.hooks_.is_protected &&
         store_.hooks_.is_protected(meta.group_id)) ||
        control == KVCacheEvictControl::PROTECT ||
        (control == KVCacheEvictControl::DEFER && !fallback) ||
        !store_.CanDropNoF(write.View(), Clock::now()))
        return 0;
    // A pending controller task must not lose its final target underneath it.
    if ((write.InProcessing() || write.HasReplicationTask()) &&
        meta.AllReplicas(UnusedNoF))
        return 0;
    const auto bytes = meta.TotalLength();
    auto removed = store_.DropSelected(write, UnusedNoF);
    if (!removed) return tl::make_unexpected(removed.error());
    return bytes * *removed;
}

tl::expected<void, ErrorCode> ObjectStore::Write::CheckDrop(
    bool force, Clock::time_point now) const {
    if (!IsPublished() || retiring_)
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    return CheckRemovable(guard_->metadata(), guard_->state(), force, now);
}

tl::expected<void, ErrorCode> ObjectStore::Write::Drop(bool force,
                                                       Clock::time_point now) {
    auto allowed = CheckDrop(force, now);
    if (!allowed) return allowed;
    checked_.reset();
    retiring_ = true;
    return {};
}

std::span<const Replica> ObjectStore::Write::Drop(
    const std::vector<ReplicaID>& removed) & {
    if (!IsPublished() || removed.empty() || retiring_) return {};
    std::unordered_set<ReplicaID> ids;
    if (removed.size() > 1) ids.insert(removed.begin(), removed.end());
    return SettleDetached([&](const Replica& r) {
        return r.status() == ReplicaStatus::REMOVED &&
               (removed.size() == 1 ? r.id() == removed.front()
                                    : ids.contains(r.id()));
    });
}

std::span<const Replica> ObjectStore::Write::SettleDetached(
    const std::function<bool(const Replica&)>& matches) {
    auto detached = DetachReplicas(matches);
    if (detached.empty()) return {};
    checked_.reset();
    retiring_ = !Get().IsValid();
    if (retiring_ || Get().AllReplicas(&Replica::fn_is_completed))
        GetState().is_processing = false;
    return detached;
}

std::vector<Replica> ObjectStore::PopReplicasWithCacheTotalAccounting(
    ObjectMetadata& metadata) {
    auto replicas = metadata.PopReplicas();
    ObjectStore::SyncCacheTotalAccounting(metadata);
    return replicas;
}

}  // namespace mooncake
