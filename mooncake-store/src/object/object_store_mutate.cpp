#include "internal.h"

#include <algorithm>
#include <unordered_set>
#include <utility>

#include "eviction/local_disk_unit_policy.h"
#include "master_metric_manager.h"
#include "metadata_store.h"

namespace mooncake {

void ObjectStore::State::SyncObjectCounts(ObjectMetadata& m) {
    bool memory = false, disk = false;
    for (const auto& r : m.GetAllReplicas()) {
        if (!r.is_completed()) continue;
        memory |= r.is_memory_replica();
        disk |= r.is_disk_replica() || r.is_local_disk_replica();
    }
    auto& metrics = MasterMetricManager::instance();
    if (std::exchange(m.memory_cache_total_accounted, memory) != memory)
        memory ? metrics.inc_mem_cache_nums() : metrics.dec_mem_cache_nums();
    if (std::exchange(m.disk_cache_total_accounted, disk) != disk)
        disk ? metrics.inc_file_cache_nums() : metrics.dec_file_cache_nums();
}

void SoftPinDeadlineIndex::Remove(const std::string& key) {
    std::lock_guard lock(mutex_);
    entries_.erase(key);
}

std::vector<SoftPinDeadlineIndex::Entry> SoftPinDeadlineIndex::PopExpired(
    const TimePoint& now) {
    std::lock_guard lock(mutex_);
    auto& ordered = entries_.get<1>();
    const auto end = ordered.upper_bound(now);
    std::vector<Entry> expired(ordered.begin(), end);
    ordered.erase(ordered.begin(), end);
    return expired;
}

void SoftPinDeadlineIndex::Apply(
    const TenantId& tenant, const std::string& key,
    const ObjectMetadata::SoftPinEvaluation& change) {
    if (auto deadline = change.deadline_to_index) {
        std::lock_guard lock(mutex_);
        auto [it, inserted] =
            entries_.insert(Entry{*deadline, tenant.MakeScopedKey(key)});
        if (!inserted)
            entries_.modify(it, [&](Entry& e) { e.deadline = *deadline; });
    } else if (change.removed_deadline)
        Remove(tenant.MakeScopedKey(key));
    auto& metrics = MasterMetricManager::instance();
    if (change.metric_delta > 0)
        metrics.inc_soft_pin_key_count(change.metric_delta);
    if (change.metric_delta < 0)
        metrics.dec_soft_pin_key_count(-change.metric_delta);
}

eviction::OffloadQueue::Pushed ObjectStore::State::Push(const TenantId& tenant,
                                                        const std::string& key,
                                                        Replica& source,
                                                        std::vector<UUID>*) {
    const auto& holder = source.getClientSession();
    if (!holder || !source.is_available()) return {};
    Pin pin(std::make_shared<Pin::Origin>(weak_from_this(), tenant), key,
            source);
    ObjectStore::OffloadQueue::Offer offer{pin, holder->ClientId(),
                                           source.get_memory_buffer_size()};
    options.offload_queue->TryPush(offer);
    if (!pin) return {Pushed::Result::kQueuedWithPin};
    pin.held_.Reset();
    return {offer.owner_full ? Pushed::Result::kOwnerFull
                             : Pushed::Result::kRejected};
}

void ObjectStore::State::TearDown(metadata::Namespace& ns, Slot slot) {
    ns.BeforeTearDown(slot);
    auto& m = slot.metadata();
    State::SyncObjectCounts(m);
    if (m.GetCommittedSoftPinTimeout())
        deadlines.Remove(ns.id().MakeScopedKey(slot.key()));
    slot.TearDown();
}

void DiscardedReplicaQueue::Add(std::vector<Replica>&& items,
                                TimePoint deadline) {
    if (items.empty()) return;
    std::lock_guard lock(mutex_);
    entries_.emplace(deadline, std::move(items));
}
void DiscardedReplicaQueue::ReleaseDue(TimePoint now) {
    std::vector<Batch::node_type> due;
    std::lock_guard lock(mutex_);
    while (!entries_.empty() && entries_.begin()->first <= now)
        due.push_back(entries_.extract(entries_.begin()));
    // Nodes were declared before the lock so buffers are freed after unlock.
}

void ObjectStore::State::DrainExpired(Clock::time_point now) {
    discarded.ReleaseDue(now);
    for (const auto& expired : deadlines.PopExpired(now)) {
        auto [tenant, key] = TenantId::ParseScopedKey(expired.scoped_key);
        auto* ns = directory.Lookup(tenant);
        if (!ns) continue;
        auto held = ns->objects.Write(key);
        if (held && held->metadata().ExpireSoftPinIfDeadlineMatches(
                        expired.deadline, now))
            MasterMetricManager::instance().dec_soft_pin_key_count(1);
    }
}

void ObjectStore::Reap(Clock::time_point now) {
    state_->DrainExpired(now);
    state_->directory.Visit([&](const TenantId& tenant,
                                metadata::Namespace& ns) {
        for (const auto& key : ns.InFlightKeys()) {
            // InFlightKeys is a snapshot. Recheck the current primary under
            // the key guard, and release detached allocations after it.
            std::vector<Replica> retired;
            auto slot = ns.objects.Write(key);
            if (!slot || !slot->state().is_processing) continue;
            auto& m = slot->metadata();
            if (now < m.put_start_time + state_->options.release) continue;

            Change drop;
            for (const auto& r : m.GetAllReplicas())
                if (r.is_processing()) drop.removed.push_back(r.id());
            if (drop.removed.empty()) continue;
            if (state_->journal.IsEnabled()) {
                if (auto saved = state_->Persist(tenant, *slot, drop); !saved) {
                    LOG_EVERY_N(WARNING, 1000)
                        << "Cannot reap key=" << key
                        << ", error=" << static_cast<int>(saved.error());
                    continue;
                }
            } else {
                retired = state_->Detach(ns, *slot, drop.removed);
                if (!slot->has_object()) continue;
            }
            m.ClearPendingSoftPinIfNoViableReplica();
            m.ClearSessionTagIfNoViableReplica();
            slot->state().is_processing = false;
        }
    });
}

std::optional<eviction::SkipReason> ObjectStore::State::EvictionBlock(
    const ObjectMetadata& m, Clock::time_point now, bool fallback) const {
    using S = eviction::SkipReason;
    if (Protected(m)) return S::kExternalEvict;
    if (m.IsHardPinned()) return S::kHardPinned;
    if (!m.IsLeaseExpired(now)) return S::kLeaseActive;
    const auto kind = Control(m);
    if (kind == KVCacheEvictControl::PROTECT) return S::kKindProtected;
    if (kind == KVCacheEvictControl::DEFER && !fallback) return S::kDeferred;
    if (m.GetCommittedSoftPinTimeout().value_or(Clock::time_point{}) > now) {
        if (!options.evict_soft_pinned) return S::kSoftPinned;
        if (!fallback) return S::kDeferred;
    }
    return std::nullopt;
}

tl::expected<eviction::Plan, eviction::SkipReason> ObjectStore::State::Decide(
    const eviction::Candidate& c) const {
    const auto& m = c.metadata();
    if (auto blocked = EvictionBlock(m, c.now, c.fallback))
        return tl::unexpected(*blocked);
    eviction::Plan plan;
    for (const auto& r : m.GetAllReplicas())
        if (r.is_memory_replica() && Replica::Readable(r) && !r.is_busy())
            plan.release.push_back(r.id());
    if (plan.release.empty())
        return tl::unexpected(eviction::SkipReason::kNothingToRelease);
    return plan;
}

ObjectStore::Result<eviction::Effect> ObjectStore::State::Apply(
    metadata::Namespace& ns, Slot slot, const eviction::Plan& plan,
    const eviction::Report&) {
    eviction::Effect effect;
    auto& m = slot.metadata();
    if (journal.IsEnabled()) {
        if (auto ok = Persist(ns.id(), slot, Change(plan.release)); !ok)
            return tl::unexpected(ok.error());
    } else {
        effect.detached = m.PopReplicas([&](const Replica& r) {
            return IncludesReplica(plan.release, r.id());
        });
        effect.needs_teardown = !m.CountReplicas();
        if (!effect.needs_teardown) State::SyncObjectCounts(m);
    }
    effect.released_bytes = m.TotalLength() * plan.release.size();
    effect.outcome = m.HasReplica(Replica::Readable)
                         ? eviction::Outcome::kDemoted
                         : eviction::Outcome::kDropped;
    return effect;
}

eviction::Report ObjectStore::BatchEvict(EvictBudget budget) {
    state_->DrainExpired(Clock::now());
    std::optional<eviction::OffloadingReclaimer::RunScope> scope;
    if (state_->offloading)
        scope.emplace(*state_->offloading, budget.pressure,
                      budget.queue_offloads);
    return state_->evictor.Run(eviction::Scope::All(), budget.goal);
}
eviction::Report ObjectStore::BatchEvict(const TenantId& tenant,
                                         eviction::ByteGoal goal) {
    state_->DrainExpired(Clock::now());
    return state_->evictor.Run(tenant, goal);
}

ObjectStore::Result<std::vector<ObjectStore::Object>> ObjectStore::RestoreBulk(
    std::span<RestoreEntry> entries) {
    // No ingress during restore. Preflight the entire batch before consuming
    // it.
    std::unordered_set<std::string> seen;
    seen.reserve(entries.size());
    for (const auto& row : entries) {
        if (row.user_key.empty() || !row.tenant_id.IsValid() ||
            !row.metadata.size || row.replicas.empty())
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        for (const auto& replica : row.replicas) {
            if (!replica.is_completed() ||
                (replica.is_memory_replica() &&
                 replica.get_memory_buffer_size() != row.metadata.size))
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        const auto* ns = state_->directory.Lookup(row.tenant_id);
        if (!seen.insert(row.tenant_id.MakeScopedKey(row.user_key)).second ||
            (ns && ns->objects.Contains(row.user_key)))
            return tl::unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    std::vector<Object> installed;
    installed.reserve(entries.size());
    const auto now = Clock::now();
    for (auto& row : entries) {
        const auto& from = row.metadata;
        auto& ns = state_->directory.GetOrCreate(row.tenant_id);
        auto hold = ns.objects.WriteKey(row.user_key);
        auto gen = hold.Publish(
            from.client_id, now, from.size, std::exchange(row.replicas, {}),
            std::nullopt, from.hard_pinned.value_or(false), from.data_type,
            from.group_id, from.residency_affinity_id.value_or(""),
            from.kv_cache_kind.value_or(KVCacheKind::UNSPECIFIED));
        State::SyncObjectCounts(hold.metadata());
        hold.metadata().MutablePart(0).SetChecksum(from.object_checksum);
        hold.metadata().session_id = from.session_id.value_or("");
        hold.state().announced_kv_media = hold.state().live_kv_media =
            row.initial_media;
        installed.push_back({std::move(row.user_key), gen});
    }
    return installed;
}
// Encode the proposed state. Nothing in the slot has changed at this point.
OpLogEntry ObjectStore::State::Image(const TenantId& tenant, Slot slot,
                                     const Change& change) {
    OpLogEntry entry;
    entry.tenant_id = tenant.value();
    entry.object_key = slot.key();
    const auto& meta = slot.metadata();
    std::vector<Replica::Descriptor> replicas;
    replicas.reserve(meta.CountReplicas());
    for (const auto& r : meta.GetAllReplicas()) {
        const bool completes = IncludesReplica(change.completed, r.id());
        if (IncludesReplica(change.removed, r.id()) ||
            r.status() == ReplicaStatus::REMOVED ||
            r.has_invalid_mem_handle() || (!r.is_completed() && !completes))
            continue;
        auto& item = replicas.emplace_back(r.get_descriptor());
        if (completes) item.status = ReplicaStatus::COMPLETE;
    }
    for (const auto& r : change.resources)
        if (r.is_completed()) replicas.push_back(r.get_descriptor());
    entry.op_type = replicas.empty() ? OpType::REMOVE : OpType::PUT_END;
    if (replicas.empty()) return entry;
    MetadataPayload payload;
    payload.client_id = meta.client_id;
    payload.size = meta.TotalLength();
    payload.group_id = meta.group_id;
    payload.data_type = meta.data_type;
    payload.session_id = meta.session_id;
    payload.hard_pinned = meta.IsHardPinned();
    payload.residency_affinity_id = meta.residency_affinity_id;
    payload.kv_cache_kind = meta.kv_cache_kind;
    payload.object_checksum = change.write && !change.revoke
                                  ? change.write->second.checksum
                                  : meta.GetPart(0).checksum();
    payload.replicas = std::move(replicas);
    if (meta.pending_session_tag &&
        std::ranges::any_of(change.completed, [&](ReplicaID id) {
            return meta.pending_session_tag->eligible_replica_ids.contains(id);
        }))
        payload.session_id = meta.pending_session_tag->session_id;
    auto bytes = struct_pack::serialize(payload);
    entry.payload.assign(bytes.begin(), bytes.end());
    return entry;
}

namespace {
void Mark(ObjectMetadata& m, std::span<const ReplicaID> ids) {
    for (auto id : ids)
        if (auto* r = m.GetReplicaByID(id)) r->mark_removed();
}
}  // namespace
// A slot is still held here. The returned buffers are destroyed after unlock.
std::vector<Replica> ObjectStore::State::Detach(metadata::Namespace& ns,
                                                Slot slot,
                                                Batch<ReplicaID> ids) {
    auto& m = slot.metadata();
    auto retired = m.PopReplicas(
        [&](const Replica& r) { return IncludesReplica(ids, r.id()); });
    if (!m.CountReplicas())
        TearDown(ns, slot);
    else
        State::SyncObjectCounts(m);
    return retired;
}
void ObjectStore::State::Finalize(const OpLogEntry& entry, uint64_t generation,
                                  std::span<const ReplicaID> ids,
                                  Clock::time_point until) {
    auto* ns = directory.Lookup(TenantId(entry.tenant_id));
    if (!ns) return;
    std::vector<Replica> retired_items;
    {
        auto lock =
            ns->objects.Write(route::ObjectRef{entry.object_key, generation});
        if (!lock) return;
        auto& m = lock->metadata();
        // The durable callback owns exactly the retired IDs in this generation.
        for (auto id : ids) {
            const auto* r = m.GetReplicaByID(id);
            if (r && r->status() != ReplicaStatus::REMOVED) return;
        }
        retired_items = Detach(*ns, *lock, ids);
        if (lock->has_object() && m.AllReplicas(&Replica::fn_is_completed))
            lock->state().is_processing = false;
    }
    if (until > Clock::now()) discarded.Add(std::move(retired_items), until);
}

ObjectStore::Status ObjectStore::State::Persist(const TenantId& tenant,
                                                Slot slot, const Change& change,
                                                Clock::time_point until) {
    HaJournal::DurableCallback finalize;
    if (!change.removed.empty())
        finalize = [this, gen = slot.generation(), ids = change.removed,
                    until](const OpLogEntry& entry) {
            Finalize(entry, gen, ids, until);
        };
    auto saved =
        journal.Append(Image(tenant, slot, change), std::move(finalize));
    if (!saved) return tl::unexpected(saved.error());
    Mark(slot.metadata(), change.removed);
    return {};
}

std::vector<ObjectStore::Result<uint64_t>> ObjectStore::BatchDelete(
    const TenantId& tenant, Batch<Delete> requests) {
    std::vector<Result<uint64_t>> result(
        requests.size(), tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
    auto* ns = state_->directory.Lookup(tenant);
    if (!ns) return result;
    const auto now = Clock::now();
    // Each row releases retired buffers after its guard, before the next row.
    auto remove = [&](const Delete& req) -> Result<uint64_t> {
        using E = ErrorCode;
        std::vector<Replica> retired;
        auto guard = ns->objects.Write(req.key);
        if (!guard) return tl::unexpected(E::OBJECT_NOT_FOUND);
        const auto& hold = *guard;
        auto& m = hold.metadata();
        if (req.version.generation &&
            req.version.generation != hold.generation())
            return tl::unexpected(E::INVALID_VERSION);
        if (state_->Protected(m))
            return tl::unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS);
        if (req.quarantine) {
            if (!req.version.generation || !hold.state().is_processing ||
                m.put_start_time != req.version.started ||
                !m.AllReplicas(&Replica::fn_is_processing))
                return tl::unexpected(E::INVALID_WRITE);
        } else {
            if (req.version.started != Clock::time_point{} &&
                req.version.started != m.put_start_time)
                return tl::unexpected(E::INVALID_VERSION);
            if (!req.force && !m.IsLeaseExpired(now))
                return tl::unexpected(E::OBJECT_HAS_LEASE);
            if (!m.AllReplicas(&Replica::fn_is_completed))
                return tl::unexpected(E::REPLICA_IS_NOT_READY);
        }
        const auto bytes =
            m.TotalLength() * m.CountReplicas(&Replica::fn_is_memory_replica);
        if (m.HasReplica(&Replica::fn_is_busy))
            return tl::unexpected(E::OBJECT_HAS_REPLICATION_TASK);
        const auto until = req.quarantine ? now + state_->options.release
                                          : Clock::time_point{};
        if (state_->journal.IsEnabled()) {
            Change drop;
            for (const auto& r : m.GetAllReplicas())
                drop.removed.push_back(r.id());
            if (auto saved = state_->Persist(tenant, hold, drop, until); !saved)
                return tl::unexpected(saved.error());
            return bytes;
        }
        retired = m.PopReplicas();
        if (until > now) state_->discarded.Add(std::move(retired), until);
        state_->TearDown(*ns, hold);
        return bytes;
    };
    std::ranges::transform(requests, result.begin(), remove);
    return result;
}

// The one multi-key operation is a physical local-disk bucket. Busy keys
// reject the entire bucket before the first write to any object.
ObjectStore::Status ObjectStore::State::RemoveBucket(
    UUID owner, std::span<BucketKey> keys) {
    std::sort(keys.begin(), keys.end());
    keys = keys.first(std::unique(keys.begin(), keys.end()) - keys.begin());
    const eviction::LocalDiskUnitPolicy policy(
        owner,
        {.managed_group =
             [&](const std::string& group) {
                 return options.protected_group &&
                        options.protected_group(group);
             },
         .readable = Replica::Readable,
         .kind_control = [this](const ObjectMetadata& m) { return Control(m); },
         .soft_pin_active =
             [](const eviction::Candidate& c) {
                 return c.metadata().GetCommittedSoftPinTimeout().value_or(
                            Clock::time_point{}) > c.now;
             },
         .allow_soft_pinned = options.evict_soft_pinned});
    auto target = [&](const Replica& r) { return policy.Targets(r); };
    struct Victim {
        metadata::Namespace* ns;
        route::WriteGuard slot;
        std::vector<ReplicaID> ids;
    };
    std::vector<std::vector<Replica>> detached;
    std::vector<Victim> victims;
    victims.reserve(keys.size());
    const auto now = Clock::now();
    for (const auto& [tenant, key] : keys) {
        auto* ns = directory.Lookup(tenant);
        if (!ns) continue;
        bool busy = false;
        auto hold = ns->objects.TryWrite(key, &busy);
        if (busy)
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        if (!hold || !hold->metadata().HasReplica(target)) continue;
        auto plan = policy.Decide({ns->View(*hold), now, false});
        if (!plan)
            return tl::unexpected(
                plan.error() == eviction::SkipReason::kLeaseActive
                    ? ErrorCode::OBJECT_HAS_LEASE
                    : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        victims.push_back({ns, std::move(*hold), std::move(plan->release)});
    }
    if (victims.empty()) return {};
    if (journal.IsEnabled()) {
        auto reservation = journal.Reserve(victims.size());
        if (!reservation) return tl::unexpected(reservation.error());
        std::vector<OpLogEntry> entries;
        using Selection = std::pair<uint64_t, std::vector<ReplicaID>>;
        struct Batch {
            std::vector<Selection> selected;
            size_t next = 0;
        };
        auto batch = std::make_shared<Batch>();
        for (auto& victim : victims) {
            entries.push_back(
                Image(victim.ns->id(), victim.slot, Change(victim.ids)));
            batch->selected.emplace_back(victim.slot.generation(), victim.ids);
        }
        auto submitted = reservation->Commit(
            std::move(entries), [store = this, batch](const OpLogEntry& entry) {
                const auto& [gen, ids] = batch->selected.at(batch->next++);
                store->Finalize(entry, gen, ids);
            });
        if (!submitted) return tl::unexpected(submitted.error());
        for (auto& v : victims) Mark(v.slot.metadata(), v.ids);
    } else {
        detached.reserve(victims.size());
        for (auto& v : victims)
            detached.push_back(Detach(*v.ns, v.slot, v.ids));
    }
    return {};
}

}  // namespace mooncake
