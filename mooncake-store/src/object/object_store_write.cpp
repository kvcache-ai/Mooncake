#include "object/object_access.h"

#include <algorithm>
#include <condition_variable>
#include <limits>
#include <boost/unordered/unordered_flat_map.hpp>
#include "config/replica_selection_config.h"

#include "ha/oplog/ha_journal.h"
#include "kv_event/kv_event_publisher.h"
#include "metadata_store.h"
#include "segment/pool.h"

namespace mooncake {

ObjectStore::ObjectStore(ObjectStoreConfig config, SegmentPool* segments,
                         LocalSsdManager* local_ssd, HaJournal* journal,
                         ObjectStoreHooks hooks)
    : segments_(segments),
      local_ssd_(local_ssd),
      kind_policy_(config.kind_policy),
      journal_(journal),
      hooks_(std::move(hooks)),
      allow_evict_soft_pinned_(config.allow_evict_soft_pinned),
      enable_ha_(config.enable_ha),
      namespaces_([this](const TenantId& id) {
          return std::make_unique<metadata::Namespace>(
              id, policy_, policy_ ? policy_->OnNamespaceCreated(id) : nullptr,
              std::make_unique<metadata::LeaseEvictionIndex>(
                  metadata::LeaseEvictionIndex::Options{
                      .defer_until_soft_pin_expiry =
                          !allow_evict_soft_pinned_}),
              hooks_.observer);
      }),
      ttl_(config.lease_ms),
      discard_timeout_(config.discard_sec),
      release_timeout_(config.release_sec) {}

void ObjectStore::QuotaControl::VisitNamespaces(
    const std::function<void(const TenantId&, route::ObjectRoute&)>& visit) {
    objects_.namespaces_.Visit(
        [&](const TenantId& tenant, metadata::Namespace& ns) {
            visit(tenant, ns.objects);
        });
}

ObjectStore::BatchPutResult ObjectStore::BatchPut(const TenantId& tenant,
                                                  const PutBatchReq& req) {
    const auto& config = req.config;
    BatchPutResult out;
    out.items.resize(req.keys.size(),
                     tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    if (req.keys.empty() || req.keys.size() != req.sizes.size() || !segments_ ||
        !config.HasValidBatchPerKeyHints(req.keys.size()) ||
        !config.replica_num || config.dfs_replica_num ||
        config.shared_nvme_kv_replica_num || config.nof_replica_num)
        return out;
    auto& ns = namespaces_.GetOrCreate(tenant);
    const auto duplicate = [&](const ObjectMetadata& meta,
                               const route::ObjectState& state) {
        if (meta.HasReplica([](const Replica& replica) {
                return replica.is_completed() && !IsStale(replica);
            })) {
            if (HasReadableReplica(meta)) meta.GrantReadLease(ttl_);
            return true;
        }
        if (!state.is_processing) return false;
        const auto* round = state.piece_write();
        return round ? !round->IsExpired(Clock::now(), discard_timeout_)
                     : meta.put_start_time + discard_timeout_ > Clock::now();
    };
    // Detect previously published keys under shared guards. A miss is only
    // a hint. The exclusive install below always rechecks the publication.
    std::vector<size_t> indexes;
    std::vector<ReplicaAllocationRequest> requests;
    indexes.reserve(req.keys.size());
    requests.reserve(req.keys.size());
    boost::unordered_flat_map<std::string_view, size_t> last;
    last.reserve(req.keys.size());
    ns.objects.BatchRead(req.keys, [&](size_t i, const ObjectMetadata& meta,
                                       route::Generation,
                                       const route::ObjectState& state) {
        if (req.keys[i].empty() || !req.sizes[i]) return;
        out.items[i] = tl::make_unexpected(
            duplicate(meta, state) ? ErrorCode::OBJECT_ALREADY_EXISTS
                                   : ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    });
    ReplicateConfig key_config = config;
    auto install = [&](size_t i,
                       SegmentPool::Allocation& allocation) -> PutResult {
        key_config.SetKeyIds(config, i);
        Write write(*this, &ns, req.keys[i], Write::Open::Create);
        if (write.IsPublished()) {
            if (duplicate(write.Get(), write.GetState()))
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            out.pending_cleanup.push_back(i);
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }
        // Placement is speculative. Preserve quota error precedence even
        // when the pool and this tenant both ran out of space. Unlock rolls
        // back the charge if no object was published.
        const auto bytes = req.sizes[i] > std::numeric_limits<uint64_t>::max() /
                                              config.replica_num
                               ? std::numeric_limits<uint64_t>::max()
                               : req.sizes[i] * config.replica_num;
        if (auto admitted = write.Grow(bytes); !admitted)
            return tl::make_unexpected(admitted.error());
        auto& destination = allocation.replicas;
        if (!destination || destination->empty()) {
            const auto& diag = allocation.diagnostics;
            const bool invalid = !destination && destination.error() ==
                                                     ErrorCode::INVALID_PARAMS;
            out.wake_eviction |= !invalid &&
                                 diag.has_sufficient_active_entry_count &&
                                 diag.has_serving_capacity_for_size;
            return tl::make_unexpected(invalid
                                           ? ErrorCode::INVALID_PARAMS
                                           : ErrorCode::NO_AVAILABLE_HANDLE);
        }
        if (!std::all_of(destination->begin(), destination->end(),
                         [](const Replica& r) { return r.is_available(); }))
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        return write.BeginWrite(
            req.owner, req.sizes[i], key_config,
            config.group_ids ? config.group_ids->at(i) : "",
            config.residency_affinity_ids ? config.residency_affinity_ids->at(i)
                                          : "",
            Clock::now(), req.soft_pin, std::move(*destination));
    };
    auto prototype = req.placement;
    auto flush = [&] {
        if (indexes.empty()) return;
        const bool prefer_first =
            config.prefer_alloc_in_same_node && indexes.front() == 0;
        auto placements =
            segments_->BatchAllocate(requests, req.policy, prefer_first);
        for (size_t j = 0; j < indexes.size(); ++j) {
            const auto i = indexes[j];
            out.items[i] = install(i, placements[j]);
            out.allocated |= out.items[i].has_value();
        }
        // Carry the first placement across batches split by a repeated key.
        if (prefer_first && out.items.front()) {
            const auto& memory =
                out.items.front()->back().get_memory_descriptor();
            const auto& endpoint = memory.buffer_descriptor.transport_endpoint_;
            if (!endpoint.empty()) {
                prototype.placement.preferred_segment_name = endpoint;
                prototype.placement.preferred_segment_names = {};
            }
        }
        indexes.clear();
        requests.clear();
    };
    for (size_t i = 0; i < req.keys.size(); ++i) {
        const auto& key = req.keys[i];
        if (key.empty() || !req.sizes[i] ||
            out.items[i].error() == ErrorCode::OBJECT_ALREADY_EXISTS)
            continue;
        if (out.items[i].error() == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE) {
            out.pending_cleanup.push_back(i);
            continue;
        }
        const auto [pos, inserted] = last.try_emplace(key, i);
        if (!inserted) {
            // Resolve the earlier admission before this request competes for
            // quota. A rejected write must not reject a smaller retry.
            if (!indexes.empty() && pos->second >= indexes.front()) flush();
            const auto& prior = out.items[pos->second];
            if (prior || prior.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
                out.items[i] =
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
                continue;
            }
            if (prior.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE) {
                out.items[i] = tl::make_unexpected(prior.error());
                out.pending_cleanup.push_back(i);
                continue;
            }
            pos->second = i;
        }
        indexes.push_back(i);
        auto& request = requests.emplace_back(prototype);
        request.replicas.size = req.sizes[i];
        if (!request.host_affinity.writer_host_id.empty())
            request.host_affinity.object_key = key;
        if (StoreHcaAffinityEnabled() && config.per_key_preferred_hca_names)
            request.placement.preferred_hca_names =
                config.per_key_preferred_hca_names->at(i);
    }
    flush();
    std::sort(out.pending_cleanup.begin(), out.pending_cleanup.end());
    return out;
}

ObjectStore::SourcePin::~SourcePin() {
    if (pin_) Cancel();
}

void ObjectStore::SourcePin::Cancel() {
    std::vector<Replica> abandoned;
    {
        auto guard = ns_.objects.Write(ref_);
        if (!pin_) return;
        if (guard && !targets_.empty()) {
            // An unpublished allocation is independent of read availability.
            // The source may already be offline by the time its task fails.
            abandoned = TakePendingReplicas(guard->metadata(), targets_);
        }
        pin_.Reset();
        if (guard && !abandoned.empty() &&
            guard->metadata().CountReplicas() == 0)
            store_.TearDownEvicted(ns_, *guard);
    }
    if (!abandoned.empty())
        store_.Defer(std::move(abandoned),
                     Clock::now() + store_.release_timeout_);
}

ObjectStore::BatchWriter::Edits& ObjectStore::BatchWriter::Edit(
    const route::ObjectRef& object) {
    auto& edit = edits_[object.key];
    if (edit.indexes.empty()) edit.generation = object.generation;
    if (!object.generation || edit.generation != object.generation)
        edit.error = ErrorCode::INVALID_VERSION;
    edit.indexes.push_back(edit_count_++);
    return edit;
}

void ObjectStore::BatchWriter::PinReplicas(std::span<const SourceRef> sources) {
    for (const auto& source : sources) {
        auto& edit = Edit(source.object);
        if (edit.source) edit.error = ErrorCode::INVALID_PARAMS;
        edit.source = source;
        edit.source_index = edit.indexes.back();
    }
}

void ObjectStore::BatchWriter::AddReplicas(
    std::span<const KeyAllocReplica> targets) {
    for (const auto& target : targets) {
        auto& edit = Edit(target.object);
        auto& plan = edit.targets;
        if (!target.bytes || (plan.bytes && target.bytes != plan.bytes) ||
            target.segment.empty() ||
            std::ranges::find(plan.segments, target.segment) !=
                plan.segments.end())
            edit.error = ErrorCode::INVALID_PARAMS;
        plan.bytes = target.bytes;
        plan.segments.push_back(target.segment);
    }
}

void ObjectStore::BatchWriter::Settle(std::span<const Pin> transfers,
                                      std::optional<Completion> mode) {
    for (const auto& transfer : transfers) {
        if (!transfer) {
            // Reserve the failed item's position without poisoning other keys.
            ++edit_count_;
            continue;
        }
        auto& edit = Edit(transfer->ref_);
        if (edit.transfer) edit.error = ErrorCode::INVALID_PARAMS;
        edit.transfer = transfer;
        edit.completion = mode;
    }
}

void ObjectStore::BatchWriter::CompleteReplicas(std::span<const Pin> transfers,
                                                Completion mode) {
    Settle(transfers, mode);
}

void ObjectStore::BatchWriter::AbortReplicas(std::span<const Pin> transfers) {
    Settle(transfers, std::nullopt);
}

ObjectStore::ReplicaResults ObjectStore::BatchWriter::Finish() {
    ReplicaResults result;
    result.items.resize(edit_count_,
                        tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    if (finished_) return result;
    finished_ = true;
    auto batch = std::move(edits_);
    auto* ns = store_.namespaces_.Lookup(tenant_);
    // Allocate against one placement view before taking any key guard.
    // The batch owns unused destinations through the last guard release.
    std::vector<SegmentPool::NamedAllocation*> requests;
    for (auto& [key, edit] : batch) {
        if (edit.error == ErrorCode::OK && edit.source && !edit.transfer &&
            !edit.targets.segments.empty())
            requests.push_back(&edit.targets);
    }
    if (ns && store_.segments_) store_.segments_->BatchAllocate(requests);
    for (auto& [key, edit] : batch) {
        auto apply = [&]() -> MutationResult {
            if (edit.error != ErrorCode::OK)
                return tl::make_unexpected(edit.error);
            if (!ns) return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            if (!edit.transfer) return Stage(*ns, edit, result);
            if (edit.source || !edit.targets.segments.empty() ||
                &edit.transfer->ns_ != ns)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            if (edit.completion)
                return Complete(*edit.transfer, *edit.completion);
            edit.transfer->Cancel();
            return {};
        };
        const auto status = apply();
        for (auto i : edit.indexes) result.items[i] = status;
    }
    return result;
}

ObjectStore::MutationResult ObjectStore::BatchWriter::Stage(
    metadata::Namespace& ns, Edits& edit, ReplicaResults& result) {
    if (!edit.source) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    if (edit.targets.error != ErrorCode::OK)
        return tl::make_unexpected(edit.targets.error);
    Write write(store_, &ns, edit.source->object.key, Write::Open::Existing);
    if (write.IsPublished() &&
        (write.GetState().HasWorkInFlight() ||
         !write.Get().AllReplicas(&Replica::fn_is_completed)))
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto staged = write.InstallReplicas(*edit.source, edit.targets);
    if (!staged) return tl::make_unexpected(staged.error());
    result.pins.emplace_back(
        edit.source_index, std::make_shared<SourcePin>(
                               SourcePin::Key{}, store_, ns, write.GetRef(),
                               std::move(staged->pin), std::move(staged->ids)));
    size_t next = 0;
    for (auto index : edit.indexes) {
        if (index != edit.source_index)
            result.destinations.emplace_back(
                index, std::move(staged->descriptors[next++]));
    }
    return {};
}

tl::expected<ObjectStore::Write::Reservation, ErrorCode>
ObjectStore::Write::PlanReplicas(const std::string& source,
                                 std::span<const std::string> targets,
                                 bool move) {
    auto& meta = Get();
    auto* src = meta.GetReplicaBySegmentName(source);
    if (!src || !src->is_completed() || src->has_invalid_mem_handle())
        return tl::make_unexpected(ErrorCode::REPLICA_NOT_FOUND);
    if (!src->is_readable() ||
        (move &&
         (InProcessing() || GetState().offloading_task() || src->is_busy())))
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    Reservation plan{{GetRef(), src->id(), meta.put_start_time,
                      SessionIdentity(src->getClientSession())},
                     {},
                     {}};
    plan.targets.bytes = meta.TotalLength();
    auto& missing = plan.targets.segments;
    for (const auto& name : targets) {
        if (auto* target = meta.GetReplicaBySegmentName(name)) {
            if (move && !target->is_readable())
                return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
            plan.reused.push_back(target->id());
        } else if (std::ranges::find(missing, name) == missing.end()) {
            missing.push_back(name);
        }
    }
    return plan;
}

tl::expected<ObjectStore::Write::Installation, ErrorCode>
ObjectStore::Write::InstallReplicas(const SourceRef& from,
                                    SegmentPool::NamedAllocation& allocation,
                                    std::span<const ReplicaID> reused,
                                    bool move) {
    if (!IsPublished() || Generation() != from.object.generation ||
        GetKey() != from.object.key ||
        Get().put_start_time != from.write_started)
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    auto& meta = Get();
    auto* source = meta.GetReplicaByID(from.id);
    Installation staged;
    if (!source || !from.session.Matches(source->getClientSession()) ||
        !source->getReadableDescriptor(staged.source))
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    if (move &&
        (InProcessing() || GetState().offloading_task() || source->is_busy()))
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    for (const auto id : reused) {
        auto* target = meta.GetReplicaByID(id);
        if (!target || !target->is_readable())
            return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
    }
    auto& targets = allocation.replicas;
    const auto& missing = allocation.segments;
    const auto bytes = allocation.bytes;
    if (targets.size() != missing.size() ||
        (!missing.empty() &&
         (bytes != meta.TotalLength() ||
          bytes > std::numeric_limits<uint64_t>::max() / missing.size())))
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    staged.ids.reserve(targets.size());
    staged.descriptors.reserve(targets.size());
    for (size_t i = 0; i < targets.size(); ++i) {
        if (meta.GetReplicaBySegmentName(missing[i]))
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        const auto& target = targets[i];
        if (!target.is_processing() ||
            !target.getDescriptorIfAvailable(staged.descriptors.emplace_back()))
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        staged.ids.push_back(target.id());
    }
    if (auto charge = Grow(bytes * targets.size()); !charge)
        return tl::make_unexpected(charge.error());
    // Adding targets can relocate the source in the replica array.
    staged.pin = source->Pin();
    if (!targets.empty()) meta.AddReplicas(std::move(targets));
    return staged;
}

tl::expected<CopyStartResponse, ErrorCode> ObjectStore::Write::StageReplication(
    Reservation& plan, const UUID& client, ReplicationTask::Type type,
    const UUID& lease, uint64_t epoch) {
    const bool move = type == ReplicationTask::Type::MOVE;
    auto staged = InstallReplicas(plan.source, plan.targets, plan.reused, move);
    if (!staged) return tl::make_unexpected(staged.error());
    GetState().EmplaceReplicationTask({
        .client_id = client,
        .start_time = Clock::now(),
        .type = type,
        .source_id = staged->pin.replica_id(),
        .replica_ids = std::move(staged->ids),
        .dynamic_replication_lease_id = lease,
        .dynamic_replication_version_epoch = epoch,
        .existing_move_target = move && !plan.reused.empty()
                                    ? std::optional{plan.reused.front()}
                                    : std::nullopt,
        .source_pin = std::move(staged->pin),
    });
    return CopyStartResponse{std::move(staged->source),
                             std::move(staged->descriptors)};
}

tl::expected<ObjectStore::Write::Settlement, ErrorCode>
ObjectStore::Write::SettleReplication(Finish action,
                                      HaJournal::DurableCallback on_durable) & {
    // The facade authenticated the executor and lease under this same guard.
    auto& state = GetState();
    const auto& task = *state.replication_task();
    auto cancel = [&](bool incomplete) {
        auto removed = CancelReplicas(task.replica_ids);
        state.ClearReplicationTask();
        return Settlement{removed, incomplete};
    };
    if (action == Finish::Abort) return cancel(false);

    auto& meta = Get();
    const auto* source = meta.GetReplicaByID(task.source_id);
    if (!source || !source->is_completed() || source->has_invalid_mem_handle())
        return cancel(true);
    if (task.type == ReplicationTask::Type::MOVE) {
        auto moved =
            CommitMove(*source, task.replica_ids, task.existing_move_target,
                       std::move(on_durable));
        if (!moved) {
            if (moved.error() == ErrorCode::REPLICA_IS_GONE &&
                !task.existing_move_target)
                return cancel(true);
            return tl::make_unexpected(moved.error());
        }
        state.ClearReplicationTask();
        return Settlement{};
    }

    // Copy can keep surviving destinations when another one vanished.
    std::vector<ReplicaID> ready, failed;
    ready.reserve(task.replica_ids.size());
    for (auto id : task.replica_ids) {
        const auto* target = meta.GetReplicaByID(id);
        if (target && !target->has_invalid_mem_handle())
            ready.push_back(id);
        else
            failed.push_back(id);
    }
    auto published = PublishReplicas(ready);
    if (!published) return tl::make_unexpected(published.error());
    meta.MarkDynamicReplicasComplete(ready);
    meta.ForgetDynamicReplicas(failed);
    auto removed = CancelReplicas(failed);
    state.ClearReplicationTask();
    return Settlement{removed, !failed.empty()};
}

ObjectStore::MutationResult ObjectStore::BatchWriter::Complete(
    SourcePin& transfer, Completion mode) {
    Write write(store_, tenant_, transfer.ref_);
    if (!write.IsPublished() || !transfer.pin_)
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    auto& meta = write.Get();
    const auto* source = meta.GetReplicaByID(transfer.pin_.replica_id());
    if (!source || !source->is_readable())
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);

    const bool promote = mode == Completion::kPromote;
    if (transfer.targets_.empty() ||
        (promote ? !source->is_local_disk_replica()
                 : !source->is_memory_replica()) ||
        (mode != Completion::kCopy && transfer.targets_.size() != 1))
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    if (mode == Completion::kMove) {
        // Controller-owned tasks must use their own completion path.
        if (meta.HasDynamicReplicaState() ||
            (meta.IsGrouped() && store_.hooks_.is_protected &&
             store_.hooks_.is_protected(meta.group_id)))
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        auto moved = write.CommitMove(*source, transfer.targets_);
        if (!moved) return moved;
    } else {
        for (auto id : transfer.targets_) {
            auto* target = meta.GetReplicaByID(id);
            if (!target || !target->is_available())
                return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
        }
        auto published = write.PublishReplicas(transfer.targets_);
        if (!published) return published;
    }
    transfer.pin_.Reset();
    if (promote) meta.GrantReadLease(store_.ttl_);
    return {};
}

bool ObjectStore::Write::NeedsController() const {
    const auto& meta = guard_->metadata();
    return guard_->state().HasTaskFields() || meta.HasDynamicReplicaState() ||
           meta.data_type == ObjectDataType::WEIGHT ||
           (meta.IsGrouped() && store_.hooks_.is_protected &&
            store_.hooks_.is_protected(meta.group_id)) ||
           !meta.AllReplicas([](const Replica& r) {
               return r.is_memory_replica() && !r.has_invalid_mem_handle();
           });
}

namespace {
// The input owns its keys for the duration of the call. Duplicates share
// one write guard, with results returned at the original positions.
template <class Item, class KeyOf>
auto GroupByKey(std::span<Item> items, KeyOf key_of) {
    boost::unordered_flat_map<std::string_view,
                              boost::container::small_vector<size_t, 1>>
        groups;
    groups.reserve(items.size());
    for (size_t i = 0; i < items.size(); ++i)
        groups[key_of(items[i])].push_back(i);
    return groups;
}
}  // namespace

ObjectStore::BatchWriteResult ObjectStore::FinishPrimary(
    const TenantId& tenant, std::span<const KeyReplicaStatus> pending,
    bool publish) {
    BatchWriteResult out;
    out.items.resize(pending.size());
    auto* ns = namespaces_.Lookup(tenant);
    const bool journal = journal_ && journal_->IsActive();
    const auto groups =
        GroupByKey(pending, [](const auto& p) { return p.key; });
    for (const auto& [key, indexes] : groups) {
        const auto set_all = [&](const MutationResult& result) {
            for (auto i : indexes) out.items[i] = result;
        };
        const auto& first = pending[indexes.front()];
        const bool identical =
            std::all_of(indexes.begin(), indexes.end(),
                        [&](auto i) { return pending[i] == first; });
        // A generation-bound edit describes one publication. RPC retries
        // carry no generation and observe earlier writes to the same key.
        if (!identical &&
            std::any_of(indexes.begin(), indexes.end(),
                        [&](auto i) { return pending[i].expected_gen != 0; })) {
            set_all(tl::make_unexpected(ErrorCode::INVALID_WRITE));
            continue;
        }
        Write write(*this, ns, key, Write::Open::Existing);
        if (write.IsPublished() && write.NeedsController()) {
            out.external.insert(out.external.end(), indexes.begin(),
                                indexes.end());
            set_all(
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE));
            continue;
        }
        auto apply = [&](const KeyReplicaStatus& p) -> MutationResult {
            if (p.type != ReplicaType::MEMORY && p.type != ReplicaType::ALL)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            if (p.expected_gen &&
                (!write.IsPublished() || write.Generation() != p.expected_gen))
                return tl::make_unexpected(ErrorCode::INVALID_VERSION);
            auto status = write.CheckWrite(
                p.owner, p.type, p.allocation_id,
                publish ? Write::Finish::Commit : Write::Finish::Abort);
            if (!status) return tl::make_unexpected(status.error());
            if (*status == Write::WriteStatus::AlreadyCommitted) return {};
            auto& meta = write.Get();
            if (!publish) {
                if (journal) {
                    auto target = [&](const Replica& r) {
                        return write.IsAbortTarget(r);
                    };
                    auto removed = PersistRemoval(
                        write, target, DescribeRemoval(meta, target));
                    if (!removed) return tl::make_unexpected(removed.error());
                }
                auto aborted =
                    write.AbortWrite(journal ? Write::Detach::AfterDurability
                                             : Write::Detach::Now);
                if (!aborted) return tl::make_unexpected(aborted.error());
                return {};
            }
            auto done = write.CommitWrite(p.checksum);
            if (!done) return tl::make_unexpected(done.error());
            return {};
        };
        if (publish && identical) {
            set_all(apply(first));
        } else {
            for (auto i : indexes) out.items[i] = apply(pending[i]);
        }
    }
    return out;
}

std::vector<ObjectStore::MutationResult> ObjectStore::Backings::Replace(
    const TenantId& tenant, std::span<BackingUpdate> updates) const {
    std::vector<MutationResult> result(
        updates.size(), tl::make_unexpected(ErrorCode::INVALID_VERSION));
    auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) {
        for (auto& update : updates) update.replacement.buffer.reset();
        return result;
    }
    const auto groups =
        GroupByKey(updates, [](const auto& update) -> std::string_view {
            return update.object.key;
        });
    for (const auto& [key, indexes] : groups) {
        auto guard = ns->objects.Write(key);
        if (!guard) continue;
        auto& metadata = guard->metadata();
        bool replaced = false;
        // The index is a list of candidates, not a manifest. A replica may
        // have disappeared during import. Rebind all survivors together.
        for (auto i : indexes) {
            auto& update = updates[i];
            if (update.object.generation != guard->generation() ||
                !update.replacement.buffer)
                continue;
            auto* replica = metadata.GetReplicaByID(update.replica_id);
            if (!replica || !replica->is_live_memory_replica()) continue;
            if (!update.expected.Exchange(*replica, update.replacement))
                continue;
            replaced = true;
            result[i] = {};
        }
        if (replaced) metadata.GrantReadLease(store_.ttl_);
    }
    // Both superseded and stale replacements are retired outside key locks.
    for (auto& update : updates) update.replacement.buffer.reset();
    return result;
}

void ObjectStore::Write::PrepareLocalDisk(const UUID& writer, size_t size,
                                          ObjectDataType type,
                                          const std::string& group,
                                          const std::string& affinity,
                                          std::optional<uint64_t> checksum) {
    assert(guard_ && !IsPublished());
    guard_->Publish(writer, Clock::now(), size, std::vector<Replica>{},
                    std::nullopt, false, type, group, affinity);
    if (checksum) Get().MutablePart(0).SetChecksum(checksum);
}

tl::expected<bool, ErrorCode> ObjectStore::Write::RegisterLocalDisk(
    Replica& landed, bool allow_create) {
    if (!landed.is_local_disk_replica() || !landed.is_completed() || !guard_)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    if (HasPieceWrite()) return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    const auto owner = landed.get_local_disk_client_id().value();
    const auto session = landed.getClientSession();
    if (!session || session->ClientId() != owner ||
        !session->ShouldRetainResources())
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    const auto incoming = landed.get_descriptor();
    const auto bytes = incoming.get_local_disk_descriptor().object_size;
    if (!bytes) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    const bool created = !IsPublished();
    if (created) {
        if (!allow_create)
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        PrepareLocalDisk(owner, bytes);
    }
    auto& metadata = Get();
    auto* existing = metadata.GetFirstReplica([&](const Replica& r) {
        return r.get_local_disk_client_id() == owner;
    });
    // A rescan on another client is not a second local-disk allocation.
    // Only the registered owner may refresh the current location.
    if (!existing && metadata.HasReplica(&Replica::fn_is_local_disk_replica))
        return false;
    if (metadata.TotalLength() != bytes ||
        (existing &&
         existing->get_descriptor().get_local_disk_descriptor().object_size !=
             bytes))
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    // A rescan cannot complete a reserved cold write. FinishColdWrite
    // carries the reservation ID and owns its publication.
    if (existing && existing->is_processing()) return false;
    if (existing && !existing->is_completed())
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (store_.journal_ && store_.journal_->IsActive()) {
        std::vector<Replica::Descriptor> post;
        post.reserve(metadata.CountReplicas() + !existing);
        for (const auto& r : metadata.GetAllReplicas()) {
            if (!r.is_completed() ||
                (r.is_memory_replica() && r.has_invalid_mem_handle()))
                continue;
            auto& desc = post.emplace_back(r.get_descriptor());
            if (&r == existing)
                desc.get_local_disk_descriptor() =
                    incoming.get_local_disk_descriptor();
        }
        if (!existing) post.push_back(incoming);
        auto slot = store_.journal_->Reserve();
        if (!slot) {
            if (created) Erase();
            return tl::make_unexpected(slot.error());
        }
        auto logged = RecordPublication(post, &*slot);
        if (!logged) {
            if (created) Erase();
            return tl::make_unexpected(logged.error());
        }
    }
    if (existing) {
        existing->RefreshLocalDiskLocation(landed);
        return false;
    }
    AddCompletedDisk(std::move(landed));
    return true;
}

void ObjectStore::Write::AddCompletedDisk(Replica&& replica) {
    std::vector<Replica> replicas;
    replicas.emplace_back(std::move(replica));
    Get().AddReplicas(std::move(replicas));
    SyncCacheTotalAccounting(Get());
}

auto ObjectStore::Write::BeginWrite(
    const UUID& client_id, uint64_t value_length, const ReplicateConfig& config,
    const std::string& group_id, const std::string& residency_affinity_id,
    const std::chrono::system_clock::time_point& now,
    const ResolvedSoftPinRequest& soft_pin_request,
    std::vector<Replica>&& replicas,
    std::optional<std::chrono::system_clock::time_point>
        committed_soft_pin_timeout)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    if (!guard_) return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    if (IsPublished())
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    const auto& hold = *guard_;
    const std::string& key = hold.key();
    const auto deadline_to_index = committed_soft_pin_timeout;

    uint64_t shared_allocation_id = 0;
    std::vector<Replica::Descriptor> replica_list;
    std::unordered_set<ReplicaID> eligible_replica_ids;
    replica_list.reserve(replicas.size());
    eligible_replica_ids.reserve(replicas.size());
    int i = 0;
    VLOG(1) << "PutStart, create replicas: client_id=" << client_id
            << ", key=" << key << ", value_length=" << value_length;
    for (const auto& replica : replicas) {
        const auto& desc = replica_list.emplace_back(replica.get_descriptor());
        eligible_replica_ids.insert(replica.id());
        if (replica.is_shared_kv_replica()) {
            shared_allocation_id =
                desc.get_shared_kv_descriptor().allocation_id;
        }

        if (replica.is_memory_replica()) {
            const auto& mem_desc = desc.get_memory_descriptor();
            VLOG(1) << "Replica #" << ++i << ": buffer_address="
                    << mem_desc.buffer_descriptor.buffer_address_
                    << ", transport_endpoint="
                    << mem_desc.buffer_descriptor.transport_endpoint_;
        } else if (replica.is_nof_replica()) {
            const auto& nof_desc = desc.get_nof_descriptor();
            VLOG(1) << "Replica #" << ++i << ": buffer_address="
                    << nof_desc.buffer_descriptor.buffer_address_
                    << ", transport_endpoint="
                    << nof_desc.buffer_descriptor.transport_endpoint_;
        } else if (replica.is_dfs_replica()) {
            const auto& dfs_desc = desc.get_dfs_descriptor();
            VLOG(1) << "Replica #" << ++i << ": dfs_file=" << dfs_desc.file_path
                    << ", offset=" << dfs_desc.offset
                    << ", shard_idx=" << dfs_desc.shard_idx;
        }
    }

    hold.Publish(client_id, now, value_length, std::move(replicas),
                 std::move(committed_soft_pin_timeout), config.with_hard_pin,
                 config.data_type, group_id, residency_affinity_id,
                 config.KVCacheKindForKey(0));
    auto& metadata = hold.metadata();
    metadata.shared_kv_allocation_id = shared_allocation_id;
    metadata.BeginSessionTag(config.SessionId(), eligible_replica_ids);
    metadata.BeginSoftPinAction(soft_pin_request,
                                std::move(eligible_replica_ids));
    if (deadline_to_index) {
        store_.soft_pin_deadline_index_.Upsert(GetTenantId().MakeScopedKey(key),
                                               *deadline_to_index,
                                               hold.generation());
    }
    hold.state().is_processing = true;

    return replica_list;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
ObjectStore::Write::BeginOverwrite(
    const UUID& client_id, const ReplicateConfig& config, Clock::time_point now,
    const ResolvedSoftPinRequest& soft_pin_request) {
    if (!IsPublished() || retiring_)
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    if (HasPieceWrite()) return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    checked_.reset();
    auto& metadata = Get();
    metadata.client_id = client_id;
    metadata.put_start_time = now;
    if (metadata.data_type == ObjectDataType::KVCACHE ||
        config.data_type == ObjectDataType::KVCACHE) {
        metadata.data_type = config.data_type;
    }
    metadata.kv_cache_kind = config.KVCacheKindForKey(0);

    // Mark COMPLETE → PROCESSING so readers won't see stale
    // data mid-transfer.  The key becomes unreadable until
    // UpsertEnd.
    std::unordered_set<ReplicaID> eligible_replica_ids;
    metadata.VisitReplicas(&Replica::fn_is_completed,
                           [&eligible_replica_ids](Replica& replica) {
                               eligible_replica_ids.insert(replica.id());
                               replica.mark_processing();
                           });
    // Pending durable removals may still retain a tier, but
    // no replica may advertise the contents being overwritten.
    guard_->state().kv_content_invalidated = !eligible_replica_ids.empty();
    metadata.BeginSessionTag(config.SessionId(), eligible_replica_ids);
    metadata.BeginSoftPinAction(soft_pin_request,
                                std::move(eligible_replica_ids));
    ObjectStore::SyncCacheTotalAccounting(metadata);

    guard_->state().is_processing = true;

    // Return the existing descriptors — same buffer addresses
    // as before.
    std::vector<Replica::Descriptor> replica_list;
    const auto& all_replicas = metadata.GetAllReplicas();
    replica_list.reserve(all_replicas.size());
    for (const auto& replica : all_replicas) {
        replica_list.emplace_back(replica.get_descriptor());
    }

    VLOG(1) << "key=" << GetKey() << ", action=upsert_start_case_b_inplace";
    return replica_list;
}

namespace {
bool IsForegroundWrite(ReplicaType type) {
    return type == ReplicaType::MEMORY || type == ReplicaType::NOF_SSD ||
           type == ReplicaType::DFS || type == ReplicaType::SHARED_NVME_KV ||
           type == ReplicaType::ALL;
}

bool IsWriteTarget(const Replica& replica, ReplicaType replica_type,
                   std::optional<ReplicaID> reservation) {
    if (reservation)
        return replica.type() == replica_type && replica.id() == *reservation;
    if (replica_type == ReplicaType::ALL) {
        return (replica.is_memory_replica() &&
                !replica.has_invalid_mem_handle()) ||
               (replica.is_nof_replica() &&
                !replica.has_invalid_nof_handle()) ||
               replica.is_dfs_replica() || replica.is_shared_kv_replica();
    }
    if (replica_type == ReplicaType::MEMORY) {
        return replica.is_memory_replica() && !replica.has_invalid_mem_handle();
    }
    if (replica_type == ReplicaType::NOF_SSD) {
        return replica.is_nof_replica() && !replica.has_invalid_nof_handle();
    }
    return replica.type() == replica_type;
}

bool MatchesAbortTarget(const Replica& replica, ReplicaType type) {
    return type == ReplicaType::ALL ? IsForegroundWrite(replica.type())
                                    : replica.type() == type;
}
}  // namespace

tl::expected<ObjectStore::Write::WriteStatus, ErrorCode>
ObjectStore::Write::CheckWrite(const UUID& writer, ReplicaType type,
                               uint64_t allocation_id, Finish action,
                               std::optional<ReplicaID> reservation) {
    checked_.reset();
    if (!Exists() || retiring_)
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    if (HasPieceWrite()) return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    const auto& hold = *guard_;
    const auto& metadata = hold.metadata();
    if (writer != metadata.client_id) {
        LOG(ERROR) << "Illegal client " << writer << " for key=" << hold.key()
                   << ", was PutStart-ed by " << metadata.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }
    if (IsForegroundWrite(type) &&
        metadata.shared_kv_allocation_id != allocation_id) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    if (!hold.state().is_processing) {
        // A promotion can stage a new replica after the primary write ends.
        // A retry must never finish that replica.
        if (action == Finish::Commit) {
            bool matched = false;
            for (const auto& replica : metadata.GetAllReplicas()) {
                if (!IsWriteTarget(replica, type, reservation)) continue;
                if (!replica.is_completed())
                    return tl::make_unexpected(ErrorCode::INVALID_WRITE);
                matched = true;
            }
            if (matched) return WriteStatus::AlreadyCommitted;
        }
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    if (action == Finish::Abort &&
        metadata.HasReplica([type](const Replica& r) {
            return MatchesAbortTarget(r, type) && !r.is_processing();
        })) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    if (reservation) {
        if (action != Finish::Commit || type != ReplicaType::LOCAL_DISK)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        const auto* target = Get().GetReplicaByID(*reservation);
        if (!target || target->type() != type)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        if (target->is_completed()) return WriteStatus::AlreadyCommitted;
        if (!target->is_processing())
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    checked_ = Target{type, action, reservation};
    return WriteStatus::Pending;
}

tl::expected<bool, ErrorCode> ObjectStore::Write::CommitWrite(
    std::optional<uint64_t> checksum) {
    if (!checked_ || checked_->action != Finish::Commit) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    const auto reservation = checked_->reservation;
    const ReplicaType replica_type = checked_->type;
    checked_.reset();
    auto& metadata = guard_->metadata();
    const bool update_checksum = checksum.has_value() ||
                                 replica_type == ReplicaType::ALL ||
                                 replica_type == ReplicaType::MEMORY ||
                                 replica_type == ReplicaType::NOF_SSD;
    boost::container::small_vector<Replica*, 2> targets;
    bool had_completed_replica = false;
    bool completed_pending_replica = false;
    for (auto& r : metadata.MutablePart(0).replicas()) {
        had_completed_replica |= r.is_completed();
        if (!r.is_processing() || !IsWriteTarget(r, replica_type, reservation))
            continue;
        targets.push_back(&r);
        completed_pending_replica |= metadata.PendingSoftPinOwnsReplica(r.id());
    }

    // Select targets once. The journal image and the visible state must use
    // the same set, even when only one medium or cold reservation completes.
    if (store_.journal_ && store_.journal_->IsActive()) {
        auto slot = store_.journal_->Reserve();
        if (!slot) return tl::make_unexpected(slot.error());
        std::vector<Replica::Descriptor> post;
        post.reserve(metadata.CountReplicas());
        auto next = targets.begin();
        for (const auto& r : metadata.GetAllReplicas()) {
            auto& desc = post.emplace_back(r.get_descriptor());
            if (next != targets.end() && *next == &r) {
                desc.status = ReplicaStatus::COMPLETE;
                ++next;
            }
        }
        const auto after =
            update_checksum ? checksum : metadata.GetPart(0).checksum();
        JournalImage image{OpType::PUT_END,
                           SerializeMetadataForOpLogFromReplicaDescriptors(
                               metadata, post, &after)};
        auto logged = std::move(image).Append(*store_.journal_, GetTenantId(),
                                              GetKey(), {}, &*slot);
        if (!logged) return tl::make_unexpected(logged.error());
    }
    for (auto* target : targets) {
        metadata.CommitSessionTag(target->id());
        target->mark_complete();
    }
    if (update_checksum) metadata.MutablePart(0).SetChecksum(checksum);
    FinishPublication(!had_completed_replica && completed_pending_replica);
    return !targets.empty();
}

void ObjectStore::Write::FinishPublication(bool commit_pin) {
    auto& metadata = Get();
    if (commit_pin) {
        const auto pin = metadata.CommitPendingSoftPin(Clock::now());
        store_.ApplySoftPinEvaluation(View(), pin, guard_->generation());
    }
    if (metadata.AllReplicas(&Replica::fn_is_completed)) EraseFromProcessing();
    SyncCacheTotalAccounting(metadata);
    metadata.GrantReadLease(std::chrono::milliseconds::zero());
}

bool ObjectStore::Write::WriteExpired(Clock::time_point now) const {
    if (const auto* round = Piece())
        return round->IsExpired(now, store_.discard_timeout_);
    return IsPublished() &&
           guard_->metadata().put_start_time + store_.discard_timeout_ <= now;
}

bool ObjectStore::Write::AbortInvalidPiece() {
    const auto* round = Piece();
    if (!round || round->AreTargetsValid(Get().GetAllReplicas())) return false;
    AbortPiece(ErrorCode::INVALID_VERSION, Clock::now());
    return true;
}

bool ObjectStore::Write::ReapPiece(Clock::time_point now) {
    const auto* round = Piece();
    if (!round) return false;
    if (!AbortInvalidPiece() && round->IsExpired(now, store_.release_timeout_))
        AbortPiece(ErrorCode::LEASE_EXPIRED, now);
    return true;
}

void ObjectStore::Write::FencePiece(ErrorCode reason, Clock::time_point now) {
    const auto ttl = std::max({store_.discard_timeout_, store_.release_timeout_,
                               std::chrono::seconds(1)});
    store_.aborted_piece_writes_.Record(GetTenantId().value(), GetKey(),
                                        Piece()->write_id, reason, now + ttl,
                                        now);
}

std::vector<Replica> ObjectStore::Write::Preempt() {
    if (HasPieceWrite()) FencePiece(ErrorCode::INVALID_VERSION, Clock::now());
    return PopReplicasWithCacheTotalAccounting(Get(),
                                               &Replica::fn_is_processing);
}

void ObjectStore::Write::AbortPiece(std::optional<ErrorCode> reason,
                                    Clock::time_point now) {
    auto* round = Piece();
    if (!round) return;
    if (reason) FencePiece(*reason, now);
    // These are fixed, unpublished MEMORY targets. Late producers can still
    // hold their addresses, so retire the allocation through the same queue
    // as an interrupted whole-object write.
    const auto anchor =
        reason == ErrorCode::LEASE_EXPIRED ? round->ReleaseAnchor() : now;
    store_.Defer(PopReplicasWithCacheTotalAccounting(Get()),
                 anchor + store_.release_timeout_);
    EraseFromProcessing();
    Erase();
}

tl::expected<std::optional<PiecePutStartResponse>, ErrorCode>
ObjectStore::Write::JoinPiece(const UUID& writer, const PiecePutStartItem& item,
                              const PieceWriteSpec& spec, ViewVersionId view,
                              Clock::time_point now) {
    const auto& target = item.target;
    auto* round = Piece();
    if (round && round->IsExpired(now, store_.discard_timeout_)) {
        AbortPiece(ErrorCode::LEASE_EXPIRED, now);
    } else if (round) {
        AbortInvalidPiece();
    }
    round = Piece();
    if (!round && IsPublished() &&
        Get().HasReplica(&Replica::fn_is_completed)) {
        if (HasReadableReplica(Get())) Get().GrantReadLease(store_.ttl_);
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    if (!round || round->write_id != target.write_id) {
        if (auto reason = store_.aborted_piece_writes_.Find(
                GetTenantId().value(), GetKey(), target.write_id, now)) {
            return tl::make_unexpected(*reason);
        }
    }
    if (!round) return std::nullopt;
    auto status = round->Join(writer, target.write_id, target.offset, item.size,
                              spec, now, item.key);
    if (status != ErrorCode::OK) return tl::make_unexpected(status);
    auto result = SlicePiece(item, view);
    if (!result) return tl::make_unexpected(result.error());
    return std::move(*result);
}

tl::expected<PiecePutStartResponse, ErrorCode> ObjectStore::Write::BeginPiece(
    const UUID& writer, const PiecePutStartItem& item,
    const ReplicateConfig& config, PieceWriteSpec spec, ViewVersionId view,
    Clock::time_point now, std::vector<Replica> replicas) {
    const auto& target = item.target;
    auto started = BeginWrite(writer, target.total_size, config, spec.group_id,
                              spec.residency_affinity_id, now, spec.soft_pin,
                              std::move(replicas));
    if (!started) return tl::make_unexpected(started.error());
    GetState().EmplacePieceWrite(PieceWriteState::Open(
        target.write_id, std::move(spec), Get().GetAllReplicas(), target.offset,
        item.size, writer, now));
    return SlicePiece(item, view);
}

tl::expected<PiecePutStartResponse, ErrorCode> ObjectStore::Write::SlicePiece(
    const PiecePutStartItem& item, ViewVersionId view) {
    auto* round = Piece();
    auto sliced = round->SliceReplicas(Get().GetAllReplicas(),
                                       item.target.offset, item.size);
    // Segment teardown can invalidate a handle independently of this key.
    if (AbortInvalidPiece())
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    return PiecePutStartResponse{
        .replicas = std::move(sliced),
        .token = WriteToken{.key = item.key,
                            .target = item.target,
                            .replica_ids = round->replica_ids,
                            .view_version = view}};
}

tl::expected<bool, ErrorCode> ObjectStore::Write::FinishPiece(
    const UUID& writer, const PiecePutFinishRequest& request,
    Clock::time_point now) {
    auto* round = Piece();
    if (!round) return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    const auto& token = request.token;
    const auto& target = token.target;
    const bool matches = round->MatchesIncarnation(
        target.write_id, target.total_size, token.replica_ids);
    if (round->IsExpired(now, store_.discard_timeout_)) {
        AbortPiece(ErrorCode::LEASE_EXPIRED, now);
        return tl::make_unexpected(matches ? ErrorCode::LEASE_EXPIRED
                                           : ErrorCode::INVALID_VERSION);
    }
    if (!matches || AbortInvalidPiece())
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    const auto action = round->FinishSpan(writer, target.offset, request.commit,
                                          now, token.key);
    if (!action) return tl::make_unexpected(action.error());
    if (*action == PieceWriteState::FinishAction::kPartial) return false;
    if (*action == PieceWriteState::FinishAction::kAbort) {
        // An explicit rollback of the only span allows a clean retry.
        AbortPiece(std::nullopt, now);
        return false;
    }
    auto& metadata = Get();
    for (const auto id : round->replica_ids) {
        metadata.CommitSessionTag(id);
        metadata.GetReplicaByID(id)->mark_complete();
    }
    FinishPublication(true);
    return true;
}

tl::expected<uint64_t, ErrorCode> ObjectStore::JournalImage::Append(
    HaJournal& journal, const TenantId& tenant, const std::string& key,
    HaJournal::DurableCallback on_durable,
    HaJournal::Reservation* reserved) && {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = tenant.value();
    entry.object_key = key;
    entry.payload = std::move(payload);
    if (reserved)
        return reserved->Commit(std::move(entry), std::move(on_durable));
    return journal.Append(std::move(entry), std::move(on_durable));
}

tl::expected<void, ErrorCode> ObjectStore::Write::RecordPublication(
    const std::vector<Replica::Descriptor>& post,
    HaJournal::Reservation* reserved) const {
    if (!IsPublished() || retiring_)
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    JournalImage image{OpType::PUT_END,
                       SerializeMetadataForOpLogFromReplicaDescriptors(
                           guard_->metadata(), post)};
    auto result = std::move(image).Append(*store_.journal_, GetTenantId(),
                                          GetKey(), nullptr, reserved);
    if (!result) return tl::make_unexpected(result.error());
    return {};
}

ObjectStore::JournalImage ObjectStore::Write::ReplicaImage(
    std::span<const ReplicaID> targets,
    std::optional<ReplicaID> retiring) const {
    const auto& metadata = guard_->metadata();
    std::vector<Replica::Descriptor> post;
    post.reserve(metadata.CountReplicas());
    for (const auto& replica : metadata.GetAllReplicas()) {
        if (replica.id() == retiring) continue;
        if (!replica.is_completed() && std::find(targets.begin(), targets.end(),
                                                 replica.id()) == targets.end())
            continue;
        post.emplace_back(replica.get_descriptor()).status =
            ReplicaStatus::COMPLETE;
    }
    return {OpType::PUT_END,
            SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post)};
}

ObjectStore::MutationResult ObjectStore::Write::CommitMove(
    const Replica& source, std::span<const ReplicaID> targets,
    std::optional<ReplicaID> existing, HaJournal::DurableCallback on_durable) {
    if (source.get_refcnt() != 1 || GetState().offloading_task())
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Freeze the last reader's deadline under the guard that hides the source.
    // HA replay cannot retain the removed source across a failover.
    auto& meta = Get();
    const auto deadline = meta.EvictionDeadline();
    const auto now = Clock::now();
    if (store_.enable_ha_ && deadline > now)
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);

    if (targets.size() != (existing ? 0u : 1u))
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
    auto* dest = meta.GetReplicaByID(existing ? *existing : targets.front());
    if (!dest || (existing ? !dest->is_readable()
                           : !dest->is_processing() || !dest->is_available()))
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);

    const auto id = source.id();
    const auto dropping = [id](const Replica& r) { return r.id() == id; };
    const bool journaled = store_.journal_ && store_.journal_->IsEnabled();
    if (journaled) {
        auto logged = store_.PersistRemoval(
            *this, dropping, ReplicaImage(targets, id), std::move(on_durable));
        if (!logged) return tl::make_unexpected(logged.error());
    }
    if (!existing) dest->mark_complete();
    if (journaled) {
        SyncCacheTotalAccounting(meta);
    } else {
        const auto release_at =
            source.is_memory_replica()
                ? deadline
                : std::max(deadline, now + store_.release_timeout_);
        store_.Defer(PopReplicasWithCacheTotalAccounting(meta, dropping),
                     release_at);
    }
    return {};
}

ObjectStore::MutationResult ObjectStore::Write::PublishReplicas(
    std::span<const ReplicaID> targets) {
    boost::container::small_vector<Replica*, 2> selected;
    for (auto id : targets) {
        auto* replica = Get().GetReplicaByID(id);
        if (!replica || !replica->is_processing())
            return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
        selected.push_back(replica);
    }
    // Rejection must leave every target pending and the caller's task intact.
    auto* journal = store_.journal_;
    if (journal && journal->IsEnabled()) {
        auto slot = journal->Reserve();
        if (!slot) return tl::make_unexpected(slot.error());
        auto logged = ReplicaImage(targets).Append(*journal, GetTenantId(),
                                                   GetKey(), {}, &*slot);
        if (!logged) return tl::make_unexpected(logged.error());
    }
    for (auto* replica : selected) replica->mark_complete();
    SyncCacheTotalAccounting(Get());
    return {};
}

bool ObjectStore::Write::IsAbortTarget(const Replica& replica) const {
    return checked_ && checked_->action == Finish::Abort &&
           replica.is_processing() &&
           MatchesAbortTarget(replica, checked_->type);
}

tl::expected<std::span<const Replica>, ErrorCode>
ObjectStore::Write::AbortWrite(Detach when) & {
    if (!checked_ || checked_->action != Finish::Abort) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    auto& metadata = Get();
    const auto pending = [this](const Replica& r) { return IsAbortTarget(r); };
    std::span<const Replica> detached;
    if (when == Detach::AfterDurability) {
        metadata.VisitReplicas(pending, [](Replica& r) { r.mark_removed(); });
    } else {
        detached = SettleDetached(pending);
    }
    checked_.reset();
    metadata.ClearPendingSoftPinIfNoViableReplica();
    metadata.ClearSessionTagIfNoViableReplica();
    return detached;
}

// Every non-memory replica type, including DFS, is normalized to the "disk"
// medium so subscribers see one logical tier per storage class.
ObjectStore::KvMediaMasks ObjectStore::KvMediaMasksForMetadata(
    const ObjectMetadata& metadata) {
    KvMediaMasks masks;
    for (const Replica& replica : metadata.GetAllReplicas()) {
        const bool complete = replica.is_completed();
        // HA removal marks replicas before the OpLog is durable. Retain their
        // announced tiers until the finalizer erases them. An explicit content
        // invalidation (in-place Upsert) overrides this retention on release.
        if (!complete && replica.status() != ReplicaStatus::REMOVED) {
            continue;
        }
        if (replica.is_memory_replica()) {
            masks.retained |= KvEventPublisher::kMediumCpu;
            if (complete && !replica.has_invalid_mem_handle()) {
                masks.live |= KvEventPublisher::kMediumCpu;
            }
        } else if (replica.is_nof_replica()) {
            masks.retained |= KvEventPublisher::kMediumDisk;
            if (complete && !replica.has_invalid_nof_handle()) {
                masks.live |= KvEventPublisher::kMediumDisk;
            }
        } else if (replica.is_local_disk_replica()) {
            masks.retained |= KvEventPublisher::kMediumDisk;
            if (complete && !replica.has_stale_local_disk_client()) {
                masks.live |= KvEventPublisher::kMediumDisk;
            }
        } else if (replica.is_disk_replica() || replica.is_dfs_replica() ||
                   replica.is_shared_kv_replica()) {
            masks.retained |= KvEventPublisher::kMediumDisk;
            if (complete) {
                masks.live |= KvEventPublisher::kMediumDisk;
            }
        }
    }
    return masks;
}

tl::expected<void, ErrorCode> ObjectStore::RestoreBulk(
    std::vector<PreparedObject>& objects,
    std::vector<std::pair<TenantId, route::ObjectRef>>& installed) {
    for (const auto& object : objects) {
        const auto* ns = namespaces_.Lookup(object.tenant_id);
        if (ns && ns->objects.Read(object.user_key)) {
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
    }

    const auto now = std::chrono::system_clock::now();
    for (auto& object : objects) {
        const auto& standby_meta = object.entry->metadata;
        auto& ns = namespaces_.GetOrCreate(object.tenant_id);
        auto hold = ns.objects.WriteKey(object.user_key);
        if (hold.has_object()) {
            // The pass above found none, and a restore runs with every
            // writer held off, so this is a key the objects name twice.
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        const route::Generation generation = hold.Publish(
            standby_meta.client_id, now, standby_meta.size,
            std::move(object.replicas), std::nullopt,
            standby_meta.hard_pinned.value_or(false), standby_meta.data_type,
            standby_meta.group_id,
            standby_meta.residency_affinity_id.value_or(""),
            standby_meta.kv_cache_kind.value_or(KVCacheKind::UNSPECIFIED));
        auto& metadata = hold.metadata();
        metadata.MutablePart(0).SetChecksum(standby_meta.object_checksum);
        metadata.session_id = standby_meta.session_id.value_or("");
        const uint8_t live_media = KvMediaMasksForMetadata(metadata).live;
        hold.state().announced_kv_media = live_media;
        hold.state().live_kv_media = live_media;
        route::ObjectRef ref{object.user_key, generation};
        installed.emplace_back(object.tenant_id, std::move(ref));
    }
    return {};
}

tl::expected<void, ErrorCode> ObjectStore::Repair(
    const RepairKeys& repair_remove_keys,
    const RepairKeys& repair_canonical_keys, uint64_t timeout_ms) const {
    if ((repair_remove_keys.empty() && repair_canonical_keys.empty()) ||
        !journal_ || !journal_->IsEnabled())
        return {};
    auto& journal = *journal_;
    if (!journal.IsActive())
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    std::vector<OpLogEntry> repair_entries;
    repair_entries.reserve(repair_remove_keys.size() +
                           repair_canonical_keys.size());
    for (const auto& [tenant, key] : repair_remove_keys) {
        OpLogEntry entry;
        entry.op_type = OpType::REMOVE;
        entry.tenant_id = tenant.value();
        entry.object_key = key;
        repair_entries.push_back(std::move(entry));
    }
    for (const auto& [tenant, key] : repair_canonical_keys) {
        const auto* ns = namespaces_.Lookup(tenant);
        auto hold = ns ? ns->objects.Read(key) : std::nullopt;
        OpLogEntry entry;
        entry.tenant_id = tenant.value();
        entry.object_key = key;
        if (!hold) {
            // Survived the conflict but failed construction (e.g.
            // capacity): nothing installed, so the canonical state is
            // absence. Repudiate the key outright.
            entry.op_type = OpType::REMOVE;
        } else {
            entry.op_type = OpType::PUT_END;
            entry.payload = SerializeMetadataForOpLog(hold->metadata());
        }
        repair_entries.push_back(std::move(entry));
    }

    const size_t total = repair_entries.size();
    struct RepairWaitState {
        std::mutex mutex;
        std::condition_variable cv;
        size_t remaining{0};
        bool failed{false};
        ErrorCode error{ErrorCode::OK};
    };
    auto wait_state = std::make_shared<RepairWaitState>();
    wait_state->remaining = total;
    auto on_durable = [wait_state](const OpLogEntry&) {
        std::lock_guard lock(wait_state->mutex);
        if (wait_state->remaining > 0 && --wait_state->remaining == 0) {
            wait_state->cv.notify_all();
        }
    };

    auto reservation = journal.Reserve(total);
    if (!reservation) return tl::make_unexpected(reservation.error());
    auto committed =
        reservation->Commit(std::move(repair_entries), std::move(on_durable));
    if (!committed) return tl::make_unexpected(committed.error());
    // Unblock immediately if Stop() or a terminal writer error prevents
    // durability from ever completing.
    [[maybe_unused]] auto failure_watch =
        journal.AwaitDurable(*committed).thenValue([wait_state](ErrorCode err) {
            if (err != ErrorCode::OK) {
                std::lock_guard lock(wait_state->mutex);
                wait_state->failed = true;
                wait_state->error = err;
                wait_state->cv.notify_all();
            }
        });
    std::unique_lock lock(wait_state->mutex);
    const auto done = [&wait_state] {
        return wait_state->remaining == 0 || wait_state->failed;
    };
    if (timeout_ms == 0) {
        wait_state->cv.wait(lock, done);
    } else if (!wait_state->cv.wait_for(
                   lock, std::chrono::milliseconds(timeout_ms), done)) {
        LOG(ERROR) << "RestoreFromStandbySnapshot: repair batch not "
                      "durable within "
                   << timeout_ms << "ms, failing the restore";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (wait_state->failed) return tl::make_unexpected(wait_state->error);
    return {};
}

ObjectStore::JournalImage ObjectStore::DescribeCleanup(
    const ObjectMetadata& metadata, bool empty,
    const std::unordered_set<ReplicaID>& removed) {
    if (empty) return {OpType::REMOVE, {}};
    // A survivor can still be processing. In that case the post-image is
    // PUT_END with no live descriptors, not a removal of the entire key.
    auto image = DescribeRemoval(
        metadata, [&](const Replica& r) { return removed.contains(r.id()); });
    if (image.type == OpType::REMOVE)
        return {OpType::PUT_END,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata, {})};
    return image;
}

ObjectStore::JournalImage ObjectStore::DescribeRemoval(
    const ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& remove) {
    std::vector<Replica::Descriptor> remaining;
    for (const auto& replica : metadata.GetAllReplicas()) {
        // An unmounted allocator has no endpoint to replay on the standby.
        if (replica.is_completed() && !remove(replica) &&
            !(replica.is_memory_replica() &&
              replica.has_invalid_mem_handle())) {
            remaining.push_back(replica.get_descriptor());
        }
    }
    if (remaining.empty()) return {OpType::REMOVE, {}};
    return {OpType::PUT_END, SerializeMetadataForOpLogFromReplicaDescriptors(
                                 metadata, remaining)};
}

std::string ObjectStore::SerializeMetadataForOpLog(
    const ObjectMetadata& metadata) {
    const auto all_replicas = metadata.GetAllReplicas();
    std::vector<Replica::Descriptor> replicas;
    replicas.reserve(all_replicas.size());
    for (const auto& replica : all_replicas) {
        replicas.push_back(replica.get_descriptor());
    }
    return SerializeMetadataForOpLogFromReplicaDescriptors(metadata, replicas);
}

std::string ObjectStore::SerializeMetadataForOpLogFromReplicaDescriptors(
    const ObjectMetadata& metadata,
    const std::vector<Replica::Descriptor>& replicas,
    const std::optional<uint64_t>* checksum) {
    // Leases are not serialized: a standby does not evict, and a promoted
    // primary grants fresh leases instead of restoring old ones.
    MetadataPayload payload;
    payload.client_id = metadata.client_id;
    payload.size = metadata.TotalLength();
    payload.replicas = replicas;
    payload.group_id = metadata.group_id;
    payload.session_id = metadata.session_id;
    payload.data_type = metadata.data_type;
    payload.hard_pinned = metadata.IsHardPinned();
    payload.object_checksum =
        checksum ? *checksum : metadata.GetPart(0).checksum();
    if (checksum && metadata.pending_session_tag) {
        for (const auto& replica : replicas) {
            if (replica.status == ReplicaStatus::COMPLETE &&
                metadata.pending_session_tag->eligible_replica_ids.contains(
                    replica.id)) {
                payload.session_id = metadata.pending_session_tag->session_id;
                break;
            }
        }
    }
    payload.residency_affinity_id = metadata.residency_affinity_id;
    payload.kv_cache_kind = metadata.kv_cache_kind;
    auto result = struct_pack::serialize(payload);
    return std::string(result.begin(), result.end());
}

}  // namespace mooncake
