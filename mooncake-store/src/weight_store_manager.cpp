#include "weight_store_manager.h"
#include "weight_residency_planner.h"

#include "master_metric_manager.h"

#include <chrono>
#include <algorithm>
#include <condition_variable>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <unordered_set>

#include <glog/logging.h>

namespace mooncake {
namespace {

uint64_t WeightNowMs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

template <typename T, typename Publish>
WeightMetadataStore::Result<T> PersistAndPublish(
    WeightStoreBackend& backend, OpType type, const std::string& tenant_id,
    const std::string& key, const std::string& payload,
    const std::string& error_context, Publish publish) {
    struct Completion {
        std::mutex mutex;
        std::condition_variable cv;
        std::optional<WeightMetadataStore::Result<T>> result;
    };
    auto completion = std::make_shared<Completion>();
    auto persisted = backend.AppendOpLogWithDurableFinalize(
        type, tenant_id, key, payload,
        [completion, error_context,
         publish](const WeightStoreBackend::DurableResult& durable_entry) {
            // Arbitrate terminal callbacks and publish under the same lock.
            std::lock_guard lock(completion->mutex);
            if (completion->result.has_value()) {
                return;
            }
            if (!durable_entry) {
                LOG(ERROR) << "Failed to durably persist " << error_context
                           << ", error="
                           << static_cast<int>(durable_entry.error());
                completion->result = tl::make_unexpected(
                    WeightManagementError::DURABILITY_FAILED);
            } else {
                completion->result = publish(*durable_entry);
            }
            completion->cv.notify_all();
        });
    if (!persisted) {
        if (!error_context.empty()) {
            LOG(ERROR) << "Failed to persist " << error_context
                       << ", error=" << static_cast<int>(persisted.error());
        }
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }

    std::unique_lock lock(completion->mutex);
    completion->cv.wait(lock, [&] { return completion->result.has_value(); });
    return std::move(*completion->result);
}

}  // namespace

WeightStoreManager::ImportWriteGuard::~ImportWriteGuard() {
    if (activity_) {
        std::lock_guard lock(activity_->mutex);
        --activity_->in_flight;
        if (accepted_) {
            activity_->last_write_ms =
                std::max(activity_->last_write_ms, WeightNowMs());
        }
    }
}

std::shared_ptr<WeightStoreManager::ImportActivity>
WeightStoreManager::FindImportActivity(const TenantId& tenant,
                                       const std::string& group) {
    if (group.empty()) {
        return {};
    }
    std::lock_guard lock(import_activity_mutex_);
    const auto entry = import_activity_.find(tenant.MakeScopedKey(group));
    return entry == import_activity_.end() ? nullptr : entry->second;
}

tl::expected<WeightStoreManager::ImportWriteGuard, ErrorCode>
WeightStoreManager::TrackImportWrite(const TenantId& tenant,
                                     const std::string& group) {
    auto activity = FindImportActivity(tenant, group);
    if (!activity) {
        return ImportWriteGuard{};
    }
    std::lock_guard lock(activity->mutex);
    if (activity->closing) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    ++activity->in_flight;
    return ImportWriteGuard(std::move(activity));
}

void WeightStoreManager::RecordImportWrite(const TenantId& tenant,
                                           const std::string& group) {
    auto write = TrackImportWrite(tenant, group);
    if (write) {
        write->Accept();
    }
}

WeightMetadataStore::Result<std::shared_ptr<WeightStoreManager::ImportActivity>>
WeightStoreManager::PrepareImportActivity(
    const WeightRevisionMetadata& metadata) const {
    if (!ValidateWeightRevisionMetadata(metadata).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    if (metadata.availability == WeightAvailabilityState::IMPORTING &&
        metadata.policy.preferred_residency != WeightResidencyState::HOT &&
        metadata.import_layout.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    auto activity = std::make_shared<ImportActivity>();
    activity->last_write_ms = WeightNowMs();
    activity->closing =
        metadata.availability == WeightAvailabilityState::DELETING;
    activity->manifest_key = MakeWeightManifestKey(metadata.identity);
    activity->preferred_residency = metadata.policy.preferred_residency;
    std::map<std::string, uint64_t> affinity_bytes;
    for (const auto& entry : metadata.import_layout) {
        activity->layout.emplace(entry.key, entry);
        affinity_bytes[entry.affinity_id] += entry.size;
    }
    if (!activity->closing &&
        metadata.policy.preferred_residency == WeightResidencyState::MIXED &&
        !metadata.import_layout.empty()) {
        std::vector<WeightAffinityUnit> units;
        for (const auto& [affinity_id, bytes] : affinity_bytes) {
            units.push_back({affinity_id, bytes});
        }
        auto plan =
            PlanMixedWeightResidency(units, metadata.policy.mixed_hot_ratio);
        if (!plan) return tl::make_unexpected(plan.error());
        activity->hot_affinities.insert(plan->hot_affinity_ids.begin(),
                                        plan->hot_affinity_ids.end());
    } else if (metadata.policy.preferred_residency ==
               WeightResidencyState::HOT) {
        for (const auto& [affinity_id, bytes] : affinity_bytes) {
            activity->hot_affinities.insert(affinity_id);
        }
    }
    return activity;
}

tl::expected<WeightResidencyState, ErrorCode>
WeightStoreManager::ResolveImportMemberTier(
    const TenantId& tenant, const std::string& group, const std::string& key,
    uint64_t size, const std::string& affinity_id, ObjectDataType data_type) {
    if (!weight_metadata_.IsManagedGroup(group))
        return WeightResidencyState::HOT;
    auto activity = FindImportActivity(tenant, group);
    if (!activity) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::lock_guard lock(activity->mutex);
    if (activity->closing) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (key == activity->manifest_key) {
        if (data_type == ObjectDataType::METADATA && affinity_id.empty()) {
            return WeightResidencyState::HOT;
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (data_type != ObjectDataType::WEIGHT) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (activity->layout.empty()) {
        if (activity->preferred_residency == WeightResidencyState::HOT) {
            return WeightResidencyState::HOT;
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto entry = activity->layout.find(key);
    if (entry == activity->layout.end() || entry->second.size != size ||
        entry->second.affinity_id != affinity_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return activity->hot_affinities.contains(affinity_id)
               ? WeightResidencyState::HOT
               : WeightResidencyState::COLD;
}

WeightMetadataStore::Result<void> WeightStoreManager::RestoreSnapshot(
    const WeightMetadataSnapshot& snapshot) {
    decltype(import_activity_) activities;
    // Build the same immutable plan before publishing the restored registry.
    for (const auto& metadata : snapshot.metadata) {
        if (metadata.availability == WeightAvailabilityState::IMPORTING ||
            metadata.availability == WeightAvailabilityState::DELETING) {
            auto activity = PrepareImportActivity(metadata);
            if (!activity) return tl::make_unexpected(activity.error());
            activities[TenantId(metadata.identity.tenant_id)
                           .MakeScopedKey(metadata.manifest.payload_group_id)] =
                std::move(*activity);
        }
    }
    auto restored = weight_metadata_.RestoreSnapshot(snapshot);
    if (!restored) return restored;
    // Local write activity starts a fresh observation window after failover.
    std::lock_guard lock(import_activity_mutex_);
    import_activity_.swap(activities);
    return {};
}

void WeightStoreManager::Clear() {
    weight_metadata_.Clear();
    std::lock_guard lock(import_activity_mutex_);
    import_activity_.clear();
}

WeightStoreManager::WeightStoreManager(WeightStoreBackend& backend,
                                       WeightStoragePolicy policy,
                                       uint64_t migration_cooldown_ms,
                                       uint64_t migration_max_members_per_round,
                                       uint64_t migration_max_bytes_per_round)
    : backend_(backend),
      default_weight_storage_policy_(std::move(policy)),
      weight_migration_cooldown_ms_(migration_cooldown_ms),
      weight_migration_max_members_per_round_(migration_max_members_per_round),
      weight_migration_max_bytes_per_round_(migration_max_bytes_per_round) {
    if (weight_migration_max_members_per_round_ == 0 ||
        weight_migration_max_bytes_per_round_ == 0) {
        throw std::invalid_argument(
            "Weight migration batch limits must be positive");
    }
    const auto validation =
        ValidateWeightStoragePolicy(default_weight_storage_policy_);
    if (!validation.ok()) {
        throw std::invalid_argument("Invalid default weight storage policy: " +
                                    validation.message());
    }
}

std::unique_lock<std::mutex> WeightStoreManager::LockGroup(
    const WeightRevisionIdentity& identity) {
    const auto key = TenantId(identity.tenant_id)
                         .MakeScopedKey(MakeWeightPayloadGroupId(identity));
    return std::unique_lock(
        group_locks_[std::hash<std::string>{}(key) % group_locks_.size()]);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::BeginWeightImport(const BeginWeightImportRequest& request) {
    auto normalized = request;
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (!backend_.IsTenantSupported(request.identity.tenant_id) ||
        canonical_group.empty() ||
        (!request.payload_group_id.empty() &&
         request.payload_group_id != canonical_group)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    normalized.payload_group_id = canonical_group;
    if (!normalized.policy.has_value()) {
        normalized.policy = default_weight_storage_policy_;
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(request.identity));
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto mutation = weight_metadata_.PrepareBeginImport(normalized, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    return PersistAndPublishWeightImport(*mutation);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::CommitWeightImport(
    const CommitWeightImportRequest& request) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty() || request.expected_metadata_generation == 0 ||
        !ValidateWeightManifestReference(request.manifest).ok() ||
        request.manifest.payload_group_id != canonical_group) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(request.identity));
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());

    auto current = weight_metadata_.Get(request.identity, now_ms);
    if (!current) return tl::make_unexpected(current.error());
    if (current->metadata.availability != WeightAvailabilityState::IMPORTING) {
        auto mutation = weight_metadata_.PrepareCommitImport(request, now_ms);
        if (!mutation) return tl::make_unexpected(mutation.error());
        return PersistAndPublishWeightMutation(*mutation);
    }
    if (current->metadata.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    auto validation = ValidateWeightGroupForCommit(request, current->metadata);
    if (!validation) {
        return tl::make_unexpected(validation.error());
    }

    auto mutation =
        weight_metadata_.PrepareCommitImport(request, now_ms, *validation);
    if (!mutation) return tl::make_unexpected(mutation.error());
    auto members = backend_.SnapshotWeightGroup(
        request.identity, current->metadata.manifest.payload_group_id);
    if (!members) return tl::make_unexpected(members.error());
    for (const auto& member : *members) {
        mutation->next->committed_cold_replicas.insert(
            mutation->next->committed_cold_replicas.end(),
            member.cold_replicas.begin(), member.cold_replicas.end());
    }
    auto committed = PersistAndPublishWeightMutation(*mutation);
    if (committed) {
        std::lock_guard lock(import_activity_mutex_);
        import_activity_.erase(
            TenantId(request.identity.tenant_id)
                .MakeScopedKey(committed->manifest.payload_group_id));
    }
    return committed;
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::ReattachColdReplica(
    const WeightRevisionIdentity& identity, uint64_t reservation,
    const std::pair<uint64_t, uint64_t>& expected_current_owner,
    const std::pair<uint64_t, uint64_t>& new_owner) {
    auto mutation = weight_metadata_.PrepareReattachColdReplica(
        identity, reservation, expected_current_owner, new_owner,
        WeightNowMs());
    if (!mutation) return tl::make_unexpected(mutation.error());
    return PersistAndPublishWeightMutation(*mutation);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::AbortWeightImport(const AbortWeightImportRequest& request) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(request.identity));
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto mutation = weight_metadata_.PrepareAbortImport(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    auto aborted = PersistAndPublishWeightMutation(*mutation);
    if (aborted) {
        auto activity = FindImportActivity(TenantId(request.identity.tenant_id),
                                           aborted->manifest.payload_group_id);
        if (activity) {
            std::lock_guard lock(activity->mutex);
            activity->closing = true;
        }
    }
    return aborted;
}

WeightMetadataStore::Result<WeightRevisionView>
WeightStoreManager::GetWeightRevision(
    const GetWeightRevisionRequest& request) const {
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    return weight_metadata_.Get(request.identity, now_ms);
}

WeightMetadataStore::Result<ListWeightRevisionsResponse>
WeightStoreManager::ListWeightRevisions(
    const ListWeightRevisionsRequest& request) const {
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    return weight_metadata_.List(request, now_ms);
}

WeightMetadataStore::Result<WeightResidencyObservation>
WeightStoreManager::ValidateWeightGroupForCommit(
    const CommitWeightImportRequest& request,
    const WeightRevisionMetadata& importing) const {
    const auto expected_manifest_key = MakeWeightManifestKey(request.identity);
    if (request.manifest.manifest_key != expected_manifest_key) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }

    auto members = backend_.SnapshotWeightGroup(
        request.identity, request.manifest.payload_group_id);
    if (!members) {
        return tl::make_unexpected(members.error());
    }
    if (members->size() != request.manifest.payload_count + 1) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }

    auto activity = PrepareImportActivity(importing);
    if (!activity) return tl::make_unexpected(activity.error());
    bool preferred_placement_satisfied = true;
    uint64_t hot_bytes = 0;
    bool found_manifest = false;
    uint64_t logical_bytes = 0;
    std::unordered_set<std::string> affinity_ids;
    std::vector<std::string> payload_keys;
    payload_keys.reserve(request.manifest.payload_count);
    std::vector<WeightAffinityMappingEntry> affinity_mapping;
    for (const auto& member : *members) {
        if (!member.readable) {
            return tl::make_unexpected(WeightManagementError::NOT_READY);
        }
        if (member.key == request.manifest.manifest_key) {
            if (found_manifest ||
                member.data_type != ObjectDataType::METADATA) {
                return tl::make_unexpected(WeightManagementError::CONFLICT);
            }
            if (!member.has_memory) {
                return tl::make_unexpected(WeightManagementError::NOT_READY);
            }
            found_manifest = true;
            continue;
        }
        if (member.data_type != ObjectDataType::WEIGHT ||
            member.residency_affinity_id.empty() ||
            member.size >
                std::numeric_limits<uint64_t>::max() - logical_bytes) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
        logical_bytes += member.size;
        if (member.has_memory) hot_bytes += member.size;
        const bool should_be_hot =
            (*activity)->layout.empty() ||
            (*activity)->hot_affinities.contains(member.residency_affinity_id);
        preferred_placement_satisfied =
            preferred_placement_satisfied &&
            (should_be_hot ? member.has_memory
                           : (member.has_cold && !member.has_memory));
        affinity_ids.insert(member.residency_affinity_id);
        payload_keys.push_back(member.key);
        affinity_mapping.push_back(
            {member.key, member.size, member.residency_affinity_id});
    }
    if (!found_manifest) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (logical_bytes != request.manifest.logical_bytes ||
        affinity_ids.size() != importing.affinity_count ||
        ComputeWeightAffinityMappingSha256(affinity_mapping) !=
            importing.affinity_digest ||
        payload_keys.size() != request.manifest.payload_count ||
        ComputeWeightPayloadKeysSha256(payload_keys) !=
            request.manifest.payload_keys_sha256) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    const double ratio =
        static_cast<double>(hot_bytes) / static_cast<double>(logical_bytes);
    return WeightResidencyObservation{
        .residency = ratio == 1.0   ? WeightResidencyState::HOT
                     : ratio == 0.0 ? WeightResidencyState::COLD
                                    : WeightResidencyState::MIXED,
        .hot_ratio = ratio,
        .preferred_placement_satisfied = preferred_placement_satisfied,
    };
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::PersistAndPublishWeightImport(
    const WeightMetadataMutation& mutation) {
    auto activity = PrepareImportActivity(*mutation.next);
    if (!activity) return tl::make_unexpected(activity.error());
    auto importing = PersistAndPublishWeightMutation(mutation);
    if (importing && !mutation.no_op) {
        std::lock_guard lock(import_activity_mutex_);
        import_activity_[TenantId(importing->identity.tenant_id)
                             .MakeScopedKey(
                                 importing->manifest.payload_group_id)] =
            std::move(*activity);
    }
    return importing;
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::PersistAndPublishWeightMutation(
    const WeightMetadataMutation& mutation) {
    std::shared_lock mutation_lock(mutation_mutex_);
    if (!mutation.no_op && !backend_.CanPublishWeightMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    if (mutation.no_op || !backend_.IsOpLogEnabled()) {
        return weight_metadata_.Publish(mutation);
    }

    OpType type;
    std::string payload;
    if (mutation.kind == WeightMetadataMutationKind::UPSERT &&
        mutation.next.has_value()) {
        type = OpType::WEIGHT_METADATA_UPSERT;
        const auto encoded = struct_pack::serialize(WeightMetadataUpsertOp{
            .metadata = *mutation.next,
            .operation = mutation.operation,
        });
        payload.assign(encoded.begin(), encoded.end());
    } else if (mutation.previous.has_value()) {
        type = OpType::WEIGHT_METADATA_DELETE;
        WeightMetadataDeleteOp deletion{
            .identity = mutation.identity,
            .metadata_generation = mutation.previous->metadata_generation,
        };
        const auto encoded = struct_pack::serialize(deletion);
        payload.assign(encoded.begin(), encoded.end());
    } else {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    const auto key = MakeWeightRevisionMetadataKey(mutation.identity);
    return PersistAndPublish<WeightRevisionMetadata>(
        backend_, type, mutation.identity.tenant_id, key, payload,
        "weight metadata mutation, key=" + key,
        [this, mutation](const OpLogEntry& durable_entry) {
            auto result = weight_metadata_.Publish(mutation);
            if (!result) {
                LOG(ERROR) << "Failed to publish durable weight metadata "
                              "mutation, sequence_id="
                           << durable_entry.sequence_id
                           << ", key=" << durable_entry.object_key
                           << ", error=" << static_cast<int>(result.error());
            }
            return result;
        });
}

WeightMetadataStore::Result<WeightRevisionLease>
WeightStoreManager::AcquireWeightRevisionLease(
    const AcquireWeightRevisionLeaseRequest& request) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(request.identity));
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto mutation = weight_metadata_.PrepareAcquireLease(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    if (mutation->no_op) {
        return PersistAndPublishWeightLeaseMutation(*mutation);
    }
    auto current = weight_metadata_.Get(request.identity, now_ms);
    if (!weight_metadata_.IsWeightRevisionMutationFenced(request.identity) &&
        current &&
        current->metadata.metadata_generation ==
            request.expected_metadata_generation) {
        auto target = PlanAutomaticWeightMigration(
            current->metadata, current->active_lease_count,
            WeightAutoMigrationSignal::ACCESS, now_ms,
            weight_migration_cooldown_ms_);
        if (target.has_value()) {
            auto started = StartWeightResidencyOperationLocked(
                StartWeightResidencyOperationRequest{
                    .identity = request.identity,
                    .expected_metadata_generation =
                        current->metadata.metadata_generation,
                    .target_residency = target->residency,
                    .mixed_hot_ratio = target->mixed_hot_ratio,
                },
                now_ms);
            if (!started) {
                return tl::make_unexpected(started.error());
            }
            mutation->next->fenced_metadata_generation =
                started->fenced_metadata_generation;
        }
    }
    return PersistAndPublishWeightLeaseMutation(*mutation);
}

WeightMetadataStore::Result<WeightRevisionLease>
WeightStoreManager::RenewWeightRevisionLease(
    const RenewWeightRevisionLeaseRequest& request) {
    auto current_lease = weight_metadata_.GetLease(request.lease_id);
    if (!current_lease) {
        return tl::make_unexpected(current_lease.error());
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(current_lease->identity));
    const auto canonical_group =
        MakeWeightPayloadGroupId(current_lease->identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto group_operation_lock =
        LockGroup(current_lease->identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto mutation = weight_metadata_.PrepareRenewLease(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    return PersistAndPublishWeightLeaseMutation(*mutation);
}

WeightMetadataStore::Result<void>
WeightStoreManager::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request) {
    auto mutation = weight_metadata_.PrepareReleaseLease(request);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    std::unique_lock<std::mutex> operation_lock;
    if (!mutation->no_op) {
        const auto canonical_group =
            MakeWeightPayloadGroupId(mutation->previous->identity);
        if (canonical_group.empty()) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
        operation_lock = LockGroup(mutation->previous->identity);
        mutation = weight_metadata_.PrepareReleaseLease(request);
        if (!mutation) {
            return tl::make_unexpected(mutation.error());
        }
    }
    auto released = PersistAndPublishWeightLeaseMutation(*mutation);
    if (!released) {
        return tl::make_unexpected(released.error());
    }
    return {};
}

WeightMetadataStore::Result<WeightRevisionLease>
WeightStoreManager::PersistAndPublishWeightLeaseMutation(
    const WeightLeaseMutation& mutation) {
    std::shared_lock mutation_lock(mutation_mutex_);
    if (!mutation.no_op && !backend_.CanPublishWeightMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    if (mutation.no_op || !backend_.IsOpLogEnabled()) {
        return weight_metadata_.Publish(mutation);
    }

    OpType type;
    std::string tenant_id;
    std::string payload;
    if (mutation.kind == WeightMetadataMutationKind::UPSERT) {
        if (!mutation.next.has_value() ||
            !mutation.last_accessed_at_ms.has_value()) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
        type = OpType::WEIGHT_LEASE_UPSERT;
        tenant_id = mutation.next->identity.tenant_id;
        const auto encoded = struct_pack::serialize(WeightLeaseUpsertOp{
            .lease = *mutation.next,
            .last_accessed_at_ms = *mutation.last_accessed_at_ms,
        });
        payload.assign(encoded.begin(), encoded.end());
    } else if (mutation.kind == WeightMetadataMutationKind::ERASE &&
               mutation.previous.has_value()) {
        type = OpType::WEIGHT_LEASE_DELETE;
        tenant_id = mutation.previous->identity.tenant_id;
        WeightLeaseDeleteOp deletion{
            .lease_id = mutation.lease_id,
            .identity = mutation.previous->identity,
            .fenced_metadata_generation =
                mutation.previous->fenced_metadata_generation,
        };
        const auto encoded = struct_pack::serialize(deletion);
        payload.assign(encoded.begin(), encoded.end());
    } else {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    return PersistAndPublish<WeightRevisionLease>(
        backend_, type, tenant_id,
        MakeWeightLeaseMetadataKey(mutation.lease_id), payload,
        "weight lease mutation, lease_id=" + std::to_string(mutation.lease_id),
        [this, mutation](const OpLogEntry& durable_entry) {
            auto result = weight_metadata_.Publish(mutation);
            if (!result) {
                LOG(ERROR) << "Failed to publish durable weight lease "
                              "mutation, sequence_id="
                           << durable_entry.sequence_id
                           << ", lease_id=" << mutation.lease_id
                           << ", error=" << static_cast<int>(result.error());
            }
            return result;
        });
}

WeightMetadataStore::Result<WeightResidencyOperation>
WeightStoreManager::StartWeightResidencyOperation(
    const StartWeightResidencyOperationRequest& request) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(request.identity));
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    return StartWeightResidencyOperationLocked(request, now_ms);
}

WeightMetadataStore::Result<WeightResidencyOperation>
WeightStoreManager::StartWeightResidencyOperationLocked(
    const StartWeightResidencyOperationRequest& request, uint64_t now_ms) {
    auto mutation = weight_metadata_.PrepareStartOperation(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    if (!mutation->no_op) {
        auto members = backend_.SnapshotWeightGroup(
            request.identity,
            mutation->metadata.next->manifest.payload_group_id);
        if (!members ||
            members->size() !=
                mutation->metadata.next->manifest.payload_count + 1) {
            return tl::make_unexpected(WeightManagementError::NOT_READY);
        }
        if (request.target_residency == WeightResidencyState::MIXED) {
            std::map<std::string, uint64_t> affinity_bytes;
            for (const auto& member : *members) {
                if (member.data_type == ObjectDataType::WEIGHT) {
                    affinity_bytes[member.residency_affinity_id] += member.size;
                }
            }
            std::vector<WeightAffinityUnit> units;
            units.reserve(affinity_bytes.size());
            for (const auto& [affinity_id, logical_bytes] : affinity_bytes) {
                units.push_back(WeightAffinityUnit{
                    .affinity_id = affinity_id,
                    .logical_bytes = logical_bytes,
                });
            }
            auto plan =
                PlanMixedWeightResidency(units, *request.mixed_hot_ratio);
            if (!plan) {
                return tl::make_unexpected(plan.error());
            }
        }
    }
    return PersistAndPublishWeightOperationMutation(*mutation);
}

WeightMetadataStore::Result<WeightResidencyOperation>
WeightStoreManager::QueryWeightOperation(
    const QueryWeightOperationRequest& request) const {
    if (request.tenant_id.empty() || !TenantId(request.tenant_id).IsValid()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    auto operation = weight_metadata_.QueryOperation(request.operation_id);
    if (!operation || operation->identity.tenant_id == request.tenant_id) {
        return operation;
    }
    return tl::make_unexpected(WeightManagementError::NOT_FOUND);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::ReconcileWeightRevision(
    const ReconcileWeightRevisionRequest& request) {
    return ReconcileWeightRevisionBounded(request, nullptr);
}

void WeightStoreManager::ForgetReconciliationCursor(
    const WeightRevisionIdentity& identity) {
    std::lock_guard lock(member_cursor_mutex_);
    member_cursors_.erase(MakeWeightRevisionMetadataKey(identity));
}

WeightMetadataStore::Result<void> WeightStoreManager::RemoveWeightMembers(
    const WeightRevisionMetadata& revision, size_t* member_budget) {
    const TenantId tenant_id(revision.identity.tenant_id);
    auto keys = backend_.GetGroupMemberKeys(tenant_id,
                                            revision.manifest.payload_group_id);
    const auto manifest_key = revision.manifest.manifest_key.empty()
                                  ? MakeWeightManifestKey(revision.identity)
                                  : revision.manifest.manifest_key;
    std::sort(keys.begin(), keys.end(), [&](const auto& lhs, const auto& rhs) {
        if ((lhs == manifest_key) != (rhs == manifest_key)) {
            return rhs == manifest_key;
        }
        return lhs < rhs;
    });
    for (const auto& key : keys) {
        if (member_budget) {
            if (*member_budget == 0) {
                break;
            }
            --*member_budget;
        }
        auto removed = backend_.RemoveObject(key, tenant_id, true, true);
        if (!removed && removed.error() != ErrorCode::OBJECT_NOT_FOUND) {
            // Keep the manifest until every payload removal has succeeded.
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    return {};
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::ReconcileWeightRevisionBounded(
    const ReconcileWeightRevisionRequest& request, size_t* member_budget) {
    auto lineage_lock = LockLineage(ToWeightLineageIdentity(request.identity));
    return ReconcileWeightRevisionInternal(request, member_budget);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::ReconcileWeightRevisionInternal(
    const ReconcileWeightRevisionRequest& request, size_t* member_budget) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto view = weight_metadata_.Get(request.identity, now_ms);
    if (!view) {
        return tl::make_unexpected(view.error());
    }
    const auto current = view->metadata;
    if (current.availability == WeightAvailabilityState::DELETED) {
        ForgetReconciliationCursor(current.identity);
        return current;
    }
    if (current.availability == WeightAvailabilityState::DELETING) {
        auto removed = RemoveWeightMembers(current, member_budget);
        if (!removed) {
            return tl::make_unexpected(removed.error());
        }
    }
    std::optional<WeightResidencyOperation> active_operation;
    if (current.operation_id.has_value()) {
        auto operation = weight_metadata_.QueryOperation(*current.operation_id);
        if (!operation) {
            return tl::make_unexpected(operation.error());
        }
        active_operation = *operation;
    }

    auto members = backend_.SnapshotWeightGroup(
        request.identity, current.manifest.payload_group_id);
    bool absent =
        !members && members.error() == WeightManagementError::NOT_FOUND;
    if (!members && !absent) {
        return tl::make_unexpected(members.error());
    }

    if (current.availability == WeightAvailabilityState::DELETING) {
        if (!absent) {
            return current;
        }
        auto mutation = weight_metadata_.PrepareFinishDelete(
            current.identity, current.metadata_generation, now_ms);
        if (!mutation) {
            return tl::make_unexpected(mutation.error());
        }
        auto deleted = PersistAndPublishWeightMutation(*mutation);
        if (deleted) {
            ForgetReconciliationCursor(current.identity);
            std::lock_guard lock(import_activity_mutex_);
            import_activity_.erase(
                TenantId(current.identity.tenant_id)
                    .MakeScopedKey(current.manifest.payload_group_id));
        }
        return deleted;
    }

    struct AffinityObservation {
        uint64_t logical_bytes{0};
        bool all_memory{true};
        bool all_cold{true};
        bool all_have_cold{true};
    };
    auto aggregate_affinities = [](const auto& member_snapshots) {
        std::map<std::string, AffinityObservation> affinities;
        for (const auto& member : member_snapshots) {
            if (member.data_type != ObjectDataType::WEIGHT) {
                continue;
            }
            auto& affinity = affinities[member.residency_affinity_id];
            affinity.logical_bytes += member.size;
            affinity.all_memory = affinity.all_memory && member.has_memory;
            affinity.all_cold =
                affinity.all_cold && member.has_cold && !member.has_memory;
            affinity.all_have_cold = affinity.all_have_cold && member.has_cold;
        }
        return affinities;
    };

    bool complete = false;
    bool payload_layout_complete = false;
    bool any_payload_readable = false;
    double observed_hot_ratio = 0.0;
    std::map<std::string, AffinityObservation> affinities;
    // Observe before planning, then refresh after migration changes replicas.
    // Missing members must not turn a partial layout into a new mixed plan.
    auto observe_members = [&] {
        complete =
            !absent && members->size() == current.manifest.payload_count + 1;
        bool layout_valid = complete;
        bool manifest_present = false;
        bool manifest_found = false;
        any_payload_readable = false;
        uint64_t logical_bytes = 0;
        uint64_t hot_bytes = 0;
        std::vector<std::string> payload_keys;
        if (!absent) {
            for (const auto& member : *members) {
                complete = complete && member.readable;
                if (member.key == current.manifest.manifest_key &&
                    member.data_type == ObjectDataType::METADATA) {
                    manifest_present = true;
                    manifest_found = member.readable && member.has_memory;
                } else if (member.data_type == ObjectDataType::WEIGHT &&
                           member.size <= std::numeric_limits<uint64_t>::max() -
                                              logical_bytes) {
                    logical_bytes += member.size;
                    payload_keys.push_back(member.key);
                    any_payload_readable =
                        any_payload_readable || member.readable;
                    if (member.readable && member.has_memory) {
                        hot_bytes += member.size;
                    }
                } else {
                    complete = false;
                    layout_valid = false;
                }
            }
        }
        payload_layout_complete =
            layout_valid && manifest_present &&
            payload_keys.size() == current.manifest.payload_count &&
            logical_bytes == current.manifest.logical_bytes &&
            ComputeWeightPayloadKeysSha256(payload_keys) ==
                current.manifest.payload_keys_sha256;
        affinities = absent ? std::map<std::string, AffinityObservation>{}
                            : aggregate_affinities(*members);
        payload_layout_complete = payload_layout_complete &&
                                  !affinities.contains("") &&
                                  affinities.size() == current.affinity_count;
        complete = complete && manifest_found && payload_layout_complete;
        observed_hot_ratio =
            current.manifest.logical_bytes == 0
                ? 0.0
                : static_cast<double>(hot_bytes) /
                      static_cast<double>(current.manifest.logical_bytes);
    };
    observe_members();

    std::set<std::string> hot_affinities;
    bool offload_failed = false;
    bool promotion_failed = false;
    auto observe_promotion = [&](PromotionQueueResult result) {
        promotion_failed =
            (result != PromotionQueueResult::kQueued &&
             result != PromotionQueueResult::kAlreadyInFlight &&
             result != PromotionQueueResult::kMemoryReplicaPresent) ||
            promotion_failed;
    };
    if (active_operation.has_value() && !absent &&
        (active_operation->target_residency != WeightResidencyState::MIXED ||
         payload_layout_complete) &&
        active_operation->kind == WeightOperationKind::MIGRATING) {
        if (active_operation->target_residency == WeightResidencyState::HOT) {
            for (const auto& [affinity_id, affinity] : affinities) {
                static_cast<void>(affinity);
                hot_affinities.insert(affinity_id);
            }
        } else if (active_operation->target_residency ==
                   WeightResidencyState::MIXED) {
            std::vector<WeightAffinityUnit> units;
            units.reserve(affinities.size());
            for (const auto& [affinity_id, affinity] : affinities) {
                units.push_back(WeightAffinityUnit{
                    .affinity_id = affinity_id,
                    .logical_bytes = affinity.logical_bytes,
                });
            }
            auto plan = PlanMixedWeightResidency(
                units, *active_operation->target_hot_ratio);
            if (!plan) {
                return tl::make_unexpected(plan.error());
            }
            hot_affinities.insert(plan->hot_affinity_ids.begin(),
                                  plan->hot_affinity_ids.end());
        }

        const TenantId tenant_id(current.identity.tenant_id);
        const auto manifest = std::find_if(
            members->begin(), members->end(), [&](const auto& member) {
                return member.key == current.manifest.manifest_key &&
                       member.data_type == ObjectDataType::METADATA;
            });
        if (manifest != members->end() && !manifest->has_memory &&
            (!member_budget || *member_budget > 0)) {
            if (member_budget) --*member_budget;
            const auto result =
                backend_.PromoteWeightObject(tenant_id, manifest->key);
            observe_promotion(result);
            VLOG(1) << "weight_manifest_promotion key=" << manifest->key
                    << " result=" << static_cast<int>(result);
        }

        uint64_t scheduled_members = 0;
        uint64_t scheduled_bytes = 0;
        auto reserve_member = [&](uint64_t bytes) {
            if ((member_budget && *member_budget == 0) ||
                scheduled_members >= weight_migration_max_members_per_round_) {
                return false;
            }
            if (scheduled_members != 0 &&
                (scheduled_bytes >= weight_migration_max_bytes_per_round_ ||
                 bytes >
                     weight_migration_max_bytes_per_round_ - scheduled_bytes)) {
                return false;
            }
            ++scheduled_members;
            scheduled_bytes +=
                std::min(bytes, weight_migration_max_bytes_per_round_);
            if (member_budget) --*member_budget;
            return true;
        };

        std::vector<std::string> cold_eviction_candidates;
        std::vector<size_t> member_keys;
        for (size_t index = 0; index < members->size(); ++index) {
            if ((*members)[index].data_type == ObjectDataType::WEIGHT) {
                member_keys.push_back(index);
            }
        }
        std::sort(member_keys.begin(), member_keys.end(),
                  [&](size_t a, size_t b) {
                      return (*members)[a].key < (*members)[b].key;
                  });
        size_t start = 0;
        const auto cursor_key = MakeWeightRevisionMetadataKey(current.identity);
        if (!member_keys.empty()) {
            std::lock_guard lock(member_cursor_mutex_);
            start = member_cursors_[cursor_key] % member_keys.size();
        }
        for (size_t examined = 0; examined < member_keys.size(); ++examined) {
            const size_t index = (start + examined) % member_keys.size();
            const auto& member = (*members)[member_keys[index]];
            const auto& key = member.key;
            const auto& affinity_id = member.residency_affinity_id;
            const auto& affinity = affinities.at(affinity_id);
            const bool should_be_hot = hot_affinities.contains(affinity_id);
            if (should_be_hot ? member.has_memory
                              : (member.has_cold && !member.has_memory)) {
                continue;
            }
            if (!should_be_hot && member.has_cold &&
                (!affinity.all_have_cold || view->active_lease_count != 0)) {
                continue;
            }
            if (!reserve_member(member.size)) {
                break;
            }
            {
                std::lock_guard lock(member_cursor_mutex_);
                member_cursors_[cursor_key] = (index + 1) % member_keys.size();
            }
            if (should_be_hot) {
                const auto result =
                    backend_.PromoteWeightObject(tenant_id, key);
                observe_promotion(result);
                VLOG(1) << "weight_rehydrate_promotion key=" << key
                        << " result=" << static_cast<int>(result);
            } else if (!member.has_cold) {
                offload_failed =
                    !backend_.QueueManagedWeightMemberOffload(current, key) ||
                    offload_failed;
            } else if (affinity.all_have_cold &&
                       view->active_lease_count == 0) {
                // Every member must be durable before any memory is evicted.
                cold_eviction_candidates.push_back(key);
            }
        }
        if (!cold_eviction_candidates.empty()) {
            backend_.EvictManagedWeightMembersToCold(current,
                                                     cold_eviction_candidates);
        }

        members = backend_.SnapshotWeightGroup(
            request.identity, current.manifest.payload_group_id);
        absent =
            !members && members.error() == WeightManagementError::NOT_FOUND;
        if (!members && !absent) {
            return tl::make_unexpected(members.error());
        }
        observe_members();
    }

    const auto observed_residency =
        absent || !any_payload_readable
            ? WeightResidencyState::ABSENT
            : (observed_hot_ratio == 1.0
                   ? WeightResidencyState::HOT
                   : (observed_hot_ratio == 0.0 ? WeightResidencyState::COLD
                                                : WeightResidencyState::MIXED));

    if (active_operation.has_value()) {
        const auto& operation = *active_operation;
        uint64_t processed_units = 0;
        uint64_t processed_bytes = 0;
        std::string cursor;
        for (const auto& [affinity_id, affinity] : affinities) {
            if (operation.target_residency == WeightResidencyState::MIXED &&
                !payload_layout_complete) {
                break;
            }
            const bool should_be_hot =
                operation.target_residency == WeightResidencyState::HOT ||
                (operation.target_residency == WeightResidencyState::MIXED &&
                 hot_affinities.contains(affinity_id));
            const bool satisfied =
                should_be_hot ? affinity.all_memory : affinity.all_cold;
            if (satisfied) {
                ++processed_units;
                processed_bytes += affinity.logical_bytes;
                cursor = affinity_id;
            }
        }
        const bool operation_complete =
            complete && processed_units == operation.total_units &&
            processed_bytes == operation.total_bytes &&
            observed_residency == operation.target_residency;
        if (operation_complete) {
            auto mutation = weight_metadata_.PrepareFinishOperation(
                operation.operation_id, observed_residency, observed_hot_ratio,
                now_ms);
            if (!mutation) {
                return tl::make_unexpected(mutation.error());
            }
            auto& tokens = mutation->metadata.next->committed_cold_replicas;
            std::erase_if(tokens, [&](const auto& token) {
                return std::none_of(
                    members->begin(), members->end(), [&](const auto& member) {
                        return std::any_of(
                            member.cold_replicas.begin(),
                            member.cold_replicas.end(),
                            [&](const auto& replica) {
                                return replica.key == token.key &&
                                       replica.size == token.size &&
                                       replica.current_owner ==
                                           token.current_owner;
                            });
                    });
            });
            auto finished = PersistAndPublishWeightOperationMutation(*mutation);
            if (!finished) {
                return tl::make_unexpected(finished.error());
            }
            ForgetReconciliationCursor(current.identity);
            auto reconciled = weight_metadata_.Get(request.identity, now_ms);
            if (!reconciled) {
                return tl::make_unexpected(reconciled.error());
            }
            return reconciled->metadata;
        }
        // Progress is a high-water mark; current readability is reported
        // independently so lost replicas do not block availability updates.
        processed_units =
            std::max(operation.processed_units,
                     std::min(processed_units, operation.total_units));
        processed_bytes =
            std::max(operation.processed_bytes,
                     std::min(processed_bytes, operation.total_bytes));
        if (processed_units == operation.processed_units &&
            processed_bytes == operation.processed_bytes) {
            cursor = operation.cursor;
        }
        std::string message = offload_failed ? "cold replica write failed" : "";
        if (promotion_failed) {
            if (!message.empty()) message += "; ";
            message += "hot replica promotion failed";
        }
        auto progress = weight_metadata_.PrepareUpdateOperationProgress(
            operation.operation_id, processed_units, operation.total_units,
            processed_bytes, operation.total_bytes, std::move(cursor),
            std::move(message),
            complete ? WeightAvailabilityState::READY
                     : WeightAvailabilityState::DEGRADED,
            observed_residency, observed_hot_ratio, now_ms);
        if (!progress) {
            return tl::make_unexpected(progress.error());
        }
        auto published = PersistAndPublishWeightOperationMutation(*progress);
        if (!published) {
            return tl::make_unexpected(published.error());
        }
        auto reconciled = weight_metadata_.Get(request.identity, now_ms);
        if (!reconciled) {
            return tl::make_unexpected(reconciled.error());
        }
        return reconciled->metadata;
    }

    const auto availability = complete ? WeightAvailabilityState::READY
                                       : WeightAvailabilityState::DEGRADED;
    auto mutation = weight_metadata_.PrepareReconcile(
        current.identity, current.metadata_generation, availability,
        observed_residency, observed_hot_ratio, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    return PersistAndPublishWeightMutation(*mutation);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::DeleteWeightRevision(
    const DeleteWeightRevisionRequest& request) {
    auto lineage_lock = LockLineage(ToWeightLineageIdentity(request.identity));
    return DeleteWeightRevisionInternal(request, false);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::DeleteWeightRevisionInternal(
    const DeleteWeightRevisionRequest& request, bool allow_active_upsert,
    size_t* deletion_member_budget) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto mutation =
        weight_metadata_.PrepareDelete(request, now_ms, allow_active_upsert);
    std::optional<WeightOperationMutation> cancellation;
    if (!mutation && mutation.error() == WeightManagementError::BUSY) {
        auto cancelled = weight_metadata_.PrepareCancelOperationForDelete(
            request, now_ms, allow_active_upsert);
        if (!cancelled) {
            return tl::make_unexpected(cancelled.error());
        }
        cancellation = std::move(*cancelled);
        mutation = cancellation->metadata;
    } else if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    // Retire leases durably before publishing a state that cannot own leases.
    for (const auto& expired :
         weight_metadata_.PrepareExpireLeases(now_ms, request.identity)) {
        auto retired = PersistAndPublishWeightLeaseMutation(expired);
        if (!retired) {
            return tl::make_unexpected(retired.error());
        }
    }
    WeightMetadataStore::Result<WeightRevisionMetadata> deleting =
        tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    if (cancellation) {
        auto cancelled =
            PersistAndPublishWeightOperationMutation(*cancellation);
        if (!cancelled) {
            return tl::make_unexpected(cancelled.error());
        }
        deleting = *cancellation->metadata.next;
    } else {
        deleting = PersistAndPublishWeightMutation(*mutation);
    }
    if (!deleting) {
        return tl::make_unexpected(deleting.error());
    }

    size_t public_delete_budget = weight_migration_max_members_per_round_;
    auto* remaining_budget =
        deletion_member_budget ? deletion_member_budget : &public_delete_budget;
    auto removed = RemoveWeightMembers(*deleting, remaining_budget);
    if (!removed) {
        return tl::make_unexpected(removed.error());
    }
    group_operation_lock.unlock();
    return ReconcileWeightRevisionInternal(
        ReconcileWeightRevisionRequest{.identity = request.identity},
        remaining_budget);
}

WeightMetadataStore::Result<WeightResidencyOperation>
WeightStoreManager::PersistAndPublishWeightOperationMutation(
    const WeightOperationMutation& mutation) {
    std::shared_lock mutation_lock(mutation_mutex_);
    if (!mutation.no_op && !backend_.CanPublishWeightMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    if (mutation.no_op || !backend_.IsOpLogEnabled()) {
        return weight_metadata_.Publish(mutation);
    }
    if (!mutation.metadata.next.has_value() || !mutation.next.has_value()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    const auto encoded = struct_pack::serialize(WeightMetadataUpsertOp{
        .metadata = *mutation.metadata.next,
        .operation = *mutation.next,
    });
    const std::string payload(encoded.begin(), encoded.end());

    return PersistAndPublish<WeightResidencyOperation>(
        backend_, OpType::WEIGHT_METADATA_UPSERT,
        mutation.metadata.identity.tenant_id,
        MakeWeightRevisionMetadataKey(mutation.metadata.identity), payload,
        "weight operation mutation, operation_id=" +
            std::to_string(mutation.next->operation_id) + ", key=" +
            MakeWeightRevisionMetadataKey(mutation.metadata.identity),
        [this, mutation](const OpLogEntry& durable_entry) {
            auto result = weight_metadata_.Publish(mutation);
            if (!result) {
                LOG(ERROR) << "Failed to publish durable weight operation, "
                              "sequence_id="
                           << durable_entry.sequence_id
                           << ", operation_id=" << mutation.next->operation_id
                           << ", error=" << static_cast<int>(result.error());
            }
            return result;
        });
}

size_t WeightStoreManager::ReconcileWeightMetadataStoreOnce(uint64_t now_ms,
                                                            size_t limit) {
    if (limit == 0) {
        return 0;
    }
    std::lock_guard reconciliation_lock(reconciliation_mutex_);
    size_t actions = 0;

    const auto expired_leases = weight_metadata_.PrepareExpireLeases(now_ms);
    // Reserve revision work even under a continuous stream of expired leases.
    size_t lease_budget = limit - 1;
    if (limit == 1 && !expired_leases.empty()) {
        lease_budget = expire_leases_on_unit_budget_ ? 1 : 0;
        expire_leases_on_unit_budget_ = !expire_leases_on_unit_budget_;
    }
    for (const auto& mutation : expired_leases) {
        if (actions == lease_budget) {
            break;
        }
        auto group_lock = LockGroup(mutation.previous->identity);
        auto current = weight_metadata_.PrepareReleaseLease(
            ReleaseWeightRevisionLeaseRequest{
                .tenant_id = mutation.previous->identity.tenant_id,
                .lease_id = mutation.lease_id,
            });
        if (!current || current->no_op || !current->previous.has_value() ||
            current->previous->identity != mutation.previous->identity ||
            current->previous->expires_at_ms > now_ms) {
            continue;
        }
        ++actions;
        if (!PersistAndPublishWeightLeaseMutation(*current)) {
            MasterMetricManager::instance()
                .inc_weight_reconciliation_failures();
        }
    }

    // Lineage retirement and revision cleanup share the member budget.
    size_t remaining_work = limit - actions;
    auto snapshot = weight_metadata_.ExportSnapshot();
    bool has_member_cursors;
    {
        std::lock_guard cursor_lock(member_cursor_mutex_);
        has_member_cursors = !member_cursors_.empty();
    }
    if (has_member_cursors) {
        // Build the lookup outside the cursor lock; retry hints need no
        // persistence when the owning metadata disappears or is deleted.
        std::unordered_set<std::string> live_revisions;
        live_revisions.reserve(snapshot.metadata.size());
        for (const auto& metadata : snapshot.metadata) {
            if (metadata.availability != WeightAvailabilityState::DELETED) {
                live_revisions.insert(
                    MakeWeightRevisionMetadataKey(metadata.identity));
            }
        }
        std::lock_guard cursor_lock(member_cursor_mutex_);
        std::erase_if(member_cursors_, [&](const auto& cursor) {
            return !live_revisions.contains(cursor.first);
        });
    }
    auto reconcile_lineages = [&] {
        if (actions >= limit || remaining_work == 0 || !snapshot.lineages ||
            snapshot.lineages->empty() ||
            !backend_.CanPublishWeightMutations() ||
            !backend_.CanPublishWeightLineageMutations()) {
            return;
        }
        auto begin_target_import = [&](const WeightUpsertClaim& claim) {
            [[maybe_unused]] auto group_operation_lock =
                LockGroup(claim.target_identity);
            auto import = weight_metadata_.PrepareBeginImport(
                BeginWeightImportRequest{
                    .identity = claim.target_identity,
                    .payload_group_id = claim.import.payload_group_id,
                    .expected_payload_count =
                        claim.import.expected_payload_count,
                    .expected_logical_bytes =
                        claim.import.expected_logical_bytes,
                    .policy = claim.import.policy,
                    .affinity_summary = claim.import.affinity_summary,
                    .payload_layout = claim.import.payload_layout,
                },
                now_ms, false, true);
            return import && PersistAndPublishWeightImport(*import);
        };
        const auto& lineages = *snapshot.lineages;
        const size_t start = lineage_reconciliation_offset_ % lineages.size();
        size_t examined = 0;
        for (; examined < lineages.size() && actions < limit &&
               remaining_work > 0;
             ++examined) {
            const auto& lineage =
                lineages[(start + examined) % lineages.size()];
            if (!lineage.latest_claim ||
                IsTerminalWeightUpsertPhase(lineage.latest_claim->phase)) {
                continue;
            }
            [[maybe_unused]] auto lineage_lock = LockLineage(lineage.identity);
            auto current_lineage =
                weight_metadata_.GetLineage(lineage.identity);
            if (!current_lineage || *current_lineage != lineage) {
                continue;
            }
            auto claim = *current_lineage->latest_claim;
            if (claim.phase == WeightUpsertPhase::PREPARING_TARGET ||
                claim.phase == WeightUpsertPhase::TARGET_IMPORTING) {
                auto target =
                    weight_metadata_.Get(claim.target_identity, now_ms);
                if (claim.phase == WeightUpsertPhase::PREPARING_TARGET &&
                    target &&
                    (target->metadata.availability ==
                         WeightAvailabilityState::DELETING ||
                     target->metadata.availability ==
                         WeightAvailabilityState::DELETED)) {
                    if (target->metadata.availability ==
                        WeightAvailabilityState::DELETING) {
                        auto cleaned = DeleteWeightRevisionInternal(
                            DeleteWeightRevisionRequest{
                                .identity = claim.target_identity,
                                .expected_metadata_generation =
                                    target->metadata.metadata_generation,
                            },
                            true, &remaining_work);
                        if (!cleaned || cleaned->availability !=
                                            WeightAvailabilityState::DELETED) {
                            continue;
                        }
                    }
                    auto aborted = weight_metadata_.PrepareAdvanceUpsert(
                        lineage.identity, claim.request_id,
                        WeightUpsertPhase::ABORTED, now_ms);
                    if (aborted &&
                        PersistAndPublishWeightLineageMutation(*aborted)) {
                        ++actions;
                    }
                    continue;
                }
                if (!target) {
                    if (begin_target_import(claim)) {
                        ++actions;
                    }
                    continue;
                }
                if (claim.phase == WeightUpsertPhase::TARGET_IMPORTING &&
                    target->metadata.availability ==
                        WeightAvailabilityState::DELETING) {
                    auto cleaned = DeleteWeightRevisionInternal(
                        DeleteWeightRevisionRequest{
                            .identity = claim.target_identity,
                            .expected_metadata_generation =
                                target->metadata.metadata_generation,
                        },
                        true, &remaining_work);
                    if (cleaned) {
                        ++actions;
                    }
                    continue;
                }
                if (target->metadata.availability !=
                    WeightAvailabilityState::READY) {
                    continue;
                }
                auto committed = weight_metadata_.PrepareCommitUpsert(
                    CommitWeightUpsertRequest{
                        .request_id = claim.request_id,
                        .base_identity = claim.base_identity,
                        .target_identity = claim.target_identity,
                    },
                    now_ms);
                if (!committed) {
                    continue;
                }
                auto published =
                    PersistAndPublishWeightLineageMutation(*committed);
                if (!published || !published->latest_claim.has_value()) {
                    continue;
                }
                claim = *published->latest_claim;
                ++actions;
            }
            if (claim.phase != WeightUpsertPhase::DELETING_BASE &&
                claim.phase != WeightUpsertPhase::RETIRING_BASE) {
                continue;
            }
            if (actions >= limit || remaining_work == 0) {
                continue;
            }
            auto base = weight_metadata_.Get(claim.base_identity, now_ms);
            if (base && base->active_lease_count == 0 &&
                base->metadata.availability !=
                    WeightAvailabilityState::DELETED) {
                auto deleted = DeleteWeightRevisionInternal(
                    DeleteWeightRevisionRequest{
                        .identity = claim.base_identity,
                        .expected_metadata_generation =
                            base->metadata.metadata_generation,
                    },
                    true, &remaining_work);
                if (!deleted) {
                    continue;
                }
                base = weight_metadata_.Get(claim.base_identity, now_ms);
                ++actions;
            }
            if (!base || base->metadata.availability !=
                             WeightAvailabilityState::DELETED) {
                continue;
            }
            if (actions >= limit) {
                continue;
            }
            const auto next_phase =
                claim.phase == WeightUpsertPhase::DELETING_BASE
                    ? WeightUpsertPhase::TARGET_IMPORTING
                    : WeightUpsertPhase::COMPLETED;
            auto advanced = weight_metadata_.PrepareAdvanceUpsert(
                lineage.identity, claim.request_id, next_phase, now_ms);
            if (!advanced ||
                !PersistAndPublishWeightLineageMutation(*advanced)) {
                continue;
            }
            if (next_phase == WeightUpsertPhase::TARGET_IMPORTING &&
                !begin_target_import(claim)) {
                continue;
            }
            ++actions;
        }
        lineage_reconciliation_offset_ = (start + examined) % lineages.size();
    };

    auto reconcile_revisions = [&] {
        if (actions >= limit || remaining_work == 0) return;
        const auto pressure = backend_.GetMemoryPressure();
        const double memory_used_ratio = pressure.used_ratio;
        const bool memory_pressure =
            memory_used_ratio > pressure.high_watermark ||
            pressure.eviction_requested;
        const double memory_low_watermark =
            std::max(0.0, pressure.high_watermark - pressure.eviction_ratio);
        const bool capacity_available =
            !memory_pressure && memory_used_ratio < memory_low_watermark;
        if (memory_pressure) {
            std::sort(snapshot.metadata.begin(), snapshot.metadata.end(),
                      WeightAutoMigrationCandidateLess);
        }
        std::optional<WeightAutoMigrationSignal> auto_signal;
        if (memory_pressure) {
            auto_signal = WeightAutoMigrationSignal::MEMORY_PRESSURE;
        } else if (capacity_available) {
            auto_signal = WeightAutoMigrationSignal::CAPACITY_AVAILABLE;
        }
        const size_t revision_count = snapshot.metadata.size();
        auto& offset = memory_pressure ? pressure_reconciliation_offset_
                                       : weight_reconciliation_offset_;
        const size_t start = revision_count == 0 ? 0 : offset % revision_count;
        size_t examined = 0;
        for (;
             examined < revision_count && actions < limit && remaining_work > 0;
             ++examined) {
            const auto& metadata =
                snapshot.metadata[(start + examined) % revision_count];
            if (metadata.availability == WeightAvailabilityState::DELETED) {
                continue;
            }

            if (metadata.availability == WeightAvailabilityState::IMPORTING) {
                [[maybe_unused]] auto lineage_operation_lock =
                    LockLineage(ToWeightLineageIdentity(metadata.identity));
                auto group_lock = LockGroup(metadata.identity);
                auto current = weight_metadata_.Get(metadata.identity, now_ms);
                if (!current || current->metadata.availability !=
                                    WeightAvailabilityState::IMPORTING) {
                    continue;
                }
                auto activity =
                    FindImportActivity(TenantId(metadata.identity.tenant_id),
                                       metadata.manifest.payload_group_id);
                if (!activity) {
                    continue;
                }
                {
                    std::lock_guard activity_lock(activity->mutex);
                    if (activity->closing || activity->in_flight != 0 ||
                        now_ms < activity->last_write_ms ||
                        now_ms - activity->last_write_ms <
                            import_idle_timeout_ms_) {
                        continue;
                    }
                    // Claim abandonment before releasing the activity lock. An
                    // End either holds a write guard or observes this closed
                    // admission.
                    activity->closing = true;
                }
                auto mutation = weight_metadata_.PrepareAbortImport(
                    AbortWeightImportRequest{
                        .identity = metadata.identity,
                        .expected_metadata_generation =
                            current->metadata.metadata_generation,
                    },
                    now_ms);
                ++actions;
                if (!mutation || !PersistAndPublishWeightMutation(*mutation)) {
                    std::lock_guard activity_lock(activity->mutex);
                    activity->closing = false;
                    MasterMetricManager::instance()
                        .inc_weight_reconciliation_failures();
                    continue;
                }
                continue;
            }

            if (auto_signal.has_value() &&
                metadata.availability == WeightAvailabilityState::READY) {
                auto current = weight_metadata_.Get(metadata.identity, now_ms);
                if (current) {
                    auto target = PlanAutomaticWeightMigration(
                        current->metadata, current->active_lease_count,
                        *auto_signal, now_ms, weight_migration_cooldown_ms_);
                    if (target.has_value()) {
                        auto started = StartWeightResidencyOperation(
                            StartWeightResidencyOperationRequest{
                                .identity = metadata.identity,
                                .expected_metadata_generation =
                                    current->metadata.metadata_generation,
                                .target_residency = target->residency,
                                .mixed_hot_ratio = target->mixed_hot_ratio,
                            });
                        if (started) {
                            ++actions;
                            continue;
                        }
                        if (started.error() !=
                                WeightManagementError::STALE_GENERATION &&
                            started.error() != WeightManagementError::BUSY) {
                            MasterMetricManager::instance()
                                .inc_weight_reconciliation_failures();
                        }
                    }
                }
            }

            if (metadata.availability == WeightAvailabilityState::DELETING &&
                weight_metadata_.HasActiveUpsertClaim(metadata.identity)) {
                continue;
            }
            auto reconciled = ReconcileWeightRevisionBounded(
                ReconcileWeightRevisionRequest{.identity = metadata.identity},
                &remaining_work);
            ++actions;
            if (!reconciled &&
                reconciled.error() != WeightManagementError::STALE_GENERATION) {
                MasterMetricManager::instance()
                    .inc_weight_reconciliation_failures();
            }
        }
        if (examined != 0) {
            offset = (start + examined) % revision_count;
        }
    };

    // Alternate phases and advance each cursor only when its sweep can run.
    // Separate counters avoid phase parity pinning an even-sized lineage set.
    if (actions < limit && remaining_work > 0) {
        const bool lineages_first = reconcile_lineages_first_;
        reconcile_lineages_first_ = !reconcile_lineages_first_;
        if (lineages_first) {
            reconcile_lineages();
            reconcile_revisions();
        } else {
            reconcile_revisions();
            reconcile_lineages();
        }
    }

    MasterMetricManager::instance().project_weight_metadata(
        weight_metadata_.ExportSnapshot(), now_ms);
    return actions;
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::UpdateWeightPolicy(
    const UpdateWeightPolicyRequest& request) {
    const auto canonical_group = MakeWeightPayloadGroupId(request.identity);
    if (canonical_group.empty()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    [[maybe_unused]] auto lineage_operation_lock =
        LockLineage(ToWeightLineageIdentity(request.identity));
    [[maybe_unused]] auto group_operation_lock = LockGroup(request.identity);
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    auto mutation = weight_metadata_.PrepareUpdatePolicy(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    return PersistAndPublishWeightMutation(*mutation);
}

bool WeightStoreManager::RecordOffloadFailures(
    std::vector<uint64_t> failed_weight_operation_ids) {
    std::sort(failed_weight_operation_ids.begin(),
              failed_weight_operation_ids.end());
    failed_weight_operation_ids.erase(
        std::unique(failed_weight_operation_ids.begin(),
                    failed_weight_operation_ids.end()),
        failed_weight_operation_ids.end());
    bool operation_error_persist_failed = false;
    for (const uint64_t operation_id : failed_weight_operation_ids) {
        auto operation = weight_metadata_.QueryOperation(operation_id);
        if (!operation) {
            if (operation.error() != WeightManagementError::NOT_FOUND) {
                operation_error_persist_failed = true;
            }
            continue;
        }
        const auto canonical_group =
            MakeWeightPayloadGroupId(operation->identity);
        if (canonical_group.empty()) {
            operation_error_persist_failed = true;
            continue;
        }
        [[maybe_unused]] auto group_operation_lock =
            LockGroup(operation->identity);
        const auto now_ms = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count());
        auto mutation = weight_metadata_.PrepareRecordOperationError(
            operation_id, "cold replica write failed", now_ms);
        if (!mutation) {
            if (mutation.error() != WeightManagementError::NOT_FOUND &&
                mutation.error() != WeightManagementError::CONFLICT) {
                operation_error_persist_failed = true;
            }
            continue;
        }
        auto published = PersistAndPublishWeightOperationMutation(*mutation);
        if (!published) {
            operation_error_persist_failed = true;
            LOG(ERROR) << "Failed to persist weight offload error"
                       << ", operation_id=" << operation_id
                       << ", error=" << static_cast<int>(published.error());
        }
    }
    return !operation_error_persist_failed;
}

std::unique_lock<std::mutex> WeightStoreManager::LockLineage(
    const WeightLineageIdentity& identity) {
    const auto key = MakeWeightLineageMetadataKey(identity);
    return std::unique_lock(
        lineage_locks_[std::hash<std::string>{}(key) % lineage_locks_.size()]);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightStoreManager::BeginWeightUpsert(const BeginWeightUpsertRequest& request) {
    const auto identity = ToWeightLineageIdentity(request.base_identity);
    auto normalized = request;
    const auto canonical_group =
        MakeWeightPayloadGroupId(request.target_identity);
    if (!backend_.IsTenantSupported(request.target_identity.tenant_id) ||
        identity != ToWeightLineageIdentity(request.target_identity) ||
        canonical_group.empty() ||
        request.import.identity != request.target_identity ||
        (!request.import.payload_group_id.empty() &&
         request.import.payload_group_id != canonical_group)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    normalized.import.payload_group_id = canonical_group;
    if (!normalized.import.policy.has_value()) {
        normalized.import.policy = default_weight_storage_policy_;
    }
    [[maybe_unused]] auto lineage_lock = LockLineage(identity);
    const auto now_ms = WeightNowMs();
    auto claim = weight_metadata_.PrepareBeginUpsert(normalized, now_ms);
    if (!claim) {
        return tl::make_unexpected(claim.error());
    }
    if (!claim->no_op && request.mode == WeightUpsertMode::DELETE_FIRST) {
        auto base = weight_metadata_.Get(request.base_identity, now_ms);
        if (!base) {
            return tl::make_unexpected(base.error());
        }
        if (base->active_lease_count != 0 || base->metadata.operation_id) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    const bool retry_target =
        claim->no_op &&
        claim->next.latest_claim->phase == WeightUpsertPhase::TARGET_IMPORTING;
    if (retry_target) {
        auto target = weight_metadata_.Get(request.target_identity, now_ms);
        if (target && target->metadata.availability ==
                          WeightAvailabilityState::DELETING) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    auto import = weight_metadata_.PrepareBeginImport(normalized.import, now_ms,
                                                      retry_target, true);
    if (!import) {
        return tl::make_unexpected(import.error());
    }
    auto activity = PrepareImportActivity(*import->next);
    if (!activity) {
        return tl::make_unexpected(activity.error());
    }
    if (!backend_.CanPublishWeightMutations() ||
        !backend_.CanPublishWeightLineageMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    auto lineage = PersistAndPublishWeightLineageMutation(*claim);
    if (!lineage) {
        return tl::make_unexpected(lineage.error());
    }

    if (lineage->latest_claim->mode == WeightUpsertMode::DELETE_FIRST &&
        lineage->latest_claim->phase == WeightUpsertPhase::DELETING_BASE) {
        auto base = weight_metadata_.Get(request.base_identity, now_ms);
        if (base &&
            base->metadata.availability != WeightAvailabilityState::DELETED) {
            auto deleted = DeleteWeightRevisionInternal(
                DeleteWeightRevisionRequest{
                    .identity = request.base_identity,
                    .expected_metadata_generation =
                        base->metadata.metadata_generation,
                },
                true);
            if (!deleted ||
                deleted->availability != WeightAvailabilityState::DELETED) {
                return tl::make_unexpected(WeightManagementError::BUSY);
            }
        }
        auto advanced = weight_metadata_.PrepareAdvanceUpsert(
            lineage->identity, request.request_id,
            WeightUpsertPhase::TARGET_IMPORTING, now_ms);
        if (!advanced) {
            return tl::make_unexpected(advanced.error());
        }
        lineage = PersistAndPublishWeightLineageMutation(*advanced);
        if (!lineage) {
            return tl::make_unexpected(lineage.error());
        }
    }
    [[maybe_unused]] auto group_operation_lock =
        LockGroup(request.target_identity);
    import = weight_metadata_.PrepareBeginImport(normalized.import, now_ms,
                                                 retry_target, true);
    if (!import) {
        return tl::make_unexpected(import.error());
    }
    return PersistAndPublishWeightImport(*import);
}

WeightMetadataStore::Result<WeightLineageMetadata>
WeightStoreManager::CommitWeightUpsert(
    const CommitWeightUpsertRequest& request) {
    [[maybe_unused]] auto lineage_lock =
        LockLineage(ToWeightLineageIdentity(request.base_identity));
    const auto now_ms = WeightNowMs();
    auto mutation = weight_metadata_.PrepareCommitUpsert(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    if (!backend_.CanPublishWeightMutations() ||
        !backend_.CanPublishWeightLineageMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    auto lineage = PersistAndPublishWeightLineageMutation(*mutation);
    if (!lineage || !lineage->latest_claim.has_value() ||
        lineage->latest_claim->phase != WeightUpsertPhase::RETIRING_BASE) {
        return lineage;
    }
    auto base = weight_metadata_.Get(request.base_identity, now_ms);
    if (base && base->active_lease_count == 0) {
        auto deleted = DeleteWeightRevisionInternal(
            DeleteWeightRevisionRequest{
                .identity = request.base_identity,
                .expected_metadata_generation =
                    base->metadata.metadata_generation,
            },
            true);
        if (deleted &&
            deleted->availability == WeightAvailabilityState::DELETED) {
            auto completed = weight_metadata_.PrepareAdvanceUpsert(
                lineage->identity, request.request_id,
                WeightUpsertPhase::COMPLETED, now_ms);
            if (completed) {
                return PersistAndPublishWeightLineageMutation(*completed);
            }
        }
    }
    return lineage;
}

WeightMetadataStore::Result<WeightLineageMetadata>
WeightStoreManager::AbortWeightUpsert(const AbortWeightUpsertRequest& request) {
    [[maybe_unused]] auto lineage_lock =
        LockLineage(ToWeightLineageIdentity(request.base_identity));
    const auto now_ms = WeightNowMs();
    auto mutation = weight_metadata_.PrepareAbortUpsert(request, now_ms);
    if (!mutation) {
        return tl::make_unexpected(mutation.error());
    }
    if (!backend_.CanPublishWeightMutations() ||
        !backend_.CanPublishWeightLineageMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    auto target = weight_metadata_.Get(request.target_identity, now_ms);
    if (target &&
        target->metadata.availability == WeightAvailabilityState::IMPORTING) {
        const auto canonical_group =
            MakeWeightPayloadGroupId(request.target_identity);
        if (canonical_group.empty()) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
        [[maybe_unused]] auto group_operation_lock =
            LockGroup(request.target_identity);
        auto aborted = weight_metadata_.PrepareAbortImport(
            AbortWeightImportRequest{
                .identity = request.target_identity,
                .expected_metadata_generation =
                    target->metadata.metadata_generation,
            },
            now_ms);
        if (!aborted) {
            return tl::make_unexpected(aborted.error());
        }
        auto published = PersistAndPublishWeightMutation(*aborted);
        if (!published) {
            return tl::make_unexpected(published.error());
        }
        auto activity =
            FindImportActivity(TenantId(request.target_identity.tenant_id),
                               published->manifest.payload_group_id);
        if (activity) {
            std::lock_guard lock(activity->mutex);
            activity->closing = true;
        }
    }
    return PersistAndPublishWeightLineageMutation(*mutation);
}

WeightMetadataStore::Result<WeightLineageMetadata>
WeightStoreManager::GetWeightLineage(
    const GetWeightLineageRequest& request) const {
    return weight_metadata_.GetLineage(request.identity);
}

WeightMetadataStore::Result<WeightLineageMetadata>
WeightStoreManager::PersistAndPublishWeightLineageMutation(
    const WeightLineageMutation& mutation) {
    std::shared_lock mutation_lock(mutation_mutex_);
    if (!mutation.no_op && !backend_.CanPublishWeightLineageMutations()) {
        return tl::make_unexpected(WeightManagementError::DURABILITY_FAILED);
    }
    if (mutation.no_op || !backend_.IsOpLogEnabled()) {
        return weight_metadata_.Publish(mutation);
    }
    const auto encoded =
        struct_pack::serialize(WeightLineageUpsertOp{.lineage = mutation.next});
    const std::string payload(encoded.begin(), encoded.end());
    const auto key = MakeWeightLineageMetadataKey(mutation.identity);
    return PersistAndPublish<WeightLineageMetadata>(
        backend_, OpType::WEIGHT_LINEAGE_UPSERT, mutation.identity.tenant_id,
        key, payload, "weight lineage mutation, key=" + key,
        [this, mutation](const OpLogEntry& durable_entry) {
            auto result = weight_metadata_.Publish(mutation);
            if (!result) {
                LOG(ERROR) << "Failed to publish durable weight lineage "
                              "mutation, sequence_id="
                           << durable_entry.sequence_id
                           << ", key=" << durable_entry.object_key
                           << ", error=" << static_cast<int>(result.error());
            }
            return result;
        });
}

}  // namespace mooncake
