#include "ha/standby_metadata_store.h"

#include <glog/logging.h>

#include <algorithm>
#include <limits>
#include <mutex>
#include <string_view>
#include <type_traits>
#include <unordered_set>

namespace mooncake {
namespace {

bool ValidTarget(const ObjectReplicaTarget& target) {
    return (target.provider == "oss" || target.provider == "s3") &&
           !target.endpoint.empty() && !target.bucket.empty() &&
           !target.prefix.empty();
}

bool ValidateMetadataReplicaIds(
    const std::vector<Replica::Descriptor>& replicas,
    ReplicaID& max_replica_id) {
    std::unordered_set<ReplicaID> object_ids;
    for (const auto& replica : replicas) {
        if (replica.id == 0 ||
            replica.id == std::numeric_limits<ReplicaID>::max() ||
            !object_ids.insert(replica.id).second) {
            return false;
        }
        max_replica_id = std::max(max_replica_id, replica.id);
    }
    return true;
}

bool ValidateObjectUploadRecord(const ObjectUploadRecord& record) {
    return ValidTarget(record.target) && !record.tenant_id.empty() &&
           record.replica_id != 0 &&
           record.replica_id != std::numeric_limits<ReplicaID>::max() &&
           !record.object.object_key.empty() &&
           (record.phase == ObjectUploadPhase::AUTHORIZED ||
            record.phase == ObjectUploadPhase::UPLOADED ||
            record.phase == ObjectUploadPhase::RETIRED) &&
           (record.phase != ObjectUploadPhase::UPLOADED ||
            record.upload_finished) &&
           (record.phase != ObjectUploadPhase::AUTHORIZED ||
            (!record.upload_finished && record.not_before_ms == 0));
}

bool SameImmutableWeightReference(const WeightRevisionMetadata& lhs,
                                  const WeightRevisionMetadata& rhs) {
    if (lhs.identity != rhs.identity ||
        lhs.created_at_ms != rhs.created_at_ms ||
        lhs.affinity_count != rhs.affinity_count ||
        lhs.affinity_digest != rhs.affinity_digest) {
        return false;
    }
    if (lhs.availability == WeightAvailabilityState::IMPORTING) {
        return lhs.manifest.payload_group_id == rhs.manifest.payload_group_id &&
               lhs.manifest.payload_count == rhs.manifest.payload_count &&
               lhs.manifest.logical_bytes == rhs.manifest.logical_bytes &&
               lhs.policy == rhs.policy;
    }
    return lhs.manifest == rhs.manifest;
}

bool ValidateWeightOperationEnvelope(const WeightMetadataUpsertOp& upsert) {
    const auto& next = upsert.metadata;
    if (next.operation_id.has_value()) {
        return upsert.operation.has_value() &&
               upsert.operation->identity == next.identity &&
               upsert.operation->operation_id == *next.operation_id &&
               upsert.operation->fenced_metadata_generation ==
                   next.metadata_generation &&
               IsValidWeightOperationShape(*upsert.operation);
    }
    if (!upsert.operation.has_value()) {
        return true;
    }
    const auto& op = *upsert.operation;
    if (op.identity != next.identity ||
        !IsWeightOperationTerminal(op.message) ||
        op.fenced_metadata_generation >= next.metadata_generation) {
        return false;
    }
    if (op.message == kWeightOperationCompletedMessage &&
        op.target_residency != next.residency) {
        return false;
    }
    if (op.message == kWeightOperationCancelledMessage &&
        next.availability != WeightAvailabilityState::DELETING) {
        return false;
    }
    return true;
}

bool ValidateCancelledOperationLineage(
    const WeightRevisionMetadata& current, const WeightResidencyOperation& op,
    const std::unordered_map<uint64_t, WeightResidencyOperation>& operations) {
    const auto prev_it = operations.find(op.operation_id);
    if (prev_it == operations.end() ||
        current.operation_id != op.operation_id ||
        current.metadata_generation !=
            prev_it->second.fenced_metadata_generation ||
        IsWeightOperationTerminal(prev_it->second.message) ||
        op.updated_at_ms < prev_it->second.updated_at_ms) {
        LOG(ERROR) << "StandbyMetadataStore: cancellation prior lineage "
                      "mismatch, key="
                   << MakeWeightRevisionMetadataKey(current.identity)
                   << ", operation_id=" << op.operation_id;
        return false;
    }
    // Cancellation changes only the terminal message and update time.
    // Preserve the exact operation lineage, target and progress on replay.
    auto unchanged = op;
    unchanged.message = prev_it->second.message;
    unchanged.updated_at_ms = prev_it->second.updated_at_ms;
    if (unchanged != prev_it->second) {
        LOG(ERROR) << "StandbyMetadataStore: cancellation changes "
                      "operation fields, key="
                   << MakeWeightRevisionMetadataKey(current.identity)
                   << ", operation_id=" << op.operation_id;
        return false;
    }
    return true;
}

template <typename EntryVector>
bool RestoreObjectChunkImpl(
    std::unordered_map<std::string,
                       std::unordered_map<std::string, StandbyObjectMetadata>>&
        tenant_store,
    EntryVector&& objects) {
    using ObjectStore = std::unordered_map<std::string, StandbyObjectMetadata>;
    constexpr bool kMoveMetadata = !std::is_lvalue_reference_v<EntryVector>;

    std::optional<std::string_view> last_raw_tenant;
    ObjectStore* last_tenant_store = nullptr;

    for (size_t i = 0; i < objects.size(); ++i) {
        auto& entry = objects[i];
        if (!last_raw_tenant || *last_raw_tenant != entry.tenant_id) {
            last_raw_tenant = entry.tenant_id;
            last_tenant_store =
                &tenant_store[NormalizeTenantId(entry.tenant_id)];
        }
        bool inserted = false;
        if constexpr (kMoveMetadata) {
            inserted =
                last_tenant_store->emplace(entry.key, std::move(entry.metadata))
                    .second;
        } else {
            inserted =
                last_tenant_store->emplace(entry.key, entry.metadata).second;
        }
        if (!inserted) {
            // Roll back indices 0..i-1 so intra-chunk and cross-chunk
            // duplicates leave the store completely unchanged.
            for (size_t j = 0; j < i; ++j) {
                auto tenant_it =
                    tenant_store.find(NormalizeTenantId(objects[j].tenant_id));
                if (tenant_it != tenant_store.end()) {
                    tenant_it->second.erase(objects[j].key);
                    if (tenant_it->second.empty()) {
                        tenant_store.erase(tenant_it);
                    }
                }
            }
            return false;
        }
    }
    return true;
}

}  // namespace

StandbyMetadataStore::ScopedSnapshotReader::ScopedSnapshotReader(
    const StandbyMetadataStore& store)
    : store_(&store), lock_(store.mutex_) {
    tenant_ = store.state_.objects.cbegin();
    tenant_end_ = store.state_.objects.cend();
    for (const auto& [tenant_id, objects] : store.state_.objects) {
        (void)tenant_id;
        remaining_ += objects.size();
    }
    done_ = tenant_ == tenant_end_;
    if (!done_) {
        object_ = tenant_->second.cbegin();
    }
}

bool StandbyMetadataStore::ScopedSnapshotReader::NextChunk(
    size_t count, std::vector<StandbyObjectEntry>& out) {
    out.clear();
    if (count == 0 || store_ == nullptr || !lock_.owns_lock()) {
        return false;
    }
    if (done_) {
        return true;
    }

    out.reserve(std::min(count, remaining_));
    while (!done_ && out.size() < count) {
        const auto& objects = tenant_->second;
        while (object_ != objects.cend() && out.size() < count) {
            out.push_back({tenant_->first, object_->first, object_->second});
            ++object_;
        }
        if (object_ == objects.cend()) {
            ++tenant_;
            done_ = tenant_ == tenant_end_;
            if (!done_) {
                object_ = tenant_->second.cbegin();
            }
        }
    }
    remaining_ -= out.size();
    return true;
}

std::vector<StandbySegmentInfo>
StandbyMetadataStore::ScopedSnapshotReader::Segments() const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return {};
    }
    return store_->SegmentsLocked();
}

WeightMetadataSnapshot
StandbyMetadataStore::ScopedSnapshotReader::WeightMetadata() const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return {};
    }
    return store_->WeightMetadataLocked();
}

ObjectReplicaSnapshot
StandbyMetadataStore::ScopedSnapshotReader::ObjectReplicas() const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return {};
    }
    return store_->ObjectReplicasLocked();
}

bool StandbyMetadataStore::ScopedSnapshotReader::ValidateReplicaIds(
    ReplicaID& max_replica_id) const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return false;
    }
    return store_->ValidateReplicaIdsLocked(max_replica_id);
}

void StandbyMetadataStore::PutObject(const std::string& tenant_id,
                                     const std::string& key,
                                     const StandbyObjectMetadata& metadata) {
    std::unique_lock lock(mutex_);
    state_.objects[NormalizeTenantId(tenant_id)][key] = metadata;
}

bool StandbyMetadataStore::RemoveObject(const std::string& tenant_id,
                                        const std::string& key) {
    std::unique_lock lock(mutex_);
    auto tenant = state_.objects.find(NormalizeTenantId(tenant_id));
    if (tenant == state_.objects.end() || tenant->second.erase(key) == 0) {
        return false;
    }
    if (tenant->second.empty()) {
        state_.objects.erase(tenant);
    }
    return true;
}

void StandbyMetadataStore::PutSegment(const StandbySegmentInfo& info) {
    std::unique_lock lock(mutex_);
    state_.segments[info.transport_endpoint] = info;
}

void StandbyMetadataStore::RemoveSegment(
    const std::string& transport_endpoint) {
    std::unique_lock lock(mutex_);
    state_.segments.erase(transport_endpoint);
}

bool StandbyMetadataStore::Apply(const WeightMetadataUpsertOp& upsert) {
    if (!ValidateWeightRevisionMetadata(upsert.metadata).ok()) {
        return false;
    }
    const auto& next = upsert.metadata;
    if (!ValidateWeightOperationEnvelope(upsert)) {
        LOG(ERROR) << "StandbyMetadataStore: inconsistent weight operation "
                      "payload, key="
                   << MakeWeightRevisionMetadataKey(next.identity);
        return false;
    }

    std::unique_lock lock(mutex_);
    auto publish = [&]() {
        state_.weight_metadata[next.identity] = next;
        if (upsert.operation.has_value()) {
            const auto& op = *upsert.operation;
            state_.weight_operations[op.operation_id] = op;
            if (op.operation_id < std::numeric_limits<uint64_t>::max()) {
                state_.next_weight_operation_id = std::max(
                    state_.next_weight_operation_id, op.operation_id + 1);
            }
        }
        return true;
    };

    if (state_.weight_metadata_tombstones.contains(next.identity)) {
        LOG(ERROR) << "StandbyMetadataStore: weight metadata is fenced by "
                      "tombstone, key="
                   << MakeWeightRevisionMetadataKey(next.identity);
        return false;
    }

    const auto current_it = state_.weight_metadata.find(next.identity);
    if (current_it == state_.weight_metadata.end()) {
        if (upsert.operation.has_value() &&
            upsert.operation->message == kWeightOperationCancelledMessage) {
            LOG(ERROR) << "StandbyMetadataStore: cancellation has no current "
                          "metadata, key="
                       << MakeWeightRevisionMetadataKey(next.identity)
                       << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
        if (next.metadata_generation != 1) {
            LOG(ERROR) << "StandbyMetadataStore: initial weight metadata "
                          "generation must be one, key="
                       << MakeWeightRevisionMetadataKey(next.identity)
                       << ", generation=" << next.metadata_generation;
            return false;
        }
        return publish();
    }

    const auto& current = current_it->second;
    if (current == next) {
        if (!upsert.operation.has_value()) {
            return true;
        }
        const auto op_it =
            state_.weight_operations.find(upsert.operation->operation_id);
        const bool same_op = op_it != state_.weight_operations.end() &&
                             op_it->second == *upsert.operation;
        if (upsert.operation->message == kWeightOperationCancelledMessage) {
            if (!same_op) {
                LOG(ERROR) << "StandbyMetadataStore: cancellation duplicate "
                              "operation mismatch, key="
                           << MakeWeightRevisionMetadataKey(next.identity)
                           << ", operation_id="
                           << upsert.operation->operation_id;
                return false;
            }
            return true;
        }
        if (!same_op) {
            return publish();
        }
        return true;
    }

    if (upsert.operation.has_value() &&
        upsert.operation->message == kWeightOperationCancelledMessage &&
        !ValidateCancelledOperationLineage(current, *upsert.operation,
                                           state_.weight_operations)) {
        return false;
    }

    if (!CanAdvanceWeightMetadataGeneration(current.metadata_generation) ||
        next.metadata_generation != current.metadata_generation + 1 ||
        next.updated_at_ms < current.updated_at_ms ||
        !SameImmutableWeightReference(current, next) ||
        (current.availability != next.availability &&
         !IsValidWeightAvailabilityTransition(current.availability,
                                              next.availability))) {
        LOG(ERROR) << "StandbyMetadataStore: stale or conflicting weight "
                      "metadata, key="
                   << MakeWeightRevisionMetadataKey(next.identity)
                   << ", current_generation=" << current.metadata_generation
                   << ", incoming_generation=" << next.metadata_generation;
        return false;
    }
    return publish();
}

bool StandbyMetadataStore::Apply(const WeightMetadataDeleteOp& deletion) {
    if (!ValidateWeightRevisionIdentity(deletion.identity).ok() ||
        deletion.metadata_generation == 0) {
        return false;
    }

    std::unique_lock lock(mutex_);
    const auto current_it = state_.weight_metadata.find(deletion.identity);
    if (current_it == state_.weight_metadata.end()) {
        const auto tomb_it =
            state_.weight_metadata_tombstones.find(deletion.identity);
        return tomb_it != state_.weight_metadata_tombstones.end() &&
               tomb_it->second == deletion.metadata_generation;
    }
    if (current_it->second.metadata_generation !=
        deletion.metadata_generation) {
        LOG(ERROR) << "StandbyMetadataStore: stale weight metadata delete, "
                      "key="
                   << MakeWeightRevisionMetadataKey(deletion.identity)
                   << ", current_generation="
                   << current_it->second.metadata_generation
                   << ", delete_generation=" << deletion.metadata_generation;
        return false;
    }
    state_.weight_metadata.erase(current_it);
    state_.weight_metadata_tombstones[deletion.identity] =
        deletion.metadata_generation;
    return true;
}

bool StandbyMetadataStore::Apply(const WeightRevisionLease& lease) {
    if (lease.lease_id == 0 ||
        !ValidateWeightRevisionIdentity(lease.identity).ok() ||
        !IsValidWeightComponent(lease.holder) || lease.expires_at_ms == 0 ||
        lease.fenced_metadata_generation == 0) {
        return false;
    }

    std::unique_lock lock(mutex_);
    if (state_.weight_lease_tombstones.contains(lease.lease_id)) {
        LOG(ERROR) << "StandbyMetadataStore: weight lease is fenced by "
                      "tombstone, id="
                   << lease.lease_id;
        return false;
    }
    const auto current_it = state_.weight_leases.find(lease.lease_id);
    if (current_it == state_.weight_leases.end()) {
        const auto rev_it = state_.weight_metadata.find(lease.identity);
        if (rev_it == state_.weight_metadata.end() ||
            rev_it->second.metadata_generation !=
                lease.fenced_metadata_generation) {
            LOG(ERROR) << "StandbyMetadataStore: new weight lease references "
                          "stale revision, id="
                       << lease.lease_id;
            return false;
        }
    } else {
        const auto& current = current_it->second;
        if (current == lease) {
            return true;
        }
        if (current.identity != lease.identity ||
            current.holder != lease.holder ||
            current.fenced_metadata_generation !=
                lease.fenced_metadata_generation ||
            lease.expires_at_ms < current.expires_at_ms) {
            LOG(ERROR) << "StandbyMetadataStore: conflicting weight lease "
                          "upsert, id="
                       << lease.lease_id;
            return false;
        }
        const auto rev_it = state_.weight_metadata.find(lease.identity);
        if (rev_it == state_.weight_metadata.end() ||
            rev_it->second.metadata_generation <
                lease.fenced_metadata_generation) {
            LOG(ERROR) << "StandbyMetadataStore: renewed weight lease "
                          "references missing revision, id="
                       << lease.lease_id;
            return false;
        }
    }

    state_.weight_leases[lease.lease_id] = lease;
    if (lease.lease_id < std::numeric_limits<uint64_t>::max()) {
        state_.next_weight_lease_id =
            std::max(state_.next_weight_lease_id, lease.lease_id + 1);
    }
    return true;
}

bool StandbyMetadataStore::Apply(const WeightLeaseDeleteOp& deletion) {
    if (deletion.lease_id == 0 ||
        !ValidateWeightRevisionIdentity(deletion.identity).ok() ||
        deletion.fenced_metadata_generation == 0) {
        return false;
    }

    std::unique_lock lock(mutex_);
    const auto current_it = state_.weight_leases.find(deletion.lease_id);
    if (current_it == state_.weight_leases.end()) {
        const auto tomb_it =
            state_.weight_lease_tombstones.find(deletion.lease_id);
        return tomb_it != state_.weight_lease_tombstones.end() &&
               tomb_it->second.identity == deletion.identity &&
               tomb_it->second.fenced_metadata_generation ==
                   deletion.fenced_metadata_generation;
    }
    if (current_it->second.identity != deletion.identity ||
        current_it->second.fenced_metadata_generation !=
            deletion.fenced_metadata_generation) {
        LOG(ERROR) << "StandbyMetadataStore: stale weight lease delete, id="
                   << deletion.lease_id;
        return false;
    }
    WeightRevisionLease tombstone = std::move(current_it->second);
    state_.weight_leases.erase(current_it);
    state_.weight_lease_tombstones[deletion.lease_id] = std::move(tombstone);
    return true;
}

bool StandbyMetadataStore::Apply(const std::string& tenant_id,
                                 const std::string& key,
                                 const ObjectReplicaMutation& mutation) {
    if (key.empty() || !ValidTarget(mutation.target) ||
        (mutation.records.empty() && mutation.forget.empty()) ||
        (mutation.remove_value && !mutation.metadata_payload.empty())) {
        return false;
    }
    const auto tenant = NormalizeTenantId(tenant_id);
    MetadataPayload payload;
    ReplicaID max_replica_id = 0;
    if (!mutation.metadata_payload.empty() &&
        (struct_pack::deserialize_to(payload, mutation.metadata_payload) !=
             struct_pack::errc::ok ||
         !ValidateMetadataReplicaIds(payload.replicas, max_replica_id))) {
        return false;
    }
    std::unordered_set<std::string> changed;
    std::unordered_set<ReplicaID> changed_ids;
    for (const auto& record : mutation.records) {
        if (!ValidateObjectUploadRecord(record) ||
            record.target != mutation.target || record.tenant_id != tenant ||
            record.key != key ||
            !changed.insert(record.object.object_key).second ||
            !changed_ids.insert(record.replica_id).second) {
            return false;
        }
    }
    for (const auto& name : mutation.forget) {
        if (name.empty() || !changed.insert(name).second) return false;
    }
    std::unique_lock lock(mutex_);
    if (state_.object_storage_target &&
        *state_.object_storage_target != mutation.target) {
        return false;
    }
    for (const auto& record : mutation.records) {
        const auto id = state_.object_upload_names.find(record.replica_id);
        if (id != state_.object_upload_names.end() &&
            id->second != record.object.object_key)
            return false;
        const auto old = state_.object_uploads.find(record.object.object_key);
        if (old == state_.object_uploads.end()) {
            if (record.phase != ObjectUploadPhase::AUTHORIZED) return false;
            continue;
        }
        const auto& previous = old->second;
        if (previous.tenant_id != tenant || previous.key != key ||
            previous.writer != record.writer ||
            previous.replica_id != record.replica_id ||
            previous.object.object_size != record.object.object_size ||
            record.phase < previous.phase ||
            (previous.upload_finished && !record.upload_finished) ||
            record.not_before_ms < previous.not_before_ms) {
            return false;
        }
    }
    // Logical metadata keeps its existing codec and ownership. The integration
    // must validate its exact object descriptor before submitting this entry.
    if (!mutation.metadata_payload.empty() &&
        std::none_of(mutation.records.begin(), mutation.records.end(),
                     [&](const auto& record) {
                         return record.phase == ObjectUploadPhase::UPLOADED &&
                                record.writer == payload.client_id &&
                                record.object.object_size == payload.size;
                     })) {
        return false;
    }
    for (const auto& name : mutation.forget) {
        const auto old = state_.object_uploads.find(name);
        if (old == state_.object_uploads.end() ||
            old->second.tenant_id != tenant || old->second.key != key ||
            old->second.phase != ObjectUploadPhase::RETIRED ||
            !old->second.upload_finished) {
            return false;
        }
    }
    state_.object_storage_target = mutation.target;
    for (const auto& record : mutation.records) {
        state_.object_uploads[record.object.object_key] = record;
        state_.object_upload_names[record.replica_id] =
            record.object.object_key;
    }
    for (const auto& name : mutation.forget) {
        state_.object_upload_names.erase(
            state_.object_uploads.at(name).replica_id);
        state_.object_uploads.erase(name);
    }
    if (mutation.remove_value) {
        auto stored_tenant = state_.objects.find(tenant);
        if (stored_tenant != state_.objects.end()) {
            stored_tenant->second.erase(key);
            if (stored_tenant->second.empty())
                state_.objects.erase(stored_tenant);
        }
    } else if (!mutation.metadata_payload.empty()) {
        state_.objects[tenant][key] = payload.ToStandbyMetadata();
    }
    return true;
}

bool StandbyMetadataStore::RestoreObjectChunk(
    const std::vector<StandbyObjectEntry>& objects) {
    std::unique_lock lock(mutex_);
    return RestoreObjectChunkImpl(state_.objects, objects);
}

bool StandbyMetadataStore::RestoreObjectChunk(
    std::vector<StandbyObjectEntry>&& objects) {
    std::unique_lock lock(mutex_);
    return RestoreObjectChunkImpl(state_.objects, std::move(objects));
}

bool StandbyMetadataStore::Restore(
    const std::vector<StandbySegmentInfo>& segments) {
    std::unordered_map<std::string, StandbySegmentInfo> next;
    next.reserve(segments.size());
    for (const auto& segment : segments) {
        if (segment.transport_endpoint.empty() ||
            !next.emplace(segment.transport_endpoint, segment).second) {
            return false;
        }
    }
    std::unique_lock lock(mutex_);
    state_.segments = std::move(next);
    return true;
}

bool StandbyMetadataStore::Restore(const WeightMetadataSnapshot& snapshot) {
    if (!ValidateWeightMetadataSnapshot(snapshot)) {
        return false;
    }

    std::map<WeightRevisionIdentity, WeightRevisionMetadata> metadata;
    std::unordered_map<uint64_t, WeightRevisionLease> leases;
    std::unordered_map<uint64_t, WeightResidencyOperation> operations;
    std::map<WeightLineageIdentity, WeightLineageMetadata> lineages;
    for (const auto& record : snapshot.metadata) {
        metadata.emplace(record.identity, record);
    }
    for (const auto& lease : snapshot.leases) {
        leases.emplace(lease.lease_id, lease);
    }
    for (const auto& operation : snapshot.operations) {
        operations.emplace(operation.operation_id, operation);
    }
    if (snapshot.schema_version >= 3 && snapshot.lineages.has_value()) {
        for (const auto& lineage : snapshot.lineages.value()) {
            lineages.emplace(lineage.identity, lineage);
        }
    }

    std::unique_lock lock(mutex_);
    state_.weight_metadata = std::move(metadata);
    state_.weight_metadata_tombstones.clear();
    state_.weight_leases = std::move(leases);
    state_.weight_lease_tombstones.clear();
    state_.weight_operations = std::move(operations);
    state_.weight_lineages = std::move(lineages);
    state_.next_weight_lease_id = snapshot.next_lease_id;
    state_.next_weight_operation_id = snapshot.next_operation_id;
    return true;
}

bool StandbyMetadataStore::Restore(const ObjectReplicaSnapshot& snapshot) {
    std::map<std::string, ObjectUploadRecord> records;
    if (!snapshot.target && !snapshot.records.empty()) return false;
    if (snapshot.target && !ValidTarget(*snapshot.target)) return false;
    std::unordered_map<ReplicaID, std::string> ids;
    for (const auto& record : snapshot.records) {
        if (!ValidateObjectUploadRecord(record) ||
            record.target != *snapshot.target ||
            !ids.emplace(record.replica_id, record.object.object_key).second ||
            !records.emplace(record.object.object_key, record).second) {
            return false;
        }
    }
    std::unique_lock lock(mutex_);
    state_.object_storage_target = snapshot.target;
    state_.object_uploads = std::move(records);
    state_.object_upload_names = std::move(ids);
    return true;
}

StandbyMetadataStore::ScopedSnapshotReader
StandbyMetadataStore::OpenSnapshotReader() const {
    return ScopedSnapshotReader(*this);
}

void StandbyMetadataStore::Clear() {
    std::unique_lock lock(mutex_);
    state_ = {};
}

size_t StandbyMetadataStore::GetKeyCount() const {
    std::shared_lock lock(mutex_);
    size_t count = 0;
    for (const auto& [tenant_id, objects] : state_.objects) {
        (void)tenant_id;
        count += objects.size();
    }
    return count;
}

bool StandbyMetadataStore::HasObjectReplicaState() const {
    std::shared_lock lock(mutex_);
    return state_.object_storage_target.has_value();
}

bool StandbyMetadataStore::ValidateReplicaIds(ReplicaID& max_replica_id) const {
    std::shared_lock lock(mutex_);
    return ValidateReplicaIdsLocked(max_replica_id);
}

std::optional<StandbyObjectMetadata> StandbyMetadataStore::GetObject(
    const std::string& tenant_id, const std::string& key) const {
    std::shared_lock lock(mutex_);
    auto tenant = state_.objects.find(NormalizeTenantId(tenant_id));
    if (tenant == state_.objects.end()) {
        return std::nullopt;
    }
    auto object = tenant->second.find(key);
    return object == tenant->second.end()
               ? std::nullopt
               : std::optional<StandbyObjectMetadata>(object->second);
}

std::optional<StandbySegmentInfo> StandbyMetadataStore::GetSegment(
    const std::string& transport_endpoint) const {
    std::shared_lock lock(mutex_);
    auto it = state_.segments.find(transport_endpoint);
    if (it == state_.segments.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<StandbySegmentInfo> StandbyMetadataStore::SegmentsLocked() const {
    std::vector<StandbySegmentInfo> result;
    result.reserve(state_.segments.size());
    for (const auto& [endpoint, info] : state_.segments) {
        (void)endpoint;
        result.push_back(info);
    }
    return result;
}

WeightMetadataSnapshot StandbyMetadataStore::WeightMetadataLocked() const {
    WeightMetadataSnapshot snapshot{
        .schema_version = kWeightMetadataSchemaVersion,
        .metadata = {},
        .leases = {},
        .operations = {},
        .next_lease_id = state_.next_weight_lease_id,
        .next_operation_id = state_.next_weight_operation_id,
    };
    snapshot.metadata.reserve(state_.weight_metadata.size());
    for (const auto& [identity, metadata] : state_.weight_metadata) {
        (void)identity;
        snapshot.metadata.push_back(metadata);
    }
    snapshot.leases.reserve(state_.weight_leases.size());
    for (const auto& [lease_id, lease] : state_.weight_leases) {
        (void)lease_id;
        snapshot.leases.push_back(lease);
    }
    snapshot.operations.reserve(state_.weight_operations.size());
    for (const auto& [operation_id, operation] : state_.weight_operations) {
        (void)operation_id;
        snapshot.operations.push_back(operation);
    }
    if (!state_.weight_lineages.empty()) {
        snapshot.lineages = std::vector<WeightLineageMetadata>{};
        snapshot.lineages.value().reserve(state_.weight_lineages.size());
        for (const auto& [identity, lineage] : state_.weight_lineages) {
            (void)identity;
            snapshot.lineages.value().push_back(lineage);
        }
    }
    std::sort(snapshot.leases.begin(), snapshot.leases.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.lease_id < rhs.lease_id;
              });
    std::sort(snapshot.operations.begin(), snapshot.operations.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.operation_id < rhs.operation_id;
              });
    return snapshot;
}

ObjectReplicaSnapshot StandbyMetadataStore::ObjectReplicasLocked() const {
    ObjectReplicaSnapshot snapshot;
    snapshot.target = state_.object_storage_target;
    snapshot.records.reserve(state_.object_uploads.size());
    for (const auto& [name, record] : state_.object_uploads) {
        (void)name;
        snapshot.records.push_back(record);
    }
    return snapshot;
}

bool StandbyMetadataStore::ValidateReplicaIdsLocked(
    ReplicaID& max_replica_id) const {
    max_replica_id = 0;
    for (const auto& [name, record] : state_.object_uploads) {
        (void)name;
        if (record.replica_id == 0 ||
            record.replica_id == std::numeric_limits<ReplicaID>::max())
            return false;
        max_replica_id = std::max(max_replica_id, record.replica_id);
    }
    for (const auto& [tenant_id, objects] : state_.objects) {
        (void)tenant_id;
        for (const auto& [key, metadata] : objects) {
            (void)key;
            if (!ValidateMetadataReplicaIds(metadata.replicas, max_replica_id))
                return false;
        }
    }
    return true;
}

}  // namespace mooncake
