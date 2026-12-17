#include "ha/standby_metadata_store.h"

#include <algorithm>
#include <limits>
#include <mutex>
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

}  // namespace

StandbyMetadataStore::ScopedSnapshotReader::ScopedSnapshotReader(
    const StandbyMetadataStore& store)
    : store_(&store), lock_(store.mutex_) {
    tenant_ = store.store_.cbegin();
    tenant_end_ = store.store_.cend();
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

    out.reserve(count);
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
    return true;
}

std::vector<StandbySegmentInfo>
StandbyMetadataStore::ScopedSnapshotReader::Segments() const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return {};
    }
    return store_->segment_registry_.GetAllSegments();
}

WeightMetadataSnapshot
StandbyMetadataStore::ScopedSnapshotReader::WeightMetadata() const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return {};
    }
    return store_->SnapshotWeightMetadataLocked();
}

ObjectReplicaSnapshot
StandbyMetadataStore::ScopedSnapshotReader::ObjectReplicas() const {
    if (store_ == nullptr || !lock_.owns_lock()) {
        return {};
    }
    return store_->SnapshotObjectReplicasLocked();
}

bool StandbyMetadataStore::ApplyObjectReplicaMutation(
    const std::string& tenant_id, const std::string& key,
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
    if (object_storage_target_ && *object_storage_target_ != mutation.target) {
        return false;
    }
    for (const auto& record : mutation.records) {
        const auto id = object_upload_names_.find(record.replica_id);
        if (id != object_upload_names_.end() &&
            id->second != record.object.object_key)
            return false;
        const auto old = object_uploads_.find(record.object.object_key);
        if (old == object_uploads_.end()) {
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
        const auto old = object_uploads_.find(name);
        if (old == object_uploads_.end() || old->second.tenant_id != tenant ||
            old->second.key != key ||
            old->second.phase != ObjectUploadPhase::RETIRED ||
            !old->second.upload_finished) {
            return false;
        }
    }
    object_storage_target_ = mutation.target;
    for (const auto& record : mutation.records) {
        object_uploads_[record.object.object_key] = record;
        object_upload_names_[record.replica_id] = record.object.object_key;
    }
    for (const auto& name : mutation.forget) {
        object_upload_names_.erase(object_uploads_.at(name).replica_id);
        object_uploads_.erase(name);
    }
    if (mutation.remove_value) {
        auto stored_tenant = store_.find(tenant);
        if (stored_tenant != store_.end()) {
            stored_tenant->second.erase(key);
            if (stored_tenant->second.empty()) store_.erase(stored_tenant);
        }
    } else if (!mutation.metadata_payload.empty()) {
        store_[tenant][key] = payload.ToStandbyMetadata();
    }
    return true;
}

bool StandbyMetadataStore::RestoreObjectReplicas(
    const ObjectReplicaSnapshot& snapshot) {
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
    object_storage_target_ = snapshot.target;
    object_uploads_ = std::move(records);
    object_upload_names_ = std::move(ids);
    return true;
}

bool StandbyMetadataStore::HasObjectReplicaState() const {
    std::shared_lock lock(mutex_);
    return object_storage_target_.has_value();
}

ObjectReplicaSnapshot StandbyMetadataStore::SnapshotObjectReplicasLocked()
    const {
    ObjectReplicaSnapshot snapshot;
    snapshot.target = object_storage_target_;
    snapshot.records.reserve(object_uploads_.size());
    for (const auto& [name, record] : object_uploads_) {
        (void)name;
        snapshot.records.push_back(record);
    }
    return snapshot;
}

ObjectReplicaSnapshot StandbyMetadataStore::SnapshotObjectReplicas() const {
    std::shared_lock lock(mutex_);
    return SnapshotObjectReplicasLocked();
}

bool StandbyMetadataStore::PutMetadata(const std::string& tenant_id,
                                       const std::string& key,
                                       const StandbyObjectMetadata& metadata) {
    std::unique_lock lock(mutex_);
    store_[NormalizeTenantId(tenant_id)][key] = metadata;
    return true;
}

bool StandbyMetadataStore::RestoreMetadata(
    const std::string& tenant_id, const std::string& key,
    const StandbyObjectMetadata& metadata) {
    std::unique_lock lock(mutex_);
    return store_[NormalizeTenantId(tenant_id)].emplace(key, metadata).second;
}

bool StandbyMetadataStore::Put(const std::string& key,
                               const std::string& payload) {
    (void)payload;
    return PutMetadata("default", key, StandbyObjectMetadata{});
}

std::optional<StandbyObjectMetadata> StandbyMetadataStore::GetMetadata(
    const std::string& tenant_id, const std::string& key) const {
    std::shared_lock lock(mutex_);
    auto tenant = store_.find(NormalizeTenantId(tenant_id));
    if (tenant == store_.end()) {
        return std::nullopt;
    }
    auto object = tenant->second.find(key);
    return object == tenant->second.end()
               ? std::nullopt
               : std::optional<StandbyObjectMetadata>(object->second);
}

bool StandbyMetadataStore::Remove(const std::string& tenant_id,
                                  const std::string& key) {
    std::unique_lock lock(mutex_);
    auto tenant = store_.find(NormalizeTenantId(tenant_id));
    if (tenant == store_.end() || tenant->second.erase(key) == 0) {
        return false;
    }
    if (tenant->second.empty()) {
        store_.erase(tenant);
    }
    return true;
}

bool StandbyMetadataStore::Exists(const std::string& tenant_id,
                                  const std::string& key) const {
    std::shared_lock lock(mutex_);
    auto tenant = store_.find(NormalizeTenantId(tenant_id));
    return tenant != store_.end() && tenant->second.contains(key);
}

size_t StandbyMetadataStore::GetKeyCountForTenant(
    const std::string& tenant_id) const {
    std::shared_lock lock(mutex_);
    auto tenant = store_.find(NormalizeTenantId(tenant_id));
    return tenant == store_.end() ? 0 : tenant->second.size();
}

size_t StandbyMetadataStore::GetKeyCount() const {
    std::shared_lock lock(mutex_);
    size_t count = 0;
    for (const auto& [tenant_id, objects] : store_) {
        (void)tenant_id;
        count += objects.size();
    }
    return count;
}

void StandbyMetadataStore::Clear() {
    std::unique_lock lock(mutex_);
    store_.clear();
    segment_registry_.Clear();
    object_storage_target_.reset();
    object_uploads_.clear();
    object_upload_names_.clear();
    weight_metadata_.clear();
    weight_metadata_tombstones_.clear();
    weight_leases_.clear();
    weight_lease_tombstones_.clear();
    weight_operations_.clear();
    weight_lineages_.clear();
    next_weight_lease_id_ = 1;
    next_weight_operation_id_ = 1;
}

void StandbyMetadataStore::PutSegment(const StandbySegmentInfo& info) {
    std::unique_lock lock(mutex_);
    segment_registry_.OnSegmentMount(info);
}

void StandbyMetadataStore::RemoveSegment(
    const std::string& transport_endpoint) {
    std::unique_lock lock(mutex_);
    segment_registry_.OnSegmentUnmount(transport_endpoint);
}

void StandbyMetadataStore::ReplaceSegments(
    const std::vector<StandbySegmentInfo>& segments) {
    std::unique_lock lock(mutex_);
    segment_registry_.Clear();
    for (const auto& segment : segments) {
        segment_registry_.OnSegmentMount(segment);
    }
}

const StandbySegmentRegistry& StandbyMetadataStore::GetSegmentRegistry() const {
    return segment_registry_;
}

std::vector<StandbySegmentInfo> StandbyMetadataStore::GetAllSegments() const {
    std::shared_lock lock(mutex_);
    return segment_registry_.GetAllSegments();
}

bool StandbyMetadataStore::PutWeightMetadata(
    const WeightRevisionMetadata& metadata) {
    std::unique_lock lock(mutex_);
    weight_metadata_[metadata.identity] = metadata;
    return true;
}

std::optional<WeightRevisionMetadata> StandbyMetadataStore::GetWeightMetadata(
    const WeightRevisionIdentity& identity) const {
    std::shared_lock lock(mutex_);
    const auto it = weight_metadata_.find(identity);
    return it == weight_metadata_.end()
               ? std::nullopt
               : std::optional<WeightRevisionMetadata>(it->second);
}

bool StandbyMetadataStore::PutWeightMetadataAndOperation(
    const WeightRevisionMetadata& metadata,
    const std::optional<WeightResidencyOperation>& operation) {
    std::unique_lock lock(mutex_);
    weight_metadata_[metadata.identity] = metadata;
    if (operation.has_value()) {
        weight_operations_[operation->operation_id] = *operation;
        if (operation->operation_id < std::numeric_limits<uint64_t>::max()) {
            next_weight_operation_id_ = std::max(next_weight_operation_id_,
                                                 operation->operation_id + 1);
        }
    }
    return true;
}

std::optional<uint64_t>
StandbyMetadataStore::GetWeightMetadataTombstoneGeneration(
    const WeightRevisionIdentity& identity) const {
    std::shared_lock lock(mutex_);
    const auto it = weight_metadata_tombstones_.find(identity);
    return it == weight_metadata_tombstones_.end()
               ? std::nullopt
               : std::optional<uint64_t>(it->second);
}

bool StandbyMetadataStore::RemoveWeightMetadata(
    const WeightRevisionIdentity& identity, uint64_t metadata_generation) {
    std::unique_lock lock(mutex_);
    weight_metadata_.erase(identity);
    weight_metadata_tombstones_[identity] = metadata_generation;
    return true;
}

bool StandbyMetadataStore::PutWeightLease(const WeightRevisionLease& lease) {
    std::unique_lock lock(mutex_);
    weight_leases_[lease.lease_id] = lease;
    if (lease.lease_id < std::numeric_limits<uint64_t>::max()) {
        next_weight_lease_id_ =
            std::max(next_weight_lease_id_, lease.lease_id + 1);
    }
    return true;
}

std::optional<WeightRevisionLease> StandbyMetadataStore::GetWeightLease(
    uint64_t lease_id) const {
    std::shared_lock lock(mutex_);
    const auto it = weight_leases_.find(lease_id);
    return it == weight_leases_.end()
               ? std::nullopt
               : std::optional<WeightRevisionLease>(it->second);
}

std::optional<WeightRevisionLease>
StandbyMetadataStore::GetWeightLeaseTombstone(uint64_t lease_id) const {
    std::shared_lock lock(mutex_);
    const auto it = weight_lease_tombstones_.find(lease_id);
    return it == weight_lease_tombstones_.end()
               ? std::nullopt
               : std::optional<WeightRevisionLease>(it->second);
}

bool StandbyMetadataStore::RemoveWeightLease(
    uint64_t lease_id, const WeightRevisionIdentity& identity,
    uint64_t fenced_metadata_generation) {
    std::unique_lock lock(mutex_);
    auto it = weight_leases_.find(lease_id);
    WeightRevisionLease tombstone{
        .lease_id = lease_id,
        .identity = identity,
        .holder = {},
        .expires_at_ms = 0,
        .fenced_metadata_generation = fenced_metadata_generation,
    };
    if (it != weight_leases_.end()) {
        tombstone = it->second;
        weight_leases_.erase(it);
    }
    weight_lease_tombstones_[lease_id] = std::move(tombstone);
    return true;
}

bool StandbyMetadataStore::PutWeightOperation(
    const WeightResidencyOperation& operation) {
    std::unique_lock lock(mutex_);
    weight_operations_[operation.operation_id] = operation;
    if (operation.operation_id < std::numeric_limits<uint64_t>::max()) {
        next_weight_operation_id_ =
            std::max(next_weight_operation_id_, operation.operation_id + 1);
    }
    return true;
}

std::optional<WeightResidencyOperation>
StandbyMetadataStore::GetWeightOperation(uint64_t operation_id) const {
    std::shared_lock lock(mutex_);
    const auto it = weight_operations_.find(operation_id);
    return it == weight_operations_.end()
               ? std::nullopt
               : std::optional<WeightResidencyOperation>(it->second);
}

bool StandbyMetadataStore::RestoreWeightMetadata(
    const WeightMetadataSnapshot& snapshot) {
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
    weight_metadata_ = std::move(metadata);
    weight_metadata_tombstones_.clear();
    weight_leases_ = std::move(leases);
    weight_lease_tombstones_.clear();
    weight_operations_ = std::move(operations);
    weight_lineages_ = std::move(lineages);
    next_weight_lease_id_ = snapshot.next_lease_id;
    next_weight_operation_id_ = snapshot.next_operation_id;
    return true;
}

WeightMetadataSnapshot StandbyMetadataStore::SnapshotWeightMetadataLocked()
    const {
    WeightMetadataSnapshot snapshot{
        .schema_version = kWeightMetadataSchemaVersion,
        .metadata = {},
        .leases = {},
        .operations = {},
        .next_lease_id = next_weight_lease_id_,
        .next_operation_id = next_weight_operation_id_,
    };
    snapshot.metadata.reserve(weight_metadata_.size());
    for (const auto& [identity, metadata] : weight_metadata_) {
        (void)identity;
        snapshot.metadata.push_back(metadata);
    }
    snapshot.leases.reserve(weight_leases_.size());
    for (const auto& [lease_id, lease] : weight_leases_) {
        (void)lease_id;
        snapshot.leases.push_back(lease);
    }
    snapshot.operations.reserve(weight_operations_.size());
    for (const auto& [operation_id, operation] : weight_operations_) {
        (void)operation_id;
        snapshot.operations.push_back(operation);
    }
    if (!weight_lineages_.empty()) {
        snapshot.lineages = std::vector<WeightLineageMetadata>{};
        snapshot.lineages.value().reserve(weight_lineages_.size());
        for (const auto& [identity, lineage] : weight_lineages_) {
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

WeightMetadataSnapshot StandbyMetadataStore::SnapshotWeightMetadata() const {
    std::shared_lock lock(mutex_);
    return SnapshotWeightMetadataLocked();
}

void StandbyMetadataStore::Snapshot(
    std::vector<StandbyObjectEntry>& out) const {
    std::shared_lock lock(mutex_);
    out.clear();
    for (const auto& [tenant_id, objects] : store_) {
        for (const auto& [key, metadata] : objects) {
            out.push_back({tenant_id, key, metadata});
        }
    }
}

bool StandbyMetadataStore::ValidateReplicaIds(ReplicaID& max_replica_id) const {
    std::shared_lock lock(mutex_);
    max_replica_id = 0;
    for (const auto& [name, record] : object_uploads_) {
        (void)name;
        if (record.replica_id == 0 ||
            record.replica_id == std::numeric_limits<ReplicaID>::max())
            return false;
        max_replica_id = std::max(max_replica_id, record.replica_id);
    }
    for (const auto& [tenant_id, objects] : store_) {
        (void)tenant_id;
        for (const auto& [key, metadata] : objects) {
            (void)key;
            if (!ValidateMetadataReplicaIds(metadata.replicas, max_replica_id))
                return false;
        }
    }
    return true;
}

bool StandbyMetadataStore::DrainChunk(size_t count,
                                      std::vector<StandbyObjectEntry>& out) {
    out.clear();
    if (count == 0) {
        return false;
    }

    std::unique_lock lock(mutex_);
    out.reserve(count);
    while (!store_.empty() && out.size() < count) {
        auto tenant = store_.begin();
        auto object = tenant->second.extract(tenant->second.begin());
        out.push_back({tenant->first, std::move(object.key()),
                       std::move(object.mapped())});
        if (tenant->second.empty()) {
            store_.erase(tenant);
        }
    }
    return true;
}

StandbyMetadataStore::ScopedSnapshotReader
StandbyMetadataStore::OpenSnapshotReader() const {
    return ScopedSnapshotReader(*this);
}

}  // namespace mooncake
