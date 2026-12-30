#include "ha/standby_metadata_store.h"

#include <algorithm>
#include <atomic>
#include <limits>
#include <thread>
#include <unordered_set>

namespace mooncake {
namespace {

constexpr size_t kParallelThreshold = 65536;
constexpr size_t kMaxParallelWorkers = 32;

size_t ResolveParallelWorkerCount(size_t task_count) {
    const size_t hw = std::max<size_t>(1, std::thread::hardware_concurrency());
    return std::min({kMaxParallelWorkers, task_count, hw});
}

bool ValidTarget(const ObjectReplicaTarget& target) {
    return (target.provider == "oss" || target.provider == "s3") &&
           !target.endpoint.empty() && !target.bucket.empty() &&
           !target.prefix.empty();
}

bool ValidateMetadataReplicaIds(
    const std::vector<Replica::Descriptor>& replicas,
    ReplicaID& max_replica_id) {
    if (replicas.size() <= 4) {
        for (size_t i = 0; i < replicas.size(); ++i) {
            const ReplicaID id = replicas[i].id;
            if (id == 0 || id == std::numeric_limits<ReplicaID>::max()) {
                return false;
            }
            for (size_t j = 0; j < i; ++j) {
                if (replicas[j].id == id) {
                    return false;
                }
            }
            max_replica_id = std::max(max_replica_id, id);
        }
        return true;
    }
    std::unordered_set<ReplicaID> object_ids;
    object_ids.reserve(replicas.size());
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

StandbyMetadataStore::~StandbyMetadataStore() {
    if (total_key_count_.load(std::memory_order_acquire) < kParallelThreshold) {
        return;
    }
    std::vector<TenantStore> non_empty;
    non_empty.reserve(kShardCount);
    for (auto& shard : shards_) {
        if (!shard.store.empty()) {
            non_empty.push_back(std::move(shard.store));
            shard.key_count = 0;
        }
    }
    total_key_count_.store(0, std::memory_order_release);
    ReleaseStoresParallel(std::move(non_empty));
}

void StandbyMetadataStore::ReleaseStoresParallel(
    std::vector<TenantStore>&& stores) {
    if (stores.empty()) {
        return;
    }
    const size_t workers = ResolveParallelWorkerCount(stores.size());
    if (workers <= 1) {
        stores.clear();
        return;
    }
    std::atomic<size_t> next{0};
    std::vector<std::thread> threads;
    threads.reserve(workers);
    for (size_t w = 0; w < workers; ++w) {
        threads.emplace_back([&] {
            while (true) {
                const size_t idx = next.fetch_add(1, std::memory_order_relaxed);
                if (idx >= stores.size()) {
                    break;
                }
                TenantStore drop = std::move(stores[idx]);
                (void)drop;
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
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
    std::lock_guard<std::mutex> aux_lock(aux_mutex_);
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
        auto& shard = shards_[ShardIndex(key)];
        std::lock_guard<std::mutex> shard_lock(shard.mutex);
        auto stored_tenant = shard.store.find(tenant);
        if (stored_tenant != shard.store.end()) {
            if (stored_tenant->second.erase(key) > 0) {
                --shard.key_count;
                total_key_count_.fetch_sub(1, std::memory_order_relaxed);
            }
            if (stored_tenant->second.empty()) {
                shard.store.erase(stored_tenant);
            }
        }
    } else if (!mutation.metadata_payload.empty()) {
        auto& shard = shards_[ShardIndex(key)];
        std::lock_guard<std::mutex> shard_lock(shard.mutex);
        auto& tenant_objects = shard.store[tenant];
        auto [it, inserted] =
            tenant_objects.insert_or_assign(key, payload.ToStandbyMetadata());
        (void)it;
        if (inserted) {
            ++shard.key_count;
            total_key_count_.fetch_add(1, std::memory_order_relaxed);
        }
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
    std::lock_guard<std::mutex> lock(aux_mutex_);
    object_storage_target_ = snapshot.target;
    object_uploads_ = std::move(records);
    object_upload_names_ = std::move(ids);
    return true;
}

bool StandbyMetadataStore::HasObjectReplicaState() const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    return object_storage_target_.has_value();
}

ObjectReplicaSnapshot StandbyMetadataStore::SnapshotObjectReplicas() const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    ObjectReplicaSnapshot snapshot;
    snapshot.target = object_storage_target_;
    snapshot.records.reserve(object_uploads_.size());
    for (const auto& [name, record] : object_uploads_) {
        snapshot.records.push_back(record);
    }
    return snapshot;
}

namespace {

const std::string& NormalizeTenantRef(const std::string& tenant_id) noexcept {
    return tenant_id.empty() ? TenantId::Default().value() : tenant_id;
}

template <typename ShardT, typename MetadataT>
bool PutMetadataIntoShardLocked(ShardT& shard, const std::string& tenant,
                                const std::string& key, MetadataT&& metadata,
                                int64_t& key_delta) {
    auto [it, inserted] = shard.store[tenant].insert_or_assign(
        key, std::forward<MetadataT>(metadata));
    (void)it;
    if (inserted) {
        ++shard.key_count;
        ++key_delta;
    }
    return true;
}

}  // namespace

bool StandbyMetadataStore::PutMetadata(const std::string& tenant_id,
                                       const std::string& key,
                                       const StandbyObjectMetadata& metadata) {
    const std::string& tenant = NormalizeTenantRef(tenant_id);
    auto& shard = shards_[ShardIndex(key)];
    int64_t key_delta = 0;
    {
        std::lock_guard<std::mutex> lock(shard.mutex);
        PutMetadataIntoShardLocked(shard, tenant, key, metadata, key_delta);
    }
    if (key_delta > 0) {
        total_key_count_.fetch_add(static_cast<size_t>(key_delta),
                                   std::memory_order_relaxed);
    }
    return true;
}

bool StandbyMetadataStore::PutMetadata(const std::string& tenant_id,
                                       const std::string& key,
                                       StandbyObjectMetadata&& metadata) {
    const std::string& tenant = NormalizeTenantRef(tenant_id);
    auto& shard = shards_[ShardIndex(key)];
    int64_t key_delta = 0;
    {
        std::lock_guard<std::mutex> lock(shard.mutex);
        PutMetadataIntoShardLocked(shard, tenant, key, std::move(metadata),
                                   key_delta);
    }
    if (key_delta > 0) {
        total_key_count_.fetch_add(static_cast<size_t>(key_delta),
                                   std::memory_order_relaxed);
    }
    return true;
}

void StandbyMetadataStore::ApplyBatchKeyMutations(BatchKeyMutation* ops,
                                                  const size_t* indices,
                                                  size_t count) {
    int64_t key_delta = 0;
    for (size_t i = 0; i < count; ++i) {
        auto& op = ops[indices[i]];
        const std::string& tenant = NormalizeTenantRef(*op.tenant_id);
        const std::string& key = *op.key;
        auto& shard = shards_[ShardIndex(key)];
        std::lock_guard<std::mutex> lock(shard.mutex);
        if (op.is_put) {
            PutMetadataIntoShardLocked(shard, tenant, key,
                                       std::move(op.metadata), key_delta);
        } else {
            auto tenant_it = shard.store.find(tenant);
            if (tenant_it == shard.store.end()) {
                op.remove_missed = true;
                continue;
            }
            auto obj_it = tenant_it->second.find(key);
            if (obj_it == tenant_it->second.end()) {
                op.remove_missed = true;
                continue;
            }
            tenant_it->second.erase(obj_it);
            --shard.key_count;
            --key_delta;
            if (tenant_it->second.empty()) {
                shard.store.erase(tenant_it);
            }
        }
    }
    if (key_delta > 0) {
        total_key_count_.fetch_add(static_cast<size_t>(key_delta),
                                   std::memory_order_relaxed);
    } else if (key_delta < 0) {
        total_key_count_.fetch_sub(static_cast<size_t>(-key_delta),
                                   std::memory_order_relaxed);
    }
}

bool StandbyMetadataStore::RestoreMetadata(
    const std::string& tenant_id, const std::string& key,
    const StandbyObjectMetadata& metadata) {
    const auto tenant = NormalizeTenantId(tenant_id);
    auto& shard = shards_[ShardIndex(key)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    const bool inserted = shard.store[tenant].emplace(key, metadata).second;
    if (inserted) {
        ++shard.key_count;
        total_key_count_.fetch_add(1, std::memory_order_relaxed);
    }
    return inserted;
}

bool StandbyMetadataStore::Put(const std::string& key,
                               const std::string& payload) {
    (void)payload;
    return PutMetadata("default", key, StandbyObjectMetadata{});
}

std::optional<StandbyObjectMetadata> StandbyMetadataStore::GetMetadata(
    const std::string& tenant_id, const std::string& key) const {
    const auto tenant = NormalizeTenantId(tenant_id);
    const auto& shard = shards_[ShardIndex(key)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto tenant_it = shard.store.find(tenant);
    if (tenant_it == shard.store.end()) {
        return std::nullopt;
    }
    auto object = tenant_it->second.find(key);
    return object == tenant_it->second.end()
               ? std::nullopt
               : std::optional<StandbyObjectMetadata>(object->second);
}

bool StandbyMetadataStore::Remove(const std::string& tenant_id,
                                  const std::string& key) {
    const auto tenant = NormalizeTenantId(tenant_id);
    auto& shard = shards_[ShardIndex(key)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto tenant_it = shard.store.find(tenant);
    if (tenant_it == shard.store.end() || tenant_it->second.erase(key) == 0) {
        return false;
    }
    --shard.key_count;
    total_key_count_.fetch_sub(1, std::memory_order_relaxed);
    if (tenant_it->second.empty()) {
        shard.store.erase(tenant_it);
    }
    return true;
}

bool StandbyMetadataStore::Exists(const std::string& tenant_id,
                                  const std::string& key) const {
    const auto tenant = NormalizeTenantId(tenant_id);
    const auto& shard = shards_[ShardIndex(key)];
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto tenant_it = shard.store.find(tenant);
    return tenant_it != shard.store.end() && tenant_it->second.contains(key);
}

size_t StandbyMetadataStore::GetKeyCountForTenant(
    const std::string& tenant_id) const {
    const auto tenant = NormalizeTenantId(tenant_id);
    size_t count = 0;
    for (const auto& shard : shards_) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto tenant_it = shard.store.find(tenant);
        if (tenant_it != shard.store.end()) {
            count += tenant_it->second.size();
        }
    }
    return count;
}

size_t StandbyMetadataStore::GetKeyCount() const {
    return total_key_count_.load(std::memory_order_acquire);
}

void StandbyMetadataStore::Clear() {
    std::vector<TenantStore> detached;
    const bool parallel =
        total_key_count_.load(std::memory_order_acquire) >= kParallelThreshold;
    {
        std::lock_guard<std::mutex> aux_lock(aux_mutex_);
        if (parallel) {
            detached.reserve(kShardCount);
        }
        for (auto& shard : shards_) {
            std::lock_guard<std::mutex> shard_lock(shard.mutex);
            if (!shard.store.empty()) {
                if (parallel) {
                    detached.push_back(std::move(shard.store));
                } else {
                    shard.store.clear();
                }
                shard.key_count = 0;
            }
        }
        total_key_count_.store(0, std::memory_order_release);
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
    if (parallel) {
        ReleaseStoresParallel(std::move(detached));
    }
}

bool StandbyMetadataStore::PutWeightMetadata(
    const WeightRevisionMetadata& metadata) {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    weight_metadata_[metadata.identity] = metadata;
    return true;
}

std::optional<WeightRevisionMetadata> StandbyMetadataStore::GetWeightMetadata(
    const WeightRevisionIdentity& identity) const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    const auto it = weight_metadata_.find(identity);
    return it == weight_metadata_.end()
               ? std::nullopt
               : std::optional<WeightRevisionMetadata>(it->second);
}

bool StandbyMetadataStore::PutWeightMetadataAndOperation(
    const WeightRevisionMetadata& metadata,
    const std::optional<WeightResidencyOperation>& operation) {
    std::lock_guard<std::mutex> lock(aux_mutex_);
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
    std::lock_guard<std::mutex> lock(aux_mutex_);
    const auto it = weight_metadata_tombstones_.find(identity);
    return it == weight_metadata_tombstones_.end()
               ? std::nullopt
               : std::optional<uint64_t>(it->second);
}

bool StandbyMetadataStore::RemoveWeightMetadata(
    const WeightRevisionIdentity& identity, uint64_t metadata_generation) {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    weight_metadata_.erase(identity);
    weight_metadata_tombstones_[identity] = metadata_generation;
    return true;
}

bool StandbyMetadataStore::PutWeightLease(const WeightRevisionLease& lease) {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    weight_leases_[lease.lease_id] = lease;
    if (lease.lease_id < std::numeric_limits<uint64_t>::max()) {
        next_weight_lease_id_ =
            std::max(next_weight_lease_id_, lease.lease_id + 1);
    }
    return true;
}

std::optional<WeightRevisionLease> StandbyMetadataStore::GetWeightLease(
    uint64_t lease_id) const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    const auto it = weight_leases_.find(lease_id);
    return it == weight_leases_.end()
               ? std::nullopt
               : std::optional<WeightRevisionLease>(it->second);
}

std::optional<WeightRevisionLease>
StandbyMetadataStore::GetWeightLeaseTombstone(uint64_t lease_id) const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    const auto it = weight_lease_tombstones_.find(lease_id);
    return it == weight_lease_tombstones_.end()
               ? std::nullopt
               : std::optional<WeightRevisionLease>(it->second);
}

bool StandbyMetadataStore::RemoveWeightLease(
    uint64_t lease_id, const WeightRevisionIdentity& identity,
    uint64_t fenced_metadata_generation) {
    std::lock_guard<std::mutex> lock(aux_mutex_);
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
    std::lock_guard<std::mutex> lock(aux_mutex_);
    weight_operations_[operation.operation_id] = operation;
    if (operation.operation_id < std::numeric_limits<uint64_t>::max()) {
        next_weight_operation_id_ =
            std::max(next_weight_operation_id_, operation.operation_id + 1);
    }
    return true;
}

std::optional<WeightResidencyOperation>
StandbyMetadataStore::GetWeightOperation(uint64_t operation_id) const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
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

    std::lock_guard<std::mutex> lock(aux_mutex_);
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

WeightMetadataSnapshot StandbyMetadataStore::SnapshotWeightMetadata() const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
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

void StandbyMetadataStore::Snapshot(
    std::vector<StandbyObjectEntry>& out) const {
    out.clear();
    out.reserve(total_key_count_.load(std::memory_order_acquire));
    for (const auto& shard : shards_) {
        std::lock_guard<std::mutex> lock(shard.mutex);
        for (const auto& [tenant_id, objects] : shard.store) {
            for (const auto& [key, metadata] : objects) {
                out.push_back({tenant_id, key, metadata});
            }
        }
    }
}

bool StandbyMetadataStore::ValidateAuxReplicaIds(
    ReplicaID& max_replica_id) const {
    std::lock_guard<std::mutex> lock(aux_mutex_);
    max_replica_id = 0;
    for (const auto& [name, record] : object_uploads_) {
        (void)name;
        if (record.replica_id == 0 ||
            record.replica_id == std::numeric_limits<ReplicaID>::max()) {
            return false;
        }
        max_replica_id = std::max(max_replica_id, record.replica_id);
    }
    return true;
}

bool StandbyMetadataStore::ValidateReplicaIds(ReplicaID& max_replica_id) const {
    if (!ValidateAuxReplicaIds(max_replica_id)) {
        return false;
    }

    auto validate_shard = [&](size_t shard_index, ReplicaID& shard_max) {
        const auto& shard = shards_[shard_index];
        std::lock_guard<std::mutex> lock(shard.mutex);
        for (const auto& [tenant_id, objects] : shard.store) {
            (void)tenant_id;
            for (const auto& [key, metadata] : objects) {
                (void)key;
                if (!ValidateMetadataReplicaIds(metadata.replicas, shard_max)) {
                    return false;
                }
            }
        }
        return true;
    };

    const size_t total = total_key_count_.load(std::memory_order_acquire);
    const size_t workers = total >= kParallelThreshold
                               ? ResolveParallelWorkerCount(kShardCount)
                               : 1;
    if (workers <= 1) {
        for (size_t s = 0; s < kShardCount; ++s) {
            if (!validate_shard(s, max_replica_id)) {
                return false;
            }
        }
        return true;
    }

    std::atomic<size_t> next_shard{0};
    std::atomic<bool> failed{false};
    std::vector<ReplicaID> worker_max(workers, 0);
    std::vector<std::thread> threads;
    threads.reserve(workers);
    for (size_t w = 0; w < workers; ++w) {
        threads.emplace_back([&, w] {
            ReplicaID local_max = 0;
            while (!failed.load(std::memory_order_relaxed)) {
                const size_t s =
                    next_shard.fetch_add(1, std::memory_order_relaxed);
                if (s >= kShardCount) {
                    break;
                }
                if (!validate_shard(s, local_max)) {
                    failed.store(true, std::memory_order_release);
                    return;
                }
            }
            worker_max[w] = local_max;
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    if (failed.load(std::memory_order_acquire)) {
        return false;
    }
    for (const ReplicaID m : worker_max) {
        max_replica_id = std::max(max_replica_id, m);
    }
    return true;
}

bool StandbyMetadataStore::DrainChunk(size_t count,
                                      std::vector<StandbyObjectEntry>& out) {
    out.clear();
    if (count == 0) {
        return false;
    }

    out.reserve(count);
    for (auto& shard : shards_) {
        if (out.size() >= count) {
            break;
        }
        std::lock_guard<std::mutex> lock(shard.mutex);
        while (!shard.store.empty() && out.size() < count) {
            auto tenant = shard.store.begin();
            auto object = tenant->second.extract(tenant->second.begin());
            out.push_back({tenant->first, std::move(object.key()),
                           std::move(object.mapped())});
            --shard.key_count;
            total_key_count_.fetch_sub(1, std::memory_order_relaxed);
            if (tenant->second.empty()) {
                shard.store.erase(tenant);
            }
        }
    }
    return true;
}

StandbyMetadataStore::SnapshotCursor
StandbyMetadataStore::BeginSnapshotTraversal() const {
    for (size_t s = 0; s < kShardCount; ++s) {
        const auto& shard = shards_[s];
        std::lock_guard<std::mutex> lock(shard.mutex);
        auto tenant = shard.store.cbegin();
        while (tenant != shard.store.cend() && tenant->second.empty()) {
            ++tenant;
        }
        if (tenant != shard.store.cend()) {
            return SnapshotCursor(this, s, tenant, shard.store.cend(),
                                  tenant->second.cbegin(), false);
        }
    }
    return SnapshotCursor(this, kShardCount, TenantStore::const_iterator(),
                          TenantStore::const_iterator(),
                          ObjectStore::const_iterator(), true);
}

bool StandbyMetadataStore::CopyNextSnapshotChunk(
    size_t count, SnapshotCursor& cursor,
    std::vector<StandbyObjectEntry>& out) const {
    out.clear();
    if (count == 0 || cursor.store_ != this) {
        return false;
    }

    out.reserve(count);
    while (!cursor.done_ && out.size() < count) {
        bool reached_shard_end = false;
        {
            const auto& shard = shards_[cursor.shard_index_];
            std::lock_guard<std::mutex> lock(shard.mutex);
            while (cursor.tenant_ != cursor.tenant_end_ && out.size() < count) {
                const auto& objects = cursor.tenant_->second;
                while (cursor.object_ != objects.cend() && out.size() < count) {
                    out.push_back({cursor.tenant_->first, cursor.object_->first,
                                   cursor.object_->second});
                    ++cursor.object_;
                }
                if (cursor.object_ == objects.cend()) {
                    ++cursor.tenant_;
                    while (cursor.tenant_ != cursor.tenant_end_ &&
                           cursor.tenant_->second.empty()) {
                        ++cursor.tenant_;
                    }
                    if (cursor.tenant_ != cursor.tenant_end_) {
                        cursor.object_ = cursor.tenant_->second.cbegin();
                    }
                }
            }
            reached_shard_end = (cursor.tenant_ == cursor.tenant_end_);
        }
        if (reached_shard_end) {
            size_t next_shard = cursor.shard_index_ + 1;
            cursor.done_ = true;
            for (; next_shard < kShardCount; ++next_shard) {
                const auto& candidate = shards_[next_shard];
                std::lock_guard<std::mutex> next_lock(candidate.mutex);
                auto tenant = candidate.store.cbegin();
                while (tenant != candidate.store.cend() &&
                       tenant->second.empty()) {
                    ++tenant;
                }
                if (tenant != candidate.store.cend()) {
                    cursor.shard_index_ = next_shard;
                    cursor.tenant_ = tenant;
                    cursor.tenant_end_ = candidate.store.cend();
                    cursor.object_ = tenant->second.cbegin();
                    cursor.done_ = false;
                    break;
                }
            }
        }
    }
    return true;
}

}  // namespace mooncake
