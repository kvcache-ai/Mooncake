#pragma once

#include <cstddef>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "replica.h"
#include "types.h"
#include "weight_metadata_store.h"
#include "storage/distributed/object_replica_state.h"

namespace mooncake {

inline std::string NormalizeTenantId(std::string_view tenant_id) {
    return TenantId(std::string(tenant_id)).value();
}

/**
 * @brief Metadata structure for Standby to store and restore object information
 *
 * This structure contains all essential metadata information needed by Standby
 * to immediately serve as Primary when promoted.
 */
struct StandbyObjectMetadata {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<Replica::Descriptor> replicas;
    // NOTE: Lease information is NOT stored because:
    // 1. Standby does not perform eviction, so lease info is not used
    // 2. After promotion, new Primary should grant fresh leases, not restore
    // old ones
    // Soft pin is also omitted because it is runtime-only eviction-priority
    // state; promoted objects resume as ordinary cache.
    std::string group_id;  // Tenant group identifier
    ObjectDataType data_type{
        ObjectDataType::UNKNOWN};                  // Data type classification
    struct_pack::compatible<bool, 1> hard_pinned;  // Eviction protection

    struct_pack::compatible<std::string, 2> session_id;
    struct_pack::compatible<uint64_t, 3> object_checksum;
    struct_pack::compatible<std::string, 4> residency_affinity_id;
    struct_pack::compatible<KVCacheKind, 5> kv_cache_kind;

    StandbyObjectMetadata() = default;

    YLT_REFL(StandbyObjectMetadata, client_id, size, replicas, group_id,
             data_type, hard_pinned, session_id, object_checksum,
             residency_affinity_id, kv_cache_kind);

    // Check if this metadata has valid replicas
    bool HasReplicas() const { return !replicas.empty(); }
};

/**
 * Segment info stored in standby's segment registry.
 * Used for recovering segment view after promotion.
 */
struct StandbySegmentInfo {
    std::string segment_name;
    std::string transport_endpoint;
    uint64_t capacity{0};
    bool is_memory_segment{false};
    std::string file_path;  // empty for memory segments

    YLT_REFL(StandbySegmentInfo, segment_name, transport_endpoint, capacity,
             is_memory_segment, file_path);
};

/**
 * @brief Standby object entry with tenant-aware key
 *
 * Replaces std::pair<std::string, StandbyObjectMetadata> for cleaner
 * struct_pack serialization and explicit tenant_id support.
 */
struct StandbyObjectEntry {
    std::string tenant_id{"default"};
    std::string key;
    StandbyObjectMetadata metadata;

    YLT_REFL(StandbyObjectEntry, tenant_id, key, metadata);
};

/**
 * Complete snapshot exported from standby at promotion time.
 * Includes applied OpLog sequence ID, all object metadata,
 * and all registered segments.
 */
struct StandbySnapshot {
    uint64_t oplog_sequence_id{0};
    std::vector<StandbySegmentInfo> segments;
    std::vector<StandbyObjectEntry> objects;
    struct_pack::compatible<WeightMetadataSnapshot, 1> weight_metadata;
    struct_pack::compatible<ObjectReplicaSnapshot, 2> object_storage;

    YLT_REFL(StandbySnapshot, oplog_sequence_id, segments, objects,
             weight_metadata, object_storage);
};

/**
 * @brief Payload structure for struct_pack serialization (msgpack binary
 * format)
 *
 * Now uses UUID directly since struct_pack natively supports std::pair.
 */
struct MetadataPayload {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<Replica::Descriptor> replicas;
    struct_pack::compatible<std::string, 1> group_id;      // Tenant group
    struct_pack::compatible<ObjectDataType, 1> data_type;  // Data type
    struct_pack::compatible<bool, 1> hard_pinned;          // Hard pin state

    struct_pack::compatible<std::string, 2> session_id;
    struct_pack::compatible<uint64_t, 3> object_checksum;
    struct_pack::compatible<std::string, 4> residency_affinity_id;
    struct_pack::compatible<KVCacheKind, 5> kv_cache_kind;

    YLT_REFL(MetadataPayload, client_id, size, replicas, group_id, data_type,
             hard_pinned, session_id, object_checksum, residency_affinity_id,
             kv_cache_kind);

    // Convert to StandbyObjectMetadata
    StandbyObjectMetadata ToStandbyMetadata() const& {
        StandbyObjectMetadata meta;
        meta.client_id = client_id;
        meta.size = size;
        meta.replicas = replicas;
        meta.group_id = group_id.value_or("");
        meta.session_id = session_id.value_or("");
        meta.object_checksum = object_checksum;
        meta.data_type = data_type.value_or(ObjectDataType::UNKNOWN);
        meta.hard_pinned = hard_pinned.value_or(false);
        meta.residency_affinity_id = residency_affinity_id.value_or("");
        meta.kv_cache_kind = kv_cache_kind.value_or(KVCacheKind::UNSPECIFIED);
        return meta;
    }

    StandbyObjectMetadata ToStandbyMetadata() && {
        StandbyObjectMetadata meta;
        meta.client_id = client_id;
        meta.size = size;
        meta.replicas = std::move(replicas);
        meta.group_id =
            group_id.has_value() ? std::move(group_id.value()) : std::string{};
        meta.session_id = session_id.has_value() ? std::move(session_id.value())
                                                 : std::string{};
        meta.object_checksum = object_checksum;
        meta.data_type = data_type.value_or(ObjectDataType::UNKNOWN);
        meta.hard_pinned = hard_pinned.value_or(false);
        meta.residency_affinity_id =
            residency_affinity_id.has_value()
                ? std::move(residency_affinity_id.value())
                : std::string{};
        meta.kv_cache_kind = kv_cache_kind.value_or(KVCacheKind::UNSPECIFIED);
        return meta;
    }
};

/**
 * Thread-safe registry of segments known to standby.
 * Maintained by applying SEGMENT_MOUNT/UNMOUNT/UPDATE OpLog events.
 * Used to reconstruct segment view after promotion.
 */
class StandbySegmentRegistry {
   public:
    StandbySegmentRegistry() = default;

    // Segment lifecycle events
    void OnSegmentMount(const StandbySegmentInfo& info);
    void OnSegmentUnmount(const std::string& transport_endpoint);
    void OnSegmentUpdate(const StandbySegmentInfo& info);

    // Queries
    bool HasSegment(const std::string& transport_endpoint) const;
    std::optional<StandbySegmentInfo> GetSegment(
        const std::string& transport_endpoint) const;
    std::vector<StandbySegmentInfo> GetAllSegments() const;
    void Clear();

   private:
    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, StandbySegmentInfo> segments_by_endpoint_;
};

/**
 * @brief Abstract interface for metadata storage on Standby
 *
 * This interface provides basic operations for storing and managing object
 * metadata. In a full implementation, this would mirror MasterService's
 * metadata_shards_ structure.
 */
class MetadataStore {
   public:
    virtual ~MetadataStore() = default;

    virtual bool ApplyObjectReplicaMutation(
        const std::string& tenant_id, const std::string& key,
        const ObjectReplicaMutation& mutation) {
        return false;
    }

    struct BatchKeyMutation {
        bool is_put{true};
        const std::string* tenant_id{nullptr};
        const std::string* key{nullptr};
        StandbyObjectMetadata metadata;
        bool remove_missed{false};
    };

    // NEW: tenant-aware methods (primary API)
    virtual bool PutMetadata(const std::string& tenant_id,
                             const std::string& key,
                             StandbyObjectMetadata metadata) = 0;
    virtual bool SupportsConcurrentShardApply() const noexcept { return false; }
    virtual size_t ShardIndexForKey(std::string_view /*key*/) const noexcept {
        return 0;
    }
    // Applies a worker's slice of key-scoped mutations (all mapped to shards
    // disjoint from other concurrent workers) in ascending index order.
    virtual void ApplyBatchKeyMutations(BatchKeyMutation* ops,
                                        const size_t* indices, size_t count) {
        for (size_t i = 0; i < count; ++i) {
            auto& op = ops[indices[i]];
            if (op.is_put) {
                PutMetadata(*op.tenant_id, *op.key, std::move(op.metadata));
            } else {
                op.remove_missed = !Remove(*op.tenant_id, *op.key);
            }
        }
    }
    virtual std::optional<StandbyObjectMetadata> GetMetadata(
        const std::string& tenant_id, const std::string& key) const = 0;
    virtual bool Remove(const std::string& tenant_id,
                        const std::string& key) = 0;
    virtual bool Exists(const std::string& tenant_id,
                        const std::string& key) const = 0;
    virtual size_t GetKeyCountForTenant(const std::string& tenant_id) const = 0;

    // DEPRECATED: key-only overloads delegate to tenant-aware with "default"
    virtual bool PutMetadata(const std::string& key,
                             StandbyObjectMetadata metadata) {
        return PutMetadata("default", key, std::move(metadata));
    }
    virtual std::optional<StandbyObjectMetadata> GetMetadata(
        const std::string& key) const {
        return GetMetadata("default", key);
    }
    virtual bool Remove(const std::string& key) {
        return Remove("default", key);
    }
    virtual bool Exists(const std::string& key) const {
        return Exists("default", key);
    }

    // NOTE: legacy Put(key, payload) remains as default-tenant delegate.
    // StandbyMetadataStore and MockMetadataStore continue to implement it.
    virtual bool Put(const std::string& key,
                     const std::string& payload = std::string()) = 0;

    // GetKeyCount semantics unchanged - returns total across ALL tenants
    virtual size_t GetKeyCount() const = 0;

    virtual bool PutWeightMetadata(const WeightRevisionMetadata& metadata) = 0;
    // Publish both records as one observable state for snapshot readers.
    virtual bool PutWeightMetadataAndOperation(
        const WeightRevisionMetadata& metadata,
        const std::optional<WeightResidencyOperation>& operation) = 0;
    virtual std::optional<WeightRevisionMetadata> GetWeightMetadata(
        const WeightRevisionIdentity& identity) const = 0;
    virtual std::optional<uint64_t> GetWeightMetadataTombstoneGeneration(
        const WeightRevisionIdentity& identity) const = 0;
    virtual bool RemoveWeightMetadata(const WeightRevisionIdentity& identity,
                                      uint64_t metadata_generation) = 0;

    virtual bool PutWeightLease(const WeightRevisionLease& lease) = 0;
    virtual std::optional<WeightRevisionLease> GetWeightLease(
        uint64_t lease_id) const = 0;
    virtual std::optional<WeightRevisionLease> GetWeightLeaseTombstone(
        uint64_t lease_id) const = 0;
    virtual bool RemoveWeightLease(uint64_t lease_id,
                                   const WeightRevisionIdentity& identity,
                                   uint64_t fenced_metadata_generation) = 0;
    virtual bool PutWeightOperation(
        const WeightResidencyOperation& operation) = 0;
    virtual std::optional<WeightResidencyOperation> GetWeightOperation(
        uint64_t operation_id) const = 0;
};

}  // namespace mooncake
