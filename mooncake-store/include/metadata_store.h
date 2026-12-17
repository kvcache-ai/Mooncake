#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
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
 * Segment info stored in standby metadata store.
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
 * @brief OpLog PUT_END wire-format envelope for struct_pack serialization.
 *
 * Kept distinct from StandbyObjectMetadata strictly for binary wire
 * compatibility: struct_pack's type code hashes non-compatible fields, and
 * legacy OpLog entries predate group_id/data_type (which must stay
 * struct_pack::compatible<..., 1> here), whereas batch-OpLog snapshot chunks
 * encode StandbyObjectMetadata with group_id/data_type as base fields.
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

    static MetadataPayload FromStandbyMetadata(
        const StandbyObjectMetadata& meta) {
        MetadataPayload payload;
        payload.client_id = meta.client_id;
        payload.size = meta.size;
        payload.replicas = meta.replicas;
        payload.group_id = meta.group_id;
        payload.data_type = meta.data_type;
        payload.hard_pinned = meta.hard_pinned;
        payload.session_id = meta.session_id;
        payload.object_checksum = meta.object_checksum;
        payload.residency_affinity_id = meta.residency_affinity_id;
        payload.kv_cache_kind = meta.kv_cache_kind;
        return payload;
    }

    // Convert to StandbyObjectMetadata
    StandbyObjectMetadata ToStandbyMetadata() const {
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
};

}  // namespace mooncake
