#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "kv_cache_kind.h"
#include "types.h"

namespace mooncake {
namespace ha {
namespace persistence {

// Control-plane logical subtables stored via PersistenceKvDriver::Ctrl*.
enum class CtrlTable : uint8_t {
    kSegment = 0x04,
};

struct ObjectKeyRef {
    std::string_view tenant_id;
    std::string_view key;
};

struct SegmentAllocKey {
    std::string seg_id;
    uint64_t offset = 0;

    bool operator==(const SegmentAllocKey&) const = default;
};

// Synchronous SPI write views: string_view/span borrow from caller mutations
// during the driver call; blobs own freshly encoded RecordEnvelope payloads.
struct EncodedSegmentAlloc {
    std::string_view seg_id;
    uint64_t offset = 0;
    std::string blob;
};

struct EncodedObjectPut {
    std::string_view tenant_id;
    std::string_view key;
    std::string object_blob;
    std::vector<EncodedSegmentAlloc> allocs;
};

struct EncodedObjectDelete {
    std::string_view tenant_id;
    std::string_view key;
    // Absent deletes the entire object; present replaces it (partial replica
    // eviction/demotion).
    std::optional<std::string> updated_object_blob;
    std::span<const SegmentAllocKey> removed_allocs;
};

struct EncodedCtrlOp {
    CtrlTable table = CtrlTable::kSegment;
    std::string_view key;
    // Present = upsert, absent = delete.
    std::optional<std::string> blob;
};

struct SchemaMeta {
    uint32_t schema_version = 1;
    uint32_t min_reader_version = 1;
    uint32_t write_format_version = 1;
    uint64_t updated_epoch = 0;
    uint64_t updated_at_ms = 0;
    std::map<std::string, std::string> feature_flags;

    bool operator==(const SchemaMeta&) const = default;
};

struct PersistedMemoryLocation {
    uint64_t size = 0;
    uint64_t address = 0;
    std::string protocol;
    std::string endpoint;

    bool operator==(const PersistedMemoryLocation&) const = default;
};

struct PersistedNofLocation {
    uint64_t size = 0;
    uint64_t address = 0;
    std::string protocol;
    std::string endpoint;

    bool operator==(const PersistedNofLocation&) const = default;
};

struct PersistedDiskLocation {
    std::string path;
    uint64_t size = 0;

    bool operator==(const PersistedDiskLocation&) const = default;
};

struct PersistedLocalDiskLocation {
    UUID client_id{0, 0};
    uint64_t size = 0;
    std::string endpoint;

    bool operator==(const PersistedLocalDiskLocation&) const = default;
};

struct PersistedDfsLocation {
    std::string path;
    uint64_t offset = 0;
    uint64_t size = 0;
    uint64_t aligned_size = 0;
    int32_t shard_idx = 0;

    bool operator==(const PersistedDfsLocation&) const = default;
};

struct PersistedSharedKvLocation {
    uint64_t size = 0;
    uint64_t allocation_id = 0;

    bool operator==(const PersistedSharedKvLocation&) const = default;
};

using PersistedReplicaLocation =
    std::variant<std::monostate, PersistedMemoryLocation, PersistedNofLocation,
                 PersistedDiskLocation, PersistedLocalDiskLocation,
                 PersistedDfsLocation, PersistedSharedKvLocation>;

struct PersistedReplica {
    ReplicaID id = 0;
    ReplicaStatus status = ReplicaStatus::UNDEFINED;
    PersistedReplicaLocation location;
    // Opaque protobuf wire bytes preserved across rolling rollbacks so public
    // headers never expose generated protobuf types.
    std::string unknown_fields;

    bool operator==(const PersistedReplica&) const = default;
};

struct PersistedObjectMeta {
    ObjectDataType data_type = ObjectDataType::UNKNOWN;
    KVCacheKind kv_cache_kind = KVCacheKind::UNSPECIFIED;
    bool hard_pinned = false;
    std::optional<uint64_t> checksum;
    std::string group_id;
    std::string session_id;
    std::string residency_affinity_id;
    std::map<std::string, std::string> extensions;
    std::string unknown_fields;

    bool operator==(const PersistedObjectMeta&) const = default;
};

struct PersistedObject {
    UUID owner_client{0, 0};
    uint64_t size = 0;
    std::vector<PersistedReplica> replicas;
    PersistedObjectMeta meta;
    uint64_t write_epoch = 0;
    uint64_t created_at_ms = 0;
    std::string unknown_fields;

    bool operator==(const PersistedObject&) const = default;
};

struct PersistedSegmentAlloc {
    uint64_t offset = 0;
    uint64_t size = 0;
    ReplicaID replica_id = 0;
    std::string tenant_id;
    std::string key;
    bool hard_pinned = false;
    bool multi_replica = false;
    std::string unknown_fields;

    bool operator==(const PersistedSegmentAlloc&) const = default;
};

struct PersistedSegment {
    UUID segment_id{0, 0};
    std::string name;
    uint64_t base = 0;
    uint64_t size = 0;
    std::string te_endpoint;
    std::string protocol;
    std::string host_id;
    UUID owner_client{0, 0};
    uint64_t mounted_epoch = 0;
    uint64_t mounted_at_ms = 0;
    std::string unknown_fields;

    bool operator==(const PersistedSegment&) const = default;
};

struct SegmentAllocMutation {
    std::string seg_id;
    PersistedSegmentAlloc alloc;
};

struct ObjectPutMutation {
    std::string tenant_id;
    std::string key;
    PersistedObject object;
    std::vector<SegmentAllocMutation> allocs;
};

struct ObjectDeleteMutation {
    std::string tenant_id;
    std::string key;
    std::optional<PersistedObject> updated_object;
    std::vector<SegmentAllocKey> removed_allocs;
};

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
