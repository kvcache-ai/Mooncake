#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/functional/hash.hpp>

#include "cachelib_memory_allocator/Slab.h"
#include <ylt/reflection/user_reflect_macro.hpp>

namespace mooncake {

// Shared value types and allocation facilities used by both architectures.
static constexpr int64_t DEFAULT_CLIENT_LIVE_TTL_SEC = 10;  // in seconds
constexpr const char* DEFAULT_CLUSTER_ID = "mooncake_cluster";
static const size_t DEFAULT_CXL_BASE = 0x100000000ULL;

class BufferAllocatorBase;
class CachelibBufferAllocator;
class OffsetBufferAllocator;
class AllocatedBuffer;

using ObjectKey = std::string;

// Match GoInt64 in etcd builds without generated-header dependencies.
#ifdef STORE_USE_ETCD
using ViewVersionId = long long;
#else
using ViewVersionId = int64_t;
#endif

using UUID = std::pair<uint64_t, uint64_t>;

inline std::ostream& operator<<(std::ostream& os, const UUID& uuid) noexcept {
    os << uuid.first << "-" << uuid.second;
    return os;
}

UUID generate_uuid();

/**
 * @brief Error codes for various operations in the system
 */
enum class ErrorCode : int32_t {
    OK = 0,                ///< Operation successful.
    INTERNAL_ERROR = -1,   ///< Internal error occurred.
    NOT_IMPLEMENTED = -2,  ///< Not implemented.

    // Buffer allocation errors (Range: -20 to -99)
    BUFFER_OVERFLOW = -10,  ///< Insufficient buffer space.

    // Segment selection errors (Range: -100 to -199)
    SHARD_INDEX_OUT_OF_RANGE = -100,  ///< Shard index is out of bounds.
    SEGMENT_NOT_FOUND = -101,         ///< No available segments found.
    SEGMENT_ALREADY_EXISTS = -102,    ///< Segment already exists.
    CLIENT_NOT_FOUND = -103,          ///< Client not found.
    CLIENT_ALREADY_EXISTS = -104,     ///< Client already exists.
    CLIENT_UNHEALTHY =
        -105,  ///< Client is not in a healthy state for the operation.
    NO_AVAILABLE_CANDIDATE =
        -106,  ///< No available write-route candidate found.

    // Handle selection errors (Range: -200 to -299)
    NO_AVAILABLE_HANDLE =
        -200,  ///< Memory allocation failed due to insufficient space.

    // Version errors (Range: -300 to -399)
    INVALID_VERSION = -300,  ///< Invalid version.
    CAS_FAILED = -301,       ///< Compare and Swap failed (Optimistic Locking).

    // Key errors (Range: -400 to -499)
    INVALID_KEY = -400,  ///< Invalid key.

    // Engine errors (Range: -500 to -599)
    WRITE_FAIL = -500,  ///< Write operation failed.

    // Parameter errors (Range: -600 to -699)
    INVALID_PARAMS = -600,  ///< Invalid parameters.
    ILLEGAL_CLIENT = -601,  ///< Illegal client to do the operation.

    // Engine operation errors (Range: -700 to -711)
    INVALID_WRITE = -700,    ///< Invalid write operation.
    INVALID_READ = -701,     ///< Invalid read operation.
    INVALID_REPLICA = -702,  ///< Invalid replica operation.

    // Object errors (Range: -703 to -750)
    REPLICA_IS_NOT_READY = -703,   ///< Replica is not ready.
    OBJECT_NOT_FOUND = -704,       ///< Object not found.
    OBJECT_ALREADY_EXISTS = -705,  ///< Object already exists.
    OBJECT_HAS_LEASE = -706,       ///< Object has lease.
    LEASE_EXPIRED = -707,  ///< Lease expired before data transfer completed.
    OBJECT_HAS_REPLICATION_TASK =
        -708,  ///< Object has ongoing replication task.
    OBJECT_NO_REPLICATION_TASK =
        -709,  ///< Object does not have ongoing replication task.
    REPLICA_NOT_FOUND = -710,       ///< Replica not found.
    REPLICA_ALREADY_EXISTS = -711,  ///< Replica already exists.
    REPLICA_IS_GONE = -712,         ///< Replica existed once, but is gone now.
    REPLICA_NUM_EXCEEDED = -713,    ///< Replica number exceeded.
    REPLICA_IS_PROCESSING =
        -714,  ///< Replica is processing an in-flight write.

    // Transfer errors (Range: -800 to -899)
    TRANSFER_FAIL = -800,  ///< Transfer operation failed.

    // RPC errors (Range: -900 to -999)
    RPC_FAIL = -900,  ///< RPC operation failed.
    HEARTBEAT_RPC_UNREACHABLE =
        -901,  ///< Dedicated heartbeat RPC server unreachable.
    HEARTBEAT_ROUTING_MISMATCH =
        -902,  ///< Client/master heartbeat routing mismatch (one side
               ///< dedicated, the other legacy).

    // High availability errors (Range: -1000 to -1099)
    ETCD_OPERATION_ERROR = -1000,   ///< etcd operation failed.
    ETCD_KEY_NOT_EXIST = -1001,     ///< key not found in etcd.
    ETCD_TRANSACTION_FAIL = -1002,  ///< etcd transaction failed.
    ETCD_CTX_CANCELLED = -1003,     ///< etcd context cancelled.
    OPLOG_ENTRY_NOT_FOUND = -1004,  ///< OpLog entry not found.
    OPLOG_TRIMMED = -1005,          ///< Requested OpLog range was trimmed.
    UNAVAILABLE_IN_CURRENT_STATUS =
        -1010,  ///< Request cannot be done in current status.
    UNAVAILABLE_IN_CURRENT_MODE =
        -1011,  ///< Request cannot be done in current mode.

    // FILE errors (Range: -1100 to -1199)
    FILE_NOT_FOUND = -1100,       ///< File not found.
    FILE_OPEN_FAIL = -1101,       ///< Error open file or write to a exist file.
    FILE_READ_FAIL = -1102,       ///< Error reading file.
    FILE_WRITE_FAIL = -1103,      ///< Error writing file.
    FILE_INVALID_BUFFER = -1104,  ///< File buffer is wrong.
    FILE_LOCK_FAIL = -1105,       ///< File lock operation failed.
    FILE_INVALID_HANDLE = -1106,  ///< Invalid file handle.

    BUCKET_NOT_FOUND = -1200,          ///< Bucket not found.
    BUCKET_ALREADY_EXISTS = -1201,     ///< Bucket already exists.
    KEYS_EXCEED_BUCKET_LIMIT = -1202,  ///< Keys exceed bucket limit.
    KEYS_ULTRA_LIMIT = -1203,          ///< Keys ultra limit.
    UNABLE_OFFLOAD = -1300,     ///< The offload functionality is not enabled
    UNABLE_OFFLOADING = -1301,  ///< Unable offloading.

    // Task errors (Range: -1400 to -1499)
    TASK_NOT_FOUND = -1400,  ///< Task not found.
    TASK_PENDING_LIMIT_EXCEEDED =
        -1401,  ///< Total pending tasks exceed the limit.

    // Tiered backend errors (Range: -1500 to -1599)
    EMPTY_REPLICAS = -1500,
    TIER_NOT_FOUND = -1501,
    DATA_COPY_FAILED = -1502,

    // Store errors (Range: -1600 to -1699)
    SHUTTING_DOWN = -1600,  ///< Store is shutting down, rejecting new requests.
    ASYNC_ENQUEUE_FAILED = -1601,  ///< Async metadata notifier enqueue failed
                                   ///< (queue full/stopped).
};

int32_t toInt(ErrorCode errorCode) noexcept;
ErrorCode fromInt(int32_t errorCode) noexcept;

const std::string& toString(ErrorCode errorCode) noexcept;

inline std::ostream& operator<<(std::ostream& os,
                                const ErrorCode& errorCode) noexcept {
    return os << toString(errorCode);
}

/**
 * @brief Represents a contiguous memory region
 */
struct Slice {
    void* ptr{nullptr};
    size_t size{0};
};

// Shared storage metadata; field and reflection order are part of the wire
// contract.
struct StorageObjectMetadata {
    int64_t bucket_id;
    int64_t offset;
    int64_t key_size;
    int64_t data_size;
    std::string transport_endpoint;
    YLT_REFL(StorageObjectMetadata, bucket_id, offset, key_size, data_size,
             transport_endpoint);
};

const static uint64_t kMinSliceSize = facebook::cachelib::Slab::kMinAllocSize;
const static uint64_t kMaxSliceSize =
    facebook::cachelib::Slab::kSize - 16;  // should be lower than limit

enum class BufferAllocatorType {
    CACHELIB = 0,  // CachelibBufferAllocator
    OFFSET = 1,    // OffsetBufferAllocator
};

/**
 * @brief Stream operator for BufferAllocatorType
 */
inline std::ostream& operator<<(std::ostream& os,
                                const BufferAllocatorType& type) noexcept {
    static const std::unordered_map<BufferAllocatorType, std::string_view>
        type_strings{{BufferAllocatorType::CACHELIB, "CACHELIB"},
                     {BufferAllocatorType::OFFSET, "OFFSET"}};

    os << (type_strings.count(type) ? type_strings.at(type) : "UNKNOWN");
    return os;
}

enum class DeploymentMode {
    UNKNOWN = -1,
    CENTRALIZATION = 0,
    P2P,
};

inline std::ostream& operator<<(std::ostream& os,
                                const DeploymentMode& mode) noexcept {
    switch (mode) {
        case DeploymentMode::CENTRALIZATION:
            os << "CENTRALIZATION";
            break;
        case DeploymentMode::P2P:
            os << "P2P";
            break;
        default:
            os << "UNKNOWN";
            break;
    }
    return os;
}

static constexpr int64_t DEFAULT_DUMMY_CLIENT_LIVE_TTL_SEC = 30;  // in seconds

/**
 * @enum DummyClientStatus
 * @brief Heartbeat status reported by RealClient back to a DummyClient over the
 *        dummy ping RPC.
 */
enum class DummyClientStatus {
    HEALTH = 0,     // RealClient is initialized and serving.
    DISCONNECTION,  // RealClient service is unavailable.
};

/**
 * @brief Stream operator for DummyClientStatus
 */
inline std::ostream& operator<<(std::ostream& os,
                                const DummyClientStatus& status) noexcept {
    static const std::unordered_map<DummyClientStatus, std::string_view>
        status_strings{{DummyClientStatus::HEALTH, "HEALTH"},
                       {DummyClientStatus::DISCONNECTION, "DISCONNECTION"}};

    os << (status_strings.count(status) ? status_strings.at(status)
                                        : "UNKNOWN");
    return os;
}

/**
 * @brief Response structure for the DummyClient ping RPC (RealClient::ping).
 */
struct DummyHeartbeatResponse {
    DummyClientStatus status = DummyClientStatus::HEALTH;
    uint64_t mapped_shm_count = 0;
};
YLT_REFL(DummyHeartbeatResponse, status, mapped_shm_count);

// Error codes that mean "the object/replica already exists", i.e. an
// idempotent rewrite whose failure is surfaced as success end-to-end.
inline bool IsAlreadyExistsError(ErrorCode err) {
    return err == ErrorCode::REPLICA_NUM_EXCEEDED ||
           err == ErrorCode::REPLICA_ALREADY_EXISTS ||
           err == ErrorCode::OBJECT_ALREADY_EXISTS;
}

/**
 * @enum MemoryType
 * @brief Defines the physical storage medium type for a cache tier.
 */
enum class MemoryType { DRAM, NVME, ASCEND_NPU, UNKNOWN };

static inline std::string MemoryTypeToString(MemoryType type) {
    switch (type) {
        case MemoryType::DRAM:
            return "DRAM";
        case MemoryType::NVME:
            return "NVME";
        case MemoryType::ASCEND_NPU:
            return "ASCEND_NPU";
        default:
            return "UNKNOWN";
    }
}

/**
 * @struct ReplicaLocation
 * @brief Describes a single replica's key, tier and size.
 */
struct ReplicaLocation {
    std::string key;
    UUID tier_id;
    size_t size;
};

/**
 * @brief Election backend type for leader election in HA mode.
 */
enum class ElectionBackend { ETCD, REDIS };

static constexpr int64_t DEFAULT_CLIENT_CRASHED_TTL_SEC = 30;

enum class P2PClientServiceState {
    INITIALIZING = 0,
    ONLINE = 1,
    DEGRADED = 2,
    LOCAL_ONLY = 3,
    STOPPING = 4,
    STOPPED = 5,
};

inline const char* toString(P2PClientServiceState state) {
    switch (state) {
        case P2PClientServiceState::INITIALIZING:
            return "INITIALIZING";
        case P2PClientServiceState::ONLINE:
            return "ONLINE";
        case P2PClientServiceState::DEGRADED:
            return "DEGRADED";
        case P2PClientServiceState::LOCAL_ONLY:
            return "LOCAL_ONLY";
        case P2PClientServiceState::STOPPING:
            return "STOPPING";
        case P2PClientServiceState::STOPPED:
            return "STOPPED";
        default:
            return "UNKNOWN";
    }
}

/**
 * @brief Client health state owned by the P2P master.
 */
enum class P2PClientStatus {
    UNDEFINED = 0,
    HEALTH,
    DISCONNECTION,
    CRASHED,
};

inline std::ostream& operator<<(std::ostream& os,
                                P2PClientStatus status) noexcept {
    switch (status) {
        case P2PClientStatus::HEALTH:
            return os << "HEALTH";
        case P2PClientStatus::DISCONNECTION:
            return os << "DISCONNECTION";
        case P2PClientStatus::CRASHED:
            return os << "CRASHED";
        default:
            return os << "UNDEFINED";
    }
}

enum class P2PClientSelectionStrategy {
    ORDERED = 0,
    RANDOM = 1,
    CAPACITY_PRIORITY = 2,
};

inline std::ostream& operator<<(std::ostream& output,
                                P2PClientSelectionStrategy strategy) {
    switch (strategy) {
        case P2PClientSelectionStrategy::ORDERED:
            return output << "ORDERED";
        case P2PClientSelectionStrategy::RANDOM:
            return output << "RANDOM";
        case P2PClientSelectionStrategy::CAPACITY_PRIORITY:
            return output << "CAPACITY_PRIORITY";
    }
    return output << "UNKNOWN";
}

struct P2PWriteRouteConfig {
    static constexpr size_t RETURN_ALL_CANDIDATES = 0;

    size_t max_candidates = 2;
    P2PClientSelectionStrategy strategy =
        P2PClientSelectionStrategy::CAPACITY_PRIORITY;
    // Remote-write weight in [0, 1]. Controls local-vs-remote routing via
    // multiplicative scoring on the master side:
    //   score = free_ratio * (is_local ? (1 - remote_weight) : remote_weight)
    //   0   -> local only  (client writes locally);
    //   0.5 -> pure capacity order (local and remote weighted equally);
    //   1   -> remote only (master never returns the local client).
    double remote_weight = 0.5;

    // Local-write waterline in [0, 1]. When the client's local utilization
    // (1 - free/total over eligible tiers) is below this threshold, the client
    // writes locally without asking the master. 0 = disabled.
    double local_write_waterline = 0.5;

    // Capacity metric used when scoring a client:
    //   false = sum free/total over all tiers;
    //   true  = only account the highest-priority eligible tier's free/total
    bool top_tier_only = true;
    bool early_return = true;  // whether to return immediately once candidates
                               // meet conditions of config

    // filter the segment with tag
    std::vector<std::string> tag_filters;
    // filter the segments whose priority is lower than priority_limit
    int priority_limit = 0;

    bool IsValid() const {
        // waterline extremes:
        //   <= 0  -> local-write bypass disabled (forbid local write)
        //   >= 1  -> always bypass to local when free (forbid remote write)
        // remote_weight extremes:
        //   <= 0  -> master only returns local routes (forbid remote routing)
        //   >= 1  -> master only returns remote routes (forbid local routing)
        // Two combinations are contradictory (dead end):
        //   forbid local write  + forbid remote routing
        //   forbid remote write + forbid local routing (defensive)
        const bool no_local_write = local_write_waterline <= 0.0;
        const bool no_remote_write = local_write_waterline >= 1.0;
        const bool no_remote_route = remote_weight <= 0.0;
        const bool no_local_route = remote_weight >= 1.0;
        return !(no_local_write && no_remote_route) &&
               !(no_remote_write && no_local_route);
    }
};
YLT_REFL(P2PWriteRouteConfig, max_candidates, strategy, remote_weight,
         local_write_waterline, top_tier_only, early_return, tag_filters,
         priority_limit);

inline std::ostream& operator<<(std::ostream& os,
                                const P2PWriteRouteConfig& config) {
    os << "P2PWriteRouteConfig: { max_candidates: " << config.max_candidates
       << ", strategy: " << config.strategy
       << ", remote_weight: " << config.remote_weight
       << ", local_write_waterline: " << config.local_write_waterline
       << ", top_tier_only: " << config.top_tier_only
       << ", early_return: " << config.early_return
       << ", priority_limit: " << config.priority_limit << " }";
    return os;
}

// Who initiates the cross-node transfer for the data plane: REVERSE matches the
// historical target-initiated path and is the conventional default when unset
// optional or client-level config omits an explicit override.
enum class TransferDirectionMode : uint8_t {
    REVERSE = 0,
    FORWARD = 1,
};

// Logging only: prints REVERSE / FORWARD / UNKNOWN for invalid numeric values.
inline std::ostream& operator<<(std::ostream& os,
                                const TransferDirectionMode& mode) noexcept {
    switch (mode) {
        case TransferDirectionMode::REVERSE:
            os << "REVERSE";
            break;
        case TransferDirectionMode::FORWARD:
            os << "FORWARD";
            break;
        default:
            os << "UNKNOWN";
            break;
    }
    return os;
}

/**
 * @brief Describes a storage segment managed by a P2P client.
 */
struct P2PSegment {
    UUID id{0, 0};
    std::string name;
    size_t size{0};
    int priority{0};
    std::vector<std::string> tags;
    MemoryType memory_type{MemoryType::DRAM};
    size_t usage{0};
};
YLT_REFL(P2PSegment, id, name, size, priority, tags, memory_type, usage);

/**
 * @brief Stable identity of a P2P route inside the master.
 *
 * Segment IDs are client-local. The pair, rather than segment_id alone, is
 * therefore the only valid identity for indexing and cleanup.
 */
struct P2PRouteLocation {
    UUID client_id{0, 0};
    UUID segment_id{0, 0};

    bool operator==(const P2PRouteLocation&) const = default;
};
YLT_REFL(P2PRouteLocation, client_id, segment_id);

struct P2PRouteLocationHash {
    size_t operator()(const P2PRouteLocation& location) const noexcept {
        size_t seed = 0;
        boost::hash_combine(seed, boost::hash<UUID>{}(location.client_id));
        boost::hash_combine(seed, boost::hash<UUID>{}(location.segment_id));
        return seed;
    }
};

struct P2PRouteEntry {
    uint64_t object_size{0};
    std::vector<P2PRouteLocation> locations;
};
YLT_REFL(P2PRouteEntry, object_size, locations);

struct P2PPublishRouteOperation {
    std::string_view key;
    uint64_t object_size{0};
    UUID segment_id{0, 0};
};
YLT_REFL(P2PPublishRouteOperation, key, object_size, segment_id);

struct P2PWithdrawRouteOperation {
    std::string_view key;
    UUID segment_id{0, 0};
};
YLT_REFL(P2PWithdrawRouteOperation, key, segment_id);

// Registered endpoint information, without read/write eligibility filtering.
struct P2PClientInfo {
    UUID client_id{0, 0};
    std::string ip_address;
    uint16_t rpc_port{0};
};
YLT_REFL(P2PClientInfo, client_id, ip_address, rpc_port);

struct P2PRouteDescriptor {
    UUID client_id{0, 0};
    UUID segment_id{0, 0};
    std::string ip_address;
    uint16_t rpc_port{0};
    uint64_t object_size{0};
};
YLT_REFL(P2PRouteDescriptor, client_id, segment_id, ip_address, rpc_port,
         object_size);

struct P2PReadRouteConfig {
    static constexpr size_t RETURN_ALL_CANDIDATES = 0;

    size_t max_candidates{RETURN_ALL_CANDIDATES};
    std::vector<std::string> tag_filters;
    int priority_limit{0};
};
YLT_REFL(P2PReadRouteConfig, max_candidates, tag_filters, priority_limit);

inline bool IsValidClusterIdComponent(const std::string& cluster_id) {
    if (cluster_id.empty()) {
        return false;
    }
    if (cluster_id.size() > 128) {
        return false;
    }
    for (unsigned char c : cluster_id) {
        const bool ok = (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') ||
                        (c >= 'a' && c <= 'z') || c == '_' || c == '-' ||
                        c == '.' || c == '/';
        if (!ok) {
            return false;
        }
    }
    return true;
}

// Sequence ID comparison utilities for OpLog and HA components.
// These use signed difference to handle uint64_t wrap-around correctly:
//   IsSequenceNewer(0, UINT64_MAX) = true  (0 is newer after wrap)
//   IsSequenceNewer(UINT64_MAX, 0) = false (UINT64_MAX is older before wrap)
//
// Assumes gap < 2^63, which is always true for sequence IDs in practice.
inline bool IsSequenceNewer(uint64_t a, uint64_t b) {
    return static_cast<int64_t>(a - b) > 0;
}

inline bool IsSequenceOlder(uint64_t a, uint64_t b) {
    return static_cast<int64_t>(a - b) < 0;
}

inline bool IsSequenceEqual(uint64_t a, uint64_t b) { return a == b; }

inline bool IsSequenceNewerOrEqual(uint64_t a, uint64_t b) {
    return a == b || static_cast<int64_t>(a - b) > 0;
}

inline bool IsSequenceOlderOrEqual(uint64_t a, uint64_t b) {
    return a == b || static_cast<int64_t>(a - b) < 0;
}

}  // namespace mooncake

namespace std {
template <>
struct hash<mooncake::UUID> {
    std::size_t operator()(const mooncake::UUID& k) const {
        std::size_t h1 = hash<uint64_t>{}(k.first);
        std::size_t h2 = hash<uint64_t>{}(k.second);
        return h1 ^ (h2 << 1);
    }
};
}  // namespace std
