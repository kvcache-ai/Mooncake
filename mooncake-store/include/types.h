#pragma once

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <limits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tenant_id.h"

#include "Slab.h"
#include "ylt/struct_json/json_reader.h"
#include "ylt/struct_json/json_writer.h"
#include "ylt/struct_pack.hpp"

namespace mooncake {

enum class ProbeLeaseMode : uint8_t { None = 0, LastHitOnly = 1 };

// Candidates are consecutive groups of candidate_size keys in caller order.
// None preserves the lease-free existence probe and ignores candidate_size.
struct GrantLeasePolicy {
    ProbeLeaseMode lease_mode{ProbeLeaseMode::None};
    uint64_t candidate_size{1};
};

// Constants
static constexpr uint64_t WRONG_VERSION = 0;
static constexpr uint64_t DEFAULT_VALUE = UINT64_MAX;
static constexpr uint64_t ERRNO_BASE = DEFAULT_VALUE - 1000;

// Sequence ID comparison utilities for wrap-around safety.
// These functions use signed difference to correctly handle uint64_t overflow
// (from UINT64_MAX wrapping to 0). Assumes sequence IDs won't differ by more
// than 2^63, which is reasonable for practical systems.
//
// Example: If sequence_id wraps from UINT64_MAX to 0, then:
//   IsSequenceNewer(0, UINT64_MAX) = true  (0 is newer after wrap)
//   IsSequenceNewer(UINT64_MAX, 0) = false (UINT64_MAX is older before wrap)
//
// Note: We use 'inline' here to allow multiple definition but keep external
// linkage.
inline bool IsSequenceNewer(uint64_t a, uint64_t b) {
    // Cast to int64_t to get signed difference, then check if positive.
    // This correctly handles wrap-around: if a wrapped from UINT64_MAX to 0,
    // then (int64_t)(a - b) will be positive (assuming gap < 2^63).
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

// Cluster ID validation utilities.
//
// cluster_id is used to construct etcd key prefixes (e.g.
// "/oplog/<cluster_id>/..."). To avoid key-prefix injection / accidental
// cross-cluster overlap, we restrict the allowed characters to a conservative
// safe set. We validate the "component" form (without trailing slash). Trailing
// slashes should be normalized away before validation.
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
                        c == '.';
        if (!ok) {
            return false;
        }
    }
    return true;
}
static constexpr uint64_t DEFAULT_DEFAULT_KV_LEASE_TTL =
    10000;  // in milliseconds
static constexpr uint64_t DEFAULT_KV_SOFT_PIN_TTL_MS =
    30 * 60 * 1000;  // 30 minutes
static constexpr uint64_t DEFAULT_MAX_KV_SOFT_PIN_TTL_MS =
    7 * 24 * 60 * 60 * 1000;  // 7 days
static constexpr bool DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS = true;
static constexpr double DEFAULT_EVICTION_RATIO = 0.05;
static constexpr double DEFAULT_EVICTION_HIGH_WATERMARK_RATIO = 0.90;
// Per-tenant eviction watermark, as a fraction of a tenant's own effective
// quota. Mirrors the pool-wide default above so that a tenant gets the same
// evict-to-make-room contract the pool has; 0.0 disables the pass and restores
// the pre-existing behaviour, where only the pool-wide watermark can trigger
// background eviction. Inert unless enable_multi_tenants is set.
static constexpr double DEFAULT_TENANT_EVICTION_HIGH_WATERMARK_RATIO = 0.90;
// Threads that walk the eviction index in one memory eviction pass. 0 picks
// one per 16M filed keys each pass, clamped to [1, 64]; an explicit count in
// that range overrides the automatic choice.
static constexpr uint32_t DEFAULT_EVICTION_WORKER_THREADS = 0;
static constexpr uint32_t MAX_EVICTION_WORKER_THREADS = 64;
// Eviction ranks an object that reports its token position in a prefix as
// if it were this many ms older per token, so deeper prefix pages go first.
static constexpr double DEFAULT_EVICTION_AGE_MS_PER_PREFIX_TOKEN = 16.0;
static constexpr double DEFAULT_NOF_EVICTION_RATIO = 0.05;
static constexpr double DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO = 0.90;
static constexpr int64_t DEFAULT_MASTER_VIEW_LEASE_TTL_SEC = 5;  // in seconds
static constexpr int64_t DEFAULT_CLIENT_LIVE_TTL_SEC = 10;       // in seconds
static constexpr int64_t DEFAULT_CLIENT_SUSPICION_TTL_SEC = 20;  // in seconds
static constexpr int64_t DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC = 10;
static constexpr uint32_t DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS = 1000;
static constexpr uint32_t DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD = 3;
static constexpr uint64_t DEFAULT_SNAPSHOT_INTERVAL_SEC =
    60 * 10;  // in seconds
static constexpr uint64_t DEFAULT_SNAPSHOT_CHILD_TIMEOUT_SEC =
    60 * 5;  // in seconds
static constexpr uint32_t DEFAULT_SNAPSHOT_RETENTION_COUNT =
    2;  // Keep 2 recent snapshots by default
static const std::string DEFAULT_SNAPSHOT_BACKUP_DIR = "";
constexpr const char* DEFAULT_CLUSTER_ID = "mooncake_cluster";
static const std::string DEFAULT_CXL_PATH = "/dev/dax0.0";
static const size_t DEFAULT_CXL_BASE = 0x100000000ULL;
static const size_t DEFAULT_CXL_SIZE = 8ULL * 1024 * 1024 * 1024;
constexpr const char* DEFAULT_ROOT_FS_DIR = "";
// default do not limit DFS usage, and use
// int64_t to make it compaitable to file metrics monitor
static const int64_t DEFAULT_GLOBAL_FILE_SEGMENT_SIZE =
    std::numeric_limits<int64_t>::max();
constexpr const char* PUT_NO_SPACE_HELPER_STR =  // A helpful string
    " due to insufficient space. Consider lowering "
    "eviction_high_watermark_ratio or mounting more segments.";
static constexpr uint64_t DEFAULT_PUT_START_DISCARD_TIMEOUT = 30;  // 30 seconds
// How long RestoreFromStandbySnapshot waits for conflict-repair records to
// become durable. 0 waits on the writer's durability future with no cap.
static constexpr uint64_t DEFAULT_RESTORE_REPAIR_DURABLE_TIMEOUT_MS = 10000;
static constexpr uint64_t DEFAULT_PUT_START_RELEASE_TIMEOUT =
    600;  // 10 minutes

// Task manager constants
static constexpr uint32_t DEFAULT_MAX_TOTAL_FINISHED_TASKS = 10000;
static constexpr uint32_t DEFAULT_MAX_TOTAL_PENDING_TASKS = 10000;
static constexpr uint32_t DEFAULT_MAX_TOTAL_PROCESSING_TASKS = 10000;
static constexpr uint64_t DEFAULT_PENDING_TASK_TIMEOUT_SEC =
    300;  // 0 to be no timeout
static constexpr uint64_t DEFAULT_PROCESSING_TASK_TIMEOUT_SEC =
    300;  // 0 to be no timeout
static constexpr uint32_t DEFAULT_MAX_RETRY_ATTEMPTS = 10;

/**
 * @brief Data type classification for objects stored in Mooncake Store.
 *
 * This allows the store to track what kind of data each object holds,
 * enabling future type-aware policies (eviction priority, replication
 * strategies, etc.). Defaults to UNKNOWN for backward compatibility.
 */
enum class ObjectDataType : uint8_t {
    UNKNOWN = 0,
    KVCACHE = 1,
    TENSOR = 2,
    WEIGHT = 3,
    SAMPLE = 4,
    ACTIVATION = 5,
    GRADIENT = 6,
    OPTIMIZER_STATE = 7,
    METADATA = 8,
    GENERAL = 9,
    // 10-255 reserved for future types
};

static_assert(static_cast<uint8_t>(ObjectDataType::UNKNOWN) == 0);
static_assert(static_cast<uint8_t>(ObjectDataType::KVCACHE) == 1);
static_assert(static_cast<uint8_t>(ObjectDataType::TENSOR) == 2);
static_assert(static_cast<uint8_t>(ObjectDataType::WEIGHT) == 3);
static_assert(static_cast<uint8_t>(ObjectDataType::SAMPLE) == 4);
static_assert(static_cast<uint8_t>(ObjectDataType::ACTIVATION) == 5);
static_assert(static_cast<uint8_t>(ObjectDataType::GRADIENT) == 6);
static_assert(static_cast<uint8_t>(ObjectDataType::OPTIMIZER_STATE) == 7);
static_assert(static_cast<uint8_t>(ObjectDataType::METADATA) == 8);
static_assert(static_cast<uint8_t>(ObjectDataType::GENERAL) == 9);

inline std::ostream& operator<<(std::ostream& os,
                                const ObjectDataType& type) noexcept {
    static const std::unordered_map<ObjectDataType, std::string_view>
        type_strings{{ObjectDataType::UNKNOWN, "UNKNOWN"},
                     {ObjectDataType::KVCACHE, "KVCACHE"},
                     {ObjectDataType::TENSOR, "TENSOR"},
                     {ObjectDataType::WEIGHT, "WEIGHT"},
                     {ObjectDataType::SAMPLE, "SAMPLE"},
                     {ObjectDataType::ACTIVATION, "ACTIVATION"},
                     {ObjectDataType::GRADIENT, "GRADIENT"},
                     {ObjectDataType::OPTIMIZER_STATE, "OPTIMIZER_STATE"},
                     {ObjectDataType::METADATA, "METADATA"},
                     {ObjectDataType::GENERAL, "GENERAL"}};

    auto it = type_strings.find(type);
    os << (it != type_strings.end() ? it->second : "UNKNOWN");
    return os;
}

// Forward declarations
class BufferAllocatorBase;
class CachelibBufferAllocator;
class OffsetBufferAllocator;
class AllocatedBuffer;
class Replica;

// Type aliases for improved readability and type safety
using ObjectKey = std::string;
using Version = uint64_t;
using SegmentId = int64_t;
using TaskID = int64_t;
using ReplicaID = uint64_t;

enum class ReplicaStatus {
    UNDEFINED = 0,  // Uninitialized
    INITIALIZED,    // Space allocated, waiting for write
    PROCESSING,     // Write in progress
    COMPLETE,       // Write complete, replica is available
    REMOVED,        // Replica has been removed
    FAILED,         // Failed state (can be used for reassignment)
};

inline std::ostream& operator<<(std::ostream& os,
                                const ReplicaStatus& status) noexcept {
    switch (status) {
        case ReplicaStatus::UNDEFINED:
            return os << "UNDEFINED";
        case ReplicaStatus::INITIALIZED:
            return os << "INITIALIZED";
        case ReplicaStatus::PROCESSING:
            return os << "PROCESSING";
        case ReplicaStatus::COMPLETE:
            return os << "COMPLETE";
        case ReplicaStatus::REMOVED:
            return os << "REMOVED";
        case ReplicaStatus::FAILED:
            return os << "FAILED";
    }
    return os << "UNKNOWN";
}
using BufHandleList = std::vector<std::shared_ptr<AllocatedBuffer>>;
// using ReplicaList = std::vector<ReplicaInfo>;
using ReplicaList = std::unordered_map<uint32_t, Replica>;
using BufferResources =
    std::map<SegmentId, std::vector<std::shared_ptr<BufferAllocatorBase>>>;
// Keep store-facing IDs independent from the generated Go C ABI header.
// EtcdHelper performs the conversion to GoInt64 at the wrapper boundary.
using EtcdRevisionId = int64_t;
using ViewVersionId = EtcdRevisionId;
using EtcdLeaseId = int64_t;

using UUID = std::pair<uint64_t, uint64_t>;

using SerializedByte = uint8_t;  // Used as basic unit of serialized data
static_assert(sizeof(SerializedByte) == 1,
              "SerializedByte must be exactly 1 byte in size");

// Configuration dictionary type for setup_internal
using ConfigDict = std::unordered_map<std::string, std::string>;

// Store client configuration keys
constexpr const char* CONFIG_KEY_LOCAL_HOSTNAME = "local_hostname";
constexpr const char* CONFIG_KEY_METADATA_SERVER = "metadata_server";
constexpr const char* CONFIG_KEY_GLOBAL_SEGMENT_SIZE = "global_segment_size";
constexpr const char* CONFIG_KEY_LOCAL_BUFFER_SIZE = "local_buffer_size";
constexpr const char* CONFIG_KEY_PROTOCOL = "protocol";
constexpr const char* CONFIG_KEY_RDMA_DEVICES = "rdma_devices";
constexpr const char* CONFIG_KEY_MASTER_SERVER_ADDR = "master_server_addr";
constexpr const char* CONFIG_KEY_IPC_SOCKET_PATH = "ipc_socket_path";
constexpr const char* CONFIG_KEY_ENABLE_EGM_STORE_POOL =
    "enable_egm_store_pool";
constexpr const char* CONFIG_KEY_EGM_NUMA_NODES = "egm_numa_nodes";
constexpr const char* CONFIG_KEY_TENANT_ID = "tenant_id";
constexpr const char* CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER =
    "enable_client_http_server";
constexpr const char* CONFIG_KEY_CLIENT_HTTP_PORT = "client_http_port";
// Master switch for best-effort SSD prefetch (SSD->DRAM promotion triggered
// by exist probes). Off by default; when off, the exist/get paths behave
// exactly as before.
constexpr const char* CONFIG_KEY_ENABLE_SSD_PREFETCH = "enable_ssd_prefetch";
// Backoff window (seconds) for best-effort SSD prefetch after DRAM is
// saturated: while active, prefetch is skipped so eviction/offload can
// reclaim memory instead of competing with promotion. 0 disables the backoff.
constexpr const char* CONFIG_KEY_SSD_PREFETCH_COOLDOWN_SEC =
    "ssd_prefetch_cooldown_sec";
// De-duplication / rate-limit TTL (seconds): the same key is prefetched at
// most once per this period, suppressing duplicate triggers from concurrent
// probes. 0 disables dedup.
constexpr const char* CONFIG_KEY_SSD_PREFETCH_DEDUP_TTL_SEC =
    "ssd_prefetch_dedup_ttl_sec";
constexpr const char* CONFIG_KEY_ENABLE_EMBEDDED_MASTER =
    "enable_embedded_master";

// Store client configuration defaults
static constexpr size_t DEFAULT_GLOBAL_SEGMENT_SIZE = 1024 * 1024 * 16;  // 16MB
static constexpr size_t DEFAULT_LOCAL_BUFFER_SIZE = 1024 * 1024 * 16;    // 16MB
constexpr const char* DEFAULT_PROTOCOL = "tcp";
constexpr const char* DEFAULT_MASTER_SERVER_ADDR = "127.0.0.1:50051";
static constexpr int DEFAULT_CLIENT_HTTP_PORT = 9300;
static constexpr size_t DEFAULT_SSD_PREFETCH_COOLDOWN_SEC = 5;
static constexpr size_t DEFAULT_SSD_PREFETCH_DEDUP_TTL_SEC = 30;

struct OffloadTaskItem {
    std::string tenant_id;
    std::string key;
    int64_t size;
    // Async offload-on-evict: the master's id for this one copy; absent for
    // write-through and legacy offload-on-evict copies, for rescans, and
    // from older masters. A store reports the copy with it, so the master
    // registers only the copy it is still waiting for. A compatible field,
    // so peers on either side of the change still talk.
    struct_pack::compatible<uint64_t, 1> token;
    bool managed_weight{false};

    bool operator==(const OffloadTaskItem& other) const {
        return tenant_id == other.tenant_id && key == other.key &&
               size == other.size;
    }
};
YLT_REFL(OffloadTaskItem, tenant_id, key, size, token, managed_weight);

struct PromotionTaskItem {
    std::string tenant_id;
    std::string key;
    int64_t size;

    bool operator==(const PromotionTaskItem& other) const {
        return tenant_id == other.tenant_id && key == other.key &&
               size == other.size;
    }
};
YLT_REFL(PromotionTaskItem, tenant_id, key, size);

// Store client configuration validation limits
static constexpr size_t MIN_SEGMENT_SIZE = 1024;                          // 1KB
static constexpr size_t MAX_SEGMENT_SIZE = 1024ULL * 1024 * 1024 * 1024;  // 1TB

inline std::ostream& operator<<(std::ostream& os, const UUID& uuid) noexcept {
    os << uuid.first << "-" << uuid.second;
    return os;
}

/**
 * @brief Convert UUID to string representation
 * @param uuid The UUID to convert
 * @return String representation of the UUID in format "first-second"
 */
std::string UuidToString(const UUID& uuid);

/**
 * @brief Convert string representation back to UUID
 * @param str String representation of UUID in format "first-second"
 * @param uuid Output parameter for the parsed UUID
 * @return true if parsing succeeded, false otherwise
 */
bool StringToUuid(const std::string& str, UUID& uuid);

UUID generate_uuid();

/**
 * @brief Error codes for various operations in the system
 */
enum class ErrorCode : int32_t {
    OK = 0,               ///< Operation successful.
    INTERNAL_ERROR = -1,  ///< Internal error occurred.

    // Buffer allocation errors (Range: -20 to -99)
    BUFFER_OVERFLOW = -10,  ///< Insufficient buffer space.

    // Memory registration errors
    NOF_REGISTRATION_STUCK =
        -11,  ///< NoF DMA registration failed after partially changing backend
              ///< state; cleanup could not be confirmed. The range stays
              ///< quarantined (never munmap without a successful unregister).
    NOT_REGISTERED = -12,  ///< The address is not registered with the transfer
                           ///< engine.

    // Segment selection errors (Range: -100 to -199)
    SHARD_INDEX_OUT_OF_RANGE = -100,  ///< Shard index is out of bounds.
    SEGMENT_NOT_FOUND = -101,         ///< No available segments found.
    SEGMENT_ALREADY_EXISTS = -102,    ///< Segment already exists.
    CLIENT_NOT_FOUND = -103,          ///< Client not found.

    // Handle selection errors (Range: -200 to -299)
    NO_AVAILABLE_HANDLE =
        -200,  ///< Memory allocation failed due to insufficient space.

    // Version errors (Range: -300 to -399)
    INVALID_VERSION = -300,  ///< Invalid version.

    // Key errors (Range: -400 to -499)
    INVALID_KEY = -400,  ///< Invalid key.

    // Engine errors (Range: -500 to -599)
    WRITE_FAIL = -500,  ///< Write operation failed.

    // Parameter errors (Range: -600 to -699)
    INVALID_PARAMS = -600,  ///< Invalid parameters.
    ILLEGAL_CLIENT = -601,  ///< Illegal client to do the operation.

    // Engine operation errors (Range: -700 to -799)
    INVALID_WRITE = -700,    ///< Invalid write operation.
    INVALID_READ = -701,     ///< Invalid read operation.
    INVALID_REPLICA = -702,  ///< Invalid replica operation.

    // Object errors (Range: -703 to -712)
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
    REPLICA_NOT_IN_LOCAL_MEMORY =
        -713,  ///< Replica does not reside in current node memory.
    OBJECT_REPLICA_BUSY = -714,  ///< Object replicas have non-zero refcnt.
    PROMOTION_ALREADY_EXISTS =
        -715,  ///< A MEMORY replica or an in-flight promotion already exists
               ///< for the key; not an error for best-effort prefetch.

    // Transfer errors (Range: -800 to -899)
    TRANSFER_FAIL = -800,  ///< Transfer operation failed.
    /// Store checksum verification failed.
    CHECKSUM_MISMATCH = -801,

    // RPC errors (Range: -900 to -999)
    RPC_FAIL = -900,     ///< RPC operation failed.
    RPC_TIMEOUT = -901,  ///< RPC call timed out (client-side deadline hit).
    RPC_NOT_SUPPORTED = -902,  ///< RPC method is not registered on the peer
                               ///< (e.g. older server).
    RPC_INCOMPATIBLE =
        -903,  ///< RPC argument or result layout is incompatible with the peer
               ///< (e.g. client/server schema mismatch).

    // High availability errors (Range: -1000 to -1099)
    ETCD_OPERATION_ERROR = -1000,   ///< etcd operation failed.
    ETCD_KEY_NOT_EXIST = -1001,     ///< key not found in etcd.
    ETCD_TRANSACTION_FAIL = -1002,  ///< etcd transaction failed.
    ETCD_CTX_CANCELLED = -1003,     ///< etcd context cancelled.
    OPLOG_ENTRY_NOT_FOUND =
        -1004,  ///< OpLog entry not found (backend-agnostic).
    K8S_LEASE_OPERATION_ERROR = -1005,  ///< K8s Lease operation failed.
    K8S_LEASE_NOT_FOUND = -1006,        ///< K8s Lease not found.
    INCOMPLETE_OPLOG_CATCH_UP =
        -1007,  ///< Promotion catch-up could not prove all durable OpLog
                ///< entries were applied, or unresolved skipped/missing
                ///< gaps remain after final catch-up + second gap resolution.
    UNAVAILABLE_IN_CURRENT_STATUS =
        -1010,  ///< Request cannot be done in current status.
    UNAVAILABLE_IN_CURRENT_MODE =
        -1011,              ///< Request cannot be done in current mode.
    NOT_SUPPORTED = -1012,  ///< Operation is not supported in current mode.
    STALE_EPOCH = -1013,    ///< Leader epoch was fenced by a newer leader.
    SCHEMA_INCOMPATIBLE =
        -1014,  ///< Persisted metadata schema version is incompatible.
    CORRUPTED_DATA = -1015,  ///< Persisted record envelope or payload invalid.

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
    NO_AVAILABLE_DISK = -1204,  ///< No configured disk can hold the bucket.
    UNABLE_OFFLOAD = -1300,     ///< The offload functionality is not enabled
    UNABLE_OFFLOADING = -1301,  ///< Unable offloading.

    SERIALIZE_UNSUPPORTED = -1500,  ///< Serialization unsupported.
    SERIALIZE_FAIL = -1501,         ///< Serialization failed.
    DESERIALIZE_FAIL = -1502,       ///< Deserialization failed.
    PERSISTENT_FAIL = -1503,        ///< Persistent failed.
    // Task and job errors (Range: -1400 to -1499)
    TASK_NOT_FOUND = -1400,  ///< Task not found.
    TASK_PENDING_LIMIT_EXCEEDED =
        -1401,              ///< Total pending tasks exceed the limit.
    JOB_NOT_FOUND = -1402,  ///< Job not found.
    TASK_CANCELED = -1403,  ///< Task canceled before committing.

    // DFS errors (Range: -1600 to -1699)
    DFS_NETWORK_TIMEOUT = -1600,      ///< DFS network timeout.
    DFS_SERVICE_UNAVAILABLE = -1601,  ///< DFS service unavailable.
    DFS_QUOTA_EXCEEDED = -1602,       ///< DFS quota exceeded.
    DFS_PERMISSION_DENIED = -1603,    ///< DFS permission denied.
    DFS_STALE_HANDLE = -1604,         ///< DFS file handle expired.
    DFS_PARTIAL_WRITE = -1605,        ///< DFS partial write success.
    TENANT_QUOTA_EXCEEDED = -1700,    ///< Tenant memory quota exceeded.
    TENANT_NOT_REGISTERED = -1701,    ///< Tenant has no quota policy.
    TENANT_NOT_EMPTY = -1702,         ///< Tenant still owns objects or quota.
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

/**
 * @brief Scatter-gather buffer composed of one or more contiguous memory
 * slices. Encapsulates slice validation, total byte length calculation, and
 * zero-based relative offset planning.
 */
struct SliceBuffer {
    std::vector<Slice> slices;

    SliceBuffer() = default;
    explicit SliceBuffer(std::vector<Slice> s) : slices(std::move(s)) {}
    SliceBuffer(std::initializer_list<Slice> s) : slices(s) {}

    [[nodiscard]] bool empty() const noexcept { return slices.empty(); }
    [[nodiscard]] size_t size() const noexcept { return slices.size(); }

    // Total byte length across slices (unvalidated, for display / metrics).
    [[nodiscard]] uint64_t TotalBytes() const noexcept {
        uint64_t total = 0;
        for (const auto& s : slices) {
            total += static_cast<uint64_t>(s.size);
        }
        return total;
    }

    // Validates that the buffer is non-empty, every slice has a non-null
    // pointer and non-zero size, and total length fits in int64_t.
    [[nodiscard]] std::optional<uint64_t> ValidatedTotalBytes() const noexcept {
        if (slices.empty()) {
            return std::nullopt;
        }
        uint64_t length = 0;
        for (const auto& s : slices) {
            if (!s.ptr || s.size == 0 ||
                s.size > std::numeric_limits<int64_t>::max() - length) {
                return std::nullopt;
            }
            length += s.size;
        }
        return length;
    }

    // Builds zero-based relative byte offsets matching `slices`.
    [[nodiscard]] std::vector<uint64_t> ZeroBasedOffsets() const {
        std::vector<uint64_t> offsets;
        offsets.reserve(slices.size());
        uint64_t offset = 0;
        for (const auto& s : slices) {
            offsets.push_back(offset);
            offset += s.size;
        }
        return offsets;
    }
};

const static uint64_t kMinSliceSize = facebook::cachelib::Slab::kMinAllocSize;
const static uint64_t kMaxSliceSize =
    facebook::cachelib::Slab::kSize - 16;  // should be lower than limit

// The entire allocation range belongs to this NUMA node. hca_names contains
// only RDMA devices local to that node, as discovered on the storage host.
struct SegmentLocality {
    int32_t numa_node{-1};
    std::vector<std::string> hca_names;

    bool operator==(const SegmentLocality&) const = default;
};
YLT_REFL(SegmentLocality, numa_node, hca_names);

// Match HCA names on the receiver; unknown locality precedes a known mismatch.
inline int HcaAffinityTier(const SegmentLocality* locality,
                           std::span<const std::string> hcas) {
    if (hcas.empty()) return 0;
    if (!locality || locality->numa_node < 0 || locality->hca_names.empty())
        return 1;
    return std::all_of(hcas.begin(), hcas.end(),
                       [&](const auto& hca) {
                           return std::find(locality->hca_names.begin(),
                                            locality->hca_names.end(),
                                            hca) != locality->hca_names.end();
                       })
               ? 0
               : 2;
}

inline int HcaAffinityTier(const std::optional<SegmentLocality>& locality,
                           std::span<const std::string> hcas) {
    return HcaAffinityTier(locality ? &*locality : nullptr, hcas);
}

inline int HcaAffinityTier(const SegmentLocality* locality,
                           std::initializer_list<std::string> hcas) {
    return HcaAffinityTier(
        locality, std::span<const std::string>(hcas.begin(), hcas.size()));
}

inline int HcaAffinityTier(const std::optional<SegmentLocality>& locality,
                           std::initializer_list<std::string> hcas) {
    return HcaAffinityTier(locality ? &*locality : nullptr, hcas);
}
// Placement identity is never a routable TE address. The fabric domain is
// explicitly provisioned by the operator, not inferred from rack membership.
struct PhysicalPlacement {
    std::string fabric_domain;
    std::string rack;
    std::string tray;
    int physical_gpu{-1};
    int numa_node{-1};

    bool Valid() const {
        return !fabric_domain.empty() && !rack.empty() && !tray.empty() &&
               physical_gpu >= 0 && numa_node >= -1;
    }
    bool operator==(const PhysicalPlacement&) const = default;

    // Compatibility with the fork's <rack>.<host>[:port]#g<physical_gpu>.
    // A domain must still be supplied separately by the caller.
    static std::optional<PhysicalPlacement> FromSelfId(std::string_view id) {
        const auto dot = id.find('.');
        const auto gpu = id.rfind("#g");
        if (dot == std::string_view::npos || dot == 0 ||
            gpu == std::string_view::npos || gpu <= dot + 1)
            return std::nullopt;
        PhysicalPlacement result;
        result.rack = id.substr(0, dot);
        result.tray = id.substr(dot + 1, gpu - dot - 1);
        const auto colon = result.tray.find(':');
        if (colon != std::string::npos) result.tray.resize(colon);
        const auto number = id.substr(gpu + 2);
        auto [end, ec] = std::from_chars(
            number.data(), number.data() + number.size(), result.physical_gpu);
        if (ec != std::errc{} || end != number.data() + number.size() ||
            result.physical_gpu < 0 || result.tray.empty())
            return std::nullopt;
        return result;
    }
};
YLT_REFL(PhysicalPlacement, fabric_domain, rack, tray, physical_gpu, numa_node);

/**
 * @brief Represents a contiguous memory region
 */
struct Segment {
    UUID id{0, 0};
    std::string name{};  // Logical segment name used for preferred allocation
    uintptr_t base{0};
    size_t size{0};
    // TE p2p endpoint (ip:port) for transport-only addressing
    std::string te_endpoint{};
    std::string protocol;
    std::string host_id{};
    struct_pack::compatible<SegmentLocality, 1> locality;
    struct_pack::compatible<PhysicalPlacement, 2> physical_placement;
    Segment() = default;
    bool operator==(const Segment& other) const {
        return id == other.id && name == other.name && base == other.base &&
               size == other.size && te_endpoint == other.te_endpoint &&
               protocol == other.protocol && host_id == other.host_id &&
               bool(locality) == bool(other.locality) &&
               (!locality || *locality == *other.locality) &&
               bool(physical_placement) == bool(other.physical_placement) &&
               (!physical_placement ||
                *physical_placement == *other.physical_placement);
    }
};
YLT_REFL(Segment, id, name, base, size, te_endpoint, protocol, host_id,
         locality, physical_placement);

/**
 * @brief Allocation strategy type for segment allocation
 */
enum class AllocationStrategyType {
    RANDOM = 0,            // Pure random allocation
    FREE_RATIO_FIRST,      // Free-ratio-first allocation
    CXL,                   // CXL-specific allocation
    SSD_FREE_RATIO_FIRST,  // SSD free-ratio-first allocation
    LOCAL_FIRST            // Prefer local host before ordered remote fallback
};

/**
 * @brief Represents a contiguous NoF ssd region
 */
struct NoFSegment {
    UUID id{0, 0};
    std::string name{};  // Logical segment name used for preferred allocation
    uintptr_t base{0};
    size_t size{0};
    // TE p2p endpoint (ip:port) for transport-only addressing
    std::string te_endpoint{};
    NoFSegment() = default;
};
YLT_REFL(NoFSegment, id, name, base, size, te_endpoint);

/**
 * @brief Client status from the master's perspective
 */
enum class ClientStatus {
    UNDEFINED = 0,  // Uninitialized
    OK,             // Client is alive, no need to remount for now
    NEED_REMOUNT,   // Ping ttl expired, or the first time connect to master,
                    // so need to remount
};

/**
 * @brief Stream operator for ClientStatus
 */
inline std::ostream& operator<<(std::ostream& os,
                                const ClientStatus& status) noexcept {
    static const std::unordered_map<ClientStatus, std::string_view>
        status_strings{{ClientStatus::UNDEFINED, "UNDEFINED"},
                       {ClientStatus::OK, "OK"},
                       {ClientStatus::NEED_REMOUNT, "NEED_REMOUNT"}};

    os << (status_strings.count(status) ? status_strings.at(status)
                                        : "UNKNOWN");
    return os;
}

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

struct StorageObjectMetadata {
    int64_t bucket_id;
    int64_t offset;
    int64_t key_size;
    int64_t data_size;
    std::string transport_endpoint;
    YLT_REFL(StorageObjectMetadata, bucket_id, offset, key_size, data_size,
             transport_endpoint);
};

}  // namespace mooncake
