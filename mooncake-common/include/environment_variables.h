#pragma once

#include <cstdint>
#include <string>

#include "environment_variable.h"

namespace mooncake {

#define MC_DEFINE_ENV_VAR(Type, Name) \
    inline static constexpr EnvironmentVariable<Type> Name { #Name }

struct FileStorageEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_FILE_STORAGE_PATH);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES);
    // Opt-in HugeTLB backing of the staging buffer above (1/0, true/false,
    // yes/no, on/off). Kept as a string so an invalid value can be warned
    // about.
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE);
    MC_DEFINE_ENV_VAR(int64_t, MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_SCANMETA_ITERATOR_KEYS_LIMIT);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES);
    MC_DEFINE_ENV_VAR(uint32_t, MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS);
    MC_DEFINE_ENV_VAR(uint32_t, MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS);
    MC_DEFINE_ENV_VAR(uint32_t, MOONCAKE_OFFLOAD_RECLAIM_INTERVAL_SECONDS);
    MC_DEFINE_ENV_VAR(uint32_t, MOONCAKE_OFFLOAD_RECLAIM_CYCLE_SECONDS);
    MC_DEFINE_ENV_VAR(uint32_t,
                      MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS);
    MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS);

    // Keep legacy bool/ratio values as strings so their custom parsing and
    // silent invalid-value behavior remain unchanged.
    MC_DEFINE_ENV_VAR(std::string,
                      MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION);
    MC_DEFINE_ENV_VAR(std::string,
                      MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO);
    MC_DEFINE_ENV_VAR(std::string,
                      MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_USE_URING);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_WRITE_WORKERS);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_READ_IO_THREADS);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_USE_URING);
};

struct OffloadReadChunkEnvironmentVariables {
    // Keep the raw strings so an invalid value can be warned about.
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_READ_CHUNK_BYTES);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY);
};

struct FilePerKeyEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_FSDIR);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_OFFLOAD_ENABLE_EVICTION);
    MC_DEFINE_ENV_VAR(bool, ENABLE_EVICTION);
};

struct BucketBackendEnvironmentVariables {
    // 0/false: buffered; packed/true/1: packed direct writes;
    // aligned: aligned direct writes
    // (BucketBackendConfig::aligned_direct_write).
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_OFFLOAD_BUCKET_COPY_THREADS);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_BUCKET_MAX_TOTAL_SIZE);
    // Comma-separated per-disk quotas, positionally aligned with the disk
    // list in MOONCAKE_OFFLOAD_FILE_STORAGE_PATH. Kept as a string because it
    // is a list, not a scalar.
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_BUCKET_MAX_PHYSICAL_BYTES);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFLOAD_BUCKET_DISK_SCAN_CACHE_MS);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_BUCKET_EVICTION_POLICY);
};

struct ClientAutoPortEnvironmentVariables {
    MC_DEFINE_ENV_VAR(int, MC_STORE_CLIENT_SETUP_RETRIES);
    MC_DEFINE_ENV_VAR(int, MC_STORE_CLIENT_MIN_PORT);
    MC_DEFINE_ENV_VAR(int, MC_STORE_CLIENT_MAX_PORT);
};

struct EmbeddedMasterEnvironmentVariables {
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_ENABLE_EMBEDDED_MASTER);
};

struct ClientObjectChecksumEnvironmentVariables {
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_STORE_CHECKSUM);
};

struct CxlSegmentEnvironmentVariables {
    // Keep the raw string so an unset value remains distinguishable from a
    // present but invalid value, which the legacy path resolves to zero.
    MC_DEFINE_ENV_VAR(std::string, MC_CXL_DEV_SIZE);
};

struct ClientNumaEnvironmentVariables {
    // Keep the raw string to preserve the legacy strtol syntax and warning
    // behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_NUMA_SOCKET_ID);
};

struct RegisteredPinnedMemoryEnvironmentVariables {
    // Keep the raw string because the legacy parser rejects a leading '+',
    // unlike the shared typed integer parser.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_PIN_MEMORY_MAX_BYTES);
};

struct MmapArenaEnvironmentVariables {
    // Keep these values as strings to preserve the existing byte-size and
    // canonical-bool parsing, opt-in, fallback, and logging behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_MMAP_ARENA_POOL_SIZE);
    MC_DEFINE_ENV_VAR(std::string, MC_DISABLE_MMAP_ARENA);
};

struct HugepageEnvironmentVariables {
    // Keep these values as strings to preserve presence-based enablement and
    // the existing byte-size parser, fallback, and logging behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_USE_HUGEPAGE);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_HUGEPAGE_SIZE);
    // Opt-in THP backing of the RDMA client buffer (1/0, true/false, yes/no,
    // on/off). Kept as a string so an invalid value can be warned about.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_MADV_HUGEPAGE);
};

struct ShmSpdkRegistrationEnvironmentVariables {
    // The registration opt-in is enabled only by the exact string "1".
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_REGISTER_SPDK);
};

struct LocalHotCacheEnvironmentVariables {
    // Keep these values as strings to preserve their existing per-setting
    // parsing, fallback, and logging behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_LOCAL_HOT_CACHE_SIZE);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_LOCAL_HOT_BLOCK_SIZE);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_LOCAL_HOT_CACHE_USE_SHM);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_LOCAL_HOT_ADMISSION_THRESHOLD);
};

struct ClientMetricEnvironmentVariables {
    // Keep these values as strings because ClientMetricConfig preserves the
    // existing per-setting fallback and logging behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_CLIENT_METRIC);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_CLIENT_METRIC_INTERVAL);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_CLIENT_METRIC_BANDWIDTH);
};

struct DfsEnablementEnvironmentVariables {
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_ENABLE_DFS);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_DFS_ENABLED);
};

struct DistributedStorageEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DFS_ROOT_DIR);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DISTRIBUTED_ROOT_DIR);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DFS_FS_ADAPTER);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DISTRIBUTED_FS_TYPE);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_KVCS_EFC_CONFIG);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_DFS_ALLOCATOR);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_DISTRIBUTED_HEALTH_CHECK);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_DFS_SHARD_COUNT);
    MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_DFS_SHARD_CAPACITY);
    MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_DFS_BUCKET_CAPACITY);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_DFS_MAX_BUCKET_COUNT);
    MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_DFS_ALIGNMENT);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_DFS_SINGLE_TENANT);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_DFS_EVICTION_ENABLED);
    MC_DEFINE_ENV_VAR(double, MOONCAKE_DFS_EVICTION_HIGH_WATERMARK);
    MC_DEFINE_ENV_VAR(double, MOONCAKE_DFS_EVICTION_LOW_WATERMARK);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_DFS_DEFERRED_FREE_SECONDS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_DFS_EVICTION_CHECK_INTERVAL);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_DFS_READ_THREADS);
};

struct KvcsEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_KVCS_EFC_SOCKET);
    MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_KVCS_MAX_VALUE_SIZE);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_KVCS_MAX_KEY_SIZE);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_KVCS_MAX_KEYS_PER_BATCH);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_KVCS_GET_WORKERS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_KVCS_SET_WORKERS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_KVCS_SIMPLE_WORKERS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_KVCS_READ_WINDOW);
    MC_DEFINE_ENV_VAR(uint64_t, MOONCAKE_KVCS_OPERATION_TIMEOUT_MS);
};

struct OssAdapterEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OSS_ENDPOINT);
    MC_DEFINE_ENV_VAR(std::string, OSS_ENDPOINT);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OSS_BUCKET);
    MC_DEFINE_ENV_VAR(std::string, OSS_BUCKET);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OSS_REGION);
    MC_DEFINE_ENV_VAR(std::string, OSS_REGION);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OSS_ACCESS_KEY_ID);
    MC_DEFINE_ENV_VAR(std::string, OSS_ACCESS_KEY_ID);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OSS_ACCESS_KEY_SECRET);
    MC_DEFINE_ENV_VAR(std::string, OSS_ACCESS_KEY_SECRET);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OSS_SECURITY_TOKEN);
    MC_DEFINE_ENV_VAR(std::string, OSS_SESSION_TOKEN);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_OSS_PATH_STYLE);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_OSS_ANONYMOUS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_OSS_MAX_CONNECTIONS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_OSS_RECEIVE_BUFFER_SIZE);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_OSS_UPLOAD_BUFFER_SIZE);
};

struct S3AdapterEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_S3_ENDPOINT);
    MC_DEFINE_ENV_VAR(std::string, AWS_ENDPOINT_URL);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_S3_BUCKET);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_S3_REGION);
    MC_DEFINE_ENV_VAR(std::string, AWS_REGION);
    MC_DEFINE_ENV_VAR(std::string, AWS_DEFAULT_REGION);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_S3_ACCESS_KEY_ID);
    MC_DEFINE_ENV_VAR(std::string, AWS_ACCESS_KEY_ID);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_S3_SECRET_ACCESS_KEY);
    MC_DEFINE_ENV_VAR(std::string, AWS_SECRET_ACCESS_KEY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_S3_SESSION_TOKEN);
    MC_DEFINE_ENV_VAR(std::string, AWS_SESSION_TOKEN);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_S3_PATH_STYLE);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_S3_ANONYMOUS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_S3_MAX_CONNECTIONS);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_S3_RECEIVE_BUFFER_SIZE);
    MC_DEFINE_ENV_VAR(int, MOONCAKE_S3_UPLOAD_BUFFER_SIZE);
};

struct OffsetAllocatorBackendEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFSET_EVICTION_POLICY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFSET_HIGH_RATIO);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFSET_LOW_RATIO);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFSET_MAX_CAPACITY_NODES);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFSET_MAX_EVICT_PER_OFFLOAD);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_OFFSET_PERSIST_MODE);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_OFFSET_PERSIST_INTERVAL_SECONDS);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_OFFSET_RECORD_CRC);
};

struct ReplicaSelectionEnvironmentVariables {
    MC_DEFINE_ENV_VAR(bool, MC_STORE_HCA_AFFINITY);
    MC_DEFINE_ENV_VAR(bool, MC_STORE_HCA_NUMA_SEGMENTS);
    // Only the exact string "1" enables scoring, unlike canonical bool parsing.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_REPLICA_SCORING);
};

struct RpcTimeoutEnvironmentVariables {
    // Preserve atoll parsing: empty/nonnumeric values become zero, and numeric
    // prefixes are accepted, unlike the shared typed integer parser.
    MC_DEFINE_ENV_VAR(std::string, MC_RPC_TIMEOUT_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_RPC_CONNECT_TIMEOUT_MS);
};

struct RpcProtocolEnvironmentVariables {
    // Preserve the legacy exact, case-sensitive "rdma" token check.
    MC_DEFINE_ENV_VAR(std::string, MC_RPC_PROTOCOL);
};

struct LocalFileSnapshotEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_SNAPSHOT_LOCAL_PATH);
};

struct StoreClusterIdentityEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_CLUSTER_ID);
};

struct MasterMetadataEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MC_METADATA_CLUSTER_ID);
};

struct TransferSubmitterEnvironmentVariables {
    // Keep the raw string to preserve the legacy token set, whitespace,
    // invalid-value fallback, and warning behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_MEMCPY);
};

struct FilereadWorkerPoolEnvironmentVariables {
    // Preserve the raw value in invalid-value warnings.
    MC_DEFINE_ENV_VAR(std::string, MC_FILEREAD_WORKERS);
};

struct NoFWorkerPoolEnvironmentVariables {
    // Preserve the raw value in invalid-value warnings.
    MC_DEFINE_ENV_VAR(std::string, MC_NOF_WORKERS);
};

struct NoFRegisterEnvironmentVariables {
    // Keep the raw string to preserve case normalization and warning behavior.
    MC_DEFINE_ENV_VAR(std::string, MC_NOF_TRTYPE);
};

struct NoFDebugEnvironmentVariables {
    // Preserve the legacy case-insensitive true tokens and strtol syntax;
    // neither parser trims trailing whitespace.
    MC_DEFINE_ENV_VAR(std::string, MC_NOF_DEBUG);
    MC_DEFINE_ENV_VAR(std::string, MC_NOF_DEBUG_INTERVAL_MS);
};

struct SpdkControllerEnvironmentVariables {
    MC_DEFINE_ENV_VAR(uint32_t, MC_NVME_NUM_IO_QUEUES);
    MC_DEFINE_ENV_VAR(uint32_t, MC_NVME_IO_QUEUE_SIZE);
    MC_DEFINE_ENV_VAR(uint32_t, MC_NVME_IO_QUEUE_REQUESTS);
    MC_DEFINE_ENV_VAR(uint8_t, MC_NVME_TRANSPORT_ACK_TIMEOUT);
    MC_DEFINE_ENV_VAR(uint16_t, MC_NVME_ADMIN_QUEUE_SIZE);
    MC_DEFINE_ENV_VAR(uint64_t, MC_NVME_FABRICS_CONNECT_TIMEOUT_US);
    MC_DEFINE_ENV_VAR(bool, MC_NVME_HEADER_DIGEST);
    MC_DEFINE_ENV_VAR(bool, MC_NVME_DATA_DIGEST);
};

struct NvmeKvConnectorEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_DEVICE_PATH);
    // Keep numeric values as strings because the existing NVMe parser accepts
    // base prefixes, a leading plus, and leading whitespace.
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_NSID);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_QUEUE_DEPTH);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_RUNTIME_TRANSFER_LIMIT);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_TRANSPORT);
};

struct RedisConnectionEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_CLUSTER_ENABLED);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_CONNECT_TIMEOUT_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_COMMAND_TIMEOUT_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_TOPOLOGY_REFRESH_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_MAX_REDIRECTS);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_DURABILITY_PROFILE);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_REPLICATION_ACK_TIMEOUT_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_AOF_ACK_TIMEOUT_MS);
    // Keep the DB index as a string so an explicitly empty value remains
    // distinguishable from a nonempty malformed value.
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_DB_INDEX);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_USERNAME);
    MC_DEFINE_ENV_VAR(std::string, MC_REDIS_PASSWORD);
};

struct ClientAutoDiscoveryEnvironmentVariables {
    // Keep the raw strings to preserve std::stoi prefix acceptance and the
    // distinction between unset and explicitly empty filter values.
    MC_DEFINE_ENV_VAR(std::string, MC_MS_AUTO_DISC);
    MC_DEFINE_ENV_VAR(std::string, MC_MS_FILTERS);
};

struct ClientHostIdentityEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_HOST_ID);
};

struct NvmeKvIoConcurrencyEnvironmentVariables {
    // Keep these values as strings to preserve the existing NVMe unsigned
    // syntax, zero fallback, and silent invalid-value behavior.
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_MAX_IO_CONCURRENCY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_IO_CONCURRENCY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_BATCH_SUBMIT_CONCURRENCY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_ROOT_SUBMIT_CONCURRENCY);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_PREPARE_CONCURRENCY);
};

struct NvmeKvExecutorEnvironmentVariables {
    // Keep these values as strings because the executor parser accepts base
    // prefixes, a leading plus, and leading whitespace.
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_TRANSFER_ALIGNMENT_BYTES);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_VALUE_BLOCK_UNIT_BYTES);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_PROTOCOL_MAX_VALUE_SIZE);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_NVME_KV_READ_PLAN_BATCH_SIZE);
};

struct S3ClientEnvironmentVariables {
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_REGION);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_S3_ENDPOINT);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_BUCKET_NAME);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_ACCESS_KEY_ID);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_SECRET_ACCESS_KEY);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_AWS_USE_VIRTUAL_ADDRESSING);
    MC_DEFINE_ENV_VAR(bool, MOONCAKE_AWS_USE_HTTPS);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_REQUEST_CHECKSUM_CALCULATION);
    MC_DEFINE_ENV_VAR(std::string, MOONCAKE_AWS_RESPONSE_CHECKSUM_VALIDATION);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_AWS_CONNECT_TIMEOUT_MS);
    MC_DEFINE_ENV_VAR(int64_t, MOONCAKE_AWS_REQUEST_TIMEOUT_MS);
};

struct RpcClientIoEnvironmentVariables {
    MC_DEFINE_ENV_VAR(int, MC_RPC_CLIENT_IO_THREADS);
    MC_DEFINE_ENV_VAR(int, MC_STORE_RPC_CLIENT_IO_THREADS);
    MC_DEFINE_ENV_VAR(int, MC_TE_RPC_CLIENT_IO_THREADS);
};

struct GatherReadEnvironmentVariables {
    MC_DEFINE_ENV_VAR(bool, MC_STORE_READ_VIA_WRITE);
    MC_DEFINE_ENV_VAR(bool, MC_STORE_READ_VIA_WRITE_STRICT);
    MC_DEFINE_ENV_VAR(bool, MC_STORE_GATHER_READ);
    MC_DEFINE_ENV_VAR(bool, MC_STORE_RANGES_BATCH);
    MC_DEFINE_ENV_VAR(int64_t, MC_STORE_OWNER_PUSH_CHUNK);
    MC_DEFINE_ENV_VAR(int64_t, MC_STORE_OWNER_PUSH_DEPTH);
    MC_DEFINE_ENV_VAR(int64_t, MC_STORE_OWNER_PUSH_CLIENTS);
    MC_DEFINE_ENV_VAR(int64_t, MC_STORE_OWNER_PUSH_PREWARM_THREADS);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_OWNER_PUSH_PROTOCOL);
    // Keep the timeout values as strings so invalid or overflowing values can
    // be warned about before they reach steady_clock arithmetic.
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_OWNER_PUSH_FENCE_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_OWNER_PUSH_EXEC_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_OWNER_PUSH_QUEUE_MS);
    MC_DEFINE_ENV_VAR(std::string, MC_STORE_OWNER_PUSH_WAIT_MS);
};

struct OwnerPushBudgetEnvironmentVariables {
    MC_DEFINE_ENV_VAR(uint64_t, MC_STORE_OWNER_PUSH_READER_BUDGET_BYTES);
    MC_DEFINE_ENV_VAR(uint32_t, MC_STORE_OWNER_PUSH_READER_MAX_OWNERS);
    MC_DEFINE_ENV_VAR(uint32_t, MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_OPS);
    MC_DEFINE_ENV_VAR(uint32_t,
                      MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_PER_OWNER);
    MC_DEFINE_ENV_VAR(int64_t, MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS);
    MC_DEFINE_ENV_VAR(bool, MC_STORE_OWNER_PUSH_BUDGET_OBSERVE);
};

#undef MC_DEFINE_ENV_VAR

}  // namespace mooncake
