#pragma once

#include "cold_write.h"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>
#include <variant>
#include <boost/functional/hash.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_io/client_pool.hpp>
#ifdef YLT_ENABLE_IBV
#include <ylt/coro_io/ibverbs/ib_socket.hpp>
#endif

#include "client_metric.h"
#include "config/rpc_protocol_config.h"
#include "config/rpc_timeout_config.h"
#include "replica.h"
#include "segment/status.h"
#include "segment/usage.h"
#include "types.h"
#include "rpc_types.h"
#include "engram_coordinator.h"
#include "master_metric_manager.h"
#include "store_rpc_client_io_context.h"
#include "task_manager.h"

namespace mooncake {

static const std::string kDefaultMasterAddress = "localhost:50051";

namespace detail {

template <typename Variant, typename T>
struct variant_contains : std::false_type {};

template <typename... Ts, typename T>
struct variant_contains<std::variant<Ts...>, T>
    : std::bool_constant<(std::is_same_v<Ts, T> || ...)> {};

template <typename Variant, typename T>
inline constexpr bool variant_contains_v =
    variant_contains<std::decay_t<Variant>, T>::value;

template <typename SocketConfigVariant>
inline bool MaybeEnableRdmaSocketConfig(SocketConfigVariant& socket_config) {
#ifdef YLT_ENABLE_IBV
    if constexpr (variant_contains_v<SocketConfigVariant,
                                     coro_io::ib_socket_t::config_t>) {
        socket_config = coro_io::ib_socket_t::config_t{};
        return true;
    } else {
        (void)socket_config;
        return false;
    }
#else
    (void)socket_config;
    return false;
#endif
}

// Applies the RPC timeout overrides to any mooncake-store RPC client config.
// Shared by the client->master pool and the store->store offload pool so the
// two cannot drift. Absent overrides leave the caller's defaults in place.
// A negative request timeout disables the per-request timer.
template <typename ClientConfig>
inline void ApplyRpcTimeoutOverrides(ClientConfig& client_config,
                                     const RpcTimeoutConfig& config) {
    if (config.request_timeout.has_value()) {
        client_config.request_timeout_duration = *config.request_timeout;
    }
    if (config.connect_timeout.has_value()) {
        client_config.connect_timeout_duration = *config.connect_timeout;
    }
}

inline constexpr uint32_t kDefaultTcpMasterRpcMaxConnections = 512;
inline constexpr int32_t kDefaultTcpMasterRpcReuseLimit =
    std::numeric_limits<int32_t>::max();

inline RpcClientPool::PoolConfig MakeMasterRpcClientPoolConfig(
    bool ha_enabled = false) {
    RpcClientPool::PoolConfig config;
    if (ha_enabled) {
        // HA monitor and heartbeat loops own the retry schedule. Keep each
        // attempt bounded so a deleted pod IP that silently drops SYNs cannot
        // block failover on YLT's default 4 x 30-second retry budget.
        config.connect_retry_count = 0;
        config.reconnect_wait_time = std::chrono::milliseconds{0};
        config.client_config.connect_timeout_duration = std::chrono::seconds{1};
    }

    const bool rdma_enabled =
        RpcProtocolConfig::FromEnvironment().use_rdma &&
        MaybeEnableRdmaSocketConfig(config.client_config.socket_config);
    if (!rdma_enabled) {
        // YLT's TCP client_pool defaults to max_connection=100 and auto
        // tcp_reuse_limit=160. Above 160 concurrent RPCs, pipelining interacts
        // with client_queue's 30s idle-timeout reselect() flip to collapse
        // traffic onto a small subset of sockets (and triggers an unsigned
        // underflow in clear_old() when stranded sockets expire). Keep TCP
        // connections 1:1 per in-flight RPC while leaving RDMA on YLT's
        // QP-friendly defaults.
        config.max_connection = kDefaultTcpMasterRpcMaxConnections;
        config.reuse_limit = kDefaultTcpMasterRpcReuseLimit;
    }

    ApplyRpcTimeoutOverrides(config.client_config,
                             RpcTimeoutConfig::FromEnvironment());
    return config;
}

}  // namespace detail

/**
 * @brief Client for interacting with the mooncake master service
 */
class MasterClient {
   public:
    MasterClient(const UUID& client_id, MasterClientMetric* metrics = nullptr,
                 std::string tenant_id = "default")
        : client_accessor_(GetStoreRpcClientIoContextPool(),
                           detail::MakeMasterRpcClientPoolConfig()),
          ha_control_client_accessor_(
              GetStoreRpcClientIoContextPool(),
              detail::MakeMasterRpcClientPoolConfig(/*ha_enabled=*/true)),
          ha_probe_client_accessor_(
              GetStoreRpcClientIoContextPool(),
              detail::MakeMasterRpcClientPoolConfig(/*ha_enabled=*/true)),
          client_id_(client_id),
          tenant_id_(std::move(tenant_id)),
          metrics_(metrics) {}
    // Drains in-flight RPCs before the pool member is released (#3909).
    ~MasterClient();

    void EnableHaConnectionPolicy();
    tl::expected<void, ErrorCode> PublishGatherEndpoint(
        const std::string& owner, const std::string& endpoint,
        bool remove = false);
    tl::expected<std::string, ErrorCode> ResolveGatherEndpoint(
        const std::string& owner);

    const std::string& tenant_id() const { return tenant_id_.value(); }

    MasterClient(const MasterClient&) = delete;
    MasterClient& operator=(const MasterClient&) = delete;

    tl::expected<EngramControlResponse, ErrorCode> EngramControl(
        const EngramControlRequest& request);

    /**
     * @brief Connects to the master service
     * @param master_addr Master service address (IP:Port)
     * @return ErrorCode indicating success/failure
     */
    [[nodiscard]] ErrorCode Connect(
        const std::string& master_addr = kDefaultMasterAddress);

    /**
     * @brief Checks if an object exists
     * @param object_key Key to query
     * @return tl::expected<bool, ErrorCode> indicating exist or not
     */
    [[nodiscard]] tl::expected<bool, ErrorCode> ExistKey(
        const std::string& object_key);

    /**
     * @brief Point-in-time existence check that grants no read lease
     * @param object_key Key to query
     * @return tl::expected<bool, ErrorCode> indicating exist or not at the
     * time of the call; the object may still be evicted afterwards
     */
    [[nodiscard]] tl::expected<bool, ErrorCode> ProbeKey(
        const std::string& object_key);

    /**
     * @brief Checks if multiple objects exist
     * @param object_keys Vector of keys to query
     * @return Vector containing existence status for each key
     */
    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& object_keys);

    /**
     * @brief Probe multiple objects, optionally leasing the last complete
     * candidate. LastHitOnly leases the last all-true candidate in the results.
     * @param object_keys Vector of keys to query
     * @return Per-key existence results in input order
     */
    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> BatchProbeKey(
        const std::vector<std::string>& object_keys,
        const GrantLeasePolicy& policy = {});

    /**
     * @brief Calculate Store-observed cache reuse metrics
     * @param object_keys None
     * @return Map containing metrics. Legacy hit-rate keys describe cumulative
     * Store-side hits normalized by current cached object counts, not
     * end-to-end request/token hit ratios.
     */
    [[nodiscard]] tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
    CalcCacheStats();

    /**
     * @brief Batch query IP addresses for multiple client IDs.
     * @param client_ids Vector of client UUIDs to query.
     * @return An expected object containing a map from client_id to their IP
     * address lists on success, or an ErrorCode on failure.
     */
    [[nodiscard]] tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    /**
     * @brief Batch clear KV cache for specified object keys on a specific
     * segment for a given client.
     * @param object_keys Vector of object key strings to clear.
     * @param client_id The UUID of the client that owns the object keys.
     * @param segment_name The name of the segment (storage device) to clear
     * from.
     * @return An expected object containing a vector of successfully cleared
     * object keys on success, or an ErrorCode on failure.
     */
    [[nodiscard]] tl::expected<std::vector<std::string>, ErrorCode>
    BatchReplicaClear(const std::vector<std::string>& object_keys,
                      const UUID& client_id, const std::string& segment_name);

    /**
     * @brief Gets object metadata without transferring data
     * @param object_key Key to query
     * @param object_info Output parameter for object metadata
     * @return ErrorCode indicating success/failure
     */
    [[nodiscard]] tl::expected<GetReplicaListResponse, ErrorCode>
    GetReplicaList(const std::string& object_key);
    [[nodiscard]] tl::expected<GetReplicaListResponse, ErrorCode>
    GetReplicaList(const std::string& object_key, const std::string& tenant_id);

    /**
     * @brief Retrieves replica lists for object keys that match a regex
     * pattern.
     * @param str The regular expression string to match against object keys.
     * @return An expected object containing a map from object keys to their
     * replica descriptors on success, or an ErrorCode on failure.
     */
    [[nodiscard]] tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>
    GetReplicaListByRegex(const std::string& str);

    /**
     * @brief Gets object metadata without transferring data
     * @param object_keys Keys to query
     * @param object_infos Output parameter for object metadata
     * @return ErrorCode indicating success/failure
     */
    [[nodiscard]] std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(const std::vector<std::string>& object_keys);
    [[nodiscard]] std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(const std::vector<std::string>& object_keys,
                        const std::string& tenant_id);

    /**
     * @brief Read-only variants of GetReplicaList / BatchGetReplicaList.
     *
     * Backed by the admin read-only RPCs: the master grants no lease, does
     * not trigger promotion-on-hit, and does not update valid_get metrics.
     * Note the response still carries the master's default lease_ttl_ms
     * value; callers that need lease semantics must force it to 0 (see
     * Client::QueryReadOnly).
     *
     * Intended for best-effort background paths (e.g. SSD prefetch metadata
     * classification) that must not perturb hot-path state.
     */
    [[nodiscard]] tl::expected<GetReplicaListResponse, ErrorCode>
    GetReplicaListReadOnly(const std::string& object_key);
    [[nodiscard]] tl::expected<GetReplicaListResponse, ErrorCode>
    GetReplicaListReadOnly(const std::string& object_key,
                           const std::string& tenant_id);
    [[nodiscard]] std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListReadOnly(const std::vector<std::string>& object_keys);
    [[nodiscard]] std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListReadOnly(const std::vector<std::string>& object_keys,
                                const std::string& tenant_id);

    [[nodiscard]] std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>
    BatchPiecePutStart(const std::vector<PiecePutStartItem>& items,
                       const ReplicateConfig& config);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    BatchPiecePutFinish(const std::vector<PiecePutFinishRequest>& items);

    /**
     * @brief Starts a put operation
     * @param key Object key
     * @param slice_lengths Vector of slice lengths
     * @param value_length Total value length
     * @param config Replication configuration
     * @return tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
     * indicating success/failure
     */
    [[nodiscard]] tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
    PutStart(const std::string& key, const std::vector<size_t>& slice_lengths,
             const ReplicateConfig& config);

    /**
     * @brief Starts a batch of put operations for N objects
     * @param keys Vector of object key
     * @param value_lengths Vector of total value lengths
     * @param slice_lengths Vector of vectors of slice lengths
     * @param config Replication configuration
     * @return ErrorCode indicating success/failure
     */
    [[nodiscard]] std::vector<
        tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchPutStart(const std::vector<std::string>& keys,
                  const std::vector<std::vector<uint64_t>>& slice_lengths,
                  const ReplicateConfig& config);

    tl::expected<std::string, ErrorCode> ValidateColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> FinishColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> ReattachColdWrite(
        const UUID& owner, const ColdWriteRequest& request);

    /**
     * @brief Ends a put operation
     * @param object_meta Object key and optional checksum
     * @param replica_type Type of replica (memory or disk)
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> PutEnd(
        const ObjectMeta& object_meta, ReplicaType replica_type);

    /**
     * @brief Ends a put operation for a batch of objects
     * @param keys Vector of object keys
     * @return ErrorCode indicating success/failure
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const std::vector<ObjectMeta>& object_metas,
        ReplicaType replica_type = ReplicaType::ALL);

    /**
     * @brief Revokes a put operation
     * @param key Object key
     * @param replica_type Type of replica (memory or disk)
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> PutRevoke(
        const std::string& key, ReplicaType replica_type,
        uint64_t shared_allocation_id = 0);

    /**
     * @brief Revokes a put operation for a batch of objects
     * @param keys Vector of object keys
     * @return ErrorCode indicating success/failure
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const std::vector<std::string>& keys,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::vector<uint64_t>& shared_allocation_ids = {});

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    BatchFinishLocalDiskPut(const std::vector<LocalDiskObjectRef>& objects,
                            bool commit = true);

    /**
     * @brief Starts an upsert operation (insert or update)
     * @param key Object key
     * @param slice_lengths Vector of slice lengths
     * @param config Replication configuration
     * @return Replica descriptors on success, ErrorCode on failure
     */
    [[nodiscard]] tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
    UpsertStart(const std::string& key,
                const std::vector<size_t>& slice_lengths,
                const ReplicateConfig& config);

    [[nodiscard]] std::vector<
        tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchUpsertStart(const std::vector<std::string>& keys,
                     const std::vector<std::vector<uint64_t>>& slice_lengths,
                     const ReplicateConfig& config);

    [[nodiscard]] tl::expected<void, ErrorCode> UpsertEnd(
        const ObjectMeta& object_meta, ReplicaType replica_type);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchUpsertEnd(
        const std::vector<ObjectMeta>& object_metas);

    [[nodiscard]] tl::expected<void, ErrorCode> UpsertRevoke(
        const std::string& key, ReplicaType replica_type);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchUpsertRevoke(
        const std::vector<std::string>& keys);

    /**
     * @brief Removes an object and all its replicas
     * @param key Key to remove
     * @param force If true, skip lease and replication task checks
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> Remove(const std::string& key,
                                                       bool force = false);

    // Literal prefix union; empty prefixes are invalid.
    [[nodiscard]] tl::expected<long, ErrorCode> RemoveByPrefixes(
        const std::vector<std::string>& prefixes, bool force = false);

    /**
     * @brief Removes objects from the master whose keys match a regex pattern.
     * @param str The regular expression string to match against object keys.
     * @param force If true, skip lease and replication task checks
     * @return An expected object containing the number of removed objects on
     * success, or an ErrorCode on failure.
     */
    [[nodiscard]] tl::expected<long, ErrorCode> RemoveByRegex(
        const std::string& str, bool force = false);

    /**
     * @brief Removes all objects and all its replicas
     * @param force If true, skip lease and replication task checks
     * @return tl::expected<long, ErrorCode> number of removed objects or error
     */
    [[nodiscard]] tl::expected<long, ErrorCode> RemoveAll(bool force = false);

    /**
     * @brief Set the soft-pin TTL of existing objects without transferring
     * data.
     * @param keys Object keys in this client's tenant.
     * @param ttl_ms TTL from now; zero clears the soft pin. Must not exceed the
     * master's max_kv_soft_pin_ttl. Soft pins remain runtime-only hints.
     * @return One status per key in input order; the batch is not atomic.
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchUpdateSoftPin(
        const std::vector<std::string>& keys, uint64_t ttl_ms);

    /**
     * @brief Batch remove objects and all their replicas
     * @param keys List of keys to remove
     * @param force If true, skip lease and replication task checks
     * @return Vector of expected results for each key
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force = false);

    /**
     * @brief Registers a segment to master for allocation
     * @param segment Segment to register
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> MountSegment(
        const Segment& segment);

    [[nodiscard]] tl::expected<void, ErrorCode> MountSSDSegment(
        const Segment& segment);

    /**
     * @brief Registers a NoF ssd segment to master for allocation
     * @param segment Segment to register
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> MountNoFSegment(
        const NoFSegment& segment);

    /**
     * @brief Re-mount segments, invoked when the client is the first time to
     * connect to the master or the client Ping TTL is expired and need
     * to remount. This function is idempotent. Client should retry if the
     * return code is not ErrorCode::OK.
     * @param segments Segments to remount
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> ReMountSegment(
        const std::vector<Segment>& segments);

    /**
     * @brief Re-mount NoF ssd segments, invoked when the client is the first
     * time to connect to the master or the client Ping TTL is expired and need
     * to remount. This function is idempotent. Client should retry if the
     * return code is not ErrorCode::OK.
     * @param segments Segments to remount
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> ReMountNoFSegment(
        const std::vector<NoFSegment>& segments);

    /**
     * @brief Unregisters a memory segment from master
     * @param segment_id ID of the segment to unmount
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> UnmountSegment(
        const UUID& segment_id);

    [[nodiscard]] tl::expected<void, ErrorCode> GracefulUnmountSegment(
        const UUID& segment_id, uint64_t grace_period_ms);

    /**
     * @brief Unregisters a NoF ssd segment from master
     * @param segment_id ID of the segment to unmount
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> UnmountNoFSegment(
        const UUID& segment_id);

    /**
     * @brief Gets all mounted NoF ssd segments from master
     * @return tl::expected<std::vector<MountedNoFSegmentSnapshot>, ErrorCode>
     * containing all mounted segments
     */
    [[nodiscard]] tl::expected<std::vector<NoFSegment>, ErrorCode>
    GetAllNoFSegments();

    /**
     * @brief Gets all mounted NoF segments that match a segment name together
     * with their owner client ids.
     * @param segment_name Mounted NoF segment name
     * @return Matching segment owner info list
     */
    [[nodiscard]] tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
    GetNoFSegmentsByName(const std::string& segment_name);

    /**
     * @brief Gets the cluster ID for the current client to use as subdirectory
     * name
     * @return GetClusterIdResponse containing the cluster ID
     */
    [[nodiscard]] tl::expected<std::string, ErrorCode> GetFsdir();

    [[nodiscard]] tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    [[nodiscard]] tl::expected<GetStorageConfigResponse, ErrorCode>
    GetStorageConfig();

    /**
     * @brief Pings master to check its availability
     * @return tl::expected<PingResponse, ErrorCode>
     * containing view version and client status
     */
    [[nodiscard]] tl::expected<PingResponse, ErrorCode> Ping();

    /**
     * @brief Mounts a local disk segment into the master.
     * @param enable_offloading If true, enables offloading (write-to-file).
     */
    [[nodiscard]] tl::expected<void, ErrorCode> MountLocalDiskSegment(
        const UUID& client_id, bool enable_offloading,
        const std::string& write_endpoint = "");

    /**
     * @brief Deregisters this client's local disk segment from the master,
     * dropping the LOCAL_DISK replicas it owns. Idempotent.
     */
    [[nodiscard]] tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
        const UUID& client_id);

    /**
     * @brief Heartbeat call to collect object-level statistics and retrieve the
     * set of non-persisted objects.
     * @param enable_offloading Indicates whether persistence is enabled for
     * this segment.
     */
    [[nodiscard]] tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading);

    /**
     * @brief Poll whether master has requested a full SSD clear.
     * @return true if client should clear all SSD files
     */
    [[nodiscard]] tl::expected<bool, ErrorCode> PollRemoveAll();

    WeightRpcResult<WeightRevisionMetadata> BeginWeightImport(
        const BeginWeightImportRequest& request);
    WeightRpcResult<WeightRevisionMetadata> CommitWeightImport(
        const CommitWeightImportRequest& request);
    WeightRpcResult<WeightRevisionMetadata> AbortWeightImport(
        const AbortWeightImportRequest& request);
    WeightRpcResult<WeightRevisionView> GetWeightRevision(
        const GetWeightRevisionRequest& request);
    WeightRpcResult<ListWeightRevisionsResponse> ListWeightRevisions(
        const ListWeightRevisionsRequest& request);
    WeightRpcResult<WeightRevisionMetadata> UpdateWeightPolicy(
        const UpdateWeightPolicyRequest& request);
    WeightRpcResult<WeightRevisionMetadata> BeginWeightUpsert(
        const BeginWeightUpsertRequest& request);
    WeightRpcResult<WeightLineageMetadata> CommitWeightUpsert(
        const CommitWeightUpsertRequest& request);
    WeightRpcResult<WeightLineageMetadata> AbortWeightUpsert(
        const AbortWeightUpsertRequest& request);
    WeightRpcResult<WeightLineageMetadata> GetWeightLineage(
        const GetWeightLineageRequest& request);
    WeightRpcResult<WeightRevisionLease> AcquireWeightRevisionLease(
        const AcquireWeightRevisionLeaseRequest& request);
    WeightRpcResult<WeightRevisionLease> RenewWeightRevisionLease(
        const RenewWeightRevisionLeaseRequest& request);
    WeightRpcResult<void> ReleaseWeightRevisionLease(
        const ReleaseWeightRevisionLeaseRequest& request);
    WeightRpcResult<WeightResidencyOperation> StartWeightResidencyOperation(
        const StartWeightResidencyOperationRequest& request);
    WeightRpcResult<WeightResidencyOperation> QueryWeightOperation(
        const QueryWeightOperationRequest& request);
    WeightRpcResult<WeightRevisionMetadata> DeleteWeightRevision(
        const DeleteWeightRevisionRequest& request);

    [[nodiscard]] tl::expected<void, ErrorCode> ReportSsdCapacity(
        const UUID& client_id, int64_t ssd_total_capacity_bytes);

    /**
     * @brief Tells the master this client cannot reach the given NoF targets,
     * so they are skipped by its subsequent NoF allocations.
     * @param client_id The reporting client
     * @param te_endpoints Transfer engine endpoints of the failed targets
     */
    [[nodiscard]] tl::expected<void, ErrorCode> ReportNoFTargetUnreachable(
        const UUID& client_id, const std::vector<std::string>& te_endpoints);

    /**
     * @brief Adds multiple new objects to a specified client in batch.
     * @param keys         A list of object keys (names) that were successfully
     * offloaded.
     * @param metadatas    The corresponding metadata for each offloaded object,
     * including size, storage location, etc.
     */
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::vector<StorageObjectMetadata>& metadatas);
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas);

    /**
     * @brief Heartbeat-driven pull of pending L2->L1 promotion work for a
     * client. Returns tenant-scoped tasks the caller should read from local
     * SSD and stage as MEMORY replicas via PromotionAllocStart +
     * NotifyPromotionSuccess.
     */
    [[nodiscard]] tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
    PromotionObjectHeartbeat(const UUID& client_id);

    /**
     * @brief Registers a prefetch (SSD->DRAM promotion) task on the master.
     *
     * Creates a promotion_tasks entry consumed by PromotionAllocStart, but
     * deliberately bypasses the promotion-on-hit admission gate and the
     * holder's heartbeat mailbox, keeping the dedicated prefetch path
     * separate from promotion-on-hit. The caller must be the holder of the
     * key's LOCAL_DISK replica (the master checks holder_id == client_id).
     * Best-effort: PROMOTION_ALREADY_EXISTS means a MEMORY replica or an
     * in-flight promotion already exists and the caller should skip quietly.
     * The client's own tenant is used.
     */
    [[nodiscard]] tl::expected<void, ErrorCode> RegisterPrefetchTask(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    /**
     * @brief Stage a PROCESSING MEMORY replica for an existing key during
     * promotion. Returns the new replica's descriptor that the caller writes
     * via Transfer Engine.
     */
    [[nodiscard]] tl::expected<PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const UUID& client_id, const std::string& key,
                        uint64_t size,
                        const std::vector<std::string>& preferred_segments);
    [[nodiscard]] tl::expected<PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const UUID& client_id, const std::string& key,
                        const std::string& tenant_id, uint64_t size,
                        const std::vector<std::string>& preferred_segments);

    /**
     * @brief Release master-side promotion task state after a client-side
     * failure that prevents the holder from calling NotifyPromotionSuccess.
     * Idempotent; returns OK if the task was already swept by the reaper.
     */
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const UUID& client_id, const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    /**
     * @brief Commit a staged MEMORY replica to COMPLETE; called after the
     * client has written the bytes via Transfer Engine.
     */
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const UUID& client_id, const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    /**
     * @brief Start a copy operation
     * @param key Object key
     * @param src_segment Source segment name
     * @param tgt_segments Target segment names
     * @return tl::expected<CopyStartResponse, ErrorCode> indicating
     * success/failure
     */
    [[nodiscard]] tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const std::string& key, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments);
    [[nodiscard]] tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const std::string& key, const std::string& tenant_id,
        const std::string& src_segment,
        const std::vector<std::string>& tgt_segments);
    [[nodiscard]] tl::expected<CopyStartResponse, ErrorCode>
    DynamicReplicaCopyStart(const std::string& key,
                            const std::string& tenant_id,
                            const std::string& src_segment,
                            const std::vector<std::string>& tgt_segments,
                            const UUID& dynamic_replication_lease_id,
                            uint64_t dynamic_replication_version_epoch);

    /**
     * @brief End a copy operation
     * @param key Object key
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> CopyEnd(const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> CopyEnd(
        const std::string& key, const std::string& tenant_id);
    [[nodiscard]] tl::expected<void, ErrorCode> DynamicReplicaCopyEnd(
        const std::string& key, const std::string& tenant_id,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    /**
     * @brief Revoke a copy operation
     * @param key Object key
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> CopyRevoke(
        const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> CopyRevoke(
        const std::string& key, const std::string& tenant_id);
    [[nodiscard]] tl::expected<void, ErrorCode> DynamicReplicaCopyRevoke(
        const std::string& key, const std::string& tenant_id,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    /**
     * @brief Start a move operation
     * @param key Object key
     * @param src_segment Source segment name
     * @param tgt_segment Target segment name
     * @return tl::expected<MoveStartResponse, ErrorCode> indicating
     * success/failure
     */
    [[nodiscard]] tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const std::string& key, const std::string& src_segment,
        const std::string& tgt_segment);
    [[nodiscard]] tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const std::string& key, const std::string& tenant_id,
        const std::string& src_segment, const std::string& tgt_segment);

    /**
     * @brief End a move operation
     * @param key Object key
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> MoveEnd(const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> MoveEnd(
        const std::string& key, const std::string& tenant_id);

    /**
     * @brief Revoke a move operation
     * @param key Object key
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> MoveRevoke(
        const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> MoveRevoke(
        const std::string& key, const std::string& tenant_id);

    /**
     * @brief Create a task to copy an object's replica to target segments
     * @param key Object key
     * @param targets Target segments
     * @return tl::expected<UUID, ErrorCode> Copy task ID on success,
     * ErrorCode on failure
     */
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::vector<std::string>& targets);
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::string& tenant_id,
        const std::vector<std::string>& targets);

    /**
     * @brief Create a task to move an object's replica from source segment to
     * target segment
     * @param key Object key
     * @param source Source segment
     * @param target Target segment
     * @return tl::expected<UUID, ErrorCode> Move task ID on success,
     * ErrorCode on failure
     */
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateMoveTask(
        const std::string& key, const std::string& source,
        const std::string& target);
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateMoveTask(
        const std::string& key, const std::string& tenant_id,
        const std::string& source, const std::string& target);

    /**
     * @brief Query a task by task id
     * @param task_id Task ID to query
     * @return tl::expected<QueryTaskResponse, ErrorCode> Task basic info
     * on success, ErrorCode on failure
     */
    [[nodiscard]] tl::expected<QueryTaskResponse, ErrorCode> QueryTask(
        const UUID& task_id);

    [[nodiscard]] tl::expected<void, ErrorCode> CancelTask(const UUID& task_id);
    [[nodiscard]] tl::expected<bool, ErrorCode> IsTaskCancellationRequested(
        const UUID& task_id);

    /**
     * List task summaries in this client's tenant (request.tenant_id is
     * replaced). Keep filters fixed while following next_page_token.
     * Pages reflect current state, not a snapshot across calls; completed
     * tasks may disappear when task-history retention prunes them.
     */
    [[nodiscard]] tl::expected<ListTasksResponse, ErrorCode> ListTasks(
        TaskListRequest request = {});

    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request);
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateTimedDrainJob(
        const CreateDrainJobRequest& request, uint64_t timeout_ms);
    [[nodiscard]] tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(
        const UUID& job_id);
    [[nodiscard]] tl::expected<ListDrainJobsResponse, ErrorCode> ListDrainJobs(
        const DrainJobListRequest& request);
    [[nodiscard]] tl::expected<void, ErrorCode> CancelDrainJob(
        const UUID& job_id);

    /**
     * @brief Fetch tasks assigned to a client
     * @param batch_size Number of tasks to fetch
     * @return tl::expected<std::vector<TaskAssignment>, ErrorCode> list of
     * tasks on success, ErrorCode on failure
     */
    [[nodiscard]] tl::expected<std::vector<TaskAssignment>, ErrorCode>
    FetchTasks(size_t batch_size);

    /**
     * @brief Mark the task as complete
     * @param task_complete Task complete request
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> MarkTaskToComplete(
        const TaskCompleteRequest& task_complete);

    /**
     * @brief Report a definite shared NVMe KV miss to Master.
     * @param key Logical object key.
     * @param expected_allocation_id Allocation ID from the queried replica.
     * @return Success for invalidated, absent, or superseded shared replicas;
     *         otherwise an RPC or service error.
     * @note Only matching metadata is removed; physical data and peers remain.
     */
    tl::expected<void, ErrorCode> InvalidateSharedKv(
        const std::string& key, uint64_t expected_allocation_id);

    /**
     * @brief Notify master that a disk replica was evicted locally
     * @param key The evicted object key
     * @param replica_type DISK or LOCAL_DISK
     * @return tl::expected<void, ErrorCode> indicating success/failure
     */
    [[nodiscard]] tl::expected<void, ErrorCode> EvictDiskReplica(
        const std::string& key, ReplicaType replica_type);
    [[nodiscard]] tl::expected<void, ErrorCode> EvictDiskReplica(
        const std::string& key, const std::string& tenant_id,
        ReplicaType replica_type);

    /**
     * @brief Evict a disk replica only if the master still records the
     * replica the caller failed on. A master that predates this RPC answers
     * with an unknown-handler error, so the caller can tell the precondition
     * was never enforced.
     * @param key The object key whose disk replica was evicted
     * @param tenant_id The tenant scope of the object
     * @param replica_type DISK, LOCAL_DISK, or DFS. DFS is accepted only for
     * a KVCS object-storage replica through this conditional API.
     * @param expected_replica_id The replica id the caller failed on
     * @return true if evicted, false if the current record is a different
     * replica (left untouched)
     */
    [[nodiscard]] tl::expected<bool, ErrorCode> EvictDiskReplicaIfCurrent(
        const std::string& key, const std::string& tenant_id,
        ReplicaType replica_type, ReplicaID expected_replica_id);

    /**
     * @brief Batch notify master that disk replicas were evicted locally.
     * @param keys The evicted object keys
     * @param replica_type DISK or LOCAL_DISK
     * @return Per-key results (RPC_FAIL on transport error, else per-key
     * status)
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    BatchEvictDiskReplica(const std::vector<std::string>& keys,
                          ReplicaType replica_type);
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    BatchEvictDiskReplica(const std::vector<std::string>& keys,
                          const std::string& tenant_id,
                          ReplicaType replica_type);

    // Each exclusive end delimits one physical bucket, even across tenants.
    // One result per bucket. Never fall back to per-key deletion on RPC error.
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    BatchEvictLocalDiskBuckets(const std::vector<std::string>& scoped_keys,
                               const std::vector<uint32_t>& bucket_ends);

   private:
    /**
     * @brief Generic RPC invocation helper for single-result operations
     * @tparam ServiceMethod Pointer to MasterRpcContract or sibling service
     * member function
     * @tparam ReturnType The expected return type of the RPC call
     * @tparam Args Parameter types for the RPC call
     * @param args Arguments to pass to the RPC call
     * @return The result of the RPC call
     */
    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc(
        Args&&... args);

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_with_pool(
        RpcClientPool& client_accessor, Args&&... args);

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode>
    invoke_rpc_with_client_pool(
        const std::shared_ptr<RpcClientPool::ClientPool>& client_pool,
        Args&&... args);

    /**
     * @brief Generic RPC invocation helper for batch operations
     * @tparam ServiceMethod Pointer to MasterRpcContract or sibling service
     * member function
     * @tparam ResultType The expected return type of the RPC call
     * @tparam Args Parameter types for the RPC call
     * @param input_size Size of input batch for error handling
     * @param args Arguments to pass to the RPC call
     * @return Vector of results from the batch RPC call
     */
    template <auto ServiceMethod, typename ResultType, typename... Args>
    [[nodiscard]] std::vector<tl::expected<ResultType, ErrorCode>>
    invoke_batch_rpc(size_t input_size, Args&&... args);

    RpcClientPool client_accessor_;
    RpcClientPool ha_control_client_accessor_;
    RpcClientPool ha_probe_client_accessor_;
    RpcDrainGuard rpc_drain_;

    // The client identification.
    const UUID client_id_;

    // Tenant identity for this client instance.
    const TenantId tenant_id_;

    // Metrics for tracking RPC operations
    MasterClientMetric* metrics_;
    // Mutex to insure the Connect function is atomic.
    mutable Mutex connect_mutex_;
    // The address which is passed to the coro_rpc_client
    std::string client_addr_param_ GUARDED_BY(connect_mutex_);
    std::atomic<bool> ha_connection_policy_enabled_{false};
};

}  // namespace mooncake
