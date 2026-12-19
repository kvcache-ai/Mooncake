#pragma once

#include "cold_write.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <boost/functional/hash.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <list>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <ylt/util/expected.hpp>
#include <ylt/util/tl/expected.hpp>

#include "aborted_piece_write_fence.h"
#include "client_liveness.h"
#include "client_offboarding.h"
#include "client_session_registry.h"
#include "deadline_queue.h"
#include "timer_scheduler.h"
#include "count_min_sketch.h"
#include "dynamic_replication_controller.h"
#include "eviction/coordinator.h"
#include "lease.h"
#include "master_metric_manager.h"
#include "mutex.h"
#include "segment/pool.h"
#include "segment/pool_read_access.h"
#include "segment/pool_write_access.h"
#include "local_ssd/manager.h"
#include "local_ssd/mount_lock.h"
#include "local_ssd/task_dispatcher.h"
#include "tenant/quota_policy.h"
#include "types.h"
#include "weight_store_manager.h"
#include "master_config.h"
#include "object_metadata.h"
#include "object_runtime_state.h"
#include "metadata/namespace_table.h"
#include "metadata/object_route.h"
#include "metadata/object_state.h"
#include "promotion_candidate_tracker.h"
#include "rpc_types.h"
#include "replica.h"
#include "shared_nvme_kv_id_allocator.h"
#include "storage/dfs_manager.h"
#include "storage/kvcs_manager.h"
#include "ha/ha_types.h"
#include "ha/orphaned_segments.h"
#include "ha/snapshot/batch_oplog/promotion.h"
#include "task_manager.h"
#include "kv_event/kv_event_publisher.h"
#include "ha/oplog/ha_journal.h"
#include "ha/oplog/oplog_types.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "allocator.h"
#include "metadata_store.h"

namespace mooncake {

namespace eviction {
class EvictionCoordinator;
class Evictor;
}  // namespace eviction

// Forward declarations
class KvcsCapacityProvider;
class HttpMetadataServer;

namespace test {
class MasterServiceTestPeer;
class PrefetchTaskMasterTest;
}  // namespace test

/*
 * @brief MasterService is the main class for the master server.
 * Lock order: To avoid deadlocks, the following lock order should be followed:
 * 1. the session registry mutex
 * 2. the namespace policy's admission token (NamespacePolicy::AdmitWrite;
 *    the tenant quota policy's policy lock)
 * 3. master_state_mutex_
 * 4. local_ssd_mount_lock_ (per-client shared/exclusive mount lock)
 * 5. one key of a namespace (additional bucket keys by try-lock only)
 * 6. the tenant quota policy's recompute lock
 * 7. the quota table's shard locks or SegmentPool::pool_mutex_ (and leaf
 *    Tier 5 locks such as LocalSsdManager / LocalSsdTaskDispatcher)
 * 8. soft_pin_deadline_index_ mutex
 *
 * Strict tenant admission and policy mutation paths that need both the
 * quota policy lock and master_state_mutex_ must acquire the policy lock
 * first, then master_state_mutex_.
 * The recompute lock serializes the capacity snapshot and the corresponding
 * quota-table update. SegmentPool::pool_mutex_ is released before entering the
 * quota table, so these two locks are never nested.
 * Under SSD_FREE_RATIO_FIRST placement, SsdFreeRatioRanker::Score may read
 * LocalSsdManager while holding SegmentPool::pool_mutex_ (shared);
 * LocalSsdManager never acquires SegmentPool::pool_mutex_.
 * LocalSsdMountLock must always be acquired before KeySlot and
 * released before sweeping namespaces (ClearLocalDiskHandlesOwnedBy).
 */

class MasterService {
    friend class MasterStoreBackend;
    friend class test::MasterServiceTestPeer;
    friend class test::PrefetchTaskMasterTest;

   public:
    using NoFProbeFn =
        std::function<bool(const std::string&, uint32_t, std::string*)>;
    using DurableFinalizeCallback = HaJournal::DurableCallback;
    using BatchOpLogWriterFactory = HaJournal::WriterFactory;

    MasterService();
    MasterService(const MasterServiceConfig& config);
    ~MasterService();

    [[nodiscard]] KVCacheEvictControl EvictControlForKind(
        KVCacheKind kind) const {
        return kv_cache_kind_policy_.ControlFor(kind);
    }

    [[nodiscard]] TieredStorageUsageSnapshot GetStorageUsageSnapshot() const;
    // Whether requests name their tenant, which multi-tenancy turns on.
    bool IsTenantQuotaEnabled() const {
        return tenant_quota_policy_ != nullptr;
    }
    // Multi-tenancy's control plane; null when multi-tenancy is off.
    TenantQuotaPolicy* tenant_quota_policy() const {
        return tenant_quota_policy_.get();
    }

    WeightMetadataStore::Result<WeightRevisionLease> AcquireWeightRevisionLease(
        const AcquireWeightRevisionLeaseRequest& request);
    WeightMetadataStore::Result<WeightRevisionLease> RenewWeightRevisionLease(
        const RenewWeightRevisionLeaseRequest& request);
    WeightMetadataStore::Result<void> ReleaseWeightRevisionLease(
        const ReleaseWeightRevisionLeaseRequest& request);

    WeightMetadataStore::Result<WeightResidencyOperation>
    StartWeightResidencyOperation(
        const StartWeightResidencyOperationRequest& request);
    WeightMetadataStore::Result<WeightResidencyOperation> QueryWeightOperation(
        const QueryWeightOperationRequest& request) const;
    WeightMetadataStore::Result<WeightRevisionMetadata> ReconcileWeightRevision(
        const ReconcileWeightRevisionRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> DeleteWeightRevision(
        const DeleteWeightRevisionRequest& request);

    WeightMetadataStore::Result<WeightRevisionMetadata> UpdateWeightPolicy(
        const UpdateWeightPolicyRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> BeginWeightImport(
        const BeginWeightImportRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> CommitWeightImport(
        const CommitWeightImportRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> AbortWeightImport(
        const AbortWeightImportRequest& request);
    WeightMetadataStore::Result<WeightRevisionView> GetWeightRevision(
        const GetWeightRevisionRequest& request) const;
    WeightMetadataStore::Result<ListWeightRevisionsResponse>
    ListWeightRevisions(const ListWeightRevisionsRequest& request) const;

    void SetBatchOpLogTerminalCallback(
        OrderedOpLogWriter::TerminalCallback callback);
    ErrorCode StartBatchOpLogPruningWorker(uint64_t chunk_batch_count,
                                           uint64_t max_batches_per_second);
    void RequestStopBatchOpLogPruningWorker();
    void StopBatchOpLogPruningWorker();
    void StopBatchOpLogWriter();

    /**
     * @brief Mount a memory segment for buffer allocation. This function is
     * idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::INVALID_PARAMS on invalid parameters,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily,
     *         ErrorCode::INTERNAL_ERROR on internal errors.
     */
    auto MountSegment(const Segment& segment, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Mount a NoF SSD segment for buffer allocation. This function is
     * idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::INVALID_PARAMS on invalid parameters,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily,
     *         ErrorCode::INTERNAL_ERROR on internal errors.
     */
    auto MountNoFSegment(const NoFSegment& segment, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Re-mount segments, invoked when the client is the first time to
     * connect to the master or the client Ping TTL is expired and need
     * to remount. This function is idempotent. Client should retry if the
     * return code is not ErrorCode::OK.
     * @return ErrorCode::OK means either all segments are remounted
     * successfully or the fail is not solvable by a new remount request.
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily.
     *         ErrorCode::INTERNAL_ERROR if something temporary error happens.
     */
    auto ReMountSegment(const std::vector<Segment>& segments,
                        const UUID& client_id) -> tl::expected<void, ErrorCode>;

    /**
     * @brief Re-mount NoF SSD segments, invoked when the client is the first
     * time to connect to the master or the client Ping TTL is expired and need
     * to remount. This function is idempotent. Client should retry if the
     * return code is not ErrorCode::OK.
     * @return ErrorCode::OK means either all segments are remounted
     * successfully or the fail is not solvable by a new remount request.
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment cannot
     *         be mounted temporarily.
     *         ErrorCode::INTERNAL_ERROR if something temporary error happens.
     */
    auto ReMountNoFSegment(const std::vector<NoFSegment>& segments,
                           const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Unmount a memory segment. This function is idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment is
     *         currently unmounting.
     */
    auto UnmountSegment(const UUID& segment_id, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    auto GracefulUnmountSegment(const UUID& segment_id, const UUID& client_id,
                                uint64_t grace_period_ms)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Unmount a NoF ssd segment. This function is idempotent.
     * @return ErrorCode::OK on success,
     *         ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS if the segment is
     *         currently unmounting.
     */
    auto UnmountNoFSegment(const UUID& segment_id, const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Check if an object exists
     * @return ErrorCode::OK if exists, otherwise return other ErrorCode
     */
    auto ExistKey(const std::string& key, const TenantId& tenant_id)
        -> tl::expected<bool, ErrorCode>;

    std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& keys, const TenantId& tenant_id);

    /**
     * @brief Point-in-time existence check that grants no read lease.
     *        A `true` result only means the object existed at the time of
     *        the call; it may be evicted before a subsequent Get.
     * @return ErrorCode::OK if exists, otherwise return other ErrorCode
     */
    auto ProbeKey(const std::string& key, const TenantId& tenant_id)
        -> tl::expected<bool, ErrorCode>;

    std::vector<tl::expected<bool, ErrorCode>> BatchProbeKey(
        const GrantLeasePolicy& policy, const std::vector<std::string>& keys,
        const TenantId& tenant_id);

    /**
     * @brief Fetch all keys for a single tenant.
     * @return ErrorCode::OK if exists
     */
    auto GetAllKeys(const TenantId& tenant_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Fetch all segments, each node has a unique real client with fixed
     * segment name : segment name, preferred format : {ip}:{port}, bad format :
     * localhost:{port}
     * @return ErrorCode::OK if exists
     */
    auto GetAllSegments() -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Fetch all mounted NoF segments.
     * @return std::vector<MountedNoFSegmentSnapshot> on success, error code
     * otherwise.
     */
    auto GetAllNoFSegments()
        -> tl::expected<std::vector<NoFSegment>, ErrorCode>;

    /**
     * @brief Query mounted NoF segments by segment name and return their
     * segment ids together with owner client ids.
     * @param segment_name Mounted NoF segment name.
     * @return Matching segment owner info list on success, error code
     * otherwise.
     */
    auto GetNoFSegmentsByName(const std::string& segment_name)
        -> tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>;

    /**
     * @brief Detailed information about a single segment.
     * Keeps original types so callers can use values directly without
     * needing to parse strings back to uuid/address/enum.
     */
    struct SegmentDetailInfo {
        std::string segment_name;
        UUID segment_id{0, 0};
        UUID client_id{0, 0};
        uintptr_t base_address{0};
        uint64_t size_bytes{0};
        std::string te_endpoint;
        std::string protocol;
        SegmentStatus status{SegmentStatus::UNDEFINED};
        uint64_t allocator_used_bytes{0};
        uint64_t allocator_capacity_bytes{0};
    };

    /**
     * @brief Get detailed information of all segments, including the
     * relationships between segment_id, client_id, segment_name, status,
     * allocator used/capacity, etc.
     * @return A vector of SegmentDetailInfo on success, error code otherwise.
     */
    auto GetSegmentsDetail()
        -> tl::expected<std::vector<SegmentDetailInfo>, ErrorCode>;

    /**
     * @brief Query a segment's capacity and used size in bytes.
     * Conductor should use these information to schedule new requests.
     * @return ErrorCode::OK if exists
     */
    auto QuerySegments(const std::string& segment)
        -> tl::expected<std::pair<size_t, size_t>, ErrorCode>;

    /**
     * @brief Query IP addresses for a given client ID.
     * @param client_id The UUID of the client to query.
     * @return An expected object containing a vector of IP addresses on success
     * (empty vector if client has no IPs), or ErrorCode::CLIENT_NOT_FOUND if
     * the client doesn't exist, or another ErrorCode on other failures.
     */
    auto QueryIp(const UUID& client_id)
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Batch query IP addresses for multiple client IDs.
     * @param client_ids Vector of client UUIDs to query.
     * @return An expected object containing a map from client_id to their IP
     * address lists on success, or an ErrorCode on failure. Non-existent
     * clients are omitted from the result map. Clients that exist but have no
     * IPs are included with empty vectors.
     */
    auto BatchQueryIp(const std::vector<UUID>& client_ids) -> tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>;

    bool KvEventsEnabled() const;
    KvEventPublisher::Stats GetKvEventStats() const;

    /**
     * @brief Batch clear KV cache replicas for specified object keys.
     * @param object_keys Vector of object key strings to clear.
     * @param client_id The UUID of the client that owns the object keys.
     * @param segment_name The name of the segment (storage device) to clear
     * from. If empty, clears replicas from all segments for the given
     * client_id.
     * @param tenant_id The tenant that owns the keys.
     * @return An expected object containing a vector of successfully cleared
     * keys on success, or an ErrorCode on failure. Only successfully
     * cleared keys are included in the result.
     */
    auto BatchReplicaClear(
        const std::vector<std::string>& object_keys, const UUID& client_id,
        const std::string& segment_name,
        const std::string& tenant_id = std::string(TenantId::kDefaultValue))
        -> tl::expected<std::vector<std::string>, ErrorCode>;

    /**
     * @brief Retrieves replica lists for object keys that match a regex
     * pattern.
     * @param str The regular expression string to match against object keys.
     * @return An expected object containing a map from object keys to their
     * replica descriptors on success, or an ErrorCode on failure.
     */
    auto GetReplicaListByRegex(const std::string& regex_pattern,
                               const TenantId& tenant_id)
        -> tl::expected<
            std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
            ErrorCode>;

    /**
     * @brief Get list of replicas for an object
     * @param[out] replica_list Vector to store replica information
     * @param part_index Which part the reader wants. Empty when it named none,
     * which a reader of an object of several parts cannot do.
     * @return ErrorCode::OK on success, ErrorCode::REPLICA_IS_NOT_READY if not
     * ready
     */
    auto GetReplicaList(const std::string& key, const TenantId& tenant_id,
                        std::optional<uint32_t> part_index = std::nullopt)
        -> tl::expected<GetReplicaListResponse, ErrorCode>;

    /**
     * @brief Read-only single-key replica list query for admin use.
     * Unlike GetReplicaList, this does not grant leases, trigger
     * promotion, or update cache-hit metrics.
     */
    auto GetReplicaListForAdmin(const std::string& key,
                                const TenantId& tenant_id)
        -> tl::expected<GetReplicaListResponse, ErrorCode>;

    /**
     * @brief Get replica lists for a batch of objects.
     * @param part_indices Which part of each key the reader wants, one entry
     * per key. Empty means every reader named none.
     *
     * Keys are grouped by the metadata shard they route to, so the parts of one
     * object are served in a single visit to that shard. Results follow the
     * input order.
     */
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(
        const std::vector<std::string>& keys, const TenantId& tenant_id,
        const std::vector<std::optional<uint32_t>>& part_indices = {});

    /**
     * @brief Read-only batch replica list query for admin use.
     * Unlike BatchGetReplicaList, this does not grant leases, trigger
     * promotion, or update cache-hit metrics.
     */
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                const TenantId& tenant_id);

    // Multi-producer PiecePut batch write RPCs. Unlike whole-object
    // PutStart/PutEnd/PutRevoke, each PieceTarget item claims a byte piece
    // within a shared write_id and settles it via commit or abort in
    // BatchPiecePutFinish.
    std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>
    BatchPiecePutStart(const UUID& client_id, const TenantId& tenant_id,
                       const std::vector<PiecePutStartItem>& items,
                       const ReplicateConfig& config);

    std::vector<tl::expected<void, ErrorCode>> BatchPiecePutFinish(
        const UUID& client_id, const TenantId& tenant_id,
        const std::vector<PiecePutFinishRequest>& items);

    /**
     * @brief Start a put operation for an object
     * @param[out] replica_list Vector to store replica information for the
     * slice
     * @param part_index Which part of the object this write produces.
     * @param part_count How many parts the object has, fixed by the first
     * write of it.
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if exists,
     *         ErrorCode::NO_AVAILABLE_HANDLE if allocation fails,
     *         ErrorCode::INVALID_PARAMS if slice size is invalid
     */
    auto PutStart(const UUID& client_id, const std::string& key,
                  const TenantId& tenant_id, const uint64_t slice_length,
                  const ReplicateConfig& config, uint32_t part_index = 0,
                  uint32_t part_count = 1)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    tl::expected<std::string, ErrorCode> ValidateColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> FinishColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> ReattachColdWrite(
        const UUID& owner, const ColdWriteRequest& request);

    /**
     * @brief Complete a put operation, replica_type indicates the type of
     * replica to complete (memory or disk)
     * @param part_index Which part this End completes.
     * @param replica_ids Which of that part's replicas the caller wrote. Empty
     * means every replica of the part, which is what a caller that does not
     * speak parts asks for.
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    auto PutEnd(const UUID& client_id, const ObjectMeta& object_meta,
                const TenantId& tenant_id, ReplicaType replica_type,
                uint32_t part_index = 0,
                std::optional<std::vector<ReplicaID>> replica_ids =
                    std::nullopt,
                std::optional<ReplicaID> cold_reservation = std::nullopt)
        -> tl::expected<void, ErrorCode>;

    auto PutEnd(const UUID& client_id, const std::string& key,
                const TenantId& tenant_id, ReplicaType replica_type,
                uint32_t part_index = 0,
                std::optional<std::vector<ReplicaID>> replica_ids =
                    std::nullopt) -> tl::expected<void, ErrorCode>;

    /**
     * @brief Adds a replica instance associated with the given client and key.
     */
    auto AddReplica(const UUID& client_id, const std::string& key,
                    const TenantId& tenant_id, Replica& replica)
        -> tl::expected<bool, ErrorCode>;

    /**
     * @brief Revoke a put operation, replica_type indicates the type of
     * replica to revoke (memory or disk)
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    auto PutRevoke(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id, ReplicaType replica_type,
        uint32_t part_index = 0,
        std::optional<std::vector<ReplicaID>> replica_ids = std::nullopt,
        uint64_t expected_shared_allocation_id = 0)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Complete a batch of put operations
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        const TenantId& tenant_id, ReplicaType replica_type = ReplicaType::ALL,
        std::optional<std::vector<uint32_t>> part_indices = std::nullopt,
        std::optional<std::vector<std::vector<ReplicaID>>> replica_ids =
            std::nullopt);

    /**
     * @brief Revoke a batch of put operations
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found, ErrorCode::INVALID_WRITE if replica status is invalid
     */
    std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        const TenantId& tenant_id, ReplicaType replica_type = ReplicaType::ALL,
        std::optional<std::vector<uint32_t>> part_indices = std::nullopt,
        std::optional<std::vector<std::vector<ReplicaID>>> replica_ids =
            std::nullopt);

    /**
     * @brief Start an upsert operation. If the key does not exist, behaves
     * like PutStart. If the key exists with the same size, performs in-place
     * update (reuses existing buffers). If the key exists with a different
     * size, deletes old replicas and allocates new ones.
     * @return Replica descriptors on success, or error code on failure.
     * Possible errors: OBJECT_HAS_REPLICATION_TASK (Copy/Move/Offload in
     * progress), OBJECT_REPLICA_BUSY (replicas have non-zero refcnt).
     */
    auto UpsertStart(const UUID& client_id, const std::string& key,
                     const TenantId& tenant_id, const uint64_t slice_length,
                     const ReplicateConfig& config)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    /**
     * @brief Complete an upsert operation. Delegates to PutEnd.
     */
    auto UpsertEnd(const UUID& client_id, const ObjectMeta& object_meta,
                   const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    auto UpsertEnd(const UUID& client_id, const std::string& key,
                   const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Revoke an upsert operation. Delegates to PutRevoke.
     */
    auto UpsertRevoke(const UUID& client_id, const std::string& key,
                      const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Start a batch of upsert operations.
     */
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchUpsertStart(const UUID& client_id,
                     const std::vector<std::string>& keys,
                     const TenantId& tenant_id,
                     const std::vector<uint64_t>& slice_lengths,
                     const ReplicateConfig& config);

    /**
     * @brief Complete a batch of upsert operations. Delegates to BatchPutEnd.
     */
    std::vector<tl::expected<void, ErrorCode>> BatchUpsertEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        const TenantId& tenant_id);

    /**
     * @brief Revoke a batch of upsert operations. Delegates to BatchPutRevoke.
     */
    std::vector<tl::expected<void, ErrorCode>> BatchUpsertRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        const TenantId& tenant_id);

    tl::expected<void, ErrorCode> InvalidateSharedKv(
        const std::string& key, const TenantId& tenant_id,
        uint64_t expected_allocation_id);

    /**
     * @brief Evict a disk replica for a key (triggered by client-side disk
     * eviction).
     * @param client_id The client performing the eviction
     * @param key The object key whose disk replica was evicted
     * @param replica_type DISK or LOCAL_DISK
     * @return ErrorCode::OK on success, OBJECT_NOT_FOUND if key missing
     */
    auto EvictDiskReplica(const UUID& client_id, const std::string& key,
                          const TenantId& tenant_id, ReplicaType replica_type)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Evict a disk replica only if the current record is still the
     * replica the caller failed on.
     *
     * The precondition is checked against the replica id under the same
     * write lock on the key as the eviction, so a replica replaced between the
     * caller's query and this call is left untouched.
     * @param client_id The client performing the eviction
     * @param key The object key whose disk replica was evicted
     * @param replica_type DISK, LOCAL_DISK, or DFS. DFS is accepted only for
     * a KVCS object-storage replica through this conditional API.
     * @param expected_replica_id The replica id the caller failed on
     * @return true if the replica was evicted, false if the precondition did
     * not hold (the replica was replaced or is already gone), or an error
     */
    auto EvictDiskReplicaIfCurrent(const UUID& client_id,
                                   const std::string& key,
                                   const TenantId& tenant_id,
                                   ReplicaType replica_type,
                                   ReplicaID expected_replica_id)
        -> tl::expected<bool, ErrorCode>;

    /**
     * @brief Batch evict disk replicas for multiple keys.
     * @param client_id The client performing the eviction
     * @param keys The object keys whose disk replicas were evicted
     * @param replica_type DISK or LOCAL_DISK
     * @return Per-key results (OK or error code)
     */
    std::vector<tl::expected<void, ErrorCode>> BatchEvictDiskReplica(
        const UUID& client_id, const std::vector<std::string>& keys,
        const TenantId& tenant_id, ReplicaType replica_type);

    // Quota eviction only. Each cumulative end delimits the keys still in
    // one physical bucket. A leased last copy vetoes its entire bucket.
    std::vector<tl::expected<void, ErrorCode>> BatchEvictLocalDiskBuckets(
        const UUID& client_id, const std::vector<std::string>& scoped_keys,
        const std::vector<uint32_t>& bucket_ends);

    /**
     * @brief Start a copy operation
     *
     * This will allocate replica buffers to copy to.
     *
     * @param client_id the client that submit the CopyStart request
     * @param key key of the object
     * @param src_segment source segment name of the replica to copy from
     * @param tgt_segments target segment names of the replicas to copy to
     *
     * @return allocated replicas on success, or ErrorCode indicating the
     * failure reason
     */
    tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments,
        const UUID& dynamic_replication_lease_id = UUID{},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<void, ErrorCode> CopyEnd(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id,
        const UUID& dynamic_replication_lease_id = UUID{},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<void, ErrorCode> CopyRevoke(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id,
        const UUID& dynamic_replication_lease_id = UUID{},
        uint64_t dynamic_replication_version_epoch = 0);

    /**
     * @brief Start a move operation
     *
     * This will allocate replica buffer to move to
     *
     * @param client_id the client that submit the MoveStart request
     * @param key key of the object
     * @param src_segment source segment name of the replica to move from
     * @param tgt_segment target segment name of the replica to move to
     *
     * @return allocated replica on success, or ErrorCode indicating the
     * failure reason
     */
    tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const UUID& client_id, const std::string& key,
        const TenantId& tenant_id, const std::string& src_segment,
        const std::string& tgt_segment);

    tl::expected<void, ErrorCode> MoveEnd(const UUID& client_id,
                                          const std::string& key,
                                          const TenantId& tenant_id);

    tl::expected<void, ErrorCode> MoveRevoke(const UUID& client_id,
                                             const std::string& key,
                                             const TenantId& tenant_id);

    /**
     * @brief Remove an object and its replicas
     * @param key The key to remove.
     * @param force If true, skip lease and replication task checks.
     * @return ErrorCode::OK on success, ErrorCode::OBJECT_NOT_FOUND if not
     * found
     */
    auto Remove(const std::string& key, const TenantId& tenant_id,
                bool force = false) -> tl::expected<void, ErrorCode>;

    // Literal prefix union; empty prefixes are invalid.
    auto RemoveByPrefixes(const std::vector<std::string>& prefixes,
                          const TenantId& tenant_id, bool force = false)
        -> tl::expected<long, ErrorCode>;

    /**
     * @brief Removes objects from the master whose keys match a regex pattern.
     * @param str The regular expression string to match against object keys.
     * @param force If true, skip lease and replication task checks.
     * @return An expected object containing the number of removed objects on
     * success, or an ErrorCode on failure.
     */
    auto RemoveByRegex(const std::string& str, const TenantId& tenant_id,
                       bool force = false) -> tl::expected<long, ErrorCode>;

    /**
     * @brief Remove all objects and their replicas across all tenants.
     * @param force If true, skip lease and replication task checks.
     * @return return the number of objects removed
     */
    long RemoveAll(bool force = false);

    /**
     * @brief Remove all objects and their replicas for a single tenant.
     * @param tenant_id The tenant whose objects should be removed.
     * @param force If true, skip lease and replication task checks.
     * @return return the number of objects removed
     */
    long RemoveAll(const TenantId& tenant_id, bool force = false);

    // Update existing objects without transferring data. Results follow input
    // order; batches are not atomic. A zero TTL clears the soft pin.
    auto BatchUpdateSoftPin(const std::vector<std::string>& keys,
                            const TenantId& tenant_id, uint64_t ttl_ms)
        -> std::vector<tl::expected<void, ErrorCode>>;

    /**
     * @brief Batch remove objects and their replicas
     * @param keys The list of keys to remove.
     * @param force If true, skip lease and replication task checks.
     * @return Vector of expected results for each key.
     */
    auto BatchRemove(const std::vector<std::string>& keys,
                     const TenantId& tenant_id, bool force = false)
        -> std::vector<tl::expected<void, ErrorCode>>;

    /**
     * @brief Get the count of keys
     * @return The count of keys
     */
    size_t GetKeyCount() const;

    /**
     * @brief Heartbeat from client
     * @param client_id The uuid of the client
     * @return PingResponse containing view version and client status
     * @return ErrorCode::OK on success, ErrorCode::INTERNAL_ERROR if the client
     *         ping queue is full
     */
    auto Ping(const UUID& client_id) -> tl::expected<PingResponse, ErrorCode>;

    /**
     * @brief Get the master service cluster ID to use as subdirectory name
     * @return ErrorCode::OK on success, ErrorCode::INTERNAL_ERROR if cluster ID
     * is not set
     */
    tl::expected<std::string, ErrorCode> GetFsdir() const;

    /**
     * @brief Get storage backend configuration including eviction settings
     * @return GetStorageConfigResponse containing fsdir, enable_disk_eviction,
     * and quota_bytes
     */
    tl::expected<GetStorageConfigResponse, ErrorCode> GetStorageConfig() const;

    /**
     * @brief Mounts a file storage segment into the master.
     * @param enable_offloading If true, enables offloading (write-to-file).
     */
    auto MountLocalDiskSegment(const UUID& client_id, bool enable_offloading,
                               const std::string& write_endpoint = "")
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Deregisters a client's file storage segment from the master. This
     * function is idempotent.
     *
     * Drops the client's LOCAL_DISK registration and then its LOCAL_DISK
     * replicas -- the outcome of client offboarding after liveness expiry.
     * Exposing it as an operation lets a store
     * that is shutting down deregister while it can still serve, instead of
     * leaving the master advertising it as an owner until the TTL elapses.
     * Object metadata whose last replica was on that disk is erased, exactly
     * as on expiry; a store that comes back re-adopts its files through the
     * MountLocalDiskSegment/NotifyOffloadSuccess path, which recreates them.
     *
     * The replica sweep targets exactly this owner (see
     * ClearLocalDiskHandlesOwnedBy), and the deregistration runs under
     * master_state_mutex_ (shared) and
     * local_ssd_mount_lock_.LockExclusive(client_id) so no registration
     * admitted against the old mount can land after the sweep:
     * NotifyOffloadSuccess checks the registration and writes the replica
     * inside one local_ssd_mount_lock_.LockShared(client_id) section, which
     * therefore falls entirely before the deregistration (registered, then
     * swept) or entirely after (refused with SEGMENT_NOT_FOUND).
     */
    auto UnmountLocalDiskSegment(const UUID& client_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Heartbeat call to collect object-level statistics and retrieve the
     * set of non-offloaded objects.
     * @param enable_offloading Indicates whether offloading is enabled for this
     * segment.
     */
    auto OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading)
        -> tl::expected<std::vector<OffloadTaskItem>, ErrorCode>;

    /**
     * @brief Client polls whether master has requested a full SSD clear
     * (triggered by RemoveAll). Atomically checks and clears the flag.
     * @param client_id The client polling for the remove-all signal
     * @return true if client should clear all SSD files, false otherwise
     */
    auto PollRemoveAll(const UUID& client_id) -> tl::expected<bool, ErrorCode>;

    auto ReportSsdCapacity(const UUID& client_id,
                           int64_t ssd_total_capacity_bytes)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Notifies the master that offloading of specified objects has
     * succeeded.
     * @param tasks        A list of tenant-scoped objects that were
     * successfully offloaded.
     * @param metadatas    The corresponding metadata for each offloaded object,
     * including size, storage location, etc.
     */
    auto NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Heartbeat-driven pull of pending promotion work for a client.
     * Returns tenant-scoped promotion tasks for the holder client and clears
     * its per-client promotion_objects queue. The object's promotion task
     * remains the source of truth until NotifyPromotionSuccess commits the new
     * MEMORY replica.
     */
    auto PromotionObjectHeartbeat(const UUID& client_id)
        -> tl::expected<std::vector<PromotionTaskItem>, ErrorCode>;

    /**
     * @brief Stage a PROCESSING MEMORY replica for an existing key. Allocates
     * DRAM via SegmentPool, optionally biased toward the
     * caller's local memory segment via preferred_segments. The new replica is
     * invisible to readers until NotifyPromotionSuccess flips it to COMPLETE.
     *
     * Only the holder client (the one owning the source LOCAL_DISK replica)
     * is authorized to call this. Other clients receive INVALID_PARAMS.
     * `size` must match the source replica's object_size captured at task
     * admission; mismatch returns INVALID_PARAMS to avoid allocating an
     * arbitrary buffer size from a buggy or malicious caller.
     */
    auto PromotionAllocStart(const UUID& client_id, const std::string& key,
                             const TenantId& tenant_id, uint64_t size,
                             const std::vector<std::string>& preferred_segments)
        -> tl::expected<PromotionAllocStartResponse, ErrorCode>;

    /**
     * @brief Register an in-flight promotion task for SSD prefetch.
     *
     * Records a PromotionTask without going through the promotion-on-hit
     * admission gates (frequency sketch, DRAM watermark) and without pushing
     * onto the holder client's promotion heartbeat mailbox. The caller (the
     * holder of the LOCAL_DISK replica) is expected to execute the transfer
     * immediately via PromotionAllocStart + PromotionWrite +
     * NotifyPromotionSuccess (e.g. FileStorage::PrefetchKeys).
     *
     * Shares the promotion_in_flight_ / promotion_queue_limit_ cap with
     * promotion-on-hit: prefetch and on-hit promotion compete for the same
     * DRAM resource, so they draw from the same budget.
     *
     * Returns PROMOTION_ALREADY_EXISTS when a MEMORY replica or an in-flight
     * promotion task already exists for the key — a normal outcome for
     * best-effort prefetch, not an error; callers should skip silently.
     * Only the holder client may register (holder_id == client_id), others
     * receive INVALID_PARAMS.
     */
    auto RegisterPrefetchTask(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Commit a staged MEMORY replica to COMPLETE; decrement source
     * refcnt; erase the key's and the client's task entries. Mirror of
     * NotifyOffloadSuccess.
     */
    auto NotifyPromotionSuccess(const UUID& client_id, const std::string& key,
                                const TenantId& tenant_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Holder-side failure notification: the client got past
     * PromotionAllocStart but a downstream step (local SSD read, RDMA
     * write, etc.) failed and it will not be calling
     * NotifyPromotionSuccess. Releases the master-side task state
     * immediately rather than waiting put_start_release_timeout_sec_
     * for the reaper to do it. Without this call every transient
     * client-side error (SSD throttling, RDMA flake, etc.) pins a
     * task slot and a staged DRAM buffer for the full reaper TTL,
     * which can saturate promotion_queue_limit_ on busy clusters.
     *
     * Authorization is the same as NotifyPromotionSuccess: only the
     * holder client may release a task. Effects mirror the reaper's
     * expiry path: drop source LOCAL_DISK refcnt, pop the staged
     * PROCESSING MEMORY replica if alloc_id was recorded, erase the
     * task, decrement the global in-flight counter, and clear the
     * holder's promotion_objects entry.
     */
    auto NotifyPromotionFailure(const UUID& client_id, const std::string& key,
                                const TenantId& tenant_id)
        -> tl::expected<void, ErrorCode>;

    /**
     * @brief Create a copy task to copy an object's replicas to target segments
     * @return Copy task ID on success, ErrorCode on failure
     */
    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const TenantId& tenant_id,
        const std::vector<std::string>& targets);

    /**
     * @brief Create a move task to move an object's replica from source segment
     * to target segment
     * @return Move task ID on success, ErrorCode on failure
     */
    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const TenantId& tenant_id,
                                                 const std::string& source,
                                                 const std::string& target);

    // Admin-only, grow-only DFS capacity management. Existing placements remain
    // valid.
    tl::expected<int, ErrorCode> GetDfsShardCount() const;
    tl::expected<int, ErrorCode> ExpandDfsShards(int shard_count);

    /**
     * @brief Create a drain job to gracefully evacuate one or more segments.
     */
    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request);

    /** Start a drain with a relative timeout in milliseconds; zero disables it.
     */
    tl::expected<UUID, ErrorCode> CreateTimedDrainJob(
        const CreateDrainJobRequest& request, uint64_t timeout_ms);

    /**
     * @brief Query the status of a drain job.
     */
    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(const UUID& job_id);

    /**
     * @brief Request cancellation; in-flight moves settle before segments are
     * restored and the job becomes CANCELED.
     */
    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id);

    tl::expected<ListDrainJobsResponse, ErrorCode> ListDrainJobs(
        const DrainJobListRequest& request);

    /**
     * @brief Query current segment lifecycle state by segment name.
     */
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name);

    /**
     * @brief Query current segment lifecycle state by segment id.
     */
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    /**
     * @brief Switch a segment between OK and DRAINING without a drain job.
     * DRAINING stops new allocations on the segment while its existing
     * replicas stay readable. Rejected while an unfinished drain job lists
     * the segment as a source.
     */
    tl::expected<void, ErrorCode> SetSegmentStatus(
        const std::string& segment_name, SegmentStatus status);

    /**
     * @brief Restore primary state from standby promotion context.
     * Called once at promotion time before serving requests.
     */
    tl::expected<void, ErrorCode> RestoreFromStandbySnapshot(
        const std::vector<StandbyObjectEntry>& objects,
        uint64_t initial_oplog_sequence_id,
        const std::vector<StandbySegmentInfo>& segments,
        const WeightMetadataSnapshot& weight_metadata = {});
    // Copies objects out of the handoff. The caller keeps ownership so a
    // failed restore or a later lease loss can still PreservePromotionBaseline.
    tl::expected<void, ErrorCode> RestoreFromBatchOpLogPromotion(
        const BatchOpLogPromotionHandoff& handoff,
        size_t chunk_object_count = kDefaultBatchOpLogPromotionChunkObjects);
    tl::expected<void, ErrorCode> RestoreFromBatchOpLogPromotion(
        const StandbyMetadataStore& metadata_store,
        DurablePrefix applied_cursor,
        const std::vector<StandbySegmentInfo>& segments,
        ReplicaID max_replica_id,
        size_t chunk_object_count = kDefaultBatchOpLogPromotionChunkObjects);

    /**
     * @brief Restore lifecycle state machine (RFC #4700, slice 1).
     *
     * The machine below is the one proposed by the RFC:
     *
     *   Constructed -> Recovering -> Ready -> Serving
     *        |              |           (non-HA: Constructed -> Ready)
     *        +----------> Failed
     *
     * The absence of a Serving -> Recovering edge is a proposed constraint,
     * not an established API guarantee. Slice 1 wires the transitions that
     * exist today and uses the state to pause business workers while a
     * promotion restore is in flight; the master_state_mutex_ stays in
     * place, so this slice changes no locking behavior. The Stopping state
     * and the RPC-level admission gate land with the follow-up slices that
     * actually remove the global lock from ordinary paths.
     *
     * Serving is a commitment about restore, not an observation about
     * reachability. It marks the point after which this instance refuses
     * restore; it does NOT mean the RPC endpoint is already accepting
     * requests. Each entry point commits at the moment its instance stops
     * needing restore, which lands on both sides of the publish boundary:
     *
     *   non-HA master    Constructed -> Ready -> Serving, then register RPC.
     *                    There is no restore path, so committing early is free.
     *   EmbeddedMaster   Constructed -> Ready -> Serving, then register RPC.
     *                    Same reasoning, aligned with the non-HA path so that
     *                    the contract does not depend on the entry point.
     *   HA supervisor    promotion restore -> Ready, publish readiness, then
     *                    Ready -> Serving. The commit is last because the term
     *                    is only committed once readiness is out; a failed
     *                    publication destroys the instance (release_service)
     *                    rather than reusing it, so the retry builds a fresh
     *                    service and no Serving -> Recovering edge is needed.
     *
     * The invariant the follow-up admission work can rely on is the same on
     * every path: once Serving is observed, restore cannot happen for this
     * instance, so an admission decision taken in that state needs no
     * restore-window reasoning. Callers that need "is it reachable yet" must
     * consult the transport, not this state machine.
     */
    enum class RestoreLifecycleState {
        kConstructed,  // components built; workers admitted (see below)
        kRecovering,   // HA promotion restore in flight; workers paused
        kReady,        // restore + durable repair done; serving not activated
        kServing,      // committed to normal operation; restore refused
        kFailed,       // restore failed; the candidate must be destroyed
    };

    /// Current lifecycle state; safe to call from any thread.
    RestoreLifecycleState GetRestoreLifecycleState() const;

    /**
     * @brief Non-HA initialization step: Constructed -> Ready.
     * The non-HA and embedded paths have no restore, so they open the
     * lifecycle directly. Refuses (logs) any other source state.
     */
    void MarkReadyForServing();

    /**
     * @brief Activate serving: Ready -> Serving.
     * The commit point: after this, restore is refused for the lifetime of
     * this instance. Whether it runs before or after the transport starts
     * accepting requests depends on the entry point -- see the contract
     * above. Refuses (logs) any other source state: serving must never be
     * activated on a service whose restore did not succeed.
     */
    void ActivateServing();

    /**
     * @brief Query the status of a task
     * @return Task basic info
     */
    tl::expected<QueryTaskResponse, ErrorCode> QueryTask(const UUID& task_id);

    tl::expected<void, ErrorCode> CancelTask(const UUID& task_id,
                                             const TenantId& tenant_id);
    tl::expected<bool, ErrorCode> IsTaskCancellationRequested(
        const UUID& client_id, const UUID& task_id);

    tl::expected<ListTasksResponse, ErrorCode> ListTasks(
        const TaskListRequest& request);

    /**
     * @brief fetch tasks assigned to a client
     * @return list of tasks
     */
    tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(
        const UUID& client_id, size_t batch_size);

    /**
     * @brief Mark the task as complete
     * @param client_id Client ID
     * @param request Task complete request
     * @return ErrorCode::OK on success, ErrorCode on failure
     */
    tl::expected<void, ErrorCode> MarkTaskToComplete(
        const UUID& client_id, const TaskCompleteRequest& request);

    /**
     * @brief Set the HttpMetadataServer pointer for cleanup on client timeout.
     * @param server Pointer to HttpMetadataServer. If nullptr, cleanup is
     * disabled.
     */
    void setHttpMetadataServer(HttpMetadataServer* server);

    /**
     * @brief Configure cleanup against a separately-deployed HTTP metadata
     * server (not co-located in the master process). The master sends HTTP
     * DELETE requests to this endpoint when a client times out. Only http://
     * and https:// connection strings are supported; other schemes (etcd /
     * redis / P2PHANDSHAKE) are ignored with a warning and leave cleanup
     * disabled.
     * @param metadata_connstring e.g. "http://host:8080/metadata".
     */
    void setHttpMetadataRemoteUrl(const std::string& metadata_connstring);

    /**
     * @brief Stop the remote HTTP metadata cleanup worker: drop queued work,
     * skip the rest of a running batch and join. Returns after at most one
     * in-flight DELETE completes or times out: the wait is the HTTP client's
     * connect and request timeouts (name resolution included), and the
     * shutdown watchdog bounds the process. Later cleanup requests are
     * ignored. Safe when the worker never started. Call from one thread;
     * sequential calls are safe.
     */
    void StopHttpMetadataCleanup();

   private:
    // Lifecycle wrapper around the restore implementation: performs the
    // {Constructed, Ready, Failed} -> Recovering -> {Ready, Failed}
    // transitions so a promotion restore has an explicit lifecycle
    // bookkeeping point (RFC #4700, slice 1). Entry from Serving is
    // refused per the RFC's proposed no-cycles constraint; the existing
    // restore retry semantics (replacement restore from Ready or Failed)
    // are unchanged and remain covered by the HA tests.
    tl::expected<void, ErrorCode> RestoreFromStandbyState(
        const std::vector<StandbyObjectEntry>* legacy_objects,
        const StandbyMetadataStore* metadata_store,
        uint64_t initial_oplog_sequence_id,
        const std::vector<StandbySegmentInfo>& segments,
        size_t chunk_object_count,
        std::optional<ReplicaID> expected_max_replica_id,
        const WeightMetadataSnapshot* legacy_weight_metadata);

    // The restore implementation itself; entered only through
    // RestoreFromStandbyState above.
    tl::expected<void, ErrorCode> RestoreFromStandbyStateCore(
        const std::vector<StandbyObjectEntry>* legacy_objects,
        const StandbyMetadataStore* metadata_store,
        uint64_t initial_oplog_sequence_id,
        const std::vector<StandbySegmentInfo>& segments,
        size_t chunk_object_count,
        std::optional<ReplicaID> expected_max_replica_id,
        const WeightMetadataSnapshot* legacy_weight_metadata);

    // Tolerant legacy snapshot restore (#3760), one phase per method so each
    // stays single-purpose.
    struct LegacyRestoreContext;
    void NoteLegacyStandbyRejection(LegacyRestoreContext& ctx,
                                    const StandbyObjectEntry& entry,
                                    const char* reason);
    tl::expected<void, ErrorCode> ValidateLegacyStandbyEntries(
        LegacyRestoreContext& ctx);
    tl::expected<void, ErrorCode> ConstructLegacyStandbyReplicas(
        LegacyRestoreContext& ctx);
    tl::expected<size_t, ErrorCode> InstallLegacyStandbyObjects(
        LegacyRestoreContext& ctx);

    // A standby object whose replicas are built and that waits to be
    // published under its own tenant and key.
    struct PreparedObject;
    // Publishes each of `objects`, records the publication in `installed`, and
    // indexes live memory replicas onto their matching orphaned segments.
    // Publishes nothing if a key already holds an object when it starts.
    tl::expected<void, ErrorCode> PublishRestoredObjects(
        std::vector<PreparedObject>& objects,
        std::vector<std::pair<TenantId, route::ObjectRef>>& installed,
        const std::unordered_map<std::string, OrphanedSegment*>&
            orphan_by_alias);

    // Shared lookup path for ExistKey/ProbeKey (and their batch variants).
    // When grant_lease is false, the check acquires no read lease and is a
    // point-in-time existence probe only.
    auto ExistKeyImpl(const std::string& key, const TenantId& tenant_id,
                      bool grant_lease) -> tl::expected<bool, ErrorCode>;

    // Shared body for EvictDiskReplica and EvictDiskReplicaIfCurrent. When
    // expected_replica_id is set, the eviction runs only if a matching
    // replica with that id is still present under the key's write lock;
    // otherwise the record is left untouched and false is returned.
    auto EvictDiskReplicaImpl(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id,
                              ReplicaType replica_type,
                              const ReplicaID* expected_replica_id)
        -> tl::expected<bool, ErrorCode>;
    std::vector<tl::expected<bool, ErrorCode>> BatchExistKeyImpl(
        const std::vector<std::string>& keys, const TenantId& tenant_id,
        bool grant_lease);

    // One pool-wide round of memory eviction (see eviction::Evictor), after
    // the housekeeping that frees expired writes and deferred releases. Each
    // namespace gives up `evict_ratio_target` of the objects its eviction
    // index filed, oldest lease first, soft-pinned objects only when
    // allow_evict_soft_pinned_objects_ is set and only up to
    // `evict_ratio_lowerbound`. It consumes the allocation-pressure signal and
    // raises it again when the round could free nothing that was there to
    // free.
    // Async offload-on-evict: `watermark_pressure` (usage past the trigger's
    // force_evict line) lets force_evict drop what it cannot queue, as an
    // allocation failure does; `queue_offloads` false (while waiting for
    // landings) frees only what is already on disk.
    struct BatchEvictResult {
        // Memory went back to the allocator in the round itself, not once an
        // offload lands or an OpLog record is durable.
        bool freed_memory = false;
        // The round released or queued anything, or released replicas
        // whose release was deferred.
        bool made_progress = false;
    };
    BatchEvictResult BatchEvict(double evict_ratio_target,
                                double evict_ratio_lowerbound,
                                bool watermark_pressure = false,
                                bool queue_offloads = true);
    void NoFBatchEvict(double evict_ratio_target,
                       double evict_ratio_lowerbound);
    using NamespaceEvictionResult = StoreControl::EvictionResult;
    // Evicts memory replicas of one namespace's objects, oldest lease first,
    // until `target_bytes` are freed or nothing more qualifies (see
    // eviction::Evictor); what a policy asks for through StoreControl.
    NamespaceEvictionResult EvictNamespaceMemory(const TenantId& tenant_id,
                                                 uint64_t target_bytes);

    // Caller holds the Replica owner's retaining guard.
    auto AddReplicaForRetainedClient(const UUID& client_id,
                                     const std::string& key,
                                     const TenantId& tenant_id,
                                     Replica& replica)
        -> tl::expected<bool, ErrorCode>;

    void ClearInvalidHandles();
    // Caller owns master_state_mutex_ (shared) while metadata is swept.
    void ClearInvalidHandlesLocked();
    // Clear completed LOCAL_DISK replicas owned by exactly this client during
    // explicit unmount, even if its session still retains resources.
    void ClearLocalDiskHandlesOwnedBy(const UUID& owner);
    // Walk shared by the two sweeps above; removes completed replicas
    // matching is_stale, erasing a key when no valid replica remains. Each
    // tenant is first read to pick the objects that match, and only those are
    // cleaned, each under its own write lock, since a mass client expiry marks
    // handles stale table-wide. Caller owns master_state_mutex_ (shared) while
    // metadata is swept.
    tl::expected<void, ErrorCode> ClearStaleHandles(
        const std::function<bool(const Replica&)>& is_stale);
    bool ProcessClientOffboardingJob(ClientOffboardingJob& job);
    bool AbortAffiliatedPieceWritesAndCheckProcessingLocked(
        const ClientOffboardingJob& job);
    // We need to clean up finished tasks periodically to avoid memory leak
    // And also we can add some task ttl mechanism in the future
    void RunTaskCleanupTick();
    void RunWeightReconciliationTick();
    void RunJobDispatchTick();

    // Internal data structures
    struct ObjectIdentity {
        TenantId tenant_id;
        std::string user_key;
    };

    // What the namespace policy may see and ask of this service.
    class PolicyStoreAccess final : public StoreControl {
       public:
        explicit PolicyStoreAccess(MasterService& service)
            : service_(service) {}
        void VisitNamespaces(
            const std::function<void(const TenantId&, route::ObjectRoute&)>& fn)
            override;
        size_t ObjectCount(const TenantId& tenant_id) const override;
        uint64_t AllocatableMemoryBytes() const override;
        EvictionResult EvictNamespaceMemory(const TenantId& tenant_id,
                                            uint64_t target_bytes) override;

       private:
        MasterService& service_;
    };
    PolicyStoreAccess policy_store_access_{*this};
    // Multi-tenancy, when enabled; the namespace policy below points at it.
    std::unique_ptr<TenantQuotaPolicy> tenant_quota_policy_;
    // The policy every namespace is created under; null without one. Set in
    // the constructor, before any namespace is created, and declared before
    // the namespaces so that it outlives them.
    NamespacePolicy* policy_ = nullptr;

    // Subscribes KV event state transitions to every namespace's object route.
    // Declared before `namespaces_` so it outlives every namespace.
    class KvRouteObserver final : public metadata::NamespaceObserver {
       public:
        explicit KvRouteObserver(MasterService& service) : service_(service) {}
        void OnBeforeTearDown(const TenantId& tenant_id,
                              const route::WriteGuard& guard) override {
            service_.OnKvBeforeTearDown(tenant_id, guard);
        }
        void OnWriteRelease(const TenantId& tenant_id,
                            const route::WriteGuard& guard) override {
            service_.OnKvWriteRelease(tenant_id, guard);
        }

       private:
        MasterService& service_;
    };
    KvRouteObserver kv_route_observer_{*this};

    // One namespace per tenant id written to, each owning that tenant's object
    // route; a namespace stays put once created (see NamespaceTable). When
    // soft-pinned objects may not be evicted, its eviction index files a
    // soft-pinned key no earlier than its soft pin runs out. A namespace is
    // created only as a key is, after every member is set, so the setting
    // (declared below) is in by then.
    metadata::NamespaceTable namespaces_{[this](const TenantId& tenant_id) {
        return std::make_unique<metadata::Namespace>(
            tenant_id, policy_,
            policy_ == nullptr ? nullptr
                               : policy_->OnNamespaceCreated(tenant_id),
            std::make_unique<metadata::LeaseEvictionIndex>(
                metadata::LeaseEvictionIndex::Options{
                    .defer_until_soft_pin_expiry =
                        !allow_evict_soft_pinned_objects_}),
            &kv_route_observer_);
    }};
    MasterStoreBackend weight_backend_{*this};
    tl::expected<void, ErrorCode> RemoveObject(const std::string& key,
                                               const TenantId& tenant_id,
                                               bool force,
                                               bool allow_managed_weight);
    WeightStoreManager weight_manager_{weight_backend_};

    class SoftPinDeadlineIndex {
        friend class test::MasterServiceTestPeer;

       public:
        using TimePoint = std::chrono::system_clock::time_point;

        struct Entry {
            TimePoint deadline;
            std::string scoped_key;
        };

        void Upsert(std::string scoped_key, const TimePoint& deadline);
        void Remove(const std::string& scoped_key);
        void RemoveIfMatches(const std::string& scoped_key,
                             const TimePoint& deadline);
        std::vector<Entry> PopExpired(const TimePoint& now);
        void Clear();

       private:
        struct Registration {
            TimePoint deadline;
        };

        struct EarlierDeadline {
            bool operator()(const Entry& lhs, const Entry& rhs) const {
                return lhs.deadline > rhs.deadline;
            }
        };

        static constexpr size_t kMinCompactionThreshold = 4096;
        static constexpr size_t kCompactionRatio = 2;

        void MaybeCompactLocked() REQUIRES(mutex_);

        mutable std::mutex mutex_;
        std::priority_queue<Entry, std::vector<Entry>, EarlierDeadline> heap_
            GUARDED_BY(mutex_);
        std::unordered_map<std::string, Registration> registrations_
            GUARDED_BY(mutex_);
    };

    mutable SoftPinDeadlineIndex soft_pin_deadline_index_;

    static bool HasCompletedMemoryCacheReplica(const ObjectMetadata& metadata);
    static bool HasCompletedDiskCacheReplica(const ObjectMetadata& metadata);
    static void SyncCacheTotalAccounting(ObjectMetadata& metadata);
    static void AccountCacheTotalRemoval(ObjectMetadata& metadata);
    std::vector<Replica> PopReplicasWithCacheTotalAccounting(
        ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& pred_fn);
    std::vector<Replica> PopReplicasWithCacheTotalAccounting(
        ObjectMetadata& metadata);
    class MetadataAccessorRW;
    tl::expected<void, ErrorCode> JournalLocalDiskBucketEviction(
        std::deque<MetadataAccessorRW>& victims,
        const std::function<bool(const Replica&)>& target,
        std::vector<std::vector<ReplicaID>> removed_ids);
    size_t EraseReplicasWithCacheTotalAccounting(
        MetadataAccessorRW& accessor,
        const std::function<bool(const Replica&)>& pred_fn,
        std::vector<ReplicaID>* erased_replica_ids = nullptr);

    static ObjectIdentity MakeObjectIdentity(const std::string& user_key,
                                             TenantId tenant_id) {
        return {std::move(tenant_id), user_key};
    }
    const TenantId& ResolveRequestTenantId(const TenantId& tenant_id) const;
    ObjectIdentity MakeObjectIdentityForRequest(
        const std::string& user_key, const TenantId& tenant_id) const;
    tl::expected<TenantId, ErrorCode> ResolveTenantIdForWrite(
        const TenantId& tenant_id) const;
    bool IsTenantRegistered(const TenantId& tenant_id) const;

    // Reads the member keys registered for `group_id` in the tenant's route;
    // empty if the tenant or the group is unregistered.
    std::vector<std::string> GetGroupMemberKeys(
        const TenantId& tenant_id, const std::string& group_id) const;

    // Takes the memory replicas off the named members of a managed weight
    // revision's group that hold a readable cold replica, the way memory
    // eviction does, except that a hard pin does not keep them.
    void EvictManagedWeightMembersToCold(
        const WeightRevisionMetadata& metadata,
        const std::vector<std::string>& member_keys);
    bool QueueManagedWeightMemberOffload(const WeightRevisionMetadata& metadata,
                                         const std::string& member_key);

    void ReleaseLocalDiskUsage(std::span<const Replica> replicas);
    // How an erase is published to KV-event subscribers: as the object's
    // removal, or, when an upsert replaces it under the same lock, as the
    // state the replacement starts from.
    enum class EraseMode {
        kFull,
        kReplace,
    };
    // The memory every segment mounted on this service adds up to,
    // saturating at the 64-bit range; what tenant quotas are carved from.
    uint64_t AllocatableMemoryBytes();
    // Restore: lets the namespace policy rebuild what it derives from the
    // restored metadata.
    void NotifyPolicyRestored();
    // A segment came or went: lets the namespace policy re-derive what it
    // carves from the allocatable memory.
    void NotifyPolicyCapacityChanged();
    // Erases the object `hold` holds in `ns` and every record that hangs off
    // its key, under that key's lock: the tasks in flight on it, its replicas'
    // resources and its KV events. The key stays held, so the caller may
    // publish a replacement.
    void EraseMetadata(metadata::Namespace& ns, const route::WriteGuard& hold,
                       EraseMode erase_mode = EraseMode::kFull);
    void FinalizeRemovedReplicasAfterDurable(
        const OpLogEntry& durable_entry,
        const std::vector<ReplicaID>& replica_ids);
    // The durable finalizers of a decision taken under a key's lock that was
    // let go of before the OpLog entry became durable. Those that name the
    // object by `ObjectRef` act only on that same publication, so a same-key
    // recreate that landed meanwhile is left alone.
    void FinalizeMetadataEraseAfterDurable(route::ObjectRef object,
                                           const TenantId& tenant_id);
    void FinalizeExpiredProcessingReplicasAfterDurable(
        route::ObjectRef object, const OpLogEntry& durable_entry,
        const std::chrono::system_clock::time_point& ttl);
    void FinalizeExpiredReplicationTaskAfterDurable(
        const OpLogEntry& durable_entry, ReplicaID source_id,
        const std::vector<ReplicaID>& target_ids,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch,
        const std::chrono::system_clock::time_point& ttl);
    struct StaleHandleCleanupPlan {
        std::vector<ReplicaID> removed_ids;
        bool would_invalidate{false};
    };
    // Whether a replica's handle is dead, or the client that owns its local
    // disk entry no longer holds it. A dropped handle is not stale: the segment
    // is only waiting for its owner to come back.
    static bool IsStaleReplicaHandle(const Replica& replica);
    StaleHandleCleanupPlan BuildStaleHandleCleanupPlan(
        const ObjectMetadata& metadata) const;
    StaleHandleCleanupPlan BuildStaleHandleCleanupPlan(
        const ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& is_stale) const;
    tl::expected<void, ErrorCode> PersistStaleHandleCleanupForHA(
        const std::string& why, const TenantId& tenant_id,
        const std::string& key, ObjectMetadata& metadata,
        const StaleHandleCleanupPlan& plan);
    // Removes the object under HA with the oplog on: marks its completed
    // replicas removed and queues a REMOVE whose durable callback drops them,
    // and the object with them.
    tl::expected<void, ErrorCode> MarkRemovedAndPersist(
        const TenantId& tenant_id, const std::string& key,
        ObjectMetadata& metadata);
    // Returns why a remove may not take the object, or nothing if it may: its
    // lease is still held (unless `force`), a replica is incomplete, or a
    // replication task reads it.
    static tl::expected<void, ErrorCode> CheckRemovable(
        const ObjectMetadata& metadata, const route::ObjectState& state,
        bool force, std::chrono::system_clock::time_point now);
    struct RemoveResult {
        long removed_count{0};
        int64_t freed_bytes{0};
        // Whether the walk reached any object, and whether it left any
        // behind (not removable, or its removal could not be queued).
        bool saw_object{false};
        bool skipped_object{false};
        ErrorCode first_persist_error{ErrorCode::OK};
    };
    // Removes each of the tenant's objects whose key `matches_key` accepts
    // (every key, if unset), excluding managed weights and objects that
    // CheckRemovable refuses.
    RemoveResult RemoveTenantObjects(
        const TenantId& tenant_id, bool force,
        std::chrono::system_clock::time_point now,
        const std::function<bool(const std::string& key)>& matches_key);
    static void ApplySoftPinMetricDelta(int metric_delta);
    KVCacheEvictControl KindEvictControl(const ObjectMetadata& metadata) const {
        return metadata.data_type == ObjectDataType::KVCACHE
                   ? kv_cache_kind_policy_.ControlFor(metadata.kv_cache_kind)
                   : KVCacheEvictControl::NORMAL;
    }
    void ApplySoftPinEvaluation(
        const metadata::ObjectView& object,
        const ObjectMetadata::SoftPinEvaluation& result) const;
    bool IsSoftPinActive(
        const metadata::ObjectView& object,
        const std::chrono::system_clock::time_point& now) const;
    void CleanupExpiredSoftPins(
        const std::chrono::system_clock::time_point& now);
    auto ResolveSoftPinRequest(const ReplicateConfig& config) const
        -> tl::expected<ResolvedSoftPinRequest, ErrorCode>;

    // Helper to clean up stale handles pointing to unmounted segments
    // or local_disk replicas whose owner client no longer retains resources.
    bool CleanupStaleHandles(MetadataAccessorRW& accessor);
    // Predicate form, so the owner-targeted LOCAL_DISK sweep can reuse the
    // accounting (promotion-task cancellation) instead of
    // duplicating it.
    bool CleanupStaleHandles(
        MetadataAccessorRW& accessor,
        const std::function<bool(const Replica&)>& is_stale);

    // True when client_id currently has a LOCAL_DISK registration.
    // Momentarily takes the LocalSsdManager registry lock, so callers must not
    // hold it; call before taking a key's lock. Callers that need the
    // answer to stay true across a later metadata write must hold
    // master_state_mutex_ (shared) and
    // local_ssd_mount_lock_.LockShared(client_id) across both --
    // UnmountLocalDiskSegment deregisters the client under
    // local_ssd_mount_lock_.LockExclusive(client_id), so the check and the
    // write cannot straddle a deregistration.
    bool HasMountedLocalDiskSegment(const UUID& client_id);

    // Internal write-admission error carrying optional DFS bucket exhaustion
    // context so AdmitWithDfsRecovery can reclaim after releasing key locks.
    struct AllocationError {
        ErrorCode code{ErrorCode::OK};
        std::optional<uint64_t> dfs_exhaustion_epoch;

        constexpr AllocationError(
            ErrorCode c, std::optional<uint64_t> epoch = std::nullopt) noexcept
            : code(c), dfs_exhaustion_epoch(epoch) {}
        constexpr AllocationError(const DfsManager::AllocateError& err) noexcept
            : code(err.code), dfs_exhaustion_epoch(err.exhaustion_epoch) {}
    };

    // Allocate the physical replicas without changing object metadata.  This
    // is used by leased upserts to prove that replacement storage is available
    // before the old metadata is removed.
    auto AllocateReplicas(const std::string& key, uint64_t value_length,
                          const ReplicateConfig& config,
                          const std::string& writer_host_id,
                          bool require_exact_memory_replicas = false)
        -> tl::expected<std::vector<Replica>, AllocationError>;

    // Publishes a new object under the key `accessor` holds, which must hold
    // none.
    auto InsertMetadata(MetadataAccessorRW& accessor, const UUID& client_id,
                        uint64_t value_length, const ReplicateConfig& config,
                        const std::string& group_id,
                        const std::string& residency_affinity_id,
                        const std::chrono::system_clock::time_point& now,
                        const ResolvedSoftPinRequest& soft_pin_request,
                        std::vector<Replica>&& replicas,
                        std::optional<std::chrono::system_clock::time_point>
                            committed_soft_pin_timeout = std::nullopt,
                        size_t part_count = 1, size_t part_index = 0)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    // Helper: allocate replicas, publish the object under the key `accessor`
    // holds, which must hold none, and return descriptor list.  Shared by
    // PutStart and UpsertStart.
    auto AllocateAndInsertMetadata(
        MetadataAccessorRW& accessor, const UUID& client_id,
        uint64_t value_length, const ReplicateConfig& config,
        const std::string& writer_host_id, const std::string& group_id,
        const std::string& residency_affinity_id,
        const std::chrono::system_clock::time_point& now,
        const ResolvedSoftPinRequest& soft_pin_request,
        std::optional<std::chrono::system_clock::time_point>
            committed_soft_pin_timeout = std::nullopt,
        size_t part_count = 1, size_t part_index = 0)
        -> tl::expected<std::vector<Replica::Descriptor>, AllocationError>;

    // What PutStart and UpsertStart settle before they take the key.
    struct WriteStartPlan {
        ResolvedSoftPinRequest soft_pin_request;
        // The writer's host, for same-node placement; empty when unused.
        std::string writer_host_id;
        std::string group_id;
        std::string residency_affinity_id;
    };

    // One part's write, with the key held and the tenant admitted. The batch
    // call cleans the key's stale handles once and reaches this for every part
    // of it, so many parts of one object cost one visit to its shard.
    auto PutStartLocked(MetadataAccessorRW& accessor,
                        const WriteStartPlan& plan, const UUID& client_id,
                        const std::string& key, uint64_t slice_length,
                        const ReplicateConfig& config, uint32_t part_index,
                        uint32_t part_count,
                        std::chrono::system_clock::time_point now)
        -> tl::expected<std::vector<Replica::Descriptor>, AllocationError>;

    // One part's End, with the key held: that part's replicas become complete
    // and its write closes. `held_import_write` takes the group's import write
    // guard so that it outlives the object-level End, whose durable record is
    // the write the guard covers.
    auto PutEndPartLocked(
        MetadataAccessorRW& accessor, const UUID& client_id,
        const ObjectMeta& object_meta, ReplicaType replica_type,
        uint32_t part_index, std::optional<std::vector<ReplicaID>> replica_ids,
        std::optional<WeightStoreManager::ImportWriteGuard>* held_import_write,
        std::optional<ReplicaID> cold_reservation = std::nullopt)
        -> tl::expected<void, ErrorCode>;

    // What the object as a whole owes the Ends just run, asked once per object:
    // the tenant settlement, the cache totals, the offload queue, the
    // readability transition and the durable record. `readable_before` and the
    // medium snapshot are what the object said before them.
    auto PutEndObjectLocked(MetadataAccessorRW& accessor,
                            ReplicaType replica_type, bool readable_before)
        -> tl::expected<void, ErrorCode>;

    // One part's Revoke, with the key held: the replicas that part's write
    // handed out go. The answer says whether the object-level step is still
    // owed, which the durable path settles in its finalize callback.
    auto PutRevokePartLocked(MetadataAccessorRW& accessor,
                             const UUID& client_id, const std::string& key,
                             ReplicaType replica_type, uint32_t part_index,
                             std::optional<std::vector<ReplicaID>> replica_ids,
                             uint64_t expected_shared_allocation_id = 0)
        -> tl::expected<bool, ErrorCode>;

    // What the object as a whole owes the Revokes just run: it goes when they
    // were its last usable replicas; otherwise the medium change follows what
    // is left.
    auto PutRevokeObjectLocked(MetadataAccessorRW& accessor)
        -> tl::expected<void, ErrorCode>;

    // A batch indexes every per-item list by the item, so a list of another
    // length is refused outright rather than read as a default for the items it
    // does not cover, and a list the call does not carry has no length to
    // answer for. `call` names the caller in the log.
    bool BatchListsDifferInLength(
        const char* call, size_t count,
        std::initializer_list<std::pair<const char*, std::optional<size_t>>>
            lists) const;

    // Hand part `part_index` the content produced by one write: take the
    // replicas the caller allocated and record the soft-pin action it asked
    // for. The replicas are freed here when the write cannot be opened.
    auto OpenPartWrite(
        MetadataAccessorRW& accessor, const UUID& client_id, uint64_t length,
        size_t part_index, const std::string& session_id,
        const ResolvedSoftPinRequest& soft_pin_request,
        std::vector<Replica>&& replicas,
        const std::optional<std::chrono::system_clock::time_point>&
            committed_soft_pin_timeout,
        std::chrono::system_clock::time_point now)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    // Empty a part whose write went silent: what that write handed out goes to
    // the quarantine for one release timeout, in case the writer that received
    // it still streams into it, and the object's durable record is brought up
    // to date with the part emptied.
    tl::expected<void, ErrorCode> DiscardStalePartWrite(
        MetadataAccessorRW& accessor, size_t part_index,
        std::chrono::system_clock::time_point release_deadline);

    // PiecePut write lifecycle helpers. Active assembly state lives in
    // ObjectState::piece_write under the key write guard while
    // ObjectState::is_processing is true.
    bool IsProcessingWriteExpired(
        const std::chrono::system_clock::time_point& put_start_time,
        const std::chrono::system_clock::time_point& now) const noexcept;
    void DiscardProcessingReplicasLocked(
        MetadataAccessorRW& accessor,
        std::chrono::system_clock::time_point release_deadline);
    void RecordAbortedPieceWriteLocked(
        MetadataAccessorRW& accessor, ErrorCode reason,
        std::chrono::system_clock::time_point now);
    void AbortPieceWriteLocked(
        MetadataAccessorRW& accessor,
        std::chrono::system_clock::time_point release_deadline,
        std::optional<ErrorCode> abort_reason = std::nullopt);
    void PublishPieceWriteLocked(
        MetadataAccessorRW& accessor,
        const std::chrono::system_clock::time_point& now);
    auto BeginPieceWriteLocked(MetadataAccessorRW& accessor,
                               const UUID& client_id,
                               const PiecePutStartItem& item,
                               const ReplicateConfig& config,
                               const WriteStartPlan& plan,
                               const PieceWriteSpec& spec,
                               const std::chrono::system_clock::time_point& now)
        -> tl::expected<PieceWriteState*, ErrorCode>;
    auto StartPiecePut(const UUID& client_id, const PiecePutStartItem& item,
                       const ReplicateConfig& config, const TenantId& tenant_id)
        -> tl::expected<PiecePutStartResponse, ErrorCode>;
    auto FinishPiecePut(const UUID& client_id,
                        const PiecePutFinishRequest& request,
                        const TenantId& tenant_id)
        -> tl::expected<void, ErrorCode>;
    void DiscardExpiredProcessingObjectLocked(MetadataAccessorRW& accessor);
    void FinishWritePublicationLocked(MetadataAccessorRW& accessor,
                                      ReplicaType replica_type);
    // The checks and setup PutStart and UpsertStart share before they take the
    // key: validates `config` for a write of `slice_length` bytes, records the
    // client's host, resolves the soft pin, the writer's host and the group,
    // and refuses a tenant that is not registered. `action` names the caller
    // in the log.
    auto PrepareWriteStart(const UUID& client_id, const std::string& key,
                           const TenantId& tenant_id, uint64_t slice_length,
                           const ReplicateConfig& config,
                           std::string_view action, uint32_t part_index = 0,
                           uint32_t part_count = 1)
        -> tl::expected<WriteStartPlan, ErrorCode>;
    // A write's first step under the key: drops the held object's stale
    // replica handles and, without the oplog, the object itself when none is
    // left. With the oplog the cleanup is only queued and the write is refused
    // with OBJECT_ALREADY_EXISTS.
    auto CleanupStaleBeforeWrite(const char* why, MetadataAccessorRW& accessor)
        -> tl::expected<void, ErrorCode>;
    // Runs a write's admission, which reports a DFS bucket exhaustion reclaim
    // epoch if bucket allocation hits NO_AVAILABLE_HANDLE. Only then is the
    // admission retried after DfsManager::TryReclaimOnExhaustion() releases key
    // locks and reclaims one frozen bucket via single-flight recovery. Each
    // attempt takes the key afresh, since recovery evicts other keys.
    template <typename Admit>
    auto AdmitWithDfsRecovery(const ReplicateConfig& config, const Admit& admit)
        -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

    // Discards the namespace's expired processing replicas and expired tasks.
    uint64_t DiscardExpiredProcessingReplicas(
        const metadata::Namespace& ns,
        const std::chrono::system_clock::time_point& now);
    StorageEvictionHost MakeStorageEvictionHost();
    void ConfigureKvcsForTesting(std::unique_ptr<KvcsCapacityProvider> provider,
                                 bool eviction_enabled, double high_watermark,
                                 double low_watermark);
    void InitDfsAllocatorFromEnvironment(const MasterServiceConfig& config);
    /**
     * @brief Helper to release space of expired discarded replicas.
     * @return Number of released objects that have memory replicas
     */
    uint64_t ReleaseExpiredDiscardedReplicas(
        const std::chrono::system_clock::time_point& now);

    // Eviction thread function
    void EvictionThreadFunc();
    // Async offload-on-evict: the eviction thread's memory round, held back
    // while the coordinator backs off (kBackoff); see
    // MemoryEviction::RunAsyncRound for the rest.
    enum class AsyncEvictionTick : uint8_t {
        kIdle,
        kRan,
        kNoRoom,
        kWaitForLandings,
        kBackoff,
    };
    AsyncEvictionTick RunAsyncMemoryEviction();
    // Async: when the eviction thread last swept what expired, all of it
    // (DiscardExpired) or the offloads alone (EndExpiredOffloads).
    struct AsyncSweeps {
        std::chrono::system_clock::time_point all;
        std::chrono::system_clock::time_point offloads;
    };
    // Async: how often, at most, a tick that runs no round ends the offloads
    // that expired.
    static constexpr std::chrono::seconds kOffloadReapInterval{1};
    // Async: the eviction thread's memory tick at `now`. A round
    // (RunAsyncMemoryEviction) sweeps what expired itself (BatchEvict); a
    // tick that runs none (idle, no room, backoff) sweeps everything once
    // put_start_release_timeout_sec_ has passed since the last sweep, and
    // the offloads every kOffloadReapInterval: a copy no report ends holds
    // its owner's room, so it ends by its deadline, not up to a timeout
    // later.
    AsyncEvictionTick RunAsyncEvictionTick(
        std::chrono::system_clock::time_point now, AsyncSweeps& swept);
    // Discards the expired writes and tasks of every namespace, releases the
    // discarded replicas due and ends the expired offloads.
    void DiscardExpired(std::chrono::system_clock::time_point now);
    // The evictor memory eviction runs (BatchEvict, EvictNamespaceMemory),
    // and the coordinator that paces its rounds.
    eviction::Evictor& memory_evictor();
    eviction::EvictionCoordinator& memory_coordinator();
    // Async: the copies one owner may have in flight.
    size_t offload_owner_room() const;
    // Async: sets the offload_evict gauges from the copies in flight.
    void PublishOffloadEvictGauges();
    // Async, under the key's lock, as the object (or the replica the copy
    // reads) goes: cancels a copy still queued, or, when a store already
    // took it, hands its source replica to the copies in flight
    // (LocalSsdTaskDispatcher::DetachOffloadSource), so its memory is not
    // reused while a store reads it. Either way the task goes.
    void DetachOrCancelOffload(ObjectMetadata& metadata,
                               route::ObjectState& state,
                               const ObjectIdentity& object_id);
    // Under master_state_mutex_: the tracked offloads in `ended` ended
    // without a report (their client went, or they expired); each takes its
    // client off its task, and the task goes with its last one.
    void EndOffloads(
        const std::vector<LocalSsdTaskDispatcher::EndedOffload>& ended);
    // Async, under master_state_mutex_: ends the tracked offloads no report
    // ended by their deadline (EndOffloads). Returns how many.
    size_t EndExpiredOffloads(std::chrono::system_clock::time_point now);

    struct LocalSsdUnregisterResult {
        int64_t reported_capacity = 0;
        std::vector<LocalSsdTaskDispatcher::EndedOffload> ended_offloads;
    };
    // Caller holds master_state_mutex_ (shared or unique). Atomically
    // registers/unregisters a client across LocalSsdManager and
    // LocalSsdTaskDispatcher under local_ssd_mount_lock_.LockExclusive.
    void RegisterLocalSsdClient(const UUID& client_id, bool enable_offloading,
                                const std::string& write_endpoint);
    std::optional<LocalSsdUnregisterResult> UnregisterLocalSsdClient(
        const UUID& client_id);
    TimerScheduler::Duration RunNofHeartbeatTick();
    bool TryUnmountNoFSegmentByHeartbeat(
        const MountedNoFSegmentSnapshot& snapshot,
        const std::string& error_reason);
    bool ProbeNoFSegment(const std::string& te_endpoint,
                         std::string* error_reason);

    // Pushes an offload mirror for `replica` onto its host client's LocalSSD
    // mailbox. When `mirror_clients` is non-null, the destination client is
    // appended to it on success. With `tracked` (async offload-on-evict),
    // the copy is tracked in flight with those options, and its token
    // returned; otherwise 0.
    tl::expected<uint64_t, ErrorCode> PushOffloadingQueue(
        const ObjectIdentity& object_id, Replica& replica,
        std::vector<UUID>* mirror_clients = nullptr,
        const OffloadEnqueueOptions* tracked = nullptr,
        bool managed_weight = false);
    // Async offload-on-evict: how a copy outside eviction (a managed weight
    // member's move) is tracked: its source is kept for it if its object
    // goes, but it takes no eviction room.
    OffloadEnqueueOptions TrackedOffloadOptions() const;

    // Cancels the offload task on `object_id`, dropping the task marker
    // (releasing its source ReplicaPin) along with its mirrors. Returns false
    // without touching the task if any mirror has already been drained by a
    // store worker.
    bool CancelQueuedOffloadTask(route::ObjectState& state,
                                 const ObjectIdentity& object_id);

    auto UnmountSegmentImpl(
        const UUID& segment_id, const UUID& client_id,
        std::optional<uint64_t> expected_graceful_generation)
        -> tl::expected<void, ErrorCode>;
    auto CompleteGracefulUnmount(const UUID& segment_id, const UUID& client_id,
                                 uint64_t generation)
        -> tl::expected<void, ErrorCode>;

    struct GracefulUnmountRecord {
        UUID segment_id;
        UUID client_id;
        uint64_t generation{0};
    };

    void StartReplicaCleanupWorker();
    void StopReplicaCleanupWorker();
    void ScheduleReplicaCleanup();

    TimerScheduler graceful_unmount_scheduler_{1};
    DeadlineQueue<GracefulUnmountRecord> graceful_unmount_deadlines_;
    TimerScheduler replica_cleanup_scheduler_{1};
    TimerScheduler::TimerPtr replica_cleanup_timer_;
    const bool enable_async_segment_cleanup_;

    /**
     * @brief Mirror of PushOffloadingQueue for promotion-on-hit. Inserts an
     * task into the holder client's LocalSSD mailbox.
     * Caller is responsible for refcnt-pinning the source replica and
     * recording the task on the object.
     */
    tl::expected<void, ErrorCode> PushPromotionQueue(
        const ObjectIdentity& object_id, Replica& source_replica);

    /**
     * @brief Helper invoked from GetReplicaList when an only-LOCAL_DISK key is
     * observed. Applies the gating chain (frequency / watermark / dedup /
     * cap), refcnt-pins the source LOCAL_DISK replica, records a
     * PromotionTask, and pushes onto the holder client's LocalSSD mailbox.
     * Acquires its own RW accessor; safe to call after
     * GetReplicaList's RO accessor has been released.
     */
    PromotionQueueResult TryPushPromotionQueue(const ObjectIdentity& object_id,
                                               bool record_candidate = true,
                                               bool force = false);
    void EraseCandidate(const ObjectIdentity& object_id);
    void BackoffCandidate(const ObjectIdentity& object_id,
                          PromotionQueueResult result);
    size_t RunPromotionCandidateRetry();

    // Erase the object's in-flight PromotionTask and decrement the
    // cluster-wide in-flight counter. Safe no-op if no task exists.
    void ErasePromotionTaskIfPresent(route::ObjectState& state)
        NO_THREAD_SAFETY_ANALYSIS {
        if (state.promotion_task()) {
            state.ClearPromotionTask();
            promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
            MasterMetricManager::instance().dec_promotion_in_flight();
            MasterMetricManager::instance().inc_promotion_cancelled();
        }
    }
    void CancelPromotionTaskForRemovedReplicas(
        MetadataAccessorRW& accessor,
        const std::vector<ReplicaID>& removed_replica_ids)
        NO_THREAD_SAFETY_ANALYSIS;

    // Lease related members
    const uint64_t default_kv_lease_ttl_;     // in milliseconds
    const uint64_t default_kv_soft_pin_ttl_;  // in milliseconds
    const uint64_t max_kv_soft_pin_ttl_;      // in milliseconds
    const bool allow_evict_soft_pinned_objects_;
    const KVCacheKindPolicy kv_cache_kind_policy_;

    // Eviction related members
    std::atomic<bool> need_mem_eviction_{
        false};  // Set to trigger memory eviction when allocation fails
    std::atomic<bool> need_nof_eviction_{
        false};  // Set to trigger NoF eviction when allocation fails
    const double eviction_ratio_;                     // in range [0.0, 1.0]
    const double eviction_high_watermark_ratio_;      // in range [0.0, 1.0]
    const double nof_eviction_ratio_;                 // in range [0.0, 1.0]
    const double nof_eviction_high_watermark_ratio_;  // in range [0.0, 1.0]

    // Memory eviction (see eviction::Evictor) and what it is built from: the
    // policy, the reclaimer the HA and offload settings call for, and the
    // observers. Built once the settings are read, before the eviction thread
    // starts.
    struct MemoryEviction;
    std::unique_ptr<MemoryEviction> memory_eviction_;

    // Eviction thread related members
    std::thread eviction_thread_;
    std::atomic<bool> eviction_running_{false};
    static constexpr uint64_t kEvictionThreadSleepMs =
        10;  // 10 ms sleep between eviction checks

    SharedNvmeKvIdAllocator shared_kv_id_allocator_;

    // Shared lightweight periodic timers (drain dispatch + task cleanup)
    // and isolated blocking-capable periodic timers.
    static constexpr uint64_t kTaskCleanupThreadSleepMs =
        30000;  // 30000 ms sleep between task cleanup checks
    TimerScheduler periodic_scheduler_{1};
    TimerScheduler::TimerPtr task_cleanup_timer_;
    TimerScheduler weight_reconciliation_scheduler_{1};
    TimerScheduler::TimerPtr weight_reconciliation_timer_;

    // Helper class for accessing metadata with automatic locking and cleanup
    //
    // Resolves the namespace of `object_id` and write-holds the key for the
    // accessor's scope. A thread holds one key at a time, so nothing in the
    // accessor's scope may reach another key through another accessor.
    class MetadataAccessorRW {
       public:
        struct AsIs {};
        // Holds the key only while it holds an object, leaving it as the store
        // holds it: dead replica handles are swept by the cleanup worker, not
        // here, because the sweep needs the shard's generation to advance for
        // every writer that lost one.
        MetadataAccessorRW(MasterService* service, ObjectIdentity object_id,
                           AsIs = {})
            : service_(service),
              ns_(service_->namespaces_.Lookup(object_id.tenant_id)),
              guard_(ns_ == nullptr ? std::optional<route::WriteGuard>()
                                    : ns_->objects.Write(object_id.user_key)) {}

        struct CreateKey {
            // Sweep the dead replica handles of an object already published
            // before the caller judges it.
            bool cleanup_invalid = true;
        };
        // Holds the key whether or not it holds an object, creating the
        // namespace if needed, so the caller can publish one under it.
        MetadataAccessorRW(MasterService* service,
                           const ObjectIdentity& object_id, CreateKey options)
            : service_(service),
              ns_(&service_->namespaces_.GetOrCreate(object_id.tenant_id)),
              guard_(ns_->objects.WriteKey(object_id.user_key)) {
            if (options.cleanup_invalid && IsPublished()) {
                service_->CleanupInvalidMemoryReplicas(*this);
            }
        }

        // Holds the key only while `ref` is still its current publication: a
        // key republished since `ref` was taken, or emptied, is not held.
        MetadataAccessorRW(MasterService* service, const TenantId& tenant_id,
                           const route::ObjectRef& ref)
            : service_(service),
              ns_(service_->namespaces_.Lookup(tenant_id)),
              guard_(ns_ == nullptr ? std::optional<route::WriteGuard>()
                                    : ns_->objects.Write(ref)) {}

        // Adopt the key already locked by the bucket's preflight.
        MetadataAccessorRW(MasterService* service, metadata::Namespace& ns,
                           route::WriteGuard&& guard)
            : service_(service), ns_(&ns), guard_(std::move(guard)) {}
        MetadataAccessorRW(const MetadataAccessorRW&) = delete;
        MetadataAccessorRW& operator=(const MetadataAccessorRW&) = delete;

        // Check if metadata exists
        bool Exists() const {
            return IsPublished() && guard_->metadata().IsValid();
        }

        // Holds an object, whether or not a replica is still valid.
        bool IsPublished() const {
            return guard_.has_value() && guard_->has_object();
        }

        // Whether a write of this object is still unfinished: a part it
        // opened still holds a replica its writer has not ended.
        bool InProcessing() const {
            return IsPublished() && guard_->metadata().HasWriteInFlight();
        }

        PieceWriteState* GetPieceWrite() {
            return IsPublished() ? guard_->state().piece_write() : nullptr;
        }

        bool HasReplicationTask() const {
            return IsPublished() && guard_->state().replication_task();
        }

        // The held key and its tenant; only while a key is held.
        const std::string& GetKey() const { return guard_->key(); }
        const TenantId& GetTenantId() const { return ns_->id(); }
        // The held publication; like `Get()`, only while one is held.
        route::ObjectRef GetRef() const { return guard_->ref(); }
        // Bound read-only view of the held publication (only call when
        // IsPublished()). Deleted on rvalues so a view cannot outlive a
        // temporary accessor.
        [[nodiscard]] metadata::ObjectView View() const& {
            assert(IsPublished());
            return ns_->View(*guard_);
        }
        metadata::ObjectView View() const&& = delete;

        // The namespace policy's say on the held key taking `bytes` more
        // memory, asked before it is allocated; zero bytes asks only whether
        // the namespace admits writes. Only while a key is held. A caller that
        // fails after growing needs no rollback: releasing the key settles the
        // account to what the object holds then, which gives the growth back.
        [[nodiscard]] tl::expected<void, ErrorCode> Grow(uint64_t bytes) const {
            return ns_->Grow(*guard_, bytes);
        }

        // Tells the namespace policy the held object is about to be replaced
        // under this same lock (see NamespacePolicy::OnReplace).
        void BeforeReplace() const { ns_->BeforeReplace(*guard_); }

        // Get metadata (only call when IsPublished() is true)
        ObjectMetadata& Get() { return guard_->metadata(); }

        // The held key's guard and namespace, for eviction's index and
        // reclaimers (only call when IsPublished() is true).
        const route::WriteGuard& Guard() const { return *guard_; }
        metadata::Namespace& Ns() const { return *ns_; }

        // The tasks in flight for the object (only call when IsPublished()
        // is true)
        route::ObjectState& GetState() { return guard_->state(); }

        ReplicationTask& GetReplicationTask() {
            return *guard_->state().replication_task();
        }

        // Publishes an object under the held key, which must hold none:
        // builds its metadata in place from `metadata_args`, ObjectMetadata's
        // constructor arguments, with an empty state, and wires a grouped
        // object to its group's shared lease. Only a CreateKey accessor holds
        // a key with no object. Returns the new publication's generation.
        template <typename... Args>
        route::Generation Publish(Args&&... metadata_args) {
            assert(guard_.has_value() && !guard_->has_object());
            return guard_->Publish(std::forward<Args>(metadata_args)...);
        }

        // Erases the held object and everything keyed to it; the key stays
        // held, so the caller may publish a replacement under it.
        void Erase(EraseMode erase_mode = EraseMode::kFull) {
            service_->EraseMetadata(*ns_, *guard_, erase_mode);
        }

        void EraseFromProcessing() {
            if (IsPublished()) {
                guard_->state().ClearPieceWrite();
            }
        }

        void EraseReplicationTask() {
            if (IsPublished()) {
                guard_->state().ClearReplicationTask();
            }
        }

       private:
        MasterService* service_;
        // Null when the namespace does not exist; a namespace stays put once
        // created, so the pointer outlives the guard.
        metadata::Namespace* ns_;
        std::optional<route::WriteGuard> guard_;
    };

    class MetadataAccessorRO {
       public:
        // Reads the object without copying its identity, which a batch read
        // would otherwise pay for once per key.
        MetadataAccessorRO(const MasterService* service,
                           const TenantId& tenant_id,
                           const std::string& user_key)
            : ns_(service->namespaces_.Lookup(tenant_id)),
              guard_(Hold(ns_, user_key)) {}
        MetadataAccessorRO(const MasterService* service,
                           const ObjectIdentity& object_id)
            : MetadataAccessorRO(service, object_id.tenant_id,
                                 object_id.user_key) {}
        MetadataAccessorRO(const MetadataAccessorRO&) = delete;
        MetadataAccessorRO& operator=(const MetadataAccessorRO&) = delete;

        // Check if metadata exists
        bool Exists() const {
            return IsPublished() && guard_->metadata().IsValid();
        }

        // Holds an object, whether or not a replica is still valid.
        bool IsPublished() const { return guard_.has_value(); }

        route::Generation Generation() const { return guard_->generation(); }

        // Whether a write of this object is still unfinished: a part it
        // opened still holds a replica its writer has not ended.
        bool InProcessing() const {
            return IsPublished() && guard_->metadata().HasWriteInFlight();
        }

        // The held key and its tenant (only call when IsPublished() is true).
        const std::string& GetKey() const { return guard_->key(); }
        const TenantId& GetTenantId() const { return ns_->id(); }
        // Bound read-only view of the held publication (only call when
        // IsPublished()). Deleted on rvalues so a view cannot outlive a
        // temporary accessor.
        [[nodiscard]] metadata::ObjectView View() const& {
            assert(IsPublished());
            return ns_->View(*guard_);
        }
        metadata::ObjectView View() const&& = delete;

        // Get metadata (only call when Exists() is true)
        const ObjectMetadata& Get() const { return guard_->metadata(); }

        // The tasks in flight for the object (only call when IsPublished()
        // is true)
        const route::ObjectState& GetState() const { return guard_->state(); }

       private:
        static std::optional<route::ReadGuard> Hold(
            const metadata::Namespace* ns, const std::string& user_key) {
            if (ns == nullptr) {
                return std::nullopt;
            }
            return ns->objects.Read(user_key);
        }

        const metadata::Namespace* ns_;
        std::optional<route::ReadGuard> guard_;
    };

    friend class MetadataAccessorRW;
    friend class MetadataAccessorRO;

    // Erases the replicas of the held object whose handles died with their
    // allocator, then the object when none is left.
    void CleanupInvalidMemoryReplicas(MetadataAccessorRW& accessor);

    // Calls `visit` with each namespace that holds an object when the walk
    // starts, holding no lock, so `visit` may reach any key. A namespace that
    // gains its first object meanwhile may or may not be visited. Its objects
    // are walked with a cursor of its route:
    //
    //     for (auto object : ns.objects.ReadCursor()) { ... }
    //
    // which holds a stripe lock across the loop body, so the body must not
    // reach any key; one that acts afterwards keeps `ref()` and comes back
    // through MetadataAccessorRW(service, tenant_id, ref).
    void VisitNamespaces(
        const std::function<void(const TenantId&, metadata::Namespace&)>& visit)
        const;

    // The keys of `ns` whose object may carry something the discard sweep
    // reclaims: work in flight, a write no part has ended, or an object that
    // never became whole. A snapshot, resolved again under each key's lock.
    [[nodiscard]] static std::vector<std::string> DiscardSweepKeys(
        const metadata::Namespace& ns);

    // The work client reads leave for when they hold no lock on any key:
    // queueing a promotion for each read served only from LOCAL_DISK, and
    // counting each object's access towards another memory replica once.
    class ReadFollowUps {
       public:
        void Promote(const TenantId& tenant_id, const std::string& key) {
            promotions_.push_back({tenant_id, key});
        }
        void RecordAccess(const TenantId& tenant_id, const std::string& key) {
            if (accessed_.insert(tenant_id.MakeScopedKey(key)).second) {
                accesses_.push_back({tenant_id, key});
            }
        }
        // The caller holds master_state_mutex_ (shared) and no key.
        void Run(MasterService& service) const;

       private:
        std::vector<ObjectIdentity> promotions_;
        std::vector<ObjectIdentity> accesses_;
        std::unordered_set<std::string> accessed_;
    };

    // What ExistKey answers for an object: whether it has a replica to read,
    // extending its read lease to `lease_deadline` when set.
    bool ReadExistence(const ObjectMetadata& metadata,
                       std::optional<std::chrono::system_clock::time_point>
                           lease_deadline) const;
    std::optional<std::chrono::system_clock::time_point> MakeReadLeaseDeadline(
        bool grant_lease) const;
    // A client read of one part of an object: the part's readable replicas,
    // after the read's effects on it (the read lease, the DFS LRU, hit
    // metrics). What is left for when no key is held goes to `follow_ups`.
    auto ReadReplicaList(const TenantId& tenant_id, const std::string& key,
                         const ObjectMetadata& metadata,
                         ReadFollowUps& follow_ups,
                         std::optional<uint32_t> part_index,
                         std::optional<bool> object_readable = std::nullopt)
        -> tl::expected<GetReplicaListResponse, ErrorCode>;
    // An admin read of an object, which leaves it as it is.
    auto ReadReplicaListForAdmin(const std::string& key,
                                 const ObjectMetadata& metadata) const
        -> tl::expected<GetReplicaListResponse, ErrorCode>;

    ViewVersionId view_version_;

    ClientSessionRegistry client_sessions_;
    const std::chrono::seconds nof_heartbeat_interval_sec_;
    const std::chrono::milliseconds nof_heartbeat_probe_timeout_ms_;
    const uint32_t nof_heartbeat_failures_threshold_;

    struct NoFHeartbeatState {
        std::chrono::steady_clock::time_point next_probe_at{};
        std::chrono::steady_clock::time_point last_success_at{};
        uint32_t consecutive_failures{0};
    };
    std::mutex nof_heartbeat_mutex_;
    std::unordered_map<UUID, NoFHeartbeatState, boost::hash<UUID>>
        nof_heartbeat_states_;
    TimerScheduler nof_heartbeat_scheduler_{1};
    TimerScheduler::TimerPtr nof_heartbeat_timer_;
    size_t nof_next_probe_index_{0};
    static constexpr uint64_t kNoFHeartbeatThreadSleepMs = 100;
    mutable std::mutex nof_probe_fn_mutex_;
    NoFProbeFn nof_probe_fn_;

    // Shared NoF probe default, used by both the constructor and the
    // test-seam reset. A single function-static initiator keeps the probe
    // path aligned with the process-global NofPageRegistry and avoids
    // duplicating the lambda body in two places. Private but reachable from
    // the friend test peer, which resets nof_probe_fn_ to this default.
    static bool DefaultProbeNofSegment(const std::string& te_endpoint,
                                       uint32_t timeout_ms,
                                       std::string* error_reason);

    // if high availability features enabled
    const bool enable_ha_;

    // offload_on_evict_async with its prerequisites met (offload on,
    // offload_on_evict, no OpLog). Its eviction settings and round live in
    // MemoryEviction; its copies in flight in local_ssd_task_dispatcher_.
    bool offload_async_{false};
    // A key whose offload failed is passed over this long by eviction.
    static constexpr std::chrono::seconds kOffloadNackBackoff{10};

    // Promotion-on-hit: opt-in flag enabling LOCAL_DISK -> MEMORY promotion
    // when a Get observes a key with only LOCAL_DISK replicas.
    bool promotion_on_hit_{false};
    uint32_t promotion_admission_threshold_{2};
    uint32_t promotion_queue_limit_{50000};
    uint32_t promotion_max_per_heartbeat_{1};
    // Global in-flight task counter, checked against promotion_queue_limit_
    // as the gate cap. Promotion specifically targets skewed
    // access (hot keys re-accessed after eviction), so the global counter
    // is the correct primitive. Incremented in TryPushPromotionQueue after
    // successful enqueue; decremented in NotifyPromotionSuccess and in the
    // promotion task reaper after the task entry is erased. Relaxed memory
    // order is safe — the value is an advisory soft cap, not a barrier.
    std::atomic<uint64_t> promotion_in_flight_{0};
    // Promotion retry candidates: the index of due keys and the retry rules.
    PromotionCandidateTracker promotion_candidates_;
    // At most this many due candidates are tried per retry round.
    static constexpr size_t kPromotionRetryBatchSize = 128;
    // Bound on self-sustaining execution-failure cycles: a key whose
    // promotion keeps failing at execution time (AllocStart under DRAM
    // pressure, TE-write flake, SSD error) is re-recorded at most this many
    // times. Bounds a persistently-failing ("poison") key to this many
    // delivery slots (~this many heartbeat ticks, ~30s at the 10s default)
    // before it stops re-queueing itself; genuine reads can still re-admit
    // it afterwards with a fresh count.
    static constexpr uint32_t kMaxPromotionExecutionFailures = 3;

    // Master-side frequency sketch. Constructed only when promotion_on_hit_ is
    // true. CountMinSketch is mutex-protected internally so we can call into it
    // from any GetReplicaList caller without additional locking.
    std::unique_ptr<CountMinSketch> promotion_sketch_;

    // Hot-object MEMORY replication: heat admission, placement and the leases
    // a client copies inside. The pending task of a key stays on its record.
    DynamicReplicationController dynamic_replication_;

    void TrySubmitDynamicReplicaProposal(const ObjectIdentity& object_id);
    tl::expected<ReplicaActionLease, ErrorCode>
    SubmitReplicaActionProposalLocked(const ReplicaActionProposal& proposal);
    void CleanupExpiredDynamicReplicationState();
    tl::expected<UUID, ErrorCode> SubmitDynamicReplicaCopyTask(
        const ObjectIdentity& object_id,
        const DynamicReplicationController::Plan& plan, const UUID& lease_id,
        uint64_t version_epoch);
    // Runs under the key's lock CopyStart holds for the whole operation, so
    // the pending state it reads is the one that copy was admitted for.
    tl::expected<void, ErrorCode> ValidateDynamicReplicaPendingForCopyStart(
        route::ObjectState& state, const TenantId& tenant_id,
        const std::string& key, const UUID& dynamic_replication_lease_id,
        const UUID& client_id, const std::string& source_segment,
        uint64_t current_version_epoch,
        uint64_t dynamic_replication_version_epoch,
        const std::vector<std::string>& target_segments);

    const bool enable_oplog_;
    const bool weight_management_mutations_enabled_;
    const uint64_t restore_repair_durable_timeout_ms_;

    // cluster id for persistent sub directory
    const std::string cluster_id_;
    // root filesystem directory for persistent storage
    const std::string root_fs_dir_;
    // storage backend eviction configuration
    const bool enable_disk_eviction_;
    const uint64_t quota_bytes_;
    const bool enable_multi_tenants_;

    // HTTP metadata server pointer for cleanup on client timeout
    // nullptr means cleanup is disabled
    HttpMetadataServer* http_metadata_server_{nullptr};

    // Remote HTTP metadata server URL, used when the metadata server is
    // deployed separately. Empty = no remote cleanup (co-located prefers the
    // pointer).
    std::string http_metadata_remote_url_;

    // Cached HTTP metadata key prefix (initialized once at startup)
    std::string http_metadata_prefix_;

    // Async worker for remote cleanup: segments are enqueued from the client
    // monitor thread so a slow/unreachable server never blocks heartbeats.
    std::thread http_metadata_cleanup_thread_;
    std::atomic<bool> http_metadata_cleanup_running_{false};
    std::mutex http_metadata_cleanup_mutex_;
    std::condition_variable http_metadata_cleanup_cv_;
    std::vector<std::string> http_metadata_cleanup_queue_;

    void HttpMetadataCleanupThreadFunc();
    // Sends an HTTP DELETE for one key to the remote metadata server; true on
    // success.
    bool removeRemoteHttpMetadataKey(const std::string& key) const;

    // Clean up HTTP metadata (mooncake/ram/*, mooncake/rpc_meta/*) for a
    // segment. For the co-located case this is synchronous (no network I/O);
    // for the remote case it enqueues to the async cleanup worker.
    void cleanupHttpMetadata(const std::string& segment_name);

    bool use_disk_replica_{false};

    // Segment & LocalSSD management
    const OffloadConfig offload_config_;
    SegmentPool segment_pool_;
    LocalSsdMountLock local_ssd_mount_lock_;
    LocalSsdManager local_ssd_manager_;
    LocalSsdTaskDispatcher local_ssd_task_dispatcher_;
    BufferAllocatorType memory_allocator_type_;
    const AllocationStrategyType allocation_strategy_type_;
    // Non-empty when the master's immutable runtime mode (OpLog, disk replica,
    // or CXL) does not support BatchPiecePutStart.
    std::optional<std::string> piece_put_unsupported_reason_;
    AbortedPieceWriteFence aborted_piece_writes_;

    tl::expected<std::vector<Replica>, ErrorCode> AllocateMemoryReplicas(
        const ReplicaAllocationRequest& request,
        PlacementDiagnostics* diagnostics = nullptr) const;
    tl::expected<Replica, ErrorCode> AllocateInMemorySegment(
        std::string_view segment_name, size_t size,
        std::span<const std::string> preferred_hca_names = {}) const;
#ifdef USE_NOF
    tl::expected<std::vector<Replica>, ErrorCode> AllocateNoFReplicas(
        const ReplicaAllocationRequest& request) const;
#endif

    mutable std::shared_mutex master_state_mutex_;

    // Restore lifecycle state (RFC #4700, slice 1). Declared next to
    // master_state_mutex_ because the follow-up slices replace that lock's
    // restore-window protection with this state machine. kConstructed keeps
    // business workers admitted so direct construction in tests keeps the
    // constructor-starts-workers behavior; tightening that to "paused until
    // activation" is part of the later slices once callers carry explicit
    // activation. The embedded master no longer relies on this: it commits
    // Constructed -> Ready -> Serving before it serves RPCs.
    std::atomic<RestoreLifecycleState> lifecycle_state_{
        RestoreLifecycleState::kConstructed};

    // True in every lifecycle state except the restore windows
    // (kRecovering / kFailed). Background workers that mutate business
    // metadata consult this at the top of each loop iteration so a
    // promotion restore never races them, independent of
    // master_state_mutex_.
    bool AdmitsBusinessWorkers() const;

    // Discarded replicas management
    const std::chrono::seconds put_start_discard_timeout_sec_;
    const std::chrono::seconds put_start_release_timeout_sec_;
    class DiscardedReplicas {
       public:
        DiscardedReplicas() = delete;

        DiscardedReplicas(std::vector<Replica>&& replicas,
                          std::chrono::system_clock::time_point ttl)
            : replicas_(std::move(replicas)), ttl_(ttl), mem_size_(0) {
            for (auto& replica : replicas_) {
                if (replica.is_memory_replica()) {
                    mem_size_ += replica.get_memory_buffer_size();
                }
            }
            MasterMetricManager::instance().inc_put_start_discard_cnt(
                1, mem_size_);
        }

        ~DiscardedReplicas() {
            MasterMetricManager::instance().inc_put_start_release_cnt(
                1, mem_size_);
        }

        uint64_t memSize() const { return mem_size_; }

        bool isExpired(const std::chrono::system_clock::time_point& now) const {
            return ttl_ <= now;
        }

       private:
        std::vector<Replica> replicas_;
        std::chrono::system_clock::time_point ttl_;
        uint64_t mem_size_;
    };
    std::mutex discarded_replicas_mutex_;
    std::list<DiscardedReplicas> discarded_replicas_
        GUARDED_BY(discarded_replicas_mutex_);

    // Task manager
    ClientTaskManager task_manager_;

    struct DrainCandidate {
        TenantId tenant_id;
        route::ObjectRef object;
        size_t source_index;
        uint32_t failed_attempts{0};
        std::chrono::steady_clock::time_point retry_at{};
        bool blocked{false};
        std::unique_ptr<std::unordered_set<std::string>> failed_targets{};
    };

    struct ActiveDrainTask {
        DrainCandidate candidate;
        size_t bytes;
        std::string target;
    };

    enum class DrainSourceState {
        kPendingScan,
        kAwaitingReclamation,
        kExhausted,
        kDrained,
    };

    struct DrainSourceProgress {
        // Queued and active candidates keep the source in kPendingScan.
        size_t outstanding{0};
        DrainSourceState state{DrainSourceState::kPendingScan};
        std::chrono::steady_clock::time_point verify_after{};
        std::unordered_map<std::string, route::Generation> exhausted_attempts;
    };

    struct DrainPlan {
        // Indexed by the source's position in CreateDrainJobRequest::segments.
        std::vector<DrainSourceProgress> sources;
        std::deque<DrainCandidate> ready;
        std::deque<DrainCandidate> delayed;
        uint64_t blocked_units{0};
    };

    enum class DrainStopReason { NONE, USER, TIMEOUT };

    struct DrainJob {
        // Caller holds mutex.
        QueryJobResponse ToResponse() const;

        mutable std::mutex mutex;
        // Set without mutex so a long planning walk can observe a stop while
        // the caller or deadline scheduler is waiting for the job lock.
        std::atomic<DrainStopReason> stop_reason{DrainStopReason::NONE};
        UUID id;
        JobType type{JobType::DRAIN};
        JobStatus status{JobStatus::CREATED};
        CreateDrainJobRequest request;
        std::optional<std::chrono::steady_clock::time_point> deadline;
        std::chrono::system_clock::time_point created_at;
        std::chrono::system_clock::time_point last_updated_at;
        std::string message;
        uint64_t succeeded_units{0};
        uint64_t failed_units{0};
        uint64_t migrated_bytes{0};
        std::unordered_map<UUID, ActiveDrainTask, boost::hash<UUID>>
            active_tasks;
        std::optional<DrainPlan> plan;
    };

    struct DrainMove {
        std::string target;
        size_t bytes;
    };

    static constexpr uint32_t kMaxDrainUnitRetries = 3;
    static constexpr auto kDrainSourceVerificationInterval =
        std::chrono::seconds(5);

    static bool IsDrainJobTerminal(JobStatus status);
    static bool DrainJobStopRequested(const DrainJob& job);
    tl::expected<void, ErrorCode> ValidateDrainRequestLocked(
        const SegmentPool::WriteAccess& segment_access,
        const CreateDrainJobRequest& request);
    tl::expected<UUID, ErrorCode> CreateMoveTaskInternal(
        const std::string& key, const TenantId& tenant_id,
        const std::string& source, const std::string& target,
        bool retained_by_drain);
    void ProcessDrainJobs();
    void ProcessDrainJobStop(DrainJob& job);
    bool ApplyDrainJobTimeout(DrainJob& job);
    void HandleDrainJobTimeout(const std::weak_ptr<DrainJob>& job);
    void RefreshDrainJobTasks(DrainJob& job);
    bool RecordDrainFailure(DrainJob& job, DrainCandidate& candidate);
    void DelayDrainCandidate(DrainPlan& plan, DrainCandidate candidate,
                             bool blocked);
    void RequestDrainTaskCancellation(DrainJob& job);
    void FinishDrainJobCancellation(DrainJob& job);
    void ScheduleDrainJobTasks(DrainJob& job);
    std::vector<bool> ScanDrainSources(
        DrainJob& job, const std::vector<size_t>& source_indices);
    bool MaybeCompleteDrainJob(DrainJob& job);
    tl::expected<DrainMove, ErrorCode> PlanDrainMove(
        DrainCandidate& candidate, const CreateDrainJobRequest& request);
    std::optional<std::string> SelectDrainTargetForKey(
        const std::vector<std::string>& existing_segments, size_t object_size,
        const std::string& source_segment, const CreateDrainJobRequest& request,
        const std::unordered_set<std::string>* failed_targets);

    std::atomic<bool> job_dispatch_active_{false};
    TimerScheduler::TimerPtr job_dispatch_timer_;
    static constexpr uint64_t kJobDispatchThreadSleepMs = 500;
    std::mutex job_mutex_;
    std::map<UUID, std::shared_ptr<DrainJob>> drain_jobs_
        GUARDED_BY(job_mutex_);
    DeadlineQueue<std::weak_ptr<DrainJob>> drain_job_deadlines_;

    std::unique_ptr<KvEventPublisher> kv_event_publisher_;
    bool kv_events_enabled_{false};

    // RemoveAll holds no lock across its walk, so a concurrent commit can land
    // in a tenant or stripe it already passed. Publishing `cleared` from the
    // scan's own bookkeeping would then order it after that commit's `stored`
    // and tell subscribers to drop a live object. Every announcement of a new
    // or recovered tier bumps its tenant's atomic epoch before taking the
    // publisher's queue lock, and `cleared` re-checks that epoch under the same
    // queue lock before enqueuing.
    //
    // Slots are a fixed hashed array rather than a per-tenant map so the
    // structure cannot grow with tenant churn. A hash collision makes two
    // tenants share an epoch, which can only suppress a clear that was safe to
    // send — never publish one that was not.
    static constexpr size_t kKvTenantEpochSlots = 1024;
    std::array<std::atomic<uint64_t>, kKvTenantEpochSlots> kv_tenant_epochs_{};
    // Set from KvEventsEnabled() at construction. Kept separate so tests can
    // exercise the ordering rule without a live ZMQ publisher.
    bool kv_track_tenant_epochs_{false};
    std::atomic<uint64_t> kv_cleared_published_{0};
    std::atomic<uint64_t> kv_cleared_suppressed_by_epoch_{0};
    // Fires once per tenant whose objects a RemoveAll has finished removing,
    // so a test can commit into a tenant the walk already passed.
    std::function<void(const TenantId&)> kv_remove_all_tenant_hook_;

    static size_t KvTenantEpochSlot(const std::string& tenant) {
        return std::hash<std::string>{}(tenant) % kKvTenantEpochSlots;
    }
    void BumpKvTenantEpoch(const std::string& tenant) {
        if (!kv_track_tenant_epochs_) {
            return;
        }
        kv_tenant_epochs_[KvTenantEpochSlot(tenant)].fetch_add(
            1, std::memory_order_acq_rel);
    }
    uint64_t ReadKvTenantEpoch(const std::string& tenant) const {
        if (!kv_track_tenant_epochs_) {
            return 0;
        }
        return kv_tenant_epochs_[KvTenantEpochSlot(tenant)].load(
            std::memory_order_acquire);
    }
    std::array<uint64_t, kKvTenantEpochSlots> SnapshotKvTenantEpochs(
        bool needed) const {
        std::array<uint64_t, kKvTenantEpochSlots> snapshot{};
        if (!needed || !kv_track_tenant_epochs_) {
            return snapshot;
        }
        for (size_t i = 0; i < kKvTenantEpochSlots; ++i) {
            snapshot[i] = kv_tenant_epochs_[i].load(std::memory_order_acquire);
        }
        return snapshot;
    }
    void PublishKvClearedIfEpochUnchanged(const TenantId& tenant_id,
                                          uint64_t expected_epoch);

    struct KvMediaMasks {
        // COMPLETE replicas whose handles are still valid (eligible to be
        // announced as `stored`).
        uint8_t live{0};
        // COMPLETE and pending REMOVED replicas still resident in `metadata`.
        // Keep already-announced tiers until cleanup or durable finalization
        // erases their records; REMOVED replicas cannot announce new tiers.
        uint8_t retained{0};
    };

    static KvEventConfig BuildKvEventConfig(const MasterServiceConfig& config);
    static KvMediaMasks KvMediaMasksForMetadata(const ObjectMetadata& metadata);
    void OnKvBeforeTearDown(const TenantId& tenant_id,
                            const route::WriteGuard& guard);
    void OnKvWriteRelease(const TenantId& tenant_id,
                          const route::WriteGuard& guard);
    void PublishKvCleared(const TenantId& tenant_id);

    // OpLog publishing substrate (Layer 0)
    HaJournal ha_journal_;

    // OpLog publishing helpers (ObjectMetadata serialization stays in
    // MasterService / future ObjectStore to keep HaJournal domain-agnostic).
    // The retained form of one object. An object of one part is described
    // exactly as it always was, so its payload stays byte for byte what it was;
    // an object of several parts carries them one by one.
    MetadataPayload BuildMetadataPayload(
        const ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& keep) const;
    std::string SerializeMetadataForOpLog(const ObjectMetadata& metadata) const;
    std::string SerializeMetadataForOpLogFromReplicaDescriptors(
        const ObjectMetadata& metadata,
        const std::vector<Replica::Descriptor>& replicas) const;
    tl::expected<uint64_t, ErrorCode> AppendOpLogVisibleBeforeDurable(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload);
    tl::expected<uint64_t, ErrorCode> AppendOpLogWithDurableFinalize(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload, DurableFinalizeCallback callback);
    tl::expected<HaJournal::Reservation, ErrorCode> ReserveBatchOpLogSlot();
    tl::expected<uint64_t, ErrorCode> AppendReservedOpLogWithDurableFinalize(
        HaJournal::Reservation&& reservation, OpType type,
        const std::string& tenant_id, const std::string& key,
        const std::string& payload, DurableFinalizeCallback callback);

    // Guarded by master_state_mutex_.
    OrphanedSegments orphaned_segments_;
    // Keeps the allocators behind restored NoF replicas alive. No remount
    // adopts them, so they last until the next restore.
    std::vector<std::shared_ptr<BufferAllocatorBase>> restored_nof_allocators_;

    struct RemountSegmentPlan {
        struct ReplicaTarget {
            TenantId tenant_id;
            route::ObjectRef object;
            ReplicaID replica_id = 0;
        };

        Segment segment;
        std::shared_ptr<BufferAllocatorBase> old_allocator;
        bool expects_orphan = false;
        std::vector<ReplicaTarget> targets;
        std::vector<AllocatedBuffer::Descriptor> descriptors;
        // Declared before `buffers` so unwinding destroys buffers (returning
        // their allocations) before releasing the allocator.
        std::shared_ptr<BufferAllocatorBase> restored_allocator;
        std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
    };
    enum class RemountPrepareStatus {
        kAlreadyRemounted,
        kCommittedFastPath,
        kNeedsImport,
    };
    static ErrorCode ImportRemountAllocator(RemountSegmentPlan& plan,
                                            BufferAllocatorType allocator_type);
    // Phase 1 of ReMountSegment under shared master_state_mutex_: validates
    // segments, finishes immediately for already-remounted or non-orphan
    // clients, or populates `plans` with surviving standby descriptors for
    // lock-free allocator import.
    tl::expected<RemountPrepareStatus, ErrorCode> PrepareRemountPlans(
        const std::vector<Segment>& segments, const UUID& client_id,
        ClientSessionRegistry::Registration& remount,
        std::vector<RemountSegmentPlan>& plans);
    // Phase 3 of ReMountSegment under exclusive master_state_mutex_: returns
    // true once committed, or false if concurrent state changes require a
    // retry from Phase 1.
    tl::expected<bool, ErrorCode> CommitRemountPlans(
        const std::vector<Segment>& segments,
        ClientSessionRegistry::Registration& remount,
        std::vector<RemountSegmentPlan>& plans);

    bool IsReplicaReadable(const Replica& replica) const;
    bool TryGetReadableReplicaDescriptor(const Replica& replica,
                                         Replica::Descriptor& descriptor) const;
    std::vector<Replica::Descriptor> GetReadableReplicaDescriptors(
        const ObjectMetadata& metadata) const;
    // What a read of one part resolves to, and the only place that decides
    // whether a reader names a part it may read. The length comes back beside
    // the response because the cache-hit byte counters are bumped with it.
    struct PartReadOutcome {
        uint32_t part_count{1};
        size_t part_length{0};
        std::vector<Replica::Descriptor> replicas;
        std::optional<uint64_t> checksum;
    };
    // `object_readable` is the caller's whole-object answer when it already has
    // one: a batch naming several parts of one key asks it once.
    tl::expected<PartReadOutcome, ErrorCode> ReadPart(
        const std::string& key, const ObjectMetadata& metadata,
        std::optional<uint32_t> part_index,
        std::optional<bool> object_readable = std::nullopt) const;
    // The answer to a read: the replicas it hands out, the checksum of that
    // content, and the count the object declares.
    GetReplicaListResponse MakeReadResponse(
        std::vector<Replica::Descriptor>&& replicas,
        std::optional<uint64_t> checksum, uint32_t part_count) const;
    bool IsEvictableMemoryReplica(const Replica& replica) const;

    // The error a surface that addresses one replica set of a whole object
    // answers for an object of several parts, or nullopt for an ordinary one.
    // `action` names the surface in the log line; a caller that drops the key
    // asks this too and keeps its own answer.
    [[nodiscard]] std::optional<ErrorCode> RefusesPartedObject(
        const char* action, const std::string& key,
        const ObjectMetadata& metadata) const;

    /**
     * Commits a segment event using capacity reserved before the local change.
     * Does not wait for durability; commit failures are returned to the caller.
     */
    tl::expected<void, ErrorCode> PersistSegmentOpForHA(
        const char* why, HaJournal::Reservation&& reservation,
        const OpLogEntry& entry, DurableFinalizeCallback callback = nullptr);

    /**
     * Appends a REMOVE entry for the key, without waiting for it to become
     * durable.
     * @return OK on success, error on append failure (caller must skip erase)
     */
    tl::expected<void, ErrorCode> PersistRemoveForHA(const char* why,
                                                     const TenantId& tenant_id,
                                                     const std::string& key);

    /**
     * Build replica descriptors after removing replicas matching pred_fn.
     * Returns empty if no complete replicas remain.
     */
    std::vector<Replica::Descriptor> BuildRemainingReplicaDescriptors(
        const ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& should_remove) const;

    // Join before destroying the registry or the resources offboarding uses.
    ClientOffboardingWorker client_offboarding_worker_;

    // Declared last so exception unwinding in MasterService's ctor destroys
    // and joins these background-thread managers before any host member
    // (namespaces_, memory_eviction_, master_state_mutex_, lifecycle_state_,
    // kv_event_publisher_, etc.) is torn down.
    DfsManager dfs_manager_;
    KvcsManager kvcs_manager_;
};

}  // namespace mooncake
