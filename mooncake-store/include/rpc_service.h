#pragma once

#include <boost/functional/hash.hpp>
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "engram_coordinator.h"
#include "gather_read_directory.h"
#include "kv_event/kv_event_publisher.h"
#include "master_config.h"
#include "master_service.h"
#include "rpc_types.h"
#include "segment.h"
#include "types.h"

namespace mooncake {

// Forward declaration
class HttpMetadataServer;

struct BatchGetReplicaListResult {
    std::string resolved_tenant_id;
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
};

class WrappedMasterService {
   public:
    store::GatherReadDirectory gather_directory;

    WrappedMasterService(const WrappedMasterServiceConfig& config,
                         HttpMetadataServer* http_metadata_server = nullptr,
                         const std::string& http_metadata_remote_url = "");
    ~WrappedMasterService();

    // Lifecycle & HA hooks (in-process only, not RPC endpoints).
    void SetBatchOpLogTerminalCallback(
        OrderedOpLogWriter::TerminalCallback callback);
    ErrorCode StartBatchOpLogPruningWorker(uint64_t chunk_batch_count,
                                           uint64_t max_batches_per_second);
    void RequestStopBatchOpLogPruningWorker();
    void StopBatchOpLogPruningWorker();
    void StopBatchOpLogWriter();
    void StopHttpMetadataCleanup();
    void MarkReadyForServing();
    void ActivateServing();
    MasterService::RestoreLifecycleState GetRestoreLifecycleState() const;

    tl::expected<void, ErrorCode> RestoreFromStandby(
        const std::vector<StandbyObjectEntry>& objects,
        uint64_t initial_oplog_sequence_id,
        const std::vector<StandbySegmentInfo>& segments,
        const WeightMetadataSnapshot& weight_metadata = {});
    tl::expected<void, ErrorCode> RestoreFromBatchOpLogPromotion(
        const BatchOpLogPromotionHandoff& handoff,
        size_t chunk_object_count = kDefaultBatchOpLogPromotionChunkObjects);
    tl::expected<void, ErrorCode> RestoreFromBatchOpLogPromotion(
        const StandbyMetadataStore& metadata_store,
        DurablePrefix applied_cursor,
        const std::vector<StandbySegmentInfo>& segments,
        ReplicaID max_replica_id,
        size_t chunk_object_count = kDefaultBatchOpLogPromotionChunkObjects);

    // ---- KvService (batch-only, AoS) ----

    std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& keys,
        const GrantLeasePolicy& policy = GrantLeasePolicy{ProbeLeaseMode::All,
                                                          1},
        const std::string& tenant_id = "default");

    BatchGetReplicaListResult BatchGetReplicaList(
        const std::vector<std::string>& keys,
        const std::string& tenant_id = "default", bool read_only = false);

    tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>
    GetReplicaListByRegex(const std::string& str,
                          const std::string& tenant_id = "default");

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchPutStart(const UUID& client_id, const std::vector<PutStartItem>& items,
                  const ReplicateConfig& policy, bool upsert = false,
                  const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        ReplicaType replica_type = ReplicaType::ALL, bool upsert = false,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const UUID& client_id, const std::vector<PutRevokeItem>& items,
        ReplicaType replica_type = ReplicaType::ALL, bool upsert = false,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force = false,
        const std::string& tenant_id = "default");

    tl::expected<long, ErrorCode> RemoveByRegex(
        const std::string& str, bool force = false,
        const std::string& tenant_id = "default");

    long RemoveAll(bool force = false,
                   const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchUpdateSoftPin(
        const std::vector<std::string>& keys, uint64_t ttl_ms,
        const std::string& tenant_id = "default");

    tl::expected<std::vector<std::string>, ErrorCode> BatchReplicaClear(
        const std::vector<std::string>& object_keys, const UUID& client_id,
        const std::string& segment_name,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<bool, ErrorCode>> BatchEvictDiskReplica(
        const UUID& client_id, const std::vector<EvictDiskReplicaItem>& items,
        const std::string& tenant_id, ReplicaType replica_type);

    std::vector<tl::expected<void, ErrorCode>> BatchInvalidateSharedKv(
        const std::vector<InvalidateSharedKvItem>& items,
        const std::string& tenant_id);

    // ---- ClusterService ----

    tl::expected<PingResponse, ErrorCode> Ping(const UUID& client_id);

    tl::expected<std::string, ErrorCode> ServiceReady();

    tl::expected<void, ErrorCode> MountSegments(
        const std::vector<Segment>& segments, const UUID& client_id,
        bool remount = false);

    tl::expected<void, ErrorCode> UnmountSegment(const UUID& segment_id,
                                                 const UUID& client_id,
                                                 uint64_t grace_period_ms = 0);

    tl::expected<void, ErrorCode> MountNoFSegment(const NoFSegment& segment,
                                                  const UUID& client_id);

    tl::expected<void, ErrorCode> UnmountNoFSegment(const UUID& segment_id,
                                                    const UUID& client_id);

    [[nodiscard]] tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
    GetNoFSegmentsByName(const std::string& segment_name);

    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    tl::expected<GetStorageConfigResponse, ErrorCode> GetStorageConfig();

    tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    EngramControlResponse EngramControl(const EngramControlRequest& request);

    // ---- OffloadPromotionService ----

    tl::expected<void, ErrorCode> MountLocalDiskSegment(const UUID& client_id,
                                                        bool enable_offloading);

    tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
        const UUID& client_id);

    tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading);

    tl::expected<void, ErrorCode> ReportSsdCapacity(
        const UUID& client_id, int64_t ssd_total_capacity_bytes);

    tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<OffloadSuccessItem>& items);

    tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
    PromotionObjectHeartbeat(const UUID& client_id);

    tl::expected<void, ErrorCode> RegisterPrefetchTask(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    tl::expected<PromotionAllocStartResponse, ErrorCode> PromotionAllocStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, uint64_t size,
        const std::vector<std::string>& preferred_segments);

    tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    // ---- TaskDrainService ----

    tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments,
        const UUID& dynamic_replication_lease_id = UUID{0, 0},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<void, ErrorCode> CopyEnd(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id,
        const UUID& dynamic_replication_lease_id = UUID{0, 0},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<void, ErrorCode> CopyRevoke(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id,
        const UUID& dynamic_replication_lease_id = UUID{0, 0},
        uint64_t dynamic_replication_version_epoch = 0);

    tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::string& tgt_segment);

    tl::expected<void, ErrorCode> MoveEnd(const UUID& client_id,
                                          const std::string& key,
                                          const std::string& tenant_id);

    tl::expected<void, ErrorCode> MoveRevoke(const UUID& client_id,
                                             const std::string& key,
                                             const std::string& tenant_id);

    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::string& tenant_id,
        const std::vector<std::string>& targets);

    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const std::string& tenant_id,
                                                 const std::string& source,
                                                 const std::string& target);

    tl::expected<QueryTaskResponse, ErrorCode> QueryTask(const UUID& task_id);

    tl::expected<ListTasksResponse, ErrorCode> ListTasks(
        const TaskListRequest& request);

    tl::expected<void, ErrorCode> CancelTask(const UUID& task_id,
                                             const std::string& tenant_id);

    tl::expected<bool, ErrorCode> IsTaskCancellationRequested(
        const UUID& client_id, const UUID& task_id);

    tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(
        const UUID& client_id, size_t batch_size);

    tl::expected<void, ErrorCode> MarkTaskToComplete(
        const UUID& client_id, const TaskCompleteRequest& request);

    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request, uint64_t timeout_ms = 0);

    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(const UUID& job_id);

    tl::expected<ListDrainJobsResponse, ErrorCode> ListDrainJobs(
        const DrainJobListRequest& request);

    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id);

    // ---- WeightService ----

    WeightMetadataStore::Result<WeightRevisionMetadata> BeginWeightImport(
        const BeginWeightImportRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionMetadata> CommitWeightImport(
        const CommitWeightImportRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionMetadata> AbortWeightImport(
        const AbortWeightImportRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionView> GetWeightRevision(
        const GetWeightRevisionRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<ListWeightRevisionsResponse>
    ListWeightRevisions(const ListWeightRevisionsRequest& request,
                        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionMetadata> UpdateWeightPolicy(
        const UpdateWeightPolicyRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionLease> AcquireWeightRevisionLease(
        const AcquireWeightRevisionLeaseRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionLease> RenewWeightRevisionLease(
        const RenewWeightRevisionLeaseRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<void> ReleaseWeightRevisionLease(
        const ReleaseWeightRevisionLeaseRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightResidencyOperation>
    StartWeightResidencyOperation(
        const StartWeightResidencyOperationRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightResidencyOperation> QueryWeightOperation(
        const QueryWeightOperationRequest& request,
        const std::string& tenant_id = "default");
    WeightMetadataStore::Result<WeightRevisionMetadata> DeleteWeightRevision(
        const DeleteWeightRevisionRequest& request,
        const std::string& tenant_id = "default");

    // ---- In-process Admin-only methods (not exposed over Master RPC) ----

    [[nodiscard]] TieredStorageUsageSnapshot GetStorageUsageSnapshot() const;
    tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
    ListTenantQuotaSnapshots();
    tl::expected<TenantQuotaSnapshot, ErrorCode> GetTenantQuotaSnapshot(
        const std::string& tenant_id);
    tl::expected<TenantQuotaSnapshot, ErrorCode> UpsertTenantQuotaPolicy(
        const std::string& tenant_id, uint64_t requested_quota_bytes);
    tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
    DeleteTenantQuotaPolicy(const std::string& tenant_id);
    tl::expected<uint64_t, ErrorCode> GetTenantQuotaAllocatableCapacityBytes();
    tl::expected<std::vector<std::string>, ErrorCode> GetAllKeysForAdmin();
    tl::expected<std::vector<std::string>, ErrorCode> GetAllSegmentsForAdmin();
    tl::expected<std::vector<MasterService::SegmentDetailInfo>, ErrorCode>
    GetSegmentsDetailForAdmin();
    tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode> QuerySegmentForAdmin(
        const std::string& segment);
    tl::expected<int, ErrorCode> GetDfsShardCount() const;
    tl::expected<int, ErrorCode> ExpandDfsShards(int shard_count);
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name);
    tl::expected<void, ErrorCode> SetSegmentStatus(
        const std::string& segment_name, SegmentStatus status);
    bool KvEventsEnabled() const;
    KvEventPublisher::Stats GetKvEventStats() const;

   private:
    MasterService master_service_;
    EngramCoordinator engram_coordinator_;
};

}  // namespace mooncake
