#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/functional/hash.hpp>
#include <ylt/util/tl/expected.hpp>

#include "client_metric.h"
#include "config/rpc_timeout_config.h"
#include "engram_coordinator.h"
#include "replica.h"
#include "rpc_types.h"
#include "segment.h"
#include "task_manager.h"
#include "types.h"
#include "weight_management.h"

namespace mooncake {

static const std::string kDefaultMasterAddress = "localhost:50051";

namespace detail {

// Resolved channel timeout and retry parameters for MasterClient bRPC channels.
// Keeps bRPC headers out of public Store headers while allowing unit tests to
// verify the default and environment-overridden HA/non-HA policies directly.
struct MasterRpcChannelConfig {
    int32_t request_timeout_ms{30000};
    int32_t connect_timeout_ms{30000};
    int max_retry{3};
    int32_t retry_backoff_ms{1000};
};

MasterRpcChannelConfig MakeMasterRpcChannelConfig(bool ha_enabled = false);

}  // namespace detail

/**
 * @brief Batch-only AoS bRPC client for interacting with Mooncake Master.
 *
 * All bRPC channels and generated brpc-fast stubs are encapsulated in a Pimpl
 * so public Store headers carry zero bRPC or coro_rpc dependencies.
 */
class MasterClient {
   public:
    MasterClient(const UUID& client_id, MasterClientMetric* metrics = nullptr,
                 std::string tenant_id = "default");
    // Drains in-flight RPCs before releasing bRPC channels (#3909).
    ~MasterClient();

    MasterClient(const MasterClient&) = delete;
    MasterClient& operator=(const MasterClient&) = delete;

    void EnableHaConnectionPolicy();

    [[nodiscard]] const std::string& tenant_id() const {
        return tenant_id_.value();
    }
    [[nodiscard]] const UUID& client_id() const { return client_id_; }

    // ========================================================================
    // ClusterService
    // ========================================================================

    [[nodiscard]] ErrorCode Connect(
        const std::string& master_addr = kDefaultMasterAddress);

    [[nodiscard]] tl::expected<PingResponse, ErrorCode> Ping();

    [[nodiscard]] tl::expected<void, ErrorCode> MountSegments(
        const std::vector<Segment>& segments, bool remount = false);

    [[nodiscard]] tl::expected<void, ErrorCode> UnmountSegment(
        const UUID& segment_id, uint64_t grace_period_ms = 0);

    [[nodiscard]] tl::expected<void, ErrorCode> MountNoFSegment(
        const NoFSegment& segment);

    [[nodiscard]] tl::expected<void, ErrorCode> UnmountNoFSegment(
        const UUID& segment_id);

    [[nodiscard]] tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
    GetNoFSegmentsByName(const std::string& segment_name);

    [[nodiscard]] tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    [[nodiscard]] tl::expected<GetStorageConfigResponse, ErrorCode>
    GetStorageConfig();

    [[nodiscard]] tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    [[nodiscard]] tl::expected<void, ErrorCode> PublishGatherEndpoint(
        const std::string& owner, const std::string& endpoint,
        bool remove = false);

    [[nodiscard]] tl::expected<std::string, ErrorCode> ResolveGatherEndpoint(
        const std::string& owner);

    [[nodiscard]] tl::expected<EngramControlResponse, ErrorCode> EngramControl(
        const EngramControlRequest& request);

    // ========================================================================
    // KvService (batch-only, AoS)
    // ========================================================================

    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& object_keys,
        const GrantLeasePolicy& lease_policy = {ProbeLeaseMode::All, 1});

    [[nodiscard]] std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(const std::vector<std::string>& object_keys,
                        bool read_only = false);
    [[nodiscard]] std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(const std::vector<std::string>& object_keys,
                        const std::string& tenant_id, bool read_only = false);

    [[nodiscard]] tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>
    GetReplicaListByRegex(const std::string& pattern);

    [[nodiscard]] std::vector<
        tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchPutStart(const std::vector<PutStartItem>& items,
                  const ReplicateConfig& policy, bool upsert = false);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const std::vector<ObjectMeta>& object_metas,
        ReplicaType replica_type = ReplicaType::ALL, bool upsert = false);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const std::vector<PutRevokeItem>& items,
        ReplicaType replica_type = ReplicaType::ALL, bool upsert = false);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force = false);

    [[nodiscard]] tl::expected<long, ErrorCode> RemoveByRegex(
        const std::string& pattern, bool force = false);

    [[nodiscard]] tl::expected<long, ErrorCode> RemoveAll(bool force = false);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchUpdateSoftPin(
        const std::vector<std::string>& keys, uint64_t ttl_ms);

    [[nodiscard]] tl::expected<std::vector<std::string>, ErrorCode>
    BatchReplicaClear(const std::vector<std::string>& object_keys,
                      const UUID& client_id, const std::string& segment_name);

    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>>
    BatchEvictDiskReplica(const std::vector<EvictDiskReplicaItem>& items,
                          ReplicaType replica_type);
    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>>
    BatchEvictDiskReplica(const std::vector<EvictDiskReplicaItem>& items,
                          const std::string& tenant_id,
                          ReplicaType replica_type);

    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    BatchInvalidateSharedKv(const std::vector<InvalidateSharedKvItem>& items);

    // ========================================================================
    // OffloadPromotionService (LocalDisk mount/unmount routed via
    // ClusterService)
    // ========================================================================

    [[nodiscard]] tl::expected<void, ErrorCode> MountLocalDiskSegment(
        const UUID& client_id, bool enable_offloading,
        std::optional<int64_t> ssd_total_capacity_bytes = std::nullopt);

    [[nodiscard]] tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
        const UUID& client_id);

    [[nodiscard]] tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading);

    [[nodiscard]] tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<OffloadSuccessItem>& items);

    [[nodiscard]] tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
    PromotionObjectHeartbeat(const UUID& client_id);

    [[nodiscard]] tl::expected<void, ErrorCode> RegisterPrefetchTask(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    [[nodiscard]] tl::expected<PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const UUID& client_id, const std::string& key,
                        uint64_t size,
                        const std::vector<std::string>& preferred_segments);
    [[nodiscard]] tl::expected<PromotionAllocStartResponse, ErrorCode>
    PromotionAllocStart(const UUID& client_id, const std::string& key,
                        const std::string& tenant_id, uint64_t size,
                        const std::vector<std::string>& preferred_segments);

    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const UUID& client_id, const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const UUID& client_id, const std::string& key);
    [[nodiscard]] tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id);

    // ========================================================================
    // TaskDrainService
    // ========================================================================

    [[nodiscard]] tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const std::string& key, const std::string& tenant_id,
        const std::string& src_segment,
        const std::vector<std::string>& tgt_segments,
        const std::optional<UUID>& dynamic_replication_lease_id = std::nullopt,
        uint64_t dynamic_replication_version_epoch = 0);

    [[nodiscard]] tl::expected<void, ErrorCode> CopyEnd(
        const std::string& key, const std::string& tenant_id,
        const std::optional<UUID>& dynamic_replication_lease_id = std::nullopt,
        uint64_t dynamic_replication_version_epoch = 0);

    [[nodiscard]] tl::expected<void, ErrorCode> CopyRevoke(
        const std::string& key, const std::string& tenant_id,
        const std::optional<UUID>& dynamic_replication_lease_id = std::nullopt,
        uint64_t dynamic_replication_version_epoch = 0);

    [[nodiscard]] tl::expected<MoveStartResponse, ErrorCode> MoveStart(
        const std::string& key, const std::string& tenant_id,
        const std::string& src_segment, const std::string& tgt_segment);

    [[nodiscard]] tl::expected<void, ErrorCode> MoveEnd(
        const std::string& key, const std::string& tenant_id);

    [[nodiscard]] tl::expected<void, ErrorCode> MoveRevoke(
        const std::string& key, const std::string& tenant_id);

    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::vector<std::string>& targets);
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::string& tenant_id,
        const std::vector<std::string>& targets);

    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateMoveTask(
        const std::string& key, const std::string& source,
        const std::string& target);
    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateMoveTask(
        const std::string& key, const std::string& tenant_id,
        const std::string& source, const std::string& target);

    [[nodiscard]] tl::expected<QueryTaskResponse, ErrorCode> QueryTask(
        const UUID& task_id);

    [[nodiscard]] tl::expected<ListTasksResponse, ErrorCode> ListTasks(
        TaskListRequest request = {});

    [[nodiscard]] tl::expected<void, ErrorCode> CancelTask(const UUID& task_id);

    [[nodiscard]] tl::expected<bool, ErrorCode> IsTaskCancellationRequested(
        const UUID& task_id);

    [[nodiscard]] tl::expected<std::vector<TaskAssignment>, ErrorCode>
    FetchTasks(size_t batch_size);

    [[nodiscard]] tl::expected<void, ErrorCode> MarkTaskToComplete(
        const TaskCompleteRequest& task_complete);

    [[nodiscard]] tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request, uint64_t timeout_ms = 0);

    [[nodiscard]] tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(
        const UUID& job_id);

    [[nodiscard]] tl::expected<ListDrainJobsResponse, ErrorCode> ListDrainJobs(
        const DrainJobListRequest& request);

    [[nodiscard]] tl::expected<void, ErrorCode> CancelDrainJob(
        const UUID& job_id);

    // ========================================================================
    // WeightService
    // ========================================================================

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

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;

    const UUID client_id_;
    const TenantId tenant_id_;
    MasterClientMetric* metrics_;
};

}  // namespace mooncake
