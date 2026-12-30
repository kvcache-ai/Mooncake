#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <boost/functional/hash.hpp>
#include <ylt/struct_pack/compatible.hpp>
#include <ylt/util/magic_names.hpp>
#include <ylt/util/tl/expected.hpp>

#include "cold_write.h"
#include "master_metric_manager.h"
#include "rpc_types.h"
#include "segment/status.h"

namespace mooncake {

// Header-only RPC wire contract between MasterClient and the Master RPC
// server. Contains only method signatures (no MasterService, server runtime, or
// sibling RPC service dependencies).
//
// Each method is mapped via refvalue::qualified_name_of below to its legacy
// "mooncake::WrappedMasterService::<Method>" wire identifier so coro_rpc
// func_id values remain bit-for-bit compatible across mixed-version peers.
// When adding an RPC, pin its request and response type codes in
// tests/master_rpc_contract_isolation_test.cpp.
class MasterRpcContract {
   public:
    MasterRpcContract() = delete;

    tl::expected<bool, ErrorCode> ExistKey(
        const std::string& key, const std::string& tenant_id = "default");

    tl::expected<bool, ErrorCode> ProbeKey(
        const std::string& key, const std::string& tenant_id = "default");

    tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
    CalcCacheStats();

    std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string>& keys,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<bool, ErrorCode>> BatchProbeKey(
        const GrantLeasePolicy& policy, const std::vector<std::string>& keys,
        const std::string& tenant_id = "default");

    tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    tl::expected<std::vector<std::string>, ErrorCode> BatchReplicaClear(
        const std::vector<std::string>& object_keys, const UUID& client_id,
        const std::string& segment_name,
        const std::string& tenant_id = "default");

    tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>
    GetReplicaListByRegex(const std::string& str,
                          const std::string& tenant_id = "default");

    tl::expected<GetReplicaListResponse, ErrorCode> GetReplicaList(
        const std::string& key, const std::string& tenant_id = "default",
        struct_pack::compatible<uint32_t> part_index = {});

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaList(
        const std::vector<std::string>& keys,
        const std::string& tenant_id = "default",
        struct_pack::compatible<std::vector<uint32_t>> part_indices = {});

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                const std::string& tenant_id = "default");

    tl::expected<GetReplicaListResponse, ErrorCode> GetReplicaListForAdmin(
        const std::string& key, const std::string& tenant_id = "default");

    std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>
    BatchPiecePutStart(const UUID& client_id, const std::string& tenant_id,
                       const std::vector<PiecePutStartItem>& items,
                       const ReplicateConfig& config);

    std::vector<tl::expected<void, ErrorCode>> BatchPiecePutFinish(
        const UUID& client_id, const std::string& tenant_id,
        const std::vector<PiecePutFinishRequest>& items);

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> PutStart(
        const UUID& client_id, const std::string& key,
        const uint64_t slice_length, const ReplicateConfig& config,
        const std::string& tenant_id = "default",
        struct_pack::compatible<uint32_t> part_index = {},
        struct_pack::compatible<uint32_t> part_count = {});

    tl::expected<std::string, ErrorCode> ValidateColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> FinishColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> ReattachColdWrite(
        const UUID& owner, const ColdWriteRequest& request);

    tl::expected<void, ErrorCode> PutEnd(
        const UUID& client_id, const ObjectMeta& object_meta,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default",
        struct_pack::compatible<uint32_t> part_index = {},
        struct_pack::compatible<std::vector<uint64_t>> replica_ids = {});

    tl::expected<void, ErrorCode> PutRevoke(
        const UUID& client_id, const std::string& key,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default",
        struct_pack::compatible<uint32_t> part_index = {},
        struct_pack::compatible<std::vector<uint64_t>> replica_ids = {});

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchPutStart(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::vector<uint64_t>& slice_lengths,
        const ReplicateConfig& config, const std::string& tenant_id = "default",
        struct_pack::compatible<std::vector<uint32_t>> part_indices = {},
        struct_pack::compatible<uint32_t> part_count = {});

    std::vector<tl::expected<void, ErrorCode>> BatchPutEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default",
        struct_pack::compatible<std::vector<uint32_t>> part_indices = {},
        struct_pack::compatible<std::vector<std::vector<uint64_t>>>
            replica_ids = {});

    std::vector<tl::expected<void, ErrorCode>> BatchPutRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default",
        struct_pack::compatible<std::vector<uint32_t>> part_indices = {},
        struct_pack::compatible<std::vector<std::vector<uint64_t>>>
            replica_ids = {});

    std::vector<tl::expected<void, ErrorCode>> BatchFinishLocalDiskPut(
        const UUID& client_id, const std::vector<LocalDiskObjectRef>& objects,
        bool commit = true, const std::string& tenant_id = "default");

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> UpsertStart(
        const UUID& client_id, const std::string& key,
        const uint64_t slice_length, const ReplicateConfig& config,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> UpsertEnd(
        const UUID& client_id, const ObjectMeta& object_meta,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> UpsertRevoke(
        const UUID& client_id, const std::string& key,
        ReplicaType replica_type = ReplicaType::ALL,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    BatchUpsertStart(const UUID& client_id,
                     const std::vector<std::string>& keys,
                     const std::vector<uint64_t>& slice_lengths,
                     const ReplicateConfig& config,
                     const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchUpsertEnd(
        const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchUpsertRevoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> Remove(
        const std::string& key, bool force = false,
        const std::string& tenant_id = "default");

    tl::expected<long, ErrorCode> RemoveByPrefixes(
        const std::vector<std::string>& prefixes, bool force = false,
        const std::string& tenant_id = "default");

    tl::expected<long, ErrorCode> RemoveByRegex(
        const std::string& str, bool force = false,
        const std::string& tenant_id = "default");

    long RemoveAll(bool force = false,
                   const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchUpdateSoftPin(
        const std::vector<std::string>& keys, uint64_t ttl_ms,
        const std::string& tenant_id = "default");

    std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force = false,
        const std::string& tenant_id = "default");

    tl::expected<void, ErrorCode> MountSegment(const Segment& segment,
                                               const UUID& client_id);

    tl::expected<void, ErrorCode> MountNoFSegment(const NoFSegment& segment,
                                                  const UUID& client_id);

    tl::expected<void, ErrorCode> ReMountSegment(
        const std::vector<Segment>& segments, const UUID& client_id);

    tl::expected<void, ErrorCode> ReMountNoFSegment(
        const std::vector<NoFSegment>& segments, const UUID& client_id);

    tl::expected<void, ErrorCode> UnmountSegment(const UUID& segment_id,
                                                 const UUID& client_id);

    tl::expected<void, ErrorCode> GracefulUnmountSegment(
        const UUID& segment_id, const UUID& client_id,
        uint64_t grace_period_ms);

    tl::expected<void, ErrorCode> UnmountNoFSegment(const UUID& segment_id,
                                                    const UUID& client_id);

    [[nodiscard]] tl::expected<std::vector<NoFSegment>, ErrorCode>
    GetAllNoFSegments();

    [[nodiscard]] tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
    GetNoFSegmentsByName(const std::string& segment_name);

    tl::expected<std::string, ErrorCode> GetFsdir();

    tl::expected<GetStorageConfigResponse, ErrorCode> GetStorageConfig();

    tl::expected<PingResponse, ErrorCode> Ping(const UUID& client_id);

    tl::expected<std::string, ErrorCode> ServiceReady();

    tl::expected<void, ErrorCode> MountLocalDiskSegment(
        const UUID& client_id, bool enable_offloading,
        const std::string& write_endpoint);

    tl::expected<void, ErrorCode> UnmountLocalDiskSegment(
        const UUID& client_id);

    tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    OffloadObjectHeartbeat(const UUID& client_id, bool enable_offloading);

    tl::expected<bool, ErrorCode> PollRemoveAll(const UUID& client_id);

    tl::expected<void, ErrorCode> ReportSsdCapacity(
        const UUID& client_id, int64_t ssd_total_capacity_bytes);

    tl::expected<void, ErrorCode> NotifyOffloadSuccess(
        const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
        const std::vector<StorageObjectMetadata>& metadatas);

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

    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request);

    tl::expected<UUID, ErrorCode> CreateTimedDrainJob(
        const CreateDrainJobRequest& request, uint64_t timeout_ms);

    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(const UUID& job_id);

    tl::expected<ListDrainJobsResponse, ErrorCode> ListDrainJobs(
        const DrainJobListRequest& request);

    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id);

    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name);

    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatusById(
        const UUID& segment_id);

    tl::expected<WeightRevisionMetadata, WeightManagementError>
    BeginWeightImport(const BeginWeightImportRequest& request,
                      const std::string& tenant_id = "default");
    tl::expected<WeightRevisionMetadata, WeightManagementError>
    BeginWeightUpsert(const BeginWeightUpsertRequest& request,
                      const std::string& tenant_id = "default");
    tl::expected<WeightLineageMetadata, WeightManagementError>
    CommitWeightUpsert(const CommitWeightUpsertRequest& request,
                       const std::string& tenant_id = "default");
    tl::expected<WeightLineageMetadata, WeightManagementError>
    AbortWeightUpsert(const AbortWeightUpsertRequest& request,
                      const std::string& tenant_id = "default");
    tl::expected<WeightLineageMetadata, WeightManagementError> GetWeightLineage(
        const GetWeightLineageRequest& request,
        const std::string& tenant_id = "default");
    tl::expected<WeightRevisionMetadata, WeightManagementError>
    CommitWeightImport(const CommitWeightImportRequest& request,
                       const std::string& tenant_id = "default");
    tl::expected<WeightRevisionMetadata, WeightManagementError>
    AbortWeightImport(const AbortWeightImportRequest& request,
                      const std::string& tenant_id = "default");
    tl::expected<WeightRevisionView, WeightManagementError> GetWeightRevision(
        const GetWeightRevisionRequest& request,
        const std::string& tenant_id = "default");
    tl::expected<ListWeightRevisionsResponse, WeightManagementError>
    ListWeightRevisions(const ListWeightRevisionsRequest& request,
                        const std::string& tenant_id = "default");
    tl::expected<WeightRevisionMetadata, WeightManagementError>
    UpdateWeightPolicy(const UpdateWeightPolicyRequest& request,
                       const std::string& tenant_id = "default");
    tl::expected<WeightRevisionLease, WeightManagementError>
    AcquireWeightRevisionLease(const AcquireWeightRevisionLeaseRequest& request,
                               const std::string& tenant_id = "default");
    tl::expected<WeightRevisionLease, WeightManagementError>
    RenewWeightRevisionLease(const RenewWeightRevisionLeaseRequest& request,
                             const std::string& tenant_id = "default");
    tl::expected<void, WeightManagementError> ReleaseWeightRevisionLease(
        const ReleaseWeightRevisionLeaseRequest& request,
        const std::string& tenant_id = "default");
    tl::expected<WeightResidencyOperation, WeightManagementError>
    StartWeightResidencyOperation(
        const StartWeightResidencyOperationRequest& request,
        const std::string& tenant_id = "default");
    tl::expected<WeightResidencyOperation, WeightManagementError>
    QueryWeightOperation(const QueryWeightOperationRequest& request,
                         const std::string& tenant_id = "default");
    tl::expected<WeightRevisionMetadata, WeightManagementError>
    DeleteWeightRevision(const DeleteWeightRevisionRequest& request,
                         const std::string& tenant_id = "default");

    tl::expected<UUID, ErrorCode> CreateCopyTask(
        const std::string& key, const std::string& tenant_id,
        const std::vector<std::string>& targets);

    tl::expected<UUID, ErrorCode> CreateMoveTask(const std::string& key,
                                                 const std::string& tenant_id,
                                                 const std::string& source,
                                                 const std::string& target);

    tl::expected<void, ErrorCode> CancelTask(const UUID& task_id,
                                             const std::string& tenant_id);

    tl::expected<bool, ErrorCode> IsTaskCancellationRequested(
        const UUID& client_id, const UUID& task_id);

    tl::expected<QueryTaskResponse, ErrorCode> QueryTask(const UUID& task_id);

    tl::expected<ListTasksResponse, ErrorCode> ListTasks(
        const TaskListRequest& request);

    tl::expected<std::vector<TaskAssignment>, ErrorCode> FetchTasks(
        const UUID& client_id, size_t batch_size);

    tl::expected<void, ErrorCode> MarkTaskToComplete(
        const UUID& client_id, const TaskCompleteRequest& request);

    tl::expected<CopyStartResponse, ErrorCode> CopyStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments);

    tl::expected<CopyStartResponse, ErrorCode> DynamicReplicaCopyStart(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const std::string& src_segment,
        const std::vector<std::string>& tgt_segments,
        const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    tl::expected<void, ErrorCode> CopyEnd(const UUID& client_id,
                                          const std::string& key,
                                          const std::string& tenant_id);

    tl::expected<void, ErrorCode> DynamicReplicaCopyEnd(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

    tl::expected<void, ErrorCode> CopyRevoke(const UUID& client_id,
                                             const std::string& key,
                                             const std::string& tenant_id);

    tl::expected<void, ErrorCode> DynamicReplicaCopyRevoke(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, const UUID& dynamic_replication_lease_id,
        uint64_t dynamic_replication_version_epoch);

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

    std::vector<tl::expected<void, ErrorCode>> BatchRevokeSharedKv(
        const UUID& client_id, const std::vector<SharedKvObjectRef>& objects,
        ReplicaType replica_type, const std::string& tenant_id);

    tl::expected<void, ErrorCode> InvalidateSharedKv(
        const std::string& key, const std::string& tenant_id,
        uint64_t expected_allocation_id);

    tl::expected<void, ErrorCode> EvictDiskReplica(const UUID& client_id,
                                                   const std::string& key,
                                                   const std::string& tenant_id,
                                                   ReplicaType replica_type);

    tl::expected<bool, ErrorCode> EvictDiskReplicaIfCurrent(
        const UUID& client_id, const std::string& key,
        const std::string& tenant_id, ReplicaType replica_type,
        ReplicaID expected_replica_id);

    std::vector<tl::expected<void, ErrorCode>> BatchEvictDiskReplica(
        const UUID& client_id, const std::vector<std::string>& keys,
        const std::string& tenant_id, ReplicaType replica_type);

    std::vector<tl::expected<void, ErrorCode>> BatchEvictLocalDiskBuckets(
        const UUID& client_id, const std::vector<std::string>& scoped_keys,
        const std::vector<uint32_t>& bucket_ends);
};

}  // namespace mooncake

namespace refvalue {

#define MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(Method)                   \
    template <>                                                        \
    struct qualified_name_of<&::mooncake::MasterRpcContract::Method> { \
        static constexpr std::string_view value =                      \
            "mooncake::WrappedMasterService::" #Method;                \
    }

MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ExistKey);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ProbeKey);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CalcCacheStats);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchExistKey);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchProbeKey);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchQueryIp);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchReplicaClear);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetReplicaListByRegex);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetReplicaList);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchGetReplicaList);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchGetReplicaListForAdmin);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetReplicaListForAdmin);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchPiecePutStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchPiecePutFinish);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(PutStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ValidateColdWrite);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(FinishColdWrite);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ReattachColdWrite);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(PutEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(PutRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchPutStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchPutEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchPutRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UpsertStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UpsertEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UpsertRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchUpsertStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchUpsertEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchUpsertRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(Remove);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(RemoveByPrefixes);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(RemoveByRegex);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(RemoveAll);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchUpdateSoftPin);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchRemove);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MountSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MountNoFSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ReMountSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ReMountNoFSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UnmountSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GracefulUnmountSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UnmountNoFSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetAllNoFSegments);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetNoFSegmentsByName);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetFsdir);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetStorageConfig);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(Ping);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ServiceReady);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MountLocalDiskSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UnmountLocalDiskSegment);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(OffloadObjectHeartbeat);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(PollRemoveAll);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ReportSsdCapacity);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(NotifyOffloadSuccess);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(PromotionObjectHeartbeat);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(RegisterPrefetchTask);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(PromotionAllocStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(NotifyPromotionSuccess);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(NotifyPromotionFailure);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CreateDrainJob);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CreateTimedDrainJob);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(QueryDrainJob);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ListDrainJobs);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CancelDrainJob);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(QuerySegmentStatus);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(QuerySegmentStatusById);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BeginWeightImport);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BeginWeightUpsert);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CommitWeightUpsert);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(AbortWeightUpsert);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetWeightLineage);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CommitWeightImport);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(AbortWeightImport);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(GetWeightRevision);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ListWeightRevisions);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(UpdateWeightPolicy);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(AcquireWeightRevisionLease);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(RenewWeightRevisionLease);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ReleaseWeightRevisionLease);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(StartWeightResidencyOperation);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(QueryWeightOperation);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(DeleteWeightRevision);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CreateCopyTask);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CreateMoveTask);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CancelTask);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(IsTaskCancellationRequested);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(QueryTask);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(ListTasks);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(FetchTasks);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MarkTaskToComplete);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CopyStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(DynamicReplicaCopyStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CopyEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(DynamicReplicaCopyEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(CopyRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(DynamicReplicaCopyRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MoveStart);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MoveEnd);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(MoveRevoke);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchRevokeSharedKv);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchFinishLocalDiskPut);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(InvalidateSharedKv);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(EvictDiskReplica);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(EvictDiskReplicaIfCurrent);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchEvictDiskReplica);
MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME(BatchEvictLocalDiskBuckets);

#undef MOONCAKE_DEFINE_MASTER_RPC_WIRE_NAME

}  // namespace refvalue
