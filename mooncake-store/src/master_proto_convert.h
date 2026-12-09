#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include "cluster_service.fast.h"
#include "common.fast.h"
#include "engram_coordinator.h"
#include "kv_service.fast.h"
#include "offload_service.fast.h"
#include "replica.h"
#include "rpc_types.h"
#include "segment/status.h"
#include "task_drain_service.fast.h"
#include "task_manager.h"
#include "types.h"
#include "weight_management.h"
#include "weight_service.fast.h"

namespace mooncake::master_rpc {

namespace pb = ::brpc_fast_pb::mooncake::master::rpc;

namespace proto_convert_detail {

// Guards uint8_t-backed domain enums against open-enum int32_t wraparound
// (e.g. wire value 257 silently aliasing to enum value 1). Out-of-range wire
// values map to 0xFF, which is outside every valid domain enum range and is
// rejected by downstream validators.
template <typename DomainEnum, typename ProtoEnum>
constexpr DomainEnum FromProtoUint8Enum(ProtoEnum value) noexcept {
    static_assert(std::is_same_v<std::underlying_type_t<DomainEnum>, uint8_t>);
    const int32_t raw = static_cast<int32_t>(value);
    if (raw < 0 || raw > 255) {
        return static_cast<DomainEnum>(uint8_t{0xFF});
    }
    return static_cast<DomainEnum>(static_cast<uint8_t>(raw));
}

template <typename DomainEnum, typename ProtoEnum>
constexpr bool EnumValEq(DomainEnum d, ProtoEnum p) noexcept {
    return static_cast<int32_t>(d) == static_cast<int32_t>(p);
}

// Compile-time enum wire-value alignment checks for all 17 RPC enum pairs.
static_assert(EnumValEq(ReplicaType::MEMORY,
                        pb::ReplicaType::REPLICA_TYPE_MEMORY));
static_assert(EnumValEq(ReplicaType::DISK, pb::ReplicaType::REPLICA_TYPE_DISK));
static_assert(EnumValEq(ReplicaType::LOCAL_DISK,
                        pb::ReplicaType::REPLICA_TYPE_LOCAL_DISK));
static_assert(EnumValEq(ReplicaType::NOF_SSD,
                        pb::ReplicaType::REPLICA_TYPE_NOF_SSD));
static_assert(EnumValEq(ReplicaType::ALL, pb::ReplicaType::REPLICA_TYPE_ALL));
static_assert(EnumValEq(ReplicaType::DFS, pb::ReplicaType::REPLICA_TYPE_DFS));
static_assert(EnumValEq(ReplicaType::SHARED_NVME_KV,
                        pb::ReplicaType::REPLICA_TYPE_SHARED_NVME_KV));

static_assert(EnumValEq(ReplicaStatus::UNDEFINED,
                        pb::ReplicaStatus::REPLICA_STATUS_UNDEFINED));
static_assert(EnumValEq(ReplicaStatus::INITIALIZED,
                        pb::ReplicaStatus::REPLICA_STATUS_INITIALIZED));
static_assert(EnumValEq(ReplicaStatus::PROCESSING,
                        pb::ReplicaStatus::REPLICA_STATUS_PROCESSING));
static_assert(EnumValEq(ReplicaStatus::COMPLETE,
                        pb::ReplicaStatus::REPLICA_STATUS_COMPLETE));
static_assert(EnumValEq(ReplicaStatus::REMOVED,
                        pb::ReplicaStatus::REPLICA_STATUS_REMOVED));
static_assert(EnumValEq(ReplicaStatus::FAILED,
                        pb::ReplicaStatus::REPLICA_STATUS_FAILED));

static_assert(EnumValEq(SoftPinAction::PRESERVE,
                        pb::SoftPinAction::SOFT_PIN_PRESERVE));
static_assert(EnumValEq(SoftPinAction::ENABLE,
                        pb::SoftPinAction::SOFT_PIN_ENABLE));
static_assert(EnumValEq(SoftPinAction::DISABLE,
                        pb::SoftPinAction::SOFT_PIN_DISABLE));

static_assert(EnumValEq(ObjectDataType::UNKNOWN,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_UNKNOWN));
static_assert(EnumValEq(ObjectDataType::KVCACHE,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_KVCACHE));
static_assert(EnumValEq(ObjectDataType::TENSOR,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_TENSOR));
static_assert(EnumValEq(ObjectDataType::WEIGHT,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_WEIGHT));
static_assert(EnumValEq(ObjectDataType::SAMPLE,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_SAMPLE));
static_assert(EnumValEq(ObjectDataType::ACTIVATION,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_ACTIVATION));
static_assert(EnumValEq(ObjectDataType::GRADIENT,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_GRADIENT));
static_assert(EnumValEq(ObjectDataType::OPTIMIZER_STATE,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_OPTIMIZER_STATE));
static_assert(EnumValEq(ObjectDataType::METADATA,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_METADATA));
static_assert(EnumValEq(ObjectDataType::GENERAL,
                        pb::ObjectDataType::OBJECT_DATA_TYPE_GENERAL));

static_assert(EnumValEq(KVCacheKind::UNSPECIFIED,
                        pb::KVCacheKind::KV_CACHE_KIND_UNSPECIFIED));
static_assert(EnumValEq(KVCacheKind::FULL,
                        pb::KVCacheKind::KV_CACHE_KIND_FULL));
static_assert(EnumValEq(KVCacheKind::SWA, pb::KVCacheKind::KV_CACHE_KIND_SWA));
static_assert(EnumValEq(KVCacheKind::DSA, pb::KVCacheKind::KV_CACHE_KIND_DSA));
static_assert(EnumValEq(KVCacheKind::INDEXER,
                        pb::KVCacheKind::KV_CACHE_KIND_INDEXER));
static_assert(EnumValEq(KVCacheKind::MLA, pb::KVCacheKind::KV_CACHE_KIND_MLA));
static_assert(EnumValEq(KVCacheKind::MAMBA,
                        pb::KVCacheKind::KV_CACHE_KIND_MAMBA));
static_assert(EnumValEq(KVCacheKind::LINEAR,
                        pb::KVCacheKind::KV_CACHE_KIND_LINEAR));

static_assert(EnumValEq(ProbeLeaseMode::None,
                        pb::ProbeLeaseMode::PROBE_LEASE_NONE));
static_assert(EnumValEq(ProbeLeaseMode::LastHitOnly,
                        pb::ProbeLeaseMode::PROBE_LEASE_LAST_HIT_ONLY));
static_assert(EnumValEq(ProbeLeaseMode::All,
                        pb::ProbeLeaseMode::PROBE_LEASE_ALL));

static_assert(EnumValEq(ClientStatus::UNDEFINED,
                        pb::ClientStatus::CLIENT_STATUS_UNDEFINED));
static_assert(EnumValEq(ClientStatus::OK, pb::ClientStatus::CLIENT_STATUS_OK));
static_assert(EnumValEq(ClientStatus::NEED_REMOUNT,
                        pb::ClientStatus::CLIENT_STATUS_NEED_REMOUNT));

static_assert(EnumValEq(SegmentStatus::UNDEFINED,
                        pb::SegmentStatus::SEGMENT_STATUS_UNDEFINED));
static_assert(EnumValEq(SegmentStatus::OK,
                        pb::SegmentStatus::SEGMENT_STATUS_OK));
static_assert(EnumValEq(SegmentStatus::DRAINING,
                        pb::SegmentStatus::SEGMENT_STATUS_DRAINING));
static_assert(EnumValEq(SegmentStatus::DRAINED,
                        pb::SegmentStatus::SEGMENT_STATUS_DRAINED));
static_assert(
    EnumValEq(SegmentStatus::GRACEFULLY_UNMOUNTING,
              pb::SegmentStatus::SEGMENT_STATUS_GRACEFULLY_UNMOUNTING));
static_assert(EnumValEq(SegmentStatus::UNMOUNTING,
                        pb::SegmentStatus::SEGMENT_STATUS_UNMOUNTING));

static_assert(EnumValEq(TaskType::REPLICA_COPY,
                        pb::TaskType::TASK_TYPE_REPLICA_COPY));
static_assert(EnumValEq(TaskType::REPLICA_MOVE,
                        pb::TaskType::TASK_TYPE_REPLICA_MOVE));

static_assert(EnumValEq(TaskStatus::PENDING,
                        pb::TaskStatus::TASK_STATUS_PENDING));
static_assert(EnumValEq(TaskStatus::PROCESSING,
                        pb::TaskStatus::TASK_STATUS_PROCESSING));
static_assert(EnumValEq(TaskStatus::FAILED,
                        pb::TaskStatus::TASK_STATUS_FAILED));
static_assert(EnumValEq(TaskStatus::SUCCESS,
                        pb::TaskStatus::TASK_STATUS_SUCCESS));
static_assert(EnumValEq(TaskStatus::CANCELED,
                        pb::TaskStatus::TASK_STATUS_CANCELED));

static_assert(EnumValEq(JobType::DRAIN, pb::JobType::JOB_TYPE_DRAIN));

static_assert(EnumValEq(JobStatus::CREATED, pb::JobStatus::JOB_STATUS_CREATED));
static_assert(EnumValEq(JobStatus::PLANNING,
                        pb::JobStatus::JOB_STATUS_PLANNING));
static_assert(EnumValEq(JobStatus::RUNNING, pb::JobStatus::JOB_STATUS_RUNNING));
static_assert(EnumValEq(JobStatus::SUCCEEDED,
                        pb::JobStatus::JOB_STATUS_SUCCEEDED));
static_assert(EnumValEq(JobStatus::FAILED, pb::JobStatus::JOB_STATUS_FAILED));
static_assert(EnumValEq(JobStatus::CANCELED,
                        pb::JobStatus::JOB_STATUS_CANCELED));
static_assert(EnumValEq(JobStatus::CANCELING,
                        pb::JobStatus::JOB_STATUS_CANCELING));
static_assert(EnumValEq(JobStatus::TIMED_OUT,
                        pb::JobStatus::JOB_STATUS_TIMED_OUT));

static_assert(
    EnumValEq(WeightAvailabilityState::IMPORTING,
              pb::WeightAvailabilityState::WEIGHT_AVAILABILITY_IMPORTING));
static_assert(
    EnumValEq(WeightAvailabilityState::READY,
              pb::WeightAvailabilityState::WEIGHT_AVAILABILITY_READY));
static_assert(
    EnumValEq(WeightAvailabilityState::DEGRADED,
              pb::WeightAvailabilityState::WEIGHT_AVAILABILITY_DEGRADED));
static_assert(
    EnumValEq(WeightAvailabilityState::DELETING,
              pb::WeightAvailabilityState::WEIGHT_AVAILABILITY_DELETING));
static_assert(
    EnumValEq(WeightAvailabilityState::DELETED,
              pb::WeightAvailabilityState::WEIGHT_AVAILABILITY_DELETED));

static_assert(EnumValEq(WeightResidencyState::UNKNOWN,
                        pb::WeightResidencyState::WEIGHT_RESIDENCY_UNKNOWN));
static_assert(EnumValEq(WeightResidencyState::HOT,
                        pb::WeightResidencyState::WEIGHT_RESIDENCY_HOT));
static_assert(EnumValEq(WeightResidencyState::COLD,
                        pb::WeightResidencyState::WEIGHT_RESIDENCY_COLD));
static_assert(EnumValEq(WeightResidencyState::MIXED,
                        pb::WeightResidencyState::WEIGHT_RESIDENCY_MIXED));
static_assert(EnumValEq(WeightResidencyState::ABSENT,
                        pb::WeightResidencyState::WEIGHT_RESIDENCY_ABSENT));

static_assert(EnumValEq(WeightMigrationMode::PINNED,
                        pb::WeightMigrationMode::WEIGHT_MIGRATION_PINNED));
static_assert(EnumValEq(WeightMigrationMode::MANUAL,
                        pb::WeightMigrationMode::WEIGHT_MIGRATION_MANUAL));
static_assert(EnumValEq(WeightMigrationMode::AUTO,
                        pb::WeightMigrationMode::WEIGHT_MIGRATION_AUTO));

static_assert(EnumValEq(WeightOperationKind::MIGRATING,
                        pb::WeightOperationKind::WEIGHT_OPERATION_MIGRATING));
static_assert(EnumValEq(WeightOperationKind::REPAIRING,
                        pb::WeightOperationKind::WEIGHT_OPERATION_REPAIRING));

static_assert(
    EnumValEq(WeightManagementError::INVALID_ARGUMENT,
              pb::WeightManagementError::WEIGHT_ERROR_INVALID_ARGUMENT));
static_assert(EnumValEq(WeightManagementError::NOT_FOUND,
                        pb::WeightManagementError::WEIGHT_ERROR_NOT_FOUND));
static_assert(EnumValEq(WeightManagementError::CONFLICT,
                        pb::WeightManagementError::WEIGHT_ERROR_CONFLICT));
static_assert(
    EnumValEq(WeightManagementError::STALE_GENERATION,
              pb::WeightManagementError::WEIGHT_ERROR_STALE_GENERATION));
static_assert(EnumValEq(WeightManagementError::NOT_READY,
                        pb::WeightManagementError::WEIGHT_ERROR_NOT_READY));
static_assert(EnumValEq(WeightManagementError::BUSY,
                        pb::WeightManagementError::WEIGHT_ERROR_BUSY));
static_assert(EnumValEq(WeightManagementError::LEASE_EXPIRED,
                        pb::WeightManagementError::WEIGHT_ERROR_LEASE_EXPIRED));
static_assert(
    EnumValEq(WeightManagementError::GENERATION_EXHAUSTED,
              pb::WeightManagementError::WEIGHT_ERROR_GENERATION_EXHAUSTED));
static_assert(
    EnumValEq(WeightManagementError::DURABILITY_FAILED,
              pb::WeightManagementError::WEIGHT_ERROR_DURABILITY_FAILED));
static_assert(
    EnumValEq(WeightManagementError::POLICY_UNSATISFIABLE,
              pb::WeightManagementError::WEIGHT_ERROR_POLICY_UNSATISFIABLE));

}  // namespace proto_convert_detail

// Scalar & UUID conversions
inline pb::UUID ToProto(const UUID& uuid) {
    return pb::UUID{.high = uuid.first, .low = uuid.second};
}

inline UUID FromProto(const pb::UUID& uuid) {
    return UUID{uuid.high, uuid.low};
}

inline UUID FromProtoOpt(const std::optional<pb::UUID>& uuid) {
    return uuid ? FromProto(*uuid) : UUID{0, 0};
}

inline int32_t ToProtoError(ErrorCode ec) noexcept { return toInt(ec); }
inline ErrorCode FromProtoError(int32_t code) noexcept { return fromInt(code); }

inline pb::ReplicaType ToProto(ReplicaType t) noexcept {
    return static_cast<pb::ReplicaType>(static_cast<int32_t>(t));
}
inline ReplicaType FromProto(pb::ReplicaType t) noexcept {
    return static_cast<ReplicaType>(static_cast<int32_t>(t));
}

inline pb::ReplicaStatus ToProto(ReplicaStatus s) noexcept {
    return static_cast<pb::ReplicaStatus>(static_cast<int32_t>(s));
}
inline ReplicaStatus FromProto(pb::ReplicaStatus s) noexcept {
    return static_cast<ReplicaStatus>(static_cast<int32_t>(s));
}

inline pb::SoftPinAction ToProto(SoftPinAction a) noexcept {
    return static_cast<pb::SoftPinAction>(static_cast<int32_t>(a));
}
inline SoftPinAction FromProto(pb::SoftPinAction a) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<SoftPinAction>(a);
}

inline pb::ObjectDataType ToProto(ObjectDataType t) noexcept {
    return static_cast<pb::ObjectDataType>(static_cast<int32_t>(t));
}
inline ObjectDataType FromProto(pb::ObjectDataType t) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<ObjectDataType>(t);
}

inline pb::KVCacheKind ToProto(KVCacheKind k) noexcept {
    return static_cast<pb::KVCacheKind>(static_cast<int32_t>(k));
}
inline KVCacheKind FromProto(pb::KVCacheKind k) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<KVCacheKind>(k);
}

inline pb::ProbeLeaseMode ToProto(ProbeLeaseMode m) noexcept {
    return static_cast<pb::ProbeLeaseMode>(static_cast<int32_t>(m));
}
inline ProbeLeaseMode FromProto(pb::ProbeLeaseMode m) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<ProbeLeaseMode>(m);
}

inline pb::ClientStatus ToProto(ClientStatus s) noexcept {
    return static_cast<pb::ClientStatus>(static_cast<int32_t>(s));
}
inline ClientStatus FromProto(pb::ClientStatus s) noexcept {
    return static_cast<ClientStatus>(static_cast<int32_t>(s));
}

inline pb::SegmentStatus ToProto(SegmentStatus s) noexcept {
    return static_cast<pb::SegmentStatus>(static_cast<int32_t>(s));
}
inline SegmentStatus FromProto(pb::SegmentStatus s) noexcept {
    return static_cast<SegmentStatus>(static_cast<int32_t>(s));
}

inline pb::TaskType ToProto(TaskType t) noexcept {
    return static_cast<pb::TaskType>(static_cast<int32_t>(t));
}
inline TaskType FromProto(pb::TaskType t) noexcept {
    return static_cast<TaskType>(static_cast<int32_t>(t));
}

inline pb::TaskStatus ToProto(TaskStatus s) noexcept {
    return static_cast<pb::TaskStatus>(static_cast<int32_t>(s));
}
inline TaskStatus FromProto(pb::TaskStatus s) noexcept {
    return static_cast<TaskStatus>(static_cast<int32_t>(s));
}

inline pb::JobType ToProto(JobType t) noexcept {
    return static_cast<pb::JobType>(static_cast<int32_t>(t));
}
inline JobType FromProto(pb::JobType t) noexcept {
    return static_cast<JobType>(static_cast<int32_t>(t));
}

inline pb::JobStatus ToProto(JobStatus s) noexcept {
    return static_cast<pb::JobStatus>(static_cast<int32_t>(s));
}
inline JobStatus FromProto(pb::JobStatus s) noexcept {
    return static_cast<JobStatus>(static_cast<int32_t>(s));
}

inline pb::WeightAvailabilityState ToProto(WeightAvailabilityState s) noexcept {
    return static_cast<pb::WeightAvailabilityState>(static_cast<int32_t>(s));
}
inline WeightAvailabilityState FromProto(
    pb::WeightAvailabilityState s) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<WeightAvailabilityState>(s);
}

inline pb::WeightResidencyState ToProto(WeightResidencyState s) noexcept {
    return static_cast<pb::WeightResidencyState>(static_cast<int32_t>(s));
}
inline WeightResidencyState FromProto(pb::WeightResidencyState s) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<WeightResidencyState>(s);
}

inline pb::WeightMigrationMode ToProto(WeightMigrationMode m) noexcept {
    return static_cast<pb::WeightMigrationMode>(static_cast<int32_t>(m));
}
inline WeightMigrationMode FromProto(pb::WeightMigrationMode m) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<WeightMigrationMode>(m);
}

inline pb::WeightOperationKind ToProto(WeightOperationKind k) noexcept {
    return static_cast<pb::WeightOperationKind>(static_cast<int32_t>(k));
}
inline WeightOperationKind FromProto(pb::WeightOperationKind k) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<WeightOperationKind>(k);
}

inline pb::WeightManagementError ToProto(WeightManagementError e) noexcept {
    return static_cast<pb::WeightManagementError>(static_cast<int32_t>(e));
}
inline WeightManagementError FromProto(pb::WeightManagementError e) noexcept {
    return proto_convert_detail::FromProtoUint8Enum<WeightManagementError>(e);
}

// Composite DTO conversions
pb::GrantLeasePolicy ToProto(const GrantLeasePolicy& p);
GrantLeasePolicy FromProto(const pb::GrantLeasePolicy& p);

pb::SegmentLocality ToProto(const SegmentLocality& l);
pb::SegmentLocality ToProto(SegmentLocality&& l);
SegmentLocality FromProto(const pb::SegmentLocality& l);
SegmentLocality FromProto(pb::SegmentLocality&& l);

pb::PhysicalPlacement ToProto(const PhysicalPlacement& p);
PhysicalPlacement FromProto(const pb::PhysicalPlacement& p);

pb::Segment ToProto(const Segment& s);
Segment FromProto(const pb::Segment& s);

pb::SegmentRegion ToProto(const NoFSegment& s);
NoFSegment FromProtoNoF(const pb::SegmentRegion& s);

pb::NoFSegmentOwnerInfo ToProto(const NoFSegmentOwnerInfo& info);
NoFSegmentOwnerInfo FromProto(const pb::NoFSegmentOwnerInfo& info);

pb::ReplicaDescriptor ToProto(const Replica::Descriptor& d);
pb::ReplicaDescriptor ToProto(Replica::Descriptor&& d);
Replica::Descriptor FromProto(const pb::ReplicaDescriptor& d);
Replica::Descriptor FromProto(pb::ReplicaDescriptor&& d);

pb::PlacementPolicy ToProtoPolicy(const ReplicateConfig& cfg);
ReplicateConfig FromProtoPolicy(const pb::PlacementPolicy& policy);

pb::PutStartItem ToProto(const PutStartItem& item);
PutStartItem FromProto(const pb::PutStartItem& item);
PutStartItem FromProto(pb::PutStartItem&& item);

pb::PutFinishItem ToProto(const ObjectMeta& meta);
ObjectMeta FromProtoEnd(const pb::PutFinishItem& item);
ObjectMeta FromProtoEnd(pb::PutFinishItem&& item);

pb::PutFinishItem ToProto(const PutRevokeItem& item);
PutRevokeItem FromProtoRevoke(const pb::PutFinishItem& item);
PutRevokeItem FromProtoRevoke(pb::PutFinishItem&& item);

pb::EvictDiskItem ToProto(const EvictDiskReplicaItem& item);
EvictDiskReplicaItem FromProto(const pb::EvictDiskItem& item);

pb::InvalidateSharedKvItem ToProto(const InvalidateSharedKvItem& item);
InvalidateSharedKvItem FromProto(const pb::InvalidateSharedKvItem& item);

pb::StorageTaskItem ToProto(const OffloadTaskItem& item);
OffloadTaskItem FromProtoOffloadTask(const pb::StorageTaskItem& item);

pb::StorageTaskItem ToProto(const PromotionTaskItem& item);
PromotionTaskItem FromProtoPromotionTask(const pb::StorageTaskItem& item);

pb::StorageObjectMetadata ToProto(const StorageObjectMetadata& meta);
StorageObjectMetadata FromProto(const pb::StorageObjectMetadata& meta);

pb::OffloadSuccessItem ToProto(const OffloadSuccessItem& item);
OffloadSuccessItem FromProto(const pb::OffloadSuccessItem& item);

pb::EngramControlRequest ToProto(const EngramControlRequest& req);
EngramControlRequest FromProto(const pb::EngramControlRequest& req);

pb::EngramControlResponse ToProto(const EngramControlResponse& resp);
EngramControlResponse FromProto(const pb::EngramControlResponse& resp);

pb::TaskInfo ToProto(const QueryTaskResponse& t);
QueryTaskResponse FromProto(const pb::TaskInfo& t);

pb::ListTasksRequest ToProto(const TaskListRequest& req);
TaskListRequest FromProto(const pb::ListTasksRequest& req);

pb::TaskAssignment ToProto(const TaskAssignment& a);
TaskAssignment FromProto(const pb::TaskAssignment& a);

pb::DrainJobInfo ToProto(const QueryJobResponse& job);
QueryJobResponse FromProto(const pb::DrainJobInfo& job);

pb::ListDrainJobsRequest ToProto(const DrainJobListRequest& req);
DrainJobListRequest FromProto(const pb::ListDrainJobsRequest& req);

// Weight management DTO conversions
pb::WeightRevisionIdentity ToProto(const WeightRevisionIdentity& id);
WeightRevisionIdentity FromProto(const pb::WeightRevisionIdentity& id);

pb::WeightManifestReference ToProto(const WeightManifestReference& ref);
WeightManifestReference FromProto(const pb::WeightManifestReference& ref);

pb::WeightStoragePolicy ToProto(const WeightStoragePolicy& policy);
WeightStoragePolicy FromProto(const pb::WeightStoragePolicy& policy);

pb::WeightAffinityMappingEntry ToProto(const WeightAffinityMappingEntry& entry);
WeightAffinityMappingEntry FromProto(
    const pb::WeightAffinityMappingEntry& entry);

pb::WeightAffinitySummary ToProto(const WeightAffinitySummary& summary);
WeightAffinitySummary FromProto(const pb::WeightAffinitySummary& summary);

pb::WeightRevisionMetadata ToProto(const WeightRevisionMetadata& meta);
WeightRevisionMetadata FromProto(const pb::WeightRevisionMetadata& meta);

pb::WeightRevisionLease ToProto(const WeightRevisionLease& lease);
WeightRevisionLease FromProto(const pb::WeightRevisionLease& lease);

pb::WeightResidencyOperation ToProto(const WeightResidencyOperation& op);
WeightResidencyOperation FromProto(const pb::WeightResidencyOperation& op);

pb::WeightRevisionView ToProto(const WeightRevisionView& view);
WeightRevisionView FromProto(const pb::WeightRevisionView& view);

pb::BeginWeightImportRequest ToProto(const BeginWeightImportRequest& req,
                                     const std::string& tenant_id);
BeginWeightImportRequest FromProto(const pb::BeginWeightImportRequest& req);

pb::FinishWeightImportRequest ToProto(const CommitWeightImportRequest& req,
                                      const std::string& tenant_id);
CommitWeightImportRequest FromProtoCommit(
    const pb::FinishWeightImportRequest& req);

pb::FinishWeightImportRequest ToProto(const AbortWeightImportRequest& req,
                                      const std::string& tenant_id);
AbortWeightImportRequest FromProtoAbort(
    const pb::FinishWeightImportRequest& req);

pb::GetWeightRevisionRequest ToProto(const GetWeightRevisionRequest& req,
                                     const std::string& tenant_id);
GetWeightRevisionRequest FromProto(const pb::GetWeightRevisionRequest& req);

pb::ListWeightRevisionsRequest ToProto(const ListWeightRevisionsRequest& req,
                                       const std::string& tenant_id);
ListWeightRevisionsRequest FromProto(const pb::ListWeightRevisionsRequest& req);

pb::UpdateWeightPolicyRequest ToProto(const UpdateWeightPolicyRequest& req,
                                      const std::string& tenant_id);
UpdateWeightPolicyRequest FromProto(const pb::UpdateWeightPolicyRequest& req);

pb::AcquireWeightRevisionLeaseRequest ToProto(
    const AcquireWeightRevisionLeaseRequest& req, const std::string& tenant_id);
AcquireWeightRevisionLeaseRequest FromProto(
    const pb::AcquireWeightRevisionLeaseRequest& req);

pb::UpdateWeightRevisionLeaseRequest ToProto(
    const RenewWeightRevisionLeaseRequest& req, const std::string& tenant_id);
RenewWeightRevisionLeaseRequest FromProtoRenew(
    const pb::UpdateWeightRevisionLeaseRequest& req);

pb::UpdateWeightRevisionLeaseRequest ToProto(
    const ReleaseWeightRevisionLeaseRequest& req, const std::string& tenant_id);
ReleaseWeightRevisionLeaseRequest FromProtoRelease(
    const pb::UpdateWeightRevisionLeaseRequest& req);

pb::StartWeightResidencyOperationRequest ToProto(
    const StartWeightResidencyOperationRequest& req,
    const std::string& tenant_id);
StartWeightResidencyOperationRequest FromProto(
    const pb::StartWeightResidencyOperationRequest& req);

pb::QueryWeightOperationRequest ToProto(const QueryWeightOperationRequest& req,
                                        const std::string& tenant_id);
QueryWeightOperationRequest FromProto(
    const pb::QueryWeightOperationRequest& req);

pb::DeleteWeightRevisionRequest ToProto(const DeleteWeightRevisionRequest& req,
                                        const std::string& tenant_id);
DeleteWeightRevisionRequest FromProto(
    const pb::DeleteWeightRevisionRequest& req);

}  // namespace mooncake::master_rpc
