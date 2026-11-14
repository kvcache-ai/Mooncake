#pragma once
#include "gds/local_disk_read.h"

#include "types.h"
#include "replica.h"
#include "task_manager.h"

namespace mooncake {

/**
 * @brief Response structure for Ping operation
 */
struct PingResponse {
    ViewVersionId view_version_id;
    ClientStatus client_status;

    PingResponse() = default;
    PingResponse(ViewVersionId view_version, ClientStatus status)
        : view_version_id(view_version), client_status(status) {}

    friend std::ostream& operator<<(std::ostream& os,
                                    const PingResponse& response) noexcept {
        return os << "PingResponse: { view_version_id: "
                  << response.view_version_id
                  << ", client_status: " << response.client_status << " }";
    }
};
YLT_REFL(PingResponse, view_version_id, client_status);

/**
 * @brief Response structure for GetReplicaList operation
 */
struct GetReplicaListResponse {
    std::vector<Replica::Descriptor> replicas;
    uint64_t lease_ttl_ms;

    GetReplicaListResponse() : lease_ttl_ms(0) {}
    GetReplicaListResponse(std::vector<Replica::Descriptor>&& replicas_param,
                           uint64_t lease_ttl_ms_param)
        : replicas(std::move(replicas_param)),
          lease_ttl_ms(lease_ttl_ms_param) {}
};
YLT_REFL(GetReplicaListResponse, replicas, lease_ttl_ms);

struct CachedQueryResultResponse {
    bool success;
    GetReplicaListResponse value;
    ErrorCode error;

    CachedQueryResultResponse()
        : success(false), value(), error(ErrorCode::INVALID_PARAMS) {}
    CachedQueryResultResponse(GetReplicaListResponse&& value_param)
        : success(true), value(std::move(value_param)), error(ErrorCode::OK) {}
    CachedQueryResultResponse(ErrorCode error_param)
        : success(false), value(), error(error_param) {}
};
YLT_REFL(CachedQueryResultResponse, success, value, error);

/**
 * @brief Response structure for GetStorageConfig operation
 */
struct GetStorageConfigResponse {
    std::string fsdir;
    bool enable_disk_eviction;
    uint64_t quota_bytes;

    GetStorageConfigResponse() : enable_disk_eviction(true), quota_bytes(0) {}
    GetStorageConfigResponse(const std::string& fsdir_param,
                             bool enable_eviction, uint64_t quota)
        : fsdir(fsdir_param),
          enable_disk_eviction(enable_eviction),
          quota_bytes(quota) {}
};
YLT_REFL(GetStorageConfigResponse, fsdir, enable_disk_eviction, quota_bytes);

struct NoFSegmentOwnerInfo {
    UUID segment_id;
    UUID client_id;

    NoFSegmentOwnerInfo() = default;
    NoFSegmentOwnerInfo(const UUID& segment_id_param,
                        const UUID& client_id_param)
        : segment_id(segment_id_param), client_id(client_id_param) {}
};
YLT_REFL(NoFSegmentOwnerInfo, segment_id, client_id);

/**
 * @brief Response structure for CopyStart operation
 */
struct CopyStartResponse {
    Replica::Descriptor source;
    std::vector<Replica::Descriptor> targets;
};
YLT_REFL(CopyStartResponse, source, targets);

/**
 * @brief Response structure for PromotionAllocStart (L2->L1 promotion-on-hit).
 * Carries the staged PROCESSING MEMORY replica descriptor.
 */
struct PromotionAllocStartResponse {
    Replica::Descriptor memory_descriptor;
};
YLT_REFL(PromotionAllocStartResponse, memory_descriptor);

/**
 * @brief Response structure for MoveStart operation
 */
struct MoveStartResponse {
    Replica::Descriptor source;
    std::optional<Replica::Descriptor> target;
};
YLT_REFL(MoveStartResponse, source, target);

enum class JobType {
    DRAIN = 0,
};

inline std::ostream& operator<<(std::ostream& os, const JobType& type) {
    switch (type) {
        case JobType::DRAIN:
            os << "DRAIN";
            break;
        default:
            os << "UNKNOWN_JOB_TYPE";
            break;
    }
    return os;
}

enum class JobStatus {
    CREATED = 0,
    PLANNING,
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELED,
};

inline std::ostream& operator<<(std::ostream& os, const JobStatus& status) {
    switch (status) {
        case JobStatus::CREATED:
            os << "CREATED";
            break;
        case JobStatus::PLANNING:
            os << "PLANNING";
            break;
        case JobStatus::RUNNING:
            os << "RUNNING";
            break;
        case JobStatus::SUCCEEDED:
            os << "SUCCEEDED";
            break;
        case JobStatus::FAILED:
            os << "FAILED";
            break;
        case JobStatus::CANCELED:
            os << "CANCELED";
            break;
        default:
            os << "UNKNOWN_JOB_STATUS";
            break;
    }
    return os;
}

struct CreateDrainJobRequest {
    std::vector<std::string> segments;
    std::vector<std::string> target_segments;
    uint32_t max_concurrency{4};
};
YLT_REFL(CreateDrainJobRequest, segments, target_segments, max_concurrency);

struct QueryJobResponse {
    UUID id;
    JobType type;
    JobStatus status;
    int64_t created_at_ms_epoch;
    int64_t last_updated_at_ms_epoch;
    std::vector<std::string> segments;
    uint64_t succeeded_units;
    uint64_t failed_units;
    uint64_t blocked_units;
    uint64_t active_units;
    uint64_t migrated_bytes;
    std::string message;
};
YLT_REFL(QueryJobResponse, id, type, status, created_at_ms_epoch,
         last_updated_at_ms_epoch, segments, succeeded_units, failed_units,
         blocked_units, active_units, migrated_bytes, message);

/**
 * @brief Response structure for QueryTask operation
 */
struct QueryTaskResponse {
    UUID id;
    TaskType type;
    TaskStatus status;
    int64_t created_at_ms_epoch;
    int64_t last_updated_at_ms_epoch;
    UUID assigned_client;
    std::string message;

    QueryTaskResponse() = default;
    QueryTaskResponse(const Task& task)
        : id(task.id),
          type(task.type),
          status(task.status),
          created_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.created_at.time_since_epoch())
                  .count())),
          last_updated_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.last_updated_at.time_since_epoch())
                  .count())),
          assigned_client(task.assigned_client),
          message(task.message) {}
};
YLT_REFL(QueryTaskResponse, id, type, status, created_at_ms_epoch,
         last_updated_at_ms_epoch, assigned_client, message);

/**
 * @brief Task execution structure
 */
struct TaskAssignment {
    UUID id;
    TaskType type;
    std::string payload;
    int64_t created_at_ms_epoch;
    uint32_t max_retry_attempts;

    TaskAssignment() = default;
    TaskAssignment(const Task& task)
        : id(task.id),
          type(task.type),
          payload(task.payload),
          created_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.created_at.time_since_epoch())
                  .count())),
          max_retry_attempts(task.max_retry_attempts) {}
};
YLT_REFL(TaskAssignment, id, type, payload, created_at_ms_epoch,
         max_retry_attempts);

/**
 * @brief Task update structure
 */
struct TaskCompleteRequest {
    UUID id;
    TaskStatus status;
    std::string message;

    TaskCompleteRequest() = default;
};
YLT_REFL(TaskCompleteRequest, id, status, message);

struct BatchGetOffloadObjectResponse {
    uint64_t batch_id;
    std::vector<uint64_t> pointers;
    std::string transfer_engine_addr;
    uint64_t gc_ttl_ms;

    BatchGetOffloadObjectResponse() : batch_id(0), gc_ttl_ms(0) {}
    BatchGetOffloadObjectResponse(uint64_t batch_id_param,
                                  std::vector<uint64_t>&& pointers_param,
                                  std::string transfer_engine_addr_param,
                                  uint64_t gc_ttl_ms_param)
        : batch_id(batch_id_param),
          pointers(std::move(pointers_param)),
          transfer_engine_addr(std::move(transfer_engine_addr_param)),
          gc_ttl_ms(gc_ttl_ms_param) {}
};
YLT_REFL(BatchGetOffloadObjectResponse, batch_id, pointers,
         transfer_engine_addr, gc_ttl_ms);

// ── GDS offload space reservation types ──

struct OffloadSpaceReservation {
    // The key this reservation belongs to (tenant-scoped storage key).
    // Carried explicitly so the client matches reservations to keys by
    // name instead of by fragile positional alignment against the request.
    std::string key;
    uint64_t offset;       // file offset for cuFile DMA write
    uint32_t record_size;  // total record size (header + key + pad + value)
    uint32_t value_size;   // value portion size

    OffloadSpaceReservation() : offset(0), record_size(0), value_size(0) {}
    OffloadSpaceReservation(std::string k, uint64_t off, uint32_t rsize,
                            uint32_t vsize)
        : key(std::move(k)),
          offset(off),
          record_size(rsize),
          value_size(vsize) {}
};
YLT_REFL(OffloadSpaceReservation, key, offset, record_size, value_size);

struct BatchReserveOffloadSpaceRequest {
    // Tenant-scoped storage keys (MakeTenantScopedStorageKey).  The store
    // keeps them as-is in its backend so the read path (which also looks
    // up scoped keys) finds the records.
    std::vector<std::string> keys;
    std::vector<uint64_t> value_sizes;

    BatchReserveOffloadSpaceRequest() = default;
    BatchReserveOffloadSpaceRequest(std::vector<std::string> k,
                                    std::vector<uint64_t> s)
        : keys(std::move(k)), value_sizes(std::move(s)) {}
};
YLT_REFL(BatchReserveOffloadSpaceRequest, keys, value_sizes);

struct BatchReserveOffloadSpaceResponse {
    // One entry per successfully reserved key; keys that failed
    // allocation are simply absent (the client treats a missing key
    // as a failed reservation).
    std::vector<OffloadSpaceReservation> reservations;
    // Absolute path to the shared data file for cuFile DMA open.
    std::string data_file_path;

    BatchReserveOffloadSpaceResponse() = default;
};
YLT_REFL(BatchReserveOffloadSpaceResponse, reservations, data_file_path);

struct BatchCompleteOffloadSpaceRequest {
    std::vector<std::string> keys;  // tenant-scoped keys, DMA completed

    BatchCompleteOffloadSpaceRequest() = default;
    explicit BatchCompleteOffloadSpaceRequest(std::vector<std::string> k)
        : keys(std::move(k)) {}
};
YLT_REFL(BatchCompleteOffloadSpaceRequest, keys);

}  // namespace mooncake
