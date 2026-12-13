#pragma once

#include <algorithm>
#include <optional>

#include <ylt/util/tl/expected.hpp>

#include "types.h"
#include "replica.h"
#include "task_manager.h"
#include "weight_management.h"

namespace mooncake {

template <typename T>
using WeightRpcResult =
    tl::expected<tl::expected<T, WeightManagementError>, ErrorCode>;

struct ObjectMeta {
    std::string key;
    std::optional<uint64_t> object_checksum;
    uint64_t shared_kv_allocation_id = 0;
};
YLT_REFL(ObjectMeta, key, object_checksum, shared_kv_allocation_id);

struct SharedKvObjectRef {
    std::string key;
    uint64_t allocation_id = 0;
};
YLT_REFL(SharedKvObjectRef, key, allocation_id);

enum class ReplicaActionType {
    ADD = 0,
};

struct ReplicaActionProposal {
    ReplicaActionType action{ReplicaActionType::ADD};
    UUID proposal_id{};
    std::string tenant_id{"default"};
    std::string key;
    std::string requester_domain;
    uint64_t observed_version_epoch{0};
    uint64_t object_size_bytes{0};
    std::string target_domain;
    std::optional<std::string> preferred_target_segment;
    int64_t expire_at_ms_epoch{0};
};
YLT_REFL(ReplicaActionProposal, action, proposal_id, tenant_id, key,
         requester_domain, observed_version_epoch, object_size_bytes,
         target_domain, preferred_target_segment, expire_at_ms_epoch);

struct ReplicaActionLease {
    UUID proposal_id{};
    UUID lease_id{};
    ReplicaActionType action{ReplicaActionType::ADD};
    std::string tenant_id{"default"};
    std::string key;
    std::string source_segment;
    std::string target_segment;
    std::string target_domain;
    uint64_t version_epoch{0};
    int64_t expire_at_ms_epoch{0};
    UUID task_id{};
};
YLT_REFL(ReplicaActionLease, proposal_id, lease_id, action, tenant_id, key,
         source_segment, target_segment, target_domain, version_epoch,
         expire_at_ms_epoch, task_id);

/**
 * @brief Response structure for Ping operation
 */
struct PingResponse {
    ViewVersionId view_version_id;
    ClientStatus client_status;
    struct_pack::compatible<UUID, 1> kvcs_index_epoch;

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
YLT_REFL(PingResponse, view_version_id, client_status, kvcs_index_epoch);

struct KvcsIndexToken {
    UUID master_epoch{};
    uint64_t registration_seq = 0;
};
YLT_REFL(KvcsIndexToken, master_epoch, registration_seq);

struct KvcsIndexDescriptor {
    uint64_t object_size = 0;
    KvcsIndexToken token;
    uint64_t chunk_size =
        0;  // Unknown if zero, inline if equal to object_size.
};
YLT_REFL(KvcsIndexDescriptor, object_size, token, chunk_size);

struct KvcsIndexWrite {
    std::string key;
    uint64_t object_size = 0;
    uint64_t chunk_size = 0;
};
YLT_REFL(KvcsIndexWrite, key, object_size, chunk_size);

struct KvcsIndexRemoval {
    std::string key;
    uint64_t registration_seq = 0;
};
YLT_REFL(KvcsIndexRemoval, key, registration_seq);

struct KvcsProbeObject {
    std::string key;
    uint64_t object_size = 0;
    uint64_t chunk_size = 0;
};
YLT_REFL(KvcsProbeObject, key, object_size, chunk_size);

struct KvcsProbeRegistration {
    std::string backend_id;
    std::string rpc_address;
};
YLT_REFL(KvcsProbeRegistration, backend_id, rpc_address);

/**
 * @brief Response structure for GetReplicaList operation
 */
struct GetReplicaListResponse {
    std::vector<Replica::Descriptor> replicas;
    uint64_t lease_ttl_ms;
    std::optional<uint64_t> object_checksum;
    // The tenant the master resolved the query to: the requesting tenant when
    // tenant isolation is on, "default" otherwise. Readers forward it in
    // VerifyDiskReplicaRequest so the replica owner probes and evicts under
    // the exact scope the write path used. Empty when the master predates
    // this field.
    struct_pack::compatible<std::string, 1> resolved_tenant_id;
    struct_pack::compatible<KvcsIndexDescriptor, 2> kvcs_index;

    GetReplicaListResponse() : lease_ttl_ms(0) {}
    GetReplicaListResponse(
        std::vector<Replica::Descriptor>&& replicas_param,
        uint64_t lease_ttl_ms_param,
        std::optional<uint64_t> object_checksum_param = std::nullopt)
        : replicas(std::move(replicas_param)),
          lease_ttl_ms(lease_ttl_ms_param),
          object_checksum(object_checksum_param) {}
};
YLT_REFL(GetReplicaListResponse, replicas, lease_ttl_ms, object_checksum,
         resolved_tenant_id, kvcs_index);

// Request-local provider metadata. It travels with client-side cached query
// results and is never persisted by the Master.
struct ProviderShardReadContext {
    uint32_t shard_id = 0;
    uint64_t size = 0;
};
YLT_REFL(ProviderShardReadContext, shard_id, size);

struct ProviderReadContext {
    ReplicaID replica_id = 0;
    std::string logical_key;
    uint32_t total_shard = 1;
    uint64_t total_size = 0;
    std::vector<ProviderShardReadContext> shards;
    bool layout_known = true;
    // The outer envelope carries tokens; nested compatible fields are skipped.
    std::optional<KvcsIndexToken> kvcs_index_token;
    UUID write_generation{};
};
YLT_REFL(ProviderReadContext, replica_id, logical_key, total_shard, total_size,
         shards, layout_known, write_generation);

struct CachedQueryResultResponse {
    bool success;
    GetReplicaListResponse value;
    ErrorCode error;
    struct_pack::compatible<std::vector<ProviderReadContext>, 1>
        provider_read_contexts;
    struct_pack::compatible<std::vector<std::optional<KvcsIndexToken>>, 3>
        kvcs_index_tokens;

    CachedQueryResultResponse()
        : success(false), value(), error(ErrorCode::INVALID_PARAMS) {}
    CachedQueryResultResponse(
        GetReplicaListResponse&& value_param,
        std::vector<ProviderReadContext>&& provider_contexts = {})
        : success(true), value(std::move(value_param)), error(ErrorCode::OK) {
        if (std::any_of(provider_contexts.begin(), provider_contexts.end(),
                        [](const auto& context) {
                            return context.kvcs_index_token.has_value();
                        })) {
            std::vector<std::optional<KvcsIndexToken>> tokens;
            tokens.reserve(provider_contexts.size());
            for (const auto& context : provider_contexts)
                tokens.push_back(context.kvcs_index_token);
            kvcs_index_tokens.emplace(std::move(tokens));
        }
        provider_read_contexts.emplace(std::move(provider_contexts));
    }
    CachedQueryResultResponse(ErrorCode error_param)
        : success(false), value(), error(error_param) {}

    std::vector<ProviderReadContext> ProviderReadContexts() const {
        auto contexts = provider_read_contexts.has_value()
                            ? provider_read_contexts.value()
                            : std::vector<ProviderReadContext>{};
        if (kvcs_index_tokens.has_value() &&
            kvcs_index_tokens->size() == contexts.size()) {
            for (size_t i = 0; i < contexts.size(); ++i)
                contexts[i].kvcs_index_token = (*kvcs_index_tokens)[i];
        }
        return contexts;
    }
};
YLT_REFL(CachedQueryResultResponse, success, value, error,
         provider_read_contexts, kvcs_index_tokens);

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
    CANCELING,
    TIMED_OUT,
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
        case JobStatus::CANCELING:
            os << "CANCELING";
            break;
        case JobStatus::TIMED_OUT:
            os << "TIMED_OUT";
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

struct DrainJobListRequest {
    std::optional<JobStatus> status;
    std::optional<std::string> segment;
    std::string page_token;
    uint32_t limit = 100;
};
YLT_REFL(DrainJobListRequest, status, segment, page_token, limit);

struct ListDrainJobsResponse {
    std::vector<QueryJobResponse> jobs;
    std::string next_page_token;
};
YLT_REFL(ListDrainJobsResponse, jobs, next_page_token);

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

struct ListTasksResponse {
    std::vector<QueryTaskResponse> tasks;
    std::string next_page_token;
};
YLT_REFL(ListTasksResponse, tasks, next_page_token);

/**
 * @brief Task execution structure
 */
struct TaskAssignment {
    UUID id;
    TaskType type;
    std::string payload;
    int64_t created_at_ms_epoch;
    uint32_t max_retry_attempts;
    struct_pack::compatible<bool, 1> retry_capacity_on_master;

    TaskAssignment() = default;
    TaskAssignment(const Task& task)
        : id(task.id),
          type(task.type),
          payload(task.payload),
          created_at_ms_epoch(static_cast<int64_t>(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task.created_at.time_since_epoch())
                  .count())),
          max_retry_attempts(task.max_retry_attempts) {
        if (task.retained_by_drain) {
            retry_capacity_on_master = true;
        }
    }
};
YLT_REFL(TaskAssignment, id, type, payload, created_at_ms_epoch,
         max_retry_attempts, retry_capacity_on_master);

/**
 * @brief Task update structure
 */
struct TaskCompleteRequest {
    UUID id;
    TaskStatus status;
    std::string message;
    struct_pack::compatible<bool, 1> target_allocation_failed;

    TaskCompleteRequest() = default;
};
YLT_REFL(TaskCompleteRequest, id, status, message, target_allocation_failed);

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

// Verify request on the offload RPC server. Offload files are written under
// the object's recorded tenant, which is not necessarily the owning client's
// own tenant, so the reader ships its own tenant along: the master only ever
// shows a reader replicas of its own tenant's objects, which makes the
// reader's tenant the same scope the write path used.
//
// resolved_tenant_id carries the tenant the master resolved for the reader's
// query, forwarded verbatim from GetReplicaListResponse. That is the exact
// scope the write path used, so an owner that sees it probes and evicts under
// it alone and skips the default-scope ambiguity probe entirely; with tenant
// isolation on, a same-named healthy object under the default scope no longer
// shields a dangling tenant-scoped replica from eviction. Empty when the
// reader or the master predates the field: the owner keeps the old
// probe-both-scopes behavior.
//
// replica_ids is parallel to keys and carries the id of the replica the
// reader failed on, taken from the replica descriptor the master handed out.
// The owner forwards it as an eviction precondition: the master evicts only
// when its current record is still that replica, so a replica replaced
// between the reader's query and the verify is left untouched and the reader
// re-queries to discover the replacement. When the reader predates the field
// the owner cannot enforce the precondition and reports undetermined for the
// key rather than falling back to an unconditional eviction.
struct VerifyDiskReplicaRequest {
    std::string tenant_id;
    std::vector<std::string> keys;
    struct_pack::compatible<std::string, 1> resolved_tenant_id;
    struct_pack::compatible<std::vector<uint64_t>, 2> replica_ids;

    VerifyDiskReplicaRequest() = default;
    VerifyDiskReplicaRequest(std::string tenant_id_param,
                             std::vector<std::string> keys_param)
        : tenant_id(std::move(tenant_id_param)), keys(std::move(keys_param)) {}
};
YLT_REFL(VerifyDiskReplicaRequest, tenant_id, keys, resolved_tenant_id,
         replica_ids);

// Answer to a replica verify on the offload RPC server: per-key what the
// owner found and did. 1 = backing file present (reader retries the same
// replica), 0 = the replica the reader failed on is no longer in the master's
// metadata (the owner evicted it, or a replacement superseded it; the reader
// re-queries), 2 = the owner could not determine (storage layer trouble, the
// reader shipped no replica id to enforce, or the eviction did not go
// through) — a reader must never treat an undetermined answer as gone.
struct VerifyDiskReplicaResponse {
    std::vector<uint8_t> states;

    VerifyDiskReplicaResponse() = default;
    explicit VerifyDiskReplicaResponse(std::vector<uint8_t> states_param)
        : states(std::move(states_param)) {}
};
YLT_REFL(VerifyDiskReplicaResponse, states);

}  // namespace mooncake
