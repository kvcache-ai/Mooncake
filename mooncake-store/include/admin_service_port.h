#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "rpc_types.h"
#include "segment/status.h"
#include "storage_usage_provider.h"
#include "tenant/quota.h"

namespace mooncake {

struct AdminKvEventStatus {
    bool enabled;
    uint64_t published_batches;
    uint64_t published_events;
    uint64_t dropped_events;
    uint64_t skipped_keyless_events;
};

class AdminServicePort : public StorageUsageProvider {
   public:
    ~AdminServicePort() override = default;

    virtual tl::expected<GetReplicaListResponse, ErrorCode>
    GetReplicaListForAdmin(const std::string& key,
                           const std::string& tenant_id) = 0;
    virtual std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                const std::string& tenant_id) = 0;
    virtual tl::expected<std::vector<std::string>, ErrorCode>
    GetAllKeysForAdmin() = 0;
    virtual std::vector<tl::expected<void, ErrorCode>> BatchUpdateSoftPin(
        const std::vector<std::string>& keys, uint64_t ttl_ms,
        const std::string& tenant_id) = 0;
    virtual std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force,
        const std::string& tenant_id) = 0;
    virtual long RemoveAll(bool force, const std::string& tenant_id) = 0;
    virtual tl::expected<std::vector<std::string>, ErrorCode>
    GetAllSegmentsForAdmin() = 0;
    virtual tl::expected<std::vector<SegmentDetailInfo>, ErrorCode>
    GetSegmentsDetailForAdmin() = 0;
    virtual tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode>
    QuerySegmentForAdmin(const std::string& segment) = 0;
    virtual tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name) = 0;
    virtual tl::expected<void, ErrorCode> SetSegmentStatus(
        const std::string& segment_name, SegmentStatus status) = 0;
    virtual tl::expected<int, ErrorCode> GetDfsShardCount() const = 0;
    virtual tl::expected<int, ErrorCode> ExpandDfsShards(int shard_count) = 0;
    virtual tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request) = 0;
    virtual tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(
        const UUID& job_id) = 0;
    virtual tl::expected<void, ErrorCode> CancelDrainJob(
        const UUID& job_id) = 0;
    virtual tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
    ListTenantQuotaSnapshots() = 0;
    virtual tl::expected<TenantQuotaSnapshot, ErrorCode> GetTenantQuotaSnapshot(
        const std::string& tenant_id) = 0;
    virtual tl::expected<TenantQuotaSnapshot, ErrorCode>
    UpsertTenantQuotaPolicy(const std::string& tenant_id,
                            uint64_t requested_quota_bytes) = 0;
    virtual tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
    DeleteTenantQuotaPolicy(const std::string& tenant_id) = 0;
    virtual tl::expected<uint64_t, ErrorCode>
    GetTenantQuotaAllocatableCapacityBytes() = 0;
    virtual AdminKvEventStatus GetKvEventStatus() const = 0;
};

}  // namespace mooncake
