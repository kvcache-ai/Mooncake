#pragma once

#include "admin_service_port.h"

namespace mooncake {

class MasterService;

// The serving term owns both the facade and this adapter. Admin requests
// retain their common owner through an aliasing shared_ptr.
class MasterAdminAdapter : public AdminServicePort {
   public:
    explicit MasterAdminAdapter(MasterService& service)
        : master_service_(service) {}

    tl::expected<GetReplicaListResponse, ErrorCode> GetReplicaListForAdmin(
        const std::string& key, const std::string& tenant_id) override;
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
    BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                const std::string& tenant_id) override;
    tl::expected<std::vector<std::string>, ErrorCode> GetAllKeysForAdmin()
        override;
    std::vector<tl::expected<void, ErrorCode>> BatchUpdateSoftPin(
        const std::vector<std::string>& keys, uint64_t ttl_ms,
        const std::string& tenant_id) override;
    std::vector<tl::expected<void, ErrorCode>> BatchRemove(
        const std::vector<std::string>& keys, bool force,
        const std::string& tenant_id) override;
    long RemoveAll(bool force, const std::string& tenant_id) override;
    tl::expected<std::vector<std::string>, ErrorCode> GetAllSegmentsForAdmin()
        override;
    tl::expected<std::vector<SegmentDetailInfo>, ErrorCode>
    GetSegmentsDetailForAdmin() override;
    tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode> QuerySegmentForAdmin(
        const std::string& segment) override;
    tl::expected<SegmentStatus, ErrorCode> QuerySegmentStatus(
        const std::string& segment_name) override;
    tl::expected<void, ErrorCode> SetSegmentStatus(
        const std::string& segment_name, SegmentStatus status) override;
    tl::expected<int, ErrorCode> GetDfsShardCount() const override;
    tl::expected<int, ErrorCode> ExpandDfsShards(int shard_count) override;
    tl::expected<UUID, ErrorCode> CreateDrainJob(
        const CreateDrainJobRequest& request) override;
    tl::expected<QueryJobResponse, ErrorCode> QueryDrainJob(
        const UUID& job_id) override;
    tl::expected<void, ErrorCode> CancelDrainJob(const UUID& job_id) override;
    tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
    ListTenantQuotaSnapshots() override;
    tl::expected<TenantQuotaSnapshot, ErrorCode> GetTenantQuotaSnapshot(
        const std::string& tenant_id) override;
    tl::expected<TenantQuotaSnapshot, ErrorCode> UpsertTenantQuotaPolicy(
        const std::string& tenant_id, uint64_t requested_quota_bytes) override;
    tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
    DeleteTenantQuotaPolicy(const std::string& tenant_id) override;
    tl::expected<uint64_t, ErrorCode> GetTenantQuotaAllocatableCapacityBytes()
        override;
    TieredStorageUsageSnapshot GetStorageUsageSnapshot() const override;
    AdminKvEventStatus GetKvEventStatus() const override;

   private:
    MasterService& master_service_;
};

}  // namespace mooncake
