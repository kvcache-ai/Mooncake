#include "master_admin_adapter.h"

#include "common/scoped_vlog_timer.h"
#include "master_metric_manager.h"
#include "master_service.h"
#include "request_tenant.h"

namespace mooncake {

tl::expected<GetReplicaListResponse, ErrorCode>
MasterAdminAdapter::GetReplicaListForAdmin(const std::string& key,
                                           const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "GetReplicaListForAdmin");
    timer.LogRequest("key=", key);
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.GetReplicaListForAdmin(key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterAdminAdapter::BatchGetReplicaListForAdmin(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchGetReplicaListForAdmin(
                keys, resolved_tenant_id);
        });
}

tl::expected<std::vector<std::string>, ErrorCode>
MasterAdminAdapter::GetAllKeysForAdmin() {
    // Compatibility endpoint: /get_all_keys historically listed only the
    // default tenant's keys.
    return master_service_.GetAllKeys(TenantId::Default());
}

std::vector<tl::expected<void, ErrorCode>>
MasterAdminAdapter::BatchUpdateSoftPin(const std::vector<std::string>& keys,
                                       uint64_t ttl_ms,
                                       const std::string& tenant_id) {
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpdateSoftPin(keys, resolved_tenant_id,
                                                      ttl_ms);
        });
}

std::vector<tl::expected<void, ErrorCode>> MasterAdminAdapter::BatchRemove(
    const std::vector<std::string>& keys, bool force,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchRemove");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys, ", force=", force);
    MasterMetricManager::instance().inc_remove_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchRemove(keys, resolved_tenant_id, force);
        });

    size_t failure_count = 0;
    for (const auto& result : results) {
        if (!result.has_value()) {
            failure_count++;
        }
    }
    if (failure_count > 0) {
        MasterMetricManager::instance().inc_remove_failures(failure_count);
    }

    timer.LogResponse("total=", total_keys, ", failures=", failure_count);
    return results;
}

long MasterAdminAdapter::RemoveAll(bool force, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force,
                     ", tenant_id=", tenant_id);
    MasterMetricManager::instance().inc_remove_all_requests();
    // Empty tenant_id => clear ALL tenants (broadcast SSD signal to every
    // client, overlapping with metadata deletion). A specific tenant_id =>
    // scoped clear (only signal clients owning that tenant's disk replicas).
    if (tenant_id.empty()) {
        long result = master_service_.RemoveAll(force);
        timer.LogResponse("items_removed=", result);
        return result;
    }
    auto resolved_tenant_id = ResolveRequestTenantId(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue);
    if (!resolved_tenant_id) {
        // Keep the legacy scalar wire result; unlike the other tenant-bearing
        // RPCs, RemoveAll cannot propagate an ErrorCode without a wire change.
        LOG(WARNING) << "RemoveAll rejected an invalid tenant id";
        timer.LogResponse("error=", toString(resolved_tenant_id.error()));
        return 0;
    }
    long result = master_service_.RemoveAll(*resolved_tenant_id, force);
    timer.LogResponse("items_removed=", result);
    return result;
}

tl::expected<std::vector<std::string>, ErrorCode>
MasterAdminAdapter::GetAllSegmentsForAdmin() {
    return master_service_.GetAllSegments();
}

tl::expected<std::vector<SegmentDetailInfo>, ErrorCode>
MasterAdminAdapter::GetSegmentsDetailForAdmin() {
    return master_service_.GetSegmentsDetail();
}

tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode>
MasterAdminAdapter::QuerySegmentForAdmin(const std::string& segment) {
    return master_service_.QuerySegments(segment);
}

tl::expected<SegmentStatus, ErrorCode> MasterAdminAdapter::QuerySegmentStatus(
    const std::string& segment_name) {
    return master_service_.QuerySegmentStatus(segment_name);
}

tl::expected<void, ErrorCode> MasterAdminAdapter::SetSegmentStatus(
    const std::string& segment_name, SegmentStatus status) {
    return master_service_.SetSegmentStatus(segment_name, status);
}

tl::expected<int, ErrorCode> MasterAdminAdapter::GetDfsShardCount() const {
    return master_service_.GetDfsShardCount();
}

tl::expected<int, ErrorCode> MasterAdminAdapter::ExpandDfsShards(
    int shard_count) {
    return master_service_.ExpandDfsShards(shard_count);
}

tl::expected<UUID, ErrorCode> MasterAdminAdapter::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    return master_service_.CreateDrainJob(request);
}

tl::expected<QueryJobResponse, ErrorCode> MasterAdminAdapter::QueryDrainJob(
    const UUID& job_id) {
    return master_service_.QueryDrainJob(job_id);
}

tl::expected<void, ErrorCode> MasterAdminAdapter::CancelDrainJob(
    const UUID& job_id) {
    return master_service_.CancelDrainJob(job_id);
}

tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
MasterAdminAdapter::ListTenantQuotaSnapshots() {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return quota->ListSnapshots();
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
MasterAdminAdapter::GetTenantQuotaSnapshot(const std::string& tenant_id) {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return WithRequestTenant(
        tenant_id,
        [&](const TenantId& resolved_tenant_id)
            -> tl::expected<TenantQuotaSnapshot, ErrorCode> {
            auto snapshot = quota->GetSnapshot(resolved_tenant_id);
            if (!snapshot.has_value()) {
                return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            }
            return snapshot.value();
        });
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
MasterAdminAdapter::UpsertTenantQuotaPolicy(const std::string& tenant_id,
                                            uint64_t requested_quota_bytes) {
    TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return quota->UpsertPolicy(resolved_tenant_id, requested_quota_bytes);
}

tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
MasterAdminAdapter::DeleteTenantQuotaPolicy(const std::string& tenant_id) {
    TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return master_service_.DeleteTenantQuotaPolicy(resolved_tenant_id);
}

tl::expected<uint64_t, ErrorCode>
MasterAdminAdapter::GetTenantQuotaAllocatableCapacityBytes() {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return quota->AllocatableCapacityBytes();
}

TieredStorageUsageSnapshot MasterAdminAdapter::GetStorageUsageSnapshot() const {
    return master_service_.GetStorageUsageSnapshot();
}

AdminKvEventStatus MasterAdminAdapter::GetKvEventStatus() const {
    const auto stats = master_service_.GetKvEventStats();
    return {master_service_.KvEventsEnabled(), stats.published_batches,
            stats.published_events, stats.dropped_events,
            stats.skipped_keyless_events};
}

}  // namespace mooncake
