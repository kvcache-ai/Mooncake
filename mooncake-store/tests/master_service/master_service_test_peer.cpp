#include "master_service/master_service_test_peer.h"

#include <algorithm>
#include <cassert>
#include <limits>
#include <mutex>

#include "storage/distributed/kvcs/kvcs_capacity_provider.h"

namespace mooncake::test {

ErrorCode MasterServiceTestPeer::SetBatchOpLogBackendForTesting(
    std::shared_ptr<HaKvBackend> backend) {
    // Explicit test injection keeps the zero-view fixture API. A configured
    // view still exercises the production fenced path.
    return service_.InitializeBatchOpLogWriter(std::move(backend),
                                               service_.view_version_ > 0);
}

void MasterServiceTestPeer::SetBatchOpLogWriterFactoryForTesting(
    MasterService::BatchOpLogWriterFactory factory) {
    assert(factory);
    assert(!service_.ordered_oplog_writer_);
    service_.batch_oplog_writer_factory_ = std::move(factory);
}

std::string MasterServiceTestPeer::SerializeMetadataForOpLogForTesting(
    MasterService& service, const ObjectMetadata& metadata) {
    return service.SerializeMetadataForOpLog(metadata);
}

std::string MasterServiceTestPeer::
    SerializeMetadataForOpLogFromReplicaDescriptorsForTesting(
        MasterService& service, const ObjectMetadata& metadata,
        const std::vector<Replica::Descriptor>& replicas) {
    return service.SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                   replicas);
}

UUID MasterServiceTestPeer::GetLastWriter(MasterService& service,
                                          const TenantId& tenant_id,
                                          const std::string& key,
                                          size_t part_index) {
    MetadataAccessorRO access(
        &service, service.MakeObjectIdentityForRequest(key, tenant_id));
    if (!access.IsPublished()) {
        return {};
    }
    const auto* attempt = access.Get().GetAttempt(part_index);
    return attempt != nullptr ? attempt->writer : UUID{};
}

size_t MasterServiceTestPeer::GetPartCount(MasterService& service,
                                           const TenantId& tenant_id,
                                           const std::string& key) {
    MetadataAccessorRO access(
        &service, service.MakeObjectIdentityForRequest(key, tenant_id));
    if (!access.IsPublished()) {
        return 0;
    }
    return access.Get().PartCount();
}

bool MasterServiceTestPeer::GetReadable(MasterService& service,
                                        const TenantId& tenant_id,
                                        const std::string& key) {
    MetadataAccessorRO access(
        &service, service.MakeObjectIdentityForRequest(key, tenant_id));
    return access.IsPublished() && access.Get().IsReadable();
}

MasterService& MasterServiceTestPeer::ServiceOf(WrappedMasterService& service) {
    return service.master_service_;
}

void MasterServiceTestPeer::RunBatchEvictForTesting(
    double evict_ratio_target, double evict_ratio_lowerbound) {
    service_.BatchEvict(evict_ratio_target, evict_ratio_lowerbound);
}

void MasterServiceTestPeer::RunNoFBatchEvictForTesting(
    double evict_ratio_target, double evict_ratio_lowerbound) {
    service_.NoFBatchEvict(evict_ratio_target, evict_ratio_lowerbound);
}

void MasterServiceTestPeer::RunDfsEvictionForTesting() {
    service_.RunDfsEviction();
}

void MasterServiceTestPeer::ConfigureKvcsCapacityForTesting(
    std::unique_ptr<KvcsCapacityProvider> provider, bool eviction_enabled,
    double high_watermark, double low_watermark) {
    service_.enable_dfs_ = true;
    service_.use_kvcs_ = true;
    service_.dfs_kvcs_capacity_provider_ = std::move(provider);
    service_.dfs_kvcs_eviction_enabled_ = eviction_enabled;
    service_.dfs_kvcs_eviction_high_watermark_ = high_watermark;
    service_.dfs_kvcs_eviction_low_watermark_ = low_watermark;
    service_.InitKvcsDfsEviction();
}

void MasterServiceTestPeer::RefreshKvcsDfsUsageForTesting() {
    service_.RefreshKvcsDfsUsage();
}

void MasterServiceTestPeer::CleanupHttpMetadataForTesting(
    const std::string& segment_name) {
    service_.cleanupHttpMetadata(segment_name);
}

size_t MasterServiceTestPeer::HttpMetadataCleanupQueueSizeForTesting() const {
    std::lock_guard<std::mutex> lk(service_.http_metadata_cleanup_mutex_);
    return service_.http_metadata_cleanup_queue_.size();
}

void MasterServiceTestPeer::RunTenantEvictForTesting() {
    // The policy throttles its pass; a test asks for one now.
    service_.tenant_quota_policy_->next_eviction_check_ = {};
    service_.tenant_quota_policy_->OnMaintenance();
}

void MasterServiceTestPeer::SetKvTenantEpochTrackingForTesting(bool enabled) {
    service_.kv_track_tenant_epochs_ = enabled;
}

void MasterServiceTestPeer::SetRemoveAllTenantHookForTesting(
    std::function<void(const TenantId&)> hook) {
    service_.kv_remove_all_tenant_hook_ = std::move(hook);
}

uint64_t MasterServiceTestPeer::GetKvClearedPublishedForTesting() const {
    return service_.kv_cleared_published_.load(std::memory_order_relaxed);
}

uint64_t MasterServiceTestPeer::GetKvClearedSuppressedForTesting() const {
    return service_.kv_cleared_suppressed_by_epoch_.load(
        std::memory_order_relaxed);
}

void MasterServiceTestPeer::SetNoFProbeFnForTesting(
    MasterService::NoFProbeFn fn) {
#ifdef USE_NOF
    std::lock_guard<std::mutex> lock(service_.nof_probe_fn_mutex_);
    if (fn) {
        service_.nof_probe_fn_ = std::move(fn);
        return;
    }
    service_.nof_probe_fn_ = &MasterService::DefaultProbeNofSegment;
#else
    (void)fn;
#endif
}

size_t MasterServiceTestPeer::GetMountedNoFSegmentCountForTesting() {
    std::vector<MountedNoFSegmentSnapshot> mounted_segments;
    service_.nof_segment_manager_.GetMountedSegmentsSnapshot(mounted_segments);
    return mounted_segments.size();
}

bool MasterServiceTestPeer::IsNoFSegmentMountedForTesting(
    const UUID& segment_id) {
    std::vector<MountedNoFSegmentSnapshot> mounted_segments;
    service_.nof_segment_manager_.GetMountedSegmentsSnapshot(mounted_segments);
    return std::any_of(
        mounted_segments.begin(), mounted_segments.end(),
        [&segment_id](const MountedNoFSegmentSnapshot& snapshot) {
            return snapshot.segment_id == segment_id &&
                   snapshot.status == SegmentStatus::OK;
        });
}

std::optional<uint32_t>
MasterServiceTestPeer::GetNoFHeartbeatFailureCountForTesting(
    const UUID& segment_id) {
    std::lock_guard<std::mutex> lock(service_.nof_heartbeat_mutex_);
    auto it = service_.nof_heartbeat_states_.find(segment_id);
    if (it == service_.nof_heartbeat_states_.end()) {
        return std::nullopt;
    }
    return it->second.consecutive_failures;
}

size_t MasterServiceTestPeer::RunPromotionCandidateRetryForTesting() {
    return service_.RunPromotionCandidateRetry();
}

size_t MasterServiceTestPeer::CountCandidatesForTesting(
    const TenantId& tenant_id) {
    // The count is the tenant's share of the retry index; the candidate state
    // itself lives on each object.
    const auto& tracker = service_.promotion_candidates_;
    std::lock_guard<std::mutex> lock(tracker.mutex_);
    return std::count_if(
        tracker.due_.begin(), tracker.due_.end(),
        [&](const auto& entry) { return entry.first.tenant_id == tenant_id; });
}

void MasterServiceTestPeer::ResetCandidateBackoffsForTesting() {
    const auto epoch = std::chrono::steady_clock::time_point{};
    auto& tracker = service_.promotion_candidates_;
    // The index only names keys, so each key is resolved again under its
    // shard lock and refiled as due now.
    for (const auto& [tenant_id, key] :
         tracker.Due(std::chrono::steady_clock::time_point::max(),
                     std::numeric_limits<size_t>::max())) {
        MasterService::MetadataAccessorRW accessor(
            &service_, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                     .user_key = key});
        if (accessor.Exists() && accessor.GetState().promotion_candidate()) {
            accessor.GetState().promotion_candidate()->retry_after = epoch;
            tracker.File(tenant_id, key, epoch);
        }
    }
}

size_t MasterServiceTestPeer::SoftPinHeapSize() const {
    const auto& index = service_.soft_pin_deadline_index_;
    std::lock_guard lock(index.mutex_);
    return index.heap_.size();
}

size_t MasterServiceTestPeer::SoftPinRegistrationCount() const {
    const auto& index = service_.soft_pin_deadline_index_;
    std::lock_guard lock(index.mutex_);
    return index.registrations_.size();
}

tl::expected<void, ErrorCode>
MasterServiceTestPeer::RunTwoPhaseRemountForTesting(
    const std::vector<Segment>& segments, const UUID& client_id,
    const std::function<void()>& after_import_before_commit) {
    auto remount = service_.client_sessions_.BeginRemount(client_id);
    if (!remount) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::vector<MasterService::RemountSegmentPlan> plans;
    auto status =
        service_.PrepareRemountPlans(segments, client_id, *remount, plans);
    if (!status) {
        return tl::make_unexpected(status.error());
    }
    if (*status != MasterService::RemountPrepareStatus::kNeedsImport) {
        return {};
    }
    for (auto& plan : plans) {
        auto err = MasterService::ImportRemountAllocator(
            plan, service_.memory_allocator_type_);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }
    if (after_import_before_commit) {
        after_import_before_commit();
    }
    auto committed = service_.CommitRemountPlans(segments, *remount, plans);
    if (!committed) {
        return tl::make_unexpected(committed.error());
    }
    if (!*committed) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return {};
}

void MasterServiceTestPeer::TriggerDrainJobTimeoutForTesting(
    MasterService& service, const UUID& job_id) {
    std::shared_ptr<MasterService::DrainJob> job;
    {
        std::lock_guard<std::mutex> lock(service.job_mutex_);
        auto it = service.drain_jobs_.find(job_id);
        if (it == service.drain_jobs_.end()) {
            return;
        }
        job = it->second;
    }
    (void)service.ApplyDrainJobTimeout(*job);
}

void MasterServiceTestPeer::RescheduleDrainJobDeadlineForTesting(
    MasterService& service, const UUID& job_id,
    std::chrono::steady_clock::time_point deadline) {
    std::shared_ptr<MasterService::DrainJob> job;
    {
        std::lock_guard<std::mutex> lock(service.job_mutex_);
        auto it = service.drain_jobs_.find(job_id);
        if (it == service.drain_jobs_.end()) {
            return;
        }
        job = it->second;
    }
    service.drain_job_deadline_scheduler_.RemoveIf(
        [&](const std::weak_ptr<MasterService::DrainJob>& weak_job) {
            return weak_job.lock() == job;
        });
    service.drain_job_deadline_scheduler_.Schedule(job, deadline);
}

bool MasterServiceTestPeer::SetPutStartTimeForTesting(
    const TenantId& tenant_id, const std::string& key,
    std::chrono::system_clock::time_point put_start_time) {
    auto guard = WriteObject(
        service_, ObjectIdentity{.tenant_id = tenant_id, .user_key = key});
    if (!guard.has_value() || !guard->has_object()) {
        return false;
    }
    auto* attempt = guard->metadata().MutableAttempt(0);
    if (attempt == nullptr) {
        return false;
    }
    attempt->started = put_start_time;
    return true;
}

}  // namespace mooncake::test
