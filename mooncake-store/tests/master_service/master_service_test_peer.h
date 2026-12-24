#pragma once

#include <chrono>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "client_session/client_session_registry_test_peer.h"
#include "eviction/coordinator.h"
#include "eviction/evictor.h"
#include "master_service.h"

namespace mooncake::test {

// The single test access boundary for MasterService. Keep test-only inspection,
// mutation and synchronous drivers here, not in the production service API.
// Raw state accessors do not acquire locks. Callers must preserve the service's
// lock order; synchronous drivers must not race their background workers.
class MasterServiceTestPeer {
   public:
    explicit MasterServiceTestPeer(MasterService& service)
        : service_(service) {}

    size_t RunWeightReconciliationForTesting(uint64_t now_ms,
                                             size_t limit = 32) {
        return service_.weight_manager_.ReconcileWeightMetadataStoreOnce(now_ms,
                                                                         limit);
    }

    bool DropWeightGroupMemberForTesting(const WeightRevisionIdentity& identity,
                                         const std::string& key) {
        return service_
            .RemoveObject(key, TenantId(identity.tenant_id), true, true)
            .has_value();
    }

    using MetadataAccessorRO = MasterService::MetadataAccessorRO;
    using MetadataAccessorRW = MasterService::MetadataAccessorRW;
    using ObjectIdentity = MasterService::ObjectIdentity;
    using ObjectMetadata = mooncake::ObjectMetadata;
    using PromotionQueueResult = mooncake::PromotionQueueResult;
    using PromotionTask = mooncake::PromotionTask;
    using NamespaceEvictionResult = MasterService::NamespaceEvictionResult;

    static constexpr auto kDynamicReplicationWindowEntryLimit =
        DynamicReplicationController::kWindowEntryLimit;
    static constexpr auto kMaxPromotionExecutionFailures =
        MasterService::kMaxPromotionExecutionFailures;
    static constexpr auto kPromotionCandidateMaxRetries =
        PromotionCandidateTracker::kMaxRetries;

    ErrorCode SetBatchOpLogBackendForTesting(
        std::shared_ptr<HaKvBackend> backend);

    void SetBatchOpLogWriterFactoryForTesting(
        MasterService::BatchOpLogWriterFactory factory);

    // The OpLog payload built from one object's metadata, so a suite can name
    // the fields that payload carries.
    static std::string SerializeMetadataForOpLogForTesting(
        MasterService& service, const ObjectMetadata& metadata);
    static std::string
    SerializeMetadataForOpLogFromReplicaDescriptorsForTesting(
        MasterService& service, const ObjectMetadata& metadata,
        const std::vector<Replica::Descriptor>& replicas);

    // Drive one eviction cycle synchronously, without the periodic worker.
    void RunBatchEvictForTesting(double evict_ratio_target,
                                 double evict_ratio_lowerbound);

    void RunNoFBatchEvictForTesting(double evict_ratio_target,
                                    double evict_ratio_lowerbound);

    // Async offload-on-evict (--offload_on_evict_async).
    using AsyncEvictionTick = MasterService::AsyncEvictionTick;
    bool OffloadAsync() const { return service_.offload_async_; }
    size_t OffloadOwnerRoom() const { return service_.offload_owner_room(); }
    // Eviction's copies in flight (pending or taken), as
    // LocalSsdTaskDispatcher counts them.
    class OffloadsInFlightView {
       public:
        explicit OffloadsInFlightView(
            const mooncake::LocalSsdTaskDispatcher& task_dispatcher)
            : task_dispatcher_(task_dispatcher) {}
        uint64_t objects() const { return Sum(nullptr, nullptr, false); }
        uint64_t objects(const UUID& owner) const {
            return Sum(&owner, nullptr, false);
        }
        uint64_t bytes() const { return Sum(nullptr, nullptr, true); }
        uint64_t bytes(const TenantId& tenant_id) const {
            return Sum(nullptr, &tenant_id, true);
        }
        // Sources of copies whose object went, held for the stores still
        // copying them.
        size_t detached_sources() const {
            size_t count = 0;
            for (const auto& owner : task_dispatcher_.GetOffloadStates()) {
                count += owner.detached_sources;
            }
            return count;
        }

       private:
        uint64_t Sum(const UUID* owner, const TenantId* tenant_id,
                     bool bytes) const {
            uint64_t sum = 0;
            for (const auto& state :
                 task_dispatcher_.GetOffloadStates(tenant_id)) {
                if (owner == nullptr || state.client_id == *owner) {
                    sum += bytes ? state.bytes() : state.objects();
                }
            }
            return sum;
        }
        const mooncake::LocalSsdTaskDispatcher& task_dispatcher_;
    };
    OffloadsInFlightView OffloadsInFlight() const {
        return OffloadsInFlightView(service_.local_ssd_task_dispatcher_);
    }
    // Sets the offload_evict gauges (pending, stalled bytes) now.
    void PublishOffloadGaugesForTesting() {
        service_.PublishOffloadEvictGauges();
    }
    // One step of the eviction thread's async memory round.
    AsyncEvictionTick RunAsyncOffloadEvictionTickForTesting() {
        return service_.RunAsyncMemoryEviction();
    }
    // The eviction thread's async tick at `now`, with the sweeps it runs
    // when no round does.
    using AsyncSweeps = MasterService::AsyncSweeps;
    AsyncEvictionTick RunAsyncEvictionTickForTesting(
        std::chrono::system_clock::time_point now, AsyncSweeps& swept) {
        return service_.RunAsyncEvictionTick(now, swept);
    }
    // Whether the eviction coordinator holds memory rounds back.
    bool InEvictionBackoffForTesting() const {
        return service_.memory_coordinator().IsInMemoryNoProgressBackoff();
    }
    bool IsEvictionWaitingForNextCycleForTesting() const {
        return service_.memory_coordinator().waiting_.load(
            std::memory_order_acquire);
    }
    void SetMemoryEvictionIdleSleepForTesting(
        std::chrono::milliseconds idle_sleep) {
        service_.memory_coordinator().SetIdleSleepForTesting(idle_sleep);
    }
    // Waits out the coordinator's backoff as the eviction thread does (or
    // until a copy ends), for a test that stopped the thread. False if it
    // has not ended by `limit`.
    bool WaitOutEvictionBackoffForTesting(
        std::chrono::milliseconds limit = std::chrono::seconds(10)) {
        const auto deadline = std::chrono::steady_clock::now() + limit;
        auto& coordinator = service_.memory_coordinator();
        while (coordinator.IsInMemoryNoProgressBackoff()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            coordinator.WaitForNextCycle(/*keep_draining_memory=*/false);
        }
        return true;
    }
    // Queues `key`'s move to cold storage as the weight manager does for a
    // member of `revision`'s payload group.
    bool QueueManagedWeightMemberOffloadForTesting(
        const WeightRevisionMetadata& revision, const std::string& key) {
        return service_.QueueManagedWeightMemberOffload(revision, key);
    }

    // The expiry sweep of every namespace and of the replicas whose release
    // was deferred, as of `now`, as an eviction round runs it.
    void DiscardExpiredForTesting(std::chrono::system_clock::time_point now) {
        service_.DiscardExpired(now);
    }
    // The keys `tenant_id`'s eviction index has due at `now`, in the order a
    // walk meets them.
    std::vector<std::string> DueEvictionKeysForTesting(
        const TenantId& tenant_id, std::chrono::system_clock::time_point now) {
        std::shared_lock<std::shared_mutex> lock(service_.master_state_mutex_);
        std::vector<std::string> keys;
        const metadata::Namespace* ns = service_.namespaces_.Lookup(tenant_id);
        if (ns == nullptr) {
            return keys;
        }
        const auto cursor = ns->eviction_index().Scan(now);
        while (const auto entry = cursor->Next()) {
            keys.insert(keys.end(), entry->keys.begin(), entry->keys.end());
        }
        return keys;
    }
    // The workers memory eviction's run in `tenant_id` takes; the run's goal
    // is nothing, so it takes nothing.
    uint32_t MemoryEvictionWorkersForTesting(const TenantId& tenant_id) {
        std::shared_lock<std::shared_mutex> lock(service_.master_state_mutex_);
        return service_.memory_evictor()
            .Run(tenant_id, eviction::ByteGoal{})
            .workers;
    }
    // Stops and joins the eviction thread, so a test drives every round.
    void StopEvictionThreadForTesting() {
        service_.eviction_running_.store(false, std::memory_order_relaxed);
        service_.dfs_manager_.Stop();
        service_.kvcs_manager_.Stop();
        if (service_.eviction_thread_.joinable()) {
            service_.eviction_thread_.join();
        }
    }

    void RunDfsEvictionForTesting();

    void ConfigureKvcsCapacityForTesting(
        std::unique_ptr<KvcsCapacityProvider> provider, bool eviction_enabled,
        double high_watermark, double low_watermark);

    void RefreshKvcsDfsUsageForTesting();

    // Queue one segment through the private HTTP metadata cleanup path, as the
    // client monitor does when a client times out.
    void CleanupHttpMetadataForTesting(const std::string& segment_name);

    // Segments waiting in the remote HTTP metadata cleanup queue.
    size_t HttpMetadataCleanupQueueSizeForTesting() const;

    // Drive one tenant watermark eviction pass without the periodic worker.
    void RunTenantEvictForTesting();

    // The service's walk over the namespaces that hold objects.
    void VisitNamespaces(
        const std::function<void(const TenantId&, metadata::Namespace&)>& visit)
        const {
        service_.VisitNamespaces(visit);
    }

    // Enable epoch bookkeeping without starting a live KV event publisher.
    void SetKvTenantEpochTrackingForTesting(bool enabled);

    // Called once per tenant RemoveAll has finished removing. Tests can commit
    // into a tenant the walk already passed to pin the interleaving.
    void SetRemoveAllTenantHookForTesting(
        std::function<void(const TenantId&)> hook);

    // Counts of published clears and clears suppressed by a concurrent commit.
    uint64_t GetKvClearedPublishedForTesting() const;

    uint64_t GetKvClearedSuppressedForTesting() const;

    void SetNoFProbeFnForTesting(MasterService::NoFProbeFn fn);

    size_t GetMountedNoFSegmentCountForTesting();

    bool IsNoFSegmentMountedForTesting(const UUID& segment_id);

    std::optional<uint32_t> GetNoFHeartbeatFailureCountForTesting(
        const UUID& segment_id);

    size_t RunPromotionCandidateRetryForTesting();

    size_t CountCandidatesForTesting(const TenantId& tenant_id);

    void ResetCandidateBackoffsForTesting();

    size_t SoftPinHeapSize() const;

    size_t SoftPinRegistrationCount() const;

    static SegmentPool& GetSegmentPool(MasterService& service) {
        return service.segment_pool_;
    }
    static const SegmentPool& GetSegmentPool(const MasterService& service) {
        return service.segment_pool_;
    }

    static auto* BatchOplogStorage(MasterService& service) {
        return service.ha_journal_.storage();
    }
    static const auto* BatchOplogStorage(const MasterService& service) {
        return service.ha_journal_.storage();
    }

    static auto& ClientSessions(MasterService& service) {
        return service.client_sessions_;
    }
    static const auto& ClientSessions(const MasterService& service) {
        return service.client_sessions_;
    }
    // Registry membership by client, not a frozen copy of session state.
    static auto ClientSessionRecords(const MasterService& service) {
        return ClientSessionRegistryTestPeer::SnapshotRecords(
            service.client_sessions_);
    }
    static auto& ClientOffboarding(MasterService& service) {
        return service.client_offboarding_worker_;
    }

    static auto& DynamicReplicationWindows(MasterService& service) {
        return service.dynamic_replication_.windows_;
    }
    static const auto& DynamicReplicationWindows(const MasterService& service) {
        return service.dynamic_replication_.windows_;
    }

    // A replica-action lease is recorded per tenant and keyed by proposal id,
    // so a caller names both.
    static std::optional<ReplicaActionLease> FindDynamicReplicationLease(
        MasterService& service, const TenantId& tenant_id,
        const UUID& proposal_id) {
        return service.dynamic_replication_.FindLease(tenant_id, proposal_id);
    }

    // A tenant keeps a lease table only while one of its leases is in flight.
    static bool HasDynamicReplicationLeaseTable(
        const DynamicReplicationController& controller,
        const TenantId& tenant_id) {
        std::lock_guard<std::mutex> lock(controller.lease_mutex_);
        return controller.leases_.contains(tenant_id);
    }

    static bool EnableDfs(const MasterService& service) {
        return service.dfs_manager_.IsEnabled() ||
               service.kvcs_manager_.IsEnabled();
    }
    static bool FilesystemDfsEnabled(const MasterService& service) {
        return service.dfs_manager_.IsEnabled();
    }

    static bool UsesKvcs(const MasterService& service) {
        return service.kvcs_manager_.IsEnabled();
    }

    static auto& EnableOplog(MasterService& service) {
        return service.enable_oplog_;
    }
    static const auto& EnableOplog(const MasterService& service) {
        return service.enable_oplog_;
    }

    static auto& EvictionRunning(MasterService& service) {
        return service.eviction_running_;
    }
    static const auto& EvictionRunning(const MasterService& service) {
        return service.eviction_running_;
    }

    static auto& EvictionThread(MasterService& service) {
        return service.eviction_thread_;
    }
    static const auto& EvictionThread(const MasterService& service) {
        return service.eviction_thread_;
    }

    static void StopEvictionForTesting(MasterService& service) {
        service.eviction_running_.store(false, std::memory_order_relaxed);
        service.dfs_manager_.Stop();
        service.kvcs_manager_.Stop();
        if (service.eviction_thread_.joinable()) {
            service.eviction_thread_.join();
        }
    }

    static void StartEvictionForTesting(MasterService& service) {
        service.dfs_manager_.Start();
        service.kvcs_manager_.Start();
        if (service.eviction_thread_.joinable()) {
            return;
        }
        service.eviction_running_.store(true, std::memory_order_relaxed);
        service.eviction_thread_ =
            std::thread(&MasterService::EvictionThreadFunc, &service);
    }

    static size_t DfsBucketRecoveryWaiters(const MasterService& service) {
        return service.dfs_manager_.BucketRecoveryWaitersForTesting();
    }

    static auto& LocalSsdManager(MasterService& service) {
        return service.local_ssd_manager_;
    }
    static const auto& LocalSsdManager(const MasterService& service) {
        return service.local_ssd_manager_;
    }
    static const auto& LocalSsdMountLock(const MasterService& service) {
        return service.local_ssd_mount_lock_;
    }

    void UnregisterLocalSsdClient(const UUID& client_id) {
        std::shared_lock lock(service_.master_state_mutex_);
        (void)service_.UnregisterLocalSsdClient(client_id);
    }

    // One namespace per tenant id written to, owning that tenant's object
    // route and its group index.
    static auto& Namespaces(MasterService& service) {
        return service.namespaces_;
    }
    static const auto& Namespaces(const MasterService& service) {
        return service.namespaces_;
    }

    // The object under `object_id`, held shared or exclusively for the
    // caller's scope the way a request path holds it; nullopt when that
    // tenant is absent or the key holds no object. A test parks a path that
    // must take the key by keeping the write guard.
    static std::optional<route::ReadGuard> ReadObject(
        const MasterService& service, const ObjectIdentity& object_id) {
        const metadata::Namespace* ns =
            service.namespaces_.Lookup(object_id.tenant_id);
        return ns == nullptr ? std::nullopt
                             : ns->objects.Read(object_id.user_key);
    }
    static std::optional<route::WriteGuard> WriteObject(
        MasterService& service, const ObjectIdentity& object_id) {
        metadata::Namespace* ns =
            service.namespaces_.Lookup(object_id.tenant_id);
        return ns == nullptr ? std::nullopt
                             : ns->objects.Write(object_id.user_key);
    }

    void EraseMetadata(metadata::Namespace& ns,
                       const route::WriteGuard& guard) {
        service_.EraseMetadata(ns, guard);
    }

    static auto& NeedMemEviction(MasterService& service) {
        return service.need_mem_eviction_;
    }
    static const auto& NeedMemEviction(const MasterService& service) {
        return service.need_mem_eviction_;
    }

    static auto* OrderedOplogWriter(MasterService& service) {
        return service.ha_journal_.writer();
    }
    static const auto* OrderedOplogWriter(const MasterService& service) {
        return service.ha_journal_.writer();
    }

    static auto& PromotionAdmissionThreshold(MasterService& service) {
        return service.promotion_admission_threshold_;
    }
    static const auto& PromotionAdmissionThreshold(
        const MasterService& service) {
        return service.promotion_admission_threshold_;
    }

    static auto& PromotionCandidateCount(MasterService& service) {
        return service.promotion_candidates_.count_;
    }
    static const auto& PromotionCandidateCount(const MasterService& service) {
        return service.promotion_candidates_.count_;
    }

    static auto& PromotionInFlight(MasterService& service) {
        return service.promotion_in_flight_;
    }
    static const auto& PromotionInFlight(const MasterService& service) {
        return service.promotion_in_flight_;
    }

    static void PauseReplicaCleanup(MasterService& service) {
        service.StopReplicaCleanupWorker();
    }
    static void ResumeReplicaCleanup(MasterService& service) {
        service.StartReplicaCleanupWorker();
        service.ScheduleReplicaCleanup();
    }

    static auto& RootFsDir(MasterService& service) {
        return service.root_fs_dir_;
    }
    static const auto& RootFsDir(const MasterService& service) {
        return service.root_fs_dir_;
    }

    static auto& MasterStateMutex(MasterService& service) {
        return service.master_state_mutex_;
    }
    static const auto& MasterStateMutex(const MasterService& service) {
        return service.master_state_mutex_;
    }

    // Restore lifecycle (RFC #4700, slice 1).
    static MasterService::RestoreLifecycleState GetRestoreLifecycleState(
        MasterService& service) {
        return service.lifecycle_state_.load(std::memory_order_acquire);
    }

    // Force a lifecycle state so worker-admission can be tested without
    // running a real promotion restore.
    static void SetRestoreLifecycleStateForTesting(
        MasterService& service, MasterService::RestoreLifecycleState state) {
        service.lifecycle_state_.store(state, std::memory_order_release);
    }

    bool AdmitsBusinessWorkersForTesting() const {
        return service_.AdmitsBusinessWorkers();
    }

    static auto& SoftPinDeadlineIndex(MasterService& service) {
        return service.soft_pin_deadline_index_;
    }
    static const auto& SoftPinDeadlineIndex(const MasterService& service) {
        return service.soft_pin_deadline_index_;
    }

    static auto& TaskManager(MasterService& service) {
        return service.task_manager_;
    }
    static const auto& TaskManager(const MasterService& service) {
        return service.task_manager_;
    }

    static void StopDrainDispatchForTesting(MasterService& service) {
        service.job_dispatch_active_.store(false, std::memory_order_release);
        service.job_dispatch_timer_.reset();
    }

    static void RunDrainRoundForTesting(MasterService& service) {
        service.ProcessDrainJobs();
    }

    // Seed a full capacity queue deterministically, independent of scan order.
    static void QueueLargeWaitersForTesting(MasterService& service,
                                            const UUID& job_id,
                                            const std::string& small) {
        std::shared_ptr<MasterService::DrainJob> job;
        {
            std::lock_guard lock(service.job_mutex_);
            job = service.drain_jobs_.at(job_id);
        }
        std::lock_guard lock(job->mutex);
        service.MaybeCompleteDrainJob(*job);
        auto& plan = *job->plan;
        decltype(plan.ready) ready;
        for (auto& candidate : plan.ready) {
            if (candidate.object.key == small) {
                ready.push_back(std::move(candidate));
            } else {
                candidate.blocked = true;
                ++plan.blocked_units;
                plan.capacity_wait.push_back(std::move(candidate));
            }
        }
        plan.ready.swap(ready);
    }

    static std::string FirstCapacityWaiterForTesting(
        MasterService& service, const UUID& job_id,
        std::chrono::steady_clock::time_point* retry_at = nullptr) {
        std::shared_ptr<MasterService::DrainJob> job;
        {
            std::lock_guard lock(service.job_mutex_);
            job = service.drain_jobs_.at(job_id);
        }
        std::lock_guard lock(job->mutex);
        if (!job->plan || job->plan->capacity_wait.empty()) return {};
        const auto& first = job->plan->capacity_wait.front();
        if (retry_at) *retry_at = first.retry_at;
        return first.object.key;
    }

    static void MakeDrainRetriesDueForTesting(MasterService& service,
                                              const UUID& job_id) {
        std::shared_ptr<MasterService::DrainJob> job;
        {
            std::lock_guard lock(service.job_mutex_);
            job = service.drain_jobs_.at(job_id);
        }
        std::lock_guard lock(job->mutex);
        if (job->plan) {
            for (auto* queue :
                 {&job->plan->delayed, &job->plan->capacity_wait}) {
                for (auto& candidate : *queue) {
                    candidate.retry_at = {};
                }
            }
        }
    }

    static void TriggerDrainJobTimeoutForTesting(MasterService& service,
                                                 const UUID& job_id);

    static void RescheduleDrainJobDeadlineForTesting(
        MasterService& service, const UUID& job_id,
        std::chrono::steady_clock::time_point deadline);

    static std::unique_lock<std::mutex> LockDrainJobForTesting(
        MasterService& service, const UUID& job_id) {
        std::shared_ptr<MasterService::DrainJob> job;
        {
            std::lock_guard<std::mutex> lock(service.job_mutex_);
            auto it = service.drain_jobs_.find(job_id);
            if (it == service.drain_jobs_.end()) {
                return {};
            }
            job = it->second;
        }
        return std::unique_lock<std::mutex>(job->mutex);
    }

    static auto& TenantQuotaPolicyMutex(MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_mutex_;
    }
    static const auto& TenantQuotaPolicyMutex(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_mutex_;
    }

    static auto& TenantQuotaPolicyStore(MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_store_;
    }
    static const auto& TenantQuotaPolicyStore(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.policy_store_;
    }

    static auto& TenantQuotaRecomputeMutex(MasterService& service) {
        return service.tenant_quota_policy_->manager_.recompute_mutex_;
    }
    static const auto& TenantQuotaRecomputeMutex(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.recompute_mutex_;
    }

    static auto& TenantQuotaTable(MasterService& service) {
        return service.tenant_quota_policy_->manager_.table_;
    }
    static const auto& TenantQuotaTable(const MasterService& service) {
        return service.tenant_quota_policy_->manager_.table_;
    }

    static auto& WeightMetadata(MasterService& service) {
        return service.weight_manager_.weight_metadata_;
    }
    static auto& WeightManager(MasterService& service) {
        return service.weight_manager_;
    }
    static const auto& WeightMetadata(const MasterService& service) {
        return service.weight_manager_.weight_metadata_;
    }

    auto AddReplicaForRetainedClient(const UUID& client_id,
                                     const std::string& key,
                                     const TenantId& tenant_id,
                                     Replica& replica)
        -> tl::expected<bool, ErrorCode> {
        return service_.AddReplicaForRetainedClient(client_id, key, tenant_id,
                                                    replica);
    }

    tl::expected<uint64_t, ErrorCode> AppendOpLogVisibleBeforeDurable(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload) {
        return service_.AppendOpLogVisibleBeforeDurable(type, tenant_id, key,
                                                        payload);
    }

    tl::expected<OpLogEntry, ErrorCode> AppendOpLogWithDurableFinalize(
        OpType type, const std::string& tenant_id, const std::string& key,
        const std::string& payload,
        MasterService::DurableFinalizeCallback callback) {
        auto seq = service_.AppendOpLogWithDurableFinalize(
            type, tenant_id, key, payload, std::move(callback));
        if (!seq) {
            return tl::unexpected(seq.error());
        }
        OpLogEntry entry;
        entry.sequence_id = seq.value();
        entry.op_type = type;
        entry.tenant_id = tenant_id;
        entry.object_key = key;
        entry.payload = payload;
        return entry;
    }

    void CleanupExpiredDynamicReplicationState() {
        service_.CleanupExpiredDynamicReplicationState();
    }

    void CleanupExpiredSoftPins(
        const std::chrono::system_clock::time_point& now) {
        service_.CleanupExpiredSoftPins(now);
    }

    // The caller holds the key exclusively, as through MetadataAccessorRW.
    void ClearDynamicReplicationStateForKey(const TenantId& tenant_id,
                                            const std::string& key,
                                            route::ObjectState& state) {
        service_.dynamic_replication_.ClearPendingLocked(tenant_id, key, state);
    }

    void ClearLocalDiskHandlesOwnedBy(const UUID& owner) {
        service_.ClearLocalDiskHandlesOwnedBy(owner);
    }

    void NotifyPolicyRestored() { service_.NotifyPolicyRestored(); }
    void ClearInvalidHandles() { service_.ClearInvalidHandles(); }

    void DiscardExpiredProcessingReplicas(
        const TenantId& tenant_id,
        const std::chrono::system_clock::time_point& now) {
        if (const metadata::Namespace* ns =
                service_.namespaces_.Lookup(tenant_id)) {
            service_.DiscardExpiredProcessingReplicas(*ns, now);
        }
    }

    uint64_t ReleaseExpiredDiscardedReplicas(
        const std::chrono::system_clock::time_point& now) {
        std::shared_lock<std::shared_mutex> lock(service_.master_state_mutex_);
        return service_.ReleaseExpiredDiscardedReplicas(now);
    }

    bool SetPutStartTimeForTesting(
        const TenantId& tenant_id, const std::string& key,
        std::chrono::system_clock::time_point put_start_time);

    uint32_t DynamicReplicationAdmissionMinHits() const {
        return service_.dynamic_replication_.AdmissionMinHits();
    }

    static int64_t DynamicReplicationNowMs() {
        return DynamicReplicationController::NowMs();
    }

    uint64_t DynamicReplicationVersionEpoch(
        const ObjectMetadata& metadata) const {
        return DynamicReplicationController::VersionEpoch(metadata);
    }

    // Submits a dynamic replica proposal under the shared state lock that
    // SubmitReplicaActionProposalLocked expects.
    tl::expected<ReplicaActionLease, ErrorCode> SubmitReplicaActionProposal(
        const ReplicaActionProposal& proposal) {
        std::shared_lock<std::shared_mutex> lock(service_.master_state_mutex_);
        return service_.SubmitReplicaActionProposalLocked(proposal);
    }

    size_t EraseReplicasWithCacheTotalAccounting(
        MetadataAccessorRW& accessor,
        const std::function<bool(const Replica&)>& pred_fn,
        std::vector<ReplicaID>* erased_replica_ids = nullptr) {
        return service_.EraseReplicasWithCacheTotalAccounting(
            accessor, pred_fn, erased_replica_ids);
    }

    NamespaceEvictionResult EvictNamespaceMemory(const TenantId& tenant_id,
                                                 uint64_t target_bytes) {
        return service_.EvictNamespaceMemory(tenant_id, target_bytes);
    }

    void FinalizeExpiredProcessingReplicasAfterDurable(
        route::ObjectRef object, const OpLogEntry& durable_entry,
        const std::chrono::system_clock::time_point& ttl) {
        service_.FinalizeExpiredProcessingReplicasAfterDurable(
            std::move(object), durable_entry, ttl);
    }

    void FinalizeMetadataEraseAfterDurable(route::ObjectRef object,
                                           const TenantId& tenant_id) {
        service_.FinalizeMetadataEraseAfterDurable(std::move(object),
                                                   tenant_id);
    }

    void FinalizeRemovedReplicasAfterDurable(
        const OpLogEntry& durable_entry,
        const std::vector<ReplicaID>& replica_ids) {
        service_.FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                     replica_ids);
    }

    std::shared_ptr<ClientLivenessRecord> FindClientRecord(
        const UUID& client_id) const {
        return ClientSessionRegistryTestPeer::Find(service_.client_sessions_,
                                                   client_id);
    }

    // Resolves the namespace, creating it through the table's factory on first
    // use; the factory hangs the namespace policy's attachment (the tenant's
    // quota account) on it.
    metadata::Namespace& GetOrCreateNamespace(const TenantId& tenant_id) {
        return service_.namespaces_.GetOrCreate(tenant_id);
    }

    // The tenant's one stable quota account; multi-tenancy only.
    mooncake::TenantQuotaAccount& TenantQuotaAccount(
        const TenantId& tenant_id) {
        return service_.tenant_quota_policy_->manager_.AccountFor(tenant_id);
    }

    bool IsReplicaReadable(const Replica& replica) const {
        return service_.IsReplicaReadable(replica);
    }

    void LoadTenantQuotaPoliciesFromStoreOrThrow() {
        service_.tenant_quota_policy_->manager_.LoadPoliciesOrThrow();
    }

    ObjectIdentity MakeObjectIdentityForRequest(
        const std::string& user_key, const TenantId& tenant_id) const {
        return service_.MakeObjectIdentityForRequest(user_key, tenant_id);
    }

    bool ObserveDynamicReplicationAccess(const ObjectIdentity& object_id) {
        return service_.dynamic_replication_.ObserveAccess(object_id.tenant_id,
                                                           object_id.user_key);
    }

    bool ProcessClientOffboardingJob(ClientOffboardingJob& job) {
        return service_.ProcessClientOffboardingJob(job);
    }

    tl::expected<void, ErrorCode> PushOffloadingQueue(
        const ObjectIdentity& object_id, Replica& replica,
        std::vector<UUID>* mirror_clients = nullptr) {
        auto queued =
            service_.PushOffloadingQueue(object_id, replica, mirror_clients);
        if (!queued) {
            return tl::make_unexpected(queued.error());
        }
        return {};
    }

    const TenantId& ResolveRequestTenantId(const TenantId& tenant_id) const {
        return service_.ResolveRequestTenantId(tenant_id);
    }

    size_t RunPromotionCandidateRetry() {
        return service_.RunPromotionCandidateRetry();
    }

    PromotionQueueResult TryPushPromotionQueue(const ObjectIdentity& object_id,
                                               bool record_candidate = true) {
        return service_.TryPushPromotionQueue(object_id, record_candidate);
    }

    // Drives ReMountSegment's Phase 1 (shared prepare), Phase 2 (lock-free
    // import), optional callback, and Phase 3 (exclusive commit) synchronously
    // so tests can deterministically interleave work between import and commit.
    tl::expected<void, ErrorCode> RunTwoPhaseRemountForTesting(
        const std::vector<Segment>& segments, const UUID& client_id,
        const std::function<void()>& after_import_before_commit);

   private:
    MasterService& service_;
};

}  // namespace mooncake::test
