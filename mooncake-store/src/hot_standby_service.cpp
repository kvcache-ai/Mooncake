#include "hot_standby_service.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <thread>

#include "ha/kv/ha_kv_backend_factory.h"
#include "ha_metric_manager.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"

namespace mooncake {

HotStandbyService::HotStandbyService(const HotStandbyConfig& config)
    : config_(config) {
    metadata_store_ = std::make_unique<StandbyMetadataStore>();
    // OpLogApplier is re-created in Start() with the resolved cluster_id.
    oplog_applier_ = std::make_unique<OpLogApplier>(metadata_store_.get());

    // Register callback for state change logging and metrics.
    state_machine_.RegisterCallback([this](StandbyState old_state,
                                           StandbyState new_state,
                                           StandbyEvent event) {
        LOG(INFO) << "HotStandbyService state changed: "
                  << StandbyStateToString(old_state) << " -> "
                  << StandbyStateToString(new_state)
                  << " (event: " << StandbyEventToString(event) << ")";

        // Update HA metrics
        HAMetricManager::instance().set_standby_state(
            static_cast<int64_t>(new_state));
        HAMetricManager::instance().inc_state_transitions();

        // Track watch disconnections
        if (event == StandbyEvent::WATCH_BROKEN ||
            event == StandbyEvent::DISCONNECTED) {
            HAMetricManager::instance().inc_oplog_watch_disconnections();
        }

        NotifySyncStatus();
    });
}

HotStandbyService::~HotStandbyService() {
    // Always ensure threads are joined, regardless of state
    // This prevents std::terminate() if threads are still joinable
    Stop();

    // Double-check: ensure all threads are joined even if Stop() had early
    // return
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
    if (verification_thread_.joinable()) {
        verification_thread_.join();
    }
}

ErrorCode HotStandbyService::Start(const std::string& primary_address,
                                   const std::string& oplog_endpoints,
                                   const std::string& cluster_id,
                                   std::function<bool()> cancelled) {
    const auto generation = stop_generation_.load(std::memory_order_acquire);
    const auto bootstrap_cancelled = [this, generation, &cancelled] {
        return stops_in_progress_.load(std::memory_order_acquire) != 0 ||
               stop_generation_.load(std::memory_order_acquire) != generation ||
               (cancelled && cancelled());
    };
    std::lock_guard<std::mutex> lock(mutex_);
    if (bootstrap_cancelled()) return ErrorCode::ETCD_CTX_CANCELLED;

    // Use state machine to check if already running
    if (IsRunning()) {
        LOG(WARNING) << "HotStandbyService is already running";
        return ErrorCode::OK;
    }

    // A failed asynchronous run leaves joinable worker threads behind. Reap
    // them before constructing the next run's readers and workers.
    replication_loop_running_.store(false, std::memory_order_release);
    replication_loop_cv_.notify_all();
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
    if (verification_thread_.joinable()) {
        verification_thread_.join();
    }
    if (!metadata_store_) {
        metadata_store_ = std::make_unique<StandbyMetadataStore>();
    }
    const bool preserve_baseline = preserve_promotion_baseline_;
    namespace_ready_.store(false, std::memory_order_release);
    if (namespace_storage_) {
        cold_bootstrap_pending_ = cold_bootstrap_pending_ ||
                                  namespace_storage_->cold_start_required();
    }
    namespace_storage_.reset();
    batch_standby_reader_.reset();
    if (!preserve_baseline) {
        batch_standby_kv_backend_.reset();
        batch_snapshot_baseline_.reset();
        batch_snapshot_producer_view_version_ = 0;
        preserved_segments_.clear();
        {
            std::lock_guard<std::mutex> cursor_lock(
                batch_snapshot_cursor_mutex_);
            last_applied_batch_snapshot_prefix_.reset();
        }
    }

    last_error_.store(ErrorCode::OK, std::memory_order_release);
    recovering_.store(false, std::memory_order_release);

    // Trigger START event
    auto result = state_machine_.ProcessEvent(StandbyEvent::START);
    if (!result.allowed) {
        LOG(ERROR) << "Cannot start HotStandbyService: " << result.reason;
        return ErrorCode::INTERNAL_ERROR;  // State machine rejected START
    }

    if (!preserve_baseline) {
        HAMetricManager::instance().reset_snapshot_runtime(
            config_.enable_snapshot_bootstrap &&
            batch_oplog_snapshot_provider_ != nullptr);
    }
    if (cluster_id_ != cluster_id || oplog_endpoints_ != oplog_endpoints) {
        cold_bootstrap_pending_ = false;
    }
    config_.primary_address = primary_address;
    oplog_endpoints_ = oplog_endpoints;
    cluster_id_ = cluster_id;

    if (config_.enable_oplog_following ||
        oplog_backend_type_ == ha::HABackendType::REDIS) {
        // Injected test backends exercise the production Start/replication
        // path without a live etcd cluster (and without STORE_USE_ETCD).
        if (!catch_up_batch_kv_backend_for_testing_) {
            ha::HABackendSpec spec;
            spec.type = oplog_backend_type_;
            spec.connstring = oplog_endpoints;
            spec.cluster_namespace = cluster_id;
            spec.ha_redis_expected_replicas_per_shard =
                config_.ha_redis_expected_replicas_per_shard;
            auto backend = CreateHaKvBackend(spec);
            if (!backend) {
                if (backend.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE) {
                    state_machine_.ProcessEvent(StandbyEvent::FATAL_ERROR);
                    LOG(ERROR) << "Batch-record OpLog backend is not compiled "
                                  "in";
                    return ErrorCode::INTERNAL_ERROR;
                }
                LOG(ERROR) << "Failed to open OpLog backend: "
                           << toString(backend.error());
                state_machine_.ProcessEvent(StandbyEvent::CONNECTION_FAILED);
                return backend.error();
            }
            batch_standby_kv_backend_ = std::move(backend.value());
        }
    }

    state_machine_.ProcessEvent(StandbyEvent::CONNECTED);

    if (catch_up_batch_kv_backend_for_testing_) {
        batch_standby_kv_backend_ = catch_up_batch_kv_backend_for_testing_;
    }
    bool skip_snapshot = false;
    auto baseline_err =
        PrepareNamespaceLocked(skip_snapshot, bootstrap_cancelled);
    uint64_t baseline_seq_id = 0;
    if (baseline_err == ErrorCode::OK && !skip_snapshot) {
        baseline_err = PrepareBootstrapBaselineLocked(baseline_seq_id,
                                                      bootstrap_cancelled);
    }
    if (baseline_err == ErrorCode::OK) baseline_err = ValidateNamespace();
    std::lock_guard<std::mutex> cancellation_lock(restore_cancel_mutex_);
    if (bootstrap_cancelled() ||
        baseline_err == ErrorCode::ETCD_CTX_CANCELLED) {
        state_machine_.ProcessEvent(StandbyEvent::STOP);
        return ErrorCode::ETCD_CTX_CANCELLED;
    }
    if (baseline_err != ErrorCode::OK) {
        namespace_ready_.store(false, std::memory_order_release);
        last_error_.store(baseline_err, std::memory_order_release);
        state_machine_.ProcessEvent(StandbyEvent::FATAL_ERROR);
        return baseline_err;
    }

    if (!config_.enable_oplog_following) {
        ActivateSnapshotOnlyStandbyLocked(baseline_seq_id);
        cold_bootstrap_pending_ = false;
        return ErrorCode::OK;
    }

    const auto start_error = StartOplogFollowingLocked(baseline_seq_id);
    if (start_error == ErrorCode::OK) cold_bootstrap_pending_ = false;
    return start_error;
}

void HotStandbyService::ClearRestoreStateLocked() {
    CancelSnapshotCapture();
    batch_standby_reader_.reset();
    oplog_applier_.reset();
    metadata_store_ = std::make_unique<StandbyMetadataStore>();
    oplog_applier_ =
        std::make_unique<OpLogApplier>(metadata_store_.get(), cluster_id_);
    batch_snapshot_baseline_.reset();
    batch_snapshot_producer_view_version_ = 0;
    preserve_promotion_baseline_ = false;
    preserved_segments_.clear();
    {
        std::lock_guard<std::mutex> lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_.reset();
    }
    applied_seq_id_.store(0, std::memory_order_release);
    primary_seq_id_.store(0, std::memory_order_release);
    HAMetricManager::instance().set_oplog_applied_sequence_id(0);
}

ErrorCode HotStandbyService::PrepareNamespaceLocked(
    bool& skip_snapshot, const std::function<bool()>& cancelled) {
    skip_snapshot = false;
    if (!batch_standby_kv_backend_ ||
        !batch_standby_kv_backend_->RequiresNamespaceGate()) {
        namespace_ready_.store(true, std::memory_order_release);
        return ErrorCode::OK;
    }
    // Never let a reset retain an old cursor, detached promotion handoff, or
    // restored metadata. Redis warm starts restore only validated history.
    ClearRestoreStateLocked();
    namespace_storage_ = std::make_unique<OpLogBatchStorage>(
        cluster_id_, *batch_standby_kv_backend_);
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(config_.batch_oplog_retry_timeout_sec);
    for (;;) {
        if (cancelled()) return ErrorCode::ETCD_CTX_CANCELLED;
        const auto result =
            namespace_storage_->EnsureNamespaceReady(cancelled);
        cold_bootstrap_pending_ = cold_bootstrap_pending_ ||
                                  namespace_storage_->cold_start_required();
        if (result.error == ErrorCode::OK) {
            DurablePrefix prefix;
            auto error = namespace_storage_->ReadDurablePrefix(prefix);
            if (error != ErrorCode::OK) return error;
            skip_snapshot = cold_bootstrap_pending_ ||
                            result.disposition ==
                                NamespaceInitDisposition::kInitializedFresh ||
                            prefix.batch_id == 0;
            if (skip_snapshot) batch_snapshot_baseline_ = DurablePrefix{};
            namespace_ready_.store(true, std::memory_order_release);
            return ErrorCode::OK;
        }
        if (result.disposition != NamespaceInitDisposition::kRetryableFailure ||
            std::chrono::steady_clock::now() >= deadline) {
            return result.error;
        }
        if (WaitForRestoreCancellation(std::chrono::milliseconds(std::max(
                                           config_.oplog_poll_interval_ms, 1)),
                                       cancelled)) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        }
    }
}

ErrorCode HotStandbyService::ValidateNamespace() const {
    return namespace_storage_ ? namespace_storage_->ValidateNamespaceControls()
                              : ErrorCode::OK;
}

uint64_t HotStandbyService::GetLocalLastAppliedSequenceIdLocked() const {
    if (oplog_applier_) {
        uint64_t expected = oplog_applier_->GetExpectedSequenceId();
        return expected > 0 ? expected - 1 : 0;
    }
    return applied_seq_id_.load(std::memory_order_acquire);
}

ErrorCode HotStandbyService::PrepareBootstrapBaselineLocked(
    uint64_t& baseline_seq_id, const std::function<bool()>& cancelled) {
    const uint64_t local_last_seq_id = GetLocalLastAppliedSequenceIdLocked();
    const bool has_local_metadata =
        metadata_store_ && metadata_store_->GetKeyCount() > 0;
    const bool has_recoverable_local_state =
        has_local_metadata && local_last_seq_id > 0;

    if (!has_recoverable_local_state && has_local_metadata) {
        LOG(WARNING)
            << "Discarding local metadata without recoverable sequence "
            << "boundary before standby bootstrap";
        metadata_store_ = std::make_unique<StandbyMetadataStore>();
    }

    oplog_applier_ =
        std::make_unique<OpLogApplier>(metadata_store_.get(), cluster_id_);
    if (batch_oplog_snapshot_provider_ && config_.enable_snapshot_bootstrap) {
        if (preserve_promotion_baseline_ && metadata_store_ &&
            batch_snapshot_baseline_) {
            const uint64_t preserved_seq = batch_snapshot_baseline_->last_seq;
            oplog_applier_->Recover(preserved_seq);
            if (!preserved_segments_.empty()) {
                oplog_applier_->LoadSegmentRegistry(preserved_segments_);
            }
            preserved_segments_.clear();
            preserve_promotion_baseline_ = false;
            applied_seq_id_.store(preserved_seq, std::memory_order_release);
            primary_seq_id_.store(preserved_seq, std::memory_order_release);
            HAMetricManager::instance().set_oplog_applied_sequence_id(
                static_cast<int64_t>(preserved_seq));
            baseline_seq_id = preserved_seq;
            {
                std::lock_guard<std::mutex> cursor_lock(
                    batch_snapshot_cursor_mutex_);
                last_applied_batch_snapshot_prefix_ = *batch_snapshot_baseline_;
            }
            LOG(INFO) << "Standby restart resumes preserved promotion cursor, "
                      << "applied_seq=" << preserved_seq
                      << ", batch_id=" << batch_snapshot_baseline_->batch_id;
            return ErrorCode::OK;
        }
        preserve_promotion_baseline_ = false;
        return LoadBatchOpLogSnapshotBaselineLocked(baseline_seq_id, cancelled);
    }
    if (has_recoverable_local_state) {
        LOG(INFO) << "Standby warm start: reuse local metadata (keys="
                  << metadata_store_->GetKeyCount()
                  << "), recover last_seq_id=" << local_last_seq_id;
        oplog_applier_->Recover(local_last_seq_id);
        baseline_seq_id = local_last_seq_id;
    } else {
        auto snapshot_err = LoadSnapshotBaselineLocked(baseline_seq_id);
        if (snapshot_err != ErrorCode::OK) {
            return snapshot_err;
        }
    }

    applied_seq_id_.store(baseline_seq_id, std::memory_order_release);
    primary_seq_id_.store(baseline_seq_id, std::memory_order_release);
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(baseline_seq_id));
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::LoadSnapshotBaselineLocked(
    uint64_t& baseline_seq_id) {
    baseline_seq_id = 0;
    metadata_store_->Clear();
    oplog_applier_->Recover(0);
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::LoadBatchOpLogSnapshotBaselineLocked(
    uint64_t& baseline_seq_id, const std::function<bool()>& cancelled) {
    baseline_seq_id = 0;
    const auto namespace_error = ValidateNamespace();
    if (namespace_error != ErrorCode::OK) return namespace_error;
    auto temporary_metadata = std::make_unique<StandbyMetadataStore>();
    auto temporary_applier =
        std::make_unique<OpLogApplier>(temporary_metadata.get(), cluster_id_);
    StandbySegmentRegistry temporary_registry;
    auto restored = batch_oplog_snapshot_provider_->RestoreBaseline(
        *temporary_metadata, temporary_registry, temporary_applier.get(), 0,
        cancelled, [this, &cancelled](std::chrono::milliseconds delay) {
            return WaitForRestoreCancellation(delay, cancelled);
        });
    if (!restored) {
        return restored.error();
    }
    // Serialize candidate installation with publication of a Stop request.
    std::lock_guard<std::mutex> cancellation_lock(restore_cancel_mutex_);
    if (cancelled()) return ErrorCode::ETCD_CTX_CANCELLED;
    const auto namespace_after_restore = ValidateNamespace();
    if (namespace_after_restore != ErrorCode::OK)
        return namespace_after_restore;

    LOG(INFO) << "Batch snapshot bootstrap complete: snapshot_seq="
              << restored->last_included_seq
              << " applied_seq=" << restored->last_applied_seq;
    // The provider has already replayed the suffix in temporary state. The
    // running reader/applier starts from that proven final sequence.
    metadata_store_ = std::move(temporary_metadata);
    oplog_applier_ = std::move(temporary_applier);
    baseline_seq_id = oplog_applier_->GetExpectedSequenceId() - 1;
    batch_snapshot_baseline_ =
        DurablePrefix{.batch_id = restored->last_applied_batch_id,
                      .last_seq = restored->last_applied_seq};
    batch_snapshot_producer_view_version_ = restored->producer_view_version;
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.applied_batch = batch_snapshot_baseline_->batch_id;
    });
    applied_seq_id_.store(baseline_seq_id, std::memory_order_release);
    primary_seq_id_.store(baseline_seq_id, std::memory_order_release);
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(baseline_seq_id));
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::StartOplogFollowingLocked(
    uint64_t baseline_seq_id) {
    (void)baseline_seq_id;
    if (catch_up_batch_kv_backend_for_testing_) {
        batch_standby_kv_backend_ = catch_up_batch_kv_backend_for_testing_;
    } else if (!batch_standby_kv_backend_) {
        state_machine_.ProcessEvent(StandbyEvent::FATAL_ERROR);
        LOG(ERROR) << "Batch-record OpLog backend was not opened";
        return ErrorCode::INTERNAL_ERROR;
    }
    batch_standby_reader_ = std::make_unique<OpLogBatchStandbyReader>(
        cluster_id_, *batch_standby_kv_backend_, *oplog_applier_);
    if (batch_snapshot_baseline_) {
        const ErrorCode cursor_error =
            batch_standby_reader_->SetBaselineCursor(*batch_snapshot_baseline_);
        if (cursor_error != ErrorCode::OK) {
            return cursor_error;
        }
        std::lock_guard<std::mutex> cursor_lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_ = *batch_snapshot_baseline_;
    }

    state_machine_.ProcessEvent(StandbyEvent::SYNC_COMPLETE);
    replication_loop_running_.store(true, std::memory_order_release);
    replication_thread_ =
        std::thread(&HotStandbyService::ReplicationLoop, this);
    if (config_.enable_verification) {
        verification_thread_ =
            std::thread(&HotStandbyService::VerificationLoop, this);
    }

    LOG(INFO) << "HotStandbyService started, watching OpLog for cluster: "
              << cluster_id_ << ", state=" << StandbyStateToString(GetState());
    return ErrorCode::OK;
}

void HotStandbyService::ActivateSnapshotOnlyStandbyLocked(
    uint64_t baseline_seq_id) {
    state_machine_.ProcessEvent(StandbyEvent::SYNC_COMPLETE);
    LOG(INFO) << "HotStandbyService started in snapshot-only mode, cluster="
              << cluster_id_ << ", state=" << StandbyStateToString(GetState())
              << ", applied_seq_id=" << baseline_seq_id
              << ", metadata_keys=" << metadata_store_->GetKeyCount();
}

void HotStandbyService::SetSyncStatusCallback(SyncStatusCallback callback) {
    {
        std::lock_guard<std::mutex> lock(sync_status_callback_mutex_);
        sync_status_callback_ = std::move(callback);
    }
    NotifySyncStatus();
}

void HotStandbyService::NotifySyncStatus() {
    SyncStatusCallback callback;
    {
        std::lock_guard<std::mutex> lock(sync_status_callback_mutex_);
        callback = sync_status_callback_;
    }
    if (callback) {
        callback(GetSyncStatus());
    }
}

void HotStandbyService::SetCatchUpBatchKvBackendForTesting(
    std::shared_ptr<HaKvBackend> backend) {
    catch_up_batch_kv_backend_for_testing_ = std::move(backend);
}

void HotStandbyService::SetOpLogBackendType(ha::HABackendType type) {
    oplog_backend_type_ = type;
}

void HotStandbyService::StopReplicationLoop() {
    CancelSnapshotCapture();
    {
        std::lock_guard<std::mutex> lock(restore_cancel_mutex_);
        replication_loop_running_.store(false, std::memory_order_release);
    }
    restore_cancel_cv_.notify_all();
    replication_loop_cv_.notify_all();
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
}

void HotStandbyService::Stop() {
    // Keep later Starts cancelled until this Stop has finished, even if they
    // reach mutex_ before this caller does. Balance concurrent Stops
    // separately.
    struct StopRequest {
        std::atomic<uint32_t>& count;
        ~StopRequest() { count.fetch_sub(1, std::memory_order_release); }
    };
    {
        std::lock_guard<std::mutex> lock(restore_cancel_mutex_);
        stops_in_progress_.fetch_add(1, std::memory_order_acq_rel);
        stop_generation_.fetch_add(1, std::memory_order_acq_rel);
    }
    const StopRequest request{stops_in_progress_};
    restore_cancel_cv_.notify_all();
    TestFailPoint::Wait("standby_stop_before_lock");
    std::lock_guard<std::mutex> lock(mutex_);

    StandbyState current_state = GetState();
    if (current_state == StandbyState::STOPPED &&
        !replication_thread_.joinable() && !verification_thread_.joinable()) {
        return;
    }

    if (current_state != StandbyState::PROMOTED) {
        NotifySnapshotStop();
    }
    state_machine_.ProcessEvent(StandbyEvent::STOP);
    StopReplicationLoop();

    // Wait for threads to finish
    if (verification_thread_.joinable()) {
        verification_thread_.join();
    }

    LOG(INFO) << "HotStandbyService stopped, final_state="
              << StandbyStateToString(GetState());
}

bool HotStandbyService::WaitForRestoreCancellation(
    std::chrono::milliseconds delay, const std::function<bool()>& cancelled) {
    const auto deadline = std::chrono::steady_clock::now() + delay;
    std::unique_lock<std::mutex> lock(restore_cancel_mutex_);
    while (!cancelled()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) return false;
        // The supervisor's shutdown predicate has no notification channel.
        // Check it at least every 100 ms, even with a long OpLog poll interval.
        restore_cancel_cv_.wait_until(
            lock, std::min(deadline, now + std::chrono::milliseconds(100)),
            cancelled);
    }
    return true;
}

std::optional<DurablePrefix>
HotStandbyService::GetLastAppliedBatchOpLogSnapshotPrefix() const {
    std::lock_guard<std::mutex> lock(batch_snapshot_cursor_mutex_);
    return last_applied_batch_snapshot_prefix_;
}

void HotStandbyService::CancelBatchOpLogSnapshotCapture() {
    CancelSnapshotCapture();
}

void HotStandbyService::SetBatchOpLogSnapshotCaptureReleasedCallback(
    SnapshotLifecycleCallback callback) {
    std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
    snapshot_capture_released_callback_ = std::move(callback);
}

void HotStandbyService::SetBatchOpLogSnapshotPromotionCallback(
    SnapshotLifecycleCallback callback) {
    std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
    snapshot_promotion_callback_ = std::move(callback);
}

void HotStandbyService::SetBatchOpLogSnapshotStopCallback(
    SnapshotLifecycleCallback callback) {
    std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
    snapshot_stop_callback_ = std::move(callback);
}

void HotStandbyService::NotifySnapshotPromotion() {
    SnapshotLifecycleCallback callback;
    {
        std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
        callback = snapshot_promotion_callback_;
    }
    if (callback) {
        callback();
    }
}

void HotStandbyService::NotifySnapshotStop() {
    SnapshotLifecycleCallback callback;
    {
        std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
        callback = snapshot_stop_callback_;
    }
    if (callback) {
        callback();
    }
}

StandbySyncStatus HotStandbyService::GetSyncStatus() const {
    StandbySyncStatus status;

    // Callbacks can query status while mutex_ is held or state is swapped.
    status.applied_seq_id = applied_seq_id_.load();
    status.is_recovering = recovering_.load(std::memory_order_acquire);

    // Primary sequence ID (best-effort): updated by ReplicationLoop via etcd
    // `/latest`.
    status.primary_seq_id = primary_seq_id_.load();

    // Use state machine for connection status
    status.is_connected = IsConnected();
    status.state = GetState();
    status.last_error = last_error_.load(std::memory_order_acquire);
    status.time_in_state = state_machine_.GetTimeInCurrentState();

    if (status.primary_seq_id > status.applied_seq_id) {
        status.lag_entries = status.primary_seq_id - status.applied_seq_id;
    } else {
        status.lag_entries = 0;
    }

    // Lag time is currently reported as 0; if needed we can extend the
    // protocol to propagate primary timestamps and compute a real value.
    status.lag_time = std::chrono::milliseconds(0);
    status.is_syncing = IsRunning() && IsConnected();

    return status;
}

bool HotStandbyService::IsReadyForPromotion() const {
    if (!namespace_ready_.load(std::memory_order_acquire) ||
        recovering_.load(std::memory_order_acquire)) {
        return false;
    }
    // Use state machine to check if ready for promotion
    if (!state_machine_.IsReadyForPromotion()) {
        return false;
    }

    StandbySyncStatus status = GetSyncStatus();

    // Allow promotion even with large lag - the new Primary can continue
    // syncing remaining OpLog entries from etcd after promotion.
    // Log a warning if lag is large, but don't block promotion.
    if (status.lag_entries > config_.max_replication_lag_entries) {
        LOG(WARNING)
            << "Standby has large replication lag: " << status.lag_entries
            << " entries (threshold: " << config_.max_replication_lag_entries
            << "). Promotion will proceed, but remaining OpLog entries "
            << "will be synced after promotion.";
    }

    // NOTE: unresolved-gap check is deferred to PreparePromotionLocked, which
    // runs gap resolution + final catch-up first and only rejects promotion
    // when gaps remain after both attempts. Checking here would return a
    // misleading UNAVAILABLE_IN_CURRENT_STATUS before gap resolution runs.
    return true;
}

ErrorCode HotStandbyService::FinalCatchUpForPromotionLocked(
    uint64_t current_applied_seq_id, PromotionCatchUpPolicy policy) {
    (void)current_applied_seq_id;
    if (!config_.enable_oplog_following) {
        LOG(INFO) << "Promotion does not require final OpLog catch-up";
        return ErrorCode::OK;
    }
    if (!oplog_applier_) {
        LOG(ERROR) << "Final catch-up requires OpLogApplier";
        return ErrorCode::INTERNAL_ERROR;
    }

    if (catch_up_batch_kv_backend_for_testing_) {
        return FinalCatchUpBatchRecordsLocked(
            *catch_up_batch_kv_backend_for_testing_, policy);
    }
    if (batch_standby_kv_backend_) {
        return FinalCatchUpBatchRecordsLocked(*batch_standby_kv_backend_,
                                              policy);
    }

    ha::HABackendSpec spec;
    spec.type = oplog_backend_type_;
    spec.connstring = oplog_endpoints_;
    spec.cluster_namespace = cluster_id_;
    spec.ha_redis_expected_replicas_per_shard =
        config_.ha_redis_expected_replicas_per_shard;
    auto backend = CreateHaKvBackend(spec);
    if (!backend) {
        LOG(ERROR) << "Final OpLog catch-up failed to open backend: "
                   << toString(backend.error());
        return backend.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE
                   ? ErrorCode::INTERNAL_ERROR
                   : backend.error();
    }
    return FinalCatchUpBatchRecordsLocked(*backend.value(), policy);
}

ErrorCode HotStandbyService::FinalCatchUpBatchRecordsLocked(
    HaKvBackend& backend, PromotionCatchUpPolicy policy) {
    std::unique_ptr<OpLogBatchStandbyReader> local_reader;
    OpLogBatchStandbyReader* reader = batch_standby_reader_.get();
    if (reader == nullptr) {
        local_reader = std::make_unique<OpLogBatchStandbyReader>(
            cluster_id_, backend, *oplog_applier_);
        reader = local_reader.get();
    }
    const auto initial_retry_delay =
        std::chrono::milliseconds(std::max(config_.oplog_poll_interval_ms, 1));
    const auto max_retry_delay =
        std::max(initial_retry_delay, std::chrono::milliseconds(1000));
    const auto no_progress_timeout =
        std::chrono::seconds(config_.batch_oplog_retry_timeout_sec);
    const auto legacy_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    auto last_progress = std::chrono::steady_clock::now();
    // Track suffix wait age separately from actual no-progress retries.
    std::optional<std::chrono::steady_clock::time_point> suffix_wait_since;
    auto retry_delay = initial_retry_delay;
    auto wait_to_retry = [&] {
        const auto now = std::chrono::steady_clock::now();
        const auto deadline =
            policy == PromotionCatchUpPolicy::kLegacyTotalDeadline
                ? legacy_deadline
                : last_progress + no_progress_timeout;
        if (now >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::min(
            retry_delay, std::chrono::duration_cast<std::chrono::milliseconds>(
                             deadline - now)));
        retry_delay = std::min(retry_delay * 2, max_retry_delay);
        return true;
    };
    for (;;) {
        const auto namespace_error = ValidateNamespace();
        if (namespace_error != ErrorCode::OK) return namespace_error;
        const auto poll_started = std::chrono::steady_clock::now();
        const bool legacy_deadline_reached =
            policy == PromotionCatchUpPolicy::kLegacyTotalDeadline &&
            poll_started >= legacy_deadline;
        if (legacy_deadline_reached) {
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
        // Legacy promotion has a shorter total budget than the suffix timeout.
        // Revalidate its first suffix wait while time remains to drain pages.
        const bool strong_revalidation_due =
            suffix_wait_since &&
            (policy == PromotionCatchUpPolicy::kLegacyTotalDeadline ||
             poll_started - *suffix_wait_since >= no_progress_timeout);
        const uint64_t expected_before =
            oplog_applier_->GetExpectedSequenceId();
        const auto cursor_before = reader->GetLastAppliedDurablePrefix();
        auto result = reader->PollOnce(
            config_.oplog_standby_max_batches_per_poll,
            strong_revalidation_due ? OpLogBatchStandbyReadMode::LINEARIZABLE
                                    : OpLogBatchStandbyReadMode::SERIALIZABLE);
        const uint64_t expected_after = oplog_applier_->GetExpectedSequenceId();
        const auto cursor_after = reader->GetLastAppliedDurablePrefix();
        const bool made_progress =
            expected_after > expected_before || cursor_after != cursor_before;
        if (made_progress) {
            last_progress = std::chrono::steady_clock::now();
            retry_delay = initial_retry_delay;
        } else if (policy == PromotionCatchUpPolicy::kLegacyTotalDeadline &&
                   result.error == ErrorCode::OK) {
            retry_delay = initial_retry_delay;
        }
        if (result.disposition ==
            OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
            if (!suffix_wait_since) {
                suffix_wait_since = std::chrono::steady_clock::now();
            }
        } else if (result.error == ErrorCode::OK && !result.has_more_pages) {
            suffix_wait_since.reset();
        }
        if (result.error != ErrorCode::OK) {
            if (result.disposition !=
                    OpLogBatchStandbyPollDisposition::RETRYABLE ||
                !wait_to_retry()) {
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            }
            continue;
        }
        if (!result.durable_prefix_present) {
            return GetLocalLastAppliedSequenceIdLocked() == 0
                       ? ErrorCode::OK
                       : ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
        if (GetLocalLastAppliedSequenceIdLocked() >=
            result.durable_prefix.last_seq) {
            return ErrorCode::OK;
        }
        if (policy == PromotionCatchUpPolicy::kLegacyTotalDeadline &&
            result.disposition ==
                OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
            continue;
        }
        if (!made_progress && !wait_to_retry()) {
            if (policy == PromotionCatchUpPolicy::kBoundedNoProgress &&
                result.disposition ==
                    OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
                const auto expected_before_revalidation =
                    oplog_applier_->GetExpectedSequenceId();
                const auto cursor_before_revalidation =
                    reader->GetLastAppliedDurablePrefix();
                const auto verified =
                    reader->PollOnce(config_.oplog_standby_max_batches_per_poll,
                                     OpLogBatchStandbyReadMode::LINEARIZABLE);
                const auto cursor_after_revalidation =
                    reader->GetLastAppliedDurablePrefix();
                if (verified.error != ErrorCode::OK ||
                    !verified.durable_prefix_present) {
                    return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                }
                if (GetLocalLastAppliedSequenceIdLocked() >=
                    verified.durable_prefix.last_seq) {
                    return ErrorCode::OK;
                }
                if (oplog_applier_->GetExpectedSequenceId() >
                        expected_before_revalidation ||
                    cursor_after_revalidation != cursor_before_revalidation) {
                    last_progress = std::chrono::steady_clock::now();
                    retry_delay = initial_retry_delay;
                    continue;
                }
            }
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
    }
}

void HotStandbyService::MarkAppliedCursorForRestart() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!metadata_store_ || !oplog_applier_) {
        return;
    }
    // A failed promotion can return before PreparePromotionLocked joins the
    // replication loop. PollOnce mutates the reader cursor and applier state
    // without mutex_, so quiesce the loop before reading either below.
    StopReplicationLoop();
    // A reset namespace belongs to a different incarnation; carrying this
    // cursor across the restart would resume the old incarnation's history.
    if (ValidateNamespace() != ErrorCode::OK) {
        preserve_promotion_baseline_ = false;
        return;
    }
    const uint64_t applied_seq = GetLocalLastAppliedSequenceIdLocked();
    std::optional<DurablePrefix> cursor =
        batch_standby_reader_
            ? batch_standby_reader_->GetLastAppliedDurablePrefix()
            : batch_snapshot_baseline_;
    if (!cursor || cursor->last_seq != applied_seq || applied_seq == 0) {
        return;
    }
    batch_snapshot_baseline_ = *cursor;
    preserved_segments_ = oplog_applier_->GetSegmentRegistry().GetAllSegments();
    {
        std::lock_guard<std::mutex> cursor_lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_ = *cursor;
    }
    preserve_promotion_baseline_ = true;
    LOG(INFO) << "Preserving standby cursor across restart, applied_seq="
              << applied_seq << ", batch_id=" << cursor->batch_id;
}

ErrorCode HotStandbyService::PreservePromotionBaseline(
    std::unique_ptr<StandbyMetadataStore> metadata_store,
    DurablePrefix applied_cursor, ViewVersionId producer_view_version,
    std::vector<StandbySegmentInfo> segments) {
    std::lock_guard<std::mutex> lock(mutex_);
    const StandbyState state = GetState();
    if (state != StandbyState::STOPPED && state != StandbyState::FAILED) {
        LOG(ERROR) << "Cannot preserve promotion cursor from state "
                   << StandbyStateToString(state);
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (!metadata_store || applied_cursor.last_seq == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    metadata_store_ = std::move(metadata_store);
    batch_snapshot_baseline_ = applied_cursor;
    batch_snapshot_producer_view_version_ = producer_view_version;
    preserved_segments_ = std::move(segments);
    {
        std::lock_guard<std::mutex> cursor_lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_ = applied_cursor;
    }
    applied_seq_id_.store(applied_cursor.last_seq, std::memory_order_release);
    primary_seq_id_.store(applied_cursor.last_seq, std::memory_order_release);
    preserve_promotion_baseline_ = true;
    LOG(INFO) << "Reinstalled detached promotion baseline, applied_seq="
              << applied_cursor.last_seq
              << ", batch_id=" << applied_cursor.batch_id;
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::Promote() {
    std::unique_lock<std::mutex> lock(mutex_);

    if (!IsReadyForPromotion()) {
        LOG(ERROR) << "Standby is not ready for promotion, state="
                   << StandbyStateToString(GetState());
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    // Trigger PROMOTE event
    auto result = state_machine_.ProcessEvent(StandbyEvent::PROMOTE);
    if (!result.allowed) {
        LOG(ERROR) << "Cannot promote: " << result.reason;
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    StandbySyncStatus status = GetSyncStatus();
    uint64_t current_applied_seq_id = status.applied_seq_id;

    LOG(INFO) << "Promoting Standby to Primary. Applied seq_id: "
              << current_applied_seq_id << ", lag: " << status.lag_entries
              << " entries"
              << ", state: " << StandbyStateToString(GetState());

    auto internal_err = PreparePromotionLocked(
        current_applied_seq_id, PromotionCatchUpPolicy::kLegacyTotalDeadline);
    if (internal_err != ErrorCode::OK) {
        return internal_err;
    }
    internal_err = CompletePromotionLocked();
    if (internal_err != ErrorCode::OK) {
        return internal_err;
    }

    lock.unlock();
    Stop();

    if (config_.enable_oplog_following) {
        LOG(INFO) << "Standby promoted to Primary successfully. "
                  << "All remaining OpLog entries have been synced.";
    } else {
        LOG(INFO) << "Standby promoted to Primary from snapshot baseline.";
    }
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::PreparePromotionLocked(
    uint64_t current_applied_seq_id, PromotionCatchUpPolicy policy) {
    const auto namespace_error = ValidateNamespace();
    if (namespace_error != ErrorCode::OK) {
        // The controller preserves the applied cursor immediately after this
        // returns. PollOnce mutates the reader and applier without mutex_, so
        // join the loop before exposing that state.
        StopReplicationLoop();
        namespace_ready_.store(false, std::memory_order_release);
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return namespace_error;
    }
    NotifySnapshotPromotion();
    StopReplicationLoop();
    if (recovering_.load(std::memory_order_acquire)) {
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    ErrorCode catch_up_err =
        FinalCatchUpForPromotionLocked(current_applied_seq_id, policy);
    if (catch_up_err != ErrorCode::OK) {
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return catch_up_err;
    }
    TestFailPoint::Wait("promotion_final_catch_up_before_complete");
    uint64_t latest_applied_seq_id = GetLocalLastAppliedSequenceIdLocked();
    applied_seq_id_.store(latest_applied_seq_id, std::memory_order_release);
    primary_seq_id_.store(latest_applied_seq_id, std::memory_order_release);

    return ErrorCode::OK;
}

ErrorCode HotStandbyService::CompletePromotionLocked() {
    const auto namespace_error = ValidateNamespace();
    if (namespace_error != ErrorCode::OK) {
        namespace_ready_.store(false, std::memory_order_release);
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return namespace_error;
    }
    auto promotion_success =
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_SUCCESS);
    if (!promotion_success.allowed) {
        LOG(ERROR) << "Cannot finish promotion: " << promotion_success.reason;
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::PromoteAndExportSnapshot(StandbySnapshot& out) {
    std::unique_lock<std::mutex> lock(mutex_);

    if (!IsReadyForPromotion()) {
        LOG(ERROR) << "Standby is not ready for promotion, state="
                   << StandbyStateToString(GetState());
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    // Trigger PROMOTE event
    auto result = state_machine_.ProcessEvent(StandbyEvent::PROMOTE);
    if (!result.allowed) {
        LOG(ERROR) << "Cannot promote: " << result.reason;
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    StandbySyncStatus status = GetSyncStatus();
    uint64_t current_applied_seq_id = status.applied_seq_id;

    LOG(INFO) << "Promoting Standby to Primary. Applied seq_id: "
              << current_applied_seq_id << ", lag: " << status.lag_entries
              << " entries"
              << ", state: " << StandbyStateToString(GetState());

    auto internal_err = PreparePromotionLocked(
        current_applied_seq_id, PromotionCatchUpPolicy::kLegacyTotalDeadline);
    if (internal_err != ErrorCode::OK) {
        return internal_err;
    }
    internal_err = CompletePromotionLocked();
    if (internal_err != ErrorCode::OK) {
        return internal_err;
    }

    // Export snapshot BEFORE unlocking mutex (atomic promotion + export)
    uint64_t latest_applied_seq_id = GetLocalLastAppliedSequenceIdLocked();
    out.oplog_sequence_id = latest_applied_seq_id;
    if (metadata_store_) {
        metadata_store_->Snapshot(out.objects);
        out.weight_metadata = metadata_store_->SnapshotWeightMetadata();
        out.object_storage = metadata_store_->SnapshotObjectReplicas();
    } else {
        out.objects.clear();
        out.weight_metadata = WeightMetadataSnapshot{};
        out.object_storage = ObjectReplicaSnapshot{};
    }
    if (oplog_applier_) {
        out.segments = oplog_applier_->GetSegmentRegistry().GetAllSegments();
    } else {
        out.segments.clear();
    }

    lock.unlock();
    Stop();

    if (config_.enable_oplog_following) {
        LOG(INFO) << "Standby promoted to Primary successfully. "
                  << "All remaining OpLog entries have been synced.";
    } else {
        LOG(INFO) << "Standby promoted to Primary from snapshot baseline.";
    }
    return ErrorCode::OK;
}

bool HotStandbyService::IsBatchOpLogSnapshotMode() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return config_.enable_oplog_following &&
           batch_oplog_snapshot_provider_ != nullptr &&
           batch_standby_reader_ != nullptr;
}

tl::expected<BatchOpLogPromotionHandoff, ErrorCode>
HotStandbyService::PromoteAndDetachBatchOpLogStore() {
    std::unique_lock<std::mutex> lock(mutex_);
    if (!batch_oplog_snapshot_provider_ || !config_.enable_oplog_following ||
        !batch_standby_reader_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (!IsReadyForPromotion()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    auto transition = state_machine_.ProcessEvent(StandbyEvent::PROMOTE);
    if (!transition.allowed) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const uint64_t current_applied_seq_id = GetSyncStatus().applied_seq_id;
    ErrorCode err = PreparePromotionLocked(
        current_applied_seq_id, PromotionCatchUpPolicy::kBoundedNoProgress);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }

    const uint64_t latest_applied_seq_id =
        GetLocalLastAppliedSequenceIdLocked();
    auto applied_cursor =
        batch_standby_reader_
            ? batch_standby_reader_->GetLastAppliedDurablePrefix()
            : std::nullopt;
    if (!applied_cursor && latest_applied_seq_id == 0 && metadata_store_ &&
        metadata_store_->GetKeyCount() == 0) {
        applied_cursor = DurablePrefix{};
    }
    if (!metadata_store_ || !applied_cursor ||
        applied_cursor->last_seq != latest_applied_seq_id) {
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return tl::make_unexpected(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    }

    ReplicaID max_replica_id = 0;
    if (!metadata_store_->ValidateReplicaIds(max_replica_id)) {
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    ViewVersionId producer_view_version = batch_snapshot_producer_view_version_;
    ViewVersionId current_producer_view = 0;
    if (batch_standby_reader_->ReadProducerView(current_producer_view) ==
        ErrorCode::OK) {
        producer_view_version = current_producer_view;
    }

    auto segments = oplog_applier_->GetSegmentRegistry().GetAllSegments();
    err = CompletePromotionLocked();
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }

    BatchOpLogPromotionHandoff handoff{
        .metadata_store = std::move(metadata_store_),
        .segments = std::move(segments),
        .applied_cursor = *applied_cursor,
        .producer_view_version = producer_view_version,
        .max_replica_id = max_replica_id,
    };
    batch_standby_reader_.reset();
    oplog_applier_.reset();

    lock.unlock();
    Stop();
    return handoff;
}

size_t HotStandbyService::GetMetadataCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return metadata_store_ ? metadata_store_->GetKeyCount() : 0;
}

uint64_t HotStandbyService::GetLatestAppliedSequenceId() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (oplog_applier_) {
        uint64_t expected_seq = oplog_applier_->GetExpectedSequenceId();
        // GetExpectedSequenceId returns the next expected sequence_id,
        // so the latest applied is expected_seq - 1
        return expected_seq > 0 ? expected_seq - 1 : 0;
    }
    return applied_seq_id_.load();
}

bool HotStandbyService::ExportMetadataSnapshot(
    std::vector<StandbyObjectEntry>& out) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!metadata_store_) {
        out.clear();
        return false;
    }
    metadata_store_->Snapshot(out);
    return true;
}

bool HotStandbyService::ExportStandbySnapshot(StandbySnapshot& out) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!IsRunning()) {
        return false;
    }

    // Get applied sequence ID (inline to avoid recursive mutex lock)
    if (oplog_applier_) {
        uint64_t expected_seq = oplog_applier_->GetExpectedSequenceId();
        out.oplog_sequence_id = expected_seq > 0 ? expected_seq - 1 : 0;
    } else {
        out.oplog_sequence_id = applied_seq_id_.load();
    }

    // Export object metadata
    if (metadata_store_) {
        metadata_store_->Snapshot(out.objects);
        out.weight_metadata = metadata_store_->SnapshotWeightMetadata();
        out.object_storage = metadata_store_->SnapshotObjectReplicas();
    } else {
        out.objects.clear();
        out.weight_metadata = WeightMetadataSnapshot{};
        out.object_storage = ObjectReplicaSnapshot{};
    }

    // Export segments from OpLogApplier's registry (Patch B)
    if (oplog_applier_) {
        out.segments = oplog_applier_->GetSegmentRegistry().GetAllSegments();
    } else {
        out.segments.clear();
    }

    return true;
}

std::optional<BatchOpLogSnapshotCapture>
HotStandbyService::BeginBatchOpLogSnapshotCapture() {
    std::unique_lock<std::mutex> service_lock(mutex_);
    auto state = snapshot_capture_state_;
    std::unique_lock<std::mutex> capture_lock(state->mutex);
    if (!IsRunning() || recovering_.load(std::memory_order_acquire) ||
        !batch_standby_reader_ || state->requested || state->active) {
        return std::nullopt;
    }

    ++state->generation;
    state->requested = true;
    service_lock.unlock();
    replication_loop_cv_.notify_all();
    state->cv.wait(capture_lock, [&state] { return !state->requested; });
    if (!ready_snapshot_capture_ || !state->active) {
        return std::nullopt;
    }

    auto capture = std::move(*ready_snapshot_capture_);
    ready_snapshot_capture_.reset();
    return capture;
}

bool HotStandbyService::CopyNextBatchOpLogSnapshotChunk(
    size_t count, BatchOpLogSnapshotCapture& capture,
    std::vector<StandbyObjectEntry>& out) {
    auto state = snapshot_capture_state_;
    std::lock_guard<std::mutex> lock(state->mutex);
    if (capture.lease_state_ != state || !state->active ||
        capture.generation_ != state->generation || !metadata_store_) {
        out.clear();
        return false;
    }
    return metadata_store_->CopyNextSnapshotChunk(count, capture.cursor_, out);
}

void HotStandbyService::EndBatchOpLogSnapshotCapture(
    BatchOpLogSnapshotCapture& capture) {
    if (capture.lease_state_ == snapshot_capture_state_) {
        capture.Release();
        SnapshotLifecycleCallback callback;
        {
            std::lock_guard<std::mutex> lock(
                snapshot_lifecycle_callback_mutex_);
            callback = snapshot_capture_released_callback_;
        }
        if (callback) {
            callback();
        }
    }
}

void HotStandbyService::HandleSnapshotCaptureRequest(
    const OpLogBatchStandbyPollResult& result) {
    auto state = snapshot_capture_state_;
    std::unique_lock<std::mutex> lock(state->mutex);
    if (!state->requested) {
        return;
    }

    const auto pause_start = std::chrono::steady_clock::now();
    state->requested = false;
    auto applied_prefix = batch_standby_reader_->GetLastAppliedDurablePrefix();
    ViewVersionId producer_view_version = 0;
    const ErrorCode producer_view_error =
        batch_standby_reader_->ReadProducerView(producer_view_version);
    const uint64_t expected = oplog_applier_->GetExpectedSequenceId();
    const bool consistent =
        result.error == ErrorCode::OK && result.durable_prefix_present &&
        (producer_view_error == ErrorCode::OK ||
         producer_view_error == ErrorCode::ETCD_KEY_NOT_EXIST) &&
        applied_prefix && *applied_prefix == result.durable_prefix &&
        expected > 0 && expected - 1 == applied_prefix->last_seq;
    if (consistent && IsRunning() && metadata_store_) {
        BatchOpLogSnapshotCapture capture(
            applied_prefix->last_seq, applied_prefix->batch_id,
            producer_view_version,
            oplog_applier_->GetSegmentRegistry().GetAllSegments(),
            metadata_store_->BeginSnapshotTraversal(), state->generation,
            state);
        capture.weight_metadata = metadata_store_->SnapshotWeightMetadata();
        capture.object_storage = metadata_store_->SnapshotObjectReplicas();
        ready_snapshot_capture_ = std::move(capture);
        state->active = true;
    }
    state->cv.notify_all();

    state->cv.wait(lock, [this, &state] {
        return !state->active ||
               !replication_loop_running_.load(std::memory_order_acquire);
    });
    if (consistent) {
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.capture_pause_us =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - pause_start)
                    .count();
        });
    }
}

void HotStandbyService::CancelSnapshotCapture() {
    auto state = snapshot_capture_state_;
    std::optional<BatchOpLogSnapshotCapture> ready_capture;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->requested = false;
        state->active = false;
        ready_capture = std::move(ready_snapshot_capture_);
        ready_snapshot_capture_.reset();
        state->cv.notify_all();
    }
    ready_capture.reset();
}

void HotStandbyService::SetBatchOpLogSnapshotProvider(
    std::unique_ptr<BatchOpLogSnapshotProvider> provider) {
    std::lock_guard<std::mutex> lock(mutex_);
    batch_oplog_snapshot_provider_ = std::move(provider);
}

ErrorCode HotStandbyService::RebootstrapBatchOpLog(uint64_t floor) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Rebootstrap);
    recovering_.store(true, std::memory_order_release);
    CancelSnapshotCapture();
    {
        std::lock_guard<std::mutex> cursor_lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_.reset();
    }
    NotifySyncStatus();

    // Stop/promotion can hold mutex_ while joining this worker. Never block
    // on that mutex once the worker has been asked to stop.
    auto lock_while_running = [this](std::unique_lock<std::mutex>& lock) {
        while (replication_loop_running_.load(std::memory_order_acquire)) {
            if (lock.try_lock()) {
                return replication_loop_running_.load(
                    std::memory_order_acquire);
            }
            std::unique_lock<std::mutex> wait_lock(replication_loop_mutex_);
            replication_loop_cv_.wait_for(
                wait_lock, std::chrono::milliseconds(1),
                [this] { return !replication_loop_running_.load(); });
        }
        return false;
    };
    std::shared_ptr<BatchOpLogSnapshotProvider> provider;
    {
        std::unique_lock<std::mutex> lock(mutex_, std::defer_lock);
        if (!lock_while_running(lock)) return ErrorCode::ETCD_CTX_CANCELLED;
        provider = batch_oplog_snapshot_provider_;
    }
    if (!provider) return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    const auto namespace_error = ValidateNamespace();
    if (namespace_error != ErrorCode::OK) return namespace_error;

    auto metadata = std::make_unique<StandbyMetadataStore>();
    auto applier = std::make_unique<OpLogApplier>(metadata.get(), cluster_id_);
    StandbySegmentRegistry registry;
    const auto cancelled = [this] {
        return !replication_loop_running_.load(std::memory_order_acquire);
    };
    auto restored = provider->RestoreBaseline(
        *metadata, registry, applier.get(), floor, cancelled,
        [this, &cancelled](std::chrono::milliseconds delay) {
            return WaitForRestoreCancellation(delay, cancelled);
        });
    if (!restored) return restored.error();
    const auto namespace_after_restore = ValidateNamespace();
    if (namespace_after_restore != ErrorCode::OK)
        return namespace_after_restore;
    auto reader = std::make_unique<OpLogBatchStandbyReader>(
        cluster_id_, *batch_standby_kv_backend_, *applier);
    const DurablePrefix baseline{.batch_id = restored->last_applied_batch_id,
                                 .last_seq = restored->last_applied_seq};
    auto err = reader->SetBaselineCursor(baseline);
    if (err != ErrorCode::OK) return err;
    // Recheck the floor and durable suffix after restoring the candidate.
    const auto catch_up_poll_interval =
        std::chrono::milliseconds(std::max(config_.oplog_poll_interval_ms, 1));
    const auto suffix_wait_timeout =
        std::chrono::seconds(config_.batch_oplog_retry_timeout_sec);
    OpLogBatchStandbyPollResult poll;
    std::optional<std::chrono::steady_clock::time_point> suffix_wait_since;
    for (;;) {
        const auto namespace_error = ValidateNamespace();
        if (namespace_error != ErrorCode::OK) return namespace_error;
        if (!replication_loop_running_.load(std::memory_order_acquire)) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        }
        const auto poll_started = std::chrono::steady_clock::now();
        const auto read_mode =
            suffix_wait_since &&
                    poll_started - *suffix_wait_since >= suffix_wait_timeout
                ? OpLogBatchStandbyReadMode::LINEARIZABLE
                : OpLogBatchStandbyReadMode::SERIALIZABLE;
        poll = reader->PollOnce(config_.oplog_standby_max_batches_per_poll,
                                read_mode);
        if (poll.disposition ==
            OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
            if (!suffix_wait_since) {
                suffix_wait_since = std::chrono::steady_clock::now();
            }
        } else if (poll.error == ErrorCode::OK && !poll.has_more_pages) {
            suffix_wait_since.reset();
        }
        if (poll.error != ErrorCode::OK) return poll.error;
        if (!poll.durable_prefix_present ||
            applier->GetExpectedSequenceId() - 1 >=
                poll.durable_prefix.last_seq) {
            break;
        }
        if (poll.has_more_pages) continue;

        std::unique_lock<std::mutex> wait_lock(replication_loop_mutex_);
        replication_loop_cv_.wait_for(
            wait_lock, catch_up_poll_interval, [this] {
                return !replication_loop_running_.load(
                    std::memory_order_acquire);
            });
    }
    auto cursor = reader->GetLastAppliedDurablePrefix();
    if (!poll.durable_prefix_present || !cursor ||
        *cursor != poll.durable_prefix ||
        cursor->last_seq < applied_seq_id_.load()) {
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    TestFailPoint::Wait("standby_rebootstrap_before_swap");
    uint64_t current_floor = 0;
    OpLogBatchStorage storage(cluster_id_, *batch_standby_kv_backend_);
    err = storage.ReadCompactionFloor(current_floor);
    if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST)
        return err;
    if (err == ErrorCode::OK) {
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.compaction_floor =
                std::max(metrics.compaction_floor, current_floor);
        });
    }
    if (err == ErrorCode::OK &&
        restored->last_included_batch_id < current_floor) {
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    std::unique_lock<std::mutex> lock(mutex_, std::defer_lock);
    if (!lock_while_running(lock) || !IsRunning()) {
        return ErrorCode::ETCD_CTX_CANCELLED;
    }
    // Swapping preserves old state until all replacement references exist.
    // Locals destroy the old reader before its applier and metadata store.
    metadata_store_.swap(metadata);
    oplog_applier_.swap(applier);
    batch_standby_reader_.swap(reader);
    batch_snapshot_baseline_ = *cursor;
    batch_snapshot_producer_view_version_ = restored->producer_view_version;
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.applied_batch = batch_snapshot_baseline_->batch_id;
    });
    {
        std::lock_guard<std::mutex> cursor_lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_ = *cursor;
    }
    applied_seq_id_.store(cursor->last_seq);
    primary_seq_id_.store(cursor->last_seq);
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(cursor->last_seq));
    last_error_.store(ErrorCode::OK);
    recovering_.store(false, std::memory_order_release);
    return metric_timer.Success(ErrorCode::OK);
}

void HotStandbyService::ReplicationLoop() {
    LOG(INFO) << "Replication loop started (OpLog sync)";

    uint64_t last_reported_applied_seq_id = applied_seq_id_.load();
    uint64_t last_reported_primary_seq_id = primary_seq_id_.load();
    const auto retry_base =
        std::chrono::milliseconds(std::max(config_.oplog_poll_interval_ms, 1));
    const auto retry_limit =
        std::chrono::seconds(config_.batch_oplog_retry_timeout_sec);
    const auto max_retry_delay =
        std::max(retry_base, std::chrono::milliseconds(5000));
    auto retry_delay = retry_base;
    std::optional<std::chrono::steady_clock::time_point> retry_started;
    // A replica can keep advancing while its suffix remains behind. Keep the
    // first wait time through partial progress and strong-read pagination.
    std::optional<std::chrono::steady_clock::time_point> suffix_wait_since;
    uint64_t recovery_floor = 0;

    auto wait_for_next_poll = [this](std::chrono::milliseconds delay) {
        std::unique_lock<std::mutex> lock(replication_loop_mutex_);
        replication_loop_cv_.wait_for(lock, delay, [this] {
            return !replication_loop_running_.load(std::memory_order_acquire);
        });
    };

    while (replication_loop_running_.load(std::memory_order_acquire) &&
           IsRunning()) {
        if (!IsConnected()) {
            wait_for_next_poll(std::chrono::seconds(1));
            continue;
        }

        if (recovering_.load(std::memory_order_acquire)) {
            const auto error = RebootstrapBatchOpLog(recovery_floor);
            last_error_.store(error, std::memory_order_release);
            NotifySyncStatus();
            if (error != ErrorCode::OK) {
                wait_for_next_poll(retry_delay);
                retry_delay = std::min(retry_delay * 2, max_retry_delay);
            } else {
                retry_started.reset();
                suffix_wait_since.reset();
                retry_delay = retry_base;
            }
            continue;
        }

        bool standby_has_more_pages = false;
        if (batch_standby_reader_) {
            const uint64_t expected_before =
                oplog_applier_->GetExpectedSequenceId();
            const auto poll_started = std::chrono::steady_clock::now();
            const auto read_mode =
                suffix_wait_since &&
                        poll_started - *suffix_wait_since >= retry_limit
                    ? OpLogBatchStandbyReadMode::LINEARIZABLE
                    : OpLogBatchStandbyReadMode::SERIALIZABLE;
            OpLogBatchStandbyPollResult result;
            const auto namespace_error = ValidateNamespace();
            if (namespace_error == ErrorCode::OK) {
                result = batch_standby_reader_->PollOnce(
                    config_.oplog_standby_max_batches_per_poll, read_mode);
            } else {
                result.error = namespace_error;
                result.disposition =
                    namespace_error == ErrorCode::ETCD_OPERATION_ERROR
                        ? OpLogBatchStandbyPollDisposition::RETRYABLE
                        : OpLogBatchStandbyPollDisposition::FATAL;
                if (result.disposition ==
                    OpLogBatchStandbyPollDisposition::FATAL)
                    namespace_ready_.store(false, std::memory_order_release);
            }
            standby_has_more_pages = result.has_more_pages;
            if (result.durable_prefix_present ||
                result.disposition ==
                    OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED) {
                const auto applied =
                    batch_standby_reader_->GetLastAppliedDurablePrefix();
                HAMetricManager::instance().update_snapshot_runtime(
                    [&](auto& metrics) {
                        metrics.applied_batch = applied ? applied->batch_id : 0;
                        if (result.durable_prefix_present)
                            metrics.durable_batch =
                                std::max(metrics.durable_batch,
                                         result.durable_prefix.batch_id);
                        metrics.compaction_floor = std::max(
                            metrics.compaction_floor, result.compaction_floor);
                        if (applied &&
                            applied->batch_id >=
                                metrics.catch_up_target_batch &&
                            !IsSequenceOlder(
                                applied->last_seq,
                                metrics.catch_up_target_sequence)) {
                            metrics.catch_up_target_batch = 0;
                            metrics.catch_up_target_sequence = 0;
                        }
                    });
            }
            {
                std::lock_guard<std::mutex> cursor_lock(
                    batch_snapshot_cursor_mutex_);
                last_applied_batch_snapshot_prefix_ =
                    batch_standby_reader_->GetLastAppliedDurablePrefix();
            }
            HandleSnapshotCaptureRequest(result);
            if (result.durable_prefix_present) {
                const uint64_t current_primary = primary_seq_id_.load();
                if (result.durable_prefix.last_seq > current_primary) {
                    primary_seq_id_.store(result.durable_prefix.last_seq);
                }
            }

            const uint64_t expected_after =
                oplog_applier_->GetExpectedSequenceId();
            const bool made_progress =
                expected_after > expected_before || result.applied_batches > 0;
            if (result.disposition ==
                OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
                if (!suffix_wait_since) {
                    suffix_wait_since = std::chrono::steady_clock::now();
                }
            } else if (result.error == ErrorCode::OK &&
                       !result.has_more_pages) {
                suffix_wait_since.reset();
            }
            if (expected_after > 0) {
                applied_seq_id_.store(expected_after - 1);
            }
            if (result.error != ErrorCode::OK) {
                last_error_.store(result.error, std::memory_order_release);
                if (result.disposition ==
                    OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED) {
                    recovery_floor = result.compaction_floor;
                    recovering_.store(true, std::memory_order_release);
                    continue;
                }
                if (result.disposition ==
                    OpLogBatchStandbyPollDisposition::RETRYABLE) {
                    const auto now = std::chrono::steady_clock::now();
                    if (!retry_started || made_progress) {
                        retry_started = now;
                        retry_delay = retry_base;
                    }
                    if (now - *retry_started < retry_limit) {
                        LOG(WARNING)
                            << "Transient batch-record standby poll failure, "
                            << "retrying in " << retry_delay.count()
                            << " ms, err=" << static_cast<int>(result.error);
                        NotifySyncStatus();
                        wait_for_next_poll(retry_delay);
                        retry_delay =
                            std::min(retry_delay * 2, max_retry_delay);
                        continue;
                    }
                    LOG(ERROR)
                        << "Batch-record standby retry timeout after "
                        << config_.batch_oplog_retry_timeout_sec
                        << " seconds, err=" << static_cast<int>(result.error);
                } else {
                    LOG(ERROR) << "Fatal batch-record standby poll failure, "
                               << "err=" << static_cast<int>(result.error);
                }
                state_machine_.ProcessEvent(StandbyEvent::FATAL_ERROR);
                replication_loop_cv_.notify_all();
                break;
            }
            retry_started.reset();
            retry_delay = retry_base;
            last_error_.store(ErrorCode::OK, std::memory_order_release);
        }

        // Update applied_seq_id from OpLogApplier
        if (oplog_applier_) {
            uint64_t expected = oplog_applier_->GetExpectedSequenceId();
            uint64_t current_applied = (expected > 0) ? (expected - 1) : 0;
            if (current_applied > 0) {
                applied_seq_id_.store(current_applied);
            }
        }

        const uint64_t applied_seq_id = applied_seq_id_.load();
        const uint64_t primary_seq_id = primary_seq_id_.load();
        if (applied_seq_id != last_reported_applied_seq_id ||
            primary_seq_id != last_reported_primary_seq_id) {
            last_reported_applied_seq_id = applied_seq_id;
            last_reported_primary_seq_id = primary_seq_id;
            NotifySyncStatus();
        }

        if (!standby_has_more_pages) {
            wait_for_next_poll(
                std::chrono::milliseconds(config_.oplog_poll_interval_ms));
        }
    }

    replication_loop_running_.store(false, std::memory_order_release);
    CancelSnapshotCapture();
    replication_loop_cv_.notify_all();
    LOG(INFO) << "Replication loop stopped";
}

void HotStandbyService::VerificationLoop() {
    LOG(INFO) << "Verification loop started";

    while (IsRunning()) {
        std::unique_lock<std::mutex> lock(replication_loop_mutex_);
        replication_loop_cv_.wait_for(
            lock, std::chrono::seconds(config_.verification_interval_sec),
            [this] {
                return !replication_loop_running_.load(
                           std::memory_order_acquire) ||
                       !IsRunning();
            });
        lock.unlock();

        if (!IsRunning() ||
            !replication_loop_running_.load(std::memory_order_acquire)) {
            break;
        }

        if (!IsConnected()) {
            continue;
        }

        // Verification is not yet implemented. When enabled, this loop is
        // expected to:
        // 1) sample keys from the local metadata store,
        // 2) calculate checksums,
        // 3) send a verification request to the Primary, and
        // 4) handle any mismatches that are detected.
        VLOG(1)
            << "Verification check skipped (feature not implemented), state="
            << StandbyStateToString(GetState());
    }

    LOG(INFO) << "Verification loop stopped";
}

}  // namespace mooncake
