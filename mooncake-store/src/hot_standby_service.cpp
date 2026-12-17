#include "hot_standby_service.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <thread>
#include <utility>

#include "ha/kv/ha_kv_backend_factory.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha_metric_manager.h"

namespace mooncake {
namespace {

int64_t SteadyNowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

bool IsStandbyPhaseRunning(ha::StandbyPhase phase) {
    return phase == ha::StandbyPhase::kBootstrapping ||
           phase == ha::StandbyPhase::kFollowing ||
           phase == ha::StandbyPhase::kRebootstrapping ||
           phase == ha::StandbyPhase::kPromoting;
}

bool IsStandbyPhaseConnected(ha::StandbyPhase phase) {
    return phase == ha::StandbyPhase::kFollowing ||
           phase == ha::StandbyPhase::kRebootstrapping ||
           phase == ha::StandbyPhase::kPromoting;
}

}  // namespace

HotStandbyService::HotStandbyService(const HotStandbyConfig& config)
    : config_(config), phase_entered_ns_(SteadyNowNs()) {
    metadata_store_ = std::make_unique<StandbyMetadataStore>();
    // OpLogApplier is re-created in Start() with the resolved cluster_id.
    oplog_applier_ = std::make_unique<OpLogApplier>(metadata_store_.get());
}

HotStandbyService::~HotStandbyService() {
    Stop();
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
    if (snapshot_coordinator_) {
        snapshot_coordinator_->Stop();
    }
}

void HotStandbyService::RecordPhaseTransition(ha::StandbyPhase prev,
                                              ha::StandbyPhase next) {
    if (prev != next) {
        phase_entered_ns_.store(SteadyNowNs(), std::memory_order_release);
        LOG(INFO) << "HotStandbyService phase changed: "
                  << ha::StandbyPhaseToString(prev) << " -> "
                  << ha::StandbyPhaseToString(next);
        HAMetricManager::instance().set_standby_state(
            static_cast<int64_t>(next));
        HAMetricManager::instance().inc_state_transitions();
    }
    PublishRuntimeState();
}

ha::StandbyPhase HotStandbyService::TransitionPhase(ha::StandbyPhase next) {
    const auto prev = phase_.exchange(next, std::memory_order_acq_rel);
    RecordPhaseTransition(prev, next);
    return prev;
}

void HotStandbyService::PublishRuntimeState() const {
    // Serialize atomic snapshots + cell store so an older publisher cannot
    // overwrite a newer phase/leader transition (e.g. Stop -> kStopped).
    std::lock_guard<std::mutex> lock(runtime_state_mutex_);
    const auto phase = phase_.load(std::memory_order_acquire);
    const uint64_t applied = applied_seq_id_.load(std::memory_order_acquire);
    const uint64_t primary = primary_seq_id_.load(std::memory_order_acquire);
    const bool has_lag = primary > applied;
    const bool has_leader =
        observed_leader_present_.load(std::memory_order_acquire);
    runtime_state_cell_->store(
        ha::MapStandbyPhaseToRuntimeState(phase, has_lag, has_leader,
                                          config_.enable_oplog_following),
        std::memory_order_release);
}

bool HotStandbyService::IsRunning() const {
    return IsStandbyPhaseRunning(phase_.load(std::memory_order_acquire));
}

bool HotStandbyService::IsConnected() const {
    return IsStandbyPhaseConnected(phase_.load(std::memory_order_acquire));
}

void HotStandbyService::SetObservedLeaderPresent(bool present) {
    observed_leader_present_.store(present, std::memory_order_release);
    PublishRuntimeState();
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
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    if (bootstrap_cancelled()) return ErrorCode::ETCD_CTX_CANCELLED;

    if (IsRunning()) {
        LOG(WARNING) << "HotStandbyService is already running";
        return ErrorCode::OK;
    }

    const auto current_phase = phase_.load(std::memory_order_acquire);
    if (current_phase != ha::StandbyPhase::kStopped &&
        current_phase != ha::StandbyPhase::kFailed) {
        LOG(ERROR) << "Cannot start HotStandbyService from phase "
                   << ha::StandbyPhaseToString(current_phase);
        return ErrorCode::INTERNAL_ERROR;
    }

    // A failed asynchronous run leaves a joinable worker thread behind. Reap
    // it (and any snapshot worker) before constructing the next run's state.
    StopReplicationLoop();
    if (snapshot_coordinator_) {
        snapshot_coordinator_->Stop();
    }

    bool preserve_baseline = false;
    bool has_snapshot_provider = false;
    std::shared_ptr<HaKvBackend> injected_backend;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        if (!metadata_store_) {
            metadata_store_ = std::make_unique<StandbyMetadataStore>();
        }
        preserve_baseline = preserve_promotion_baseline_;
        has_snapshot_provider = batch_oplog_snapshot_provider_ != nullptr;
        injected_backend = injected_batch_kv_backend_;
        batch_standby_reader_.reset();
        if (!preserve_baseline) {
            batch_standby_kv_backend_.reset();
            batch_snapshot_baseline_.reset();
            batch_snapshot_producer_view_version_ = 0;
        }
    }

    last_error_.store(ErrorCode::OK, std::memory_order_release);
    TransitionPhase(ha::StandbyPhase::kBootstrapping);

    if (!preserve_baseline) {
        HAMetricManager::instance().reset_snapshot_runtime(
            config_.enable_snapshot_bootstrap && has_snapshot_provider);
    }
    config_.primary_address = primary_address;
    oplog_endpoints_ = oplog_endpoints;
    cluster_id_ = cluster_id;

    if (config_.enable_oplog_following && !injected_backend) {
        ha::HABackendSpec spec;
        spec.type = oplog_backend_type_;
        spec.connstring = oplog_endpoints;
        spec.cluster_namespace = cluster_id;
        spec.ha_redis_expected_replicas_per_shard =
            config_.ha_redis_expected_replicas_per_shard;
        auto backend = CreateHaKvBackend(spec);
        if (!backend) {
            if (backend.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE) {
                last_error_.store(ErrorCode::INTERNAL_ERROR,
                                  std::memory_order_release);
                TransitionPhase(ha::StandbyPhase::kFailed);
                LOG(ERROR) << "Batch-record OpLog backend is not compiled in";
                return ErrorCode::INTERNAL_ERROR;
            }
            LOG(ERROR) << "Failed to open OpLog backend: "
                       << toString(backend.error());
            last_error_.store(backend.error(), std::memory_order_release);
            TransitionPhase(ha::StandbyPhase::kFailed);
            return backend.error();
        }
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        batch_standby_kv_backend_ = std::move(backend.value());
    }

    uint64_t baseline_seq_id = 0;
    const auto baseline_err =
        PrepareBootstrapBaselineLocked(baseline_seq_id, bootstrap_cancelled);
    bool was_cancelled = false;
    {
        std::lock_guard<std::mutex> cancellation_lock(restore_cancel_mutex_);
        was_cancelled = bootstrap_cancelled() ||
                        baseline_err == ErrorCode::ETCD_CTX_CANCELLED;
    }
    if (was_cancelled) {
        TransitionPhase(ha::StandbyPhase::kStopped);
        return ErrorCode::ETCD_CTX_CANCELLED;
    }
    if (baseline_err != ErrorCode::OK) {
        last_error_.store(baseline_err, std::memory_order_release);
        TransitionPhase(ha::StandbyPhase::kFailed);
        return baseline_err;
    }

    if (!config_.enable_oplog_following) {
        ActivateSnapshotOnlyStandbyLocked(baseline_seq_id);
        return ErrorCode::OK;
    }

    return StartOplogFollowingLocked(baseline_seq_id);
}

uint64_t HotStandbyService::GetLocalLastAppliedSequenceIdLocked() const {
    if (oplog_applier_) {
        const uint64_t expected = oplog_applier_->GetExpectedSequenceId();
        return expected > 0 ? expected - 1 : 0;
    }
    return applied_seq_id_.load(std::memory_order_acquire);
}

ErrorCode HotStandbyService::PrepareBootstrapBaselineLocked(
    uint64_t& baseline_seq_id, const std::function<bool()>& cancelled) {
    bool use_batch_snapshot_provider = false;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        const uint64_t local_last_seq_id =
            GetLocalLastAppliedSequenceIdLocked();
        const bool has_local_metadata =
            metadata_store_ && metadata_store_->GetKeyCount() > 0;
        const bool has_recoverable_local_state =
            has_local_metadata && local_last_seq_id > 0;

        if (!has_recoverable_local_state && has_local_metadata) {
            LOG(WARNING)
                << "Discarding local metadata without recoverable sequence "
                << "boundary before standby bootstrap";
            oplog_applier_.reset();
            metadata_store_ = std::make_unique<StandbyMetadataStore>();
        }

        oplog_applier_ =
            std::make_unique<OpLogApplier>(metadata_store_.get(), cluster_id_);
        if (batch_oplog_snapshot_provider_ &&
            config_.enable_snapshot_bootstrap) {
            if (preserve_promotion_baseline_ && metadata_store_ &&
                batch_snapshot_baseline_) {
                const uint64_t preserved_seq =
                    batch_snapshot_baseline_->last_seq;
                oplog_applier_->Recover(preserved_seq);
                preserve_promotion_baseline_ = false;
                applied_seq_id_.store(preserved_seq, std::memory_order_release);
                primary_seq_id_.store(preserved_seq, std::memory_order_release);
                HAMetricManager::instance().set_oplog_applied_sequence_id(
                    static_cast<int64_t>(preserved_seq));
                baseline_seq_id = preserved_seq;
                LOG(INFO)
                    << "Standby restart resumes preserved promotion cursor, "
                    << "applied_seq=" << preserved_seq
                    << ", batch_id=" << batch_snapshot_baseline_->batch_id;
                return ErrorCode::OK;
            }
            preserve_promotion_baseline_ = false;
            use_batch_snapshot_provider = true;
        } else if (has_recoverable_local_state) {
            LOG(INFO) << "Standby warm start: reuse local metadata (keys="
                      << metadata_store_->GetKeyCount()
                      << "), recover last_seq_id=" << local_last_seq_id;
            oplog_applier_->Recover(local_last_seq_id);
            baseline_seq_id = local_last_seq_id;
        } else {
            baseline_seq_id = 0;
            metadata_store_->Clear();
            oplog_applier_->Recover(0);
        }
    }

    if (use_batch_snapshot_provider) {
        return LoadBatchOpLogSnapshotBaselineLocked(baseline_seq_id, cancelled);
    }

    applied_seq_id_.store(baseline_seq_id, std::memory_order_release);
    primary_seq_id_.store(baseline_seq_id, std::memory_order_release);
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(baseline_seq_id));
    return ErrorCode::OK;
}

ErrorCode HotStandbyService::LoadBatchOpLogSnapshotBaselineLocked(
    uint64_t& baseline_seq_id, const std::function<bool()>& cancelled) {
    baseline_seq_id = 0;
    std::shared_ptr<BatchOpLogSnapshotProvider> provider;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        provider = batch_oplog_snapshot_provider_;
    }
    if (!provider) {
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }

    auto temporary_metadata = std::make_unique<StandbyMetadataStore>();
    auto temporary_applier =
        std::make_unique<OpLogApplier>(temporary_metadata.get(), cluster_id_);
    auto restored = provider->RestoreBaseline(
        *temporary_metadata, temporary_applier.get(), 0, cancelled,
        [this, &cancelled](std::chrono::milliseconds delay) {
            return WaitForRestoreCancellation(delay, cancelled);
        });
    if (!restored) {
        return restored.error();
    }

    // Serialize candidate installation with publication of a Stop request.
    // Declared in dependency order (metadata before applier) so scope-exit
    // destroys old_applier before old_metadata outside state_mutex_.
    std::unique_ptr<StandbyMetadataStore> old_metadata;
    std::unique_ptr<OpLogApplier> old_applier;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        std::lock_guard<std::mutex> cancellation_lock(restore_cancel_mutex_);
        if (cancelled()) return ErrorCode::ETCD_CTX_CANCELLED;

        LOG(INFO) << "Batch snapshot bootstrap complete: snapshot_seq="
                  << restored->last_included_seq
                  << " applied_seq=" << restored->last_applied_seq;
        old_applier = std::move(oplog_applier_);
        old_metadata = std::move(metadata_store_);
        metadata_store_ = std::move(temporary_metadata);
        oplog_applier_ = std::move(temporary_applier);
        baseline_seq_id = oplog_applier_->GetExpectedSequenceId() - 1;
        batch_snapshot_baseline_ =
            DurablePrefix{.batch_id = restored->last_applied_batch_id,
                          .last_seq = restored->last_applied_seq};
        batch_snapshot_producer_view_version_ = restored->producer_view_version;
    }
    old_applier.reset();
    old_metadata.reset();

    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.applied_batch = restored->last_applied_batch_id;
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
    ErrorCode init_error = ErrorCode::OK;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        if (injected_batch_kv_backend_) {
            batch_standby_kv_backend_ = injected_batch_kv_backend_;
        } else if (!batch_standby_kv_backend_) {
            LOG(ERROR) << "Batch-record OpLog backend was not opened";
            init_error = ErrorCode::INTERNAL_ERROR;
        }
        if (init_error == ErrorCode::OK) {
            batch_standby_reader_ = std::make_unique<OpLogBatchStandbyReader>(
                cluster_id_, *batch_standby_kv_backend_, *oplog_applier_);
            if (batch_snapshot_baseline_) {
                init_error = batch_standby_reader_->SetBaselineCursor(
                    *batch_snapshot_baseline_);
            }
        }
    }
    if (init_error != ErrorCode::OK) {
        last_error_.store(init_error, std::memory_order_release);
        TransitionPhase(ha::StandbyPhase::kFailed);
        return init_error;
    }

    // Start consumer (Phase 3 finalize worker) before producer
    // (ReplicationLoop).
    if (snapshot_coordinator_) {
        try {
            snapshot_coordinator_->Start();
        } catch (const std::exception& error) {
            LOG(ERROR) << "Snapshot worker start failed: " << error.what();
            last_error_.store(ErrorCode::INTERNAL_ERROR,
                              std::memory_order_release);
            TransitionPhase(ha::StandbyPhase::kFailed);
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    snapshot_cancel_requested_.store(false, std::memory_order_release);
    replication_loop_running_.store(true, std::memory_order_release);
    TransitionPhase(ha::StandbyPhase::kFollowing);
    try {
        replication_thread_ =
            std::thread(&HotStandbyService::ReplicationLoop, this);
    } catch (...) {
        replication_loop_running_.store(false, std::memory_order_release);
        if (snapshot_coordinator_) {
            snapshot_coordinator_->Stop();
        }
        last_error_.store(ErrorCode::INTERNAL_ERROR, std::memory_order_release);
        TransitionPhase(ha::StandbyPhase::kFailed);
        throw;
    }

    LOG(INFO) << "HotStandbyService started, watching OpLog for cluster: "
              << cluster_id_
              << ", phase=" << ha::StandbyPhaseToString(GetPhase());
    return ErrorCode::OK;
}

void HotStandbyService::ActivateSnapshotOnlyStandbyLocked(
    uint64_t baseline_seq_id) {
    TransitionPhase(ha::StandbyPhase::kFollowing);
    LOG(INFO) << "HotStandbyService started in snapshot-only mode, cluster="
              << cluster_id_
              << ", phase=" << ha::StandbyPhaseToString(GetPhase())
              << ", applied_seq_id=" << baseline_seq_id
              << ", metadata_keys=" << GetMetadataCount();
}

void HotStandbyService::AttachSnapshotCoordinator(
    std::unique_ptr<BatchOpLogSnapshotCoordinator> coordinator) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    if (IsRunning()) {
        LOG(WARNING) << "Replacing snapshot coordinator while running; "
                        "stopping replication first";
        TransitionPhase(ha::StandbyPhase::kStopped);
    }
    // Always join any live or failed-but-exiting replication thread before
    // draining/replacing snapshot_coordinator_.
    StopReplicationLoop();
    if (snapshot_coordinator_) {
        snapshot_coordinator_->Stop();
    }
    snapshot_coordinator_ = std::move(coordinator);
}

void HotStandbyService::SetBatchKvBackend(
    std::shared_ptr<HaKvBackend> backend) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    injected_batch_kv_backend_ = std::move(backend);
}

void HotStandbyService::SetOpLogBackendType(ha::HABackendType type) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    oplog_backend_type_ = type;
}

void HotStandbyService::StopReplicationLoop() {
    snapshot_cancel_requested_.store(true, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(restore_cancel_mutex_);
        replication_loop_running_.store(false, std::memory_order_release);
    }
    restore_cancel_cv_.notify_all();
    {
        // Synchronize with replication_loop_cv_.wait_for() predicate checks so
        // notifications cannot be lost between check and sleep.
        std::lock_guard<std::mutex> lock(replication_loop_mutex_);
    }
    replication_loop_cv_.notify_all();
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
}

void HotStandbyService::Stop() {
    snapshot_cancel_requested_.store(true, std::memory_order_release);
    // Keep later Starts cancelled until this Stop has finished, even if they
    // reach lifecycle_mutex_ before this caller does. Balance concurrent Stops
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
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);

    if (phase_.load(std::memory_order_acquire) == ha::StandbyPhase::kStopped &&
        !replication_thread_.joinable()) {
        if (snapshot_coordinator_) {
            snapshot_coordinator_->Stop();
        }
        return;
    }

    const auto prev_phase = TransitionPhase(ha::StandbyPhase::kStopped);
    // Join producer thread WITHOUT holding state_mutex_ so an active
    // RebootstrapBatchOpLog() can acquire state_mutex_ cleanly and cancel
    // immediately without spin-polling.
    StopReplicationLoop();

    if (prev_phase == ha::StandbyPhase::kRebootstrapping) {
        // Stale pre-compaction cursor must not be preserved across restart by a
        // subsequent MarkAppliedCursorForRestart().
        std::unique_ptr<OpLogBatchStandbyReader> stale_reader;
        {
            std::lock_guard<std::mutex> state_lock(state_mutex_);
            stale_reader = std::move(batch_standby_reader_);
            batch_snapshot_baseline_.reset();
            preserve_promotion_baseline_ = false;
        }
    }

    // Drain Phase 3 consumer AFTER producer thread has exited.
    if (snapshot_coordinator_) {
        snapshot_coordinator_->Stop();
    }

    LOG(INFO) << "HotStandbyService stopped, final_phase="
              << ha::StandbyPhaseToString(GetPhase());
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

StandbySyncStatus HotStandbyService::GetSyncStatus() const {
    StandbySyncStatus status;
    status.applied_seq_id = applied_seq_id_.load(std::memory_order_acquire);
    status.primary_seq_id = primary_seq_id_.load(std::memory_order_acquire);
    status.phase = phase_.load(std::memory_order_acquire);
    status.is_connected = IsStandbyPhaseConnected(status.phase);
    status.is_recovering = status.phase == ha::StandbyPhase::kRebootstrapping;
    status.last_error = last_error_.load(std::memory_order_acquire);

    const int64_t entered_ns =
        phase_entered_ns_.load(std::memory_order_acquire);
    const int64_t elapsed_ns = std::max<int64_t>(0, SteadyNowNs() - entered_ns);
    status.time_in_state =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::nanoseconds(elapsed_ns));

    if (status.primary_seq_id > status.applied_seq_id) {
        status.lag_entries = status.primary_seq_id - status.applied_seq_id;
    } else {
        status.lag_entries = 0;
    }
    status.lag_time = std::chrono::milliseconds(0);
    status.is_syncing =
        IsStandbyPhaseRunning(status.phase) && status.is_connected;
    return status;
}

bool HotStandbyService::IsReadyForPromotion() const {
    if (phase_.load(std::memory_order_acquire) !=
        ha::StandbyPhase::kFollowing) {
        return false;
    }

    const StandbySyncStatus status = GetSyncStatus();
    if (status.lag_entries > config_.max_replication_lag_entries) {
        LOG(WARNING)
            << "Standby has large replication lag: " << status.lag_entries
            << " entries (threshold: " << config_.max_replication_lag_entries
            << "). Promotion will proceed, but remaining OpLog entries "
            << "will be synced after promotion.";
    }
    return true;
}

ErrorCode HotStandbyService::FinalCatchUpForPromotionLocked(
    uint64_t current_applied_seq_id, PromotionCatchUpPolicy policy) {
    (void)current_applied_seq_id;
    if (!config_.enable_oplog_following) {
        LOG(INFO) << "Promotion does not require final OpLog catch-up";
        return ErrorCode::OK;
    }
    std::shared_ptr<HaKvBackend> backend_to_use;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        if (!oplog_applier_) {
            LOG(ERROR) << "Final catch-up requires OpLogApplier";
            return ErrorCode::INTERNAL_ERROR;
        }
        if (injected_batch_kv_backend_) {
            backend_to_use = injected_batch_kv_backend_;
        } else if (batch_standby_kv_backend_) {
            backend_to_use = batch_standby_kv_backend_;
        }
    }
    if (backend_to_use) {
        return FinalCatchUpBatchRecordsLocked(*backend_to_use, policy);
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
    // Called under lifecycle_mutex_ after ReplicationLoop has joined; no
    // concurrent writer mutates oplog_applier_ or batch_standby_reader_.
    std::unique_ptr<OpLogBatchStandbyReader> local_reader;
    OpLogBatchStandbyReader* reader = batch_standby_reader_.get();
    if (reader == nullptr) {
        local_reader = std::make_unique<OpLogBatchStandbyReader>(
            cluster_id_, backend, *oplog_applier_);
        reader = local_reader.get();
    }
    auto clear_stale_cursor = [this] {
        std::unique_ptr<OpLogBatchStandbyReader> stale_reader;
        {
            std::lock_guard<std::mutex> state_lock(state_mutex_);
            stale_reader = std::move(batch_standby_reader_);
            batch_snapshot_baseline_.reset();
            preserve_promotion_baseline_ = false;
        }
    };

    const auto initial_retry_delay =
        std::chrono::milliseconds(std::max(config_.oplog_poll_interval_ms, 1));
    const auto max_retry_delay =
        std::max(initial_retry_delay, std::chrono::milliseconds(1000));
    const auto no_progress_timeout =
        std::chrono::seconds(config_.batch_oplog_retry_timeout_sec);
    const auto legacy_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    auto last_progress = std::chrono::steady_clock::now();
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
        const auto poll_started = std::chrono::steady_clock::now();
        if (policy == PromotionCatchUpPolicy::kLegacyTotalDeadline &&
            poll_started >= legacy_deadline) {
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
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
            if (result.disposition ==
                OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED) {
                clear_stale_cursor();
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            }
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
                    if (verified.disposition ==
                        OpLogBatchStandbyPollDisposition::
                            REBOOTSTRAP_REQUIRED) {
                        clear_stale_cursor();
                    }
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
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    if (phase_.load(std::memory_order_acquire) ==
        ha::StandbyPhase::kRebootstrapping) {
        return;
    }
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    if (!metadata_store_ || !oplog_applier_) {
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
    preserve_promotion_baseline_ = true;
    LOG(INFO) << "Preserving standby cursor across restart, applied_seq="
              << applied_seq << ", batch_id=" << cursor->batch_id;
}

ErrorCode HotStandbyService::PreservePromotionBaseline(
    std::unique_ptr<StandbyMetadataStore> metadata_store,
    DurablePrefix applied_cursor, ViewVersionId producer_view_version) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    const auto phase = phase_.load(std::memory_order_acquire);
    if (phase != ha::StandbyPhase::kStopped &&
        phase != ha::StandbyPhase::kFailed) {
        LOG(ERROR) << "Cannot preserve promotion cursor from phase "
                   << ha::StandbyPhaseToString(phase);
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (!metadata_store || applied_cursor.last_seq == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    // Destroy old reader -> applier -> metadata store outside state_mutex_ so
    // oplog_applier_ never retains a dangling pointer to the replaced store.
    std::unique_ptr<StandbyMetadataStore> old_metadata;
    std::unique_ptr<OpLogApplier> old_applier;
    std::unique_ptr<OpLogBatchStandbyReader> old_reader;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        old_reader = std::move(batch_standby_reader_);
        old_applier = std::move(oplog_applier_);
        old_metadata = std::move(metadata_store_);
        metadata_store_ = std::move(metadata_store);
        batch_snapshot_baseline_ = applied_cursor;
        batch_snapshot_producer_view_version_ = producer_view_version;
        preserve_promotion_baseline_ = true;
    }
    old_reader.reset();
    old_applier.reset();
    old_metadata.reset();
    applied_seq_id_.store(applied_cursor.last_seq, std::memory_order_release);
    primary_seq_id_.store(applied_cursor.last_seq, std::memory_order_release);
    PublishRuntimeState();
    LOG(INFO) << "Reinstalled detached promotion baseline, applied_seq="
              << applied_cursor.last_seq
              << ", batch_id=" << applied_cursor.batch_id;
    return ErrorCode::OK;
}

bool HotStandbyService::IsBatchOpLogSnapshotMode() const {
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    return config_.enable_oplog_following &&
           batch_oplog_snapshot_provider_ != nullptr &&
           batch_standby_reader_ != nullptr;
}

tl::expected<ha::PromotionContext, ErrorCode>
HotStandbyService::PromoteAndDetach() {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);

    auto expected_phase = ha::StandbyPhase::kFollowing;
    if (!phase_.compare_exchange_strong(expected_phase,
                                        ha::StandbyPhase::kPromoting,
                                        std::memory_order_acq_rel)) {
        LOG(ERROR) << "Standby is not ready for promotion, phase="
                   << ha::StandbyPhaseToString(expected_phase);
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    RecordPhaseTransition(ha::StandbyPhase::kFollowing,
                          ha::StandbyPhase::kPromoting);

    const StandbySyncStatus status = GetSyncStatus();
    if (status.lag_entries > config_.max_replication_lag_entries) {
        LOG(WARNING)
            << "Standby has large replication lag: " << status.lag_entries
            << " entries (threshold: " << config_.max_replication_lag_entries
            << "). Promotion will proceed, but remaining OpLog entries "
            << "will be synced after promotion.";
    }
    LOG(INFO) << "Promoting Standby to Primary. Applied seq_id: "
              << status.applied_seq_id << ", lag: " << status.lag_entries
              << " entries, phase: " << ha::StandbyPhaseToString(GetPhase());

    // Non-blocking: cancels any in-flight Phase 2 staging while allowing an
    // already-staged Phase 3 job to finish Commit + Publish.
    if (snapshot_coordinator_) {
        snapshot_coordinator_->NotifyPromotion();
    }

    // Join ReplicationLoop WITHOUT holding state_mutex_.
    StopReplicationLoop();

    auto fail_promotion =
        [&](ErrorCode err) -> tl::expected<ha::PromotionContext, ErrorCode> {
        last_error_.store(err, std::memory_order_release);
        TransitionPhase(ha::StandbyPhase::kFailed);
        if (snapshot_coordinator_) {
            snapshot_coordinator_->Stop();
        }
        return tl::make_unexpected(err);
    };

    const bool is_batch_oplog = IsBatchOpLogSnapshotMode();
    const auto policy = is_batch_oplog
                            ? PromotionCatchUpPolicy::kBoundedNoProgress
                            : PromotionCatchUpPolicy::kLegacyTotalDeadline;
    const ErrorCode catch_up_err =
        FinalCatchUpForPromotionLocked(status.applied_seq_id, policy);
    if (catch_up_err != ErrorCode::OK) {
        return fail_promotion(catch_up_err);
    }
    TestFailPoint::Wait("promotion_final_catch_up_before_complete");

    // ReplicationLoop is joined and lifecycle_mutex_ is held; validate cursor,
    // replica IDs, and producer view outside state_mutex_.
    const uint64_t latest_applied_seq_id =
        GetLocalLastAppliedSequenceIdLocked();
    applied_seq_id_.store(latest_applied_seq_id, std::memory_order_release);
    primary_seq_id_.store(latest_applied_seq_id, std::memory_order_release);

    ha::PromotionContext ctx;
    ctx.applied_seq_id = latest_applied_seq_id;
    ctx.is_batch_oplog = is_batch_oplog;

    if (is_batch_oplog) {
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
            return fail_promotion(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        }

        ReplicaID max_replica_id = 0;
        if (!metadata_store_->ValidateReplicaIds(max_replica_id)) {
            return fail_promotion(ErrorCode::INVALID_PARAMS);
        }

        ViewVersionId producer_view_version =
            batch_snapshot_producer_view_version_;
        ViewVersionId current_producer_view = 0;
        if (batch_standby_reader_->ReadProducerView(current_producer_view) ==
            ErrorCode::OK) {
            producer_view_version = current_producer_view;
        }
        ctx.applied_cursor = *applied_cursor;
        ctx.producer_view_version = producer_view_version;
        ctx.max_replica_id = max_replica_id;
    }

    std::unique_ptr<OpLogBatchStandbyReader> old_reader;
    std::unique_ptr<OpLogApplier> old_applier;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        if (!metadata_store_) {
            metadata_store_ = std::make_unique<StandbyMetadataStore>();
        }
        ctx.metadata_store = std::move(metadata_store_);
        old_reader = std::move(batch_standby_reader_);
        old_applier = std::move(oplog_applier_);
    }
    // Destroy old_reader before old_applier (old_reader references applier).
    old_reader.reset();
    old_applier.reset();

    TransitionPhase(ha::StandbyPhase::kPromoted);
    TransitionPhase(ha::StandbyPhase::kStopped);

    // Drain Phase 3 worker AFTER transitioning to kStopped so an already-staged
    // snapshot finishes publishing cleanly without holding back standby phase.
    if (snapshot_coordinator_) {
        snapshot_coordinator_->Stop();
    }

    if (config_.enable_oplog_following) {
        LOG(INFO) << "Standby promoted to Primary successfully. "
                  << "All remaining OpLog entries have been synced.";
    } else {
        LOG(INFO) << "Standby promoted to Primary from snapshot baseline.";
    }
    return ctx;
}

size_t HotStandbyService::GetMetadataCount() const {
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    return metadata_store_ ? metadata_store_->GetKeyCount() : 0;
}

uint64_t HotStandbyService::GetLatestAppliedSequenceId() const {
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    return GetLocalLastAppliedSequenceIdLocked();
}

void HotStandbyService::MaybeTakeBatchOpLogSnapshot(
    const OpLogBatchStandbyPollResult& result) {
    if (!snapshot_coordinator_ || result.error != ErrorCode::OK ||
        !result.durable_prefix_present ||
        phase_.load(std::memory_order_acquire) !=
            ha::StandbyPhase::kFollowing ||
        snapshot_cancel_requested_.load(std::memory_order_acquire) ||
        !metadata_store_ || !oplog_applier_ || !batch_standby_reader_) {
        return;
    }
    const auto applied_prefix =
        batch_standby_reader_->GetLastAppliedDurablePrefix();
    const uint64_t expected = oplog_applier_->GetExpectedSequenceId();
    if (!applied_prefix || *applied_prefix != result.durable_prefix ||
        expected == 0 || expected - 1 != applied_prefix->last_seq) {
        return;
    }
    StandbySnapshotView view{
        .applied_prefix = *applied_prefix,
        .metadata_store = *metadata_store_,
    };
    (void)snapshot_coordinator_->MaybeTakeSnapshot(view,
                                                   snapshot_cancel_requested_);
}

void HotStandbyService::SetBatchOpLogSnapshotProvider(
    std::unique_ptr<BatchOpLogSnapshotProvider> provider) {
    std::lock_guard<std::mutex> lifecycle_lock(lifecycle_mutex_);
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    batch_oplog_snapshot_provider_ = std::move(provider);
}

ErrorCode HotStandbyService::RebootstrapBatchOpLog(uint64_t floor) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Rebootstrap);

    std::shared_ptr<BatchOpLogSnapshotProvider> provider;
    std::shared_ptr<HaKvBackend> kv_backend;
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        if (!replication_loop_running_.load(std::memory_order_acquire)) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        }
        provider = batch_oplog_snapshot_provider_;
        kv_backend = batch_standby_kv_backend_;
    }
    if (!provider || !kv_backend) return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;

    auto metadata = std::make_unique<StandbyMetadataStore>();
    auto applier = std::make_unique<OpLogApplier>(metadata.get(), cluster_id_);
    const auto cancelled = [this] {
        return !replication_loop_running_.load(std::memory_order_acquire);
    };
    auto restored = provider->RestoreBaseline(
        *metadata, applier.get(), floor, cancelled,
        [this, &cancelled](std::chrono::milliseconds delay) {
            return WaitForRestoreCancellation(delay, cancelled);
        });
    if (!restored) return restored.error();

    auto reader = std::make_unique<OpLogBatchStandbyReader>(
        cluster_id_, *kv_backend, *applier);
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
        cursor->last_seq < applied_seq_id_.load(std::memory_order_acquire)) {
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }

    TestFailPoint::Wait("standby_rebootstrap_before_swap");
    uint64_t current_floor = 0;
    OpLogBatchStorage storage(cluster_id_, *kv_backend);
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

    // Leaf state_mutex_ is never held across Stop()/PromoteAndDetach() joins,
    // so acquiring it here cannot deadlock or spin-poll.
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
        if (!replication_loop_running_.load(std::memory_order_acquire) ||
            phase_.load(std::memory_order_acquire) !=
                ha::StandbyPhase::kRebootstrapping) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        }
        // Swapping preserves old state until all replacement references exist.
        // Locals destroy the old reader before its applier and metadata store
        // outside state_mutex_.
        metadata_store_.swap(metadata);
        oplog_applier_.swap(applier);
        batch_standby_reader_.swap(reader);
        batch_snapshot_baseline_ = *cursor;
        batch_snapshot_producer_view_version_ = restored->producer_view_version;
    }

    HAMetricManager::instance().update_snapshot_runtime(
        [&](auto& metrics) { metrics.applied_batch = cursor->batch_id; });
    applied_seq_id_.store(cursor->last_seq, std::memory_order_release);
    primary_seq_id_.store(cursor->last_seq, std::memory_order_release);
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(cursor->last_seq));
    last_error_.store(ErrorCode::OK, std::memory_order_release);

    auto expected_phase = ha::StandbyPhase::kRebootstrapping;
    if (phase_.compare_exchange_strong(expected_phase,
                                       ha::StandbyPhase::kFollowing,
                                       std::memory_order_acq_rel)) {
        RecordPhaseTransition(ha::StandbyPhase::kRebootstrapping,
                              ha::StandbyPhase::kFollowing);
    }
    return metric_timer.Success(ErrorCode::OK);
}

void HotStandbyService::ReplicationLoop() {
    LOG(INFO) << "Replication loop started (OpLog sync)";

    const auto retry_base =
        std::chrono::milliseconds(std::max(config_.oplog_poll_interval_ms, 1));
    const auto retry_limit =
        std::chrono::seconds(config_.batch_oplog_retry_timeout_sec);
    const auto max_retry_delay =
        std::max(retry_base, std::chrono::milliseconds(5000));
    auto retry_delay = retry_base;
    std::optional<std::chrono::steady_clock::time_point> retry_started;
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

        if (phase_.load(std::memory_order_acquire) ==
            ha::StandbyPhase::kRebootstrapping) {
            const auto error = RebootstrapBatchOpLog(recovery_floor);
            last_error_.store(error, std::memory_order_release);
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
            auto result = batch_standby_reader_->PollOnce(
                config_.oplog_standby_max_batches_per_poll, read_mode);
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
            MaybeTakeBatchOpLogSnapshot(result);
            if (result.durable_prefix_present) {
                const uint64_t current_primary =
                    primary_seq_id_.load(std::memory_order_acquire);
                if (result.durable_prefix.last_seq > current_primary) {
                    primary_seq_id_.store(result.durable_prefix.last_seq,
                                          std::memory_order_release);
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
                applied_seq_id_.store(expected_after - 1,
                                      std::memory_order_release);
            }
            PublishRuntimeState();
            if (result.error != ErrorCode::OK) {
                last_error_.store(result.error, std::memory_order_release);
                if (result.disposition ==
                    OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED) {
                    recovery_floor = result.compaction_floor;
                    auto expected_phase = ha::StandbyPhase::kFollowing;
                    if (phase_.compare_exchange_strong(
                            expected_phase, ha::StandbyPhase::kRebootstrapping,
                            std::memory_order_acq_rel)) {
                        RecordPhaseTransition(
                            ha::StandbyPhase::kFollowing,
                            ha::StandbyPhase::kRebootstrapping);
                        continue;
                    }
                    if (expected_phase == ha::StandbyPhase::kStopped) {
                        // Stop() won the phase transition before we entered
                        // kRebootstrapping; clear the stale cursor before
                        // returning to Stop()'s join.
                        std::unique_ptr<OpLogBatchStandbyReader> stale_reader;
                        {
                            std::lock_guard<std::mutex> state_lock(
                                state_mutex_);
                            stale_reader = std::move(batch_standby_reader_);
                            batch_snapshot_baseline_.reset();
                            preserve_promotion_baseline_ = false;
                        }
                        break;
                    }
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
                auto expected_phase = ha::StandbyPhase::kFollowing;
                if (phase_.compare_exchange_strong(expected_phase,
                                                   ha::StandbyPhase::kFailed,
                                                   std::memory_order_acq_rel)) {
                    RecordPhaseTransition(ha::StandbyPhase::kFollowing,
                                          ha::StandbyPhase::kFailed);
                }
                replication_loop_cv_.notify_all();
                break;
            }
            retry_started.reset();
            retry_delay = retry_base;
            last_error_.store(ErrorCode::OK, std::memory_order_release);
        }

        if (oplog_applier_) {
            const uint64_t expected = oplog_applier_->GetExpectedSequenceId();
            const uint64_t current_applied =
                (expected > 0) ? (expected - 1) : 0;
            if (current_applied > 0) {
                applied_seq_id_.store(current_applied,
                                      std::memory_order_release);
                PublishRuntimeState();
            }
        }

        if (!standby_has_more_pages) {
            wait_for_next_poll(
                std::chrono::milliseconds(config_.oplog_poll_interval_ms));
        }
    }

    replication_loop_running_.store(false, std::memory_order_release);
    replication_loop_cv_.notify_all();
    LOG(INFO) << "Replication loop stopped";
}

}  // namespace mooncake
