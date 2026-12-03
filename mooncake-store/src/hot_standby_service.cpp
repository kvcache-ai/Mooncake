#include "hot_standby_service.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <thread>

#include "ha/kv/ha_kv_backend_factory.h"
#include "ha_metric_manager.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"

namespace mooncake {

/**
 * @brief 创建本地元数据容器和初始 applier，注册状态变化的日志、指标及通知回调。
 * 此时不启动线程或连接后端；Start() 会使用实际 cluster_id 重建 applier。
 */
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

/**
 * @brief 停止服务并回收工作线程，避免 joinable 的线程对象析构时终止进程。
 * 析构应由工作线程之外的生命周期管理方执行。
 */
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

/**
 * @brief 启动热备：回收旧线程、连接日志后端、恢复基线，再按配置启动复制。
 * 全程持有 mutex_，与停止、升主串行；已运行时直接返回 OK。
 * 升主失败后保留的基线可供本次启动复用，避免重新加载更旧的快照。
 * 返回 OK 表示启动成功，不保证后台已经追平全部持久化日志。
 *
 * @param primary_address 保存的主节点地址；当前复制从 KV 读取，不使用此地址。
 * @param oplog_endpoints 日志后端连接地址。
 * @param cluster_id 隔离日志及快照状态的集群标识。
 */
ErrorCode HotStandbyService::Start(const std::string& primary_address,
                                   const std::string& oplog_endpoints,
                                   const std::string& cluster_id) {
    std::lock_guard<std::mutex> lock(mutex_);

    // Use state machine to check if already running
    if (IsRunning()) {
        LOG(WARNING) << "HotStandbyService is already running";
        return ErrorCode::OK;
    }

    // 回收上一次运行的后台线程，再重建 reader，防止覆盖 joinable 线程。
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
    config_.primary_address = primary_address;
    oplog_endpoints_ = oplog_endpoints;
    cluster_id_ = cluster_id;

    if (config_.enable_oplog_following) {
        // Injected test backends exercise the production Start/replication
        // path without a live etcd cluster (and without STORE_USE_ETCD).
        if (!catch_up_batch_kv_backend_for_testing_) {
            ha::HABackendSpec spec;
            spec.type = oplog_backend_type_;
            spec.connstring = oplog_endpoints;
            spec.cluster_namespace = cluster_id;
            // 初始化 HaKVBackend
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

    uint64_t baseline_seq_id = 0;
    auto baseline_err = PrepareBootstrapBaselineLocked(baseline_seq_id);
    if (baseline_err != ErrorCode::OK) {
        state_machine_.ProcessEvent(StandbyEvent::FATAL_ERROR);
        return baseline_err;
    }

    if (!config_.enable_oplog_following) {
        ActivateSnapshotOnlyStandbyLocked(baseline_seq_id);
        return ErrorCode::OK;
    }

    return StartOplogFollowingLocked(baseline_seq_id);
}

/**
 * @brief 读取本地已应用序号；调用方须持有 mutex_。
 * applier 保存的是下一条期望序号，故需减一；移交后 applier 为空时读取原子缓存。
 */
uint64_t HotStandbyService::GetLocalLastAppliedSequenceIdLocked() const {
    if (oplog_applier_) {
        uint64_t expected = oplog_applier_->GetExpectedSequenceId();
        return expected > 0 ? expected - 1 : 0;
    }
    return applied_seq_id_.load(std::memory_order_acquire);
}

/**
 * @brief 选择可恢复的启动基线，并重建 applier；调用方须持有 mutex_。
 * 快照模式优先复用保留的升主基线，否则通过 provider 恢复；非快照模式按对象表
 * 非空且序号有效的条件复用本地状态，其余情况从空状态开始。
 * 对象元数据若缺少可信序号边界会被丢弃，不能据此跳过历史日志。
 * @param baseline_seq_id 输出基线重放完成后的已应用序号。
 */
ErrorCode HotStandbyService::PrepareBootstrapBaselineLocked(
    uint64_t& baseline_seq_id) {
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
        return LoadBatchOpLogSnapshotBaselineLocked(baseline_seq_id);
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

/**
 * @brief 初始化空基线并将下一条期望序号设为 1；调用方须持有 mutex_。
 * 此兼容入口当前只清空状态，不读取快照文件；实际快照恢复走 batch provider。
 */
ErrorCode HotStandbyService::LoadSnapshotBaselineLocked(
    uint64_t& baseline_seq_id) {
    baseline_seq_id = 0;
    metadata_store_->Clear();
    oplog_applier_->Recover(0);
    return ErrorCode::OK;
}

/**
 * @brief 在临时 store/applier 中恢复快照及其日志后缀；调用方须持有 mutex_。
 * 仅在恢复成功后安装临时状态，失败时不安装半成品；输出边界包含已重放的后缀，
 * 后续 reader 从该批次游标继续，而非从快照最初覆盖的位置重复应用。
 */
ErrorCode HotStandbyService::LoadBatchOpLogSnapshotBaselineLocked(
    uint64_t& baseline_seq_id) {
    baseline_seq_id = 0;
    auto temporary_metadata = std::make_unique<StandbyMetadataStore>();
    auto temporary_applier =
        std::make_unique<OpLogApplier>(temporary_metadata.get(), cluster_id_);
    StandbySegmentRegistry temporary_registry;
    auto restored = batch_oplog_snapshot_provider_->RestoreBaseline(
        *temporary_metadata, temporary_registry, temporary_applier.get());
    if (!restored) {
        return restored.error();
    }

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

/**
 * @brief 创建批量日志 reader、安装已恢复游标并启动复制/可选核验线程。
 * 调用方须持有 mutex_；实际进度来自 applier 和 batch_snapshot_baseline_，
 * baseline_seq_id 不参与定位。WATCHING 在首次后台轮询前设置，不代表已追平。
 */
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

/**
 * @brief 将已准备的基线标记为可用，不启动持续复制或核验线程。
 * 调用方须持有 mutex_；基线可能来自快照、本地状态或空状态，之后不会持续更新。
 */
void HotStandbyService::ActivateSnapshotOnlyStandbyLocked(
    uint64_t baseline_seq_id) {
    state_machine_.ProcessEvent(StandbyEvent::SYNC_COMPLETE);
    LOG(INFO) << "HotStandbyService started in snapshot-only mode, cluster="
              << cluster_id_ << ", state=" << StandbyStateToString(GetState())
              << ", applied_seq_id=" << baseline_seq_id
              << ", metadata_keys=" << metadata_store_->GetKeyCount();
}

// 注册同步状态回调并立即报告一次；回调在当前调用线程执行，不创建监控线程。
void HotStandbyService::SetSyncStatusCallback(SyncStatusCallback callback) {
    {
        std::lock_guard<std::mutex> lock(sync_status_callback_mutex_);
        sync_status_callback_ = std::move(callback);
    }
    NotifySyncStatus();
}

/**
 * @brief 复制回调后释放回调锁，再在当前线程同步报告监控状态。
 * 调用点可能已持有 mutex_，回调不应重入需要该锁或 join 工作线程的接口。
 */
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

// 测试前注入复制及最终追赶共用的 KV 后端；不加锁，应在启动前配置。
void HotStandbyService::SetCatchUpBatchKvBackendForTesting(
    std::shared_ptr<HaKvBackend> backend) {
    catch_up_batch_kv_backend_for_testing_ = std::move(backend);
}

// 选择 Start() 和最终追赶打开的日志后端类型；不加锁，应在启动前配置。
void HotStandbyService::SetOpLogBackendType(ha::HABackendType type) {
    oplog_backend_type_ = type;
}

/**
 * @brief 先取消 capture 解除复制等待，再设置停止标记、唤醒并 join 复制线程。
 * 由生命周期管理线程调用，可在持有 mutex_ 时执行；不能由复制线程调用自身。
 * 此处不回收核验线程，后者由 Stop() 统一处理。
 */
void HotStandbyService::StopReplicationLoop() {
    CancelSnapshotCapture();
    replication_loop_running_.store(false, std::memory_order_release);
    replication_loop_cv_.notify_all();
    if (replication_thread_.joinable()) {
        replication_thread_.join();
    }
}

/**
 * @brief 持有 mutex_ 停止服务、通知快照协调器，并回收复制和核验线程。
 * 保留本地元数据供后续恢复使用；重复停止可直接返回。升主成功后调用本函数，
 * 会将 PROMOTED 转为 STOPPED，因此最终状态不用于判断升主是否成功。
 */
void HotStandbyService::Stop() {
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

// 独立加锁返回已确认批次边界；恢复期间可能为空，避免直接读取运行中的 reader。
std::optional<DurablePrefix>
HotStandbyService::GetLastAppliedBatchOpLogSnapshotPrefix() const {
    std::lock_guard<std::mutex> lock(batch_snapshot_cursor_mutex_);
    return last_applied_batch_snapshot_prefix_;
}

// 提供给快照协调器的取消入口，解除请求方与复制线程的 capture 等待。
void HotStandbyService::CancelBatchOpLogSnapshotCapture() {
    CancelSnapshotCapture();
}

// 注册显式释放 capture 后的通知，用于协调器记录需要补追的日志目标。
void HotStandbyService::SetBatchOpLogSnapshotCaptureReleasedCallback(
    SnapshotLifecycleCallback callback) {
    std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
    snapshot_capture_released_callback_ = std::move(callback);
}

// 注册升主前的快照协调回调，使协调器停止新捕获并处理已有捕获。
void HotStandbyService::SetBatchOpLogSnapshotPromotionCallback(
    SnapshotLifecycleCallback callback) {
    std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
    snapshot_promotion_callback_ = std::move(callback);
}

// 注册服务停止前的快照协调回调，通知协调器取消后台维护任务。
void HotStandbyService::SetBatchOpLogSnapshotStopCallback(
    SnapshotLifecycleCallback callback) {
    std::lock_guard<std::mutex> lock(snapshot_lifecycle_callback_mutex_);
    snapshot_stop_callback_ = std::move(callback);
}

// 复制回调后释放回调锁，再同步通知升主；调用方可能仍持有服务级 mutex_。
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

// 复制回调后释放回调锁，再同步通知停止；回调应避免重入服务生命周期接口。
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

/**
 * @brief 从原子缓存和状态机组装监控状态，不获取服务级 mutex_，便于回调中查询。
 * 各字段并非同一时刻的原子快照；主端序号仅为最近观察值，连接状态由状态机推导，
 * lag_time 当前固定为 0，is_syncing 也不表示此刻正在应用日志。
 */
StandbySyncStatus HotStandbyService::GetSyncStatus() const {
    StandbySyncStatus status;

    // Callbacks can query status while mutex_ is held or state is swapped.
    status.applied_seq_id = applied_seq_id_.load();
    status.is_recovering = recovering_.load(std::memory_order_acquire);

    // 主端进度来自复制线程最近观察到的 durable prefix，不直接查询 Primary。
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

/**
 * @brief 判断是否允许开始升主准备：须处于 WATCHING，且不在快照重建期间。
 * 日志落后超过阈值仅告警；本检查不保证已追平，最终安全边界由升主追赶确认。
 */
bool HotStandbyService::IsReadyForPromotion() const {
    if (recovering_.load(std::memory_order_acquire)) {
        return false;
    }
    // Use state machine to check if ready for promotion
    if (!state_machine_.IsReadyForPromotion()) {
        return false;
    }

    StandbySyncStatus status = GetSyncStatus();

    // 允许带延迟进入 PROMOTING，但必须在转为 PROMOTED 前完成最终追赶。
    if (status.lag_entries > config_.max_replication_lag_entries) {
        LOG(WARNING)
            << "Standby has large replication lag: " << status.lag_entries
            << " entries (threshold: " << config_.max_replication_lag_entries
            << "). Promotion will proceed, but remaining OpLog entries "
            << "will be synced after promotion.";
    }

    // 日志连续性和追平检查留给 PreparePromotionLocked 中的 reader 轮询执行。
    return true;
}

/**
 * @brief 选择测试注入、现有或新建的 KV 后端执行升主追赶；调用方须持有 mutex_。
 * 禁用日志跟随时直接成功。current_applied_seq_id 不作为目标，实际目标由 reader
 * 重新读取 durable prefix 决定，避免依赖旧的监控缓存。
 */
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
    // 追赶主
    if (batch_standby_kv_backend_) {
        return FinalCatchUpBatchRecordsLocked(*batch_standby_kv_backend_,
                                              policy);
    }

    ha::HABackendSpec spec;
    spec.type = oplog_backend_type_;
    spec.connstring = oplog_endpoints_;
    spec.cluster_namespace = cluster_id_;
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

/**
 * @brief 同步轮询直到本地应用到观察到的持久化前缀；调用方须持有 mutex_，
 * 且已停止后台复制，保证 reader/applier 只有当前线程使用。
 * 旧入口限制总追赶时间为 30 秒；移交入口限制连续无进展时间，推进序号或游标
 * 都会刷新进展时间。暂时错误退避重试，无法确认完整历史时拒绝完成升主。
 * 这些时间检查发生在轮询之间，不能中断正在阻塞的后端调用。
 */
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
    auto retry_delay = initial_retry_delay;
    auto wait_to_retry = [&] {
        const auto now = std::chrono::steady_clock::now();
        const auto deadline =
            policy == PromotionCatchUpPolicy::kLegacyTotalDeadline
                ? legacy_deadline
                : last_progress + no_progress_timeout;
        if (now >= deadline) {  // 其中
            return false;
        }
        std::this_thread::sleep_for(std::min(
            retry_delay, std::chrono::duration_cast<std::chrono::milliseconds>(
                             deadline - now)));
        retry_delay = std::min(retry_delay * 2, max_retry_delay);
        return true;
    };
    for (;;) {
        if (policy == PromotionCatchUpPolicy::kLegacyTotalDeadline &&
            std::chrono::steady_clock::now() >= legacy_deadline) {
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
        const uint64_t expected_before =
            oplog_applier_->GetExpectedSequenceId();
        const auto cursor_before = reader->GetLastAppliedDurablePrefix();
        // 执行进度的追赶
        auto result = reader->PollOnce();
        const uint64_t expected_after = oplog_applier_->GetExpectedSequenceId();
        const auto cursor_after = reader->GetLastAppliedDurablePrefix();
        const bool made_progress =
            expected_after > expected_before || cursor_after != cursor_before;
        if (made_progress) {  // 根据最新的进度更改
            last_progress = std::chrono::steady_clock::now();
            retry_delay = initial_retry_delay;
        } else if (policy == PromotionCatchUpPolicy::kLegacyTotalDeadline &&
                   result.error == ErrorCode::OK) {
            retry_delay = initial_retry_delay;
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
            result.durable_prefix.last_seq) {  // 已经追赶完毕
            return ErrorCode::OK;
        }
        if (!made_progress && !wait_to_retry()) {
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
    }
}

/**
 * @brief 升主失败但尚未移交 store 时，保留同实例重启需要的游标和 segments。
 * 仅保存与已应用序号完全匹配的非零批次边界；由复制已停止的管理路径调用。
 * 这是内存基线保留，不提供跨进程持久化。
 */
void HotStandbyService::MarkAppliedCursorForRestart() {
    std::lock_guard<std::mutex> lock(mutex_);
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
    preserved_segments_ = oplog_applier_->GetSegmentRegistry().GetAllSegments();
    {
        std::lock_guard<std::mutex> cursor_lock(batch_snapshot_cursor_mutex_);
        last_applied_batch_snapshot_prefix_ = *cursor;
    }
    preserve_promotion_baseline_ = true;
    LOG(INFO) << "Preserving standby cursor across restart, applied_seq="
              << applied_seq << ", batch_id=" << cursor->batch_id;
}

/**
 * @brief 将已移交但未完成接管的 store、游标和 segments 装回热备实例。
 * 只允许 STOPPED/FAILED 状态及非零序号；后续快照模式启动可复用这份内存基线，
 * 避免因重新加载旧快照而回退，applier 和 reader 留到 Start() 重建。
 */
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

/**
 * @brief 进入 PROMOTING，停止后台复制并完成最终追赶，再完成状态切换和停止。
 * 使用 30 秒总追赶窗口，不创建 MasterService，也不转移元数据所有权。
 * 调用方须先取得 leadership 并隔离旧 producer；本函数不负责选主与 fencing。
 */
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

/**
 * @brief 执行升主前的公共准备；调用方须持有 mutex_ 且已进入 PROMOTING。
 * 通知快照协调器、取消 capture 并 join 复制线程后，当前线程接管日志应用。
 * 停止后再次检查 recovering_，覆盖准入检查与复制退出之间的竞态；恢复中或
 * 最终追赶失败均触发 PROMOTION_FAILED，成功则刷新序号缓存。
 */
ErrorCode HotStandbyService::PreparePromotionLocked(
    uint64_t current_applied_seq_id, PromotionCatchUpPolicy policy) {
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

// 持有 mutex_ 且已追平后提交 PROMOTION_SUCCESS；只切换状态，不启动主服务。
ErrorCode HotStandbyService::CompletePromotionLocked() {
    auto promotion_success =
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_SUCCESS);
    if (!promotion_success.allowed) {
        LOG(ERROR) << "Cannot finish promotion: " << promotion_success.reason;
        state_machine_.ProcessEvent(StandbyEvent::PROMOTION_FAILED);
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

/**
 * @brief 完成升主追赶后，在释放 mutex_ 前导出序号、对象、权重及 segments。
 * 后台复制已停止，因此导出内容对应最终应用边界；对象会被完整复制到 out。
 * 使用 30 秒总追赶窗口；解锁后调用 Stop() 回收线程，主服务由上层另行构建。
 */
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

    // 导出现有的快照
    // Export snapshot BEFORE unlocking mutex (atomic promotion + export)
    uint64_t latest_applied_seq_id = GetLocalLastAppliedSequenceIdLocked();
    out.oplog_sequence_id = latest_applied_seq_id;
    if (metadata_store_) {
        metadata_store_->Snapshot(out.objects);
        out.weight_metadata = metadata_store_->SnapshotWeightMetadata();
    } else {
        out.objects.clear();
        out.weight_metadata = WeightMetadataSnapshot{};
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

// 检查日志跟随、provider 和 reader 是否齐备，供上层选择 store 所有权移交路径。
bool HotStandbyService::IsBatchOpLogSnapshotMode() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return config_.enable_oplog_following &&
           batch_oplog_snapshot_provider_ != nullptr &&
           batch_standby_reader_ != nullptr;
}

/**
 * @brief 最终追赶后移交整个元数据 store，避免先生成完整对象数组再交给主服务。
 * 使用连续无进展超时；要求已应用序号与批次游标匹配，并验证副本 ID、记录最大值。
 * 成功后携带 segments、producer view 和游标移动 store 所有权，清理引用它的
 * reader/applier，再停止服务；调用方负责恢复主服务或在失败后归还基线。
 */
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

// 在服务锁保护下统计各 tenant 的对象 key 数，不计 segments 和独立的权重记录。
size_t HotStandbyService::GetMetadataCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return metadata_store_ ? metadata_store_->GetKeyCount() : 0;
}

// 查询已应用序号；优先读取 applier 的期望序号减一，store 移交后读取保留的缓存。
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

/**
 * @brief 在对象表锁下复制全部对象；store 已移交时清空输出并返回 false。
 * 此接口不导出日志边界、segments 或权重状态，也不要求服务仍在运行。
 */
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

/**
 * @brief 导出运行中服务的序号、对象、权重和 segments，未运行时返回 false。
 * mutex_ 保护服务对象的生命周期，但稳态 Apply 不持有该锁，各部分可能来自不同
 * 时刻；要求统一日志边界时应走 capture 协议或停止复制后的升主导出接口。
 */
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
    } else {
        out.objects.clear();
        out.weight_metadata = WeightMetadataSnapshot{};
    }

    // Export segments from OpLogApplier's registry (Patch B)
    if (oplog_applier_) {
        out.segments = oplog_applier_->GetSegmentRegistry().GetAllSegments();
    } else {
        out.segments.clear();
    }

    return true;
}

/**
 * @brief 由快照线程申请一致视图，等待复制线程在完成一次轮询后处理请求。
 * 持锁设置 requested/generation，再释放服务锁并等待；复制线程交付 capture 后
 * 暂停 Apply。capture 只复制 segments/权重并保存对象游标，不复制全部对象。
 * 不具备捕获条件或请求被取消时返回空；调用方用完须及时释放 capture。
 */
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

/**
 * @brief 由快照线程沿 capture 游标复制最多 count 条对象记录。
 * 校验所属 lease 状态、active 和 generation 后，在 capture 锁下读取，防止取消
 * 或替换状态与本次读取交错；跨分块的一致性依靠复制线程暂停，未采用 COW。
 */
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

/**
 * @brief 显式释放本实例的 capture，唤醒复制线程，并通知协调器记录补追目标。
 * writer 在数据分块上传完成后调用，此后的文件校验、manifest 写入和发布可与
 * 复制并行；capture 析构也能释放等待，但不会执行这里的协调器通知。
 */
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

/**
 * @brief 在复制线程的一次 PollOnce() 之后处理捕获请求，建立完整日志边界。
 * 要求本轮无错误、已应用批次游标等于观察到的 durable prefix，且 applier 序号
 * 与游标一致。随后复制 segments/权重、保存对象迭代器，交付 capture 并等待释放。
 * 等待期间不再 Poll/Apply，Primary 仍可追加日志；无一致边界时本次请求返回空。
 */
void HotStandbyService::HandleSnapshotCaptureRequest(
    const OpLogBatchStandbyPollResult& result) {
    auto state = snapshot_capture_state_;
    std::unique_lock<std::mutex> lock(state->mutex);
    if (!state->requested) {  // Capture Request 由 snapshot coordinator 发出
        return;
    }

    const auto pause_start = std::chrono::steady_clock::now();
    // 请求已受理；capture 是否仍被使用由 active 表示，不能据此恢复 Apply。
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
        ready_snapshot_capture_ = std::move(capture);
        state->active = true;
    }
    state->cv.notify_all();

    // wait 会释放 capture 锁，让 writer 分块读取；当前复制线程在此暂停 Apply。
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

/**
 * @brief 取消待处理/活跃 capture，唤醒申请方和复制线程，使旧 capture 不能再读。
 * 尚未交付的 capture 移到锁外销毁，避免其析构释放逻辑再次获取同一把锁。
 * 这里只取消本地捕获，不删除已上传文件，也不直接停止协调器线程。
 */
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

// 持有服务锁安装基线恢复 provider；设置本身不加载快照、不启动后台任务。
void HotStandbyService::SetBatchOpLogSnapshotProvider(
    std::unique_ptr<BatchOpLogSnapshotProvider> provider) {
    std::lock_guard<std::mutex> lock(mutex_);
    batch_oplog_snapshot_provider_ = std::move(provider);
}

/**
 * @brief 复制落后于日志清理边界时，在临时状态中恢复合格快照并重放后缀。
 * floor 是批次编号；恢复期间设置 recovering_，禁止升主及新 capture，并保留旧
 * 状态。候选须追到观察到的持久化前缀、不回退序号，且安装前再次满足清理边界。
 * 本函数在复制线程运行，不由调用方持有 mutex_；只在取 provider 和成组替换
 * store/applier/reader 时尝试获取服务锁，收到停止请求后不继续等待该锁。
 * 失败保留 recovering_ 与旧状态，由复制循环退避重试；成功后才解除恢复标记。
 */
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

    auto metadata = std::make_unique<StandbyMetadataStore>();
    auto applier = std::make_unique<OpLogApplier>(metadata.get(), cluster_id_);
    StandbySegmentRegistry registry;
    auto restored = provider->RestoreBaseline(
        *metadata, registry, applier.get(), floor, [this] {
            return !replication_loop_running_.load(std::memory_order_acquire);
        });
    if (!restored) return restored.error();
    auto reader = std::make_unique<OpLogBatchStandbyReader>(
        cluster_id_, *batch_standby_kv_backend_, *applier);
    const DurablePrefix baseline{.batch_id = restored->last_applied_batch_id,
                                 .last_seq = restored->last_applied_seq};
    auto err = reader->SetBaselineCursor(baseline);
    if (err != ErrorCode::OK) return err;
    // Recheck the floor and durable suffix after restoring the candidate.
    OpLogBatchStandbyPollResult poll;
    do {
        if (!replication_loop_running_.load(std::memory_order_acquire)) {
            return ErrorCode::ETCD_CTX_CANCELLED;
        }
        poll = reader->PollOnce();
        if (poll.error != ErrorCode::OK) return poll.error;
    } while (poll.durable_prefix_present &&
             applier->GetExpectedSequenceId() - 1 <
                 poll.durable_prefix.last_seq);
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

/**
 * @brief 复制线程主循环：轮询批量日志、驱动 reader 顺序 Apply 并报告进度。
 * 每轮更新批次游标后处理 capture 请求；活跃 capture 使本线程等待，而快照线程
 * 独立执行编码和上传。正常复制不持有服务级 mutex_，生命周期替换须协调停止。
 * 暂时错误在无进展窗口内指数退避，超时/致命错误进入 FAILED；历史已被清理时
 * 转入 rebootstrap，其失败持续退避重试。退出统一取消 capture 并唤醒等待方。
 */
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
            // 若正在恢复，尝试 Rebootstrap
            const auto error = RebootstrapBatchOpLog(recovery_floor);
            last_error_.store(error, std::memory_order_release);
            NotifySyncStatus();
            if (error != ErrorCode::OK) {
                wait_for_next_poll(retry_delay);
                retry_delay = std::min(retry_delay * 2, max_retry_delay);
            } else {
                retry_started.reset();
                retry_delay = retry_base;
            }
            continue;
        }

        if (batch_standby_reader_) {
            const uint64_t expected_before =
                oplog_applier_->GetExpectedSequenceId();
            // !核心功能：拉取 OpLog 然后顺序 apply
            auto result = batch_standby_reader_->PollOnce();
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
            if (expected_after > 0) {
                applied_seq_id_.store(expected_after - 1);
            }
            if (result.error != ErrorCode::OK) {
                last_error_.store(result.error, std::memory_order_release);
                const bool made_progress = expected_after > expected_before;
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

        wait_for_next_poll(
            std::chrono::milliseconds(config_.oplog_poll_interval_ms));
    }

    replication_loop_running_.store(false, std::memory_order_release);
    CancelSnapshotCapture();
    replication_loop_cv_.notify_all();
    LOG(INFO) << "Replication loop stopped";
}

/**
 * @brief 可选核验线程的周期等待框架，停止时通过共享条件变量及时退出。
 * 当前只输出跳过日志，尚未采样对象、计算校验和或与 Primary 比对；开启配置
 * 不代表已经提供在线一致性核验能力。
 */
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
