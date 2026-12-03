#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "ha/ha_types.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/capture.h"
#include "ha/snapshot/batch_oplog/promotion.h"
#include "ha/standby_metadata_store.h"
#include "standby_state_machine.h"
#include "types.h"

namespace mooncake {

// Forward declarations
class MasterService;
class HaKvBackend;
class OpLogBatchStandbyReader;
enum class OpLogBatchStandbyPollDisposition;
struct OpLogBatchStandbyPollResult;

/**
 * @brief Configuration for HotStandbyService
 */
struct HotStandbyConfig {
    std::string standby_id;
    std::string primary_address;
    uint32_t replication_port{0};
    uint32_t verification_interval_sec{30};
    uint32_t max_replication_lag_entries{1000};
    bool enable_verification{true};

    // Snapshot bootstrap phase (optional): Standby will try to load the latest
    // snapshot baseline before switching to steady-state replication.
    bool enable_snapshot_bootstrap{false};

    // 禁用时仅使用启动基线（可能为空或来自快照/本地状态），不持续跟随日志。
    bool enable_oplog_following{true};

    int oplog_poll_interval_ms{1000};
    uint32_t batch_oplog_retry_timeout_sec{180};
};

/**
 * @brief Sync status information for HotStandbyService
 */
struct StandbySyncStatus {
    uint64_t applied_seq_id{0};
    uint64_t primary_seq_id{0};
    uint64_t lag_entries{0};
    std::chrono::milliseconds lag_time{0};
    bool is_syncing{false};
    bool is_connected{false};
    bool is_recovering{false};
    StandbyState state{StandbyState::STOPPED};
    std::chrono::milliseconds time_in_state{0};
    ErrorCode last_error{ErrorCode::OK};
};

/**
 * @brief 管理热备元数据的启动恢复、批量日志复制、一致视图捕获与升主移交。
 *
 * 复制线程通过共享 KV 后端读取并应用 OpLog，不通过 Primary 地址接收日志。
 * 快照协调器由上层另行创建：它提交 capture 请求，复制线程在完整日志边界暂停，
 * 协调器分块复制并上传元数据，释放 capture 后复制继续；此机制不使用 COW。
 *
 * 升主前由调用方完成选主和旧 producer 隔离，本类负责最终追赶及元数据交付，
 * 不创建对外服务的 MasterService。周期核验线程目前仅有等待框架，尚未实现核验。
 */
class HotStandbyService {
   public:
    using SyncStatusCallback = std::function<void(const StandbySyncStatus&)>;

    explicit HotStandbyService(const HotStandbyConfig& config);
    ~HotStandbyService();

    /**
     * @brief Start standby runtime: snapshot bootstrap plus optional OpLog
     * following
     * @param primary_address Address of the Primary Master (not used with
     * OpLog backend-based sync)
     * @param oplog_endpoints Comma-separated OpLog backend endpoints
     * @param cluster_id Cluster identifier for OpLog path
     * @return ErrorCode::OK on success
     */
    ErrorCode Start(const std::string& primary_address,
                    const std::string& oplog_endpoints,
                    const std::string& cluster_id);

    /**
     * @brief 停止并回收工作线程，保留本地元数据；应从工作线程之外调用。
     */
    void Stop();

    /**
     * @brief 查询监控状态，不获取服务级 mutex_；各字段不是统一时刻的原子快照。
     * @return 最近缓存的序号、恢复标记和状态机信息。
     */
    StandbySyncStatus GetSyncStatus() const;

    /**
     * @brief 检查是否允许开始升主准备；不保证已经追平日志。
     * @return 处于 WATCHING 且未在重建快照基线时为 true，延迟阈值只用于告警。
     */
    bool IsReadyForPromotion() const;

    /**
     * @brief Promote this standby to Primary
     *
     * This method should be called after successful leader election.
     * It ensures all Op Logs are applied and transitions the state machine.
     * The caller is responsible for creating the MasterService separately.
     *
     * @return ErrorCode::OK on success, other codes on failure
     */
    ErrorCode Promote();

    // Remember the applied durable prefix across Stop()/Start(). Used when
    // promotion fails before the metadata store is detached.
    void MarkAppliedCursorForRestart();

    // Reinstall a detached promotion handoff. The following Start() resumes
    // from this cursor instead of reloading an older snapshot.
    ErrorCode PreservePromotionBaseline(
        std::unique_ptr<StandbyMetadataStore> metadata_store,
        DurablePrefix applied_cursor, ViewVersionId producer_view_version,
        std::vector<StandbySegmentInfo> segments);

    /**
     * @brief Promote this standby to Primary and export a snapshot atomically.
     *
     * Holds mutex_ through the entire promotion + export process, ensuring
     * the snapshot is captured before any state is released.
     *
     * @param out Output parameter to receive the snapshot
     * @return ErrorCode::OK on success, other codes on failure
     */
    ErrorCode PromoteAndExportSnapshot(StandbySnapshot& out);

    // 判断是否具备批量快照的 store 移交路径，实际升主还需单独检查状态并追平。
    bool IsBatchOpLogSnapshotMode() const;
    // 最终追赶并移动 store 所有权，同时交付批次游标、segments 和副本编号边界。
    tl::expected<BatchOpLogPromotionHandoff, ErrorCode>
    PromoteAndDetachBatchOpLogStore();

    /**
     * @brief Get the number of metadata entries in the local store
     */
    size_t GetMetadataCount() const;

    /**
     * @brief 读取最新已应用序号，运行中及升主停止后均可查询。
     *
     * 升主后的新 writer 应从这一边界之后继续分配日志序号。
     *
     * @return Latest applied sequence ID, or 0 if not available
     */
    uint64_t GetLatestAppliedSequenceId() const;

    // 只复制对象元数据表，不包含日志序号、segments 和权重状态。
    bool ExportMetadataSnapshot(std::vector<StandbyObjectEntry>& out) const;

    /**
     * Export complete standby snapshot including:
     * - Applied OpLog sequence ID
     * - All object metadata
     * - All registered segments (via OpLogApplier's segment registry)
     *
     * 稳态 Apply 不持有服务级锁，各部分不保证来自同一日志边界；一致快照应使用
     * capture 协议，或在停止复制后通过 PromoteAndExportSnapshot() 导出。
     *
     * @param out Output parameter to receive the snapshot
     * @return true on success, false on failure (e.g., service not running)
     */
    bool ExportStandbySnapshot(StandbySnapshot& out) const;

    // 等待复制线程交付稳定视图；对象只保存游标，持有期间暂停本实例 Apply。
    std::optional<BatchOpLogSnapshotCapture> BeginBatchOpLogSnapshotCapture();
    // 校验 capture 归属与代次，沿游标复制最多 count 条对象记录。
    bool CopyNextBatchOpLogSnapshotChunk(size_t count,
                                         BatchOpLogSnapshotCapture& capture,
                                         std::vector<StandbyObjectEntry>& out);
    // 释放捕获以恢复 Apply，并通知协调器记录快照暂停后的补追目标。
    void EndBatchOpLogSnapshotCapture(BatchOpLogSnapshotCapture& capture);

    // N06 coordinator seams. These stay inert unless a coordinator is
    // explicitly constructed by the caller.
    std::optional<DurablePrefix> GetLastAppliedBatchOpLogSnapshotPrefix() const;
    void CancelBatchOpLogSnapshotCapture();
    using SnapshotLifecycleCallback = std::function<void()>;
    void SetBatchOpLogSnapshotCaptureReleasedCallback(
        SnapshotLifecycleCallback callback);
    void SetBatchOpLogSnapshotPromotionCallback(
        SnapshotLifecycleCallback callback);
    void SetBatchOpLogSnapshotStopCallback(SnapshotLifecycleCallback callback);

    // Inject the new batch-OpLog bootstrap path. It owns no running state;
    // Start() gives it temporary stores and installs them only on success.
    void SetBatchOpLogSnapshotProvider(
        std::unique_ptr<BatchOpLogSnapshotProvider> provider);

    // 在注册方或触发通知的现有线程同步执行回调，不另建线程；回调应避免重入需要
    // 服务锁或 join 工作线程的生命周期接口，GetSyncStatus() 可在回调中查询。
    void SetSyncStatusCallback(SyncStatusCallback callback);

    /**
     * @brief Test seam: inject a HaKvBackend used for Start()/replication and
     *        promotion catch-up. When set, Start() skips live etcd connection
     *        (and works even when STORE_USE_ETCD is OFF).
     */
    void SetCatchUpBatchKvBackendForTesting(
        std::shared_ptr<HaKvBackend> backend);

    // Selects the durable OpLog backend opened by Start(). Defaults to etcd so
    // existing callers keep the previous connection path.
    void SetOpLogBackendType(ha::HABackendType type);

    /**
     * @brief 读取状态机的原子状态；WATCHING 不保证已追平或未处于 rebootstrap。
     */
    StandbyState GetState() const { return state_machine_.GetState(); }

    /**
     * @brief 暴露只读状态机接口，供监控和调试查询状态历史等信息。
     */
    const StandbyStateMachine& GetStateMachine() const {
        return state_machine_;
    }

   private:
    enum class PromotionCatchUpPolicy {
        // 兼容升主入口：总追赶窗口 30 秒。
        kLegacyTotalDeadline,
        // store 移交入口：限制连续无进展时间，取得进展后刷新窗口。
        kBoundedNoProgress,
    };

    // 以下 *Locked 辅助方法由持有 mutex_ 的生命周期路径调用，不重复获取该锁。
    ErrorCode PrepareBootstrapBaselineLocked(uint64_t& baseline_seq_id);
    ErrorCode LoadSnapshotBaselineLocked(uint64_t& baseline_seq_id);
    ErrorCode LoadBatchOpLogSnapshotBaselineLocked(uint64_t& baseline_seq_id);
    ErrorCode StartOplogFollowingLocked(uint64_t baseline_seq_id);
    void ActivateSnapshotOnlyStandbyLocked(uint64_t baseline_seq_id);
    uint64_t GetLocalLastAppliedSequenceIdLocked() const;
    ErrorCode FinalCatchUpForPromotionLocked(uint64_t current_applied_seq_id,
                                             PromotionCatchUpPolicy policy);
    ErrorCode FinalCatchUpBatchRecordsLocked(HaKvBackend& backend,
                                             PromotionCatchUpPolicy policy);
    void StopReplicationLoop();
    void HandleSnapshotCaptureRequest(
        const OpLogBatchStandbyPollResult& result);
    void CancelSnapshotCapture();
    void NotifySnapshotPromotion();
    void NotifySnapshotStop();

    ErrorCode PreparePromotionLocked(uint64_t current_applied_seq_id,
                                     PromotionCatchUpPolicy policy);
    ErrorCode CompletePromotionLocked();

    void NotifySyncStatus();

    /**
     * @brief Main replication loop (runs in background thread)
     */
    void ReplicationLoop();
    ErrorCode RebootstrapBatchOpLog(uint64_t floor);

    /**
     * @brief Verification loop (runs in background thread)
     */
    void VerificationLoop();

    HotStandbyConfig config_;

    std::unique_ptr<StandbyMetadataStore> metadata_store_;
    std::shared_ptr<BatchOpLogSnapshotProvider> batch_oplog_snapshot_provider_;

    // OpLog replication components
    std::unique_ptr<OpLogApplier> oplog_applier_;
    std::shared_ptr<HaKvBackend> batch_standby_kv_backend_;
    std::unique_ptr<OpLogBatchStandbyReader> batch_standby_reader_;
    std::optional<DurablePrefix> batch_snapshot_baseline_;
    ViewVersionId batch_snapshot_producer_view_version_{0};
    std::vector<StandbySegmentInfo> preserved_segments_;
    bool preserve_promotion_baseline_{false};

    std::shared_ptr<HaKvBackend> catch_up_batch_kv_backend_for_testing_;

    // Configuration for OpLog sync
    std::string oplog_endpoints_;
    std::string cluster_id_;
    ha::HABackendType oplog_backend_type_{ha::HABackendType::ETCD};

    // Replication state
    std::atomic<uint64_t> applied_seq_id_{0};
    std::atomic<uint64_t> primary_seq_id_{0};
    std::atomic<ErrorCode> last_error_{ErrorCode::OK};
    std::atomic<bool> recovering_{false};

    // State machine for managing service lifecycle
    StandbyStateMachine state_machine_;

    // 查询运行阶段，包含 PROMOTING；不直接表示后台线程对象仍在执行。
    bool IsRunning() const { return state_machine_.IsRunning(); }
    // 根据状态机推导连接状态，不执行实际的后端连通性探测。
    bool IsConnected() const { return state_machine_.IsConnected(); }

    // Background threads
    std::thread replication_thread_;
    std::thread verification_thread_;
    std::atomic<bool> replication_loop_running_{false};
    std::mutex replication_loop_mutex_;
    std::condition_variable replication_loop_cv_;
    mutable std::mutex batch_snapshot_cursor_mutex_;
    std::optional<DurablePrefix> last_applied_batch_snapshot_prefix_;

    std::shared_ptr<BatchOpLogSnapshotCapture::LeaseState>
        snapshot_capture_state_{
            std::make_shared<BatchOpLogSnapshotCapture::LeaseState>()};
    std::optional<BatchOpLogSnapshotCapture> ready_snapshot_capture_;

    // 服务锁保护生命周期和组件替换，不覆盖稳态 Apply；capture 通过暂停复制维持
    // 对象游标有效，不能仅凭持有此锁就假定所有元数据组成同一时刻的一致视图。
    mutable std::mutex mutex_;
    mutable std::mutex sync_status_callback_mutex_;
    mutable std::mutex snapshot_lifecycle_callback_mutex_;
    SyncStatusCallback sync_status_callback_;
    SnapshotLifecycleCallback snapshot_capture_released_callback_;
    SnapshotLifecycleCallback snapshot_promotion_callback_;
    SnapshotLifecycleCallback snapshot_stop_callback_;
};

}  // namespace mooncake
