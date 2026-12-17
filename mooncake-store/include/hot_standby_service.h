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

#include <ylt/util/tl/expected.hpp>

#include "ha/ha_types.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_config.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/promotion.h"
#include "ha/standby_metadata_store.h"
#include "types.h"

namespace mooncake {

// Forward declarations
class BatchOpLogSnapshotCoordinator;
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
    uint32_t max_replication_lag_entries{1000};

    // Snapshot bootstrap phase (optional): Standby will try to load the latest
    // snapshot baseline before switching to steady-state replication.
    bool enable_snapshot_bootstrap{false};

    // When disabled, the standby starts empty without metadata replication.
    bool enable_oplog_following{true};

    int oplog_poll_interval_ms{1000};
    uint32_t oplog_standby_max_batches_per_poll{
        kDefaultOpLogStandbyMaxBatchesPerPoll};
    uint32_t batch_oplog_retry_timeout_sec{180};
    uint32_t ha_redis_expected_replicas_per_shard{0};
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
    ha::StandbyPhase phase{ha::StandbyPhase::kStopped};
    std::chrono::milliseconds time_in_state{0};
    ErrorCode last_error{ErrorCode::OK};
};

/**
 * @brief HotStandbyService manages standby replication, optional batch-OpLog
 * snapshot coordination, and promotion handoff.
 *
 * Lock hierarchy (never reversed):
 *   lifecycle_mutex_ -> state_mutex_ -> restore_cancel_mutex_
 *   (independent leaf: runtime_state_mutex_, acquired only by
 *   PublishRuntimeState(), never nested under state_mutex_)
 * - lifecycle_mutex_ serializes control-plane operations (Start, Stop,
 *   PromoteAndDetach, configuration setters) and is NEVER acquired by
 *   ReplicationLoop or RebootstrapBatchOpLog.
 * - state_mutex_ is a leaf lock protecting short pointer/field swaps and
 *   read-only observers; it is NEVER held across RPC/I/O or thread joins.
 */
class HotStandbyService {
   public:
    explicit HotStandbyService(const HotStandbyConfig& config);
    ~HotStandbyService();

    /**
     * @brief Start standby runtime: snapshot bootstrap plus optional OpLog
     * following.
     * @param primary_address Address of the Primary Master (not used with
     * OpLog backend-based sync)
     * @param oplog_endpoints Comma-separated OpLog backend endpoints
     * @param cluster_id Cluster identifier for OpLog path
     * @param cancelled Optional shutdown predicate checked during bootstrap
     * @return ErrorCode::OK on success, ETCD_CTX_CANCELLED if startup is
     * stopped
     */
    ErrorCode Start(const std::string& primary_address,
                    const std::string& oplog_endpoints,
                    const std::string& cluster_id,
                    std::function<bool()> cancelled = {});

    /**
     * @brief Stop replication and drain any attached snapshot coordinator.
     */
    void Stop();

    /**
     * @brief Get current synchronization status.
     */
    StandbySyncStatus GetSyncStatus() const;

    /**
     * @brief Check if standby is ready for promotion.
     */
    bool IsReadyForPromotion() const;

    /**
     * @brief Unified promotion path: performs final OpLog catch-up, detaches
     * StandbyMetadataStore (objects + segments + weight/object-storage state),
     * transitions to stopped, and drains any attached snapshot coordinator.
     */
    tl::expected<ha::PromotionContext, ErrorCode> PromoteAndDetach();

    // Remember the applied durable prefix across Stop()/Start(). Used when
    // promotion fails before the metadata store is detached.
    void MarkAppliedCursorForRestart();

    // Reinstall a detached promotion handoff (whose StandbyMetadataStore
    // already holds both objects and segments). The following Start() resumes
    // from this cursor instead of reloading an older snapshot.
    ErrorCode PreservePromotionBaseline(
        std::unique_ptr<StandbyMetadataStore> metadata_store,
        DurablePrefix applied_cursor, ViewVersionId producer_view_version);

    bool IsBatchOpLogSnapshotMode() const;

    /**
     * @brief Get the number of metadata entries in the local store.
     */
    size_t GetMetadataCount() const;

    /**
     * @brief Get the latest applied sequence ID.
     */
    uint64_t GetLatestAppliedSequenceId() const;

    // Transfers ownership of the batch-OpLog snapshot coordinator into
    // HotStandbyService so Start/Stop/PromoteAndDetach enforce deterministic
    // producer-before-consumer teardown without raw pointers.
    void AttachSnapshotCoordinator(
        std::unique_ptr<BatchOpLogSnapshotCoordinator> coordinator);

    // Inject the batch-OpLog bootstrap provider. It owns no running state;
    // Start() gives it temporary stores and installs them only on success.
    void SetBatchOpLogSnapshotProvider(
        std::unique_ptr<BatchOpLogSnapshotProvider> provider);

    // Injects a HaKvBackend used for Start()/replication and promotion
    // catch-up instead of opening one via CreateHaKvBackend().
    void SetBatchKvBackend(std::shared_ptr<HaKvBackend> backend);

    // Selects the durable OpLog backend opened by Start(). Defaults to etcd.
    void SetOpLogBackendType(ha::HABackendType type);

    // Downward signal from StandbyController indicating whether a leader view
    // is currently observed (used to publish kCatchingUp vs kStandby).
    void SetObservedLeaderPresent(bool present);

    // Lock-free runtime state cell kept up to date on every phase transition,
    // poll tick, and observed-leader update.
    std::shared_ptr<const std::atomic<ha::MasterRuntimeState>>
    RuntimeStateCell() const {
        return runtime_state_cell_;
    }

    ha::StandbyPhase GetPhase() const {
        return phase_.load(std::memory_order_acquire);
    }

   private:
    enum class PromotionCatchUpPolicy {
        kLegacyTotalDeadline,
        kBoundedNoProgress,
    };

    void RecordPhaseTransition(ha::StandbyPhase prev, ha::StandbyPhase next);
    ha::StandbyPhase TransitionPhase(ha::StandbyPhase next);
    void PublishRuntimeState() const;

    bool IsRunning() const;
    bool IsConnected() const;

    ErrorCode PrepareBootstrapBaselineLocked(
        uint64_t& baseline_seq_id, const std::function<bool()>& cancelled);
    ErrorCode LoadBatchOpLogSnapshotBaselineLocked(
        uint64_t& baseline_seq_id, const std::function<bool()>& cancelled);
    bool WaitForRestoreCancellation(std::chrono::milliseconds delay,
                                    const std::function<bool()>& cancelled);
    ErrorCode StartOplogFollowingLocked(uint64_t baseline_seq_id);
    void ActivateSnapshotOnlyStandbyLocked(uint64_t baseline_seq_id);
    uint64_t GetLocalLastAppliedSequenceIdLocked() const;
    ErrorCode FinalCatchUpForPromotionLocked(uint64_t current_applied_seq_id,
                                             PromotionCatchUpPolicy policy);
    ErrorCode FinalCatchUpBatchRecordsLocked(HaKvBackend& backend,
                                             PromotionCatchUpPolicy policy);
    void StopReplicationLoop();
    void MaybeTakeBatchOpLogSnapshot(const OpLogBatchStandbyPollResult& result);

    void ReplicationLoop();
    ErrorCode RebootstrapBatchOpLog(uint64_t floor);

    HotStandbyConfig config_;

    // State protected by state_mutex_ (leaf lock; never held across I/O/join).
    std::unique_ptr<StandbyMetadataStore> metadata_store_;
    std::shared_ptr<BatchOpLogSnapshotProvider> batch_oplog_snapshot_provider_;
    std::unique_ptr<OpLogApplier> oplog_applier_;
    std::shared_ptr<HaKvBackend> batch_standby_kv_backend_;
    std::unique_ptr<OpLogBatchStandbyReader> batch_standby_reader_;
    std::optional<DurablePrefix> batch_snapshot_baseline_;
    ViewVersionId batch_snapshot_producer_view_version_{0};
    bool preserve_promotion_baseline_{false};
    std::shared_ptr<HaKvBackend> injected_batch_kv_backend_;

    // Configuration for OpLog sync (protected by lifecycle_mutex_).
    std::string oplog_endpoints_;
    std::string cluster_id_;
    ha::HABackendType oplog_backend_type_{ha::HABackendType::ETCD};

    // Single source of truth for standby lifecycle & runtime state.
    std::atomic<ha::StandbyPhase> phase_{ha::StandbyPhase::kStopped};
    std::atomic<int64_t> phase_entered_ns_{0};
    std::atomic<bool> observed_leader_present_{false};
    std::atomic<uint64_t> applied_seq_id_{0};
    std::atomic<uint64_t> primary_seq_id_{0};
    std::atomic<ErrorCode> last_error_{ErrorCode::OK};
    std::shared_ptr<std::atomic<ha::MasterRuntimeState>> runtime_state_cell_{
        std::make_shared<std::atomic<ha::MasterRuntimeState>>(
            ha::MasterRuntimeState::kStandby)};

    // Owned consumer declared before producer thread so reverse destruction
    // always joins replication_thread_ before tearing down
    // snapshot_coordinator_.
    std::unique_ptr<BatchOpLogSnapshotCoordinator> snapshot_coordinator_;
    std::atomic<bool> snapshot_cancel_requested_{false};

    // Background replication thread.
    std::thread replication_thread_;
    std::atomic<bool> replication_loop_running_{false};
    std::mutex replication_loop_mutex_;
    std::condition_variable replication_loop_cv_;

    // Synchronization:
    // Stop publishes cancellation without waiting for lifecycle_mutex_, which
    // Start holds throughout bootstrap. A generation avoids resetting a
    // concurrent Stop.
    std::atomic<uint64_t> stop_generation_{0};
    std::atomic<uint32_t> stops_in_progress_{0};
    std::mutex restore_cancel_mutex_;
    std::condition_variable restore_cancel_cv_;
    mutable std::mutex lifecycle_mutex_;
    mutable std::mutex state_mutex_;
    mutable std::mutex runtime_state_mutex_;
};

}  // namespace mooncake
