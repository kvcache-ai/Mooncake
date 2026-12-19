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

#include <ylt/util/tl/expected.hpp>

#include "ha/ha_types.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_config.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/promotion_context.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/standby_metadata_store.h"
#include "types.h"

namespace mooncake {

// Forward declarations
class BatchOpLogSnapshotCoordinator;
class HaKvBackend;
class OpLogBatchStandbyReader;
struct OpLogBatchStandbyPollResult;

/**
 * @brief Configuration for HotStandbyService
 */
struct HotStandbyConfig {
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
    ha::StandbyPhase phase{ha::StandbyPhase::kStopped};
    ErrorCode last_error{ErrorCode::OK};
};

/**
 * @brief HotStandbyService manages standby replication, optional batch-OpLog
 * snapshot coordination, and promotion handoff.
 *
 * Lock hierarchy (never reversed):
 *   lifecycle_mutex_ -> state_mutex_ -> wait_mutex_
 * - lifecycle_mutex_ serializes control-plane operations (Start, Stop,
 *   PromoteAndDetach, configuration setters) and is NEVER acquired by
 *   ReplicationLoop or RebootstrapBatchOpLog.
 * - state_mutex_ is a leaf lock protecting short pointer/field swaps,
 *   read-only observers, and runtime_state_cell_ publication; it is NEVER held
 *   across RPC/I/O or thread joins.
 * - wait_mutex_ guards interruptible backoff waits (bootstrap cancellation and
 *   replication poll intervals).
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
     * @brief Unified promotion path: performs final OpLog catch-up, detaches
     * StandbyMetadataStore (objects + segments + weight/object-storage state),
     * transitions to stopped, and drains any attached snapshot coordinator.
     */
    tl::expected<ha::PromotionContext, ErrorCode> PromoteAndDetach();

    // Reinstall a detached promotion handoff (whose StandbyMetadataStore
    // already holds both objects and segments). The following Start() resumes
    // from this cursor instead of reloading an older snapshot.
    ErrorCode PreservePromotionBaseline(
        std::unique_ptr<StandbyMetadataStore> metadata_store,
        DurablePrefix applied_cursor, ViewVersionId producer_view_version);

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
    // Precondition: must only be called when standby is stopped or failed
    // (ignored with an error log if running).
    void SetBatchOpLogSnapshotProvider(
        std::unique_ptr<BatchOpLogSnapshotProvider> provider);

    // Injects a HaKvBackend used for Start()/replication and promotion
    // catch-up instead of opening one via CreateHaKvBackend().
    // Precondition: must only be called when standby is stopped or failed
    // (ignored with an error log if running).
    void SetBatchKvBackend(std::shared_ptr<HaKvBackend> backend);

    // Selects the durable OpLog backend opened by Start(). Defaults to etcd.
    // Precondition: must only be called when standby is stopped or failed
    // (ignored with an error log if running).
    void SetOpLogBackendType(ha::HABackendType type);

    // Records a start-time failure detected by StandbyController before
    // Start() runs (e.g. failing to open the shared KV backend in snapshot
    // mode) so RuntimeStateCell() reports kRecovering and PromoteAndDetach()
    // returns the actual backend error.
    void RecordExternalStartFailure(ErrorCode err);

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
    void RecordPhaseTransition(ha::StandbyPhase prev, ha::StandbyPhase next);
    ha::StandbyPhase TransitionPhase(ha::StandbyPhase next);
    void PublishRuntimeState(bool publish_phase_metric = false) const;
    void ClearBatchCursor();

    bool IsRunning() const;

    ErrorCode PrepareBootstrapBaselineLocked(
        uint64_t& baseline_seq_id, const std::function<bool()>& cancelled);
    ErrorCode LoadBatchOpLogSnapshotBaselineLocked(
        BatchOpLogSnapshotProvider& provider, uint64_t& baseline_seq_id,
        const std::function<bool()>& cancelled);
    bool WaitForRestoreCancellation(std::chrono::milliseconds delay,
                                    const std::function<bool()>& cancelled);
    void WaitForNextPoll(std::chrono::milliseconds delay);
    ErrorCode StartOplogFollowingLocked();
    void ActivateSnapshotOnlyStandbyLocked(uint64_t baseline_seq_id);
    uint64_t GetLocalLastAppliedSequenceIdLocked() const;
    ErrorCode FinalCatchUpLocked(const std::function<bool()>& stop_requested);
    tl::expected<ha::PromotionContext, ErrorCode> FailPromotionLocked(
        ErrorCode err, bool preserve_cursor = true);
    void StopReplicationLoop();
    void MaybeTakeBatchOpLogSnapshot(const OpLogBatchStandbyPollResult& result);

    void ReplicationLoop();
    ErrorCode RebootstrapBatchOpLog(uint64_t floor);

    HotStandbyConfig config_;

    // State protected by state_mutex_ (leaf lock; never held across I/O/join).
    std::unique_ptr<StandbyMetadataStore> metadata_store_;
    std::shared_ptr<BatchOpLogSnapshotProvider> batch_oplog_snapshot_provider_;
    std::unique_ptr<OpLogApplier> oplog_applier_;
    std::shared_ptr<HaKvBackend> kv_backend_;
    bool kv_backend_injected_{false};
    std::unique_ptr<OpLogBatchStandbyReader> batch_standby_reader_;
    std::optional<DurablePrefix> batch_snapshot_baseline_;
    ViewVersionId batch_snapshot_producer_view_version_{0};
    bool preserve_promotion_baseline_{false};

    // Configuration for OpLog sync (protected by lifecycle_mutex_).
    std::string oplog_endpoints_;
    std::string cluster_id_;
    ha::HABackendType oplog_backend_type_{ha::HABackendType::ETCD};

    // Single source of truth for standby lifecycle & runtime state.
    std::atomic<ha::StandbyPhase> phase_{ha::StandbyPhase::kStopped};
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

    // Synchronization:
    // Stop publishes cancellation without waiting for lifecycle_mutex_, which
    // Start holds throughout bootstrap. A generation avoids resetting a
    // concurrent Stop.
    std::atomic<uint64_t> stop_generation_{0};
    std::atomic<uint32_t> stops_in_progress_{0};
    mutable std::mutex lifecycle_mutex_;
    mutable std::mutex state_mutex_;
    std::mutex wait_mutex_;
    std::condition_variable wait_cv_;
};

}  // namespace mooncake
