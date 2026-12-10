#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "types.h"

namespace mooncake {

inline constexpr uint64_t kDefaultBatchOpLogSnapshotIntervalSeconds = 600;

class HaKvBackend;
class SnapshotMaintenanceLease;
class SnapshotObjectStore;
class StandbyMetadataStore;
class StandbySegmentRegistry;

struct BatchOpLogSnapshotCoordinatorConfig {
    uint64_t snapshot_interval_seconds{
        kDefaultBatchOpLogSnapshotIntervalSeconds};
    size_t chunk_object_count{1000000};
    std::string snapshot_root;
    std::function<std::chrono::steady_clock::time_point()> clock;
};

struct BatchOpLogSnapshotCoordinatorStatus {
    bool running{false};
    bool attempt_in_flight{false};
    bool promotion_requested{false};
    uint64_t attempts{0};
    ErrorCode last_error{ErrorCode::OK};
    std::optional<DurablePrefix> catch_up_target;
};

// Read-only view of quiescent standby state passed by HotStandbyService at a
// consistent PollOnce() boundary during Phase 2 staging.
struct StandbySnapshotView {
    DurablePrefix applied_prefix;
    const StandbyMetadataStore& metadata_store;
    const StandbySegmentRegistry& segment_registry;
};

// Coordinates the opt-in batch-OpLog snapshot path without depending on
// HotStandbyService. Phase 2 (streaming chunk upload) runs inline on the
// caller's replay thread via MaybeTakeSnapshot(); Phase 3 (verification,
// manifest/descriptor commit, KV CAS publish, GC, pruning) runs asynchronously
// on an internal single-slot worker thread.
class BatchOpLogSnapshotCoordinator final {
   public:
    using LeaseFactory =
        std::function<std::unique_ptr<SnapshotMaintenanceLease>()>;

    BatchOpLogSnapshotCoordinator(HaKvBackend& backend,
                                  SnapshotObjectStore& object_store,
                                  std::string cluster_id,
                                  BatchOpLogSnapshotCoordinatorConfig config,
                                  LeaseFactory lease_factory = {});
    ~BatchOpLogSnapshotCoordinator();

    BatchOpLogSnapshotCoordinator(const BatchOpLogSnapshotCoordinator&) =
        delete;
    BatchOpLogSnapshotCoordinator& operator=(
        const BatchOpLogSnapshotCoordinator&) = delete;

    // Starts the idle single-slot Phase 3 finalize/publish worker.
    void Start();

    // Non-blocking: skips new snapshots and best-effort GC/pruning while
    // allowing an already-staged candidate to finish Commit + Publish.
    void NotifyPromotion();

    // Stops accepting new work, skips unstarted Publish/GC/pruning (unless
    // promotion was requested for an already-staged candidate), and joins the
    // Phase 3 worker.
    void Stop();

    // Called by HotStandbyService::ReplicationLoop at each consistent
    // PollOnce() boundary. Fast path (stopped / promoting / busy / interval /
    // catch-up) is an in-memory check with zero RPCs.
    ErrorCode MaybeTakeSnapshot(const StandbySnapshotView& view,
                                const std::atomic<bool>& cancelled);

    // Deterministic single-threaded entry point for unit tests
    // (Stage -> Commit -> Publish -> Gc -> Prune).
    ErrorCode RunOnce(const StandbySnapshotView& view);

    BatchOpLogSnapshotCoordinatorStatus GetStatus() const;
    bool IsRunning() const;
    bool IsAttemptInFlight() const;

   private:
    using Clock = std::chrono::steady_clock;

    struct PendingPhase3Job {
        std::unique_ptr<SnapshotMaintenanceLease> lease;
        std::optional<StagedBatchOpLogSnapshot> staged;
        std::string cleanup_prefix;
        ErrorCode stage_error{ErrorCode::OK};
        bool count_attempt{true};
        Clock::time_point schedule_started_at{Clock::now()};
    };

    void FinalizeLoop();
    std::optional<PendingPhase3Job> RunPhase2Stage(
        const StandbySnapshotView& view, const std::atomic<bool>* cancelled,
        Clock::time_point schedule_started_at, ErrorCode& immediate_result);
    void RecordCancelSkip() const;
    ErrorCode ExecutePhase3(PendingPhase3Job job);
    std::optional<uint64_t> ReadLatestBatchId(ErrorCode& error) const;
    std::optional<DurablePrefix> ReadDurablePrefix() const;
    void UpdateCatchUpTarget(const DurablePrefix& staged_cursor);
    void FinishAttempt(ErrorCode error, bool count_attempt);
    Clock::time_point Now() const;

    HaKvBackend& backend_;
    SnapshotObjectStore& object_store_;
    std::string cluster_id_;
    BatchOpLogSnapshotCoordinatorConfig config_;
    LeaseFactory lease_factory_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::thread worker_;
    std::atomic<bool> cancel_stage_{false};
    bool running_{false};
    bool stop_requested_{false};
    bool promotion_requested_{false};
    bool attempt_in_flight_{false};
    uint64_t attempts_{0};
    ErrorCode last_error_{ErrorCode::OK};
    std::optional<Clock::time_point> next_eligible_check_;
    std::optional<DurablePrefix> catch_up_target_;
    std::optional<PendingPhase3Job> pending_job_;
};

}  // namespace mooncake
