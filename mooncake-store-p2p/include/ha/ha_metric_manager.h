#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <string>

#include "ylt/metric/counter.hpp"
#include "ylt/metric/gauge.hpp"
#include "ylt/metric/histogram.hpp"

namespace mooncake {

/**
 * @brief Singleton manager for High Availability (HA) related metrics.
 *
 * This class provides metrics for monitoring the health and performance
 * of the OpLog replication system, including:
 * - OpLog sequence tracking
 * - Standby replication lag
 * - Error counters (checksum failures, skipped entries)
 * - Performance histograms (OpLog write/apply latency)
 * - Queue sizes (pending mutations)
 */
class HAMetricManager {
   public:
    // --- Singleton Access ---
    static HAMetricManager& Instance();

    HAMetricManager(const HAMetricManager&) = delete;
    HAMetricManager& operator=(const HAMetricManager&) = delete;
    HAMetricManager(HAMetricManager&&) = delete;
    HAMetricManager& operator=(HAMetricManager&&) = delete;

    // ========== OpLog Sequence Metrics (Gauge) ==========

    /**
     * @brief Set the latest OpLog sequence ID on Primary
     */
    void SetOplogLastSequenceId(int64_t seq_id);
    int64_t GetOplogLastSequenceId();

    /**
     * @brief Set the Standby's applied sequence ID
     */
    void SetOplogAppliedSequenceId(int64_t seq_id);
    int64_t GetOplogAppliedSequenceId();

    /**
     * @brief Set the replication lag (entries behind Primary)
     */
    void SetOplogStandbyLag(int64_t lag);
    int64_t GetOplogStandbyLag();

    /**
     * @brief Set the number of pending (out-of-order) entries in OpLogApplier
     */
    void SetOplogPendingEntries(int64_t count);
    int64_t GetOplogPendingEntries();

    /**
     * @brief Set the asynchronous OpLog queue size
     */
    void SetOplogAsyncQueueSize(int64_t size);
    int64_t GetOplogAsyncQueueSize();
    void SetElectionIsLeader(bool value);
    void SetElectionLastSuccessfulRenewTimestampMs(int64_t timestamp_ms);
    int64_t GetElectionLastSuccessfulRenewTimestampMs();
    void SetOplogAsyncWorkersRunning(bool value);
    void SetStandbyDegraded(bool value);
    void SetPrimaryDegraded(bool value);
    void SetOplogLastSuccessfulPollTimestampMs(int64_t timestamp_ms);
    void SetOplogLastSuccessfulWriteTimestampMs(int64_t timestamp_ms);
    int64_t GetOplogLastSuccessfulWriteTimestampMs();
    void SetP2PSnapshotBootstrapBaselineSequenceId(int64_t seq_id);
    void SetP2PBootstrapCatchupTargetSequenceId(int64_t seq_id);
    void SetOplogTrimmedSequenceId(int64_t seq_id);
    int64_t GetOplogTrimmedSequenceId();
    void SetOplogGcCursorSequenceId(int64_t seq_id);
    int64_t GetOplogGcCursorSequenceId();
    void SetMasterRole(int64_t role);
    int64_t GetMasterRole();
    void SetSnapshotReady(bool value);
    int64_t GetSnapshotReady();
    void SetRegistryHeartbeatOk(bool value);
    int64_t GetRegistryHeartbeatOk();
    void SetStatusUpdatedTimestampMs(int64_t timestamp_ms);
    int64_t GetStatusUpdatedTimestampMs();
    void SetOplogConsecutiveWriteFailures(int64_t count);
    int64_t GetOplogConsecutiveWriteFailures();
    void SetOplogSnapshotReadyStandbyCount(int64_t count);
    int64_t GetOplogSnapshotReadyStandbyCount();

    // ========== Error Counters ==========

    /**
     * @brief Increment counter for skipped OpLog entries
     */
    void IncOplogSkippedEntries(int64_t val = 1);
    int64_t GetOplogSkippedEntriesTotal();

    /**
     * @brief Increment counter for checksum verification failures
     */
    void IncOplogChecksumFailures(int64_t val = 1);
    int64_t GetOplogChecksumFailuresTotal();

    /**
     * @brief Increment counter for gap resolve attempts
     */
    void IncOplogGapResolveAttempts(int64_t val = 1);
    int64_t GetOplogGapResolveAttemptsTotal();

    /**
     * @brief Increment counter for successful gap resolves
     */
    void IncOplogGapResolveSuccess(int64_t val = 1);
    int64_t GetOplogGapResolveSuccessTotal();

    /**
     * @brief Increment counter for OpLog persistence failures
     */
    void IncOplogWriteFailures(int64_t val = 1);
    int64_t GetOplogWriteFailuresTotal();

    /**
     * @brief Increment counter for OpLog persistence retries
     */
    void IncOplogWriteRetries(int64_t val = 1);
    int64_t GetOplogWriteRetriesTotal();
    void IncOplogRedisPipelineBatchFailures(int64_t val = 1);
    int64_t GetOplogRedisPipelineBatchFailuresTotal();
    void IncOplogRedisPipelineBatchRetries(int64_t val = 1);
    int64_t GetOplogRedisPipelineBatchRetriesTotal();

    void IncElectionAttempts(int64_t val = 1);
    void IncElectionFailures(int64_t val = 1);
    void IncElectionLeadershipLost(int64_t val = 1);
    void IncElectionRenewFailures(int64_t val = 1);
    int64_t GetElectionRenewFailuresTotal();
    void IncElectionReconnects(int64_t val = 1);
    void IncElectionWatchFailures(int64_t val = 1);
    void IncElectionPollingFallbacks(int64_t val = 1);

    void IncOplogBestEffortDropped(int64_t val = 1);
    void IncOplogQueueRejected(int64_t val = 1);
    void IncOplogQueueBypassed(int64_t val = 1);
    void IncOplogSyncWaitTimeouts(int64_t val = 1);
    void IncOplogReadFailures(int64_t val = 1);
    void IncOplogReaderReconnectAttempts(int64_t val = 1);
    void IncOplogReaderReconnectFailures(int64_t val = 1);
    void IncOplogReaderReconnects(int64_t val = 1);
    void IncOplogApplyFailures(int64_t val = 1);
    void IncOplogBestEffortApplySkipped(int64_t val = 1);
    // Counts missing-ID observations, including Redis NIL replies. A reread
    // can count the same ID again; this is not a unique-hole count.
    void IncOplogConfirmedHoles(int64_t val = 1);

    void IncForcePromotions(int64_t val = 1);
    void IncPromotionCatchupIncomplete(int64_t val = 1);
    void IncPromotionRestoreFailures(int64_t val = 1);
    void IncPromotionSkippedReplicas(int64_t val = 1);
    void IncPromotionSkippedObjects(int64_t val = 1);
    void IncP2PSnapshotBootstrapSuccess(int64_t val = 1);
    void IncP2PSnapshotBootstrapFailures(int64_t val = 1);
    void IncP2PSnapshotResyncSuccess(int64_t val = 1);
    void IncP2PSnapshotResyncFailures(int64_t val = 1);

    /**
     * @brief Increment counter for watch disconnections
     */
    void IncOplogWatchDisconnections(int64_t val = 1);
    int64_t GetOplogWatchDisconnectionsTotal();

    /**
     * @brief Increment counter for successfully applied OpLog entries
     */
    void IncOplogAppliedEntries(int64_t val = 1);
    int64_t GetOplogAppliedEntriesTotal();
    void IncOplogAppliedNoopEntries(int64_t val = 1);
    int64_t GetOplogAppliedNoopEntriesTotal();

    /**
     * @brief Increment counter for dropped PUT_END operations (late arrival
     * after skip)
     */
    void IncOplogDroppedPutEnd(int64_t val = 1);
    int64_t GetOplogDroppedPutEndTotal();

    /**
     * @brief Increase the total number of OpLog batch commits (Group Commit)
     */
    void IncOplogBatchCommits(int64_t count = 1);
    int64_t GetOplogBatchCommitsTotal();

    /**
     * @brief Increase the number of sync batch commits (triggered by
     * DELETE/Sync ops)
     */
    void IncOplogSyncBatchCommits(int64_t count = 1);
    int64_t GetOplogSyncBatchCommitsTotal();
    void IncOplogTrimAdvanceSuccess(int64_t val = 1);
    int64_t GetOplogTrimAdvanceSuccessTotal();
    void IncOplogGcDeletedEntries(int64_t val = 1);
    int64_t GetOplogGcDeletedEntriesTotal();
    void IncOplogTrimFailures(int64_t val = 1);
    int64_t GetOplogTrimFailuresTotal();

    // ========== Latency Histograms ==========

    /**
     * @brief Record OpLog persistence latency in microseconds
     */
    void ObserveOplogWriteLatencyUs(int64_t latency_us);
    void ObserveOplogRedisPipelineBatchSize(int64_t batch_size);
    void ObserveElectionDurationMs(int64_t duration_ms);

    /**
     * @brief Record OpLog apply latency in microseconds
     */
    void ObserveOplogApplyLatencyUs(int64_t latency_us);

    // ========== State Machine Metrics ==========

    /**
     * @brief Set the current Standby state (as integer for Prometheus)
     * @param state_value Integer representation of StandbyState
     */
    void SetStandbyState(int64_t state_value);
    int64_t GetStandbyState();

    /**
     * @brief Increment state transition counter
     */
    void IncStateTransitions(int64_t val = 1);
    int64_t GetStateTransitionsTotal();

    // ========== Serialization ==========

    /**
     * @brief Serializes all HA metrics into Prometheus text format.
     * @return A string containing the metrics in Prometheus format.
     */
    std::string SerializeMetrics();

    /**
     * @brief Generates a concise, human-readable summary of HA metrics.
     * @return A string containing the formatted summary.
     */
    std::string GetSummaryString();

   private:
    // --- Private Constructor & Destructor ---
    HAMetricManager();
    ~HAMetricManager() = default;

    // --- Metric Members ---

    // OpLog Sequence Gauges
    ylt::metric::gauge_t oplog_last_sequence_id_;
    ylt::metric::gauge_t oplog_applied_sequence_id_;
    ylt::metric::gauge_t oplog_standby_lag_;
    ylt::metric::gauge_t oplog_pending_entries_;
    ylt::metric::gauge_t oplog_async_queue_size_;
    ylt::metric::gauge_t election_is_leader_;
    ylt::metric::gauge_t election_last_successful_renew_timestamp_ms_;
    ylt::metric::gauge_t oplog_async_workers_running_;
    ylt::metric::gauge_t standby_degraded_;
    ylt::metric::gauge_t primary_degraded_;
    ylt::metric::gauge_t oplog_last_successful_poll_timestamp_ms_;
    ylt::metric::gauge_t oplog_last_successful_write_timestamp_ms_;
    ylt::metric::gauge_t p2p_snapshot_bootstrap_baseline_sequence_id_;
    ylt::metric::gauge_t p2p_bootstrap_catchup_target_sequence_id_;
    ylt::metric::gauge_t oplog_trimmed_sequence_id_;
    ylt::metric::gauge_t oplog_gc_cursor_sequence_id_;
    ylt::metric::gauge_t master_role_;
    ylt::metric::gauge_t snapshot_ready_;
    ylt::metric::gauge_t registry_heartbeat_ok_;
    ylt::metric::gauge_t status_updated_timestamp_ms_;
    ylt::metric::gauge_t oplog_consecutive_write_failures_;
    ylt::metric::gauge_t oplog_snapshot_ready_standby_count_;

    // Error Counters
    ylt::metric::counter_t oplog_skipped_entries_total_;
    ylt::metric::counter_t oplog_checksum_failures_total_;
    ylt::metric::counter_t oplog_gap_resolve_attempts_total_;
    ylt::metric::counter_t oplog_gap_resolve_success_total_;
    ylt::metric::counter_t oplog_write_failures_total_;
    ylt::metric::counter_t oplog_write_retries_total_;
    ylt::metric::counter_t oplog_redis_pipeline_batch_failures_total_;
    ylt::metric::counter_t oplog_redis_pipeline_batch_retries_total_;
    ylt::metric::counter_t election_attempts_total_;
    ylt::metric::counter_t election_failures_total_;
    ylt::metric::counter_t election_leadership_lost_total_;
    ylt::metric::counter_t election_renew_failures_total_;
    ylt::metric::counter_t election_reconnects_total_;
    ylt::metric::counter_t election_watch_failures_total_;
    ylt::metric::counter_t election_polling_fallbacks_total_;
    ylt::metric::counter_t oplog_best_effort_dropped_total_;
    ylt::metric::counter_t oplog_queue_rejected_total_;
    ylt::metric::counter_t oplog_queue_bypassed_total_;
    ylt::metric::counter_t oplog_sync_wait_timeouts_total_;
    ylt::metric::counter_t oplog_read_failures_total_;
    ylt::metric::counter_t oplog_reader_reconnect_attempts_total_;
    ylt::metric::counter_t oplog_reader_reconnect_failures_total_;
    ylt::metric::counter_t oplog_reader_reconnects_total_;
    ylt::metric::counter_t oplog_apply_failures_total_;
    ylt::metric::counter_t oplog_best_effort_apply_skipped_total_;
    ylt::metric::counter_t oplog_confirmed_holes_total_;
    ylt::metric::counter_t force_promotions_total_;
    ylt::metric::counter_t promotion_catchup_incomplete_total_;
    ylt::metric::counter_t promotion_restore_failures_total_;
    ylt::metric::counter_t promotion_skipped_replicas_total_;
    ylt::metric::counter_t promotion_skipped_objects_total_;
    ylt::metric::counter_t p2p_snapshot_bootstrap_success_total_;
    ylt::metric::counter_t p2p_snapshot_bootstrap_failures_total_;
    ylt::metric::counter_t p2p_snapshot_resync_success_total_;
    ylt::metric::counter_t p2p_snapshot_resync_failures_total_;
    ylt::metric::counter_t oplog_trim_advance_success_total_;
    ylt::metric::counter_t oplog_gc_deleted_entries_total_;
    ylt::metric::counter_t oplog_trim_failures_total_;
    ylt::metric::counter_t oplog_watch_disconnections_total_;
    ylt::metric::counter_t oplog_applied_entries_total_;
    ylt::metric::counter_t oplog_applied_noop_entries_total_;
    ylt::metric::counter_t oplog_dropped_put_end_total_;
    ylt::metric::counter_t oplog_batch_commits_total_;
    ylt::metric::counter_t oplog_sync_batch_commits_total_;

    // Latency Histograms (buckets in microseconds: 100us, 500us, 1ms, 5ms,
    // 10ms, 50ms, 100ms, 500ms, 1s)
    ylt::metric::histogram_t oplog_write_latency_us_;
    ylt::metric::histogram_t oplog_redis_pipeline_batch_size_;
    ylt::metric::histogram_t election_duration_ms_;
    ylt::metric::histogram_t oplog_apply_latency_us_;

    // State Machine
    ylt::metric::gauge_t standby_state_;
    ylt::metric::counter_t state_transitions_total_;
};

}  // namespace mooncake
