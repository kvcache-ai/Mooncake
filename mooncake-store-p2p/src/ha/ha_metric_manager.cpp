#include "ha/ha_metric_manager.h"

#include "ha/ha_status.h"

#include <glog/logging.h>

#include <initializer_list>
#include <iomanip>
#include <sstream>

namespace mooncake {

namespace {

std::string EscapeLabelValue(const std::string& value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (char c : value) {
        if (c == '\\' || c == '"') {
            escaped += '\\';
            escaped += c;
        } else if (c == '\n') {
            escaped += "\\n";
        } else {
            escaped += c;
        }
    }
    return escaped;
}

}  // namespace

// --- Singleton Instance ---
HAMetricManager& HAMetricManager::Instance() {
    static HAMetricManager static_instance;
    return static_instance;
}

// --- Constructor ---
HAMetricManager::HAMetricManager()
    // OpLog Sequence Gauges
    : oplog_last_sequence_id_("ha_oplog_last_sequence_id",
                              "Latest OpLog sequence ID written by Primary"),
      oplog_applied_sequence_id_(
          "ha_oplog_applied_sequence_id",
          "Local OpLog metadata apply watermark (same as /ha/status)"),
      oplog_standby_lag_("ha_oplog_standby_lag",
                         "Number of OpLog entries Standby is behind Primary"),
      oplog_pending_entries_(
          "ha_oplog_pending_entries",
          "Number of out-of-order entries waiting in OpLogApplier"),
      oplog_async_queue_size_(
          "ha_oplog_async_queue_size",
          "Number of OpLog writes pending asynchronous persistence"),
      election_is_leader_("ha_election_is_leader",
                          "Whether this node currently owns leadership"),
      election_last_successful_renew_timestamp_ms_(
          "ha_election_last_successful_renew_timestamp_ms",
          "Unix timestamp of the latest successful Redis leadership renewal"),
      oplog_async_workers_running_(
          "ha_oplog_async_workers_running",
          "Whether Primary OpLog asynchronous workers are running"),
      standby_degraded_("ha_standby_degraded",
                        "Whether Standby has a critical apply failure"),
      primary_degraded_("ha_primary_degraded",
                        "Whether promoted Primary restored partial metadata"),
      oplog_last_successful_poll_timestamp_ms_(
          "ha_oplog_last_successful_poll_timestamp_ms",
          "Unix timestamp of the latest successful Standby OpLog poll"),
      oplog_last_successful_write_timestamp_ms_(
          "ha_oplog_last_successful_write_timestamp_ms",
          "Unix timestamp of the latest successful Primary OpLog write"),
      p2p_snapshot_bootstrap_baseline_sequence_id_(
          "ha_p2p_snapshot_bootstrap_baseline_sequence_id",
          "Latest baseline sequence ID restored by P2P snapshot bootstrap"),
      p2p_bootstrap_catchup_target_sequence_id_(
          "ha_p2p_bootstrap_catchup_target_sequence_id",
          "Latest OpLog target sequence ID used after P2P snapshot bootstrap"),
      oplog_trimmed_sequence_id_("ha_oplog_trimmed_sequence_id",
                                 "Current OpLog logical trim horizon"),
      oplog_gc_cursor_sequence_id_(
          "ha_oplog_gc_cursor_sequence_id",
          "Current OpLog physical garbage collection cursor"),
      master_role_("ha_master_role",
                   "Current HA master role (0=unknown, 1=disabled, 2=starting, "
                   "3=standby, 4=promoting, 5=primary, 6=failed)"),
      snapshot_ready_("ha_snapshot_ready",
                      "Whether this master can serve HA snapshot requests"),
      registry_heartbeat_ok_(
          "ha_registry_heartbeat_ok",
          "Whether the latest Redis Master registry heartbeat succeeded"),
      status_updated_timestamp_ms_(
          "ha_status_updated_timestamp_ms",
          "Unix timestamp of the latest HA status update"),
      oplog_consecutive_write_failures_(
          "ha_oplog_consecutive_write_failures",
          "Current number of consecutive Primary OpLog write failures"),
      oplog_snapshot_ready_standby_count_(
          "ha_oplog_snapshot_ready_standby_count",
          "Number of alive standby instances eligible for snapshot trim"),

      // Error Counters
      oplog_skipped_entries_total_(
          "ha_oplog_skipped_entries_total",
          "Total number of OpLog entries skipped due to timeout"),
      oplog_checksum_failures_total_(
          "ha_oplog_checksum_failures_total",
          "Total number of OpLog entries with checksum verification failures"),
      oplog_gap_resolve_attempts_total_(
          "ha_oplog_gap_resolve_attempts_total",
          "Total number of attempts to resolve missing OpLog entries"),
      oplog_gap_resolve_success_total_(
          "ha_oplog_gap_resolve_success_total",
          "Total number of successfully resolved missing OpLog entries"),
      oplog_write_failures_total_(
          "ha_oplog_write_failures_total",
          "Total number of failed OpLog persistence operations"),
      oplog_write_retries_total_("ha_oplog_write_retries_total",
                                 "Total number of OpLog write retry attempts"),
      oplog_redis_pipeline_batch_failures_total_(
          "ha_oplog_redis_pipeline_batch_failures_total",
          "Redis OpLog SET pipeline attempts with at least one failed entry"),
      oplog_redis_pipeline_batch_retries_total_(
          "ha_oplog_redis_pipeline_batch_retries_total",
          "Redis OpLog SET pipeline attempts with entries requeued for retry"),
      election_attempts_total_("ha_election_attempts_total",
                               "Total number of election attempts"),
      election_failures_total_("ha_election_failures_total",
                               "Total number of election operation failures"),
      election_leadership_lost_total_(
          "ha_election_leadership_lost_total",
          "Total number of times this node lost leadership"),
      election_renew_failures_total_(
          "ha_election_renew_failures_total",
          "Total number of failed Redis leadership renewal attempts"),
      election_reconnects_total_("ha_election_reconnects_total",
                                 "Total successful election Redis reconnects"),
      election_watch_failures_total_("ha_election_watch_failures_total",
                                     "Total number of election watch failures"),
      election_polling_fallbacks_total_(
          "ha_election_polling_fallbacks_total",
          "Total number of election watch polling fallbacks"),
      oplog_best_effort_dropped_total_(
          "ha_oplog_best_effort_dropped_total",
          "Total number of best-effort OpLog writes dropped"),
      oplog_queue_rejected_total_(
          "ha_oplog_queue_rejected_total",
          "Total number of OpLog writes rejected on queue overflow"),
      oplog_queue_bypassed_total_(
          "ha_oplog_queue_bypassed_total",
          "Total number of OpLog writes bypassed on queue overflow"),
      oplog_sync_wait_timeouts_total_(
          "ha_oplog_sync_wait_timeouts_total",
          "Total number of synchronous OpLog wait timeouts"),
      oplog_read_failures_total_("ha_oplog_read_failures_total",
                                 "Total number of Standby OpLog read failures"),
      oplog_reader_reconnect_attempts_total_(
          "ha_oplog_reader_reconnect_attempts_total",
          "Total Standby OpLog reader reconnect attempts"),
      oplog_reader_reconnect_failures_total_(
          "ha_oplog_reader_reconnect_failures_total",
          "Total failed Standby OpLog reader reconnect attempts"),
      oplog_reader_reconnects_total_(
          "ha_oplog_reader_reconnects_total",
          "Total successful Standby OpLog reader reconnects"),
      oplog_apply_failures_total_(
          "ha_oplog_apply_failures_total",
          "Total number of critical Standby OpLog apply failures"),
      oplog_best_effort_apply_skipped_total_(
          "ha_oplog_best_effort_apply_skipped_total",
          "Total number of failed best-effort entries skipped by Standby"),
      oplog_confirmed_holes_total_(
          "ha_oplog_confirmed_holes_total",
          "Total missing OpLog ID observations in scanned ranges; rereads "
          "may count the same ID again"),
      force_promotions_total_("ha_force_promotions_total",
                              "Total number of forced P2P promotions"),
      promotion_catchup_incomplete_total_(
          "ha_promotion_catchup_incomplete_total",
          "Total promotions whose final OpLog catch-up was incomplete"),
      promotion_restore_failures_total_(
          "ha_promotion_restore_failures_total",
          "Total number of P2P promotion restore failures"),
      promotion_skipped_replicas_total_(
          "ha_promotion_skipped_replicas_total",
          "Total replicas skipped during P2P promotion restore"),
      promotion_skipped_objects_total_(
          "ha_promotion_skipped_objects_total",
          "Total objects left without replicas during promotion restore"),
      p2p_snapshot_bootstrap_success_total_(
          "ha_p2p_snapshot_bootstrap_success_total",
          "Total successful P2P snapshot bootstrap attempts"),
      p2p_snapshot_bootstrap_failures_total_(
          "ha_p2p_snapshot_bootstrap_failures_total",
          "Total failed P2P snapshot bootstrap attempts"),
      p2p_snapshot_resync_success_total_(
          "ha_p2p_snapshot_resync_success_total",
          "Total successful P2P snapshot resync attempts"),
      p2p_snapshot_resync_failures_total_(
          "ha_p2p_snapshot_resync_failures_total",
          "Total failed P2P snapshot resync attempts"),
      oplog_trim_advance_success_total_(
          "ha_oplog_trim_advance_success_total",
          "Total successful OpLog logical trim advances"),
      oplog_gc_deleted_entries_total_(
          "ha_oplog_gc_deleted_entries_total",
          "Total OpLog entries deleted by physical garbage collection"),
      oplog_trim_failures_total_(
          "ha_oplog_trim_failures_total",
          "Total failed OpLog auto trim worker iterations"),
      oplog_watch_disconnections_total_(
          "ha_oplog_watch_disconnections_total",
          "Total number of OpLog watch disconnections"),
      oplog_applied_entries_total_(
          "ha_oplog_applied_entries_total",
          "Total number of OpLog entries successfully applied"),
      oplog_applied_noop_entries_total_(
          "ha_oplog_applied_noop_entries_total",
          "Total number of NOOP OpLog entries processed by the applier"),
      oplog_dropped_put_end_total_("ha_oplog_dropped_put_end_total",
                                   "Total number of dropped PUT_END operations "
                                   "due to late arrival after "
                                   "skip"),
      oplog_batch_commits_total_(
          "ha_oplog_batch_commits_total",
          "Total number of Group Commit batches persisted"),
      oplog_sync_batch_commits_total_(
          "ha_oplog_sync_batch_commits_total",
          "Total number of sync batches (triggered by DELETE/Sync ops)"),

      // Latency Histograms (buckets in microseconds)
      // 100us, 500us, 1ms, 5ms, 10ms, 50ms, 100ms, 500ms, 1s, 5s
      oplog_write_latency_us_(
          "ha_oplog_write_latency_us",
          "Latency of OpLog persistence operations in microseconds",
          {100, 500, 1000, 5000, 10000, 50000, 100000, 500000, 1000000,
           5000000}),
      oplog_redis_pipeline_batch_size_(
          "ha_oplog_redis_pipeline_batch_size",
          "Number of entries selected for each Redis OpLog SET pipeline "
          "attempt",
          {1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024}),
      election_duration_ms_(
          "ha_election_duration_ms",
          "Time spent waiting to acquire leadership in milliseconds",
          {10, 100, 500, 1000, 5000, 10000, 30000, 60000}),
      oplog_apply_latency_us_(
          "ha_oplog_apply_latency_us",
          "Latency of OpLog entry application in microseconds",
          {10, 50, 100, 500, 1000, 5000, 10000, 50000, 100000}),

      // State Machine
      standby_state_(
          "ha_standby_state",
          "Current state of the Standby service (0=STOPPED, 1=CONNECTING, "
          "2=SYNCING, 3=WATCHING, 4=RECOVERING, 5=RECONNECTING, "
          "6=PROMOTING, 7=PROMOTED, 8=FAILED)"),
      state_transitions_total_(
          "ha_state_transitions_total",
          "Total number of Standby state machine transitions") {
    // Initialize gauges to 0 for proper Prometheus output
    oplog_last_sequence_id_.update(0);
    oplog_applied_sequence_id_.update(0);
    oplog_standby_lag_.update(0);
    oplog_pending_entries_.update(0);
    oplog_async_queue_size_.update(0);
    election_is_leader_.update(0);
    election_last_successful_renew_timestamp_ms_.update(0);
    oplog_async_workers_running_.update(0);
    standby_degraded_.update(0);
    primary_degraded_.update(0);
    oplog_last_successful_poll_timestamp_ms_.update(0);
    oplog_last_successful_write_timestamp_ms_.update(0);
    p2p_snapshot_bootstrap_baseline_sequence_id_.update(0);
    p2p_bootstrap_catchup_target_sequence_id_.update(0);
    oplog_trimmed_sequence_id_.update(0);
    oplog_gc_cursor_sequence_id_.update(0);
    master_role_.update(0);
    snapshot_ready_.update(0);
    registry_heartbeat_ok_.update(0);
    status_updated_timestamp_ms_.update(0);
    oplog_consecutive_write_failures_.update(0);
    oplog_snapshot_ready_standby_count_.update(0);
    standby_state_.update(0);
}

// ========== OpLog Sequence Metrics (Gauge) ==========

void HAMetricManager::SetOplogLastSequenceId(int64_t seq_id) {
    oplog_last_sequence_id_.update(seq_id);
}

int64_t HAMetricManager::GetOplogLastSequenceId() {
    return static_cast<int64_t>(oplog_last_sequence_id_.value());
}

void HAMetricManager::SetOplogAppliedSequenceId(int64_t seq_id) {
    oplog_applied_sequence_id_.update(seq_id);
}

int64_t HAMetricManager::GetOplogAppliedSequenceId() {
    return static_cast<int64_t>(oplog_applied_sequence_id_.value());
}

void HAMetricManager::SetOplogStandbyLag(int64_t lag) {
    oplog_standby_lag_.update(lag);
}

int64_t HAMetricManager::GetOplogStandbyLag() {
    return static_cast<int64_t>(oplog_standby_lag_.value());
}

void HAMetricManager::SetOplogPendingEntries(int64_t count) {
    oplog_pending_entries_.update(count);
}

int64_t HAMetricManager::GetOplogPendingEntries() {
    return static_cast<int64_t>(oplog_pending_entries_.value());
}

void HAMetricManager::SetOplogAsyncQueueSize(int64_t size) {
    oplog_async_queue_size_.update(size);
}

int64_t HAMetricManager::GetOplogAsyncQueueSize() {
    return static_cast<int64_t>(oplog_async_queue_size_.value());
}

void HAMetricManager::SetElectionIsLeader(bool value) {
    election_is_leader_.update(value ? 1 : 0);
}

void HAMetricManager::SetElectionLastSuccessfulRenewTimestampMs(
    int64_t timestamp_ms) {
    election_last_successful_renew_timestamp_ms_.update(timestamp_ms);
}

int64_t HAMetricManager::GetElectionLastSuccessfulRenewTimestampMs() {
    return static_cast<int64_t>(
        election_last_successful_renew_timestamp_ms_.value());
}

void HAMetricManager::SetOplogAsyncWorkersRunning(bool value) {
    oplog_async_workers_running_.update(value ? 1 : 0);
}

void HAMetricManager::SetStandbyDegraded(bool value) {
    standby_degraded_.update(value ? 1 : 0);
}

void HAMetricManager::SetPrimaryDegraded(bool value) {
    primary_degraded_.update(value ? 1 : 0);
}

void HAMetricManager::SetOplogLastSuccessfulPollTimestampMs(
    int64_t timestamp_ms) {
    oplog_last_successful_poll_timestamp_ms_.update(timestamp_ms);
}

void HAMetricManager::SetOplogLastSuccessfulWriteTimestampMs(
    int64_t timestamp_ms) {
    oplog_last_successful_write_timestamp_ms_.update(timestamp_ms);
}

int64_t HAMetricManager::GetOplogLastSuccessfulWriteTimestampMs() {
    return static_cast<int64_t>(
        oplog_last_successful_write_timestamp_ms_.value());
}

void HAMetricManager::SetP2PSnapshotBootstrapBaselineSequenceId(
    int64_t seq_id) {
    p2p_snapshot_bootstrap_baseline_sequence_id_.update(seq_id);
}

void HAMetricManager::SetP2PBootstrapCatchupTargetSequenceId(int64_t seq_id) {
    p2p_bootstrap_catchup_target_sequence_id_.update(seq_id);
}

void HAMetricManager::SetOplogTrimmedSequenceId(int64_t seq_id) {
    oplog_trimmed_sequence_id_.update(seq_id);
}

int64_t HAMetricManager::GetOplogTrimmedSequenceId() {
    return static_cast<int64_t>(oplog_trimmed_sequence_id_.value());
}

void HAMetricManager::SetOplogGcCursorSequenceId(int64_t seq_id) {
    oplog_gc_cursor_sequence_id_.update(seq_id);
}

int64_t HAMetricManager::GetOplogGcCursorSequenceId() {
    return static_cast<int64_t>(oplog_gc_cursor_sequence_id_.value());
}

void HAMetricManager::SetMasterRole(int64_t role) { master_role_.update(role); }

int64_t HAMetricManager::GetMasterRole() {
    return static_cast<int64_t>(master_role_.value());
}

void HAMetricManager::SetSnapshotReady(bool value) {
    snapshot_ready_.update(value ? 1 : 0);
}

int64_t HAMetricManager::GetSnapshotReady() {
    return static_cast<int64_t>(snapshot_ready_.value());
}

void HAMetricManager::SetRegistryHeartbeatOk(bool value) {
    registry_heartbeat_ok_.update(value ? 1 : 0);
}

int64_t HAMetricManager::GetRegistryHeartbeatOk() {
    return static_cast<int64_t>(registry_heartbeat_ok_.value());
}

void HAMetricManager::SetStatusUpdatedTimestampMs(int64_t timestamp_ms) {
    status_updated_timestamp_ms_.update(timestamp_ms);
}

int64_t HAMetricManager::GetStatusUpdatedTimestampMs() {
    return static_cast<int64_t>(status_updated_timestamp_ms_.value());
}

void HAMetricManager::SetOplogConsecutiveWriteFailures(int64_t count) {
    oplog_consecutive_write_failures_.update(count);
}

int64_t HAMetricManager::GetOplogConsecutiveWriteFailures() {
    return static_cast<int64_t>(oplog_consecutive_write_failures_.value());
}

void HAMetricManager::SetOplogSnapshotReadyStandbyCount(int64_t count) {
    oplog_snapshot_ready_standby_count_.update(count);
}

int64_t HAMetricManager::GetOplogSnapshotReadyStandbyCount() {
    return static_cast<int64_t>(oplog_snapshot_ready_standby_count_.value());
}

// ========== Error Counters ==========

void HAMetricManager::IncOplogSkippedEntries(int64_t val) {
    oplog_skipped_entries_total_.inc(val);
}

int64_t HAMetricManager::GetOplogSkippedEntriesTotal() {
    return static_cast<int64_t>(oplog_skipped_entries_total_.value());
}

void HAMetricManager::IncOplogChecksumFailures(int64_t val) {
    oplog_checksum_failures_total_.inc(val);
}

int64_t HAMetricManager::GetOplogChecksumFailuresTotal() {
    return static_cast<int64_t>(oplog_checksum_failures_total_.value());
}

void HAMetricManager::IncOplogGapResolveAttempts(int64_t val) {
    oplog_gap_resolve_attempts_total_.inc(val);
}

int64_t HAMetricManager::GetOplogGapResolveAttemptsTotal() {
    return static_cast<int64_t>(oplog_gap_resolve_attempts_total_.value());
}

void HAMetricManager::IncOplogGapResolveSuccess(int64_t val) {
    oplog_gap_resolve_success_total_.inc(val);
}

int64_t HAMetricManager::GetOplogGapResolveSuccessTotal() {
    return static_cast<int64_t>(oplog_gap_resolve_success_total_.value());
}

void HAMetricManager::IncOplogWriteFailures(int64_t val) {
    oplog_write_failures_total_.inc(val);
}

int64_t HAMetricManager::GetOplogWriteFailuresTotal() {
    return static_cast<int64_t>(oplog_write_failures_total_.value());
}

void HAMetricManager::IncOplogWriteRetries(int64_t val) {
    oplog_write_retries_total_.inc(val);
}

int64_t HAMetricManager::GetOplogWriteRetriesTotal() {
    return static_cast<int64_t>(oplog_write_retries_total_.value());
}

void HAMetricManager::IncOplogRedisPipelineBatchFailures(int64_t val) {
    oplog_redis_pipeline_batch_failures_total_.inc(val);
}

int64_t HAMetricManager::GetOplogRedisPipelineBatchFailuresTotal() {
    return static_cast<int64_t>(
        oplog_redis_pipeline_batch_failures_total_.value());
}

void HAMetricManager::IncOplogRedisPipelineBatchRetries(int64_t val) {
    oplog_redis_pipeline_batch_retries_total_.inc(val);
}

int64_t HAMetricManager::GetOplogRedisPipelineBatchRetriesTotal() {
    return static_cast<int64_t>(
        oplog_redis_pipeline_batch_retries_total_.value());
}

void HAMetricManager::IncElectionAttempts(int64_t val) {
    election_attempts_total_.inc(val);
}
void HAMetricManager::IncElectionFailures(int64_t val) {
    election_failures_total_.inc(val);
}
void HAMetricManager::IncElectionLeadershipLost(int64_t val) {
    election_leadership_lost_total_.inc(val);
}
void HAMetricManager::IncElectionRenewFailures(int64_t val) {
    election_renew_failures_total_.inc(val);
}
int64_t HAMetricManager::GetElectionRenewFailuresTotal() {
    return static_cast<int64_t>(election_renew_failures_total_.value());
}
void HAMetricManager::IncElectionReconnects(int64_t val) {
    election_reconnects_total_.inc(val);
}
void HAMetricManager::IncElectionWatchFailures(int64_t val) {
    election_watch_failures_total_.inc(val);
}
void HAMetricManager::IncElectionPollingFallbacks(int64_t val) {
    election_polling_fallbacks_total_.inc(val);
}
void HAMetricManager::IncOplogBestEffortDropped(int64_t val) {
    oplog_best_effort_dropped_total_.inc(val);
}
void HAMetricManager::IncOplogQueueRejected(int64_t val) {
    oplog_queue_rejected_total_.inc(val);
}
void HAMetricManager::IncOplogQueueBypassed(int64_t val) {
    oplog_queue_bypassed_total_.inc(val);
}
void HAMetricManager::IncOplogSyncWaitTimeouts(int64_t val) {
    oplog_sync_wait_timeouts_total_.inc(val);
}
void HAMetricManager::IncOplogReadFailures(int64_t val) {
    oplog_read_failures_total_.inc(val);
}
void HAMetricManager::IncOplogReaderReconnectAttempts(int64_t val) {
    oplog_reader_reconnect_attempts_total_.inc(val);
}
void HAMetricManager::IncOplogReaderReconnectFailures(int64_t val) {
    oplog_reader_reconnect_failures_total_.inc(val);
}
void HAMetricManager::IncOplogReaderReconnects(int64_t val) {
    oplog_reader_reconnects_total_.inc(val);
}
void HAMetricManager::IncOplogApplyFailures(int64_t val) {
    oplog_apply_failures_total_.inc(val);
}
void HAMetricManager::IncOplogBestEffortApplySkipped(int64_t val) {
    oplog_best_effort_apply_skipped_total_.inc(val);
}
void HAMetricManager::IncOplogConfirmedHoles(int64_t val) {
    oplog_confirmed_holes_total_.inc(val);
}
void HAMetricManager::IncForcePromotions(int64_t val) {
    force_promotions_total_.inc(val);
}
void HAMetricManager::IncPromotionCatchupIncomplete(int64_t val) {
    promotion_catchup_incomplete_total_.inc(val);
}
void HAMetricManager::IncPromotionRestoreFailures(int64_t val) {
    promotion_restore_failures_total_.inc(val);
}
void HAMetricManager::IncPromotionSkippedReplicas(int64_t val) {
    promotion_skipped_replicas_total_.inc(val);
}
void HAMetricManager::IncPromotionSkippedObjects(int64_t val) {
    promotion_skipped_objects_total_.inc(val);
}

void HAMetricManager::IncP2PSnapshotBootstrapSuccess(int64_t val) {
    p2p_snapshot_bootstrap_success_total_.inc(val);
}

void HAMetricManager::IncP2PSnapshotBootstrapFailures(int64_t val) {
    p2p_snapshot_bootstrap_failures_total_.inc(val);
}

void HAMetricManager::IncP2PSnapshotResyncSuccess(int64_t val) {
    p2p_snapshot_resync_success_total_.inc(val);
}

void HAMetricManager::IncP2PSnapshotResyncFailures(int64_t val) {
    p2p_snapshot_resync_failures_total_.inc(val);
}

void HAMetricManager::IncOplogTrimAdvanceSuccess(int64_t val) {
    oplog_trim_advance_success_total_.inc(val);
}

int64_t HAMetricManager::GetOplogTrimAdvanceSuccessTotal() {
    return static_cast<int64_t>(oplog_trim_advance_success_total_.value());
}

void HAMetricManager::IncOplogGcDeletedEntries(int64_t val) {
    oplog_gc_deleted_entries_total_.inc(val);
}

int64_t HAMetricManager::GetOplogGcDeletedEntriesTotal() {
    return static_cast<int64_t>(oplog_gc_deleted_entries_total_.value());
}

void HAMetricManager::IncOplogTrimFailures(int64_t val) {
    oplog_trim_failures_total_.inc(val);
}

int64_t HAMetricManager::GetOplogTrimFailuresTotal() {
    return static_cast<int64_t>(oplog_trim_failures_total_.value());
}

void HAMetricManager::IncOplogWatchDisconnections(int64_t val) {
    oplog_watch_disconnections_total_.inc(val);
}

int64_t HAMetricManager::GetOplogWatchDisconnectionsTotal() {
    return static_cast<int64_t>(oplog_watch_disconnections_total_.value());
}

void HAMetricManager::IncOplogAppliedEntries(int64_t val) {
    oplog_applied_entries_total_.inc(val);
}

int64_t HAMetricManager::GetOplogAppliedEntriesTotal() {
    return static_cast<int64_t>(oplog_applied_entries_total_.value());
}

void HAMetricManager::IncOplogAppliedNoopEntries(int64_t val) {
    oplog_applied_noop_entries_total_.inc(val);
}

int64_t HAMetricManager::GetOplogAppliedNoopEntriesTotal() {
    return static_cast<int64_t>(oplog_applied_noop_entries_total_.value());
}

void HAMetricManager::IncOplogDroppedPutEnd(int64_t val) {
    oplog_dropped_put_end_total_.inc(val);
}

int64_t HAMetricManager::GetOplogDroppedPutEndTotal() {
    return static_cast<int64_t>(oplog_dropped_put_end_total_.value());
}

void HAMetricManager::IncOplogBatchCommits(int64_t val) {
    oplog_batch_commits_total_.inc(val);
}

void HAMetricManager::IncOplogSyncBatchCommits(int64_t val) {
    oplog_sync_batch_commits_total_.inc(val);
}

int64_t HAMetricManager::GetOplogBatchCommitsTotal() {
    return static_cast<int64_t>(oplog_batch_commits_total_.value());
}

int64_t HAMetricManager::GetOplogSyncBatchCommitsTotal() {
    return static_cast<int64_t>(oplog_sync_batch_commits_total_.value());
}

// ========== Latency Histograms ==========

void HAMetricManager::ObserveOplogWriteLatencyUs(int64_t latency_us) {
    oplog_write_latency_us_.observe(latency_us);
}

void HAMetricManager::ObserveOplogRedisPipelineBatchSize(int64_t batch_size) {
    oplog_redis_pipeline_batch_size_.observe(batch_size);
}

void HAMetricManager::ObserveElectionDurationMs(int64_t duration_ms) {
    election_duration_ms_.observe(duration_ms);
}

void HAMetricManager::ObserveOplogApplyLatencyUs(int64_t latency_us) {
    oplog_apply_latency_us_.observe(latency_us);
}

// ========== State Machine Metrics ==========

void HAMetricManager::SetStandbyState(int64_t state_value) {
    standby_state_.update(state_value);
}

int64_t HAMetricManager::GetStandbyState() {
    return static_cast<int64_t>(standby_state_.value());
}

void HAMetricManager::IncStateTransitions(int64_t val) {
    state_transitions_total_.inc(val);
}

int64_t HAMetricManager::GetStateTransitionsTotal() {
    return static_cast<int64_t>(state_transitions_total_.value());
}

// ========== Serialization ==========

std::string HAMetricManager::SerializeMetrics() {
    std::stringstream ss;

    // Helper lambda to serialize a metric
    auto serialize_metric = [&ss](auto& metric) {
        std::string metric_str;
        metric.serialize(metric_str);
        ss << metric_str;
    };

    // Gauges
    serialize_metric(oplog_last_sequence_id_);
    serialize_metric(oplog_applied_sequence_id_);
    serialize_metric(oplog_standby_lag_);
    serialize_metric(oplog_pending_entries_);
    serialize_metric(oplog_async_queue_size_);
    serialize_metric(election_is_leader_);
    serialize_metric(election_last_successful_renew_timestamp_ms_);
    serialize_metric(oplog_async_workers_running_);
    serialize_metric(standby_degraded_);
    serialize_metric(primary_degraded_);
    serialize_metric(oplog_last_successful_poll_timestamp_ms_);
    serialize_metric(oplog_last_successful_write_timestamp_ms_);
    serialize_metric(p2p_snapshot_bootstrap_baseline_sequence_id_);
    serialize_metric(p2p_bootstrap_catchup_target_sequence_id_);
    serialize_metric(oplog_trimmed_sequence_id_);
    serialize_metric(oplog_gc_cursor_sequence_id_);
    serialize_metric(master_role_);
    serialize_metric(snapshot_ready_);
    serialize_metric(registry_heartbeat_ok_);
    serialize_metric(status_updated_timestamp_ms_);
    serialize_metric(oplog_consecutive_write_failures_);
    serialize_metric(oplog_snapshot_ready_standby_count_);
    serialize_metric(standby_state_);

    // Counters
    serialize_metric(oplog_skipped_entries_total_);
    serialize_metric(oplog_checksum_failures_total_);
    serialize_metric(oplog_gap_resolve_attempts_total_);
    serialize_metric(oplog_gap_resolve_success_total_);
    serialize_metric(oplog_write_failures_total_);
    serialize_metric(oplog_write_retries_total_);
    serialize_metric(oplog_redis_pipeline_batch_failures_total_);
    serialize_metric(oplog_redis_pipeline_batch_retries_total_);
    serialize_metric(election_attempts_total_);
    serialize_metric(election_failures_total_);
    serialize_metric(election_leadership_lost_total_);
    serialize_metric(election_renew_failures_total_);
    serialize_metric(election_reconnects_total_);
    serialize_metric(election_watch_failures_total_);
    serialize_metric(election_polling_fallbacks_total_);
    serialize_metric(oplog_best_effort_dropped_total_);
    serialize_metric(oplog_queue_rejected_total_);
    serialize_metric(oplog_queue_bypassed_total_);
    serialize_metric(oplog_sync_wait_timeouts_total_);
    serialize_metric(oplog_read_failures_total_);
    serialize_metric(oplog_reader_reconnect_attempts_total_);
    serialize_metric(oplog_reader_reconnect_failures_total_);
    serialize_metric(oplog_reader_reconnects_total_);
    serialize_metric(oplog_apply_failures_total_);
    serialize_metric(oplog_best_effort_apply_skipped_total_);
    serialize_metric(oplog_confirmed_holes_total_);
    serialize_metric(force_promotions_total_);
    serialize_metric(promotion_catchup_incomplete_total_);
    serialize_metric(promotion_restore_failures_total_);
    serialize_metric(promotion_skipped_replicas_total_);
    serialize_metric(promotion_skipped_objects_total_);
    serialize_metric(p2p_snapshot_bootstrap_success_total_);
    serialize_metric(p2p_snapshot_bootstrap_failures_total_);
    serialize_metric(p2p_snapshot_resync_success_total_);
    serialize_metric(p2p_snapshot_resync_failures_total_);
    serialize_metric(oplog_trim_advance_success_total_);
    serialize_metric(oplog_gc_deleted_entries_total_);
    serialize_metric(oplog_trim_failures_total_);
    serialize_metric(oplog_watch_disconnections_total_);
    serialize_metric(oplog_applied_entries_total_);
    serialize_metric(oplog_applied_noop_entries_total_);
    serialize_metric(oplog_dropped_put_end_total_);
    serialize_metric(oplog_batch_commits_total_);
    serialize_metric(oplog_sync_batch_commits_total_);
    serialize_metric(state_transitions_total_);

    // Histograms
    serialize_metric(oplog_write_latency_us_);
    serialize_metric(oplog_redis_pipeline_batch_size_);
    serialize_metric(election_duration_ms_);
    serialize_metric(oplog_apply_latency_us_);

    // Doctor includes time-derived diagnoses, so recompute on every scrape.
    const auto report = HAStatusManager::Instance().GetDoctorReport();
    ss << "# HELP ha_doctor_health Current local HA doctor health (one-hot).\n"
          "# TYPE ha_doctor_health gauge\n";
    for (const char* health : {"ok", "degraded", "unknown"}) {
        ss << "ha_doctor_health{status=\"" << health << "\"} "
           << (report.health == health ? 1 : 0) << '\n';
    }
    ss << "# HELP ha_doctor_issues Number of active local HA doctor issues.\n"
          "# TYPE ha_doctor_issues gauge\n"
          "ha_doctor_issues "
       << report.issues.size() << '\n';
    ss << "# HELP ha_doctor_issue_active Active local HA doctor issue.\n"
          "# TYPE ha_doctor_issue_active gauge\n";
    for (const auto& issue : report.issues) {
        ss << "ha_doctor_issue_active{code=\"" << EscapeLabelValue(issue.code)
           << "\",category=\"" << EscapeLabelValue(issue.category)
           << "\",component=\"" << EscapeLabelValue(issue.component)
           << "\",severity=\"" << EscapeLabelValue(issue.severity) << "\"} 1\n";
    }

    return ss.str();
}

std::string HAMetricManager::GetSummaryString() {
    std::stringstream ss;
    ss << "HA Metrics Summary: ";
    ss << "last_seq=" << GetOplogLastSequenceId();
    ss << ", applied_seq=" << GetOplogAppliedSequenceId();
    ss << ", lag=" << GetOplogStandbyLag();
    ss << ", pending=" << GetOplogPendingEntries();
    ss << ", async_queue=" << GetOplogAsyncQueueSize();
    ss << ", trimmed_seq=" << GetOplogTrimmedSequenceId();
    ss << ", gc_cursor=" << GetOplogGcCursorSequenceId();
    ss << ", consecutive_write_fail=" << GetOplogConsecutiveWriteFailures();
    ss << ", snapshot_ready_standby=" << GetOplogSnapshotReadyStandbyCount();
    ss << ", batch_commits=" << GetOplogBatchCommitsTotal();
    ss << ", sync_commits=" << GetOplogSyncBatchCommitsTotal();
    ss << ", trim_advance_success=" << GetOplogTrimAdvanceSuccessTotal();
    ss << ", gc_deleted_entries=" << GetOplogGcDeletedEntriesTotal();
    ss << ", trim_fail=" << GetOplogTrimFailuresTotal();
    ss << ", skipped=" << GetOplogSkippedEntriesTotal();
    ss << ", checksum_fail=" << GetOplogChecksumFailuresTotal();
    ss << ", write_fail=" << GetOplogWriteFailuresTotal();
    ss << ", renew_fail=" << GetElectionRenewFailuresTotal();
    ss << ", watch_disconn=" << GetOplogWatchDisconnectionsTotal();
    ss << ", state=" << GetStandbyState();
    ss << ", role=" << GetMasterRole();
    ss << ", snapshot_ready=" << GetSnapshotReady();
    ss << ", registry_heartbeat_ok=" << GetRegistryHeartbeatOk();
    return ss.str();
}

}  // namespace mooncake
