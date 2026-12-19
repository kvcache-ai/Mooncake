#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include "metrics/primitives.h"

namespace mooncake {

// OpLog sequence & standby gauges (defined in hot_standby_service.cpp).
MC_DECLARE_GAUGE(ha_oplog_last_sequence_id);
MC_DECLARE_GAUGE(ha_oplog_applied_sequence_id);
MC_DECLARE_GAUGE(ha_oplog_standby_lag);
MC_DECLARE_GAUGE(ha_oplog_pending_entries);
MC_DECLARE_GAUGE(ha_pending_mutation_queue_size);
MC_DECLARE_GAUGE(ha_standby_state);

// OpLog & standby counters (defined in hot_standby_service.cpp /
// oplog_applier.cpp).
MC_DECLARE_COUNTER(ha_oplog_skipped_entries_total);
MC_DECLARE_COUNTER(ha_oplog_checksum_failures_total);
MC_DECLARE_COUNTER(ha_oplog_gap_resolve_attempts_total);
MC_DECLARE_COUNTER(ha_oplog_gap_resolve_success_total);
MC_DECLARE_COUNTER(ha_oplog_etcd_write_failures_total);
MC_DECLARE_COUNTER(ha_oplog_etcd_write_retries_total);
MC_DECLARE_COUNTER(ha_oplog_watch_disconnections_total);
MC_DECLARE_COUNTER(ha_oplog_applied_entries_total);
MC_DECLARE_COUNTER(ha_oplog_dropped_put_end_total);
MC_DECLARE_COUNTER(ha_oplog_batch_commits_total);
MC_DECLARE_COUNTER(ha_oplog_sync_batch_commits_total);
MC_DECLARE_COUNTER(ha_state_transitions_total);

// OpLog & Redis durability histograms (defined in hot_standby_service.cpp,
// oplog_applier.cpp, and redis_cluster_client.cpp).
MC_DECLARE_HISTOGRAM(ha_oplog_etcd_write_latency_us);
MC_DECLARE_HISTOGRAM(ha_oplog_apply_latency_us);
MC_DECLARE_HISTOGRAM(ha_redis_replica_acks);
MC_DECLARE_HISTOGRAM(ha_redis_local_aof_acks);
MC_DECLARE_HISTOGRAM(ha_redis_replica_aof_acks);

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
// Batch-record OpLog perf metrics (defined in ordered_oplog_writer.cpp and
// oplog_batch_storage.cpp). Registered only when perf metrics are enabled.
MC_DECLARE_COUNTER(ha_batch_record_durable_batches_total);
MC_DECLARE_COUNTER(ha_batch_record_durable_entries_total);
MC_DECLARE_COUNTER(ha_batch_record_retry_total);
MC_DECLARE_GAUGE(ha_batch_record_committed_queue_depth);
MC_DECLARE_GAUGE(ha_batch_record_callback_queue_depth);
MC_DECLARE_GAUGE(ha_batch_record_last_batch_id);
MC_DECLARE_GAUGE(ha_batch_record_durable_sequence);
MC_DECLARE_HISTOGRAM(ha_batch_record_batch_entries);
MC_DECLARE_HISTOGRAM(ha_batch_record_batch_bytes);
MC_DECLARE_HISTOGRAM(ha_batch_record_encode_latency_us);
MC_DECLARE_HISTOGRAM(ha_batch_record_decode_latency_us);
MC_DECLARE_HISTOGRAM(ha_batch_record_backend_txn_latency_us);
MC_DECLARE_HISTOGRAM(ha_batch_record_txn_latency_us);
MC_DECLARE_HISTOGRAM(ha_batch_record_commit_to_durable_us);
MC_DECLARE_HISTOGRAM(ha_batch_record_callback_latency_us);
#endif

// --- Batch OpLog Snapshot Runtime Metrics (owned by
// batch_oplog_snapshot_coordinator.cpp) ---

enum class SnapshotOperation {
    Schedule,
    Upload,
    Bootstrap,
    Replay,
    Publish,
    Gc,
    Prune,
    Rebootstrap,
    Count
};

enum class SnapshotSkipReason {
    None,
    Disabled,
    Interval,
    InFlight,
    Stopped,
    Promotion,
    NoNewBatch,
    CatchUp,
    LeaseBusy,
    CaptureUnavailable,
    NoFallback,
    InvalidPair,
    FloorAhead,
    Count
};

struct SnapshotRuntime {
    bool enabled{false};
    // Absent means unknown/missing. Timestamps are Unix milliseconds.
    std::optional<int64_t> latest_created_at_ms;
    std::optional<int64_t> fallback_created_at_ms;
    uint64_t snapshot_bytes{0};
    uint64_t chunk_bytes{0};
    uint64_t chunk_count{0};
    uint64_t capture_pause_us{0};
    uint64_t suffix_batches{0};
    uint64_t catch_up_target_batch{0};
    uint64_t catch_up_target_sequence{0};
    uint64_t durable_batch{0};
    uint64_t applied_batch{0};
    uint64_t latest_batch{0};
    uint64_t fallback_batch{0};
    uint64_t compaction_floor{0};
    uint64_t candidate_floor{0};
    uint64_t floor_advances_total{0};
    uint64_t gc_orphan_prefixes{0};
    uint64_t gc_deleted_prefixes{0};
    uint64_t lease_lost_total{0};
    SnapshotSkipReason skip_reason{SnapshotSkipReason::Disabled};
};

struct SnapshotOperationStats {
    uint64_t total{0};
    uint64_t errors{0};
    uint64_t elapsed_us{0};
};

void ResetSnapshotRuntime(bool enabled);
SnapshotRuntime GetSnapshotRuntime();
SnapshotOperationStats GetSnapshotOperation(SnapshotOperation operation);
void RecordSnapshotSkip(SnapshotSkipReason reason);
void RecordSnapshotOperation(SnapshotOperation operation, int64_t error,
                             std::chrono::steady_clock::time_point start);
void UpdateSnapshotRuntimeImpl(void (*fn)(void*, SnapshotRuntime&), void* ctx);

// Updates are restricted to observed state transitions; never perform I/O or
// call back into a service while holding the snapshot metrics lock.
template <typename Update>
void UpdateSnapshotRuntime(Update&& update) {
    UpdateSnapshotRuntimeImpl(
        [](void* ctx, SnapshotRuntime& runtime) {
            (*static_cast<std::remove_reference_t<Update>*>(ctx))(runtime);
        },
        &update);
}

// Records failed/throwing operations too. Set error to zero only after
// successful completion; the default denotes an exception/incomplete call.
class SnapshotOperationTimer {
   public:
    explicit SnapshotOperationTimer(SnapshotOperation operation)
        : operation_(operation) {}
    ~SnapshotOperationTimer() {
        RecordSnapshotOperation(operation_, error, start_);
    }
    SnapshotOperationTimer(const SnapshotOperationTimer&) = delete;
    SnapshotOperationTimer& operator=(const SnapshotOperationTimer&) = delete;

    template <typename Result>
    Result Success(Result result) {
        error = 0;
        return result;
    }

    int64_t error{-1};

   private:
    SnapshotOperation operation_;
    std::chrono::steady_clock::time_point start_{
        std::chrono::steady_clock::now()};
};

// --- Batch OpLog Pruner Runtime Metrics (owned by
// batch_oplog_pruning_worker.cpp) ---

struct BatchOpLogPrunerRuntime {
    bool active{false};
    uint64_t cursor_batch_id{0};
    uint64_t observed_floor_batch_id{0};
    uint64_t chunks_deleted_total{0};
    uint64_t batch_ids_advanced_total{0};
    uint64_t errors_total{0};
};

void ResetBatchOpLogPrunerRuntime();
void UpdateBatchOpLogPrunerState(bool active, uint64_t cursor_batch_id,
                                 uint64_t observed_floor_batch_id);
void IncBatchOpLogPrunerChunksDeleted(uint64_t count = 1);
void IncBatchOpLogPrunerBatchIdsAdvanced(uint64_t count);
void IncBatchOpLogPrunerErrors(uint64_t count = 1);
BatchOpLogPrunerRuntime GetBatchOpLogPrunerRuntime();

// --- Batch OpLog Writer Runtime Metrics (owned by ordered_oplog_writer.cpp)
// ---

struct WriterRuntimeSnapshot {
    bool accepting{false};
    uint64_t retry_count{0};
    uint64_t retry_delay_ms{0};
    uint64_t waiting_slots{0};
    uint64_t committed_queue_depth{0};
    uint64_t callback_queue_depth{0};
    uint64_t durable_batch_id{0};
    uint64_t durable_sequence{0};
    int64_t last_error{0};
    std::string terminal_reason;
    std::optional<std::pair<uint64_t, uint64_t>> stuck_range;
};

// Activation replaces the observed writer and invalidates earlier owners.
// Snapshot retry_count is per writer on input, process cumulative on output.
uint64_t ActivateWriterRuntime(const WriterRuntimeSnapshot& snapshot);
void UpdateWriterRuntime(uint64_t owner, const WriterRuntimeSnapshot& snapshot);
WriterRuntimeSnapshot GetWriterRuntime();

// Ensures all HA metric collectables and symbols are linked and registered.
void EnsureHaMetricsRegistered();

// Formats the concise human-readable HA metrics summary.
std::string FormatHaMetricsSummary();

}  // namespace mooncake
