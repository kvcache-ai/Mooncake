#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <mutex>
#include <utility>

#include <glog/logging.h>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/batch_oplog_pruning_coordinator.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_gc.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"
#include "ha/standby_metadata_store.h"
#include "metadata_store.h"
#include "metrics/ha_metrics.h"
#include "standby_state_machine.h"

namespace mooncake {
namespace {

using Skip = SnapshotSkipReason;

// Protects snapshot runtime state, operation stats, and skip counters.
std::mutex g_snapshot_runtime_mutex;
SnapshotRuntime g_snapshot_runtime;
std::array<SnapshotOperationStats,
           static_cast<size_t>(SnapshotOperation::Count)>
    g_snapshot_operations{};
std::array<uint64_t, static_cast<size_t>(SnapshotSkipReason::Count)>
    g_snapshot_skips{};

void CollectSnapshotRuntime(store::metrics::MetricCollector& collector) {
    SnapshotRuntime snapshot;
    std::array<SnapshotOperationStats,
               static_cast<size_t>(SnapshotOperation::Count)>
        operation_stats{};
    std::array<uint64_t, static_cast<size_t>(SnapshotSkipReason::Count)>
        skips{};
    {
        std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
        snapshot = g_snapshot_runtime;
        operation_stats = g_snapshot_operations;
        skips = g_snapshot_skips;
    }

    auto emit_gauge = [&collector](std::string_view name, int64_t value) {
        collector.EmitGauge(name, "", {}, value);
    };
    emit_gauge("ha_snapshot_enabled", snapshot.enabled ? 1 : 0);
    const auto state = static_cast<StandbyState>(ha_standby_state.Value());
    const bool active =
        state == StandbyState::CONNECTING || state == StandbyState::SYNCING ||
        state == StandbyState::WATCHING || state == StandbyState::RECOVERING ||
        state == StandbyState::RECONNECTING;
    emit_gauge("ha_snapshot_active", snapshot.enabled && active ? 1 : 0);

    const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    const auto age = [now_ms](std::optional<int64_t> created) -> int64_t {
        return created && now_ms > *created ? (now_ms - *created) / 1000 : 0;
    };
    emit_gauge("ha_snapshot_latest_present",
               snapshot.latest_created_at_ms.has_value() ? 1 : 0);
    emit_gauge("ha_snapshot_fallback_present",
               snapshot.fallback_created_at_ms.has_value() ? 1 : 0);
    emit_gauge("ha_snapshot_latest_age_seconds",
               age(snapshot.latest_created_at_ms));
    emit_gauge("ha_snapshot_fallback_age_seconds",
               age(snapshot.fallback_created_at_ms));
    emit_gauge("ha_snapshot_count",
               (snapshot.latest_created_at_ms.has_value() ? 1 : 0) +
                   (snapshot.fallback_created_at_ms.has_value() ? 1 : 0));
    emit_gauge("ha_snapshot_candidate_floor",
               static_cast<int64_t>(snapshot.candidate_floor));
    collector.EmitCounter("ha_snapshot_floor_advances_total", "", {},
                          static_cast<int64_t>(snapshot.floor_advances_total));
    emit_gauge("ha_snapshot_bytes",
               static_cast<int64_t>(snapshot.snapshot_bytes));
    emit_gauge("ha_snapshot_chunk_bytes",
               static_cast<int64_t>(snapshot.chunk_bytes));
    emit_gauge("ha_snapshot_chunk_count",
               static_cast<int64_t>(snapshot.chunk_count));
    emit_gauge("ha_snapshot_capture_pause_us",
               static_cast<int64_t>(snapshot.capture_pause_us));
    emit_gauge("ha_snapshot_suffix_batches",
               static_cast<int64_t>(snapshot.suffix_batches));
    emit_gauge("ha_snapshot_catch_up_target_batch",
               static_cast<int64_t>(snapshot.catch_up_target_batch));
    emit_gauge("ha_snapshot_catch_up_target_sequence",
               static_cast<int64_t>(snapshot.catch_up_target_sequence));
    emit_gauge("ha_snapshot_durable_batch",
               static_cast<int64_t>(snapshot.durable_batch));
    emit_gauge("ha_snapshot_applied_batch",
               static_cast<int64_t>(snapshot.applied_batch));
    emit_gauge("ha_snapshot_latest_batch",
               static_cast<int64_t>(snapshot.latest_batch));
    emit_gauge("ha_snapshot_fallback_batch",
               static_cast<int64_t>(snapshot.fallback_batch));
    emit_gauge("ha_snapshot_compaction_floor",
               static_cast<int64_t>(snapshot.compaction_floor));
    emit_gauge("ha_snapshot_gc_orphan_prefixes",
               static_cast<int64_t>(snapshot.gc_orphan_prefixes));
    emit_gauge("ha_snapshot_gc_deleted_prefixes",
               static_cast<int64_t>(snapshot.gc_deleted_prefixes));
    emit_gauge("ha_snapshot_uncompacted_batches",
               static_cast<int64_t>(
                   snapshot.durable_batch > snapshot.compaction_floor
                       ? snapshot.durable_batch - snapshot.compaction_floor
                       : 0));
    collector.EmitCounter("ha_snapshot_lease_lost_total", "", {},
                          static_cast<int64_t>(snapshot.lease_lost_total));

    static constexpr const char* kReasons[] = {
        "none",         "disabled",
        "interval",     "in_flight",
        "stopped",      "promotion",
        "no_new_batch", "catch_up",
        "lease_busy",   "capture_unavailable",
        "no_fallback",  "invalid_pair",
        "floor_ahead"};
    static_assert(std::size(kReasons) ==
                  static_cast<size_t>(SnapshotSkipReason::Count));
    for (size_t i = 0; i < std::size(kReasons); ++i) {
        const store::metrics::LabelView labels[] = {{"reason", kReasons[i]}};
        collector.EmitGauge(
            "ha_snapshot_skip_reason", "", labels,
            static_cast<size_t>(snapshot.skip_reason) == i ? 1 : 0);
    }
    for (size_t i = 0; i < std::size(kReasons); ++i) {
        const store::metrics::LabelView labels[] = {{"reason", kReasons[i]}};
        collector.EmitCounter("ha_snapshot_skips_total", "", labels,
                              static_cast<int64_t>(skips[i]));
    }

    static constexpr const char* kOperations[] = {
        "schedule", "upload", "bootstrap", "replay",
        "publish",  "gc",     "prune",     "rebootstrap"};
    static_assert(std::size(kOperations) ==
                  static_cast<size_t>(SnapshotOperation::Count));
    for (size_t i = 0; i < std::size(kOperations); ++i) {
        const store::metrics::LabelView labels[] = {
            {"operation", kOperations[i]}};
        collector.EmitCounter("ha_snapshot_operations_total", "", labels,
                              static_cast<int64_t>(operation_stats[i].total));
    }
    for (size_t i = 0; i < std::size(kOperations); ++i) {
        const store::metrics::LabelView labels[] = {
            {"operation", kOperations[i]}};
        collector.EmitCounter("ha_snapshot_errors_total", "", labels,
                              static_cast<int64_t>(operation_stats[i].errors));
    }
    for (size_t i = 0; i < std::size(kOperations); ++i) {
        const store::metrics::LabelView labels[] = {
            {"operation", kOperations[i]}};
        collector.EmitCounter(
            "ha_snapshot_duration_us_total", "", labels,
            static_cast<int64_t>(operation_stats[i].elapsed_us));
    }
}

store::metrics::CallbackCollectable g_snapshot_runtime_collectable(
    store::metrics::Registry::Default(), CollectSnapshotRuntime);

}  // namespace

void ResetSnapshotRuntime(bool enabled) {
    std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
    const auto lease_lost = g_snapshot_runtime.lease_lost_total;
    const auto floor_advances = g_snapshot_runtime.floor_advances_total;
    g_snapshot_runtime = {};
    g_snapshot_runtime.lease_lost_total = lease_lost;
    g_snapshot_runtime.floor_advances_total = floor_advances;
    g_snapshot_runtime.enabled = enabled;
    g_snapshot_runtime.skip_reason =
        enabled ? SnapshotSkipReason::None : SnapshotSkipReason::Disabled;
    // Event counters survive service replacement, like writer retry counters.
}

SnapshotRuntime GetSnapshotRuntime() {
    std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
    return g_snapshot_runtime;
}

SnapshotOperationStats GetSnapshotOperation(SnapshotOperation operation) {
    std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
    return g_snapshot_operations[static_cast<size_t>(operation)];
}

void RecordSnapshotSkip(SnapshotSkipReason reason) {
    std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
    if (!g_snapshot_runtime.enabled) return;
    g_snapshot_runtime.skip_reason = reason;
    if (reason != SnapshotSkipReason::None) {
        ++g_snapshot_skips[static_cast<size_t>(reason)];
    }
}

void RecordSnapshotOperation(SnapshotOperation operation, int64_t error,
                             std::chrono::steady_clock::time_point start) {
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
    if (!g_snapshot_runtime.enabled) return;
    auto& stats = g_snapshot_operations[static_cast<size_t>(operation)];
    ++stats.total;
    stats.errors += error != 0;
    stats.elapsed_us += elapsed;
}

void UpdateSnapshotRuntimeImpl(void (*fn)(void*, SnapshotRuntime&), void* ctx) {
    std::lock_guard<std::mutex> lock(g_snapshot_runtime_mutex);
    if (g_snapshot_runtime.enabled) {
        fn(ctx, g_snapshot_runtime);
    }
}

namespace {

int64_t CurrentTimeMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

bool IsAtOrAfter(const DurablePrefix& current, const DurablePrefix& target) {
    return !IsSequenceOlder(current.last_seq, target.last_seq) &&
           current.batch_id >= target.batch_id;
}

void ObserveAndReleaseLease(SnapshotMaintenanceLease* held) noexcept {
    if (held == nullptr) {
        return;
    }
    try {
        if (!held->IsHeld()) {
            UpdateSnapshotRuntime(
                [](auto& metrics) { ++metrics.lease_lost_total; });
        }
    } catch (...) {
        LOG(WARNING) << "Failed to observe snapshot maintenance lease state";
    }
    (void)held->Release();
}

}  // namespace

BatchOpLogSnapshotCoordinator::BatchOpLogSnapshotCoordinator(
    HaKvBackend& backend, SnapshotObjectStore& object_store,
    std::string cluster_id, BatchOpLogSnapshotCoordinatorConfig config,
    LeaseFactory lease_factory)
    : backend_(backend),
      object_store_(object_store),
      cluster_id_(std::move(cluster_id)),
      config_(std::move(config)),
      lease_factory_(std::move(lease_factory)) {
    ResetSnapshotRuntime(true);
    if (!config_.clock) {
        config_.clock = [] { return Clock::now(); };
    }
    if (!lease_factory_) {
        lease_factory_ = [this] {
            return std::make_unique<SnapshotMaintenanceLease>(cluster_id_);
        };
    }
}

BatchOpLogSnapshotCoordinator::~BatchOpLogSnapshotCoordinator() { Stop(); }

void BatchOpLogSnapshotCoordinator::Start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (running_) {
        return;
    }
    stop_requested_ = false;
    promotion_requested_ = false;
    cancel_stage_.store(false, std::memory_order_release);
    next_eligible_check_ =
        Now() + std::chrono::seconds(config_.snapshot_interval_seconds);
    try {
        worker_ =
            std::thread(&BatchOpLogSnapshotCoordinator::FinalizeLoop, this);
    } catch (...) {
        stop_requested_ = true;
        cancel_stage_.store(true, std::memory_order_release);
        throw;
    }
    running_ = true;
}

void BatchOpLogSnapshotCoordinator::NotifyPromotion() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        promotion_requested_ = true;
        cancel_stage_.store(true, std::memory_order_release);
    }
    cv_.notify_all();
}

void BatchOpLogSnapshotCoordinator::Stop() {
    std::thread worker_to_join;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_requested_ = true;
        cancel_stage_.store(true, std::memory_order_release);
        running_ = false;
        worker_to_join = std::move(worker_);
    }
    cv_.notify_all();
    if (worker_to_join.joinable()) {
        worker_to_join.join();
    }
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait(lock, [this] { return !attempt_in_flight_; });
}

BatchOpLogSnapshotCoordinatorStatus BatchOpLogSnapshotCoordinator::GetStatus()
    const {
    std::lock_guard<std::mutex> lock(mutex_);
    return {.running = running_,
            .attempt_in_flight = attempt_in_flight_,
            .promotion_requested = promotion_requested_,
            .attempts = attempts_,
            .last_error = last_error_,
            .catch_up_target = catch_up_target_};
}

bool BatchOpLogSnapshotCoordinator::IsRunning() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return running_;
}

bool BatchOpLogSnapshotCoordinator::IsAttemptInFlight() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return attempt_in_flight_;
}

BatchOpLogSnapshotCoordinator::Clock::time_point
BatchOpLogSnapshotCoordinator::Now() const {
    return config_.clock ? config_.clock() : Clock::now();
}

std::optional<DurablePrefix> BatchOpLogSnapshotCoordinator::ReadDurablePrefix()
    const {
    OpLogBatchStorage storage(cluster_id_, backend_);
    DurablePrefix prefix;
    if (storage.ReadDurablePrefix(prefix) != ErrorCode::OK) {
        return std::nullopt;
    }
    return prefix;
}

void BatchOpLogSnapshotCoordinator::UpdateCatchUpTarget(
    const DurablePrefix& staged_cursor) {
    const auto prefix = ReadDurablePrefix();
    std::lock_guard<std::mutex> lock(mutex_);
    if (prefix) {
        catch_up_target_ = *prefix;
        if (IsSequenceOlder(catch_up_target_->last_seq,
                            staged_cursor.last_seq)) {
            catch_up_target_ = staged_cursor;
        }
    } else {
        catch_up_target_ = staged_cursor;
    }
    UpdateSnapshotRuntime([&](auto& metrics) {
        metrics.catch_up_target_batch =
            catch_up_target_ ? catch_up_target_->batch_id : 0;
        metrics.catch_up_target_sequence =
            catch_up_target_ ? catch_up_target_->last_seq : 0;
        if (prefix) {
            metrics.durable_batch =
                std::max(metrics.durable_batch, prefix->batch_id);
        }
    });
}

std::optional<uint64_t> BatchOpLogSnapshotCoordinator::ReadLatestBatchId(
    ErrorCode& error) const {
    error = ErrorCode::OK;
    uint64_t published_batch_id = 0;
    for (const auto& key :
         {ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
          ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_)}) {
        std::string value;
        const auto get_error = backend_.Get(key, value);
        const bool latest =
            key == ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_);
        if (get_error == ErrorCode::ETCD_KEY_NOT_EXIST) {
            UpdateSnapshotRuntime([&](auto& metrics) {
                (latest ? metrics.latest_created_at_ms
                        : metrics.fallback_created_at_ms) = std::nullopt;
                (latest ? metrics.latest_batch : metrics.fallback_batch) = 0;
            });
            continue;
        }
        if (get_error != ErrorCode::OK) {
            error = get_error;
            return std::nullopt;
        }
        auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(value);
        UpdateSnapshotRuntime([&](auto& metrics) {
            (latest ? metrics.latest_created_at_ms
                    : metrics.fallback_created_at_ms) =
                descriptor ? std::optional<int64_t>(descriptor->created_at_ms)
                           : std::nullopt;
            (latest ? metrics.latest_batch : metrics.fallback_batch) =
                descriptor ? descriptor->last_included_batch_id : 0;
        });
        // Corrupt pointers are handled by the fenced publisher; they do not
        // qualify a newer local cursor on their own.
        if (descriptor) {
            published_batch_id = std::max(published_batch_id,
                                          descriptor->last_included_batch_id);
        }
    }
    return published_batch_id;
}

void BatchOpLogSnapshotCoordinator::RecordCancelSkip() const {
    bool promoting = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        promoting = promotion_requested_;
    }
    RecordSnapshotSkip(promoting ? Skip::Promotion : Skip::Stopped);
}

void BatchOpLogSnapshotCoordinator::FinishAttempt(ErrorCode error,
                                                  bool count_attempt) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (count_attempt) {
        ++attempts_;
        next_eligible_check_ =
            Now() + std::chrono::seconds(config_.snapshot_interval_seconds);
    }
    last_error_ = error;
    attempt_in_flight_ = false;
    cv_.notify_all();
}

ErrorCode BatchOpLogSnapshotCoordinator::MaybeTakeSnapshot(
    const StandbySnapshotView& view, const std::atomic<bool>& cancelled) {
    // Fast path: in-memory eligibility check with zero RPCs. High-frequency
    // poll ticks must not spam record_snapshot_skip() or overwrite the last
    // meaningful skip_reason.
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!running_ || stop_requested_ || promotion_requested_ ||
            attempt_in_flight_ || cancelled.load(std::memory_order_acquire)) {
            return ErrorCode::OK;
        }
        const auto now = Now();
        if (next_eligible_check_ && now < *next_eligible_check_) {
            return ErrorCode::OK;
        }
        next_eligible_check_ =
            now + std::chrono::seconds(config_.snapshot_interval_seconds);
        if (catch_up_target_) {
            if (!IsAtOrAfter(view.applied_prefix, *catch_up_target_)) {
                RecordSnapshotSkip(Skip::CatchUp);
                return ErrorCode::OK;
            }
            catch_up_target_.reset();
            UpdateSnapshotRuntime([](auto& metrics) {
                metrics.catch_up_target_batch = 0;
                metrics.catch_up_target_sequence = 0;
            });
        }
        attempt_in_flight_ = true;
    }

    RecordSnapshotSkip(Skip::None);
    const auto schedule_started_at = Clock::now();
    ErrorCode immediate_result = ErrorCode::OK;
    auto job =
        RunPhase2Stage(view, &cancelled, schedule_started_at, immediate_result);
    if (!job) {
        RecordSnapshotOperation(SnapshotOperation::Schedule,
                                static_cast<int64_t>(immediate_result),
                                schedule_started_at);
        return immediate_result;
    }

    bool handed_off = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        // If StopStandby() cancelled the replay thread right after Stage()
        // finished (and before coordinator->Stop() ran), demote to cleanup
        // instead of publishing while still allowing Promote() to publish.
        if (job->staged &&
            (cancelled.load(std::memory_order_acquire) || stop_requested_) &&
            !promotion_requested_) {
            RecordSnapshotSkip(Skip::Stopped);
            job->cleanup_prefix = job->staged->artifact_prefix;
            job->staged.reset();
            job->stage_error = ErrorCode::OK;
            job->count_attempt = false;
        }
        if (running_ && !stop_requested_) {
            pending_job_ = std::move(*job);
            handed_off = true;
        }
    }
    if (handed_off) {
        cv_.notify_all();
        return ErrorCode::OK;
    }
    return ExecutePhase3(std::move(*job));
}

ErrorCode BatchOpLogSnapshotCoordinator::RunOnce(
    const StandbySnapshotView& view) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (attempt_in_flight_) {
            RecordSnapshotSkip(Skip::InFlight);
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (stop_requested_) {
            RecordSnapshotSkip(Skip::Stopped);
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (next_eligible_check_ && Now() < *next_eligible_check_) {
            RecordSnapshotSkip(Skip::Interval);
            return ErrorCode::OK;
        }
        if (promotion_requested_) {
            RecordSnapshotSkip(Skip::Promotion);
            return ErrorCode::OK;
        }
        if (catch_up_target_) {
            if (!IsAtOrAfter(view.applied_prefix, *catch_up_target_)) {
                RecordSnapshotSkip(Skip::CatchUp);
                return ErrorCode::OK;
            }
            catch_up_target_.reset();
            UpdateSnapshotRuntime([](auto& metrics) {
                metrics.catch_up_target_batch = 0;
                metrics.catch_up_target_sequence = 0;
            });
        }
        attempt_in_flight_ = true;
    }

    RecordSnapshotSkip(Skip::None);
    const auto schedule_started_at = Clock::now();
    ErrorCode immediate_result = ErrorCode::OK;
    auto job = RunPhase2Stage(view, /*cancelled=*/nullptr, schedule_started_at,
                              immediate_result);
    if (!job) {
        RecordSnapshotOperation(SnapshotOperation::Schedule,
                                static_cast<int64_t>(immediate_result),
                                schedule_started_at);
        return immediate_result;
    }
    return ExecutePhase3(std::move(*job));
}

std::optional<BatchOpLogSnapshotCoordinator::PendingPhase3Job>
BatchOpLogSnapshotCoordinator::RunPhase2Stage(
    const StandbySnapshotView& view, const std::atomic<bool>* cancelled,
    Clock::time_point schedule_started_at, ErrorCode& immediate_result) {
    immediate_result = ErrorCode::OK;
    auto is_cancelled = [this, cancelled] {
        return cancel_stage_.load(std::memory_order_acquire) ||
               (cancelled != nullptr &&
                cancelled->load(std::memory_order_acquire));
    };
    std::string active_candidate_prefix;

    try {
        if (config_.snapshot_root.empty() || config_.chunk_object_count == 0 ||
            !NormalizeAndValidateClusterId(cluster_id_) ||
            cluster_id_.empty()) {
            FinishAttempt(ErrorCode::INVALID_PARAMS, false);
            immediate_result = ErrorCode::INVALID_PARAMS;
            return std::nullopt;
        }

        ErrorCode read_error = ErrorCode::OK;
        const auto latest_batch_id = ReadLatestBatchId(read_error);
        if (!latest_batch_id) {
            FinishAttempt(read_error, false);
            immediate_result = read_error;
            return std::nullopt;
        }
        if (view.applied_prefix.batch_id <= *latest_batch_id) {
            RecordSnapshotSkip(Skip::NoNewBatch);
            FinishAttempt(ErrorCode::OK, false);
            return std::nullopt;
        }
        if (is_cancelled()) {
            RecordCancelSkip();
            FinishAttempt(ErrorCode::OK, false);
            return std::nullopt;
        }

        auto lease = lease_factory_();
        if (!lease) {
            RecordSnapshotSkip(Skip::LeaseBusy);
            FinishAttempt(ErrorCode::OK, false);
            return std::nullopt;
        }
        const ErrorCode lease_error =
            lease->IsHeld() ? ErrorCode::OK : lease->Acquire();
        if (lease_error != ErrorCode::OK) {
            if (lease_error == ErrorCode::ETCD_TRANSACTION_FAIL) {
                RecordSnapshotSkip(Skip::LeaseBusy);
            }
            const ErrorCode result =
                lease_error == ErrorCode::ETCD_TRANSACTION_FAIL ? ErrorCode::OK
                                                                : lease_error;
            FinishAttempt(result, false);
            immediate_result = result;
            return std::nullopt;
        }

        // Guard lease release if any step below returns early or throws before
        // ownership transfers into PendingPhase3Job.
        std::unique_ptr<SnapshotMaintenanceLease,
                        decltype(&ObserveAndReleaseLease)>
            lease_guard(lease.get(), &ObserveAndReleaseLease);

        if (is_cancelled()) {
            RecordCancelSkip();
            lease_guard.release();
            return PendingPhase3Job{
                .lease = std::move(lease),
                .staged = std::nullopt,
                .cleanup_prefix = {},
                .stage_error = ErrorCode::OK,
                .count_attempt = false,
                .schedule_started_at = schedule_started_at,
            };
        }

        // Re-read latest published batch after fencing the maintenance lease.
        const auto reread_latest = ReadLatestBatchId(read_error);
        if (!reread_latest || view.applied_prefix.batch_id <= *reread_latest) {
            if (read_error == ErrorCode::OK) {
                RecordSnapshotSkip(Skip::NoNewBatch);
            }
            const ErrorCode result =
                read_error == ErrorCode::OK ? ErrorCode::OK : read_error;
            lease_guard.reset();
            FinishAttempt(result, true);
            immediate_result = result;
            return std::nullopt;
        }

        ViewVersionId producer_view_version = 0;
        const ErrorCode view_error =
            OpLogBatchStorage(cluster_id_, backend_)
                .ReadProducerView(producer_view_version);
        if (view_error != ErrorCode::OK &&
            view_error != ErrorCode::ETCD_KEY_NOT_EXIST) {
            lease_guard.reset();
            FinishAttempt(view_error, true);
            immediate_result = view_error;
            return std::nullopt;
        }

        const std::string snapshot_id =
            std::to_string(view.applied_prefix.batch_id) + "-" +
            lease->owner_token();
        const std::string artifact_prefix =
            ha::BuildBatchOpLogSnapshotArtifactPrefix(config_.snapshot_root,
                                                      snapshot_id);

        BatchOpLogSnapshotSource source{
            .cursor = view.applied_prefix,
            .producer_view_version = producer_view_version,
            .metadata_store = view.metadata_store,
            .segments = view.segment_registry.GetAllSegments(),
        };

        active_candidate_prefix = artifact_prefix;
        const auto stage_start = std::chrono::steady_clock::now();
        BatchOpLogSnapshotWriter writer(object_store_);
        auto staged =
            writer.Stage(source, config_.snapshot_root, snapshot_id,
                         config_.chunk_object_count, CurrentTimeMs(),
                         BatchOpLogStageOptions{.is_cancelled = is_cancelled,
                                                .cleanup_on_failure = false});
        UpdateSnapshotRuntime([&](auto& metrics) {
            metrics.capture_pause_us =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - stage_start)
                    .count();
        });

        lease_guard.release();
        if (!staged) {
            const auto& err = staged.error();
            if (err.cancelled) {
                RecordCancelSkip();
            } else {
                LOG(ERROR) << "Batch snapshot coordinator stage failed: "
                           << err.message;
            }
            return PendingPhase3Job{
                .lease = std::move(lease),
                .staged = std::nullopt,
                .cleanup_prefix =
                    err.candidate_touched ? artifact_prefix : std::string{},
                .stage_error =
                    err.cancelled ? ErrorCode::OK : ErrorCode::INTERNAL_ERROR,
                .count_attempt = !err.cancelled,
                .schedule_started_at = schedule_started_at,
            };
        }

        return PendingPhase3Job{
            .lease = std::move(lease),
            .staged = std::move(*staged),
            .cleanup_prefix = {},
            .stage_error = ErrorCode::OK,
            .count_attempt = true,
            .schedule_started_at = schedule_started_at,
        };
    } catch (const std::exception& e) {
        LOG(ERROR) << "Batch snapshot coordinator stage failed: " << e.what();
        if (!active_candidate_prefix.empty()) {
            (void)object_store_.DeleteObjectsWithPrefix(
                active_candidate_prefix);
        }
        FinishAttempt(ErrorCode::INTERNAL_ERROR, false);
        immediate_result = ErrorCode::INTERNAL_ERROR;
        return std::nullopt;
    } catch (...) {
        LOG(ERROR) << "Batch snapshot coordinator stage failed with unknown "
                      "error";
        if (!active_candidate_prefix.empty()) {
            (void)object_store_.DeleteObjectsWithPrefix(
                active_candidate_prefix);
        }
        FinishAttempt(ErrorCode::INTERNAL_ERROR, false);
        immediate_result = ErrorCode::INTERNAL_ERROR;
        return std::nullopt;
    }
}

ErrorCode BatchOpLogSnapshotCoordinator::ExecutePhase3(PendingPhase3Job job) {
    struct ScheduleMetricGuard {
        Clock::time_point started_at;
        int64_t error{static_cast<int64_t>(ErrorCode::INTERNAL_ERROR)};
        ~ScheduleMetricGuard() {
            RecordSnapshotOperation(SnapshotOperation::Schedule, error,
                                    started_at);
        }
    } schedule_metric{job.schedule_started_at};

    std::unique_ptr<SnapshotMaintenanceLease, decltype(&ObserveAndReleaseLease)>
        lease_observer(job.lease.get(), &ObserveAndReleaseLease);
    bool published = false;
    auto cleanup_prefix = [&](const std::string& prefix, const char* context) {
        if (prefix.empty()) return;
        auto cleanup = object_store_.DeleteObjectsWithPrefix(prefix);
        if (!cleanup) {
            LOG(WARNING) << "Failed to clean " << context << ": "
                         << cleanup.error();
        }
    };
    auto finish = [&](ErrorCode err, bool count_attempt) {
        schedule_metric.error = static_cast<int64_t>(err);
        lease_observer.reset();
        FinishAttempt(err, count_attempt);
        return err;
    };

    try {
        if (!job.staged) {
            cleanup_prefix(job.cleanup_prefix, "aborted snapshot candidate");
            return finish(job.stage_error, job.count_attempt);
        }

        UpdateCatchUpTarget(DurablePrefix{
            .batch_id = job.staged->manifest.last_included_batch_id,
            .last_seq = job.staged->manifest.last_included_seq,
        });

        auto abort_if_stopped = [&]() -> bool {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (!(stop_requested_ && !promotion_requested_)) {
                    return false;
                }
            }
            RecordSnapshotSkip(Skip::Stopped);
            cleanup_prefix(job.staged->artifact_prefix,
                           "snapshot candidate after stop");
            (void)finish(ErrorCode::OK, false);
            return true;
        };
        if (abort_if_stopped()) {
            return ErrorCode::OK;
        }

        BatchOpLogSnapshotWriter writer(object_store_);
        auto descriptor = writer.Commit(*job.staged);
        if (!descriptor) {
            return finish(ErrorCode::INTERNAL_ERROR, true);
        }

        if (abort_if_stopped()) {
            return ErrorCode::OK;
        }

        BatchOpLogSnapshotPublisher publisher(backend_, cluster_id_);
        std::optional<std::string> expected_fallback;
        ErrorCode publish_error = ErrorCode::OK;
        {
            SnapshotOperationTimer timer(SnapshotOperation::Publish);
            publish_error =
                publisher.Publish(*job.lease, *descriptor, &expected_fallback);
            timer.error = static_cast<int64_t>(publish_error);
        }
        if (publish_error != ErrorCode::OK) {
            cleanup_prefix(job.staged->artifact_prefix,
                           "unpublished snapshot candidate");
        } else {
            published = true;
            const auto latest =
                ha::DecodeBatchOpLogSnapshotDescriptor(*descriptor);
            const auto fallback = ha::DecodeBatchOpLogSnapshotDescriptor(
                expected_fallback.value_or(""));
            UpdateSnapshotRuntime(
                [&](auto& metrics) {
                    metrics.latest_batch =
                        latest ? latest->last_included_batch_id : 0;
                    metrics.fallback_batch =
                        fallback ? fallback->last_included_batch_id : 0;
                    metrics.latest_created_at_ms =
                        latest ? std::optional<int64_t>(latest->created_at_ms)
                               : std::nullopt;
                    metrics.fallback_created_at_ms =
                        fallback
                            ? std::optional<int64_t>(fallback->created_at_ms)
                            : std::nullopt;
                });
            auto cancelled = [this] {
                return cancel_stage_.load(std::memory_order_acquire);
            };
            BatchOpLogSnapshotGc gc(backend_, object_store_, cluster_id_,
                                    config_.snapshot_root);
            try {
                if (gc.Run(*job.lease, *descriptor, expected_fallback,
                           cancelled) != ErrorCode::OK) {
                    LOG(WARNING) << "Batch snapshot object GC skipped or "
                                    "failed";
                }
            } catch (const std::exception& e) {
                LOG(WARNING) << "Batch snapshot object GC threw: " << e.what();
            } catch (...) {
                LOG(WARNING) << "Batch snapshot object GC threw unknown "
                                "exception";
            }
            // GC is best-effort and must not prevent independently validated
            // pruning, including when it throws. Keep the publication
            // successful.
            try {
                BatchOpLogPruningCoordinator pruning(backend_, object_store_,
                                                     cluster_id_,
                                                     config_.snapshot_root);
                const auto error = pruning.Run(*job.lease, cancelled);
                if (error != ErrorCode::OK) {
                    LOG(WARNING) << "Batch OpLog pruning skipped or failed: "
                                 << static_cast<int>(error);
                }
            } catch (const std::exception& e) {
                LOG(WARNING) << "Batch OpLog pruning threw: " << e.what();
            } catch (...) {
                LOG(WARNING) << "Batch OpLog pruning threw unknown exception";
            }
        }
        return finish(publish_error, true);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Batch snapshot coordinator finalize failed: "
                   << e.what();
        if (!published && job.staged) {
            cleanup_prefix(job.staged->artifact_prefix,
                           "snapshot candidate after exception");
        }
        return finish(ErrorCode::INTERNAL_ERROR, false);
    } catch (...) {
        LOG(ERROR) << "Batch snapshot coordinator finalize failed with unknown "
                      "error";
        if (!published && job.staged) {
            cleanup_prefix(job.staged->artifact_prefix,
                           "snapshot candidate after exception");
        }
        return finish(ErrorCode::INTERNAL_ERROR, false);
    }
}

void BatchOpLogSnapshotCoordinator::FinalizeLoop() {
    while (true) {
        std::optional<PendingPhase3Job> job;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] {
                return pending_job_.has_value() || stop_requested_;
            });
            if (pending_job_) {
                job = std::move(pending_job_);
                pending_job_.reset();
            } else if (stop_requested_) {
                return;
            }
        }
        if (job) {
            (void)ExecutePhase3(std::move(*job));
        }
    }
}

}  // namespace mooncake
