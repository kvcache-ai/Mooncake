#include "ha/oplog/batch_oplog_pruning_worker.h"

#include <algorithm>
#include <exception>

#include <glog/logging.h>

#include "ha/oplog/oplog_test_failpoint.h"
#include "metrics/ha_metrics.h"

namespace mooncake {
namespace {

using Clock = std::chrono::steady_clock;
constexpr auto kIdlePollInterval = std::chrono::seconds(10);
constexpr auto kErrorRetryInterval = std::chrono::seconds(1);

// Protects g_pruner_runtime.
std::mutex g_pruner_runtime_mutex;
BatchOpLogPrunerRuntime g_pruner_runtime;

void CollectBatchOpLogPrunerRuntime(
    store::metrics::MetricCollector& collector) {
    const auto pruner = GetBatchOpLogPrunerRuntime();
    const uint64_t floor_lag =
        pruner.observed_floor_batch_id > pruner.cursor_batch_id
            ? pruner.observed_floor_batch_id - pruner.cursor_batch_id
            : 0;
    collector.EmitGauge("mooncake_ha_batch_oplog_pruner_active",
                        "Whether the batch OpLog pruner worker is active", {},
                        pruner.active ? 1 : 0);
    collector.EmitGauge("mooncake_ha_batch_oplog_pruner_cursor_batch_id",
                        "Latest batch OpLog batch ID pruned by the worker", {},
                        static_cast<int64_t>(pruner.cursor_batch_id));
    collector.EmitGauge(
        "mooncake_ha_batch_oplog_pruner_floor_lag_batch_ids",
        "Batch IDs between the observed compaction floor and pruner cursor", {},
        static_cast<int64_t>(floor_lag));
    collector.EmitCounter("mooncake_ha_batch_oplog_pruner_chunks_deleted_total",
                          "Total batch OpLog pruning chunks deleted", {},
                          static_cast<int64_t>(pruner.chunks_deleted_total));
    collector.EmitCounter(
        "mooncake_ha_batch_oplog_pruner_batch_ids_advanced_total",
        "Total batch OpLog batch IDs pruned", {},
        static_cast<int64_t>(pruner.batch_ids_advanced_total));
    collector.EmitCounter("mooncake_ha_batch_oplog_pruner_errors_total",
                          "Total batch OpLog pruner errors", {},
                          static_cast<int64_t>(pruner.errors_total));
}

store::metrics::CallbackCollectable g_pruner_runtime_collectable(
    store::metrics::Registry::Default(), CollectBatchOpLogPrunerRuntime);

}  // namespace

void ResetBatchOpLogPrunerRuntime() {
    std::lock_guard<std::mutex> lock(g_pruner_runtime_mutex);
    g_pruner_runtime = {};
}

void UpdateBatchOpLogPrunerState(bool active, uint64_t cursor_batch_id,
                                 uint64_t observed_floor_batch_id) {
    std::lock_guard<std::mutex> lock(g_pruner_runtime_mutex);
    g_pruner_runtime.active = active;
    g_pruner_runtime.cursor_batch_id = cursor_batch_id;
    g_pruner_runtime.observed_floor_batch_id = observed_floor_batch_id;
}

void IncBatchOpLogPrunerChunksDeleted(uint64_t count) {
    std::lock_guard<std::mutex> lock(g_pruner_runtime_mutex);
    g_pruner_runtime.chunks_deleted_total += count;
}

void IncBatchOpLogPrunerBatchIdsAdvanced(uint64_t count) {
    std::lock_guard<std::mutex> lock(g_pruner_runtime_mutex);
    g_pruner_runtime.batch_ids_advanced_total += count;
}

void IncBatchOpLogPrunerErrors(uint64_t count) {
    std::lock_guard<std::mutex> lock(g_pruner_runtime_mutex);
    g_pruner_runtime.errors_total += count;
}

BatchOpLogPrunerRuntime GetBatchOpLogPrunerRuntime() {
    std::lock_guard<std::mutex> lock(g_pruner_runtime_mutex);
    return g_pruner_runtime;
}

BatchOpLogPruningWorker::BatchOpLogPruningWorker(
    OpLogBatchStorage& storage, uint64_t chunk_batch_count,
    uint64_t max_batches_per_second)
    : storage_(storage),
      chunk_batch_count_(chunk_batch_count),
      max_batches_per_second_(max_batches_per_second) {}

BatchOpLogPruningWorker::~BatchOpLogPruningWorker() { Stop(); }

ErrorCode BatchOpLogPruningWorker::Start() {
    if (chunk_batch_count_ == 0 || max_batches_per_second_ == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::lock_guard lifecycle_lock(lifecycle_mutex_);
    if (worker_thread_.joinable()) return ErrorCode::OK;
    stop_requested_.store(false);
    ResetBatchOpLogPrunerRuntime();
    std::lock_guard cycle_lock(cycle_mutex_);
    UpdateBatchOpLogPrunerState(true, cursor_, target_floor_.value_or(0));
    try {
        worker_thread_ =
            std::thread(&BatchOpLogPruningWorker::WorkerLoop, this);
    } catch (const std::exception&) {
        UpdateBatchOpLogPrunerState(false, cursor_, target_floor_.value_or(0));
        stop_requested_.store(true);
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode BatchOpLogPruningWorker::RunOneChunk(bool& deleted_chunk) {
    std::lock_guard cycle_lock(cycle_mutex_);
    uint64_t batches_advanced = 0;
    Clock::duration delete_duration{};
    const ErrorCode error =
        RunOneChunkLocked(batches_advanced, delete_duration);
    deleted_chunk = batches_advanced != 0;
    return error;
}

void BatchOpLogPruningWorker::RequestStop() {
    {
        std::lock_guard wait_lock(wait_mutex_);
        stop_requested_.store(true, std::memory_order_release);
    }
    wait_condition_.notify_all();
}

void BatchOpLogPruningWorker::Stop() {
    RequestStop();
    std::lock_guard lifecycle_lock(lifecycle_mutex_);
    if (worker_thread_.joinable()) worker_thread_.join();
    std::lock_guard cycle_lock(cycle_mutex_);
    UpdateBatchOpLogPrunerState(false, cursor_, target_floor_.value_or(0));
}

Clock::duration BatchOpLogPruningWorker::ComputePacingDelay(
    uint64_t batches_advanced, Clock::duration delete_duration) const {
    const std::chrono::duration<double> target_seconds(
        static_cast<double>(batches_advanced) /
        static_cast<double>(max_batches_per_second_));
    if (target_seconds >=
        std::chrono::duration<double>(Clock::duration::max())) {
        return Clock::duration::max();
    }
    const auto target =
        std::chrono::duration_cast<Clock::duration>(target_seconds);
    return delete_duration >= target ? Clock::duration::zero()
                                     : target - delete_duration;
}

ErrorCode BatchOpLogPruningWorker::RunOneChunkLocked(
    uint64_t& batches_advanced, Clock::duration& delete_duration) {
    batches_advanced = 0;
    delete_duration = Clock::duration::zero();
    if (chunk_batch_count_ == 0 || max_batches_per_second_ == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const ErrorCode refresh_error = RefreshFloor();
    if (refresh_error != ErrorCode::OK || !target_floor_.has_value()) {
        return refresh_error;
    }
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (cursor_ >= *target_floor_) return ErrorCode::OK;

    const uint64_t count =
        std::min(chunk_batch_count_, *target_floor_ - cursor_);
    const uint64_t first_id = cursor_ + 1;
    const uint64_t last_id = cursor_ + count;
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto started = Clock::now();
    const ErrorCode error = storage_.DeleteBatchesInRange(first_id, last_id);
    delete_duration = Clock::now() - started;
    if (error != ErrorCode::OK) {
        IncBatchOpLogPrunerErrors();
        return error;
    }

    cursor_ = last_id;
    batches_advanced = count;
    IncBatchOpLogPrunerChunksDeleted();
    IncBatchOpLogPrunerBatchIdsAdvanced(count);
    UpdateBatchOpLogPrunerState(true, cursor_, target_floor_.value_or(0));
    if (cursor_ == *target_floor_ && !stop_requested_.load()) {
        return RefreshFloor();
    }
    return ErrorCode::OK;
}

ErrorCode BatchOpLogPruningWorker::RefreshFloor() {
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    uint64_t floor = 0;
    const ErrorCode error = storage_.ReadCompactionFloor(floor);
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST) {
        UpdateBatchOpLogPrunerState(true, cursor_, target_floor_.value_or(0));
        return ErrorCode::OK;
    }
    if (error != ErrorCode::OK) {
        IncBatchOpLogPrunerErrors();
        return error;
    }
    if (!cursor_initialized_) return RecoverCursor(floor);
    if (!target_floor_.has_value() || floor > *target_floor_) {
        target_floor_ = floor;
    }
    UpdateBatchOpLogPrunerState(true, cursor_, target_floor_.value_or(0));
    return ErrorCode::OK;
}

ErrorCode BatchOpLogPruningWorker::RecoverCursor(uint64_t floor) {
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    std::optional<uint64_t> oldest_batch_id;
    const ErrorCode error = storage_.FindOldestBatchId(oldest_batch_id);
    if (stop_requested_.load(std::memory_order_acquire)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (error != ErrorCode::OK) {
        IncBatchOpLogPrunerErrors();
        return error;
    }
    uint64_t recovered_cursor = floor;
    if (oldest_batch_id.has_value()) {
        if (*oldest_batch_id == 0) {
            IncBatchOpLogPrunerErrors();
            return ErrorCode::INTERNAL_ERROR;
        }
        if (*oldest_batch_id <= floor) recovered_cursor = *oldest_batch_id - 1;
    }
    cursor_ = recovered_cursor;
    target_floor_ = floor;
    cursor_initialized_ = true;
    UpdateBatchOpLogPrunerState(true, cursor_, floor);
    return ErrorCode::OK;
}

bool BatchOpLogPruningWorker::HasPendingWork() const {
    return cursor_initialized_ && target_floor_.has_value() &&
           cursor_ < *target_floor_;
}

bool BatchOpLogPruningWorker::WaitFor(Clock::duration duration,
                                      WaitState state) {
    wait_state_.store(state);
    std::unique_lock wait_lock(wait_mutex_);
    // A saturated relative duration can overflow when wait_for adds now().
    // Wait in bounded steps without constructing an overflowing deadline.
    while (duration > Clock::duration::zero() && !stop_requested_.load()) {
        const auto step =
            std::min(duration, Clock::duration(std::chrono::hours(24)));
        const auto began = Clock::now();
        wait_condition_.wait_for(wait_lock, step,
                                 [this] { return stop_requested_.load(); });
        const auto elapsed = Clock::now() - began;
        duration =
            elapsed >= duration ? Clock::duration::zero() : duration - elapsed;
    }
    wait_state_.store(WaitState::kNone);
    return !stop_requested_.load();
}

void BatchOpLogPruningWorker::WorkerLoop() {
    bool retry_cycle_immediately = true;
    while (!stop_requested_.load()) {
        bool pending = false;
        {
            std::lock_guard cycle_lock(cycle_mutex_);
            pending = HasPendingWork();
        }
        if (!pending && !retry_cycle_immediately &&
            !WaitFor(kIdlePollInterval, WaitState::kIdlePoll)) {
            break;
        }
        retry_cycle_immediately = false;

        uint64_t batches_advanced = 0;
        Clock::duration delete_duration{};
        ErrorCode error = ErrorCode::OK;
        {
            std::lock_guard cycle_lock(cycle_mutex_);
            error = RunOneChunkLocked(batches_advanced, delete_duration);
        }
        if (stop_requested_.load()) break;
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "Batch OpLog pruning worker chunk failed: "
                       << toString(error) << "; retrying";
            Clock::duration delay = kErrorRetryInterval;
            if (batches_advanced != 0) {
                delay = std::max(delay, ComputePacingDelay(batches_advanced,
                                                           delete_duration));
            }
            if (!WaitFor(delay, WaitState::kErrorRetry)) break;
            retry_cycle_immediately = true;
        } else if (batches_advanced != 0) {
            const auto delay =
                ComputePacingDelay(batches_advanced, delete_duration);
            if (delay > Clock::duration::zero() &&
                !WaitFor(delay, WaitState::kPacing)) {
                break;
            }
        }
    }
    TestFailPoint::Wait("batch_oplog_pruner_before_exit");
}

}  // namespace mooncake
