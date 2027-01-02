#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_coordinator.h"

#include <algorithm>
#include <chrono>
#include <exception>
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
#include "ha_metric_manager.h"

namespace mooncake {
namespace {

using Skip = HAMetricManager::SnapshotSkipReason;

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
            HAMetricManager::instance().update_snapshot_runtime(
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
    HAMetricManager::instance().reset_snapshot_runtime(true);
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
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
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
            HAMetricManager::instance().update_snapshot_runtime(
                [&](auto& metrics) {
                    (latest ? metrics.latest_created_at_ms
                            : metrics.fallback_created_at_ms) = std::nullopt;
                    (latest ? metrics.latest_batch : metrics.fallback_batch) =
                        0;
                });
            continue;
        }
        if (get_error != ErrorCode::OK) {
            error = get_error;
            return std::nullopt;
        }
        auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(value);
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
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
    HAMetricManager::instance().record_snapshot_skip(promoting ? Skip::Promotion
                                                               : Skip::Stopped);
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
                HAMetricManager::instance().record_snapshot_skip(Skip::CatchUp);
                return ErrorCode::OK;
            }
            catch_up_target_.reset();
            HAMetricManager::instance().update_snapshot_runtime(
                [](auto& metrics) {
                    metrics.catch_up_target_batch = 0;
                    metrics.catch_up_target_sequence = 0;
                });
        }
        attempt_in_flight_ = true;
    }

    HAMetricManager::instance().record_snapshot_skip(Skip::None);
    const auto schedule_started_at = Clock::now();
    ErrorCode immediate_result = ErrorCode::OK;
    auto job =
        RunPhase2Stage(view, &cancelled, schedule_started_at, immediate_result);
    if (!job) {
        HAMetricManager::instance().record_snapshot_operation(
            HAMetricManager::SnapshotOperation::Schedule,
            static_cast<int64_t>(immediate_result), schedule_started_at);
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
            HAMetricManager::instance().record_snapshot_skip(Skip::Stopped);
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
            HAMetricManager::instance().record_snapshot_skip(Skip::InFlight);
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (stop_requested_) {
            HAMetricManager::instance().record_snapshot_skip(Skip::Stopped);
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (next_eligible_check_ && Now() < *next_eligible_check_) {
            HAMetricManager::instance().record_snapshot_skip(Skip::Interval);
            return ErrorCode::OK;
        }
        if (promotion_requested_) {
            HAMetricManager::instance().record_snapshot_skip(Skip::Promotion);
            return ErrorCode::OK;
        }
        if (catch_up_target_) {
            if (!IsAtOrAfter(view.applied_prefix, *catch_up_target_)) {
                HAMetricManager::instance().record_snapshot_skip(Skip::CatchUp);
                return ErrorCode::OK;
            }
            catch_up_target_.reset();
            HAMetricManager::instance().update_snapshot_runtime(
                [](auto& metrics) {
                    metrics.catch_up_target_batch = 0;
                    metrics.catch_up_target_sequence = 0;
                });
        }
        attempt_in_flight_ = true;
    }

    HAMetricManager::instance().record_snapshot_skip(Skip::None);
    const auto schedule_started_at = Clock::now();
    ErrorCode immediate_result = ErrorCode::OK;
    auto job = RunPhase2Stage(view, /*cancelled=*/nullptr, schedule_started_at,
                              immediate_result);
    if (!job) {
        HAMetricManager::instance().record_snapshot_operation(
            HAMetricManager::SnapshotOperation::Schedule,
            static_cast<int64_t>(immediate_result), schedule_started_at);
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
            HAMetricManager::instance().record_snapshot_skip(Skip::NoNewBatch);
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
            HAMetricManager::instance().record_snapshot_skip(Skip::LeaseBusy);
            FinishAttempt(ErrorCode::OK, false);
            return std::nullopt;
        }
        const ErrorCode lease_error =
            lease->IsHeld() ? ErrorCode::OK : lease->Acquire();
        if (lease_error != ErrorCode::OK) {
            if (lease_error == ErrorCode::ETCD_TRANSACTION_FAIL) {
                HAMetricManager::instance().record_snapshot_skip(
                    Skip::LeaseBusy);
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
                HAMetricManager::instance().record_snapshot_skip(
                    Skip::NoNewBatch);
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
        };
        source.segments =
            view.segment_registry.GetAllSegments(&source.segment_history);

        active_candidate_prefix = artifact_prefix;
        const auto stage_start = std::chrono::steady_clock::now();
        BatchOpLogSnapshotWriter writer(object_store_);
        auto staged =
            writer.Stage(source, config_.snapshot_root, snapshot_id,
                         config_.chunk_object_count, CurrentTimeMs(),
                         BatchOpLogStageOptions{.is_cancelled = is_cancelled,
                                                .cleanup_on_failure = false});
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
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
            HAMetricManager::instance().record_snapshot_operation(
                HAMetricManager::SnapshotOperation::Schedule, error,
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
            HAMetricManager::instance().record_snapshot_skip(Skip::Stopped);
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
            HAMetricManager::SnapshotOperationTimer timer(
                HAMetricManager::SnapshotOperation::Publish);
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
            HAMetricManager::instance().update_snapshot_runtime(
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
