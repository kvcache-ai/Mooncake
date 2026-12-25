#include "ha/oplog/oplog_replicator.h"

#include <glog/logging.h>

#include <algorithm>

#include "ha/oplog/p2p_oplog_applier.h"
#include "ha/ha_metric_manager.h"

namespace mooncake {

OpLogReplicator::OpLogReplicator(OpLogChangeNotifier* notifier,
                                 P2POpLogApplier* applier)
    : notifier_(notifier), applier_(applier) {
    if (notifier_ == nullptr) {
        LOG(FATAL) << "OpLogChangeNotifier cannot be null";
    }
    if (applier_ == nullptr) {
        LOG(FATAL) << "OpLogApplier cannot be null";
    }
}

OpLogReplicator::~OpLogReplicator() { stop(); }

void OpLogReplicator::start() {
    // Backward-compatible: start from the last processed sequence id.
    (void)start_from_sequence_id(last_processed_sequence_id_.load());
}

bool OpLogReplicator::start_from_sequence_id(uint64_t start_seq_id) {
    if (running_.load()) {
        LOG(WARNING) << "OpLogReplicator is already running";
        return true;
    }

    apply_failure_reported_.store(false);

    auto on_entry = [this](const OpLogEntry& entry) {
        if (applier_->apply_op_log_entry(entry)) {
            advance_last_processed_sequence_id_(entry.sequence_id);
        }
        report_apply_failure_if_needed_();
    };

    auto on_error = [this](ErrorCode err) {
        LOG_EVERY_N(ERROR, 100)
            << "OpLogReplicator: notifier failed after sequence_id="
            << last_processed_sequence_id_.load() << ", error=" << err;
        notify_state_event_(err == ErrorCode::OPLOG_TRIMMED
                                ? StandbyEvent::RESYNC_REQUIRED
                                : StandbyEvent::WATCH_BROKEN);
    };

    auto on_maintenance =
        [this](const std::vector<uint64_t>& missing_sequences) {
            applier_->confirm_missing_sequence_ids(missing_sequences);
            applier_->process_pending_entries();
            report_apply_failure_if_needed_();
            const uint64_t expected = applier_->get_expected_sequence_id();
            if (expected > 0) {
                advance_last_processed_sequence_id_(expected - 1);
                const int64_t latest =
                    HAMetricManager::instance().get_oplog_last_sequence_id();
                const int64_t applied = static_cast<int64_t>(expected - 1);
                HAMetricManager::instance().set_oplog_standby_lag(
                    std::max<int64_t>(0, latest - applied));
            }
        };

    ErrorCode err =
        notifier_->start(start_seq_id, on_entry, on_error, on_maintenance);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to start OpLogChangeNotifier, start_sequence_id="
                   << start_seq_id << ", error=" << err;
        return false;
    }

    running_.store(true);
    notify_state_event_(StandbyEvent::WATCH_HEALTHY);
    LOG(INFO) << "OpLogReplicator started from sequence_id=" << start_seq_id;
    return true;
}

void OpLogReplicator::stop() {
    if (!running_.load()) {
        return;
    }

    running_.store(false);
    notifier_->stop();
    LOG(INFO) << "OpLogReplicator stopped";
}

void OpLogReplicator::advance_last_processed_sequence_id_(
    uint64_t sequence_id) {
    uint64_t current = last_processed_sequence_id_.load();
    while (IsSequenceNewer(sequence_id, current) &&
           !last_processed_sequence_id_.compare_exchange_weak(current,
                                                              sequence_id)) {
    }
}

void OpLogReplicator::report_apply_failure_if_needed_() {
    if (applier_->is_healthy() || apply_failure_reported_.exchange(true)) {
        return;
    }
    LOG(ERROR) << "OpLogReplicator: critical apply failure"
               << ", sequence_id=" << applier_->get_failed_sequence_id();
    notify_state_event_(StandbyEvent::FATAL_ERROR);
}

uint64_t OpLogReplicator::get_last_processed_sequence_id() const {
    return last_processed_sequence_id_.load();
}

bool OpLogReplicator::is_healthy() const {
    return running_.load() && notifier_->is_healthy() && applier_->is_healthy();
}

}  // namespace mooncake
