#include "ha/oplog/oplog_batch_standby_reader.h"

#include <utility>
#include <vector>

#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_test_failpoint.h"

namespace mooncake {

namespace {

bool IsRetryableBackendError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED;
}

void SetPollError(OpLogBatchStandbyPollResult& result, ErrorCode error,
                  bool retryable) {
    result.error = error;
    result.disposition = retryable ? OpLogBatchStandbyPollDisposition::RETRYABLE
                                   : OpLogBatchStandbyPollDisposition::FATAL;
}

}  // namespace

OpLogBatchStandbyReader::OpLogBatchStandbyReader(std::string cluster_id,
                                                 HaKvBackend& backend,
                                                 OpLogApplier& applier)
    : storage_(std::move(cluster_id), backend),
      applier_(applier),
      namespace_gate_required_(backend.RequiresNamespaceGate()),
      batch_format_seen_(namespace_gate_required_),
      require_complete_history_(namespace_gate_required_) {}

ErrorCode OpLogBatchStandbyReader::SetBaselineCursor(
    const DurablePrefix& cursor) {
    if ((cursor.batch_id == 0) != (cursor.last_seq == 0)) {
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    const uint64_t expected = applier_.GetExpectedSequenceId();
    if (expected == 0 || IsSequenceOlder(expected - 1, cursor.last_seq)) {
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    batch_format_seen_ = true;
    require_complete_history_ = cursor.batch_id == 0;
    last_observed_prefix_ = cursor;
    last_applied_durable_prefix_ = cursor;
    last_applied_batch_id_ = cursor.batch_id;
    last_scanned_batch_last_seq_ =
        cursor.batch_id == 0 ? std::nullopt
                             : std::optional<uint64_t>(cursor.last_seq);
    return ErrorCode::OK;
}

OpLogBatchStandbyPollResult OpLogBatchStandbyReader::PollOnce(
    size_t max_batches, OpLogBatchStandbyReadMode read_mode) {
    OpLogBatchStandbyPollResult result;
    uint64_t floor = 0;
    ErrorCode err = storage_.ReadCompactionFloor(floor);
    if (namespace_gate_required_ && err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
        return result;
    }
    if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        SetPollError(result, err, IsRetryableBackendError(err));
        return result;
    }
    if (namespace_gate_required_) {
        ViewVersionId producer_view = 0;
        const auto view_error = storage_.ReadProducerView(producer_view);
        if (view_error != ErrorCode::OK) {
            SetPollError(result,
                         view_error == ErrorCode::ETCD_KEY_NOT_EXIST
                             ? ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
                             : view_error,
                         IsRetryableBackendError(view_error));
            return result;
        }
    }
    if (err == ErrorCode::OK && last_applied_batch_id_ < floor) {
        result.compaction_floor = floor;
        result.disposition =
            OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED;
        result.error = ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        return result;
    }
    result = PollBatches(max_batches, floor, read_mode);
    if (result.disposition == OpLogBatchStandbyPollDisposition::FATAL) {
        // Pruning may advance after the initial floor read. Classify missing
        // history against the current floor before declaring corruption.
        uint64_t current_floor = 0;
        err = storage_.ReadCompactionFloor(current_floor);
        if (err == ErrorCode::OK && last_applied_batch_id_ < current_floor) {
            result.compaction_floor = current_floor;
            result.disposition =
                OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED;
            result.error = ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        } else if (err == ErrorCode::OK && current_floor > floor &&
                   current_floor == last_applied_batch_id_) {
            const auto applied_batches = result.applied_batches;
            result = PollBatches(max_batches, current_floor, read_mode);
            result.applied_batches += applied_batches;
        } else if (err != ErrorCode::OK &&
                   (namespace_gate_required_ ||
                    err != ErrorCode::ETCD_KEY_NOT_EXIST)) {
            SetPollError(result, err, IsRetryableBackendError(err));
        }
    }
    return result;
}

OpLogBatchStandbyPollResult OpLogBatchStandbyReader::PollBatches(
    size_t max_batches, uint64_t floor, OpLogBatchStandbyReadMode read_mode) {
    OpLogBatchStandbyPollResult result;
    result.compaction_floor = floor;
    DurablePrefix prefix;
    auto err = storage_.ReadDurablePrefix(prefix);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        if (batch_format_seen_) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
        }
        return result;
    }
    if (err != ErrorCode::OK) {
        SetPollError(result, err, IsRetryableBackendError(err));
        return result;
    }
    batch_format_seen_ = true;
    result.durable_prefix_present = true;
    result.durable_prefix = prefix;

    if (last_observed_prefix_ &&
        (prefix.batch_id < last_observed_prefix_->batch_id ||
         prefix.last_seq < last_observed_prefix_->last_seq ||
         (prefix.batch_id == last_observed_prefix_->batch_id &&
          prefix.last_seq != last_observed_prefix_->last_seq) ||
         (prefix.batch_id > last_observed_prefix_->batch_id &&
          prefix.last_seq == last_observed_prefix_->last_seq))) {
        SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
        return result;
    }

    if (prefix.batch_id == 0) {
        last_observed_prefix_ = prefix;
        if (prefix.last_seq != 0) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
        } else if (applier_.GetExpectedSequenceId() == 1) {
            last_applied_durable_prefix_ = prefix;
        }
        return result;
    }

    // A proven cursor needs no historical batch read: its batch may have
    // been pruned when the floor equals the durable prefix.
    if (floor == prefix.batch_id && prefix.batch_id == last_applied_batch_id_ &&
        last_scanned_batch_last_seq_ == prefix.last_seq &&
        applier_.GetExpectedSequenceId() > 0 &&
        applier_.GetExpectedSequenceId() - 1 == prefix.last_seq) {
        last_observed_prefix_ = prefix;
        last_applied_durable_prefix_ = prefix;
        return result;
    }

    last_observed_prefix_ = prefix;
    if (prefix.batch_id <= last_applied_batch_id_) {
        TestFailPoint::Wait("standby_prefix_read_before_batch");
        if (prefix.batch_id != last_applied_batch_id_ ||
            last_scanned_batch_last_seq_ != prefix.last_seq) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
            return result;
        }
        const uint64_t expected = applier_.GetExpectedSequenceId();
        if (prefix.batch_id == last_applied_batch_id_ &&
            last_scanned_batch_last_seq_ == prefix.last_seq && expected > 0 &&
            expected - 1 == prefix.last_seq) {
            last_applied_durable_prefix_ = prefix;
        }
        return result;
    }

    std::vector<OpLogBatchRecord> batches;
    TestFailPoint::Wait("standby_prefix_read_before_batch");
    const bool serializable =
        read_mode == OpLogBatchStandbyReadMode::SERIALIZABLE;
    err = storage_.ReadBatchesAfter(last_applied_batch_id_, max_batches,
                                    batches, serializable);
    if (err != ErrorCode::OK) {
        SetPollError(result, err, IsRetryableBackendError(err));
        return result;
    }
    for (const auto& batch : batches) {
        if (batch.batch_id > prefix.batch_id) {
            // Reached a newer batch before seeing prefix.batch_id; fail closed
            // so PollOnce classifies compaction instead of reporting more
            // pages.
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
            return result;
        }
        // Every batch after this one must contain a higher sequence.
        if (batch.last_seq > prefix.last_seq ||
            (batch.batch_id < prefix.batch_id &&
             batch.last_seq == prefix.last_seq)) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
            return result;
        }
        if (last_applied_batch_id_ == UINT64_MAX ||
            (last_applied_batch_id_ != 0 &&
             batch.batch_id != last_applied_batch_id_ + 1) ||
            (last_applied_batch_id_ == 0 && require_complete_history_ &&
             batch.batch_id != 1)) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
            return result;
        }
        if (batch.batch_id == prefix.batch_id &&
            batch.last_seq != prefix.last_seq) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
            return result;
        }
        const std::optional<uint64_t> expected_first_seq =
            last_scanned_batch_last_seq_
                ? std::optional<uint64_t>(
                      *last_scanned_batch_last_seq_ == UINT64_MAX
                          ? 0
                          : *last_scanned_batch_last_seq_ + 1)
                : (require_complete_history_ ? std::optional<uint64_t>(1)
                                             : std::nullopt);
        if (expected_first_seq && (*expected_first_seq == 0 ||
                                   batch.first_seq != *expected_first_seq)) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
            return result;
        }
        for (const auto& entry : batch.entries) {
            if (entry.sequence_id > prefix.last_seq) {
                break;
            }
            const uint64_t expected = applier_.GetExpectedSequenceId();
            if (IsSequenceOlder(entry.sequence_id, expected)) {
                continue;
            }
            if (IsSequenceNewer(entry.sequence_id, expected)) {
                SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                             false);
                return result;
            }
            if (!applier_.ApplyOpLogEntry(entry)) {
                SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                             false);
                return result;
            }
            ++result.applied_entries;
        }
        ++result.applied_batches;
        last_applied_batch_id_ = batch.batch_id;
        last_scanned_batch_last_seq_ = batch.last_seq;
        last_applied_durable_prefix_ = {
            .batch_id = batch.batch_id,
            .last_seq = batch.last_seq,
        };
        if (last_applied_batch_id_ >= prefix.batch_id) {
            break;
        }
    }
    result.has_more_pages = max_batches != 0 && batches.size() >= max_batches &&
                            last_applied_batch_id_ < prefix.batch_id;
    if (!result.has_more_pages && last_applied_batch_id_ < prefix.batch_id) {
        // A serializable Range can lag the durable prefix. Keep the cursor at
        // the last contiguous batch until another poll observes the suffix.
        if (read_mode == OpLogBatchStandbyReadMode::LINEARIZABLE) {
            SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
        } else {
            result.disposition =
                OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX;
        }
        return result;
    }
    if (!result.has_more_pages &&
        IsSequenceOlderOrEqual(applier_.GetExpectedSequenceId(),
                               prefix.last_seq)) {
        SetPollError(result, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, false);
    } else if (!result.has_more_pages &&
               last_applied_batch_id_ == prefix.batch_id &&
               last_scanned_batch_last_seq_ == prefix.last_seq) {
        const uint64_t expected = applier_.GetExpectedSequenceId();
        if (expected > 0 && expected - 1 == prefix.last_seq) {
            last_applied_durable_prefix_ = prefix;
        }
    }
    return result;
}

}  // namespace mooncake
