#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include "ha/oplog/oplog_batch_config.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "types.h"

namespace mooncake {

class HaKvBackend;
class OpLogApplier;

enum class OpLogBatchStandbyPollDisposition {
    OK,
    // Durable prefix is ahead, but the serializable batch Range is not yet.
    WAITING_FOR_SUFFIX,
    RETRYABLE,
    REBOOTSTRAP_REQUIRED,
    FATAL,
};

enum class OpLogBatchStandbyReadMode {
    SERIALIZABLE,
    // Used to verify that a reported suffix gap is not follower lag.
    LINEARIZABLE,
};

struct OpLogBatchStandbyPollResult {
    OpLogBatchStandbyPollDisposition disposition{
        OpLogBatchStandbyPollDisposition::OK};
    ErrorCode error{ErrorCode::OK};
    bool durable_prefix_present{false};
    size_t applied_entries{0};
    // Complete batches processed in this poll, including before a later error.
    size_t applied_batches{0};
    // The final range hit its page limit before reaching the durable prefix.
    // Accumulated progress across a compaction retry does not imply more pages.
    bool has_more_pages{false};
    DurablePrefix durable_prefix{};
    uint64_t compaction_floor{0};
};

// Tracks serializable follower suffix lag across paginated polls and escalates
// to LINEARIZABLE reads once waiting exceeds the caller's threshold.
class OpLogBatchSuffixWaitTracker {
   public:
    OpLogBatchStandbyReadMode SelectReadMode(
        std::chrono::steady_clock::time_point now,
        std::chrono::milliseconds linearizable_after) const {
        if (waiting_since_ && now - *waiting_since_ >= linearizable_after) {
            return OpLogBatchStandbyReadMode::LINEARIZABLE;
        }
        return OpLogBatchStandbyReadMode::SERIALIZABLE;
    }

    void Observe(const OpLogBatchStandbyPollResult& result,
                 std::chrono::steady_clock::time_point now) {
        if (result.disposition ==
            OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
            if (!waiting_since_) {
                waiting_since_ = now;
            }
        } else if (result.error == ErrorCode::OK && !result.has_more_pages) {
            waiting_since_.reset();
        }
    }

    std::optional<std::chrono::steady_clock::time_point> WaitingSince() const {
        return waiting_since_;
    }

    void Reset() { waiting_since_.reset(); }

   private:
    std::optional<std::chrono::steady_clock::time_point> waiting_since_;
};

class OpLogBatchStandbyReader {
   public:
    OpLogBatchStandbyReader(std::string cluster_id, HaKvBackend& backend,
                            OpLogApplier& applier);

    OpLogBatchStandbyPollResult PollOnce(
        size_t max_batches = kDefaultOpLogStandbyMaxBatchesPerPoll,
        OpLogBatchStandbyReadMode read_mode =
            OpLogBatchStandbyReadMode::SERIALIZABLE);
    // Seed the reader after a materialized snapshot. The next poll starts at
    // cursor.batch_id + 1 and validates the complete suffix.
    ErrorCode SetBaselineCursor(const DurablePrefix& cursor);
    ErrorCode ReadProducerView(ViewVersionId& producer_view_version) const {
        return storage_.ReadProducerView(producer_view_version);
    }
    std::optional<DurablePrefix> GetLastAppliedDurablePrefix() const {
        return last_applied_durable_prefix_;
    }

   private:
    OpLogBatchStandbyPollResult PollBatches(
        size_t max_batches, uint64_t floor,
        OpLogBatchStandbyReadMode read_mode);
    OpLogBatchStorage storage_;
    OpLogApplier& applier_;
    bool batch_format_seen_{false};
    std::optional<DurablePrefix> last_observed_prefix_;
    std::optional<DurablePrefix> last_applied_durable_prefix_;
    std::optional<uint64_t> last_scanned_batch_last_seq_;
    uint64_t last_applied_batch_id_{0};
    bool require_complete_history_{false};
};

}  // namespace mooncake
