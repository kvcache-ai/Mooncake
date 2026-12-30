#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "common/noncopyable.h"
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

class OpLogBatchStandbyReader : private NonMovable {
   public:
    // Preferred constructor: borrows a preconfigured OpLogBatchStorage whose
    // lifetime strictly encloses this reader, keeping storage details (such as
    // external object stores) decoupled from standby replication logic.
    OpLogBatchStandbyReader(OpLogBatchStorage& storage, OpLogApplier& applier);

    // Convenience constructor for pure KV-backed standby readers.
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
    std::unique_ptr<OpLogBatchStorage> owned_storage_;
    OpLogBatchStorage& storage_;
    OpLogApplier& applier_;
    bool batch_format_seen_{false};
    std::optional<DurablePrefix> last_observed_prefix_;
    std::optional<DurablePrefix> last_applied_durable_prefix_;
    std::optional<uint64_t> last_scanned_batch_last_seq_;
    uint64_t last_applied_batch_id_{0};
    bool require_complete_history_{false};
};

}  // namespace mooncake
