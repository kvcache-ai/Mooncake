#pragma once

#include <memory>

#include <ylt/util/tl/expected.hpp>

#include "common/noncopyable.h"
#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

// RAII handle for one prepared OpLog batch produced in Stage 1 of the write
// pipeline. Commit() persists it in strict batch_id order (idempotent across
// retryable errors). Destruction automatically cleans up any uncommitted
// external payload while preserving already-committed objects.
class OpLogBatchWriteTxn : private NonMovable {
   public:
    virtual ~OpLogBatchWriteTxn() = default;

    virtual ErrorCode Commit(const OpLogBatchRecord& batch,
                             const DurablePrefix& expected_prefix) = 0;
};

// Abstract two-stage batch persistence interface for OrderedOpLogWriter.
// When SupportsParallelPrepare() is true and max_inflight_batches > 1,
// Prepare() runs concurrently across up to max_inflight_batches Stage-1 worker
// threads while Commit() runs strictly in batch_id order on the writer thread.
class OpLogBatchCommitter : private NonMovable {
   public:
    virtual ~OpLogBatchCommitter() = default;

    virtual bool SupportsParallelPrepare() const noexcept { return true; }

    // Stateless, thread-safe Stage 1: encode and (optionally) upload body.
    virtual tl::expected<std::unique_ptr<OpLogBatchWriteTxn>, ErrorCode>
    Prepare(const OpLogBatchRecord& batch) = 0;
};

}  // namespace mooncake
