#pragma once

#include <functional>
#include <memory>
#include <utility>

#include "ha/oplog/oplog_batch_committer.h"

namespace mooncake::test {

using WriteBatchFn =
    std::function<ErrorCode(const OpLogBatchRecord&, const DurablePrefix&)>;

class FnBatchWriteTxn final : public OpLogBatchWriteTxn {
   public:
    explicit FnBatchWriteTxn(const WriteBatchFn& fn) : fn_(fn) {}

    ErrorCode Commit(const OpLogBatchRecord& batch,
                     const DurablePrefix& expected_prefix) override {
        return fn_(batch, expected_prefix);
    }

   private:
    const WriteBatchFn& fn_;
};

class FnBatchCommitter final : public OpLogBatchCommitter {
   public:
    explicit FnBatchCommitter(WriteBatchFn fn) : fn_(std::move(fn)) {}

    bool SupportsParallelPrepare() const noexcept override { return false; }

    tl::expected<std::unique_ptr<OpLogBatchWriteTxn>, ErrorCode> Prepare(
        const OpLogBatchRecord&) override {
        return std::make_unique<FnBatchWriteTxn>(fn_);
    }

   private:
    WriteBatchFn fn_;
};

inline std::unique_ptr<OpLogBatchCommitter> MakeFnCommitter(WriteBatchFn fn) {
    return std::make_unique<FnBatchCommitter>(std::move(fn));
}

}  // namespace mooncake::test
