// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Regression tests for the BarexTransport submit-failure completion
// accounting (#6088 review): a request whose prefix was posted before the
// tail was abandoned must settle as FAILED, not as COMPLETED with a short
// byte count. The tests drive the real Slice / TransferTask / BatchDesc
// completion state machine; no NIC or accl_barex SDK is involved.

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

#include "transport/barex_transport/barex_completion.h"

namespace mooncake {
namespace barex {
namespace {

class CompletionFixture {
   public:
    CompletionFixture() {
        batch_.id = reinterpret_cast<Transport::BatchID>(&batch_);
        batch_.batch_size = 1;
        batch_.task_list.resize(1);
        task_ = &batch_.task_list[0];
        task_->batch_id = batch_.id;
    }

    Transport::TransferTask *task() { return task_; }
    Transport::BatchDesc &batch() { return batch_; }

    // Queue `count` slices the way submitTransferTask does, then complete them
    // the way the CQ worker would after the watermark flush posted them.
    void postAndComplete(size_t count, size_t bytes) {
        for (size_t i = 0; i < count; ++i) {
            auto *slice = new Transport::Slice();
            slice->task = task_;
            slice->length = bytes;
            slice->ts = 0;
            task_->slice_list.push_back(slice);
            task_->total_bytes += bytes;
            __atomic_add_fetch(&task_->slice_count, 1, __ATOMIC_ACQ_REL);
            slice->markSuccess();
        }
    }

    // Same decision getTransferStatus makes for this task.
    Transport::TransferStatusEnum settledStatus() {
        return evaluateTaskCompletion(
            __atomic_load_n(&task_->slice_count, __ATOMIC_ACQUIRE),
            __atomic_load_n(&task_->success_slice_count, __ATOMIC_ACQUIRE),
            __atomic_load_n(&task_->failed_slice_count, __ATOMIC_ACQUIRE),
            (__atomic_load_n(&task_->completion_state, __ATOMIC_ACQUIRE) &
             Transport::Slice::kCompletionSealBit) != 0);
    }

   private:
    Transport::BatchDesc batch_;
    Transport::TransferTask *task_ = nullptr;
};

// Prefix posted and completed, then planning gives up on the tail. Without
// the extra failed unit the prefix alone satisfies success == slice_count and
// the seal publishes COMPLETED.
TEST(BarexCompletionTest, AbandonedTailAfterPostedPrefixSettlesFailed) {
    CompletionFixture f;
    auto *task = f.task();
    Transport::Slice::unsealTaskSubmission(task);

    f.postAndComplete(4, 64 * 1024);
    // Nothing is settled while submission is still unsealed.
    EXPECT_EQ(f.settledStatus(), Transport::TransferStatusEnum::WAITING);
    // The phantom success the tail charge prevents: all counted slices already
    // succeeded.
    EXPECT_EQ(__atomic_load_n(&task->success_slice_count, __ATOMIC_ACQUIRE),
              __atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE));

    EXPECT_TRUE(chargeAbandonedTail(task));
    // submitTransferTask seals on scope exit, including its error paths.
    Transport::Slice::sealTaskSubmission(task);

    EXPECT_EQ(__atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE), 5u);
    EXPECT_EQ(__atomic_load_n(&task->success_slice_count, __ATOMIC_ACQUIRE),
              4u);
    EXPECT_EQ(__atomic_load_n(&task->failed_slice_count, __ATOMIC_ACQUIRE),
              1u);
    EXPECT_TRUE(f.batch().has_failure.load(std::memory_order_acquire));
    EXPECT_TRUE(task->completion_published);
    EXPECT_EQ(
        f.batch().finished_task_count.load(std::memory_order_acquire), 1u);
    EXPECT_EQ(f.settledStatus(), Transport::TransferStatusEnum::FAILED);
}

// A task that was abandoned before any slice could be queued must be charged
// exactly once by the unplanned path: 0 of 0 slices would otherwise seal as
// COMPLETED.
TEST(BarexCompletionTest, UnplannedTaskIsChargedOnceAndSettlesFailed) {
    CompletionFixture f;
    auto *task = f.task();
    Transport::Slice::unsealTaskSubmission(task);

    EXPECT_TRUE(chargeUnplannedTask(task));
    // A later pass over the same task must not double charge it.
    EXPECT_FALSE(chargeUnplannedTask(task));
    Transport::Slice::sealTaskSubmission(task);

    EXPECT_EQ(__atomic_load_n(&task->slice_count, __ATOMIC_ACQUIRE), 1u);
    EXPECT_EQ(__atomic_load_n(&task->failed_slice_count, __ATOMIC_ACQUIRE),
              1u);
    EXPECT_TRUE(f.batch().has_failure.load(std::memory_order_acquire));
    EXPECT_EQ(f.settledStatus(), Transport::TransferStatusEnum::FAILED);
}

// An abandoned tail with no queued prefix has nothing to compensate; it must
// be left to the unplanned path so no unit is charged twice.
TEST(BarexCompletionTest, AbandonedTailChargeSkipsUnplannedTask) {
    CompletionFixture f;
    EXPECT_FALSE(chargeAbandonedTail(f.task()));
    EXPECT_EQ(__atomic_load_n(&f.task()->slice_count, __ATOMIC_ACQUIRE), 0u);
    EXPECT_FALSE(f.batch().has_failure.load(std::memory_order_acquire));
}

// The status predicate only settles sealed, fully counted tasks.
TEST(BarexCompletionTest, StatusRequiresSealAndFullCount) {
    EXPECT_EQ(evaluateTaskCompletion(4, 4, 0, false),
              Transport::TransferStatusEnum::WAITING);
    EXPECT_EQ(evaluateTaskCompletion(4, 3, 0, true),
              Transport::TransferStatusEnum::WAITING);
    EXPECT_EQ(evaluateTaskCompletion(4, 4, 0, true),
              Transport::TransferStatusEnum::COMPLETED);
    EXPECT_EQ(evaluateTaskCompletion(5, 4, 1, true),
              Transport::TransferStatusEnum::FAILED);
}

}  // namespace
}  // namespace barex
}  // namespace mooncake
