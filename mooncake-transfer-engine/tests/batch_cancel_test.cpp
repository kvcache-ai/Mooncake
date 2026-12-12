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

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include <glog/logging.h>

#include "multi_transport.h"
#include "rdma_test_peers.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/rdma_transport/worker_pool.h"

#if defined(__has_feature)
#define MC_HAS_FEATURE(x) __has_feature(x)
#else
#define MC_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || MC_HAS_FEATURE(address_sanitizer) || \
    MC_HAS_FEATURE(leak_sanitizer)
#include <sanitizer/lsan_interface.h>
extern "C" __attribute__((weak, visibility("default"))) const char *
__lsan_default_suppressions() {
    return "leak:libnuma.so\n";
}
#endif

using namespace mooncake;

namespace mooncake {

class WorkerPoolTestPeer {
   public:
    static void stopWorkers(WorkerPool &pool) {
        if (!pool.workers_running_) return;
        pool.workers_running_.store(false);
        pool.cond_var_.notify_all();
        for (auto &entry : pool.worker_thread_) entry.join();
    }

    static size_t failCancelledSlices(WorkerPool &pool,
                                      std::vector<Transport::Slice *> &list) {
        return pool.failCancelledSlices(list);
    }

    static bool shouldRetrySlice(Transport::Slice *slice) {
        return WorkerPool::shouldRetrySlice(slice);
    }

    static void redispatchLocal(WorkerPool &pool,
                                std::vector<Transport::Slice *> &list) {
        pool.redispatch(list, 1, true);
    }

    static uint64_t processedSliceCount(WorkerPool &pool) {
        return pool.processed_slice_count_.load();
    }
};

}  // namespace mooncake

namespace {

struct FakeBatch {
    explicit FakeBatch(size_t slices) {
        desc.id = reinterpret_cast<Transport::BatchID>(&desc);
        desc.batch_size = 1;
        auto &task = desc.task_list.emplace_back();
        task.batch_id = desc.id;
        for (size_t i = 0; i < slices; ++i) {
            auto *slice = new Transport::Slice();
            slice->task = &task;
            slice->status = Transport::Slice::PENDING;
            slice->length = 0;
            slice->rdma.retry_cnt = 0;
            slice->rdma.max_retry_cnt = 9;
            task.slice_list.push_back(slice);
            ++task.slice_count;
        }
    }

    Transport::TransferTask &task() { return desc.task_list.front(); }
    Transport::Slice *slice(size_t i) { return task().slice_list[i]; }
    void cancel() { desc.cancelled.store(true); }

    Transport::BatchDesc desc;
};

TEST(BatchCancelTest, SliceIsCancelledFollowsBatchFlag) {
    FakeBatch batch(1);
    EXPECT_FALSE(Transport::isSliceCancelled(batch.slice(0)));
    batch.cancel();
    EXPECT_TRUE(Transport::isSliceCancelled(batch.slice(0)));
}

TEST(BatchCancelTest, SliceWithoutBatchIsNeverCancelled) {
    EXPECT_FALSE(Transport::isSliceCancelled(nullptr));
    Transport::Slice slice;
    slice.task = nullptr;
    EXPECT_FALSE(Transport::isSliceCancelled(&slice));
    Transport::TransferTask task;
    task.batch_id = 0;
    slice.task = &task;
    EXPECT_FALSE(Transport::isSliceCancelled(&slice));
}

TEST(BatchCancelTest, MultiTransportCancelBatchSetsFlagAndKeepsBusyBatch) {
    std::string name = "local";
    MultiTransport transport(nullptr, name);
    auto batch_id = transport.allocateBatchID(1);
    auto &desc = Transport::toBatchDesc(batch_id);
    auto &task = desc.task_list.emplace_back();
    task.batch_id = batch_id;
    task.slice_count = 1;

    EXPECT_FALSE(desc.cancelled.load());
    EXPECT_FALSE(transport.cancelBatch(0).ok());
    EXPECT_TRUE(transport.cancelBatch(batch_id).ok());
    EXPECT_TRUE(desc.cancelled.load());

    EXPECT_TRUE(transport.freeBatchID(batch_id).IsBatchCleanupDeferred());
    __atomic_store_n(&task.is_finished, true, __ATOMIC_RELEASE);
}

class WorkerPoolCancelTest : public ::testing::Test {
   protected:
    void SetUp() override {
        previous_min_log_level_ = FLAGS_minloglevel;
        FLAGS_minloglevel = google::GLOG_FATAL;
        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        transport_ = std::make_unique<RdmaTransport>();
        RdmaTransportTestPeer::bindMetadata(*transport_, metadata_,
                                            "batch-cancel-test");
        context_ = std::make_unique<RdmaContext>(*transport_, "unused");
        context_->construct();
        worker_pool_ = std::make_unique<WorkerPool>(*context_);
        WorkerPoolTestPeer::stopWorkers(*worker_pool_);
    }

    void TearDown() override {
        worker_pool_.reset();
        context_.reset();
        transport_.reset();
        FLAGS_minloglevel = previous_min_log_level_;
    }

    int previous_min_log_level_ = 0;
    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<RdmaTransport> transport_;
    std::unique_ptr<RdmaContext> context_;
    std::unique_ptr<WorkerPool> worker_pool_;
};

TEST_F(WorkerPoolCancelTest, FailCancelledSlicesDropsOnlyCancelledBatches) {
    FakeBatch live(2);
    FakeBatch cancelled(3);
    cancelled.cancel();
    std::vector<Transport::Slice *> queue = {live.slice(0), cancelled.slice(0),
                                             cancelled.slice(1), live.slice(1),
                                             cancelled.slice(2)};
    const uint64_t processed_before =
        WorkerPoolTestPeer::processedSliceCount(*worker_pool_);

    EXPECT_EQ(WorkerPoolTestPeer::failCancelledSlices(*worker_pool_, queue),
              3u);

    ASSERT_EQ(queue.size(), 2u);
    EXPECT_EQ(queue[0], live.slice(0));
    EXPECT_EQ(queue[1], live.slice(1));
    EXPECT_EQ(static_cast<uint64_t>(cancelled.task().failed_slice_count), 3u);
    EXPECT_EQ(static_cast<uint64_t>(live.task().failed_slice_count), 0u);
    for (size_t i = 0; i < 3; ++i)
        EXPECT_EQ(cancelled.slice(i)->status, Transport::Slice::FAILED);
    EXPECT_EQ(live.slice(0)->status, Transport::Slice::PENDING);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_),
              processed_before + 3);
}

TEST_F(WorkerPoolCancelTest, FailCancelledSlicesKeepsQueueWithoutCancel) {
    FakeBatch live(2);
    std::vector<Transport::Slice *> queue = {live.slice(0), live.slice(1)};
    EXPECT_EQ(WorkerPoolTestPeer::failCancelledSlices(*worker_pool_, queue),
              0u);
    EXPECT_EQ(queue.size(), 2u);
    EXPECT_EQ(static_cast<uint64_t>(live.task().failed_slice_count), 0u);
}

TEST_F(WorkerPoolCancelTest, CancelledSliceIsNotRetried) {
    FakeBatch live(1);
    FakeBatch cancelled(1);
    cancelled.cancel();
    EXPECT_TRUE(WorkerPoolTestPeer::shouldRetrySlice(live.slice(0)));
    EXPECT_FALSE(WorkerPoolTestPeer::shouldRetrySlice(cancelled.slice(0)));
}

TEST_F(WorkerPoolCancelTest, RedispatchFailsCancelledSlices) {
    FakeBatch cancelled(2);
    cancelled.cancel();
    std::vector<Transport::Slice *> list = {cancelled.slice(0),
                                            cancelled.slice(1)};
    WorkerPoolTestPeer::redispatchLocal(*worker_pool_, list);
    EXPECT_EQ(static_cast<uint64_t>(cancelled.task().failed_slice_count), 2u);
}

}  // namespace
