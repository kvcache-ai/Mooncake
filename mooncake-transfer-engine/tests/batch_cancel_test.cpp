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

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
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

    static size_t failLeftoverCancelledSlices(
        WorkerPool &pool, std::vector<Transport::Slice *> &list,
        uint64_t worker_cancel_epoch,
        std::unique_lock<std::mutex> *endpoint_lifecycle_lock = nullptr) {
        return pool.failLeftoverCancelledSlices(list, worker_cancel_epoch,
                                                endpoint_lifecycle_lock);
    }

    static bool shouldRetrySlice(Transport::Slice *slice) {
        return WorkerPool::shouldRetrySlice(slice);
    }

    static void redispatchLocal(WorkerPool &pool,
                                std::vector<Transport::Slice *> &list) {
        pool.redispatch(list, 1, true);
    }

    static void redispatchRemote(WorkerPool &pool,
                                 std::vector<Transport::Slice *> &list) {
        pool.redispatch(list, 0);
    }

    static auto &pending(WorkerPool &pool) {
        return pool.pending_redispatch_.at(0);
    }

    static void pollPending(WorkerPool &pool) {
        pool.performPendingRedispatch(0);
    }

    static uint64_t processedSliceCount(WorkerPool &pool) {
        return pool.processed_slice_count_.load();
    }

    static void enqueueIncoming(WorkerPool &pool, int thread_id,
                                const std::string &path,
                                Transport::Slice *slice) {
        std::lock_guard<std::mutex> lock(
            pool.worker_slice_queue_lock_[thread_id]);
        pool.worker_slice_queue_[thread_id][path].push_back(slice);
    }

    static void enqueueCollective(WorkerPool &pool, int thread_id,
                                  const std::string &path,
                                  Transport::Slice *slice) {
        pool.collective_slice_queue_[thread_id][path].push_back(slice);
    }

    static void performPostSend(WorkerPool &pool, int thread_id) {
        pool.performPostSend(thread_id);
    }

    static uint64_t cleanCancelEpoch(WorkerPool &pool, int thread_id) {
        return pool.collective_slice_cancel_epoch_[thread_id];
    }

    static size_t queuedSliceCount(WorkerPool &pool, int thread_id,
                                   const std::string &path) {
        auto it = pool.collective_slice_queue_[thread_id].find(path);
        return it == pool.collective_slice_queue_[thread_id].end()
                   ? 0u
                   : it->second.size();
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
            auto slice = std::make_unique<Transport::Slice>();
            slice->task = &task;
            slice->status = Transport::Slice::PENDING;
            slice->length = 0;
            slice->target_id = 42;
            slice->rdma.retry_cnt = 0;
            slice->rdma.max_retry_cnt = 9;
            task.slice_list.push_back(slice.get());
            slice.release();  // TransferTask returns it to the slice cache.
            ++task.slice_count;
        }
    }

    Transport::TransferTask &task() { return desc.task_list.front(); }
    Transport::Slice *slice(size_t i) { return task().slice_list[i]; }
    void cancel() { desc.markCancelled(); }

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
    EXPECT_TRUE(transport.cancelBatch(batch_id).ok());
    EXPECT_FALSE(transport.submitTransfer(batch_id, {}).ok());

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
        context_ = std::make_shared<RdmaContext>(*transport_, "unused");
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
    std::shared_ptr<RdmaContext> context_;
    std::unique_ptr<WorkerPool> worker_pool_;
};

TEST_F(WorkerPoolCancelTest, CancelWaitsForAdmittedPost) {
    using namespace std::chrono_literals;
    RdmaTransportTestPeer::addContext(*transport_, context_);
    std::string name = "local";
    MultiTransport multi(nullptr, name);
    auto id = multi.allocateBatchID(1);
    auto &desc = Transport::toBatchDesc(id);
    auto &task = desc.task_list.emplace_back();
    task.batch_id = id;
    task.transport_ = transport_.get();

    auto gate = context_->lockEndpointLifecycle("peer@nic");
    ASSERT_TRUE(gate.owns_lock());
    auto cancel =
        std::async(std::launch::async, [&] { return multi.cancelBatch(id); });
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!desc.cancelled.load() &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_TRUE(desc.cancelled.load());
    EXPECT_EQ(cancel.wait_for(20ms), std::future_status::timeout);
    gate.unlock();
    EXPECT_TRUE(cancel.get().ok());
    EXPECT_TRUE(multi.freeBatchID(id).ok());
}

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

TEST_F(WorkerPoolCancelTest, CancelBeforeRemoteRedispatchSkipsMetadata) {
    FakeBatch batch(1);
    batch.cancel();
    std::vector<Transport::Slice *> slices{batch.slice(0)};
    WorkerPoolTestPeer::redispatchRemote(*worker_pool_, slices);
    EXPECT_TRUE(WorkerPoolTestPeer::pending(*worker_pool_).empty());
    EXPECT_EQ(batch.task().failed_slice_count, 1u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_), 1u);
}

TEST_F(WorkerPoolCancelTest, PendingMetadataOnlyRetainsLiveSlices) {
    FakeBatch first(1), second(1);
    std::vector<Transport::Slice *> slices{first.slice(0), second.slice(0)};
    auto &pool = *worker_pool_;
    WorkerPoolTestPeer::redispatchRemote(pool, slices);
    auto &pending = WorkerPoolTestPeer::pending(pool);
    ASSERT_EQ(pending.size(), 1u);
    std::promise<int> lookup;
    pending.begin()->second.result = lookup.get_future();
    first.cancel();
    WorkerPoolTestPeer::pollPending(pool);
    ASSERT_EQ(pending.size(), 1u);
    EXPECT_EQ(pending.begin()->second.slices,
              std::vector<Transport::Slice *>{second.slice(0)});
    EXPECT_EQ(first.task().failed_slice_count, 1u);
    EXPECT_EQ(second.task().failed_slice_count, 0u);
    second.cancel();
    WorkerPoolTestPeer::pollPending(pool);
    EXPECT_TRUE(pending.empty());
    lookup.set_value(ERR_METADATA);
    WorkerPoolTestPeer::pollPending(pool);
    EXPECT_EQ(second.task().failed_slice_count, 1u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(pool), 2u);
}

TEST_F(WorkerPoolCancelTest,
       CancelEpochAdvancesOncePerCancelAndDropsLateIncoming) {
    const uint64_t epoch_before = Transport::BatchDesc::cancelEpoch();
    FakeBatch cancelled(2);
    cancelled.cancel();
    // Repeated markCancelled() on the same batch is idempotent.
    cancelled.cancel();
    const uint64_t epoch_after = Transport::BatchDesc::cancelEpoch();
    EXPECT_EQ(epoch_after, epoch_before + 1);

    // First performPostSend advances worker clean epoch to epoch_after.
    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    EXPECT_EQ(WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0),
              epoch_after);

    // A late slice from the already-cancelled batch arrives via incoming while
    // cancel_epoch does not advance further: incoming filter must drop it
    // before endpoint lookup (retry_cnt stays 0, unlike endpoint-null
    // fallback).
    WorkerPoolTestPeer::enqueueIncoming(*worker_pool_, 0, "peer@nic",
                                        cancelled.slice(0));
    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    EXPECT_EQ(
        WorkerPoolTestPeer::queuedSliceCount(*worker_pool_, 0, "peer@nic"), 0u);
    EXPECT_EQ(cancelled.slice(0)->status, Transport::Slice::FAILED);
    EXPECT_EQ(cancelled.slice(0)->rdma.retry_cnt, 0u);
    EXPECT_EQ(static_cast<uint64_t>(cancelled.task().failed_slice_count), 1u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_), 1u);
}

TEST_F(WorkerPoolCancelTest, UnrelatedCancelledBatchAdvancesWatermarkOnce) {
    FakeBatch unrelated_cancelled(1);
    unrelated_cancelled.cancel();
    const uint64_t epoch = Transport::BatchDesc::cancelEpoch();

    FakeBatch live(2);
    WorkerPoolTestPeer::enqueueIncoming(*worker_pool_, 0, "peer@nic",
                                        live.slice(0));
    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    EXPECT_EQ(WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0), epoch);
    EXPECT_EQ(static_cast<uint64_t>(live.task().failed_slice_count), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_), 0u);

    // Cancelling live advances cancel_epoch; next performPostSend drops the
    // pending-redispatch slice and the late incoming slice (retry_cnt == 0).
    live.cancel();
    EXPECT_EQ(Transport::BatchDesc::cancelEpoch(), epoch + 1);
    WorkerPoolTestPeer::enqueueIncoming(*worker_pool_, 0, "peer@nic",
                                        live.slice(1));
    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    EXPECT_EQ(WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0),
              epoch + 1);
    EXPECT_EQ(live.slice(0)->status, Transport::Slice::FAILED);
    EXPECT_EQ(live.slice(1)->status, Transport::Slice::FAILED);
    EXPECT_EQ(live.slice(1)->rdma.retry_cnt, 0u);
    EXPECT_EQ(static_cast<uint64_t>(live.task().failed_slice_count), 2u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_), 2u);
}

TEST_F(WorkerPoolCancelTest, EpochAdvanceDropsQueuedPeerSlicesBeforePost) {
    // Sync worker clean epoch first.
    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    const uint64_t epoch = Transport::BatchDesc::cancelEpoch();
    EXPECT_EQ(WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0), epoch);

    // Queue slices for two peers directly in collective_slice_queue_, then
    // cancel only peer A's batch before performPostSend.
    FakeBatch cancelled_peer(1);
    FakeBatch live_peer(1);
    WorkerPoolTestPeer::enqueueCollective(*worker_pool_, 0, "peerA@nic",
                                          cancelled_peer.slice(0));
    WorkerPoolTestPeer::enqueueCollective(*worker_pool_, 0, "peerB@nic",
                                          live_peer.slice(0));
    cancelled_peer.cancel();

    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    EXPECT_EQ(WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0),
              epoch + 1);
    // Peer A slice must be dropped by failCancelledSlices before endpoint
    // lookup / post (retry_cnt == 0), while peer B stays live (not failed).
    EXPECT_EQ(cancelled_peer.slice(0)->status, Transport::Slice::FAILED);
    EXPECT_EQ(cancelled_peer.slice(0)->rdma.retry_cnt, 0u);
    EXPECT_EQ(static_cast<uint64_t>(cancelled_peer.task().failed_slice_count),
              1u);
    EXPECT_EQ(static_cast<uint64_t>(live_peer.task().failed_slice_count), 0u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_), 1u);
}

TEST_F(WorkerPoolCancelTest,
       FailLeftoverCancelledSlicesChecksEpochAndReleasesLock) {
    FakeBatch unrelated(1);
    unrelated.cancel();
    WorkerPoolTestPeer::performPostSend(*worker_pool_, 0);
    const uint64_t initial_epoch =
        WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0);

    FakeBatch live(1);
    FakeBatch cancelled_dc(1);
    FakeBatch cancelled_rc(1);

    // Unchanged epoch short-circuits without scanning or unlocking even when
    // cancelled_batches > 0 and a cancelled slice is present.
    auto lock = context_->lockEndpointLifecycle("peer@nic");
    ASSERT_TRUE(lock.owns_lock());
    std::vector<Transport::Slice *> unchanged = {live.slice(0),
                                                 unrelated.slice(0)};
    EXPECT_EQ(WorkerPoolTestPeer::failLeftoverCancelledSlices(
                  *worker_pool_, unchanged, initial_epoch, &lock),
              0u);
    EXPECT_TRUE(lock.owns_lock());
    EXPECT_EQ(unchanged.size(), 2u);

    // DC path (no lifecycle lock): epoch advance drops cancelled leftovers
    // without advancing the worker watermark.
    std::vector<Transport::Slice *> dc_leftovers = {live.slice(0),
                                                    cancelled_dc.slice(0)};
    cancelled_dc.cancel();
    EXPECT_EQ(WorkerPoolTestPeer::failLeftoverCancelledSlices(
                  *worker_pool_, dc_leftovers, initial_epoch),
              1u);
    EXPECT_EQ(dc_leftovers, std::vector<Transport::Slice *>{live.slice(0)});
    EXPECT_EQ(cancelled_dc.slice(0)->status, Transport::Slice::FAILED);
    EXPECT_EQ(cancelled_dc.slice(0)->rdma.retry_cnt, 0u);
    EXPECT_EQ(WorkerPoolTestPeer::cleanCancelEpoch(*worker_pool_, 0),
              initial_epoch);

    // RC path: unlocks endpoint_lifecycle_lock before failing leftovers.
    std::vector<Transport::Slice *> rc_leftovers = {live.slice(0),
                                                    cancelled_rc.slice(0)};
    cancelled_rc.cancel();
    EXPECT_EQ(WorkerPoolTestPeer::failLeftoverCancelledSlices(
                  *worker_pool_, rc_leftovers, initial_epoch, &lock),
              1u);
    EXPECT_FALSE(lock.owns_lock());
    EXPECT_EQ(rc_leftovers, std::vector<Transport::Slice *>{live.slice(0)});
    EXPECT_EQ(cancelled_rc.slice(0)->status, Transport::Slice::FAILED);
    EXPECT_EQ(cancelled_rc.slice(0)->rdma.retry_cnt, 0u);
    EXPECT_EQ(WorkerPoolTestPeer::processedSliceCount(*worker_pool_), 2u);
}

}  // namespace
