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

// Unit and fake-verbs tests for RdmaRegistrationLease.

#include <gtest/gtest.h>
#include <sys/mman.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "config.h"
#include "error.h"
#include "memory_location.h"
#include "rdma_test_peers.h"
#include "transport/rdma_transport/rdma_registration_lease.h"
#include "transport/rdma_transport/rdma_slice_pool.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/transport.h"

namespace {
std::atomic<int> registered_regions{0};
std::atomic<int> next_lkey{100};
std::atomic<int> fail_dereg_on_call{0};
ibv_pd test_pd{};

bool cleanup_saw_published_completion = false;
}  // namespace

#undef ibv_reg_mr
extern "C" ibv_mr *ibv_reg_mr(ibv_pd *, void *addr, size_t length, int) {
    auto *mr = new ibv_mr{};
    mr->addr = addr;
    mr->length = length;
    mr->lkey = static_cast<uint32_t>(next_lkey.fetch_add(1));
    mr->rkey = mr->lkey + 1000;
    registered_regions.fetch_add(1);
    return mr;
}

extern "C" ibv_mr *ibv_reg_mr_iova2(ibv_pd *pd, void *addr, size_t length,
                                    uint64_t, unsigned int access) {
    return ibv_reg_mr(pd, addr, length, static_cast<int>(access));
}

extern "C" int ibv_dereg_mr(ibv_mr *mr) {
    int remaining = fail_dereg_on_call.load();
    while (remaining > 0) {
        if (fail_dereg_on_call.compare_exchange_weak(remaining,
                                                     remaining - 1)) {
            if (remaining == 1) return EBUSY;
            break;
        }
    }
    registered_regions.fetch_sub(1);
    delete mr;
    return 0;
}

namespace mooncake {
namespace {

bool waitForDraining(
    const RdmaRegistrationLease &lease,
    std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (lease.isDraining()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return lease.isDraining();
}

TEST(RdmaRegistrationLeaseTest, DrainWaitsForInflightThenKeepsDraining) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_TRUE(lease->tryAcquire());
    EXPECT_EQ(lease->inflight(), 1u);

    std::atomic<int> drain_rc{-1};
    std::thread drainer(
        [&] { drain_rc.store(lease->drain(/*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(*lease));

    EXPECT_FALSE(lease->tryAcquire());

    lease->release();
    drainer.join();
    EXPECT_EQ(drain_rc.load(), 0);
    EXPECT_TRUE(lease->isDraining());
    EXPECT_EQ(lease->inflight(), 0u);
    EXPECT_FALSE(lease->tryAcquire());
}

TEST(RdmaRegistrationLeaseTest, DrainTimeoutRestoresGate) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_TRUE(lease->tryAcquire());

    EXPECT_EQ(lease->drain(/*timeout_ms=*/20), ERR_BATCH_BUSY);
    EXPECT_FALSE(lease->isDraining());
    EXPECT_EQ(lease->inflight(), 1u);

    ASSERT_TRUE(lease->tryAcquire());
    EXPECT_EQ(lease->inflight(), 2u);
    lease->release();
    lease->release();

    EXPECT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());
}

TEST(RdmaRegistrationLeaseTest, SecondDrainFailsFastAndKeepsFirstDraining) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_TRUE(lease->tryAcquire());

    std::atomic<int> first_rc{-1};
    std::thread first(
        [&] { first_rc.store(lease->drain(/*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(*lease));

    // A second concurrent drain must fail fast without clearing the first
    // drainer's gate.
    EXPECT_EQ(lease->drain(/*timeout_ms=*/5000), ERR_BATCH_BUSY);
    EXPECT_TRUE(lease->isDraining());

    lease->release();
    first.join();
    EXPECT_EQ(first_rc.load(), 0);
    EXPECT_TRUE(lease->isDraining());
}

TEST(RdmaRegistrationLeaseTest, AbandonDrainRestoresSubmitsAndAllowsRetry) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());

    lease->abandonDrain();
    EXPECT_FALSE(lease->isDraining());
    ASSERT_TRUE(lease->tryAcquire());

    std::atomic<int> retry_rc{-1};
    std::thread retry(
        [&] { retry_rc.store(lease->drain(/*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(*lease));
    lease->release();
    retry.join();
    EXPECT_EQ(retry_rc.load(), 0);
}

TEST(RdmaRegistrationLeaseTest,
     ReleaseDrainOwnershipKeepsGateClosedAndAllowsRetry) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());

    // After a partial ibv_dereg_mr failure, submits must stay rejected while
    // a retry of unregisterLocalMemory can still re-enter drain().
    lease->releaseDrainOwnership();
    EXPECT_TRUE(lease->isDraining());
    EXPECT_FALSE(lease->tryAcquire());

    EXPECT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());
}

TEST(RdmaRegistrationLeaseTest, LateReleaseAfterOwnerDestroyedIsSafe) {
    RdmaRegistrationLease *raw = nullptr;
    {
        auto lease = RdmaRegistrationLease::create();
        ASSERT_TRUE(lease->tryAcquire());
        raw = lease.get();
    }
    // Owner shared_ptr is gone, but the active inflight count keeps the lease
    // alive until release() drops it to 0 and deletes it (ASan/LSan-clean).
    raw->release();
}

TEST(RdmaRegistrationLeaseTest, BufferDescEqualityIgnoresLocalLease) {
    TransferMetadata::BufferDesc a;
    a.name = "cpu:0";
    a.addr = 0x1000;
    a.length = 4096;
    a.lkey = {1};
    a.rdma_lease.ptr = RdmaRegistrationLease::create();

    TransferMetadata::BufferDesc b = a;
    b.rdma_lease.ptr = RdmaRegistrationLease::create();
    EXPECT_EQ(a, b);
    b.rdma_lease.ptr.reset();
    EXPECT_EQ(a, b);
}

TEST(RdmaSliceCleanupOrderTest, CleanupRunsBeforeSuccessAndFailedPublish) {
    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 8;

    cleanup_saw_published_completion = false;
    slice.cleanup_on_terminal = true;
    slice.cleanup_callback = [](Transport::Slice *released) {
        auto *t = released->task.load(std::memory_order_acquire);
        const uint64_t succ =
            __atomic_load_n(&t->success_slice_count, __ATOMIC_ACQUIRE);
        const uint64_t done =
            __atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) &
            Transport::Slice::kCompletionDoneMask;
        cleanup_saw_published_completion = (succ != 0 || done != 0);
    };
    slice.markSuccess();
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(slice.cleanup_callback, nullptr);
    EXPECT_EQ(__atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE), 1u);

    Transport::TransferTask fail_task;
    __atomic_store_n(&fail_task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice fail_slice{};
    fail_slice.task = &fail_task;
    fail_slice.length = 8;

    cleanup_saw_published_completion = false;
    fail_slice.cleanup_on_terminal = true;
    fail_slice.cleanup_callback = [](Transport::Slice *released) {
        auto *t = released->task.load(std::memory_order_acquire);
        const uint64_t failed =
            __atomic_load_n(&t->failed_slice_count, __ATOMIC_ACQUIRE);
        const uint64_t done =
            __atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) &
            Transport::Slice::kCompletionDoneMask;
        cleanup_saw_published_completion = (failed != 0 || done != 0);
    };
    fail_slice.markFailed();
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(fail_slice.cleanup_callback, nullptr);
    EXPECT_EQ(__atomic_load_n(&fail_task.failed_slice_count, __ATOMIC_ACQUIRE),
              1u);

    // Without cleanup_on_terminal, markFailed leaves cleanup until deallocate.
    Transport::TransferTask deferred_task;
    __atomic_store_n(&deferred_task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice deferred_slice{};
    deferred_slice.task = &deferred_task;
    bool deferred_ran = false;
    deferred_slice.source_addr = &deferred_ran;
    deferred_slice.cleanup_callback = [](Transport::Slice *released) {
        *static_cast<bool *>(released->source_addr) = true;
    };
    deferred_slice.markFailed();
    EXPECT_FALSE(deferred_ran);
    EXPECT_NE(deferred_slice.cleanup_callback, nullptr);
    deferred_slice.invokeCleanupOnce();
    EXPECT_TRUE(deferred_ran);
}

TEST(RdmaSliceCleanupOrderTest, CleanupRunsBeforeMarkSuccessBatchPublish) {
    auto batch_desc = std::make_unique<Transport::BatchDesc>();
    batch_desc->id = reinterpret_cast<Transport::BatchID>(batch_desc.get());
    batch_desc->batch_size = 2;
    batch_desc->task_list.resize(2);

    auto lease = RdmaRegistrationLease::create();
    std::vector<Transport::Slice> slices(2);
    std::vector<Transport::Slice *> slice_ptrs;
    cleanup_saw_published_completion = false;

    for (size_t i = 0; i < 2; ++i) {
        auto &task = batch_desc->task_list[i];
        task.batch_id = batch_desc->id;
        __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
        __atomic_store_n(&task.completion_state,
                         Transport::Slice::kCompletionSealBit,
                         __ATOMIC_RELEASE);
        slices[i].task = &task;
        slices[i].length = 64;
        ASSERT_TRUE(
            RdmaTransportTestPeer::acquireSliceLease(&slices[i], lease.get()));
        slices[i].cleanup_callback = [](Transport::Slice *released) {
            auto *t = released->task.load(std::memory_order_acquire);
            if (__atomic_load_n(&t->success_slice_count, __ATOMIC_ACQUIRE) !=
                0) {
                cleanup_saw_published_completion = true;
            }
            auto *l = released->rdma.registration_lease;
            released->rdma.registration_lease = nullptr;
            if (l) l->release();
        };
        slice_ptrs.push_back(&slices[i]);
    }
    EXPECT_EQ(lease->inflight(), 2u);

    Transport::Slice::markSuccessBatch(slice_ptrs);
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(lease->inflight(), 0u);
    for (size_t i = 0; i < 2; ++i) {
        EXPECT_EQ(slices[i].cleanup_callback, nullptr);
        EXPECT_EQ(slices[i].rdma.registration_lease, nullptr);
        EXPECT_EQ(__atomic_load_n(&batch_desc->task_list[i].success_slice_count,
                                  __ATOMIC_ACQUIRE),
                  1u);
    }
}

TEST(SliceMarkSuccessBatchTest, PointerOverloadEdgeCases) {
    // Null and empty inputs are safe no-ops.
    Transport::Slice::markSuccessBatch(nullptr, 0);
    Transport::Slice::markSuccessBatch(nullptr, 4);
    Transport::Slice *empty_ptr = nullptr;
    Transport::Slice::markSuccessBatch(&empty_ptr, 0);

    auto init_batch = [](size_t n, bool event_enabled) {
        auto desc = std::make_unique<Transport::BatchDesc>();
        desc->id = reinterpret_cast<Transport::BatchID>(desc.get());
        desc->batch_size = n;
        desc->event_enabled = event_enabled;
        desc->task_list.resize(n);
        for (size_t i = 0; i < n; ++i) {
            auto &task = desc->task_list[i];
            task.batch_id = desc->id;
            __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
            __atomic_store_n(&task.completion_state,
                             Transport::Slice::kCompletionSealBit,
                             __ATOMIC_RELEASE);
        }
        return desc;
    };

    // Single-element batch.
    {
        auto desc = init_batch(1, false);
        Transport::Slice slice{};
        slice.task = &desc->task_list[0];
        slice.length = 4096;
        Transport::Slice *ptrs[] = {&slice};
        Transport::Slice::markSuccessBatch(ptrs, 1);
        EXPECT_EQ(slice.status, Transport::Slice::SUCCESS);
        EXPECT_EQ(desc->task_list[0].transferred_bytes, 4096u);
        EXPECT_EQ(desc->finished_task_count.load(std::memory_order_acquire),
                  1u);
        EXPECT_EQ(
            desc->active_completion_callbacks.load(std::memory_order_acquire),
            0u);
    }

    // Multi-block chunking (> 2 * kBlockSize = 128).
    {
        constexpr size_t kCount = 130;
        auto desc = init_batch(kCount, false);
        std::vector<Transport::Slice> slices(kCount);
        std::vector<Transport::Slice *> ptrs(kCount);
        for (size_t i = 0; i < kCount; ++i) {
            slices[i].task = &desc->task_list[i];
            slices[i].length = 64 + i;
            ptrs[i] = &slices[i];
        }
        Transport::Slice::markSuccessBatch(ptrs.data(), ptrs.size());
        EXPECT_EQ(desc->finished_task_count.load(std::memory_order_acquire),
                  kCount);
        for (size_t i = 0; i < kCount; ++i) {
            EXPECT_EQ(slices[i].status, Transport::Slice::SUCCESS);
            EXPECT_EQ(desc->task_list[i].transferred_bytes, 64 + i);
            EXPECT_EQ(__atomic_load_n(&desc->task_list[i].success_slice_count,
                                      __ATOMIC_ACQUIRE),
                      1u);
        }
    }

    // Mixed batches including an event_enabled batch fallback and leading null.
    {
        auto desc_a = init_batch(2, false);
        auto desc_b = init_batch(2, true);
        std::vector<Transport::Slice> slices_a(2), slices_b(2);
        for (size_t i = 0; i < 2; ++i) {
            slices_a[i].task = &desc_a->task_list[i];
            slices_a[i].length = 128;
            slices_b[i].task = &desc_b->task_list[i];
            slices_b[i].length = 256;
        }
        Transport::Slice *mixed[] = {&slices_a[0], &slices_b[0], &slices_a[1],
                                     &slices_b[1]};
        Transport::Slice::markSuccessBatch(mixed, 4);
        EXPECT_EQ(desc_a->finished_task_count.load(std::memory_order_acquire),
                  2u);
        EXPECT_EQ(desc_b->finished_task_count.load(std::memory_order_acquire),
                  2u);
        for (size_t i = 0; i < 2; ++i) {
            EXPECT_EQ(slices_a[i].status, Transport::Slice::SUCCESS);
            EXPECT_EQ(slices_b[i].status, Transport::Slice::SUCCESS);
        }

        auto desc_c = init_batch(1, false);
        Transport::Slice slice_c{};
        slice_c.task = &desc_c->task_list[0];
        slice_c.length = 512;
        Transport::Slice *leading_null[] = {nullptr, &slice_c};
        Transport::Slice::markSuccessBatch(leading_null, 2);
        EXPECT_EQ(slice_c.status, Transport::Slice::SUCCESS);
        EXPECT_EQ(desc_c->finished_task_count.load(std::memory_order_acquire),
                  1u);

        auto desc_d = init_batch(1, true);
        Transport::Slice slice_d{};
        slice_d.task = &desc_d->task_list[0];
        slice_d.length = 1024;
        Transport::Slice *event_first[] = {&slice_d};
        Transport::Slice::markSuccessBatch(event_first, 1);
        EXPECT_EQ(slice_d.status, Transport::Slice::SUCCESS);
        EXPECT_EQ(desc_d->finished_task_count.load(std::memory_order_acquire),
                  1u);
    }
}

class RdmaRegistrationLeaseFakeVerbsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        registered_regions.store(0);
        fail_dereg_on_call.store(0);
        old_chunk_limit_ = globalConfig().max_mr_size;
        old_parallel_ = globalConfig().parallel_reg_mr;
        globalConfig().parallel_reg_mr = 0;

        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "lease-fake-verbs";
        desc->protocol = "rdma";
        ASSERT_EQ(metadata_->addLocalSegment(
                      LOCAL_SEGMENT_ID, "lease-fake-verbs", std::move(desc)),
                  0);
        transport_ = std::make_unique<RdmaTransport>();
        RdmaTransportTestPeer::bindMetadata(*transport_, metadata_,
                                            "lease-fake-verbs");
        auto context =
            std::make_shared<RdmaContext>(*transport_, "lease-fake-nic");
        RdmaContextTestPeer::bindProtectionDomain(*context, &test_pd);
        RdmaTransportTestPeer::addContext(*transport_, std::move(context));

        buffer_size_ = static_cast<size_t>(pagesize) * 4;
        buffer_ = mmap(nullptr, buffer_size_, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        ASSERT_NE(buffer_, MAP_FAILED);
    }

    void TearDown() override {
        fail_dereg_on_call.store(0);
        if (buffer_ != MAP_FAILED) {
            (void)transport_->unregisterLocalMemory(buffer_, false);
            munmap(buffer_, buffer_size_);
            buffer_ = MAP_FAILED;
        }
        transport_.reset();
        EXPECT_EQ(registered_regions.load(), expected_remaining_mrs_);
        globalConfig().max_mr_size = old_chunk_limit_;
        globalConfig().parallel_reg_mr = old_parallel_;
    }

    void *buffer_ = MAP_FAILED;
    size_t buffer_size_ = 0;
    int expected_remaining_mrs_ = 0;
    uint64_t old_chunk_limit_ = 0;
    int old_parallel_ = 0;
    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<RdmaTransport> transport_;
};

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       UnregisterWaitsForInflightThenDeregisters) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, buffer_size_, "cpu:0",
                                              true, false),
              0);
    EXPECT_EQ(registered_regions.load(), 1);

    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 1u);
    auto lease = desc->buffers[0].rdma_lease.ptr;
    ASSERT_NE(lease, nullptr);
    EXPECT_EQ(lease, RdmaTransportTestPeer::findRegistrationLease(*transport_,
                                                                  buffer_));

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = buffer_;
    slice.length = 64;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&slice, lease.get()));
    EXPECT_EQ(lease->inflight(), 1u);

    std::atomic<int> unregister_rc{-1};
    std::thread unregistrar([&] {
        unregister_rc.store(transport_->unregisterLocalMemory(buffer_, false));
    });
    ASSERT_TRUE(waitForDraining(*lease));
    EXPECT_EQ(registered_regions.load(), 1);

    slice.markSuccess();
    unregistrar.join();
    EXPECT_EQ(unregister_rc.load(), 0);
    EXPECT_EQ(registered_regions.load(), 0);
    EXPECT_EQ(
        RdmaTransportTestPeer::findRegistrationLease(*transport_, buffer_),
        nullptr);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       ChunkedRegistrationSharesSingleLeaseAcrossChunks) {
    globalConfig().max_mr_size = static_cast<uint64_t>(pagesize) * 2;
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, buffer_size_, "cpu:0",
                                              true, false),
              0);
    EXPECT_EQ(registered_regions.load(), 2);

    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(desc->buffers.size(), 2u);
    ASSERT_NE(desc->buffers[0].rdma_lease.ptr, nullptr);
    EXPECT_EQ(desc->buffers[0].rdma_lease.ptr, desc->buffers[1].rdma_lease.ptr);

    auto lease = desc->buffers[1].rdma_lease.ptr;
    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = static_cast<char *>(buffer_) + pagesize * 2;
    slice.length = 64;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&slice, lease.get()));

    std::atomic<int> unregister_rc{-1};
    std::thread unregistrar([&] {
        unregister_rc.store(transport_->unregisterLocalMemory(buffer_, false));
    });
    ASSERT_TRUE(waitForDraining(*lease));
    EXPECT_EQ(registered_regions.load(), 2);

    slice.markSuccess();
    unregistrar.join();
    EXPECT_EQ(unregister_rc.load(), 0);
    EXPECT_EQ(registered_regions.load(), 0);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       StaleSnapshotRejectedAfterUnregisterAndReregister) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    auto stale_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(stale_desc->buffers.size(), 1u);
    auto old_lease = stale_desc->buffers[0].rdma_lease.ptr;
    ASSERT_NE(old_lease, nullptr);

    ASSERT_EQ(transport_->unregisterLocalMemory(buffer_, false), 0);
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);

    auto fresh_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(fresh_desc->buffers.size(), 1u);
    auto new_lease = fresh_desc->buffers[0].rdma_lease.ptr;
    ASSERT_NE(new_lease, nullptr);
    EXPECT_NE(old_lease, new_lease);

    Transport::Slice stale_slice{};
    EXPECT_FALSE(RdmaTransportTestPeer::acquireSliceLease(&stale_slice,
                                                          old_lease.get()));

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice fresh_slice{};
    fresh_slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&fresh_slice,
                                                         new_lease.get()));
    fresh_slice.markSuccess();
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       DuplicateRegisterSameBaseDrainsEarlierLease) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    auto first_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    auto first_lease = first_desc->buffers[0].rdma_lease.ptr;
    ASSERT_NE(first_lease, nullptr);

    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    // RdmaContext::memory_region_map_ overwrites duplicate base entries.
    expected_remaining_mrs_ = 1;

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.task = &task;
    ASSERT_TRUE(
        RdmaTransportTestPeer::acquireSliceLease(&slice, first_lease.get()));

    std::atomic<int> unregister_rc{-1};
    std::thread unregistrar([&] {
        unregister_rc.store(transport_->unregisterLocalMemory(buffer_, false));
    });
    ASSERT_TRUE(waitForDraining(*first_lease));

    slice.markSuccess();
    unregistrar.join();
    EXPECT_EQ(unregister_rc.load(), 0);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       UnregisterTimeoutReturnsBatchBusyWithoutDeregistering) {
    RdmaTransportTestPeer::setUnregisterDrainTimeoutMs(*transport_, 30);
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    auto lease = desc->buffers[0].rdma_lease.ptr;
    ASSERT_NE(lease, nullptr);

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&slice, lease.get()));

    EXPECT_EQ(transport_->unregisterLocalMemory(buffer_, false),
              ERR_BATCH_BUSY);
    EXPECT_EQ(registered_regions.load(), 1);
    EXPECT_FALSE(lease->isDraining());

    slice.markSuccess();
    EXPECT_EQ(transport_->unregisterLocalMemory(buffer_, false), 0);
    EXPECT_EQ(registered_regions.load(), 0);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       RollbackPreservesPreexistingDrainingGateOnRetry) {
    RdmaTransportTestPeer::setUnregisterDrainTimeoutMs(*transport_, 30);
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    auto first_lease = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID)
                           ->buffers[0]
                           .rdma_lease.ptr;
    ASSERT_NE(first_lease, nullptr);

    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    expected_remaining_mrs_ = 1;
    auto second_lease = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID)
                            ->buffers[1]
                            .rdma_lease.ptr;
    ASSERT_NE(second_lease, nullptr);

    // Simulate first_lease already closed by an earlier partial dereg failure.
    ASSERT_EQ(first_lease->drain(100), 0);
    first_lease->releaseDrainOwnership();

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.task = &task;
    ASSERT_TRUE(
        RdmaTransportTestPeer::acquireSliceLease(&slice, second_lease.get()));

    // second_lease times out; rollback must keep first_lease draining while
    // releasing its active drain ownership so a subsequent retry succeeds.
    EXPECT_EQ(transport_->unregisterLocalMemory(buffer_, false),
              ERR_BATCH_BUSY);
    EXPECT_TRUE(first_lease->isDraining());
    EXPECT_FALSE(first_lease->tryAcquire());

    slice.markSuccess();
    EXPECT_EQ(transport_->unregisterLocalMemory(buffer_, false), 0);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       MultiContextPartialDeregFailureKeepsGateClosedAndAllowsRetry) {
    auto second_context =
        std::make_shared<RdmaContext>(*transport_, "lease-fake-nic-2");
    RdmaContextTestPeer::bindProtectionDomain(*second_context, &test_pd);
    RdmaTransportTestPeer::addContext(*transport_, std::move(second_context));

    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    EXPECT_EQ(registered_regions.load(), 2);
    auto lease =
        RdmaTransportTestPeer::findRegistrationLease(*transport_, buffer_);
    ASSERT_NE(lease, nullptr);

    // First context dereg succeeds, second context dereg fails (partial dereg).
    fail_dereg_on_call.store(2);
    EXPECT_NE(transport_->unregisterLocalMemory(buffer_, false), 0);
    EXPECT_EQ(registered_regions.load(), 1);
    EXPECT_TRUE(lease->isDraining());
    EXPECT_FALSE(lease->tryAcquire());

    // Retry must deregister the remaining context and clear the lease entry.
    EXPECT_EQ(transport_->unregisterLocalMemory(buffer_, false), 0);
    EXPECT_EQ(registered_regions.load(), 0);
    EXPECT_EQ(
        RdmaTransportTestPeer::findRegistrationLease(*transport_, buffer_),
        nullptr);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest, SlicePoolDeallocateReleasesLease) {
    auto lease = RdmaRegistrationLease::create();
    auto *slice = new Transport::Slice();
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(slice, lease.get()));
    EXPECT_EQ(lease->inflight(), 1u);

    RdmaSlicePool::get().deallocate(slice);
    EXPECT_EQ(lease->inflight(), 0u);

    auto *reused = RdmaSlicePool::get().allocate();
    ASSERT_NE(reused, nullptr);
    EXPECT_EQ(reused->cleanup_callback, nullptr);
    EXPECT_EQ(reused->rdma.registration_lease, nullptr);
    RdmaSlicePool::get().deallocate(reused);
}

}  // namespace
}  // namespace mooncake
