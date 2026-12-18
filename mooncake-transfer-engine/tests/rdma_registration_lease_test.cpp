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

// Unit + fake-verbs coverage for RdmaRegistrationLeases / mid-flight
// unregister (#5481 / #5482). Pure lease tests need no RDMA device. Transport
// tests interpose ibv_reg_mr / ibv_dereg_mr the same way as
// rdma_memory_location_test.cpp so unregisterLocalMemory can run without an
// RNIC.

#include <gtest/gtest.h>
#include <sys/mman.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

#include "config.h"
#include "error.h"
#include "memory_location.h"
#include "rdma_test_peers.h"
#include "transport/rdma_transport/rdma_registration_leases.h"
#include "transport/rdma_transport/rdma_slice_pool.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/transport.h"

namespace {
int registered_regions = 0;
ibv_pd test_pd{};
// Set from a slice cleanup callback: did it observe an already-published
// terminal completion_state?
bool cleanup_saw_published_completion = false;
}  // namespace

#undef ibv_reg_mr
extern "C" ibv_mr *ibv_reg_mr(ibv_pd *, void *addr, size_t length, int) {
    auto *mr = new ibv_mr{};
    mr->addr = addr;
    mr->length = length;
    mr->lkey = 1;
    mr->rkey = 2;
    ++registered_regions;
    return mr;
}

extern "C" ibv_mr *ibv_reg_mr_iova2(ibv_pd *pd, void *addr, size_t length,
                                    uint64_t, unsigned int access) {
    return ibv_reg_mr(pd, addr, length, static_cast<int>(access));
}

extern "C" int ibv_dereg_mr(ibv_mr *mr) {
    --registered_regions;
    delete mr;
    return 0;
}

namespace mooncake {
namespace {

// Bounded polling instead of a fixed sleep (AGENTS.md: new tests must not
// synchronize on fixed-duration sleeps).
bool waitForDraining(
    const RdmaRegistrationLeases &leases, uint64_t base,
    std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (leases.drainingForTest(base)) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return leases.drainingForTest(base);
}

bool waitForTransportLeaseDraining(
    RdmaTransport &transport, void *addr,
    std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (RdmaTransportTestPeer::leaseDraining(transport, addr)) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return RdmaTransportTestPeer::leaseDraining(transport, addr);
}

TEST(RdmaRegistrationLeases, DrainWaitsForInflightThenKeepsDraining) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[4096];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base + 128, 64, &entry));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(leases.inflightForTest(base), 1);

    std::atomic<int> drain_rc{-1};
    std::thread drainer(
        [&] { drain_rc.store(leases.drain(base, /*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(leases, base));

    RdmaRegistrationLeases::Entry *rejected = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 256, 32, &rejected));
    EXPECT_EQ(rejected, nullptr);

    RdmaRegistrationLeases::release(entry);
    drainer.join();
    EXPECT_EQ(drain_rc.load(), 0);
    EXPECT_TRUE(leases.drainingForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 0);

    RdmaRegistrationLeases::Entry *late = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 64, 16, &late));

    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

TEST(RdmaRegistrationLeases, DrainTimeoutClearsDraining) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
    ASSERT_NE(entry, nullptr);

    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/20), ERR_BATCH_BUSY);
    EXPECT_FALSE(leases.drainingForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 1);

    RdmaRegistrationLeases::Entry *again = nullptr;
    EXPECT_TRUE(leases.tryAcquire(base + 32, 16, &again));
    ASSERT_NE(again, nullptr);
    RdmaRegistrationLeases::release(again);
    RdmaRegistrationLeases::release(entry);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

TEST(RdmaRegistrationLeases, AddKeepsInflightEntryAfterDrainTimeout) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/20), ERR_BATCH_BUSY);
    EXPECT_EQ(leases.inflightForTest(base), 1);

    leases.add(base, sizeof(region));
    EXPECT_EQ(leases.inflightForTest(base), 1);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/20), ERR_BATCH_BUSY);

    RdmaRegistrationLeases::release(entry);
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

// A re-register that races an owned drain must not erase the draining entry:
// the MR is about to be deregistered, so submit must stay rejected until the
// unregister's forget() drops only that gated generation.
TEST(RdmaRegistrationLeases,
     AddKeepsActiveDrainEntryAndForgetKeepsNewGeneration) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));
    ASSERT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    ASSERT_TRUE(leases.drainingForTest(base));

    leases.add(base, sizeof(region));
    RdmaRegistrationLeases::Entry *rejected = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 16, 16, &rejected));
    EXPECT_EQ(rejected, nullptr);
    EXPECT_TRUE(leases.drainingForTest(base));

    leases.forget(base);
    EXPECT_FALSE(leases.drainingForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 0);
    RdmaRegistrationLeases::Entry *fresh = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base + 16, 16, &fresh));
    ASSERT_NE(fresh, nullptr);
    RdmaRegistrationLeases::release(fresh);
}

// add() supersedes a gate that was only closed (pending-republish cleanup with
// no active owner) once the same range is registered again.
TEST(RdmaRegistrationLeases, AddSupersedesClosedGate) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));
    leases.closeGate(base);
    RdmaRegistrationLeases::Entry *rejected = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base + 16, 16, &rejected));

    leases.add(base, sizeof(region));
    EXPECT_FALSE(leases.drainingForTest(base));
    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base + 16, 16, &entry));
    ASSERT_NE(entry, nullptr);
    RdmaRegistrationLeases::release(entry);
}

class RdmaRegistrationLeaseFakeVerbsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        registered_regions = 0;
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

        buffer_ = mmap(nullptr, pagesize, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        ASSERT_NE(buffer_, MAP_FAILED);
    }

    void TearDown() override {
        if (buffer_ != MAP_FAILED) {
            // Best-effort; tests that already unregistered are fine.
            (void)transport_->unregisterLocalMemory(buffer_, false);
            munmap(buffer_, pagesize);
            buffer_ = MAP_FAILED;
        }
        transport_.reset();
        EXPECT_EQ(registered_regions, 0);
        globalConfig().max_mr_size = old_chunk_limit_;
        globalConfig().parallel_reg_mr = old_parallel_;
    }

    void *buffer_ = MAP_FAILED;
    uint64_t old_chunk_limit_ = 0;
    int old_parallel_ = 0;
    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<RdmaTransport> transport_;
};

TEST_F(RdmaRegistrationLeaseFakeVerbsTest, SliceCleanupReleasesInflight) {
    RdmaTransportTestPeer::addRegistrationLease(*transport_, buffer_, pagesize);
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 0);

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = static_cast<char *>(buffer_) + 64;
    slice.length = 128;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(*transport_, &slice));
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 1);
    EXPECT_NE(slice.cleanup_callback, nullptr);
    EXPECT_NE(slice.cleanup_arg, nullptr);

    slice.markFailed();
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 0);
    EXPECT_EQ(slice.cleanup_callback, nullptr);
    EXPECT_EQ(slice.cleanup_arg, nullptr);

    RdmaTransportTestPeer::forgetRegistrationLease(*transport_, buffer_);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest, DrainBusyWhileSliceHoldsLease) {
    RdmaTransportTestPeer::addRegistrationLease(*transport_, buffer_, pagesize);

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = buffer_;
    slice.length = 64;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(*transport_, &slice));

    EXPECT_EQ(RdmaTransportTestPeer::drainRegistrationLease(
                  *transport_, buffer_, /*timeout_ms=*/30),
              ERR_BATCH_BUSY);

    slice.markSuccess();
    EXPECT_EQ(RdmaTransportTestPeer::drainRegistrationLease(
                  *transport_, buffer_, /*timeout_ms=*/100),
              0);
    EXPECT_TRUE(RdmaTransportTestPeer::leaseDraining(*transport_, buffer_));
    Transport::Slice late{};
    late.source_addr = static_cast<char *>(buffer_) + 8;
    late.length = 16;
    EXPECT_FALSE(RdmaTransportTestPeer::acquireSliceLease(*transport_, &late));

    RdmaTransportTestPeer::forgetRegistrationLease(*transport_, buffer_);
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), -1);
}

// End-to-end unregisterLocalMemory with interposed verbs: an inflight Slice
// must block dereg; releasing the lease lets drain finish and ibv_dereg_mr run.
TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       UnregisterWaitsForInflightThenDeregisters) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    EXPECT_EQ(registered_regions, 1);
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 0);

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = buffer_;
    slice.length = 64;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(*transport_, &slice));
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 1);

    std::atomic<int> unregister_rc{-1};
    std::thread unregistrar([&] {
        unregister_rc.store(transport_->unregisterLocalMemory(buffer_, false));
    });
    ASSERT_TRUE(waitForTransportLeaseDraining(*transport_, buffer_));
    EXPECT_EQ(registered_regions, 1);

    slice.markSuccess();
    unregistrar.join();
    EXPECT_EQ(unregister_rc.load(), 0);
    EXPECT_EQ(registered_regions, 0);
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), -1);
}

// forget() may run while a Slice still holds a raw Entry* (drain skipped by a
// pending dereg/republish path, or a timed-out drain). The entry must survive
// until its last release() instead of being erased under the live WR.
TEST(RdmaRegistrationLeases, ForgetKeepsInflightEntryAlive) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
    ASSERT_NE(entry, nullptr);

    // Real skips drain only after closeGate() (pending-republish cleanup).
    leases.closeGate(base);
    leases.forget(base);
    EXPECT_TRUE(leases.retiredForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 1);

    // A retired entry must never hand out a new lease.
    RdmaRegistrationLeases::Entry *again = nullptr;
    EXPECT_TRUE(leases.tryAcquire(base, 16, &again));
    EXPECT_EQ(again, nullptr);

    // The live slice still releases against a valid Entry (ASan-clean).
    RdmaRegistrationLeases::release(entry);
    EXPECT_EQ(leases.inflightForTest(base), 0);

    // Reclaimed once idle.
    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

// Two concurrent unregisterLocalMemory calls on the same base: the second one
// must fail fast instead of joining and clearing the first caller's draining
// flag on its own timeout.
TEST(RdmaRegistrationLeases, SecondDrainFailsFastAndKeepsFirstDraining) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
    ASSERT_NE(entry, nullptr);

    std::atomic<int> first_rc{-1};
    std::thread first(
        [&] { first_rc.store(leases.drain(base, /*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(leases, base));

    // Even with a long timeout the second caller returns immediately and does
    // not touch the flag the first caller owns.
    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/5000), ERR_BATCH_BUSY);
    EXPECT_TRUE(leases.drainingForTest(base));

    RdmaRegistrationLeases::release(entry);
    first.join();
    EXPECT_EQ(first_rc.load(), 0);
    EXPECT_TRUE(leases.drainingForTest(base));
}

// An unregister that drains successfully and then fails (metadata removal or
// ibv_dereg_mr) must hand the gate back: the MRs may still be live, submits
// must work again, and a retry must be able to re-drain. Without abandon() the
// base stays permanently un-submittable and fail-fast wedges every retry.
TEST(RdmaRegistrationLeases, AbandonRestoresSubmitsAndAllowsRetry) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    ASSERT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    EXPECT_TRUE(leases.drainingForTest(base));

    leases.abandon(base);
    EXPECT_FALSE(leases.drainingForTest(base));
    EXPECT_EQ(leases.inflightForTest(base), 0);

    // Submits work again on the still-live MR.
    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(base + 16, 16, &entry));
    ASSERT_NE(entry, nullptr);

    // And a retry can re-drain and wait for that lease instead of failing
    // fast against a gate nobody owns any more.
    std::atomic<int> retry_rc{-1};
    std::thread retry(
        [&] { retry_rc.store(leases.drain(base, /*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(leases, base));
    RdmaRegistrationLeases::release(entry);
    retry.join();
    EXPECT_EQ(retry_rc.load(), 0);

    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

// A gate closed by closeGate() (pending-republish cleanup: MRs already gone)
// has no active owner, so a later drain() takes it over instead of failing
// fast against a gate nobody is holding.
TEST(RdmaRegistrationLeases, ClosedGateWithoutOwnerIsTakenOverByDrain) {
    RdmaRegistrationLeases leases;
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    leases.add(base, sizeof(region));

    leases.closeGate(base);
    EXPECT_TRUE(leases.drainingForTest(base));
    RdmaRegistrationLeases::Entry *rejected = nullptr;
    EXPECT_FALSE(leases.tryAcquire(base, 16, &rejected));
    EXPECT_EQ(rejected, nullptr);

    EXPECT_EQ(leases.drain(base, /*timeout_ms=*/100), 0);
    EXPECT_TRUE(leases.drainingForTest(base));
    leases.forget(base);
    EXPECT_EQ(leases.inflightForTest(base), -1);
}

// Teardown with a lease still out must not free the Entry under the slice's
// raw pointer: the late release() has to stay memory-safe (run under ASan).
TEST(RdmaRegistrationLeases, ReleaseAfterDestroyIsSafe) {
    alignas(64) unsigned char region[1024];
    const auto base = reinterpret_cast<uint64_t>(region);
    RdmaRegistrationLeases::Entry *entry = nullptr;
    {
        RdmaRegistrationLeases leases;
        leases.add(base, sizeof(region));
        ASSERT_TRUE(leases.tryAcquire(base, 16, &entry));
        ASSERT_NE(entry, nullptr);
    }
    RdmaRegistrationLeases::release(entry);
}

// tryAcquire resolves the covering registration with a base-ordered lookup and
// no allocation; a slice no registration covers takes no lease.
TEST(RdmaRegistrationLeases, ResolvesCoveringEntryAmongManyRegistrations) {
    RdmaRegistrationLeases leases;
    constexpr uint64_t kStride = 0x10000;
    constexpr uint64_t kLength = 0x1000;
    for (uint64_t i = 0; i < 64; ++i) {
        leases.add(0x100000 + i * kStride, kLength);
    }

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(0x100000 + 37 * kStride + 128, 64, &entry));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->base, 0x100000 + 37 * kStride);
    EXPECT_EQ(leases.inflightForTest(entry->base), 1);
    RdmaRegistrationLeases::release(entry);

    RdmaRegistrationLeases::Entry *uncovered = nullptr;
    EXPECT_TRUE(leases.tryAcquire(0x900000, 64, &uncovered));
    EXPECT_EQ(uncovered, nullptr);
}

// Overlapping registrations: the nearest base at or before the address wins,
// and a slice covered only by a draining entry is rejected.
TEST(RdmaRegistrationLeases, OverlappingRegistrationsPickNearestCover) {
    RdmaRegistrationLeases leases;
    leases.add(0x200000, 0x2000);  // [0x200000, 0x202000)
    leases.add(0x201000, 0x2000);  // [0x201000, 0x203000)

    RdmaRegistrationLeases::Entry *entry = nullptr;
    ASSERT_TRUE(leases.tryAcquire(0x201800, 0x100, &entry));
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->base, uint64_t{0x201000});
    RdmaRegistrationLeases::release(entry);

    ASSERT_EQ(leases.drain(0x201000, /*timeout_ms=*/100), 0);
    RdmaRegistrationLeases::Entry *rejected = nullptr;
    EXPECT_FALSE(leases.tryAcquire(0x201800, 0x100, &rejected));
    EXPECT_EQ(rejected, nullptr);
    // The other registration is unaffected.
    RdmaRegistrationLeases::Entry *other = nullptr;
    EXPECT_TRUE(leases.tryAcquire(0x200100, 0x100, &other));
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(other->base, uint64_t{0x200000});
    RdmaRegistrationLeases::release(other);
}

// A waiter that observes COMPLETED may unregister immediately, so the slice
// cleanup must run before the terminal completion_state is published.
TEST(RdmaSliceCleanupOrder, CleanupRunsBeforeTerminalPublish) {
    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 8;
    cleanup_saw_published_completion = false;
    slice.cleanup_callback = [](Transport::Slice *released) {
        auto *t = released->task.load(std::memory_order_acquire);
        // completion_state defaults to the sealed bit alone (bit 63); only the
        // completed-slice counter bits below it mean "terminal publish".
        cleanup_saw_published_completion =
            (__atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) &
             Transport::Slice::kCompletionDoneMask) != 0;
    };

    slice.markSuccess();
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(slice.cleanup_callback, nullptr);

    // markSuccess already counted one completed slice; re-arm the sealed
    // handshake word before exercising the failure publish.
    __atomic_store_n(&task.completion_state,
                     Transport::Slice::kCompletionSealBit, __ATOMIC_RELEASE);
    cleanup_saw_published_completion = false;
    slice.cleanup_callback = [](Transport::Slice *released) {
        auto *t = released->task.load(std::memory_order_acquire);
        // completion_state defaults to the sealed bit alone (bit 63); only the
        // completed-slice counter bits below it mean "terminal publish".
        cleanup_saw_published_completion =
            (__atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) &
             Transport::Slice::kCompletionDoneMask) != 0;
    };
    slice.markFailed();
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(slice.cleanup_callback, nullptr);
}

// A slice that never reaches a terminal publish goes back to the RDMA pool;
// the pool must release the lease and drop the stale cookie.
TEST_F(RdmaRegistrationLeaseFakeVerbsTest, SlicePoolDeallocateReleasesLease) {
    RdmaTransportTestPeer::addRegistrationLease(*transport_, buffer_, pagesize);

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    auto *slice = new Transport::Slice();
    slice->source_addr = static_cast<char *>(buffer_) + 32;
    slice->length = 64;
    slice->task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(*transport_, slice));
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 1);

    RdmaSlicePool::get().deallocate(slice);
    EXPECT_EQ(RdmaTransportTestPeer::leaseInflight(*transport_, buffer_), 0);

    // Every pooled slice went through deallocate, so none may carry a stale
    // callback or cookie into its next use.
    auto *reused = RdmaSlicePool::get().allocate();
    ASSERT_NE(reused, nullptr);
    EXPECT_EQ(reused->cleanup_callback, nullptr);
    EXPECT_EQ(reused->cleanup_arg, nullptr);
    RdmaSlicePool::get().deallocate(reused);

    RdmaTransportTestPeer::forgetRegistrationLease(*transport_, buffer_);
}

}  // namespace
}  // namespace mooncake
