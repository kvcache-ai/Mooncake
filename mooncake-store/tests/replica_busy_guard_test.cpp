#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "allocator.h"
#include "client_liveness.h"
#include "replica.h"
#include "types.h"

namespace mooncake {
namespace {

ClientSessionSharedPtr MakeActiveSession(const UUID& client_id) {
    return std::make_shared<const ClientLivenessRecord>(
        client_id, ClientLivenessRecord::Clock::now());
}

Replica MakeMemoryReplica(const std::shared_ptr<OffsetBufferAllocator>& alloc,
                          size_t size = 256) {
    auto buf = alloc->allocate(size);
    EXPECT_NE(buf, nullptr);
    return Replica(std::move(buf), ReplicaStatus::COMPLETE);
}

TEST(ReplicaBusyGuardTest, LifecycleMovesOutlivesReplicaAndConcurrentStress) {
    const UUID client_id = generate_uuid();
    auto session = MakeActiveSession(client_id);
    auto alloc = std::make_shared<OffsetBufferAllocator>(
        "seg_busy", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");

    // Multiple busy guards, move semantics on both ReplicaBusyGuard and
    // Replica.
    {
        Replica r1 = MakeMemoryReplica(alloc, 256);
        EXPECT_EQ(r1.get_refcnt(), 0u);
        EXPECT_FALSE(r1.is_busy());

        ReplicaBusyGuard g1 = r1.AcquireBusy();
        ReplicaBusyGuard g2 = r1.AcquireBusy();
        EXPECT_TRUE(g1.Active());
        EXPECT_EQ(g1.replica_id(), r1.id());
        EXPECT_EQ(r1.get_refcnt(), 2u);
        EXPECT_TRUE(r1.is_busy());

        // Move ReplicaBusyGuard: count must remain 2.
        ReplicaBusyGuard g1_moved(std::move(g1));
        EXPECT_FALSE(g1.Active());
        EXPECT_TRUE(g1_moved.Active());
        EXPECT_EQ(r1.get_refcnt(), 2u);

        // Move-assign over an active guard releases the overwritten guard.
        g2 = std::move(g1_moved);
        EXPECT_FALSE(g1_moved.Active());
        EXPECT_EQ(r1.get_refcnt(), 1u);

        // Move Replica while busy: guard stays attached to moved-to Replica.
        Replica r2(std::move(r1));
        EXPECT_EQ(r1.get_refcnt(), 0u);
        EXPECT_EQ(r2.get_refcnt(), 1u);

        Replica r3 = MakeMemoryReplica(alloc, 256);
        r3 = std::move(r2);
        EXPECT_EQ(r2.get_refcnt(), 0u);
        EXPECT_EQ(r3.get_refcnt(), 1u);

        g2.Reset();
        EXPECT_EQ(r3.get_refcnt(), 0u);
        EXPECT_FALSE(r3.is_busy());
        // Repeated Reset is a safe no-op.
        g2.Reset();
        EXPECT_EQ(r3.get_refcnt(), 0u);
    }

    // ReplicaBusyGuard safely outlives its owning Replica (e.g. object torn
    // down before an async task releases its handle).
    {
        ReplicaBusyGuard dangling_guard;
        {
            Replica disk(client_id, 128, "tcp://127.0.0.1:9100",
                         ReplicaStatus::COMPLETE, session);
            dangling_guard = disk.AcquireBusy();
            EXPECT_EQ(disk.get_refcnt(), 1u);
        }
        EXPECT_TRUE(dangling_guard.Active());
        dangling_guard.Reset();
        EXPECT_FALSE(dangling_guard.Active());
    }

    // Concurrent acquire/release from multiple threads converges cleanly to 0.
    {
        Replica shared = MakeMemoryReplica(alloc, 256);
        constexpr int kThreads = 8;
        constexpr int kIters = 1000;
        std::atomic<bool> go{false};
        std::vector<std::thread> threads;
        threads.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&]() {
                while (!go.load(std::memory_order_acquire)) {
                }
                for (int i = 0; i < kIters; ++i) {
                    ReplicaBusyGuard guard = shared.AcquireBusy();
                    EXPECT_GE(shared.get_refcnt(), 1u);
                    if (i % 3 == 0) {
                        guard.Reset();
                    }
                }
            });
        }
        go.store(true, std::memory_order_release);
        for (auto& th : threads) {
            th.join();
        }
        EXPECT_EQ(shared.get_refcnt(), 0u);
        EXPECT_FALSE(shared.is_busy());
    }
}

TEST(ReplicaBusyGuardTest, WatchBusyLifecycleAndConcurrentStress) {
    const UUID client_id = generate_uuid();
    auto session = MakeActiveSession(client_id);
    auto alloc = std::make_shared<OffsetBufferAllocator>(
        "seg_watch", 0x200000, 64 * 1024 * 1024, "tcp://127.0.0.1:9101", "tcp");

    // Idle replica: WatchBusy returns invalid without marking busy, and
    // releasing an unwatched busy guard does not advance IdleEpoch().
    Replica r1 = MakeMemoryReplica(alloc, 256);
    EXPECT_FALSE(r1.WatchBusy().Valid());
    EXPECT_EQ(r1.get_refcnt(), 0u);
    {
        const uint64_t epoch_before = ReplicaBusyWatch::IdleEpoch();
        ReplicaBusyGuard unwatched = r1.AcquireBusy();
        unwatched.Reset();
        EXPECT_EQ(ReplicaBusyWatch::IdleEpoch(), epoch_before);
    }

    // Busy replica: watch does not bump busy_count and tracks across moves.
    {
        ReplicaBusyGuard g1 = r1.AcquireBusy();
        ReplicaBusyGuard g2 = r1.AcquireBusy();
        ReplicaBusyWatch w1 = r1.WatchBusy();
        ReplicaBusyWatch w2 = r1.WatchBusy();
        ASSERT_TRUE(w1.Valid() && w1.IsBusy() && w2.IsBusy());
        EXPECT_EQ(r1.get_refcnt(), 2u);

        ReplicaBusyWatch w_moved(std::move(w1));
        EXPECT_FALSE(w1.Valid());
        w2 = std::move(w_moved);
        EXPECT_FALSE(w_moved.Valid());
        EXPECT_TRUE(w2.IsBusy());

        Replica r2(std::move(r1));
        const uint64_t epoch_before = ReplicaBusyWatch::IdleEpoch();
        g1.Reset();
        EXPECT_TRUE(w2.IsBusy());
        EXPECT_EQ(ReplicaBusyWatch::IdleEpoch(), epoch_before);
        g2.Reset();
        EXPECT_FALSE(w2.IsBusy());
        EXPECT_GT(ReplicaBusyWatch::IdleEpoch(), epoch_before);
        EXPECT_FALSE(r2.WatchBusy().Valid());

        w2.Reset();
        w2.Reset();  // Repeated Reset is a safe no-op.
        ReplicaBusyGuard g3 = r2.AcquireBusy();
        EXPECT_TRUE(r2.WatchBusy().IsBusy());
    }

    // Watch safely outlives the owning Replica.
    {
        ReplicaBusyGuard guard;
        ReplicaBusyWatch watch;
        {
            Replica disk(client_id, 128, "tcp://127.0.0.1:9101",
                         ReplicaStatus::COMPLETE, session);
            guard = disk.AcquireBusy();
            watch = disk.WatchBusy();
        }
        EXPECT_TRUE(watch.IsBusy());
        guard.Reset();
        EXPECT_FALSE(watch.IsBusy());
    }

    // Concurrent guard acquire/release with concurrent WatchBusy observers.
    {
        Replica shared = MakeMemoryReplica(alloc, 256);
        constexpr int kWorkers = 4;
        std::atomic<bool> go{false};
        std::atomic<int> guards_done{0};
        std::vector<ReplicaBusyWatch> retained(kWorkers);
        std::vector<std::thread> threads;
        for (int t = 0; t < kWorkers; ++t) {
            threads.emplace_back([&]() {
                while (!go.load(std::memory_order_acquire)) {
                }
                for (int i = 0; i < 1500; ++i) {
                    ReplicaBusyGuard g = shared.AcquireBusy();
                    if (i % 2 == 0) g.Reset();
                }
                guards_done.fetch_add(1, std::memory_order_release);
            });
            threads.emplace_back([&, t]() {
                while (!go.load(std::memory_order_acquire)) {
                }
                while (guards_done.load(std::memory_order_acquire) < kWorkers) {
                    if (ReplicaBusyWatch w = shared.WatchBusy(); w.Valid()) {
                        (void)w.IsBusy();
                        retained[t] = std::move(w);
                    }
                }
            });
        }
        go.store(true, std::memory_order_release);
        for (auto& th : threads) th.join();

        EXPECT_FALSE(shared.is_busy());
        EXPECT_FALSE(shared.WatchBusy().Valid());
        for (auto& w : retained) EXPECT_FALSE(w.IsBusy());
    }
}

}  // namespace
}  // namespace mooncake
