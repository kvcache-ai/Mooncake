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

TEST(ReplicaBusyGuardTest, WatchBusyObservesStateWithoutAffectingBusyCount) {
    const UUID client_id = generate_uuid();
    auto session = MakeActiveSession(client_id);
    auto alloc = std::make_shared<OffsetBufferAllocator>(
        "seg_watch", 0x200000, 64 * 1024 * 1024, "tcp://127.0.0.1:9101", "tcp");

    // Idle replica (never busy): WatchBusy returns an invalid handle without
    // allocating or marking busy.
    Replica r1 = MakeMemoryReplica(alloc, 256);
    {
        ReplicaBusyWatch empty_watch = r1.WatchBusy();
        EXPECT_FALSE(empty_watch.Valid());
        EXPECT_FALSE(static_cast<bool>(empty_watch));
        EXPECT_FALSE(empty_watch.IsBusy());
        EXPECT_EQ(r1.get_refcnt(), 0u);
    }

    // Busy replica: WatchBusy returns a valid read-only watch that does not
    // alter get_refcnt() and tracks busy_count down to 0 across moves.
    {
        ReplicaBusyGuard g1 = r1.AcquireBusy();
        ReplicaBusyGuard g2 = r1.AcquireBusy();
        EXPECT_EQ(r1.get_refcnt(), 2u);

        ReplicaBusyWatch w1 = r1.WatchBusy();
        ReplicaBusyWatch w2 = r1.WatchBusy();
        EXPECT_TRUE(w1.Valid());
        EXPECT_TRUE(static_cast<bool>(w1));
        EXPECT_TRUE(w1.IsBusy());
        EXPECT_TRUE(w2.IsBusy());
        // Watch handles must never bump busy_count.
        EXPECT_EQ(r1.get_refcnt(), 2u);

        // Move semantics on ReplicaBusyWatch.
        ReplicaBusyWatch w1_moved(std::move(w1));
        EXPECT_FALSE(w1.Valid());
        EXPECT_FALSE(w1.IsBusy());
        EXPECT_TRUE(w1_moved.Valid());
        EXPECT_TRUE(w1_moved.IsBusy());

        w2 = std::move(w1_moved);
        EXPECT_FALSE(w1_moved.Valid());
        EXPECT_TRUE(w2.Valid());
        EXPECT_TRUE(w2.IsBusy());
        EXPECT_EQ(r1.get_refcnt(), 2u);

        // Move the owning Replica while watched: watch keeps tracking it.
        Replica r2(std::move(r1));
        EXPECT_EQ(r2.get_refcnt(), 2u);
        EXPECT_TRUE(w2.IsBusy());

        g1.Reset();
        EXPECT_EQ(r2.get_refcnt(), 1u);
        EXPECT_TRUE(w2.IsBusy());

        g2.Reset();
        EXPECT_EQ(r2.get_refcnt(), 0u);
        EXPECT_FALSE(r2.is_busy());
        EXPECT_TRUE(w2.Valid());
        EXPECT_FALSE(w2.IsBusy());

        // Previously-busy, now-idle replica: WatchBusy returns invalid.
        ReplicaBusyWatch idle_watch = r2.WatchBusy();
        EXPECT_FALSE(idle_watch.Valid());
        EXPECT_FALSE(idle_watch.IsBusy());

        w2.Reset();
        EXPECT_FALSE(w2.Valid());
        EXPECT_FALSE(w2.IsBusy());
        // Repeated Reset is a safe no-op.
        w2.Reset();

        // Re-acquiring busy works cleanly on the existing control block.
        ReplicaBusyGuard g3 = r2.AcquireBusy();
        ReplicaBusyWatch w3 = r2.WatchBusy();
        EXPECT_TRUE(w3.Valid());
        EXPECT_TRUE(w3.IsBusy());
        EXPECT_EQ(r2.get_refcnt(), 1u);
    }

    // Watch safely outlives the owning Replica (both before and after the last
    // guard releases).
    {
        ReplicaBusyGuard guard;
        ReplicaBusyWatch watch;
        {
            Replica disk(client_id, 128, "tcp://127.0.0.1:9101",
                         ReplicaStatus::COMPLETE, session);
            guard = disk.AcquireBusy();
            watch = disk.WatchBusy();
            EXPECT_TRUE(watch.Valid());
            EXPECT_TRUE(watch.IsBusy());
        }
        // Replica destroyed while guard and watch remain alive.
        EXPECT_TRUE(watch.IsBusy());
        guard.Reset();
        EXPECT_FALSE(watch.IsBusy());
        watch.Reset();
        EXPECT_FALSE(watch.Valid());
    }
}

TEST(ReplicaBusyGuardTest, WatchBusyConcurrentAcquireReleaseStress) {
    auto alloc = std::make_shared<OffsetBufferAllocator>(
        "seg_watch_stress", 0x300000, 64 * 1024 * 1024, "tcp://127.0.0.1:9102",
        "tcp");
    Replica shared = MakeMemoryReplica(alloc, 256);

    constexpr int kGuardThreads = 4;
    constexpr int kWatchThreads = 4;
    constexpr int kIters = 2000;
    std::atomic<bool> go{false};
    std::atomic<int> guard_threads_done{0};
    std::vector<std::thread> threads;
    threads.reserve(kGuardThreads + kWatchThreads);

    for (int t = 0; t < kGuardThreads; ++t) {
        threads.emplace_back([&]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            for (int i = 0; i < kIters; ++i) {
                ReplicaBusyGuard guard = shared.AcquireBusy();
                EXPECT_GE(shared.get_refcnt(), 1u);
                if (i % 2 == 0) {
                    guard.Reset();
                }
            }
            guard_threads_done.fetch_add(1, std::memory_order_release);
        });
    }

    std::vector<ReplicaBusyWatch> retained_watches(kWatchThreads);
    for (int t = 0; t < kWatchThreads; ++t) {
        threads.emplace_back([&, t]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            while (guard_threads_done.load(std::memory_order_acquire) <
                   kGuardThreads) {
                ReplicaBusyWatch w = shared.WatchBusy();
                if (w.Valid()) {
                    (void)w.IsBusy();
                    retained_watches[t] = std::move(w);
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
    EXPECT_FALSE(shared.WatchBusy().Valid());
    for (auto& w : retained_watches) {
        EXPECT_FALSE(w.IsBusy());
        w.Reset();
    }
}

}  // namespace
}  // namespace mooncake
