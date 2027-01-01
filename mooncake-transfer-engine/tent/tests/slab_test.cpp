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

#include "tent/runtime/slab.h"

#include <gtest/gtest.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <vector>

namespace mooncake {
namespace tent {

namespace {

struct TestBlock {
    uint64_t a = 0;
    uint64_t b = 0;
};

}  // namespace

// Regression test: short-lived threads must return their thread-local slab
// cache to the shared free list on exit so subsequent threads reuse the same
// backing batch instead of stranding kAllocateBatchSize blocks per thread.
TEST(SlabTest, FreshThreadsReclaimAndReuseCachedBlocks) {
    Slab<TestBlock> slab;
    std::unordered_set<void *> seen;
    constexpr int kThreads = 1000;

    for (int i = 0; i < kThreads; ++i) {
        void *addr = nullptr;
        std::thread t([&] {
            TestBlock *blk = slab.allocate();
            ASSERT_NE(blk, nullptr);
            blk->a = static_cast<uint64_t>(i);
            addr = blk;
            slab.deallocate(blk);
        });
        t.join();
        seen.insert(addr);
    }

    EXPECT_LE(seen.size(), SlabBase::kAllocateBatchSize);
}

// A thread that only calls deallocate() (never allocate()) on a Slab must still
// bind the shared state and return its cached blocks when it exits.
TEST(SlabTest, CrossThreadDeallocateReclaimsOnExit) {
    Slab<TestBlock> slab;
    constexpr size_t kCount = 64;
    std::unordered_set<void *> initial_blocks;
    std::vector<TestBlock *> live;
    live.reserve(kCount);

    for (size_t i = 0; i < kCount; ++i) {
        TestBlock *blk = slab.allocate();
        ASSERT_NE(blk, nullptr);
        live.push_back(blk);
        initial_blocks.insert(blk);
    }

    // Drain the main thread's remaining cached blocks so we know subsequent
    // allocations must come from the shared free list rather than main's cache.
    std::vector<TestBlock *> main_drain;
    for (size_t i = kCount; i < SlabBase::kAllocateBatchSize; ++i) {
        TestBlock *blk = slab.allocate();
        ASSERT_NE(blk, nullptr);
        main_drain.push_back(blk);
    }

    // Deallocate the first batch on a fresh thread that never called
    // allocate().
    std::thread releaser([&] {
        for (TestBlock *blk : live) {
            slab.deallocate(blk);
        }
    });
    releaser.join();

    // Another fresh thread allocating kCount blocks must receive the reclaimed
    // blocks from the shared free list instead of allocating a new slab batch.
    std::unordered_set<void *> reused;
    std::thread consumer([&] {
        std::vector<TestBlock *> got;
        got.reserve(kCount);
        for (size_t i = 0; i < kCount; ++i) {
            TestBlock *blk = slab.allocate();
            ASSERT_NE(blk, nullptr);
            reused.insert(blk);
            got.push_back(blk);
        }
        for (TestBlock *blk : got) {
            slab.deallocate(blk);
        }
    });
    consumer.join();

    EXPECT_EQ(reused, initial_blocks);

    for (TestBlock *blk : main_drain) {
        slab.deallocate(blk);
    }
}

// Multiple waves of concurrent short-lived threads must remain race-free and
// bound total distinct blocks by peak concurrency rather than total threads.
TEST(SlabTest, ConcurrentShortLivedWavesBoundAllocations) {
    Slab<TestBlock> slab;
    constexpr int kWaves = 20;
    constexpr int kWorkersPerWave = 4;

    std::mutex seen_mu;
    std::unordered_set<void *> seen;

    for (int wave = 0; wave < kWaves; ++wave) {
        std::vector<std::thread> workers;
        workers.reserve(kWorkersPerWave);
        for (int w = 0; w < kWorkersPerWave; ++w) {
            workers.emplace_back([&] {
                std::vector<TestBlock *> local;
                local.reserve(16);
                for (int j = 0; j < 16; ++j) {
                    TestBlock *blk = slab.allocate();
                    ASSERT_NE(blk, nullptr);
                    blk->a = static_cast<uint64_t>(j);
                    local.push_back(blk);
                }
                {
                    std::lock_guard<std::mutex> lock(seen_mu);
                    for (TestBlock *blk : local) seen.insert(blk);
                }
                for (TestBlock *blk : local) {
                    slab.deallocate(blk);
                }
            });
        }
        for (auto &t : workers) t.join();
    }

    EXPECT_LE(seen.size(), static_cast<size_t>(kWorkersPerWave) *
                               SlabBase::kAllocateBatchSize);
}

// The handle for loops works on the same cache as allocate() and deallocate().
TEST(SlabTest, LocalHandleSharesTheThreadCache) {
    Slab<TestBlock> slab;
    auto local = slab.local();
    // More than one batch, so that the cache is refilled and spilled as well.
    constexpr size_t kCount = 3 * SlabBase::kMaxFreeListSizeInThread;
    std::vector<TestBlock *> blocks;
    std::unordered_set<void *> seen;
    for (size_t i = 0; i < kCount; ++i) {
        TestBlock *blk = i % 2 ? local.allocate() : slab.allocate();
        ASSERT_NE(blk, nullptr);
        EXPECT_EQ(blk->a, 0u);  // constructed anew each time
        blk->a = i + 1;
        blocks.push_back(blk);
        ASSERT_TRUE(seen.insert(blk).second);
    }
    for (size_t i = 0; i < kCount; ++i)
        i % 3 ? local.deallocate(blocks[i]) : slab.deallocate(blocks[i]);
    local.deallocate(nullptr);

    // Every block is back: as many again need no new memory.
    blocks.clear();
    for (size_t i = 0; i < kCount; ++i) {
        TestBlock *blk = local.allocate();
        ASSERT_NE(blk, nullptr);
        EXPECT_EQ(blk->a, 0u);
        blocks.push_back(blk);
        ASSERT_EQ(seen.count(blk), 1u);
    }
    for (TestBlock *blk : blocks) slab.deallocate(blk);
}

// Destroying a Slab before a thread that used it exits must be safe: the
// exiting thread sees the dead shared state and skips returning blocks.
TEST(SlabTest, OwnerDestroyedBeforeThreadExitIsSafe) {
    auto slab = std::make_unique<Slab<TestBlock>>();
    std::mutex mu;
    std::condition_variable cv;
    bool used = false;
    bool allow_exit = false;

    std::thread worker([&] {
        TestBlock *blk = slab->allocate();
        ASSERT_NE(blk, nullptr);
        slab->deallocate(blk);
        {
            std::lock_guard<std::mutex> lock(mu);
            used = true;
        }
        cv.notify_one();

        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [&] { return allow_exit; });
    });

    {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [&] { return used; });
    }
    slab.reset();
    {
        std::lock_guard<std::mutex> lock(mu);
        allow_exit = true;
    }
    cv.notify_one();
    worker.join();
}

// Creating and destroying ephemeral Slabs on a long-lived thread must sweep
// dead thread-local entries and never serve blocks from a destroyed Slab.
TEST(SlabTest, EphemeralSlabChurnSweepsDeadEntries) {
    for (int round = 0; round < 32; ++round) {
        Slab<TestBlock> slab;
        TestBlock *blk = slab.allocate();
        ASSERT_NE(blk, nullptr);
        blk->a = static_cast<uint64_t>(round);
        EXPECT_EQ(blk->a, static_cast<uint64_t>(round));
        slab.deallocate(blk);
    }
}

}  // namespace tent
}  // namespace mooncake
