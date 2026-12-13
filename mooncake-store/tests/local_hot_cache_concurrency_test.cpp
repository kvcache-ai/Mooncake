#include "local_hot_cache.h"

#include <gtest/gtest.h>

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace mooncake {
namespace {

TEST(LocalHotCacheConcurrencyTest, DetachedFillDoesNotRaceWithActiveKeyScans) {
    LocalHotCache cache(128, 64);
    auto* active = cache.GetFreeBlock();
    auto* filling = cache.GetFreeBlock();
    ASSERT_NE(active, nullptr);
    ASSERT_NE(filling, nullptr);

    // GetFreeBlock takes from the tail: the detached fill is scanned before
    // the active block. Its key belongs exclusively to the filling thread
    // until PutHotKey publishes it, just as in SubmitPutTask.
    std::atomic<bool> started{false};
    std::atomic<bool> stop{false};
    std::thread fill([&] {
        started.store(true);
        while (!stop.load()) {
            filling->key_ = std::string(128, 'x');
            filling->key_ = std::string(256, 'y');
        }
    });
    while (!started.load()) std::this_thread::yield();

    const std::string key(128, 'a');
    for (int i = 0; i < 1000; ++i) {
        active->key_ = key;
        EXPECT_TRUE(cache.PutHotKey(active));
        EXPECT_EQ(cache.GetHotKey(key), active);
        EXPECT_TRUE(cache.RemoveHotKey(key));
        // Removed readers must still pin the block until ReleaseHotKey.
        EXPECT_EQ(cache.GetFreeBlock(), nullptr);
        cache.ReleaseHotKey(key);
        EXPECT_EQ(active->ref_count.load(), 0);
        EXPECT_EQ(cache.GetFreeBlock(), active);
    }
    stop.store(true);
    fill.join();

    active->key_.clear();
    EXPECT_FALSE(cache.PutHotKey(active));
    filling->key_ = "completed-fill";
    EXPECT_TRUE(cache.PutHotKey(filling));
    EXPECT_EQ(cache.GetHotKey("completed-fill"), filling);
    cache.ReleaseHotKey("completed-fill");
}

TEST(LocalHotCacheConcurrencyTest,
     SharedReleaseFastPathAndRemovedSlowPathStayConsistent) {
    constexpr size_t kNumBlocks = 8;
    constexpr size_t kBlockSize = 64;
    LocalHotCache cache(kNumBlocks * kBlockSize, kBlockSize);

    std::vector<std::string> keys;
    keys.reserve(kNumBlocks);
    for (size_t i = 0; i < kNumBlocks; ++i) {
        keys.push_back("hot_key_" + std::to_string(i));
        HotMemBlock* blk = cache.GetFreeBlock();
        ASSERT_NE(blk, nullptr);
        blk->size = kBlockSize;
        blk->key_ = keys.back();
        ASSERT_TRUE(cache.PutHotKey(blk));
    }

    // Spurious release when ref_count == 0 must not underflow.
    cache.ReleaseHotKey(keys[0]);
    cache.ReleaseHotKey("missing_key");
    {
        HotMemBlock* check = cache.GetHotKey(keys[0]);
        ASSERT_NE(check, nullptr);
        EXPECT_EQ(check->ref_count.load(), 1);
        cache.ReleaseHotKey(keys[0]);
    }

    // Deterministic removed-while-pinned slow-path phase: multiple readers pin
    // the same key, a writer removes it, republication stays rejected until the
    // final release retires the block, and then republication succeeds.
    {
        HotMemBlock* pin1 = cache.GetHotKey(keys[0]);
        HotMemBlock* pin2 = cache.GetHotKey(keys[0]);
        ASSERT_NE(pin1, nullptr);
        ASSERT_EQ(pin1, pin2);
        EXPECT_EQ(pin1->ref_count.load(), 2);

        EXPECT_TRUE(cache.RemoveHotKey(keys[0]));
        EXPECT_FALSE(cache.HasHotKey(keys[0]));

        HotMemBlock* retry1 = cache.GetFreeBlock();
        ASSERT_NE(retry1, nullptr);
        retry1->size = kBlockSize;
        retry1->key_ = keys[0];
        EXPECT_FALSE(cache.PutHotKey(retry1));

        cache.ReleaseHotKey(keys[0]);
        EXPECT_EQ(pin1->ref_count.load(), 1);

        HotMemBlock* retry2 = cache.GetFreeBlock();
        ASSERT_NE(retry2, nullptr);
        retry2->size = kBlockSize;
        retry2->key_ = keys[0];
        EXPECT_FALSE(cache.PutHotKey(retry2));

        cache.ReleaseHotKey(keys[0]);
        EXPECT_EQ(pin1->ref_count.load(), 0);
        EXPECT_TRUE(pin1->key_.empty());

        HotMemBlock* repub = cache.GetFreeBlock();
        ASSERT_NE(repub, nullptr);
        repub->size = kBlockSize;
        repub->key_ = keys[0];
        EXPECT_TRUE(cache.PutHotKey(repub));
    }

    // Concurrent stress phase: bounded readers and writer start together via a
    // rendezvous so readers cannot starve the writer on reader-preferential
    // std::shared_mutex implementations and concurrency is guaranteed.
    constexpr int kNumReaders = 8;
    constexpr int kReaderIters = 2000;
    constexpr int kWriterIters = 300;
    std::mutex start_mu;
    std::condition_variable start_cv;
    int ready_count = 0;
    bool go = false;
    std::atomic<size_t> successful_reads{0};

    std::vector<std::thread> readers;
    readers.reserve(kNumReaders);
    for (int t = 0; t < kNumReaders; ++t) {
        readers.emplace_back([&, t] {
            {
                std::unique_lock<std::mutex> lk(start_mu);
                ++ready_count;
                start_cv.notify_all();
                start_cv.wait(lk, [&] { return go; });
            }
            size_t idx = static_cast<size_t>(t);
            for (int iter = 0; iter < kReaderIters; ++iter) {
                const std::string& key = keys[idx++ % kNumBlocks];
                HotMemBlock* blk = cache.GetHotKey(key);
                if (blk != nullptr) {
                    EXPECT_EQ(blk->key_, key);
                    EXPECT_GE(blk->ref_count.load(std::memory_order_relaxed),
                              1);
                    successful_reads.fetch_add(1, std::memory_order_relaxed);
                    cache.ReleaseHotKey(key);
                }
                if ((iter & 63) == 63) {
                    std::this_thread::yield();
                }
            }
        });
    }

    {
        std::unique_lock<std::mutex> lk(start_mu);
        start_cv.wait(lk, [&] { return ready_count == kNumReaders; });
        go = true;
    }
    start_cv.notify_all();

    for (int iter = 0; iter < kWriterIters; ++iter) {
        const std::string& key = keys[iter % kNumBlocks];
        cache.RemoveHotKey(key);
        HotMemBlock* blk = cache.GetFreeBlock();
        if (blk != nullptr) {
            blk->size = kBlockSize;
            blk->key_ = key;
            cache.PutHotKey(blk);
        }
    }

    for (auto& reader : readers) {
        reader.join();
    }
    EXPECT_GT(successful_reads.load(), 0u);

    // Every block must be reclaimable after all readers exit, proving no block
    // remained pinned due to a ref_count leak.
    std::vector<HotMemBlock*> reclaimed;
    reclaimed.reserve(kNumBlocks);
    for (size_t i = 0; i < kNumBlocks; ++i) {
        HotMemBlock* blk = cache.GetFreeBlock();
        ASSERT_NE(blk, nullptr) << "Block " << i << " remained pinned";
        reclaimed.push_back(blk);
    }
    EXPECT_EQ(cache.GetFreeBlock(), nullptr);
    for (HotMemBlock* blk : reclaimed) {
        blk->key_.clear();
        EXPECT_FALSE(cache.PutHotKey(blk));
    }
}

TEST(LocalHotCacheConcurrencyTest,
     DrainDeferredTouchesKeepsMapIteratorsValidAfterSplice) {
    LocalHotCache cache(3 * 64, 64);

    auto put = [&](const std::string& key) {
        HotMemBlock* blk = cache.GetFreeBlock();
        ASSERT_NE(blk, nullptr);
        blk->size = 64;
        blk->key_ = key;
        ASSERT_TRUE(cache.PutHotKey(blk));
    };

    put("k1");
    put("k2");
    put("k3");  // LRU order: [k3, k2, k1]

    // Touch k1 (at tail) via GetHotKey + ReleaseHotKey (shared_lock fast path).
    HotMemBlock* blk1 = cache.GetHotKey("k1");
    ASSERT_NE(blk1, nullptr);
    cache.ReleaseHotKey("k1");

    // GetFreeBlock drains deferred touches (splicing k1 to front) and evicts
    // the new tail (k2), while k1 and k3 remain accessible via key_to_lru_it_.
    HotMemBlock* victim1 = cache.GetFreeBlock();
    ASSERT_NE(victim1, nullptr);
    EXPECT_TRUE(cache.HasHotKey("k1"));
    EXPECT_FALSE(cache.HasHotKey("k2"));
    EXPECT_TRUE(cache.HasHotKey("k3"));

    // Verify k1's iterator in key_to_lru_it_ is still valid for Get, and that a
    // second eviction selects k3 rather than the recently promoted k1.
    EXPECT_EQ(cache.GetHotKey("k1"), blk1);
    cache.ReleaseHotKey("k1");
    HotMemBlock* victim2 = cache.GetFreeBlock();
    ASSERT_NE(victim2, nullptr);
    EXPECT_TRUE(cache.HasHotKey("k1"));
    EXPECT_FALSE(cache.HasHotKey("k3"));

    // Verify k1's preserved iterator also works for RemoveHotKey.
    EXPECT_TRUE(cache.RemoveHotKey("k1"));
    EXPECT_FALSE(cache.HasHotKey("k1"));

    victim1->key_.clear();
    EXPECT_FALSE(cache.PutHotKey(victim1));
    victim2->key_.clear();
    EXPECT_FALSE(cache.PutHotKey(victim2));
    EXPECT_EQ(cache.GetCacheSize(), 3u);
}

}  // namespace
}  // namespace mooncake
