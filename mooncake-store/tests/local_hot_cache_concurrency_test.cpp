#include "local_hot_cache.h"

#include <gtest/gtest.h>

#include <atomic>
#include <string>
#include <thread>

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
     RemoveHotKeysByRegexDoesNotMissConcurrentPublish) {
    LocalHotCache cache(256, 64);

    for (int i = 0; i < 500; ++i) {
        const std::string existing_key =
            "regex-race/existing_" + std::to_string(i);
        const std::string racing_key = "regex-race/racing_" + std::to_string(i);

        auto* existing = cache.GetFreeBlock();
        auto* racing = cache.GetFreeBlock();
        ASSERT_NE(existing, nullptr);
        ASSERT_NE(racing, nullptr);
        existing->key_ = existing_key;
        ASSERT_TRUE(cache.PutHotKey(existing));

        // Capture the fill token before regex removal begins. Whether
        // PutHotKey runs before or after RemoveHotKeysByRegex acquires its
        // exclusive lock, racing_key must not survive in the cache.
        const auto token = cache.AcquirePutToken(racing_key);
        racing->key_ = racing_key;

        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        std::thread publisher([&] {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            cache.PutHotKey(racing, token);
        });

        while (ready.load(std::memory_order_acquire) < 1) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);
        cache.RemoveHotKeysByRegex("^regex-race/");
        publisher.join();

        EXPECT_FALSE(cache.HasHotKey(existing_key));
        EXPECT_FALSE(cache.HasHotKey(racing_key));
    }
}

}  // namespace
}  // namespace mooncake
