// Unit tests for PrefetchThrottle: per-key dedup TTL, failed-key retry
// backoff, memory-pressure cooldown, and concurrent reserve uniqueness.

#include "prefetch_throttle.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace mooncake::test {
namespace {

std::vector<std::string> MakeKeys(const std::string& prefix, int n) {
    std::vector<std::string> keys;
    keys.reserve(n);
    for (int i = 0; i < n; ++i) {
        keys.push_back(prefix + "_" + std::to_string(i));
    }
    return keys;
}

}  // namespace

TEST(PrefetchThrottleTest, ReserveDedupsWithinTtl) {
    PrefetchThrottle throttle;
    throttle.configure(/*cooldown_sec=*/1, /*dedup_ttl_sec=*/60);

    auto first = throttle.reserve(MakeKeys("k", 4));
    EXPECT_EQ(first.size(), 4u);
    // Same keys inside the TTL window are suppressed.
    auto second = throttle.reserve(MakeKeys("k", 4));
    EXPECT_TRUE(second.empty());
}

TEST(PrefetchThrottleTest, ReserveAllowsNewKeysOnly) {
    PrefetchThrottle throttle;
    throttle.configure(1, 60);

    auto first = throttle.reserve({"a", "b"});
    EXPECT_EQ(first.size(), 2u);
    auto second = throttle.reserve({"a", "b", "c"});
    ASSERT_EQ(second.size(), 1u);
    EXPECT_EQ(second[0], "c");
}

TEST(PrefetchThrottleTest, ZeroTtlDisablesDedup) {
    PrefetchThrottle throttle;
    throttle.configure(1, 0);

    EXPECT_EQ(throttle.reserve({"a"}).size(), 1u);
    EXPECT_EQ(throttle.reserve({"a"}).size(), 1u);
}

TEST(PrefetchThrottleTest, ZeroTtlKeepsNoPerKeyState) {
    PrefetchThrottle throttle;
    throttle.configure(1, 0);

    // Dedup disabled: every reserve passes every key, but nothing may be
    // recorded — expired entries are only swept on TTL cadence, so storing
    // them would grow the table without bound.
    EXPECT_EQ(throttle.reserve({"a", "b"}).size(), 2u);
    throttle.markCompleted("a");
    throttle.markInFlight("b");
    // stateOf reports kFailed for keys with no entry.
    EXPECT_EQ(throttle.stateOf("a"), PrefetchThrottle::State::kFailed);
    EXPECT_EQ(throttle.stateOf("b"), PrefetchThrottle::State::kFailed);
}

TEST(PrefetchThrottleTest, FailedKeyRetriesAfterBackoffNotFullTtl) {
    PrefetchThrottle throttle;
    // cooldown (== failed retry backoff) 0s -> failed entries expire
    // immediately; dedup TTL stays large.
    throttle.configure(/*cooldown_sec=*/0, /*dedup_ttl_sec=*/3600);

    ASSERT_EQ(throttle.reserve({"a"}).size(), 1u);
    EXPECT_TRUE(throttle.reserve({"a"}).empty());
    throttle.markFailed("a");
    // With a 0 backoff the failed entry no longer blocks re-triggering.
    EXPECT_EQ(throttle.reserve({"a"}).size(), 1u);
}

TEST(PrefetchThrottleTest, SkippedKeysRetryWithoutResettingOtherReservations) {
    PrefetchThrottle throttle;
    throttle.configure(/*cooldown_sec=*/0, /*dedup_ttl_sec=*/30);
    int64_t stamp = -1;
    const auto keys = MakeKeys("local", 4);
    ASSERT_EQ(throttle.reserve(keys, &stamp), keys);
    throttle.markInFlight(keys[1]);
    throttle.markCompleted(keys[2]);
    for (const auto& key : keys) throttle.markSkipped(key, stamp - 1);
    EXPECT_TRUE(throttle.reserve(keys).empty());
    for (const auto& key : keys) throttle.markSkipped(key, stamp);
    EXPECT_EQ(throttle.reserve(keys),
              (std::vector<std::string>{keys[0], keys[3]}));
    EXPECT_EQ(throttle.stateOf(keys[1]), PrefetchThrottle::State::kInFlight);
    EXPECT_EQ(throttle.stateOf(keys[2]), PrefetchThrottle::State::kCompleted);
}

TEST(PrefetchThrottleTest, SkippingDoesNotExtendShortDedupTtl) {
    PrefetchThrottle throttle;
    throttle.configure(/*cooldown_sec=*/30, /*dedup_ttl_sec=*/1);
    int64_t stamp = -1;
    const std::vector<std::string> keys{"failed", "skipped"};
    ASSERT_EQ(throttle.reserve(keys, &stamp), keys);
    throttle.markInFlight("failed");
    throttle.markFailed("failed");
    throttle.enterCooldown();
    throttle.markSkipped("skipped", stamp);
    EXPECT_TRUE(throttle.reserve(keys).empty());

    // A get-side kick bypasses global cooldown but still calls reserve().
    const auto deadline = stamp + 5000;
    std::vector<std::string> retry;
    while ((retry = throttle.reserve(keys)).empty()) {
        ASSERT_LT(PrefetchThrottle::NowMs(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(throttle.inCooldown());
    EXPECT_EQ(retry, std::vector<std::string>{"skipped"});
}

TEST(PrefetchThrottleTest, CooldownBlocksUntilWindowExpires) {
    PrefetchThrottle throttle;
    throttle.configure(1, 60);

    EXPECT_FALSE(throttle.inCooldown());
    throttle.enterCooldown();
    EXPECT_TRUE(throttle.inCooldown());
}

TEST(PrefetchThrottleTest, ZeroCooldownDisablesBackoff) {
    PrefetchThrottle throttle;
    throttle.configure(0, 60);

    throttle.enterCooldown();
    EXPECT_FALSE(throttle.inCooldown());
}

TEST(PrefetchThrottleTest, CompletionLifecycle) {
    PrefetchThrottle throttle;
    throttle.configure(1, 60);

    ASSERT_EQ(throttle.reserve({"a"}).size(), 1u);
    EXPECT_EQ(throttle.stateOf("a"), PrefetchThrottle::State::kTriggered);
    EXPECT_GE(throttle.triggeredAt("a"), 0);
    EXPECT_EQ(throttle.completedAt("a"), -1);

    throttle.markInFlight("a");
    EXPECT_EQ(throttle.stateOf("a"), PrefetchThrottle::State::kInFlight);
    EXPECT_TRUE(throttle.promoteAttempted("a"));

    throttle.markCompleted("a");
    EXPECT_EQ(throttle.stateOf("a"), PrefetchThrottle::State::kCompleted);
    EXPECT_GE(throttle.completedAt("a"), 0);

    // A completed key still blocks re-triggering within the TTL.
    EXPECT_TRUE(throttle.reserve({"a"}).empty());
}

TEST(PrefetchThrottleTest, AlreadyResidentClearsPromoteAttempted) {
    PrefetchThrottle throttle;
    throttle.configure(1, 60);

    ASSERT_EQ(throttle.reserve({"a"}).size(), 1u);
    throttle.markAlreadyResident("a");
    EXPECT_EQ(throttle.stateOf("a"), PrefetchThrottle::State::kAlreadyResident);
    EXPECT_FALSE(throttle.promoteAttempted("a"));
}

TEST(PrefetchThrottleTest, DelegatedKeysBlockRetrigger) {
    PrefetchThrottle throttle;
    throttle.configure(/*cooldown_sec=*/1, /*dedup_ttl_sec=*/60);

    ASSERT_EQ(throttle.reserve({"a"}).size(), 1u);
    throttle.markDelegated("a");
    EXPECT_EQ(throttle.stateOf("a"), PrefetchThrottle::State::kDelegated);
    // Delegated keys block re-triggering for the full TTL: the remote holder
    // is executing, and re-delegating would spam the holder RPC.
    EXPECT_TRUE(throttle.reserve({"a"}).empty());
}

TEST(PrefetchThrottleTest, ConcurrentReserveGrantsEachKeyOnce) {
    PrefetchThrottle throttle;
    throttle.configure(1, 60);

    const auto keys = MakeKeys("shared", 64);
    std::atomic<size_t> total_reserved{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            auto granted = throttle.reserve(keys);
            total_reserved.fetch_add(granted.size(), std::memory_order_relaxed);
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(total_reserved.load(), keys.size());
}

}  // namespace mooncake::test
