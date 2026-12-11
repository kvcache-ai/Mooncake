#include "cache_entry_metrics.h"

#include <gtest/gtest.h>

namespace mooncake {
namespace {
using Clock = CacheEntryMetrics::Clock;
using namespace std::chrono_literals;
const Clock::time_point kStart{};

TEST(CacheEntryMetricsTest, UntrackedSubsecondAndZeroLifetimes) {
    CacheEntryMetrics metrics;
    EXPECT_FALSE(metrics.Evict(kStart));
    metrics.Sync(true, kStart);
    metrics.Sync(true, kStart + 100ms);
    const auto event = metrics.Evict(kStart + 250ms);
    ASSERT_TRUE(event);
    EXPECT_DOUBLE_EQ(*event, 0.25);
    EXPECT_FALSE(metrics.Evict(kStart + 1s));
    metrics.Sync(true, kStart + 2s);
    const auto zero = metrics.Evict(kStart + 2s);
    ASSERT_TRUE(zero);
    EXPECT_DOUBLE_EQ(*zero, 0);
}

TEST(CacheEntryMetricsTest, NonEvictionRemovalDiscardsHistory) {
    CacheEntryMetrics metrics;
    metrics.Sync(true, kStart);
    metrics.Sync(false, kStart + 1s);
    EXPECT_FALSE(metrics.Evict(kStart + 2s));
    metrics.Sync(true, kStart + 5s);
    const auto event = metrics.Evict(kStart + 15s);
    ASSERT_TRUE(event);
    EXPECT_DOUBLE_EQ(*event, 10);
}
}  // namespace
}  // namespace mooncake
