#include <glog/logging.h>
#include <gtest/gtest.h>

#include <limits>

#include "p2p/client/tiered_cache/event_driven_scheduler/frequency_sketch.h"

namespace mooncake {
namespace {

TEST(TinyLFUSketchTest, IncrementAndEstimate) {
    FrequencySketch s(100);
    EXPECT_EQ(s.Estimate(42), 0u);
    s.Increment(42);
    EXPECT_EQ(s.Estimate(42), 1u);
    s.Increment(42);
    s.Increment(42);
    EXPECT_EQ(s.Estimate(42), 3u);
}

TEST(TinyLFUSketchTest, SaturatesAt15) {
    FrequencySketch s(100);
    for (int i = 0; i < 50; ++i) {
        s.Increment(7);
    }
    EXPECT_EQ(s.Estimate(7), 15u);  // 4-bit counters saturate at 15
}

TEST(TinyLFUSketchTest, MonotoneNonDecreasingBeforeReset) {
    FrequencySketch s(/*capacity=*/1000, /*sample_size=*/1'000'000);
    uint32_t prev = 0;
    for (int i = 0; i < 15; ++i) {
        s.Increment(123);
        const uint32_t cur = s.Estimate(123);
        EXPECT_GE(cur, prev);
        prev = cur;
    }
}

TEST(TinyLFUSketchTest, ManualResetHalvesCounters) {
    FrequencySketch s(/*capacity=*/256, /*sample_size=*/1'000'000);  // no auto
    for (int i = 0; i < 10; ++i) {
        s.Increment(5);
    }
    const uint32_t before = s.Estimate(5);
    EXPECT_EQ(before, 10u);
    EXPECT_EQ(s.reset_count(), 0u);
    s.Reset();
    EXPECT_EQ(s.Estimate(5), before / 2);  // 10 -> 5
    EXPECT_EQ(s.reset_count(), 1u);
}

TEST(TinyLFUSketchTest, AutoResetReducesCounters) {
    FrequencySketch s(/*capacity=*/64, /*sample_size=*/4);
    for (int i = 0; i < 4; ++i) {
        s.Increment(9);  // the 4th increment trips the decay threshold
    }
    EXPECT_LT(s.size(), 4u);       // size counter was reduced by the reset
    EXPECT_LE(s.Estimate(9), 2u);  // counters halved (4 -> 2)
    EXPECT_EQ(s.reset_count(), 1u);
}

TEST(TinyLFUSketchTest, IndependentRowsKeepUnrelatedKeysLow) {
    FrequencySketch s(4096);
    for (int i = 0; i < 1000; ++i) {
        s.Increment(0xC0FFEEULL);
    }
    // Keys unrelated to the hammered one estimate ~0 (within a tiny collision
    // bound) — guards the independence of the 4 splitmix64 mixers.
    EXPECT_LE(s.Estimate(0xAAAA1111ULL), 2u);
    EXPECT_LE(s.Estimate(0xBBBB2222ULL), 2u);
    EXPECT_EQ(s.Estimate(0xC0FFEEULL), 15u);
}

// The fused hot-path method must be observably identical to Increment() then
// Estimate() — same return value and same resulting table state.
TEST(TinyLFUSketchTest, FusedIncrementAndEstimateMatchesSeparate) {
    FrequencySketch fused(/*capacity=*/1000, /*sample_size=*/1'000'000);
    FrequencySketch split(/*capacity=*/1000, /*sample_size=*/1'000'000);
    for (uint64_t k = 0; k < 50; ++k) {
        for (int i = 0; i < 5; ++i) {
            split.Increment(k);
            const uint32_t expect = split.Estimate(k);
            EXPECT_EQ(fused.IncrementAndEstimate(k), expect)
                << "key=" << k << " i=" << i;
        }
    }
    for (uint64_t k = 0; k < 50; ++k) {
        EXPECT_EQ(fused.Estimate(k), split.Estimate(k)) << "key=" << k;
    }
}

// Equivalence must hold even when the fused increment trips the auto-reset:
// the returned estimate must reflect the post-reset (halved) table.
TEST(TinyLFUSketchTest, FusedIncrementAndEstimateAcrossAutoReset) {
    FrequencySketch fused(/*capacity=*/64, /*sample_size=*/4);
    FrequencySketch split(/*capacity=*/64, /*sample_size=*/4);
    for (int i = 0; i < 8; ++i) {
        split.Increment(9);
        EXPECT_EQ(fused.IncrementAndEstimate(9), split.Estimate(9))
            << "i=" << i;
    }
    EXPECT_EQ(fused.size(), split.size());
    EXPECT_EQ(fused.reset_count(), split.reset_count());
}

TEST(TinyLFUSketchTest, MemoryMatchesCapacityWords) {
    FrequencySketch s(1u << 16);
    EXPECT_EQ(s.MemoryBytes(), 8u * (1u << 16));  // 8 bytes/word
}

TEST(TinyLFUSketchTest, FixedDecayFromCapacity) {
    auto p = FixedDecayPolicy::FromCapacity(10);
    EXPECT_FALSE(p.ShouldDecay(99));
    EXPECT_TRUE(p.ShouldDecay(100));  // 10 * 10 = 100
    EXPECT_TRUE(p.ShouldDecay(101));

    // Exact boundary fits without saturating; one above saturates cleanly
    // without 64-bit multiplication wraparound.
    constexpr size_t kMaxExactCap = std::numeric_limits<uint32_t>::max() /
                                    FixedDecayPolicy::kDefaultSampleMultiplier;
    EXPECT_EQ(FixedDecayPolicy::FromCapacity(kMaxExactCap).sample_size(),
              static_cast<uint32_t>(
                  kMaxExactCap * FixedDecayPolicy::kDefaultSampleMultiplier));
    EXPECT_EQ(FixedDecayPolicy::FromCapacity(kMaxExactCap + 1).sample_size(),
              std::numeric_limits<uint32_t>::max());
    const size_t huge_cap = std::numeric_limits<size_t>::max() / 10 + 1;
    EXPECT_EQ(FixedDecayPolicy::FromCapacity(huge_cap).sample_size(),
              std::numeric_limits<uint32_t>::max());
}

TEST(TinyLFUSketchTest, TinyCapacityHasNoCrossRowSelfCollision) {
    // Regression: when all 4 rows shared the same 16 nibbles inside word 0,
    // keys such as k=165 collided across rows on a single Increment and jumped
    // to Estimate >= 2 (2, 4 on two increments). With row-disjoint nibbles,
    // every key estimates exactly 1 then 2 on a fresh capacity=1 sketch.
    for (uint64_t k = 0; k < 256; ++k) {
        FrequencySketch s(/*capacity=*/1, /*sample_size=*/100);
        s.Increment(k);
        ASSERT_EQ(s.Estimate(k), 1u);
        s.Increment(k);
        ASSERT_EQ(s.Estimate(k), 2u);
    }

    // capacity=0 clamps to 1 word and derives sample_size from that effective
    // capacity (10) so aging stays enabled instead of saturating permanently.
    FrequencySketch zero_cap(/*capacity=*/0);
    EXPECT_EQ(zero_cap.MemoryBytes(), 8u);
    for (uint64_t k = 0; k < 20; ++k) {
        zero_cap.Increment(k);
    }
    EXPECT_GE(zero_cap.reset_count(), 1u);
}

TEST(TinyLFUSketchTest, AllSixteenNibblesReachableForPowerOfTwoCapacity) {
    // Regression: previously `cell = h % table_.size()` and `nibble = h & 15`
    // shared the low 4 bits for power-of-2 table sizes, leaving 15/16 nibbles
    // per 64-bit word permanently unreachable.
    constexpr size_t kCap = 1024;
    FrequencySketch s(kCap, /*sample_size=*/1'000'000);
    for (uint64_t k = 1; k <= 50'000; ++k) {
        s.Increment(k);
    }
    const size_t nonzero_nibbles = s.NonZeroCounterCount();
    // Previously at most kCap (6.25%) nibbles were reachable; with disjoint
    // row-partitioned indexing nearly all 16 * kCap nibbles are populated.
    EXPECT_GT(nonzero_nibbles, kCap * 15);
}

TEST(TinyLFUSketchTest, DefaultAutoResetTriggersAndBoundsFalsePositives) {
    // Regression: with the old 16x nibble aliasing bug, max reachable
    // increments (3.75 * cap) was strictly below default sample_size (10 *
    // cap), so auto-reset never triggered and unseen keys saturated to
    // warm/very-hot.
    constexpr size_t kCap = 4096;
    constexpr uint64_t kSampleSize = kCap * 10;
    FrequencySketch s(kCap);  // default sample_size = 40,960
    ASSERT_EQ(s.reset_count(), 0u);

    for (uint64_t k = 1; k <= kSampleSize * 2; ++k) {
        s.IncrementAndEstimate(k);
    }
    EXPECT_GE(s.reset_count(), 2u);

    // Probe brand-new unseen keys: pre-reset load (~2.5 first cycle) must keep
    // false positives into warm (>=3) low and hot (>=8) zero.
    constexpr uint64_t kProbes = 4000;
    uint64_t fp_warm = 0;
    uint64_t fp_hot = 0;
    for (uint64_t i = 0; i < kProbes; ++i) {
        const uint32_t est = s.Estimate(10'000'000ULL + i);
        if (est >= 3) ++fp_warm;
        if (est >= 8) ++fp_hot;
    }
    EXPECT_LT(fp_warm, kProbes / 10);  // < 10% warm FP (was ~99%+)
    EXPECT_EQ(fp_hot, 0u);
}

TEST(TinyLFUSketchTest, ResetAdjustsSizeForOddCountersBeforeHalving) {
    // Regression: Caffeine's exact reset bookkeeping is
    //   size = (size - (odd_nibbles >> 2)) >> 1
    // Two non-colliding keys hit 3x and 1x yield size=4 and 8 odd nibbles;
    // after halving to 1 and 0, the retained effective sample count is
    // (4 - 2) >> 1 = 1 (not (4 >> 1) - 2 = 0).
    FrequencySketch s(/*capacity=*/4096, /*sample_size=*/1'000'000);
    for (int i = 0; i < 3; ++i) {
        s.Increment(101);
    }
    s.Increment(202);
    ASSERT_EQ(s.size(), 4u);
    s.Reset();
    EXPECT_EQ(s.Estimate(101), 1u);
    EXPECT_EQ(s.Estimate(202), 0u);
    EXPECT_EQ(s.size(), 1u);
    EXPECT_EQ(s.reset_count(), 1u);

    // A second reset clears the remaining odd key (size=1, dec=1) cleanly to 0
    // without unsigned underflow.
    s.Reset();
    EXPECT_EQ(s.Estimate(101), 0u);
    EXPECT_EQ(s.size(), 0u);
    EXPECT_EQ(s.reset_count(), 2u);
}

}  // namespace
}  // namespace mooncake
