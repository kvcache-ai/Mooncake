#include <glog/logging.h>
#include <gtest/gtest.h>

#include <optional>
#include <string>

#include "p2p/client/tiered_cache/event_driven_scheduler/multi_lru_stats_collector.h"

namespace mooncake {
namespace {

constexpr UUID kFast{1, 1};
constexpr UUID kSlow{2, 2};

// Find a key's current band by scanning the cold-first candidate list.
std::optional<HeatBand> BandOfKey(const MultiLRUStatsCollector& c,
                                  const std::string& key) {
    for (const auto& e : c.CollectEvictionCandidates(100000)) {
        if (e.key == key) {
            return e.band;
        }
    }
    return std::nullopt;
}

TEST(MultiLRUTest, BandRisesWithFrequency) {
    MultiLRUStatsCollector c(4096);  // default thresholds 3/8/15
    c.SetFastTier(kFast);
    c.OnCommit("k", kFast, 100);  // committed at freq 0 -> cold
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kCold);

    for (int i = 0; i < 3; ++i) c.OnAccess("k", kFast);  // freq 3 -> warm
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kWarm);

    for (int i = 0; i < 5; ++i) c.OnAccess("k", kFast);  // freq 8 -> hot
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kHot);

    for (int i = 0; i < 7; ++i) c.OnAccess("k", kFast);  // freq 15 -> very hot
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kVeryHot);
}

TEST(MultiLRUTest, BandThresholdsAreConfigurable) {
    // Custom cutoffs warm=1, hot=2, very_hot=3: each access climbs a band.
    MultiLRUStatsCollector c(4096, BandThresholds{/*warm=*/1, /*hot=*/2,
                                                  /*very_hot=*/3});
    c.SetFastTier(kFast);
    c.OnCommit("k", kFast, 10);  // freq 0 -> cold
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kCold);
    c.OnAccess("k", kFast);  // freq 1 -> warm
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kWarm);
    c.OnAccess("k", kFast);  // freq 2 -> hot
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kHot);
    c.OnAccess("k", kFast);  // freq 3 -> very hot
    EXPECT_EQ(BandOfKey(c, "k"), HeatBand::kVeryHot);
}

TEST(MultiLRUTest, ValidateBandThresholdsClampsInvalidOrdering) {
    BandThresholds t{/*warm=*/0, /*hot=*/0, /*very_hot=*/0};
    ValidateBandThresholds(t);
    EXPECT_GE(t.warm, 1u);
    EXPECT_GT(t.hot, t.warm);
    EXPECT_GT(t.very_hot, t.hot);

    // A non-increasing set is repaired upward while preserving warm.
    BandThresholds u{/*warm=*/10, /*hot=*/5, /*very_hot=*/5};
    ValidateBandThresholds(u);
    EXPECT_EQ(u.warm, 10u);
    EXPECT_GT(u.hot, u.warm);
    EXPECT_GT(u.very_hot, u.hot);
}

TEST(MultiLRUTest, CollectHotReturnsHottestFirstBounded) {
    MultiLRUStatsCollector c(4096);
    c.SetFastTier(kFast);
    c.OnCommit("cold", kFast, 10);
    c.OnCommit("hot", kFast, 10);
    for (int i = 0; i < 5; ++i) c.OnAccess("hot", kFast);  // warm band
    c.OnCommit("veryhot", kFast, 10);
    for (int i = 0; i < 10; ++i) c.OnAccess("veryhot", kFast);  // hot band

    AccessStats stats = c.GetHotKeyStats(2);
    ASSERT_EQ(stats.hot_keys.size(), 2u);
    EXPECT_EQ(stats.metric, AccessStatMetric::kFrequency);
    EXPECT_EQ(stats.hot_keys[0].key, "veryhot");  // hottest first
    EXPECT_EQ(stats.hot_keys[1].key, "hot");
    // The hottest-first ordering above reflects frequency; confirm directly.
    EXPECT_GT(c.GetAccessFrequency("veryhot"), c.GetAccessFrequency("hot"));
}

TEST(MultiLRUTest, RemoveDropsFromBandsButSketchRemembers) {
    MultiLRUStatsCollector c(4096);
    c.SetFastTier(kFast);
    c.OnCommit("k", kFast, 10);
    for (int i = 0; i < 6; ++i) c.OnAccess("k", kFast);
    ASSERT_TRUE(BandOfKey(c, "k").has_value());
    const uint64_t freq_before = c.GetAccessFrequency("k");
    EXPECT_GE(freq_before, 6u);

    c.OnDelete("k", kFast);
    EXPECT_FALSE(BandOfKey(c, "k").has_value());        // gone from bands
    EXPECT_EQ(c.GetAccessFrequency("k"), freq_before);  // sketch remembers
}

TEST(MultiLRUTest, NonFastTierAccessAndCommitDoNotEnterBands) {
    MultiLRUStatsCollector c(4096);
    c.SetFastTier(kFast);
    c.OnCommit("s", kSlow, 10);  // committed to the slow tier
    EXPECT_FALSE(BandOfKey(c, "s").has_value());
    for (int i = 0; i < 5; ++i) c.OnAccess("s", kSlow);  // slow-tier hits
    EXPECT_FALSE(BandOfKey(c, "s").has_value());
    EXPECT_GE(c.GetAccessFrequency("s"), 5u);  // frequency still tracked
}

TEST(MultiLRUTest, TierScopedDeleteGuardsGap1) {
    MultiLRUStatsCollector c(4096);
    c.SetFastTier(kFast);
    c.OnCommit("k", kFast, 10);
    ASSERT_TRUE(BandOfKey(c, "k").has_value());

    // A delete on the SLOW tier must NOT evict the fast-tier resident.
    c.OnDelete("k", kSlow);
    EXPECT_TRUE(BandOfKey(c, "k").has_value());

    // A delete on the FAST tier removes it.
    c.OnDelete("k", kFast);
    EXPECT_FALSE(BandOfKey(c, "k").has_value());
}

TEST(MultiLRUTest, FullKeyDeleteRemoves) {
    MultiLRUStatsCollector c(4096);
    c.SetFastTier(kFast);
    c.OnCommit("k", kFast, 10);
    c.OnDelete("k", std::nullopt);  // full-key delete
    EXPECT_FALSE(BandOfKey(c, "k").has_value());
}

TEST(MultiLRUTest, InsertColdestMaintainsStrictSeqOrderingAndByteAccounting) {
    MultiLRU lru(BandThresholds{/*warm=*/3, /*hot=*/8, /*very_hot=*/15});
    lru.Insert("mru_cold", 100, /*freq=*/0);
    lru.InsertColdest("recovered_first", 200, /*freq=*/0);
    lru.InsertColdest("recovered_second", 300, /*freq=*/0);
    lru.InsertColdest("recovered_warm", 400, /*freq=*/4);

    std::vector<MultiLRUEntry> pool;
    size_t cold_count = 0;
    size_t cold_bytes = 0;
    size_t total_bytes = 0;
    lru.CollectEvictionPool(/*max_n=*/10, /*min_cold_byte_ratio=*/0.30,
                            /*min_tail_probe=*/64, /*non_cold_tail_limit=*/512,
                            pool, &cold_count, &cold_bytes, &total_bytes);
    ASSERT_EQ(cold_count, 3u);
    ASSERT_EQ(pool.size(), 4u);
    const uint64_t old_first_seq = pool[1].seq;
    const uint64_t old_first_version = pool[1].version;

    // Same-band resize keeps position/seq, updates byte totals, and advances
    // version so stale prune tokens cannot drop the refreshed entry.
    lru.InsertColdest("recovered_first", 250, /*freq=*/0);
    EXPECT_FALSE(
        lru.RemoveIfVersionMatches("recovered_first", old_first_version));

    lru.CollectEvictionPool(/*max_n=*/10, /*min_cold_byte_ratio=*/0.30,
                            /*min_tail_probe=*/64, /*non_cold_tail_limit=*/512,
                            pool, &cold_count, &cold_bytes, &total_bytes);
    EXPECT_EQ(cold_bytes, 650u);    // 100 + 250 + 300
    EXPECT_EQ(total_bytes, 1050u);  // + 400
    ASSERT_EQ(cold_count, 3u);
    ASSERT_EQ(pool.size(), 4u);
    EXPECT_EQ(pool[0].key, "recovered_second");
    EXPECT_EQ(pool[1].key, "recovered_first");
    EXPECT_EQ(pool[1].seq, old_first_seq);
    EXPECT_NE(pool[1].version, old_first_version);
    EXPECT_EQ(pool[2].key, "mru_cold");
    EXPECT_LT(pool[0].seq, pool[1].seq);
    EXPECT_LT(pool[1].seq, pool[2].seq);

    // Cross-band InsertColdest moves to the new band's LRU end with lower seq,
    // advances version, and transfers band byte accounting cleanly.
    const uint64_t old_warm_version = pool[3].version;
    lru.InsertColdest("recovered_warm", 500, /*freq=*/0);
    EXPECT_FALSE(
        lru.RemoveIfVersionMatches("recovered_warm", old_warm_version));
    lru.CollectEvictionPool(/*max_n=*/10, /*min_cold_byte_ratio=*/0.30,
                            /*min_tail_probe=*/64, /*non_cold_tail_limit=*/512,
                            pool, &cold_count, &cold_bytes, &total_bytes);
    EXPECT_EQ(cold_bytes, 1150u);
    EXPECT_EQ(total_bytes, 1150u);
    ASSERT_EQ(cold_count, 4u);
    ASSERT_EQ(pool.size(), 4u);
    EXPECT_EQ(pool[0].key, "recovered_warm");
    EXPECT_LT(pool[0].seq, pool[1].seq);
    EXPECT_TRUE(lru.RemoveIfVersionMatches("recovered_warm", pool[0].version));
}

TEST(MultiLRUTest, LiveReevalEvictsDecayedKeysInExactRecencyOrder) {
    // Verify that after a sketch halving reset, decayed warm keys are ranked at
    // their live kCold band in exact cross-band recency order:
    //   old_cold < old_warm < new_cold < recent_warm < active_hot
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/64);
    c.SetFastTier(kFast);

    c.OnCommit("old_cold", kFast, 100);
    c.OnCommit("old_warm", kFast, 100);
    for (int i = 0; i < 4; ++i) c.OnAccess("old_warm", kFast);
    c.OnCommit("new_cold", kFast, 100);
    c.OnCommit("recent_warm", kFast, 100);
    for (int i = 0; i < 4; ++i) c.OnAccess("recent_warm", kFast);
    c.OnCommit("active_hot", kFast, 100);
    for (int i = 0; i < 15; ++i) c.OnAccess("active_hot", kFast);

    ASSERT_EQ(BandOfKey(c, "old_cold"), HeatBand::kCold);
    ASSERT_EQ(BandOfKey(c, "old_warm"), HeatBand::kWarm);
    ASSERT_EQ(BandOfKey(c, "new_cold"), HeatBand::kCold);
    ASSERT_EQ(BandOfKey(c, "recent_warm"), HeatBand::kWarm);
    ASSERT_EQ(BandOfKey(c, "active_hot"), HeatBand::kVeryHot);

    // Trigger one halving reset via slow-tier accesses (4 -> 2 < warm=3,
    // 15 -> 7 -> kWarm; refresh active_hot to kHot).
    for (int i = 0; i < 50; ++i) {
        c.OnAccess("filler_" + std::to_string(i), kSlow);
    }
    c.OnAccess("active_hot", kFast);  // 7 -> 8 (kHot)

    const auto victims = c.CollectEvictionCandidates(10);
    ASSERT_EQ(victims.size(), 5u);
    EXPECT_EQ(victims[0].key, "old_cold");
    EXPECT_EQ(victims[0].band, HeatBand::kCold);
    EXPECT_EQ(victims[1].key, "old_warm");
    EXPECT_EQ(victims[1].band, HeatBand::kCold);
    EXPECT_EQ(victims[2].key, "new_cold");
    EXPECT_EQ(victims[2].band, HeatBand::kCold);
    EXPECT_EQ(victims[3].key, "recent_warm");
    EXPECT_EQ(victims[3].band, HeatBand::kCold);
    EXPECT_EQ(victims[4].key, "active_hot");
    EXPECT_EQ(victims[4].band, HeatBand::kHot);
}

TEST(MultiLRUTest, CommitDrivenDecayAgesIdleWarmKeysWithoutFurtherReads) {
    // Regression: in write-heavy workloads (OnCommit >> OnAccess), commits must
    // advance the sketch decay window so idle warm keys still decay even with
    // zero additional read hits.
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/32);
    c.SetFastTier(kFast);

    c.OnCommit("idle_warm", kFast, 10);
    for (int i = 0; i < 4; ++i) c.OnAccess("idle_warm", kFast);
    ASSERT_EQ(BandOfKey(c, "idle_warm"), HeatBand::kWarm);

    // 32 write-only commits (0 accesses) trip the decay threshold (4 -> 2).
    for (int i = 0; i < 32; ++i) {
        c.OnCommit("write_" + std::to_string(i), kFast, 10);
    }
    EXPECT_EQ(BandOfKey(c, "idle_warm"), HeatBand::kCold);
    const auto victims = c.CollectEvictionCandidates(1);
    ASSERT_EQ(victims.size(), 1u);
    EXPECT_EQ(victims[0].key, "idle_warm");  // oldest decayed key evicted first
}

TEST(MultiLRUTest, ColdAdmissionFloorProtectsFreshColdFromOlderWarmOnly) {
    // No sketch resets (huge sample_size):
    // 1) When kCold < 30% of resident bytes and older kWarm entries exist,
    //    older kWarm yields before newer kCold so fresh cold keys are not
    //    starved between resets.
    // 2) kHot / kVeryHot NEVER yield ahead of kCold.
    // 3) Newer kWarm entries NEVER yield ahead of older kCold entries.
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/1'000'000);
    c.SetFastTier(kFast);

    // Insert 10 old warm keys (1000 bytes) + 1 old hot key (100 bytes),
    // then 2 fresh cold keys (200 bytes => 200/1300 = 15.4% < 30%).
    c.OnCommit("old_hot", kFast, 100);
    for (int i = 0; i < 10; ++i) c.OnAccess("old_hot", kFast);
    for (int i = 0; i < 10; ++i) {
        const std::string k = "old_warm_" + std::to_string(i);
        c.OnCommit(k, kFast, 100);
        for (int r = 0; r < 4; ++r) c.OnAccess(k, kFast);
    }
    c.OnCommit("fresh_cold_0", kFast, 100);
    c.OnCommit("fresh_cold_1", kFast, 100);

    // Collect top 13 victims: oldest warm keys must yield ahead of fresh cold,
    // while old_hot remains protected behind fresh_cold.
    const auto victims = c.CollectEvictionCandidates(13);
    ASSERT_EQ(victims.size(), 13u);
    EXPECT_EQ(victims[0].key, "old_warm_0");
    EXPECT_EQ(victims[1].key, "old_warm_1");
    EXPECT_EQ(victims.back().key, "old_hot");

    // Verify newer kWarm does NOT yield ahead of older kCold even when
    // kCold < 30%.
    MultiLRUStatsCollector c2(/*sketch_capacity=*/4096, BandThresholds{},
                              /*sample_size=*/1'000'000);
    c2.SetFastTier(kFast);
    c2.OnCommit("older_cold", kFast, 100);
    for (int i = 0; i < 5; ++i) {
        const std::string k = "newer_warm_" + std::to_string(i);
        c2.OnCommit(k, kFast, 100);
        for (int r = 0; r < 4; ++r) c2.OnAccess(k, kFast);
    }
    const auto v2 = c2.CollectEvictionCandidates(6);
    ASSERT_EQ(v2.size(), 6u);
    EXPECT_EQ(v2[0].key, "older_cold");

    // 4) Projected post-eviction floor with a single large fresh cold key:
    //    60B older warm + 40B fresh cold (40% >= 30% pre-eviction, but evicting
    //    it would drop cold to 0/60 = 0% < 30%). Even with max_n = 1, the older
    //    warm key must yield first.
    MultiLRUStatsCollector c3(/*sketch_capacity=*/4096, BandThresholds{},
                              /*sample_size=*/1'000'000);
    c3.SetFastTier(kFast);
    c3.OnCommit("older_warm", kFast, 60);
    for (int r = 0; r < 4; ++r) c3.OnAccess("older_warm", kFast);
    c3.OnCommit("large_fresh_cold", kFast, 40);
    const auto v3 = c3.CollectEvictionCandidates(/*max_n=*/1);
    ASSERT_EQ(v3.size(), 1u);
    EXPECT_EQ(v3[0].key, "older_warm");

    // 5) Mid-batch floor crossing: 40B older warm + 20B cold_a + 20B cold_b
    //    (50% cold initially). Evicting cold_a leaves 20/60 = 33.3% >= 30%, so
    //    slot 1 picks cold_a; evicting cold_b next would leave 0/40 = 0% < 30%,
    //    so slot 2 yields to older_warm instead of draining cold_b.
    MultiLRUStatsCollector c4(/*sketch_capacity=*/4096, BandThresholds{},
                              /*sample_size=*/1'000'000);
    c4.SetFastTier(kFast);
    c4.OnCommit("older_warm", kFast, 40);
    for (int r = 0; r < 4; ++r) c4.OnAccess("older_warm", kFast);
    c4.OnCommit("cold_a", kFast, 20);
    c4.OnCommit("cold_b", kFast, 20);
    const auto v4 = c4.CollectEvictionCandidates(2);
    ASSERT_EQ(v4.size(), 2u);
    EXPECT_EQ(v4[0].key, "cold_a");
    EXPECT_EQ(v4[1].key, "older_warm");
}

TEST(MultiLRUTest, StoredColdPromotedViaSlowTierIsProtectedOverWarm) {
    // Regression: a key committed cold to the fast tier whose live sketch
    // frequency is promoted to kVeryHot via slow-tier reads (leaving its stored
    // fast-tier band as kCold) must be re-ranked to kVeryHot during eviction
    // selection and never evicted ahead of a cooler warm key.
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/1'000'000);
    c.SetFastTier(kFast);
    c.OnCommit("cold_then_slow_hot", kFast, 100);
    c.OnCommit("warm_victim", kFast, 100);
    for (int r = 0; r < 4; ++r) c.OnAccess("warm_victim", kFast);
    for (int r = 0; r < 15; ++r) c.OnAccess("cold_then_slow_hot", kSlow);

    const auto one = c.CollectEvictionCandidates(/*max_n=*/1);
    ASSERT_EQ(one.size(), 1u);
    EXPECT_EQ(one[0].key, "warm_victim");
    EXPECT_EQ(one[0].band, HeatBand::kWarm);

    const auto both = c.CollectEvictionCandidates(/*max_n=*/2);
    ASSERT_EQ(both.size(), 2u);
    EXPECT_EQ(both[0].key, "warm_victim");
    EXPECT_EQ(both[1].key, "cold_then_slow_hot");
    EXPECT_EQ(both[1].band, HeatBand::kVeryHot);
}

TEST(MultiLRUTest, DecayedColdBytesCountTowardProjectedColdFloor) {
    // Regression: sampled non-cold keys that decayed to live kCold must count
    // toward live cold bytes when projecting the 30% admission floor.
    // Order oldest -> newest:
    //   live_warm (40B, freq 8 -> 4 after 1 reset => still kWarm)
    //   stored_cold (80B, freq 0 => kCold)
    //   decayed_cold (80B, freq 4 -> 2 after 1 reset => live kCold)
    // Evicting stored_cold leaves 80/120 = 66.7% >= 30% live cold, so
    // stored_cold (not the warmer 40B live_warm) must be selected at max_n=1.
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/64);
    c.SetFastTier(kFast);
    c.OnCommit("live_warm", kFast, 40);
    for (int r = 0; r < 8; ++r) c.OnAccess("live_warm", kFast);
    c.OnCommit("stored_cold", kFast, 80);
    c.OnCommit("decayed_cold", kFast, 80);
    for (int r = 0; r < 4; ++r) c.OnAccess("decayed_cold", kFast);

    // Trigger exactly one halving reset (live_warm: 8 -> 4 kWarm;
    // decayed_cold: 4 -> 2 kCold).
    for (int i = 0; i < 52; ++i) {
        c.OnAccess("df_floor_" + std::to_string(i), kSlow);
    }

    const auto one = c.CollectEvictionCandidates(/*max_n=*/1);
    ASSERT_EQ(one.size(), 1u);
    EXPECT_EQ(one[0].key, "stored_cold");
    EXPECT_EQ(one[0].band, HeatBand::kCold);
}

TEST(MultiLRUTest, BelowFloorOlderColdStillEvictsBeforeNewerDecayedKey) {
    // Regression: when cold_bytes < 30% of total_bytes, a newer decayed warm
    // key must NOT jump ahead of an older cold key (strict seq merge between
    // live-cold pools comes first).
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/32);
    c.SetFastTier(kFast);
    c.OnCommit("older_cold", kFast, 10);
    c.OnCommit("newer_decayed", kFast, 90);
    for (int r = 0; r < 4; ++r) c.OnAccess("newer_decayed", kFast);
    ASSERT_EQ(BandOfKey(c, "newer_decayed"), HeatBand::kWarm);

    for (int i = 0; i < 32; ++i) {
        c.OnAccess("df_" + std::to_string(i), kSlow);
    }
    const auto victims = c.CollectEvictionCandidates(2);
    ASSERT_EQ(victims.size(), 2u);
    EXPECT_EQ(victims[0].key, "older_cold");
    EXPECT_EQ(victims[1].key, "newer_decayed");
}

TEST(MultiLRUTest, TinyMaxNProbeFindsDecayedKeyPastSlowTierPromotedEntry) {
    // Regression: with max_n=1 and two warm keys that decayed to cold, reading
    // the older one from the slow tier promotes its live sketch frequency to
    // very-hot while leaving its stored fast-tier list position unchanged;
    // bounded tail probing + live BatchEstimate must still look past that
    // entry and select the remaining decayed key instead of the very-hot one.
    MultiLRUStatsCollector c(/*sketch_capacity=*/4096, BandThresholds{},
                             /*sample_size=*/64);
    c.SetFastTier(kFast);
    c.OnCommit("promoted_via_slow", kFast, 100);
    for (int r = 0; r < 4; ++r) c.OnAccess("promoted_via_slow", kFast);
    c.OnCommit("still_decayed", kFast, 100);
    for (int r = 0; r < 4; ++r) c.OnAccess("still_decayed", kFast);

    // Decay both warm keys (4 -> 2 < warm=3).
    for (int i = 0; i < 64; ++i) {
        c.OnAccess("sf_" + std::to_string(i), kSlow);
    }
    // Promote the older key via slow-tier reads to kVeryHot.
    for (int r = 0; r < 15; ++r) {
        c.OnAccess("promoted_via_slow", kSlow);
    }

    const auto victims = c.CollectEvictionCandidates(/*max_n=*/1);
    ASSERT_EQ(victims.size(), 1u);
    EXPECT_EQ(victims[0].key, "still_decayed");
    EXPECT_EQ(victims[0].band, HeatBand::kCold);
}

TEST(MultiLRUTest, PruneIfUnchangedGuardsAgainstConcurrentRecreation) {
    MultiLRUStatsCollector c(4096);
    c.SetFastTier(kFast);
    c.OnCommit("k", kFast, 64);
    const auto v1 = c.CollectEvictionCandidates(1);
    ASSERT_EQ(v1.size(), 1u);

    // Same-band Touch advances version: stale prune must be a no-op.
    c.OnAccess("k", kFast);
    EXPECT_FALSE(c.PruneIfUnchanged("k", v1[0].version));
    ASSERT_TRUE(BandOfKey(c, "k").has_value());
    const auto v2 = c.CollectEvictionCandidates(1);
    ASSERT_EQ(v2.size(), 1u);
    EXPECT_GT(v2[0].version, v1[0].version);

    // Actual Delete + Re-Commit allocates a fresh monotonically higher version,
    // so a delayed prune with the pre-delete token cannot drop the replacement.
    c.OnDelete("k", kFast);
    c.OnCommit("k", kFast, 64);
    EXPECT_FALSE(c.PruneIfUnchanged("k", v2[0].version));
    ASSERT_TRUE(BandOfKey(c, "k").has_value());

    // Matching current version prunes cleanly.
    const auto v3 = c.CollectEvictionCandidates(1);
    ASSERT_EQ(v3.size(), 1u);
    EXPECT_GT(v3[0].version, v2[0].version);
    EXPECT_TRUE(c.PruneIfUnchanged("k", v3[0].version));
    EXPECT_FALSE(BandOfKey(c, "k").has_value());
}

TEST(MultiLRUTest, DecayedHotKeysBeyond512DrainAheadOfFreshCold) {
    // Regression: once sketch resets have occurred, >512 decayed entries
    // sitting in lists_[kHot] must all be sampled during a large eviction pass
    // (up to kMaxDecayedTailProbe=4096) instead of truncating at 512 and
    // evicting freshly committed kCold arrivals.
    MultiLRUStatsCollector c(/*sketch_capacity=*/8192, BandThresholds{},
                             /*sample_size=*/6000);
    c.SetFastTier(kFast);

    constexpr size_t kDecayedHot = 600;
    constexpr size_t kFreshCold = 200;
    for (size_t i = 0; i < kDecayedHot; ++i) {
        const std::string k = "hot_" + std::to_string(i);
        c.OnCommit(k, kFast, 64);
        for (int r = 0; r < 8; ++r) {
            c.OnAccess(k, kFast);  // freq=8 -> stored in kHot
        }
    }
    ASSERT_EQ(BandOfKey(c, "hot_0"), HeatBand::kHot);
    ASSERT_EQ(BandOfKey(c, "hot_599"), HeatBand::kHot);

    // Drive two sketch resets via slow-tier accesses (8 -> 4 -> 2 < warm=3).
    // 600 * (1 commit + 8 accesses) = 5400 < sample_size=6000, so zero resets
    // occur during setup; 400 * 12 = 4800 slow accesses then cross 6000 twice.
    for (int i = 0; i < 400; ++i) {
        const std::string dk = "decay_driver_" + std::to_string(i);
        for (int r = 0; r < 12; ++r) {
            c.OnAccess(dk, kSlow);
        }
    }
    ASSERT_LT(c.GetAccessFrequency("hot_0"), 3u);
    ASSERT_LT(c.GetAccessFrequency("hot_599"), 3u);

    for (size_t i = 0; i < kFreshCold; ++i) {
        c.OnCommit("fresh_" + std::to_string(i), kFast, 64);
    }

    const auto victims = c.CollectEvictionCandidates(kDecayedHot);
    ASSERT_EQ(victims.size(), kDecayedHot);
    size_t fresh_evicted = 0;
    for (const auto& v : victims) {
        if (v.key.rfind("fresh_", 0) == 0) {
            ++fresh_evicted;
        }
    }
    EXPECT_EQ(fresh_evicted, 0u);
}

}  // namespace
}  // namespace mooncake
