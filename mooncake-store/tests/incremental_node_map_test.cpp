#include "common/incremental_node_map.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/transparent_string_hash.h"

namespace mooncake::test {
namespace {

struct NonMovableValue {
    std::mutex mu;
    int value = 0;

    explicit NonMovableValue(int v = 0) : value(v) {}
    NonMovableValue(const NonMovableValue&) = delete;
    NonMovableValue& operator=(const NonMovableValue&) = delete;
    NonMovableValue(NonMovableValue&&) = delete;
    NonMovableValue& operator=(NonMovableValue&&) = delete;
};

struct CollidingHash {
    size_t operator()(const std::string&) const noexcept { return 42; }
    size_t operator()(std::string_view) const noexcept { return 42; }
};

// Deterministic hash so the insertion that triggers a split and moves the new
// node is the same on every standard library.
struct FnvHash {
    size_t operator()(std::string_view value) const noexcept {
        uint64_t hash = 1469598103934665603ULL;
        for (unsigned char c : value) {
            hash ^= c;
            hash *= 1099511628211ULL;
        }
        return static_cast<size_t>(hash);
    }
};

TEST(IncrementalNodeMapTest, EmptyStateAndDropInOperations) {
    IncrementalNodeMap<std::string, int, TransparentStringHash, std::equal_to<>>
        map;
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.size(), 0u);
    EXPECT_EQ(map.bucket_count(), 0u);
    EXPECT_EQ(map.split_count(), 0u);
    EXPECT_EQ(map.begin(), map.end());
    EXPECT_EQ(map.find(std::string_view("missing")), map.end());
    EXPECT_EQ(map.erase(std::string_view("missing")), 0u);

    auto [it1, inserted1] = map.try_emplace("alpha", 10);
    ASSERT_TRUE(inserted1);
    EXPECT_EQ(it1->first, "alpha");
    EXPECT_EQ(it1->second, 10);

    auto [it2, inserted2] = map.try_emplace("alpha", 99);
    EXPECT_FALSE(inserted2);
    EXPECT_EQ(it2, it1);
    EXPECT_EQ(it2->second, 10);

    // Transparent lookup via string_view and PrehashedStringView.
    const std::string_view alpha_sv = "alpha";
    EXPECT_EQ(map.find(alpha_sv)->second, 10);
    const PrehashedStringView prehashed{alpha_sv,
                                        TransparentStringHash{}(alpha_sv)};
    EXPECT_EQ(map.find(prehashed)->second, 10);

    EXPECT_EQ(map.erase(alpha_sv), 1u);
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.find(alpha_sv), map.end());
}

TEST(IncrementalNodeMapTest,
     NonMovableValuesPreserveAddressesAcrossGrowAndShrink) {
    IncrementalNodeMap<std::string, NonMovableValue, TransparentStringHash,
                       std::equal_to<>>
        map;
    constexpr int kCount = 4500;
    std::unordered_map<std::string,
                       std::pair<const std::string*, const NonMovableValue*>>
        addrs;

    bool saw_partial_split = false;
    for (int i = 0; i < kCount; ++i) {
        std::string key = "node_" + std::to_string(i);
        auto [it, ok] = map.try_emplace(key, i);
        ASSERT_TRUE(ok);
        addrs.emplace(key, std::make_pair(&it->first, &it->second));
        if (map.bucket_count() >= 1024 &&
            map.split_count() < map.bucket_count()) {
            saw_partial_split = true;
        }
    }
    EXPECT_TRUE(saw_partial_split);
    EXPECT_EQ(map.size(), static_cast<size_t>(kCount));
    const size_t high_water = map.bucket_count();
    EXPECT_GE(high_water, 4096u);

    // Every surviving key keeps its exact Key and Value addresses.
    for (int i = 0; i < kCount; ++i) {
        std::string key = "node_" + std::to_string(i);
        auto it = map.find(key);
        ASSERT_NE(it, map.end());
        EXPECT_EQ(&it->first, addrs.at(key).first);
        EXPECT_EQ(&it->second, addrs.at(key).second);
        EXPECT_EQ(it->second.value, i);
    }

    // Shrink down to 64 live keys and verify bucket reclamation + stability.
    constexpr int kKeep = 64;
    for (int i = kKeep; i < kCount; ++i) {
        EXPECT_EQ(map.erase("node_" + std::to_string(i)), 1u);
    }
    EXPECT_EQ(map.size(), static_cast<size_t>(kKeep));
    EXPECT_LE(map.bucket_count(), decltype(map)::kDefaultMinShrinkBuckets);
    EXPECT_LT(map.bucket_count(), high_water / 2);

    for (int i = 0; i < kKeep; ++i) {
        std::string key = "node_" + std::to_string(i);
        auto it = map.find(key);
        ASSERT_NE(it, map.end());
        EXPECT_EQ(&it->first, addrs.at(key).first);
        EXPECT_EQ(&it->second, addrs.at(key).second);
        EXPECT_EQ(it->second.value, i);
    }

    // Draining to 0 reclaims buckets completely.
    for (int i = 0; i < kKeep; ++i) {
        EXPECT_EQ(map.erase("node_" + std::to_string(i)), 1u);
    }
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
}

TEST(IncrementalNodeMapTest, OffLockHooksAndNodeHandleExtraction) {
    using Map = IncrementalNodeMap<std::string, NonMovableValue,
                                   TransparentStringHash, std::equal_to<>>;
    Map map(/*grow_load_num=*/768, /*shrink_load_num=*/192);

    std::vector<Map::Node*> nodes;
    constexpr size_t kCount = 2600;
    size_t grow_swaps = 0;
    for (size_t i = 0; i < kCount; ++i) {
        const std::string key = "offlock_" + std::to_string(i);
        if (const auto plan = map.PlannedGrow()) {
            auto buf = Map::AllocateBuckets(plan);
            auto retired = map.CommitBuckets(std::move(buf));
            if (i > 0) {
                EXPECT_FALSE(retired.empty());
                EXPECT_EQ(retired.bucket_count() * 2, map.bucket_count());
                ++grow_swaps;
            }
        }
        const PrehashedStringView ph{key, TransparentStringHash{}(key)};
        auto [it, created] = map.try_emplace_no_resize(ph, key, int(i));
        ASSERT_TRUE(created);
        nodes.push_back(&it.node());
    }
    EXPECT_GT(grow_swaps, 0u);
    EXPECT_EQ(map.size(), kCount);

    // Committing a stale/mismatched buffer is rejected cleanly and returned.
    {
        auto stale =
            Map::AllocateBuckets({map.bucket_count(), Map::ResizeKind::kGrow});
        const size_t stale_bc = stale.bucket_count();
        auto rejected = map.CommitBuckets(std::move(stale));
        EXPECT_FALSE(rejected.empty());
        EXPECT_EQ(rejected.bucket_count(), stale_bc);
    }

    // Extract via Node& (O(1) iterator_to) and shrink backing buckets off-lock.
    size_t shrink_swaps = 0;
    const size_t peak_buckets = map.bucket_count();
    for (size_t i = 0; i + 32 < kCount; ++i) {
        auto nh = map.extract_node(*nodes[i]);
        EXPECT_EQ(nh.get(), nodes[i]);
        if (const auto plan = map.PlannedShrink()) {
            auto buf = Map::AllocateBuckets(plan);
            auto retired = map.CommitBuckets(std::move(buf));
            EXPECT_FALSE(retired.empty());
            EXPECT_EQ(retired.bucket_count(), map.bucket_count() * 2);
            ++shrink_swaps;
        }
    }
    EXPECT_GT(shrink_swaps, 0u);
    EXPECT_LT(map.bucket_count(), peak_buckets);

    // Drain remaining and verify ReleaseIfEmpty returns the last buffer.
    for (size_t i = kCount - 32; i < kCount; ++i) {
        auto nh = map.extract_node(*nodes[i]);
        EXPECT_EQ(nh.get(), nodes[i]);
    }
    EXPECT_TRUE(map.empty());
    auto final_buf = map.ReleaseIfEmpty();
    EXPECT_FALSE(final_buf.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
}

TEST(IncrementalNodeMapTest, IteratorEraseAndHeavyHashCollisions) {
    IncrementalNodeMap<std::string, int, CollidingHash, std::equal_to<>> map;
    constexpr int kCount = 120;
    for (int i = 0; i < kCount; ++i) {
        auto [it, ok] = map.try_emplace("c_" + std::to_string(i), i);
        ASSERT_TRUE(ok);
    }
    EXPECT_EQ(map.size(), static_cast<size_t>(kCount));

    // Standard erase-while-iterating loop must visit every entry exactly once.
    std::unordered_set<std::string> visited;
    for (auto it = map.begin(); it != map.end();) {
        EXPECT_TRUE(visited.insert(it->first).second);
        if (it->second % 2 == 0) {
            it = map.erase(it);
        } else {
            ++it;
        }
    }
    EXPECT_EQ(visited.size(), static_cast<size_t>(kCount));
    EXPECT_EQ(map.size(), static_cast<size_t>(kCount / 2));
    for (int i = 0; i < kCount; ++i) {
        auto it = map.find("c_" + std::to_string(i));
        if (i % 2 == 0) {
            EXPECT_EQ(it, map.end());
        } else {
            ASSERT_NE(it, map.end());
            EXPECT_EQ(it->second, i);
        }
    }
}

TEST(IncrementalNodeMapTest, NoHysteresisOscillationAcrossThresholds) {
    IncrementalNodeMap<std::string, int, TransparentStringHash, std::equal_to<>>
        map(/*grow_load_num=*/768, /*shrink_load_num=*/256);

    // Grow to 2048 fully split buckets, then drop to exactly the 25% shrink
    // boundary (512 keys) without triggering merges.
    std::vector<std::string> keys;
    while (!(map.bucket_count() == 2048 &&
             map.split_count() == map.bucket_count())) {
        keys.push_back("h_" + std::to_string(keys.size()));
        ASSERT_TRUE(map.try_emplace(keys.back(), 1).second);
    }
    while (map.size() > 512) {
        ASSERT_EQ(map.erase(keys.back()), 1u);
        keys.pop_back();
    }
    ASSERT_EQ(map.size(), 512u);
    ASSERT_EQ(map.bucket_count(), 2048u);
    ASSERT_EQ(map.split_count(), 2048u);

    // Inserting at 512 keys must stay below the split deadband; otherwise
    // every delete/insert pair would move buckets in opposite directions.
    for (int rep = 0; rep < 8; ++rep) {
        ASSERT_EQ(map.erase("h_" + std::to_string(rep)), 1u);
        const size_t split_after_erase = map.split_count();
        const std::string osc = "osc_" + std::to_string(rep);
        ASSERT_TRUE(map.try_emplace(osc, rep).second);
        EXPECT_EQ(map.split_count(), split_after_erase);

        ASSERT_EQ(map.erase(osc), 1u);
        const size_t split_after_second_erase = map.split_count();
        ASSERT_TRUE(
            map.try_emplace("h_" + std::to_string(512 + rep), rep).second);
        EXPECT_EQ(map.split_count(), split_after_second_erase);
        EXPECT_EQ(map.bucket_count(), 2048u);
    }
}

TEST(IncrementalNodeMapTest,
     CustomMinShrinkBucketsAndDuplicateTryEmplaceDoNotChurnOrInvalidate) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map;
    for (int i = 0; i < 900; ++i) {
        ASSERT_TRUE(map.try_emplace("k_" + std::to_string(i), i).second);
    }
    EXPECT_GE(map.bucket_count(), 1024u);

    // Duplicate try_emplace must neither rehash/split nor invalidate iterators,
    // even when PlannedGrow() is active or split_count() < bucket_count().
    while (!map.PlannedGrow()) {
        const size_t next_id = map.size();
        ASSERT_TRUE(
            map.try_emplace("k_" + std::to_string(next_id), int(next_id))
                .second);
    }
    const size_t bc_before = map.bucket_count();
    const size_t sc_before = map.split_count();
    auto begin_it = map.begin();
    const Map& cmap = map;
    auto cbegin_it = cmap.cbegin();
    EXPECT_EQ(begin_it, cbegin_it);
    EXPECT_TRUE(cmap.contains(std::string_view("k_0")));
    EXPECT_FALSE(cmap.contains(std::string_view("absent")));

    auto [dup_it, inserted] = map.try_emplace("k_0", 999);
    EXPECT_FALSE(inserted);
    EXPECT_EQ(dup_it->second, 0);
    EXPECT_EQ(map.bucket_count(), bc_before);
    EXPECT_EQ(map.split_count(), sc_before);
    // Iterators remained valid and traverse all elements cleanly.
    size_t walked = 0;
    for (auto it = begin_it; it != map.end(); ++it) {
        ++walked;
    }
    EXPECT_EQ(walked, map.size());

    // Custom min_shrink_buckets < 1024 must commit down to 128.
    map.set_thresholds(Map::kDefaultGrowLoadNum, Map::kDefaultShrinkLoadNum,
                       /*min_shrink_buckets=*/128);
    const size_t total = map.size();
    for (size_t i = 20; i < total; ++i) {
        EXPECT_EQ(map.erase("k_" + std::to_string(i)), 1u);
    }
    EXPECT_EQ(map.size(), 20u);
    EXPECT_EQ(map.bucket_count(), 128u);

    // min_shrink_buckets < kDefaultInitialBuckets (e.g., 0) clamps to 16
    // without rejecting buffers or getting stuck.
    map.set_thresholds(Map::kDefaultGrowLoadNum, Map::kDefaultShrinkLoadNum,
                       /*min_shrink_buckets=*/0);
    for (size_t i = 2; i < 20; ++i) {
        EXPECT_EQ(map.erase("k_" + std::to_string(i)), 1u);
    }
    EXPECT_EQ(map.size(), 2u);
    EXPECT_EQ(map.bucket_count(), Map::kDefaultInitialBuckets);
    EXPECT_FALSE(map.PlannedShrink());

    // Moved-from BucketBuffer reports empty() and bucket_count() == 0, and
    // CommitBuckets rejects oversized buffers on an empty map.
    map.clear();
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
    EXPECT_EQ(map.extract("k_0"), nullptr);

    auto big = Map::AllocateBuckets({2048, Map::ResizeKind::kInit});
    auto rejected = map.CommitBuckets(std::move(big));
    EXPECT_TRUE(big.empty());
    EXPECT_EQ(big.bucket_count(), 0u);
    EXPECT_FALSE(rejected.empty());
    EXPECT_EQ(rejected.bucket_count(), 2048u);
    EXPECT_EQ(map.bucket_count(), 0u);

    auto tiny = Map::AllocateBuckets(map.PlannedGrow());
    auto retired = map.CommitBuckets(std::move(tiny));
    EXPECT_TRUE(retired.empty());
    EXPECT_TRUE(tiny.empty());
    EXPECT_EQ(tiny.bucket_count(), 0u);
    EXPECT_EQ(map.bucket_count(), Map::kDefaultInitialBuckets);
}

TEST(IncrementalNodeMapTest, MinShrinkFloorRoundsUpToPowerOfTwo) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map(/*grow_load_num=*/768, /*shrink_load_num=*/256,
            /*min_shrink_buckets=*/100);
    EXPECT_EQ(map.min_shrink_buckets(), 128u);
    constexpr size_t kCount = 80;
    for (size_t i = 0; i < kCount; ++i) {
        ASSERT_TRUE(
            map.try_emplace("floor_" + std::to_string(i), int(i)).second);
    }
    ASSERT_EQ(map.bucket_count(), 128u);
    for (size_t i = 20; i < kCount; ++i) {
        ASSERT_EQ(map.erase("floor_" + std::to_string(i)), 1u);
    }
    EXPECT_EQ(map.size(), 20u);
    EXPECT_EQ(map.bucket_count(), 128u);
}

TEST(IncrementalNodeMapTest, ReturnedIteratorRemainsValidAfterStepGrow) {
    using Map = IncrementalNodeMap<std::string, int, FnvHash, std::equal_to<>>;
    Map map;
    for (int i = 0; i < 200; ++i) {
        const std::string key = "key_" + std::to_string(i);
        auto [it, inserted] = map.try_emplace(key, i);
        ASSERT_TRUE(inserted);

        auto expected = map.begin();
        while (expected != map.end() && &*expected != &*it) {
            ++expected;
        }
        ASSERT_NE(expected, map.end());

        auto current = it;
        while (expected != map.end()) {
            ASSERT_NE(current, map.end());
            ASSERT_EQ(&*current, &*expected);
            ++expected;
            ++current;
        }
        ASSERT_EQ(current, map.end());
    }
    EXPECT_EQ(map.size(), 200u);
}

TEST(IncrementalNodeMapTest, EraseReturnedIteratorAfterStepGrow) {
    using Map = IncrementalNodeMap<std::string, int, FnvHash, std::equal_to<>>;
    Map map;
    for (int i = 0; i <= 4; ++i) {
        const std::string key = "key_" + std::to_string(i);
        auto [it, inserted] =
            map.try_emplace_no_resize(key, std::string(key), i);
        ASSERT_TRUE(inserted);
        if (i == 4) {
            map.erase(it);
        }
    }
    EXPECT_EQ(map.size(), 4u);
    EXPECT_EQ(map.find(std::string("key_4")), map.end());
    for (int i = 0; i < 4; ++i) {
        auto it = map.find("key_" + std::to_string(i));
        ASSERT_NE(it, map.end());
        EXPECT_EQ(it->second, i);
    }
}

TEST(IncrementalNodeMapTest, ConstIteratorTraitsAndEmptyShortCircuit) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    static_assert(std::is_same_v<Map::iterator::value_type, Map::value_type>);
    static_assert(
        std::is_same_v<Map::const_iterator::value_type, Map::value_type>);
    static_assert(std::is_same_v<decltype(*std::declval<Map::iterator>()),
                                 Map::value_type&>);
    static_assert(std::is_same_v<decltype(*std::declval<Map::const_iterator>()),
                                 const Map::value_type&>);

    Map map;
    auto init = Map::AllocateBuckets(map.PlannedGrow());
    auto retired = map.CommitBuckets(std::move(init));
    ASSERT_TRUE(retired.empty());
    ASSERT_TRUE(map.empty());
    ASSERT_EQ(map.bucket_count(), 16u);
    EXPECT_EQ(map.begin(), map.end());
    const Map& cmap = map;
    EXPECT_EQ(cmap.begin(), cmap.end());
    EXPECT_EQ(map.find("only"), map.end());
    EXPECT_FALSE(map.contains("only"));
    EXPECT_EQ(map.extract("only"), nullptr);
}

TEST(IncrementalNodeMapTest, TryEmplaceNoResizeViewIntoMovedKey) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map;
    std::string key = "x";
    const std::string_view view(key);
    auto [it, inserted] = map.try_emplace_no_resize(view, std::move(key), 1);
    ASSERT_TRUE(inserted);
    EXPECT_EQ(it->first, "x");
    EXPECT_EQ(it->second, 1);
}

TEST(IncrementalNodeMapTest, ExtractAndIteratorTo) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map;
    auto [it, inserted] = map.try_emplace("a", 7);
    ASSERT_TRUE(inserted);
    EXPECT_EQ(map.iterator_to(it.node()), it);
    const Map& cmap = map;
    EXPECT_EQ(cmap.iterator_to(it.node()), cmap.begin());
    auto removed = map.extract(std::string_view("a"));
    ASSERT_NE(removed, nullptr);
    EXPECT_EQ(removed->entry.first, "a");
    EXPECT_EQ(removed->entry.second, 7);
    EXPECT_TRUE(map.empty());
}

TEST(IncrementalNodeMapTest, CommitBucketsAcceptsSlightlyStaleGrowBuffer) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map;
    std::vector<std::string> keys;
    while (true) {
        const auto plan = map.PlannedGrow();
        if (map.bucket_count() != 0 &&
            plan.target_buckets == map.bucket_count() * 2) {
            break;
        }
        keys.push_back("g_" + std::to_string(keys.size()));
        ASSERT_TRUE(map.try_emplace(keys.back(), 1).second);
    }
    const size_t old_bc = map.bucket_count();
    const auto plan = map.PlannedGrow();
    ASSERT_EQ(plan.target_buckets, old_bc * 2);
    auto buf = Map::AllocateBuckets(plan);
    ASSERT_EQ(map.erase(keys.back()), 1u);
    keys.pop_back();
    EXPECT_FALSE(map.PlannedGrow());
    auto retired = map.CommitBuckets(std::move(buf));
    EXPECT_FALSE(retired.empty());
    EXPECT_EQ(retired.bucket_count(), old_bc);
    EXPECT_EQ(map.bucket_count(), plan.target_buckets);
}

TEST(IncrementalNodeMapTest, IteratorEraseDrainsWholeMap) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map;
    constexpr int kCount = 200;
    for (int i = 0; i < kCount; ++i) {
        ASSERT_TRUE(map.try_emplace("drain_" + std::to_string(i), i).second);
    }
    int erased = 0;
    for (auto it = map.begin(); it != map.end();) {
        it = map.erase(it);
        ++erased;
    }
    EXPECT_EQ(erased, kCount);
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.begin(), map.end());
    EXPECT_GT(map.bucket_count(), 0u);
    auto retired = map.ReleaseIfEmpty();
    EXPECT_FALSE(retired.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
}

TEST(IncrementalNodeMapTest, StaleShrinkCommitCannotReinitializeReleasedMap) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map(Map::kDefaultGrowLoadNum, Map::kDefaultShrinkLoadNum,
            /*min_shrink_buckets=*/0);
    std::vector<std::string> keys;
    while (map.PlannedGrow().target_buckets != 32) {
        keys.push_back("stale_" + std::to_string(keys.size()));
        ASSERT_TRUE(map.try_emplace(keys.back(), int(keys.size())).second);
    }
    auto grow = Map::AllocateBuckets(map.PlannedGrow());
    auto grow_retired = map.CommitBuckets(std::move(grow));
    ASSERT_FALSE(grow_retired.empty());
    ASSERT_EQ(map.bucket_count(), 32u);
    ASSERT_EQ(map.split_count(), 16u);
    for (size_t i = 3; i < keys.size(); ++i) {
        ASSERT_NE(map.extract(keys[i]), nullptr);
    }
    ASSERT_EQ(map.size(), 3u);
    const auto shrink_plan = map.PlannedShrink();
    ASSERT_EQ(shrink_plan.target_buckets, 16u);

    auto shrink = Map::AllocateBuckets(shrink_plan);
    map.clear();
    auto rejected = map.CommitBuckets(std::move(shrink));
    EXPECT_FALSE(rejected.empty());
    EXPECT_EQ(rejected.bucket_count(), 16u);
    EXPECT_EQ(map.bucket_count(), 0u);
}

TEST(IncrementalNodeMapTest, LowShrinkThresholdMakesProgress) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map(/*grow_load_num=*/768, /*shrink_load_num=*/32);
    while (map.bucket_count() < 2048) {
        ASSERT_TRUE(map.try_emplace("low_" + std::to_string(map.size()),
                                    int(map.size()))
                        .second);
    }
    while (map.size() > 32) {
        auto it = map.begin();
        const std::string key = it->first;
        ASSERT_EQ(map.erase(key), 1u);
    }
    EXPECT_LE(map.bucket_count(), 1024u);
}

TEST(IncrementalNodeMapTest, SparseIteratorDrainStillShrinks) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map;
    size_t next = 0;
    while (map.bucket_count() < 2048) {
        ASSERT_TRUE(
            map.try_emplace("sparse_" + std::to_string(next++), 1).second);
    }
    const size_t before = map.bucket_count();
    while (map.size() > 40) {
        (void)map.erase(map.begin());
    }
    while (map.size() > 1) {
        const std::string key = map.begin()->first;
        const size_t split_before = map.split_count();
        ASSERT_EQ(map.erase(key), 1u);
        const size_t split_after = map.split_count();
        const size_t merged =
            split_before >= split_after ? split_before - split_after : 0;
        EXPECT_LE(merged, Map::kMaxAdaptiveShrinkSteps);
    }
    EXPECT_LT(map.bucket_count(), before);
    EXPECT_LE(map.bucket_count(), 1024u);
}

TEST(IncrementalNodeMapTest, EraseLastReleasesTinyTable) {
    using Map = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                   std::equal_to<>>;
    Map map(Map::kDefaultGrowLoadNum, Map::kDefaultShrinkLoadNum,
            /*min_shrink_buckets=*/0);
    std::vector<std::string> keys;
    while (map.bucket_count() < 128) {
        keys.push_back("tiny_" + std::to_string(keys.size()));
        ASSERT_TRUE(map.try_emplace(keys.back(), int(keys.size())).second);
    }
    for (size_t i = 1; i < keys.size(); ++i) {
        ASSERT_EQ(map.erase(keys[i]), 1u);
    }
    ASSERT_EQ(map.size(), 1u);
    ASSERT_EQ(map.bucket_count(), 16u);
    ASSERT_EQ(map.erase(keys[0]), 1u);
    EXPECT_EQ(map.bucket_count(), 0u);
}

TEST(IncrementalNodeMapTest, DefaultHashTryEmplaceConvertsKeyOnce) {
    IncrementalNodeMap<std::string, int> map;
    auto [sv_it, sv_ok] = map.try_emplace(std::string_view("a"), 1);
    ASSERT_TRUE(sv_ok);
    EXPECT_EQ(sv_it->first, "a");
    auto [lit_it, lit_ok] = map.try_emplace("b", 2);
    ASSERT_TRUE(lit_ok);
    EXPECT_EQ(lit_it->first, "b");
    auto [dup_it, dup_ok] = map.try_emplace(std::string_view("a"), 3);
    EXPECT_FALSE(dup_ok);
    EXPECT_EQ(dup_it->second, 1);
    // Non-transparent find/contains/extract/erase convert const char* once via
    // the const Key& overload.
    EXPECT_TRUE(map.contains("a"));
    ASSERT_NE(map.find("b"), map.end());
    EXPECT_EQ(map.find("b")->second, 2);
    EXPECT_EQ(map.erase("b"), 1u);
    auto nh = map.extract("a");
    ASSERT_NE(nh, nullptr);
    EXPECT_EQ(nh->entry.second, 1);
}

TEST(IncrementalNodeMapTest, KeyEqualThrowingBoolConversionPropagates) {
    struct BoolProxy {
        bool value;
        bool should_throw;
        operator bool() const {
            if (should_throw) {
                throw std::runtime_error("bool conversion failed");
            }
            return value;
        }
    };
    static bool throw_on_convert = false;
    struct ProxyEqual {
        BoolProxy operator()(int a, int b) const noexcept {
            return {a == b, throw_on_convert};
        }
    };

    throw_on_convert = false;
    IncrementalNodeMap<int, int, std::hash<int>, ProxyEqual> map;
    ASSERT_TRUE(map.try_emplace(1, 2).second);
    static_assert(!noexcept(map.find(1)));

    throw_on_convert = true;
    EXPECT_THROW((void)map.find(1), std::runtime_error);
    throw_on_convert = false;
}

}  // namespace
}  // namespace mooncake::test
