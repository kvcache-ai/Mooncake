#include "common/incremental_node_map.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/transparent_string_hash.h"
#include "random.h"

namespace mooncake::test {
namespace {

struct TransparentIdentityHash {
    using is_transparent = void;
    size_t operator()(size_t key) const noexcept { return key; }
};

struct TransparentCollidingHash {
    using is_transparent = void;
    size_t operator()(size_t) const noexcept { return 0; }
};

struct Immovable {
    int value;
    explicit Immovable(int v) noexcept : value(v) {}
    Immovable(const Immovable&) = delete;
    Immovable& operator=(const Immovable&) = delete;
    Immovable(Immovable&&) = delete;
    Immovable& operator=(Immovable&&) = delete;
};

using StringMap = IncrementalNodeMap<std::string, int, TransparentStringHash,
                                     std::equal_to<>>;

void VerifyIterationMatches(const StringMap& map,
                            const std::unordered_map<std::string, int>& ref) {
    EXPECT_EQ(map.size(), ref.size());
    EXPECT_EQ(map.empty(), ref.empty());
    size_t seen = 0;
    for (const auto& [k, v] : map) {
        const auto it = ref.find(k);
        ASSERT_NE(it, ref.end());
        EXPECT_EQ(v, it->second);
        ++seen;
    }
    EXPECT_EQ(seen, ref.size());
}

TEST(IncrementalNodeMapTest, DifferentialAndAddressStabilityMatchesStdMap) {
    StringMap map;
    std::unordered_map<std::string, int> ref;
    std::unordered_map<std::string, std::pair<const std::string*, const int*>>
        addrs;
    RandomEngine rng(42);

    // Empty map starts with zero buckets and empty iterators.
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
    EXPECT_EQ(map.begin(), map.end());
    EXPECT_EQ(map.find("missing"), map.end());
    EXPECT_EQ(map.erase("missing"), 0u);

    constexpr size_t kKeySpace = 4096;
    auto check_live = [&](std::string_view key) {
        const auto it = map.find(key);
        const auto ref_it = ref.find(std::string(key));
        ASSERT_EQ(it == map.end(), ref_it == ref.end());
        if (it != map.end()) {
            EXPECT_EQ(it->second, ref_it->second);
            const auto& [kp, vp] = addrs.at(ref_it->first);
            EXPECT_EQ(&it->first, kp);
            EXPECT_EQ(&it->second, vp);
            const size_t h = TransparentStringHash{}(key);
            const auto pit = map.find(PrehashedStringView{key, h});
            ASSERT_NE(pit, map.end());
            EXPECT_EQ(&pit->second, vp);
        }
    };

    // Wave 1: grow heavily past 4096 buckets, churn, then drain to 0.
    for (int step = 0; step < 30000; ++step) {
        const size_t id = randomIndex(kKeySpace, rng);
        const std::string key = "k_" + std::to_string(id);
        const size_t op = randomIndex(10, rng);
        if (op < 6) {
            const auto [it, inserted] = map.try_emplace(key, step);
            const auto [ref_it, ref_inserted] = ref.try_emplace(key, step);
            EXPECT_EQ(inserted, ref_inserted);
            EXPECT_EQ(it->second, ref_it->second);
            if (inserted) {
                addrs.emplace(key, std::make_pair(&it->first, &it->second));
            } else {
                EXPECT_EQ(&it->first, addrs.at(key).first);
                EXPECT_EQ(&it->second, addrs.at(key).second);
            }
        } else if (op < 9) {
            // Exercise self-referencing erase(it->first) on hits.
            const auto it = map.find(key);
            const size_t erased =
                it != map.end() ? map.erase(it->first) : map.erase(key);
            const size_t ref_erased = ref.erase(key);
            EXPECT_EQ(erased, ref_erased);
            if (erased != 0) {
                addrs.erase(key);
            }
        } else {
            check_live(key);
        }
        ASSERT_EQ(map.size(), ref.size());
    }

    EXPECT_GE(map.bucket_count(), 2048u);
    VerifyIterationMatches(map, ref);
    for (const auto& [k, _] : ref) {
        check_live(k);
    }

    // Drain every remaining key via erase() and confirm buckets reclaim to 0.
    std::vector<std::string> remaining;
    remaining.reserve(ref.size());
    for (const auto& [k, _] : ref) {
        remaining.push_back(k);
    }
    for (const auto& k : remaining) {
        EXPECT_EQ(map.erase(std::string_view(k)), 1u);
        ref.erase(k);
        addrs.erase(k);
    }
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
    EXPECT_EQ(map.begin(), map.end());

    // Reuse after drain and after clear().
    for (int i = 0; i < 128; ++i) {
        const auto [it, ok] = map.try_emplace("r_" + std::to_string(i), i);
        ASSERT_TRUE(ok);
        EXPECT_EQ(it->second, i);
    }
    map.clear();
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
    EXPECT_EQ(map.find("r_0"), map.end());
}

TEST(IncrementalNodeMapTest, NonMovableValuesPreserveAddressesAndShrinkFloor) {
    IncrementalNodeMap<std::string, Immovable, TransparentStringHash,
                       std::equal_to<>>
        map;
    map.set_thresholds(960, 224, 128);

    constexpr size_t kKeys = 3200;
    std::vector<std::string> keys;
    std::unordered_map<std::string,
                       std::pair<const std::string*, const Immovable*>>
        addrs;
    keys.reserve(kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("im_" + std::to_string(i));
        const auto [it, inserted] =
            map.try_emplace(std::string_view(keys.back()), static_cast<int>(i));
        ASSERT_TRUE(inserted);
        addrs.emplace(keys.back(), std::make_pair(&it->first, &it->second));
    }
    const size_t high_water = map.bucket_count();
    ASSERT_GE(high_water, 4096u);

    constexpr size_t kKeep = 16;
    for (size_t i = kKeep; i < kKeys; ++i) {
        ASSERT_EQ(map.erase(std::string_view(keys[i])), 1u);
    }
    EXPECT_EQ(map.size(), kKeep);
    EXPECT_LT(map.bucket_count(), high_water / 2);
    EXPECT_GE(map.bucket_count(), 128u);

    for (size_t i = 0; i < kKeep; ++i) {
        const auto it = map.find(keys[i]);
        ASSERT_NE(it, map.end());
        EXPECT_EQ(it->second.value, static_cast<int>(i));
        EXPECT_EQ(&it->first, addrs.at(keys[i]).first);
        EXPECT_EQ(&it->second, addrs.at(keys[i]).second);
    }

    for (size_t i = 0; i < kKeep; ++i) {
        ASSERT_EQ(map.erase(keys[i]), 1u);
    }
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
}

TEST(IncrementalNodeMapTest, Stride1024KeysDoNotClusterBuckets) {
    // Keys with identical low 10 bits simulate a single ObjectRoute stripe.
    // Without hash mixing, all 2000 keys would cluster into at most 4 buckets
    // (at bucket_count == 4096), yielding <= 3 residue transitions and long
    // monotonic runs during iteration.
    IncrementalNodeMap<size_t, size_t, TransparentIdentityHash> map;
    constexpr size_t kKeys = 2000;
    for (size_t i = 0; i < kKeys; ++i) {
        const size_t k = i * 1024;
        const auto [it, inserted] = map.try_emplace(k, i);
        ASSERT_TRUE(inserted);
        EXPECT_EQ(it->second, i);
    }
    EXPECT_GE(map.bucket_count(), 2048u);

    size_t ascending = 0;
    size_t descending = 0;
    size_t residue_changes = 0;
    size_t cur_run = 1;
    size_t max_run = 1;
    int last_dir = 0;
    size_t prev_key = 0;
    size_t count = 0;
    for (const auto& [k, v] : map) {
        EXPECT_EQ(k, v * 1024);
        if (count > 0) {
            const int dir = k > prev_key ? 1 : -1;
            if (dir > 0) {
                ++ascending;
            } else {
                ++descending;
            }
            if (((k / 1024) & 3u) != ((prev_key / 1024) & 3u)) {
                ++residue_changes;
            }
            cur_run = (dir == last_dir) ? (cur_run + 1) : 1;
            max_run = std::max(max_run, cur_run);
            last_dir = dir;
        }
        prev_key = k;
        ++count;
    }
    EXPECT_EQ(count, kKeys);
    EXPECT_GT(ascending, kKeys / 4);
    EXPECT_GT(descending, kKeys / 4);
    EXPECT_GT(residue_changes, kKeys / 2);
    EXPECT_LT(max_run, 32u);

    for (size_t i = 0; i < kKeys; ++i) {
        const auto it = map.find(i * 1024);
        ASSERT_NE(it, map.end());
        EXPECT_EQ(it->second, i);
    }
}

TEST(IncrementalNodeMapTest, TransparentLookupAndDuplicateTryEmplace) {
    StringMap map;
    const auto [it1, ok1] = map.try_emplace(std::string_view("alpha"), 10);
    ASSERT_TRUE(ok1);
    const auto [it2, ok2] = map.try_emplace(std::string_view("alpha"), 99);
    EXPECT_FALSE(ok2);
    EXPECT_EQ(it2, it1);
    EXPECT_EQ(it2->second, 10);

    const StringMap& cmap = map;
    const StringMap::const_iterator cit = it1;
    EXPECT_EQ(cmap.find("alpha"), cit);
    EXPECT_EQ(cmap.find(std::string_view("alpha")), cit);
    const size_t h = TransparentStringHash{}("alpha");
    EXPECT_EQ(cmap.find(PrehashedStringView{"alpha", h}), cit);
    EXPECT_EQ(map.erase("alpha"), 1u);
    EXPECT_EQ(map.find("alpha"), map.end());
}

TEST(IncrementalNodeMapTest,
     TryEmplaceIteratorIncrementDuplicateAtGrowAndThrowingValue) {
    // 1. Verify incrementing the iterator returned by try_emplace() never
    // revisits the newly inserted key even when StepGrow() relocates it across
    // buckets (a stale bucket pointer in Boost's iterator walks through the
    // old bucket and hits the relocated node a second time).
    StringMap map;
    for (int i = 0; i < 1024; ++i) {
        const auto [it, inserted] =
            map.try_emplace("s_" + std::to_string(i), i);
        ASSERT_TRUE(inserted);
        ASSERT_EQ(it->second, i);
        size_t tail_steps = 0;
        for (auto cur = std::next(it); cur != map.end(); ++cur) {
            ASSERT_NE(cur->first, it->first);
            ASSERT_LE(++tail_steps, map.size());
        }
    }

    // 2. Duplicate try_emplace right at the NeedsGrow threshold must not
    // resize.
    StringMap exact;
    exact.set_thresholds(768, 256, 64);
    for (int i = 0; i < 11; ++i) {
        ASSERT_TRUE(exact.try_emplace("g_" + std::to_string(i), i).second);
    }
    ASSERT_EQ(exact.bucket_count(), 16u);
    const auto [dup_it, dup_ok] = exact.try_emplace("g_0", 999);
    EXPECT_FALSE(dup_ok);
    EXPECT_EQ(dup_it->second, 0);
    EXPECT_EQ(exact.bucket_count(), 16u);

    // 3. Throwing Value constructor leaves an empty map at 0 buckets (strong
    // exception safety).
    struct ThrowingValue {
        int v;
        explicit ThrowingValue(int x, bool fail) : v(x) {
            if (fail) {
                throw std::runtime_error("boom");
            }
        }
    };
    IncrementalNodeMap<std::string, ThrowingValue, TransparentStringHash,
                       std::equal_to<>>
        tmap;
    EXPECT_THROW((void)tmap.try_emplace("bad", 1, true), std::runtime_error);
    EXPECT_TRUE(tmap.empty());
    EXPECT_EQ(tmap.bucket_count(), 0u);
    ASSERT_TRUE(tmap.try_emplace("good", 7, false).second);
    EXPECT_EQ(tmap.find("good")->second.v, 7);

    // 4. Conditional noexcept: noexcept transparent keys stay noexcept, while a
    // throwing heterogeneous key propagates its exception cleanly instead of
    // terminating.
    static_assert(noexcept(map.find(std::string_view{})));
    static_assert(noexcept(map.find(PrehashedStringView{"", 0})));
    static_assert(noexcept(map.erase(std::declval<const std::string&>())));

    struct ThrowingKey {
        std::string_view sv;
        bool throw_on_eq = false;
    };
    struct MixedHash {
        using is_transparent = void;
        size_t operator()(const std::string& s) const noexcept {
            return TransparentStringHash{}(s);
        }
        size_t operator()(const ThrowingKey& k) const {
            return TransparentStringHash{}(k.sv);
        }
    };
    struct MixedEqual {
        using is_transparent = void;
        bool operator()(const std::string& a,
                        const std::string& b) const noexcept {
            return a == b;
        }
        bool operator()(const std::string& a, const ThrowingKey& b) const {
            if (b.throw_on_eq) {
                throw std::runtime_error("eq boom");
            }
            return a == b.sv;
        }
        bool operator()(const ThrowingKey& a, const std::string& b) const {
            return (*this)(b, a);
        }
    };
    IncrementalNodeMap<std::string, int, MixedHash, MixedEqual> hmap;
    static_assert(!noexcept(hmap.find(ThrowingKey{"k", false})));
    static_assert(!noexcept(hmap.erase(ThrowingKey{"k", false})));
    ASSERT_TRUE(hmap.try_emplace(std::string("k"), 1).second);
    EXPECT_THROW((void)hmap.find(ThrowingKey{"k", true}), std::runtime_error);
    EXPECT_THROW((void)hmap.erase(ThrowingKey{"k", true}), std::runtime_error);
    EXPECT_EQ(hmap.size(), 1u);
    EXPECT_EQ(hmap.find(ThrowingKey{"k", false})->second, 1);
}

TEST(IncrementalNodeMapTest, CollidingHashPreservesOtherKeys) {
    IncrementalNodeMap<size_t, size_t, TransparentCollidingHash> map;
    constexpr size_t kKeys = 512;
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(map.try_emplace(i, i).second);
    }
    for (size_t k : {size_t{0}, size_t{256}, kKeys - 1}) {
        ASSERT_EQ(map.erase(k), 1u);
    }
    for (size_t i = 0; i < kKeys; ++i) {
        if (i == 0 || i == 256 || i == kKeys - 1) {
            EXPECT_EQ(map.find(i), map.end());
            continue;
        }
        const auto it = map.find(i);
        ASSERT_NE(it, map.end());
        EXPECT_EQ(it->second, i);
        ASSERT_EQ(map.erase(i), 1u);
    }
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.bucket_count(), 0u);
}

struct CountingNodeAllocStats {
    size_t allocs = 0;
    size_t deallocs = 0;
};

CountingNodeAllocStats g_counting_node_alloc_stats{};

template <typename T>
struct CountingNodeAllocator {
    using value_type = T;
    using is_always_equal = std::true_type;

    CountingNodeAllocator() noexcept = default;
    template <typename U>
    constexpr CountingNodeAllocator(const CountingNodeAllocator<U>&) noexcept {}

    [[nodiscard]] T* allocate(size_t n) {
        ++g_counting_node_alloc_stats.allocs;
        return std::allocator<T>{}.allocate(n);
    }

    void deallocate(T* p, size_t n) noexcept {
        ++g_counting_node_alloc_stats.deallocs;
        std::allocator<T>{}.deallocate(p, n);
    }
};

TEST(IncrementalNodeMapTest, CustomNodeAllocatorHandlesLifecycleAndCtorThrow) {
    struct ThrowOnFlag {
        explicit ThrowOnFlag(bool should_throw) {
            if (should_throw) {
                throw std::runtime_error("ctor boom");
            }
        }
    };

    g_counting_node_alloc_stats = {};
    {
        IncrementalNodeMap<
            std::string, ThrowOnFlag, TransparentStringHash, std::equal_to<>,
            CountingNodeAllocator<std::pair<const std::string, ThrowOnFlag>>>
            map;
        EXPECT_THROW((void)map.try_emplace("bad", true), std::runtime_error);
        EXPECT_TRUE(map.empty());
        EXPECT_EQ(g_counting_node_alloc_stats.allocs, 1u);
        EXPECT_EQ(g_counting_node_alloc_stats.deallocs, 1u);

        constexpr size_t kKeys = 64;
        for (size_t i = 0; i < kKeys; ++i) {
            ASSERT_TRUE(map.try_emplace("k" + std::to_string(i), false).second);
        }
        EXPECT_GT(map.bucket_count(),
                  (IncrementalNodeMap<
                      std::string, ThrowOnFlag,
                      TransparentStringHash>::kDefaultInitialBuckets));
        EXPECT_EQ(g_counting_node_alloc_stats.allocs, 1u + kKeys);
        EXPECT_EQ(g_counting_node_alloc_stats.deallocs, 1u);

        ASSERT_EQ(map.erase("k0"), 1u);
        EXPECT_EQ(g_counting_node_alloc_stats.deallocs, 2u);
    }
    EXPECT_EQ(g_counting_node_alloc_stats.allocs,
              g_counting_node_alloc_stats.deallocs);
}

}  // namespace
}  // namespace mooncake::test
