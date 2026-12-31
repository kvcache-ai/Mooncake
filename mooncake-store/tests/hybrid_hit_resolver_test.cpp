#include "hybrid_hit_resolver.h"

#include <algorithm>
#include <barrier>
#include <chrono>
#include <limits>
#include <thread>
#include <tuple>

#include <gtest/gtest.h>

#include "master_service_test_fixture.h"

namespace mooncake::test {
namespace {

using namespace std::chrono_literals;
using Blocks = std::vector<tl::expected<bool, ErrorCode>>;

StateLayout FlashLayout() {
    StateLayout layout{"flash-v1", 128, 128, 6, {}, 1415040};
    for (size_t i = 0; i < 20; ++i) {
        layout.layer_offsets.push_back(i * 134 * 528);
    }
    return layout;
}

TEST(HybridHitResolverTest, FullAttentionPreservesContiguousPrefix) {
    // Check every pattern, including hits after the first hole.
    for (unsigned mask = 0; mask < 256; ++mask) {
        Blocks hits;
        for (unsigned i = 0; i < 8; ++i) {
            hits.emplace_back(bool(mask & (1u << i)));
        }
        const auto first_miss = std::find_if(
            hits.begin(), hits.end(), [](const auto& hit) { return !*hit; });
        const uint64_t tokens = (first_miss - hits.begin()) * 128;
        auto result = ResolveHybridHit(hits, 128);
        ASSERT_TRUE(result) << mask;
        EXPECT_EQ(result->block_hit_length, tokens);
        EXPECT_EQ(result->usable_hit_length, tokens);
        EXPECT_FALSE(result->state_hit);
        EXPECT_EQ(result->step_back_blocks, 0u);
        EXPECT_EQ(result->recompute_window_tokens, 0u);
    }
}

TEST(HybridStateRegistryTest, ValidatesSchemaAndExactKey) {
    HybridStateRegistry registry;
    auto layout = FlashLayout();
    const StateKey key{"hash", 128, layout.schema_id};
    EXPECT_FALSE(registry.Put(key, layout.slot_bytes));
    ASSERT_TRUE(registry.RegisterLayout(layout));
    EXPECT_TRUE(registry.RegisterLayout(layout));
    ++layout.rollback_tokens;
    EXPECT_FALSE(registry.RegisterLayout(layout));
    ASSERT_TRUE(
        registry.RegisterLayout({"gemma-v1", 64, 256, 0, {0, 64}, 128}));
    ASSERT_TRUE(registry.RegisterLayout({"qwen-v1", 32, 96, 2, {0}, 512}));

    EXPECT_FALSE(registry.Put({"hash", 0, "flash-v1"}, layout.slot_bytes));
    EXPECT_FALSE(registry.Put({"hash", 129, "flash-v1"}, layout.slot_bytes));
    EXPECT_FALSE(registry.Put({"", 128, "flash-v1"}, layout.slot_bytes));
    EXPECT_FALSE(registry.Put(key, layout.slot_bytes - 1));
    EXPECT_FALSE(registry.Put(key, layout.slot_bytes + 1));
    ASSERT_TRUE(registry.Put(key, 1415040));
    ASSERT_TRUE(registry.Probe(key).value().present);
    EXPECT_FALSE(registry.Probe({"hash", 256, "flash-v1"}).value().present);
    EXPECT_FALSE(registry.Probe({"other", 128, "flash-v1"}).value().present);
    EXPECT_FALSE(registry.Probe({"hash", 128, "gemma-v1"}).value().present);
    EXPECT_FALSE(registry.Probe({"hash", 128, "unknown"}));
}

TEST(HybridStateRegistryTest, RejectsInvalidLayouts) {
    HybridStateRegistry registry;
    for (const auto& layout :
         std::vector<StateLayout>{{"", 1, 1, 0, {0}, 8},
                                  {"id", 0, 1, 0, {0}, 8},
                                  {"id", 1, 0, 0, {0}, 8},
                                  {"id", 1, 1, 0, {0}, 0},
                                  {"id", 1, 1, 0, {}, 8},
                                  {"id", 1, 1, 0, {0, 8}, 8},
                                  {"id", 1, 1, 0, {0, 4, 4}, 8},
                                  {"id", 1, 1, 0, {0, 5, 2}, 8}}) {
        EXPECT_FALSE(registry.RegisterLayout(layout));
    }
}

TEST(HybridHitResolverTest, OnlyProbesTheContiguousTail) {
    HybridStateRegistry registry;
    ASSERT_TRUE(registry.RegisterLayout(FlashLayout()));
    const std::vector<std::string> hashes{"a", "b", "c", "d"};
    const HybridStateQuery query{registry, "flash-v1", hashes};
    const Blocks hits{true, true, false, true};
    ASSERT_TRUE(registry.Put({"a", 128, "flash-v1"}, 1415040));
    ASSERT_TRUE(registry.Put({"d", 512, "flash-v1"}, 1415040));
    auto miss = ResolveHybridHit(hits, 128, &query);
    ASSERT_TRUE(miss);
    EXPECT_EQ(miss->block_hit_length, 256u);
    EXPECT_EQ(miss->usable_hit_length, 128u);
    EXPECT_FALSE(miss->state_hit);
    EXPECT_EQ(miss->step_back_blocks, 1u);
    EXPECT_EQ(miss->recompute_window_tokens, 128u);

    ASSERT_TRUE(registry.Put({"b", 256, "flash-v1"}, 1415040));
    auto hit = ResolveHybridHit(hits, 128, &query);
    ASSERT_TRUE(hit);
    EXPECT_TRUE(hit->state_hit);
    EXPECT_EQ(hit->usable_hit_length, hit->block_hit_length);
    EXPECT_EQ(hit->step_back_blocks, 0u);
    EXPECT_EQ(hit->recompute_window_tokens, 0u);
}

TEST(HybridHitResolverTest, RoundsBlockCountButClampsReplayWindow) {
    HybridStateRegistry registry;
    ASSERT_TRUE(registry.RegisterLayout({"swa", 128, 129, 6, {0}, 8}));
    const std::vector<std::string> hashes{"a", "b", "c"};
    const HybridStateQuery query{registry, "swa", hashes};
    for (const auto& [blocks, step, window] :
         std::vector<std::tuple<size_t, size_t, size_t>>{
             {3, 2, 129}, {2, 2, 129}, {1, 1, 128}, {0, 0, 0}}) {
        Blocks hits(3, false);
        std::fill_n(hits.begin(), blocks, true);
        auto result = ResolveHybridHit(hits, 128, &query);
        ASSERT_TRUE(result);
        EXPECT_FALSE(result->state_hit);
        EXPECT_EQ(result->block_hit_length, blocks * 128);
        EXPECT_EQ(result->usable_hit_length, (blocks - step) * 128);
        EXPECT_EQ(result->step_back_blocks, step);
        EXPECT_EQ(result->recompute_window_tokens, window);
    }
    ASSERT_TRUE(registry.Put({"b", 128, "swa"}, 8));
    auto unaligned = ResolveHybridHit(Blocks(3, true), 64, &query);
    ASSERT_TRUE(unaligned);
    EXPECT_FALSE(unaligned->state_hit);
    EXPECT_EQ(unaligned->block_hit_length, 192u);
    EXPECT_EQ(unaligned->step_back_blocks, 3u);
}

TEST(HybridHitResolverTest, ShortWindowAndLargeTokenCounts) {
    HybridStateRegistry registry;
    ASSERT_TRUE(registry.RegisterLayout({"short", 64, 32, 0, {0}, 8}));
    const std::vector<std::string> hashes{"a", "b"};
    const HybridStateQuery query{registry, "short", hashes};
    const Blocks hits{true, true};
    auto result = ResolveHybridHit(hits, 128, &query);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->step_back_blocks, 1u);
    EXPECT_EQ(result->usable_hit_length, 128u);
    EXPECT_EQ(result->recompute_window_tokens, 32u);

    constexpr uint64_t max = std::numeric_limits<uint64_t>::max();
    ASSERT_TRUE(registry.RegisterLayout({"large", 1, max, 0, {0}, 8}));
    const HybridStateQuery large{registry, "large", hashes};
    auto clamped = ResolveHybridHit(hits, max / 2, &large);
    ASSERT_TRUE(clamped);
    EXPECT_EQ(clamped->step_back_blocks, 2u);
    EXPECT_EQ(clamped->usable_hit_length, 0u);
    EXPECT_EQ(clamped->recompute_window_tokens, max - 1);
}

TEST(HybridHitResolverTest, ExpiryRenewalAndEvictionAreIndependentOfBlocks) {
    HybridStateRegistry registry;
    ASSERT_TRUE(registry.RegisterLayout(FlashLayout()));
    const StateKey key{"b", 256, "flash-v1"};
    const std::vector<std::string> hashes{"a", "b"};
    const HybridStateQuery query{registry, key.schema_id, hashes};
    const Blocks hits{true, true};
    auto resolve = [&] { return ResolveHybridHit(hits, 128, &query).value(); };
    ASSERT_TRUE(registry.Put(key, 1415040, 1h));
    EXPECT_TRUE(resolve().state_hit);
    EXPECT_FALSE(registry.Put(key, 1415040, -1s));
    EXPECT_FALSE(registry.Put(key, 1415040,
                              HybridStateRegistry::Clock::duration::max()));
    EXPECT_TRUE(resolve().state_hit);
    ASSERT_TRUE(registry.Put(key, 1415040, 1ms));
    const auto timeout = HybridStateRegistry::Clock::now() + 2s;
    while (resolve().state_hit && HybridStateRegistry::Clock::now() < timeout) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(resolve().state_hit);
    EXPECT_EQ(resolve().step_back_blocks, 1u);
    ASSERT_TRUE(registry.Put(key, 1415040));
    EXPECT_TRUE(resolve().state_hit);
    ASSERT_TRUE(registry.Put(key, 1415040, 0s));
    EXPECT_FALSE(resolve().state_hit);
    EXPECT_EQ(resolve().usable_hit_length, 128u);
    ASSERT_TRUE(registry.Put(key, 1415040, 1h));
    EXPECT_TRUE(resolve().state_hit);
    EXPECT_TRUE(registry.Evict(key));
    EXPECT_FALSE(registry.Evict(key));
    EXPECT_EQ(resolve().block_hit_length, 256u);
    EXPECT_EQ(resolve().step_back_blocks, 1u);
}

TEST(HybridHitResolverTest, InvalidInputsAndProbeErrorsAreNotMisses) {
    HybridStateRegistry registry;
    const std::vector<std::string> hashes{"a", "b"};
    const HybridStateQuery query{registry, "flash-v1", hashes};
    const Blocks hits{true, true};
    EXPECT_FALSE(ResolveHybridHit(hits, 0));
    EXPECT_FALSE(ResolveHybridHit(hits, std::numeric_limits<uint64_t>::max()));
    EXPECT_FALSE(ResolveHybridHit(hits, 128, &query));
    ASSERT_TRUE(registry.RegisterLayout(FlashLayout()));
    EXPECT_FALSE(ResolveHybridHit(Blocks{true}, 128, &query));
    auto error = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    auto failed = ResolveHybridHit(Blocks{true, error}, 128, &query);
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::INTERNAL_ERROR);
    auto cold = ResolveHybridHit(Blocks{false, error}, 128, &query);
    ASSERT_TRUE(cold);
    EXPECT_EQ(cold->usable_hit_length, 0u);
    EXPECT_EQ(ResolveHybridHit({}, 128).value().block_hit_length, 0u);
}

TEST(HybridHitResolverTest,
     ConcurrentPublishAndEvictReturnConsistentSnapshots) {
    HybridStateRegistry registry;
    const auto layout = FlashLayout();
    ASSERT_TRUE(registry.RegisterLayout(layout));
    const StateKey key{"b", 256, layout.schema_id};
    const std::vector<std::string> hashes{"a", "b"};
    const HybridStateQuery query{registry, layout.schema_id, hashes};
    const Blocks hits{true, true};
    std::barrier start(4);
    auto repeat = [&](auto operation) {
        return std::jthread([&, operation] {
            start.arrive_and_wait();
            for (int i = 0; i < 1000; ++i) operation();
        });
    };
    auto writer =
        repeat([&] { EXPECT_TRUE(registry.Put(key, layout.slot_bytes)); });
    auto evictor = repeat([&] { registry.Evict(key); });
    auto registrar =
        repeat([&] { EXPECT_TRUE(registry.RegisterLayout(layout)); });
    auto reader = repeat([&] {
        auto result = ResolveHybridHit(hits, 128, &query);
        ASSERT_TRUE(result);
        EXPECT_EQ(result->block_hit_length, 256u);
        EXPECT_EQ(result->usable_hit_length, result->state_hit ? 256u : 128u);
        EXPECT_EQ(result->step_back_blocks, result->state_hit ? 0u : 1u);
        EXPECT_EQ(result->recompute_window_tokens,
                  result->state_hit ? 0u : 128u);
    });
}

TEST_F(MasterServiceTest, HybridProbeUsesTenantScopedLeaseFreeBlockResults) {
    MasterService master(MakeStrictTenantConfig({"red", "blue"}));
    const auto segment = PrepareSimpleSegment(master);
    const std::vector<std::string> keys{"block-a", "block-b", "missing"};
    const std::vector<std::string> hashes{"a", "b", "c"};
    HybridStateRegistry red(TenantId("red"));
    HybridStateRegistry blue(TenantId("blue"));
    ReplicateConfig config;
    config.replica_num = 1;
    for (size_t i = 0; i < 2; ++i) {
        PutCompletedObject(master, segment.client_id, keys[i], red.tenant_id(),
                           config);
    }
    ASSERT_TRUE(red.RegisterLayout(FlashLayout()));
    ASSERT_TRUE(blue.RegisterLayout(FlashLayout()));
    const HybridStateQuery query{red, "flash-v1", hashes};
    auto raw = master.BatchProbeKey({}, keys, red.tenant_id());
    ASSERT_EQ(raw.size(), keys.size());
    EXPECT_TRUE(raw[0].value());
    EXPECT_TRUE(raw[1].value());
    EXPECT_FALSE(raw[2].value());
    EXPECT_EQ(ResolveHybridHit(raw, 128).value().usable_hit_length, 256u);
    auto missing = ProbeHybridHit(master, keys, 128, query);
    ASSERT_TRUE(missing);
    EXPECT_EQ(missing->usable_hit_length, 128u);
    ASSERT_TRUE(red.Put({"b", 256, "flash-v1"}, 1415040));
    EXPECT_TRUE(ProbeHybridHit(master, keys, 128, query).value().state_hit);
    auto other = ProbeHybridHit(master, keys, 128, {blue, "flash-v1", hashes});
    ASSERT_TRUE(other);
    EXPECT_EQ(other->block_hit_length, 0u);
    EXPECT_TRUE(master.Remove(keys[1], red.tenant_id()).has_value());
}

}  // namespace
}  // namespace mooncake::test
