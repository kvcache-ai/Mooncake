#include "flat_placement.h"

#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <vector>

#include "replica.h"

namespace mooncake {
namespace {

FlatWriteHint Hint(uint32_t prefix_refcount, uint64_t uncached_tokens,
                   uint64_t session_context_tokens,
                   FlatTargetMedia target = FlatTargetMedia::AUTO) {
    FlatWriteHint hint;
    hint.target_media = target;
    hint.prefix_refcount = prefix_refcount;
    hint.uncached_tokens = uncached_tokens;
    hint.session_context_tokens = session_context_tokens;
    return hint;
}

FlatPlacementDecision Decide(const FlatPlacementConfig& config,
                             std::optional<FlatWriteHint> hint,
                             bool dram_pressure = false) {
    return DecideFlatPlacement(config, hint, dram_pressure);
}

TEST(FlatPlacementTest, HeuristicRulesApplyInOrder) {
    const FlatPlacementConfig config;  // τ = 8192, L_agent = 65536
    using R = FlatPlacementReason;

    // Short write stays in DRAM; a long one goes to SSD.
    EXPECT_EQ(Decide(config, Hint(1, 100, 1000)),
              (FlatPlacementDecision{FlatMedia::DRAM, R::SHORT_WRITE}));
    EXPECT_EQ(Decide(config, Hint(1, 8192, 9000)),
              (FlatPlacementDecision{FlatMedia::SSD, R::LONG_WRITE}));
    // A shared prefix stays in DRAM even when the write is long.
    EXPECT_EQ(Decide(config, Hint(2, 20000, 30000)),
              (FlatPlacementDecision{FlatMedia::DRAM, R::SHARED_PREFIX}));
    // A long session goes to SSD even when the prefix is shared.
    EXPECT_EQ(Decide(config, Hint(5, 100, 65536)),
              (FlatPlacementDecision{FlatMedia::SSD, R::LONG_SESSION}));
    // DRAM pressure beats every hint-derived rule.
    EXPECT_EQ(Decide(config, Hint(5, 100, 1000), /*dram_pressure=*/true),
              (FlatPlacementDecision{FlatMedia::SSD, R::DRAM_PRESSURE}));
}

TEST(FlatPlacementTest, ExplicitTargetWinsUnderEveryPolicy) {
    for (auto policy :
         {FlatPlacementPolicy::HEURISTIC, FlatPlacementPolicy::LATENCY_FIRST,
          FlatPlacementPolicy::CAPACITY_FIRST}) {
        FlatPlacementConfig config;
        config.policy = policy;
        EXPECT_EQ(Decide(config, Hint(0, 0, 0, FlatTargetMedia::PREFER_SSD),
                         /*dram_pressure=*/false)
                      .media,
                  FlatMedia::SSD);
        // An explicit DRAM request is honored even under DRAM pressure.
        EXPECT_EQ(
            Decide(config,
                   Hint(0, 1 << 20, 1 << 20, FlatTargetMedia::PREFER_DRAM),
                   /*dram_pressure=*/true),
            (FlatPlacementDecision{FlatMedia::DRAM,
                                   FlatPlacementReason::EXPLICIT}));
    }
}

TEST(FlatPlacementTest, MissingHintFallsBackToDram) {
    const FlatPlacementConfig config;
    EXPECT_EQ(
        Decide(config, std::nullopt, /*dram_pressure=*/true),
        (FlatPlacementDecision{FlatMedia::DRAM, FlatPlacementReason::NO_HINT}));
    // An all-zero hint carries no signal.
    EXPECT_EQ(Decide(config, FlatWriteHint{}, /*dram_pressure=*/true).reason,
              FlatPlacementReason::NO_HINT);
}

TEST(FlatPlacementTest, MediaFirstPoliciesIgnoreHeuristicSignals) {
    FlatPlacementConfig latency;
    latency.policy = FlatPlacementPolicy::LATENCY_FIRST;
    FlatPlacementConfig capacity;
    capacity.policy = FlatPlacementPolicy::CAPACITY_FIRST;
    for (const auto& hint :
         {std::optional<FlatWriteHint>{}, std::optional{Hint(1, 1 << 20, 0)},
          std::optional{Hint(5, 1, 1)}}) {
        EXPECT_EQ(Decide(latency, hint, /*dram_pressure=*/true),
                  (FlatPlacementDecision{FlatMedia::DRAM,
                                         FlatPlacementReason::POLICY}));
        EXPECT_EQ(Decide(capacity, hint),
                  (FlatPlacementDecision{FlatMedia::SSD,
                                         FlatPlacementReason::POLICY}));
    }
}

TEST(FlatPlacementTest, ThresholdsAreConfigurable) {
    FlatPlacementConfig config;
    config.short_write_threshold_tokens = 100;
    config.agent_context_threshold_tokens = 1000;
    EXPECT_EQ(Decide(config, Hint(1, 99, 500)).media, FlatMedia::DRAM);
    EXPECT_EQ(Decide(config, Hint(1, 100, 500)).media, FlatMedia::SSD);
    EXPECT_EQ(Decide(config, Hint(1, 10, 1000)).media, FlatMedia::SSD);
}

TEST(FlatPlacementTest, ParsesPolicyNames) {
    EXPECT_EQ(ParseFlatPlacementPolicy("heuristic"),
              FlatPlacementPolicy::HEURISTIC);
    EXPECT_EQ(ParseFlatPlacementPolicy("latency_first"),
              FlatPlacementPolicy::LATENCY_FIRST);
    EXPECT_EQ(ParseFlatPlacementPolicy("capacity_first"),
              FlatPlacementPolicy::CAPACITY_FIRST);
    EXPECT_FALSE(ParseFlatPlacementPolicy("Heuristic"));
    EXPECT_FALSE(ParseFlatPlacementPolicy("round_robin"));
    for (auto policy :
         {FlatPlacementPolicy::HEURISTIC, FlatPlacementPolicy::LATENCY_FIRST,
          FlatPlacementPolicy::CAPACITY_FIRST}) {
        EXPECT_EQ(ParseFlatPlacementPolicy(FlatPlacementPolicyName(policy)),
                  policy);
    }
}

TEST(FlatWriteHintsTest, ValidatesHintCount) {
    ReplicateConfig config;
    EXPECT_TRUE(config.ValidFlatWriteHints(3));
    config.flat_write_hints = std::vector<FlatWriteHint>{};
    EXPECT_TRUE(config.ValidFlatWriteHints(3));
    config.flat_write_hints = std::vector<FlatWriteHint>{Hint(1, 1, 1)};
    EXPECT_TRUE(config.ValidFlatWriteHints(3));
    config.flat_write_hints = std::vector<FlatWriteHint>(3);
    EXPECT_TRUE(config.ValidFlatWriteHints(3));
    EXPECT_TRUE(config.HasValidKeyHints(3));
    config.flat_write_hints = std::vector<FlatWriteHint>(2);
    EXPECT_FALSE(config.ValidFlatWriteHints(3));
    EXPECT_FALSE(config.HasValidKeyHints(3));

    FlatWriteHint unknown;
    unknown.target_media = static_cast<FlatTargetMedia>(9);
    config.flat_write_hints = std::vector<FlatWriteHint>{unknown};
    EXPECT_FALSE(config.ValidFlatWriteHints(1));
}

TEST(FlatWriteHintsTest, SelectsHintPerKey) {
    ReplicateConfig batch;
    EXPECT_FALSE(batch.FlatWriteHintForKey(0));

    batch.flat_write_hints = std::vector<FlatWriteHint>{Hint(7, 0, 0)};
    EXPECT_EQ(batch.FlatWriteHintForKey(2)->prefix_refcount, 7u);
    EXPECT_TRUE(batch.HasPerKeyHints());

    batch.flat_write_hints =
        std::vector<FlatWriteHint>{Hint(1, 0, 0), Hint(2, 0, 0), Hint(3, 0, 0)};
    ReplicateConfig key = batch.ForSingleKey(1);
    ASSERT_TRUE(key.flat_write_hints);
    ASSERT_EQ(key.flat_write_hints->size(), 1u);
    EXPECT_EQ(key.FlatWriteHintForKey(0)->prefix_refcount, 2u);

    ReplicateConfig subset = batch.ForKeySubset({2, 0});
    ASSERT_TRUE(subset.flat_write_hints);
    ASSERT_EQ(subset.flat_write_hints->size(), 2u);
    EXPECT_EQ(subset.flat_write_hints->at(0).prefix_refcount, 3u);
    EXPECT_EQ(subset.flat_write_hints->at(1).prefix_refcount, 1u);

    // A batch-wide hint stays batch-wide in any subset.
    batch.flat_write_hints = std::vector<FlatWriteHint>{Hint(9, 0, 0)};
    subset = batch.ForKeySubset({2, 0});
    ASSERT_EQ(subset.flat_write_hints->size(), 1u);
    EXPECT_EQ(subset.FlatWriteHintForKey(1)->prefix_refcount, 9u);
}

// ReplicateConfig as sent by a peer built before flat_write_hints (v7).
struct PreFlatReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms;
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments;
    std::string preferred_segment;
    std::vector<std::string> preferred_nof_segments;
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id;
    std::optional<std::vector<std::string>> group_ids;
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
    struct_pack::compatible<std::vector<std::string>, 4> residency_affinity_ids;
    struct_pack::compatible<std::string, 5> requester_self_id;
    struct_pack::compatible<std::string, 5> fabric_domain;
    struct_pack::compatible<PhysicalPlacement, 5> requester_placement;
    struct_pack::compatible<std::vector<KVCacheKind>, 6> kv_cache_kinds;
};

TEST(FlatWriteHintsTest, FieldIsWireCompatibleAcrossVersions) {
    EXPECT_EQ(struct_pack::get_type_code<ReplicateConfig>(),
              struct_pack::get_type_code<PreFlatReplicateConfig>());

    PreFlatReplicateConfig legacy;
    legacy.replica_num = 2;
    legacy.kv_cache_kinds = std::vector<KVCacheKind>{KVCacheKind::SWA};
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(legacy));
    ASSERT_TRUE(decoded);
    EXPECT_FALSE(decoded->flat_write_hints);
    EXPECT_FALSE(decoded->FlatWriteHintForKey(0));
    EXPECT_EQ(decoded->replica_num, 2u);
    EXPECT_EQ(decoded->KVCacheKindForKey(0), KVCacheKind::SWA);

    decoded->flat_write_hints = std::vector<FlatWriteHint>{
        Hint(3, 4096, 70000, FlatTargetMedia::PREFER_SSD)};
    const auto bytes = struct_pack::serialize(*decoded);
    auto current = struct_pack::deserialize<ReplicateConfig>(bytes);
    ASSERT_TRUE(current);
    ASSERT_TRUE(current->flat_write_hints);
    EXPECT_EQ(*current->flat_write_hints, *decoded->flat_write_hints);

    auto old_reader = struct_pack::deserialize<PreFlatReplicateConfig>(bytes);
    ASSERT_TRUE(old_reader);
    EXPECT_EQ(old_reader->replica_num, 2u);
    ASSERT_TRUE(old_reader->kv_cache_kinds);
    EXPECT_EQ(old_reader->kv_cache_kinds->front(), KVCacheKind::SWA);
}

}  // namespace
}  // namespace mooncake
