#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <string>
#include <vector>

#include "weight_residency_planner.h"

namespace mooncake::test {
namespace {

TEST(WeightResidencyPlannerTest, EqualRightSumsUseLexicographicTieBreak) {
    const auto plan = PlanMixedWeightResidency(
        {{"a", 10}, {"b", 10}, {"c", 10}, {"d", 1}, {"e", 1}, {"f", 1}},
        2.4 / 33);
    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ((std::vector<std::string>{"d", "e"}), plan->hot_affinity_ids);
}

TEST(WeightResidencyPlannerTest, UniformExactLimitChoosesFirstSixteenIds) {
    std::vector<WeightAffinityUnit> units;
    std::vector<std::string> expected;
    for (size_t i = 0; i < 32; ++i) {
        const std::string id = "affinity-" + std::to_string(100 + i);
        units.push_back({id, 1});
        if (i < 16) expected.push_back(id);
    }
    const auto plan = PlanMixedWeightResidency(units, 0.5);
    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ(expected, plan->hot_affinity_ids);
}

TEST(WeightResidencyPlannerTest, GlobalTieHandlesLeftPrefixAndRightSuffix) {
    const auto plan =
        PlanMixedWeightResidency({{"a", 1}, {"b", 1}, {"c", 2}, {"d", 2}}, 0.5);
    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ((std::vector<std::string>{"a", "c"}), plan->hot_affinity_ids);
    const auto shorter = PlanMixedWeightResidency(
        {{"a", 1}, {"b", 1}, {"c", 2}, {"d", 2}}, 0.25);
    ASSERT_TRUE(shorter.has_value());
    EXPECT_EQ((std::vector<std::string>{"a"}), shorter->hot_affinity_ids);
}

TEST(WeightResidencyPlannerTest, DuplicateSumsMatchFullLexicographicOracle) {
    for (uint64_t seed = 0; seed < 40; ++seed) {
        std::vector<WeightAffinityUnit> units;
        uint64_t total = 0;
        for (size_t i = 0; i < 10; ++i) {
            const uint64_t bytes = 1 + ((seed + 1) * (i + 3)) % 4;
            units.push_back({std::to_string(i), bytes});
            total += bytes;
        }
        for (const double ratio : {0.01, 0.25, 0.5, 0.75, 0.99}) {
            const long double target = static_cast<long double>(total) * ratio;
            long double optimum = std::numeric_limits<long double>::infinity();
            std::vector<std::string> expected;
            for (size_t mask = 1; mask + 1 < (size_t{1} << units.size());
                 ++mask) {
                uint64_t bytes = 0;
                std::vector<std::string> ids;
                for (size_t i = 0; i < units.size(); ++i) {
                    if (mask & (size_t{1} << i)) {
                        bytes += units[i].logical_bytes;
                        ids.push_back(units[i].affinity_id);
                    }
                }
                const auto distance =
                    std::fabs(static_cast<long double>(bytes) - target);
                if (distance < optimum ||
                    (distance == optimum && ids < expected)) {
                    optimum = distance;
                    expected = std::move(ids);
                }
            }
            const auto plan = PlanMixedWeightResidency(units, ratio);
            ASSERT_TRUE(plan.has_value());
            EXPECT_EQ(expected, plan->hot_affinity_ids)
                << "seed=" << seed << " ratio=" << ratio;
        }
    }
}

TEST(WeightResidencyPlannerTest, ReplacesOneLargeAffinityWithTwoSmallOnes) {
    auto plan =
        PlanMixedWeightResidency({{.affinity_id = "a", .logical_bytes = 3},
                                  {.affinity_id = "b", .logical_bytes = 1},
                                  {.affinity_id = "c", .logical_bytes = 1},
                                  {.affinity_id = "d", .logical_bytes = 1}},
                                 0.4);
    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ(2, plan->hot_logical_bytes);
}

TEST(WeightResidencyPlannerTest, PicksCompleteAffinitiesClosestToMixedTarget) {
    const std::vector<WeightAffinityUnit> units{
        {.affinity_id = "a", .logical_bytes = 500},
        {.affinity_id = "b", .logical_bytes = 400},
        {.affinity_id = "c", .logical_bytes = 100},
    };

    auto plan = PlanMixedWeightResidency(units, 0.5);

    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ(500, plan->hot_logical_bytes);
    EXPECT_EQ(std::vector<std::string>{"a"}, plan->hot_affinity_ids);
}

TEST(WeightResidencyPlannerTest, IsDeterministicAcrossInputOrder) {
    const std::vector<WeightAffinityUnit> first{
        {.affinity_id = "a", .logical_bytes = 600},
        {.affinity_id = "b", .logical_bytes = 400},
        {.affinity_id = "c", .logical_bytes = 200},
    };
    const std::vector<WeightAffinityUnit> second{first.rbegin(), first.rend()};

    auto first_plan = PlanMixedWeightResidency(first, 0.5);
    auto second_plan = PlanMixedWeightResidency(second, 0.5);

    ASSERT_TRUE(first_plan.has_value());
    ASSERT_TRUE(second_plan.has_value());
    EXPECT_EQ(*first_plan, *second_plan);
}

TEST(WeightResidencyPlannerTest, ImprovesBySwappingWholeAffinities) {
    const std::vector<WeightAffinityUnit> units{
        {.affinity_id = "two", .logical_bytes = 2},
        {.affinity_id = "three", .logical_bytes = 3},
        {.affinity_id = "four", .logical_bytes = 4},
    };

    auto plan = PlanMixedWeightResidency(units, 0.6);

    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ(5, plan->hot_logical_bytes);
    EXPECT_EQ((std::vector<std::string>{"three", "two"}),
              plan->hot_affinity_ids);
}

TEST(WeightResidencyPlannerTest, RejectsMixedForSingleAffinity) {
    auto plan = PlanMixedWeightResidency(
        {{.affinity_id = "only", .logical_bytes = 1024}}, 0.5);

    ASSERT_FALSE(plan.has_value());
    EXPECT_EQ(WeightManagementError::POLICY_UNSATISFIABLE, plan.error());
}

WeightRevisionMetadata AutoMetadata(WeightResidencyState residency) {
    WeightRevisionMetadata metadata;
    metadata.policy = WeightStoragePolicy{
        .preferred_residency = WeightResidencyState::HOT,
        .mixed_hot_ratio = 0.5,
        .migration_mode = WeightMigrationMode::AUTO,
    };
    metadata.availability = WeightAvailabilityState::READY;
    metadata.residency = residency;
    metadata.affinity_count = 2;
    metadata.observed_hot_ratio =
        residency == WeightResidencyState::HOT ? 1.0 : 0.0;
    metadata.metadata_generation = 2;
    metadata.created_at_ms = 100;
    metadata.updated_at_ms = 100;
    metadata.last_accessed_at_ms = 100;
    return metadata;
}

TEST(WeightResidencyPlannerTest, AutoPressureStepsTowardCold) {
    auto hot = AutoMetadata(WeightResidencyState::HOT);
    auto mixed = AutoMetadata(WeightResidencyState::MIXED);

    EXPECT_EQ((WeightAutoMigrationTarget{
                  .residency = WeightResidencyState::MIXED,
                  .mixed_hot_ratio = 0.5,
              }),
              PlanAutomaticWeightMigration(
                  hot, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50));
    EXPECT_EQ(
        (WeightAutoMigrationTarget{
            .residency = WeightResidencyState::COLD,
            .mixed_hot_ratio = std::nullopt,
        }),
        PlanAutomaticWeightMigration(
            mixed, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50));

    hot.affinity_count = 1;
    EXPECT_EQ((WeightAutoMigrationTarget{
                  .residency = WeightResidencyState::COLD,
                  .mixed_hot_ratio = std::nullopt,
              }),
              PlanAutomaticWeightMigration(
                  hot, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50));
}

TEST(WeightResidencyPlannerTest, AutoAccessPromotesTowardPreferred) {
    auto cold = AutoMetadata(WeightResidencyState::COLD);
    auto mixed = AutoMetadata(WeightResidencyState::MIXED);
    mixed.observed_hot_ratio = 0.5;

    EXPECT_EQ((WeightAutoMigrationTarget{
                  .residency = WeightResidencyState::HOT,
                  .mixed_hot_ratio = std::nullopt,
              }),
              PlanAutomaticWeightMigration(
                  cold, 0, WeightAutoMigrationSignal::ACCESS, 200, 50));
    EXPECT_EQ((WeightAutoMigrationTarget{
                  .residency = WeightResidencyState::HOT,
                  .mixed_hot_ratio = std::nullopt,
              }),
              PlanAutomaticWeightMigration(
                  cold, 1, WeightAutoMigrationSignal::ACCESS, 200, 50));
    EXPECT_EQ(
        (WeightAutoMigrationTarget{
            .residency = WeightResidencyState::HOT,
            .mixed_hot_ratio = std::nullopt,
        }),
        PlanAutomaticWeightMigration(
            mixed, 0, WeightAutoMigrationSignal::CAPACITY_AVAILABLE, 200, 50));
}

TEST(WeightResidencyPlannerTest, AutoDecisionEnforcesEligibilityAndCooldown) {
    auto metadata = AutoMetadata(WeightResidencyState::HOT);
    EXPECT_FALSE(
        PlanAutomaticWeightMigration(
            metadata, 1, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50)
            .has_value());
    EXPECT_FALSE(
        PlanAutomaticWeightMigration(
            metadata, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 149, 50)
            .has_value());
    metadata.last_accessed_at_ms = 190;
    EXPECT_FALSE(
        PlanAutomaticWeightMigration(
            metadata, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50)
            .has_value());
    metadata.last_accessed_at_ms = 100;

    metadata.policy.migration_mode = WeightMigrationMode::MANUAL;
    EXPECT_FALSE(
        PlanAutomaticWeightMigration(
            metadata, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50)
            .has_value());
    metadata.policy.migration_mode = WeightMigrationMode::AUTO;
    metadata.operation_id = 9;
    EXPECT_FALSE(
        PlanAutomaticWeightMigration(
            metadata, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50)
            .has_value());
    metadata.operation_id.reset();
    metadata.availability = WeightAvailabilityState::DEGRADED;
    EXPECT_FALSE(
        PlanAutomaticWeightMigration(
            metadata, 0, WeightAutoMigrationSignal::MEMORY_PRESSURE, 200, 50)
            .has_value());
}

TEST(WeightResidencyPlannerTest, AutoCandidatesUsePersistentAccessOrder) {
    auto older = AutoMetadata(WeightResidencyState::HOT);
    auto newer = older;
    older.identity.revision = "older";
    newer.identity.revision = "newer";
    older.last_accessed_at_ms = 200;
    newer.last_accessed_at_ms = 300;
    older.updated_at_ms = 400;
    newer.updated_at_ms = 100;

    EXPECT_TRUE(WeightAutoMigrationCandidateLess(older, newer));
    EXPECT_FALSE(WeightAutoMigrationCandidateLess(newer, older));

    newer.last_accessed_at_ms = older.last_accessed_at_ms;
    older.manifest.logical_bytes = 1024;
    newer.manifest.logical_bytes = 2048;
    EXPECT_TRUE(WeightAutoMigrationCandidateLess(newer, older));
}

TEST(WeightResidencyPlannerTest, ExactSearchMatchesExhaustiveOracle) {
    for (uint64_t seed = 1; seed <= 40; ++seed) {
        std::vector<WeightAffinityUnit> units;
        uint64_t total = 0;
        for (size_t i = 0; i < 9; ++i) {
            const uint64_t bytes = 1 + (seed * (i + 3) * (i + 7)) % 97;
            units.push_back({std::to_string(i), bytes});
            total += bytes;
        }
        const double ratio = static_cast<double>(seed) / 41;
        const long double target = static_cast<long double>(total) * ratio;
        long double optimum = std::numeric_limits<long double>::infinity();
        for (size_t mask = 1; mask + 1 < (size_t{1} << units.size()); ++mask) {
            uint64_t bytes = 0;
            for (size_t i = 0; i < units.size(); ++i) {
                if (mask & (size_t{1} << i)) bytes += units[i].logical_bytes;
            }
            optimum = std::min(
                optimum, std::fabs(static_cast<long double>(bytes) - target));
        }
        const auto plan = PlanMixedWeightResidency(units, ratio);
        ASSERT_TRUE(plan.has_value());
        EXPECT_EQ(optimum,
                  std::fabs(static_cast<long double>(plan->hot_logical_bytes) -
                            target));
    }
}

TEST(WeightResidencyPlannerTest, LargeSearchHasDeterministicGranularityBound) {
    std::vector<WeightAffinityUnit> units;
    uint64_t total = 0;
    for (size_t i = 0; i < 10000; ++i) {
        const uint64_t bytes = 1 + i % 101;
        units.push_back({std::to_string(i), bytes});
        total += bytes;
    }
    for (const double ratio : {0.0000001, 0.1, 0.4, 0.5, 0.9, 0.9999999}) {
        const auto plan = PlanMixedWeightResidency(units, ratio);
        ASSERT_TRUE(plan.has_value());
        const long double target = static_cast<long double>(total) * ratio;
        const auto bound =
            std::max({50.5L, 1.0L - target, target - (total - 1)});
        EXPECT_LE(std::fabs(static_cast<long double>(plan->hot_logical_bytes) -
                            target),
                  bound);
        EXPECT_GT(plan->hot_logical_bytes, 0);
        EXPECT_LT(plan->hot_logical_bytes, total);
        std::reverse(units.begin(), units.end());
        EXPECT_EQ(plan, PlanMixedWeightResidency(units, ratio));
    }
}

TEST(WeightResidencyPlannerTest, ExactLimitHandlesLargeByteMagnitudes) {
    std::vector<WeightAffinityUnit> units;
    const auto size = std::numeric_limits<uint64_t>::max() / 32;
    for (size_t i = 0; i < 32; ++i) {
        units.push_back({std::to_string(i), size});
    }
    const auto plan = PlanMixedWeightResidency(units, 0.5);
    ASSERT_TRUE(plan.has_value());
    EXPECT_EQ(size * 16, plan->hot_logical_bytes);
    units.push_back({"overflow", 32});
    EXPECT_FALSE(PlanMixedWeightResidency(units, 0.5).has_value());
}

TEST(WeightResidencyPlannerTest, LargeSearchPreservesNonemptyEndpoints) {
    std::vector<WeightAffinityUnit> units;
    const auto size = std::numeric_limits<uint64_t>::max() / 33;
    for (size_t i = 0; i < 33; ++i) {
        units.push_back({std::to_string(i), size});
    }
    const auto low = PlanMixedWeightResidency(units, 0.000001);
    const auto high = PlanMixedWeightResidency(units, 0.999999);
    ASSERT_TRUE(low.has_value());
    ASSERT_TRUE(high.has_value());
    EXPECT_EQ(size, low->hot_logical_bytes);
    EXPECT_EQ(size * 32, high->hot_logical_bytes);
    EXPECT_EQ(1, low->hot_affinity_ids.size());
    EXPECT_EQ(32, high->hot_affinity_ids.size());
}

TEST(WeightResidencyPlannerTest, GreedySelectionRendersChosenRange) {
    std::vector<WeightAffinityUnit> units;
    for (size_t i = 0; i < 33; ++i) {
        units.push_back({"unit-" + std::to_string(100 + i), i + 1});
    }
    struct Case {
        double ratio;
        size_t begin;
        size_t end;
        uint64_t bytes;
    };
    for (const auto& test : {Case{0.25, 0, 16, 136}, Case{0.5, 0, 23, 276},
                             Case{0.999, 1, 33, 560}}) {
        SCOPED_TRACE(test.ratio);
        std::vector<std::string> expected;
        for (size_t i = test.begin; i < test.end; ++i) {
            expected.push_back("unit-" + std::to_string(100 + i));
        }
        const auto plan = PlanMixedWeightResidency(units, test.ratio);
        ASSERT_TRUE(plan);
        EXPECT_EQ(expected, plan->hot_affinity_ids);
        EXPECT_EQ(test.bytes, plan->hot_logical_bytes);
        std::reverse(units.begin(), units.end());
        EXPECT_EQ(plan, PlanMixedWeightResidency(units, test.ratio));
    }
    for (auto& unit : units) unit.logical_bytes = 1;
    const auto tied = PlanMixedWeightResidency(units, 0.5);
    ASSERT_TRUE(tied);
    EXPECT_EQ(16u, tied->hot_affinity_ids.size());
    EXPECT_EQ("unit-100", tied->hot_affinity_ids.front());
    EXPECT_EQ("unit-115", tied->hot_affinity_ids.back());
}

TEST(WeightResidencyPlannerTest, RejectsInvalidInputs) {
    const std::vector<WeightAffinityUnit> units{{"a", 1}, {"b", 2}};
    for (const double ratio :
         {0.0, 1.0, -1.0, std::numeric_limits<double>::infinity(),
          std::numeric_limits<double>::quiet_NaN()}) {
        EXPECT_FALSE(PlanMixedWeightResidency(units, ratio).has_value());
    }
    EXPECT_FALSE(
        PlanMixedWeightResidency({{"a", 1}, {"a", 2}}, 0.5).has_value());
    EXPECT_FALSE(
        PlanMixedWeightResidency({{"a", 0}, {"b", 2}}, 0.5).has_value());
    EXPECT_FALSE(
        PlanMixedWeightResidency({{"", 1}, {"b", 2}}, 0.5).has_value());
}

}  // namespace
}  // namespace mooncake::test
