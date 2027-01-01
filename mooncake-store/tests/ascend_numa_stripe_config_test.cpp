#include <gtest/gtest.h>

#include "../src/config/ascend_numa_stripe_config.h"

namespace mooncake::ascend_stripe {
namespace {
constexpr size_t GiB = size_t{1} << 30;

TEST(AscendNumaStripe, ExplicitOrderAndAllowedNodes) {
    auto plan = Plan(9 * GiB, "6, 2,6,9,0,4", {0, 2, 4, 6});
    ASSERT_EQ(plan.size(), 4u);
    EXPECT_EQ(plan[0].node, 6);
    EXPECT_EQ(plan[0].bytes, 3 * GiB);
    EXPECT_EQ(plan[1].node, 2);
    EXPECT_EQ(plan[2].node, 0);
    EXPECT_EQ(plan[3].node, 4);
    EXPECT_EQ(plan[3].bytes, 2 * GiB);
}

TEST(AscendNumaStripe, InvalidOrInsufficientTargetsKeepNativeLayout) {
    for (auto expr : {"", "0", "2,2", "0,1", "0,,2", "0,2,", "0,2,x", "0,2,-1",
                      "0,2,2147483648"}) {
        EXPECT_TRUE(Plan(4 * GiB, expr, {0, 2}).empty()) << expr;
    }
    EXPECT_TRUE(Plan(4 * GiB, "auto", {0}).empty());
    EXPECT_TRUE(Plan(4 * GiB, "auto", {}).empty());
    EXPECT_TRUE(Plan(0, "auto", {0, 2}).empty());
    EXPECT_TRUE(Plan(GiB, "auto", {0, 2}).empty());
    EXPECT_TRUE(Plan(4 * GiB + 1, "auto", {0, 2}).empty());
}

TEST(AscendNumaStripe, SpreadSmallPoolsAndPreserveCapacity) {
    const std::vector<int> nodes{0, 1, 2, 3, 4, 5, 6, 7};
    auto pair = Plan(2 * GiB, "0,2,4,6", nodes);
    ASSERT_EQ(pair.size(), 2u);
    EXPECT_EQ(pair[0].node, 0);
    EXPECT_EQ(pair[1].node, 4);

    auto small = Plan(4 * GiB, "auto", nodes);
    ASSERT_EQ(small.size(), 4u);
    for (int i = 0; i < 4; ++i) EXPECT_EQ(small[i].node, i * 2);

    for (size_t pages = 2; pages <= 128; ++pages) {
        auto plan = Plan(pages * GiB, "auto", nodes);
        ASSERT_EQ(plan.size(), std::min(pages, nodes.size()));
        size_t total = 0;
        for (const auto& stripe : plan) {
            EXPECT_GT(stripe.bytes, 0u);
            EXPECT_EQ(stripe.bytes % GiB, 0u);
            EXPECT_LE(plan.front().bytes - stripe.bytes, GiB);
            total += stripe.bytes;
        }
        EXPECT_EQ(total, pages * GiB);
    }
}
}  // namespace
}  // namespace mooncake::ascend_stripe
