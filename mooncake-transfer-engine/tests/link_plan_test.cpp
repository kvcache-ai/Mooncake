// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "rdma_common/link_plan.h"

#include <gtest/gtest.h>

using mooncake::rdma::endpointQpCount;
using mooncake::rdma::planEndpointQps;
using mooncake::rdma::qpAutoScaleRequested;
using mooncake::rdma::qpPerMember;
using mooncake::rdma::qpPerMemberCeiling;
using mooncake::rdma::usableCores;

TEST(LinkPlan, OnePairPerMemberCannotFillAPortAboveItsCeiling) {
    // 2 x 200 Gb members, one pair capping at 116.5 Gbit/s: one pair per member
    // tops out at 233 of 400, so the count has to follow the rates.
    EXPECT_EQ(qpPerMemberCeiling(200.0, 116.5), 2u);
    EXPECT_EQ(qpPerMember(200.0, 116.5, 2), 4u);
}

TEST(LinkPlan, SkewMarginIsSkippedWhenOnePairAlreadyFillsThePort) {
    // A port no faster than one pair has no skew to survive, so it keeps
    // exactly one pair. The rule follows the rates, not the device name.
    EXPECT_EQ(qpPerMember(25.0, 40.0, 2), 1u);
    EXPECT_EQ(qpPerMember(200.0, 116.5, 0), 2u);
}

TEST(UsableCores, NeverExceedsTheAffinityMask) {
#if defined(__linux__)
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    ASSERT_EQ(sched_getaffinity(0, sizeof(allowed), &allowed), 0);
    EXPECT_LE(usableCores(), static_cast<uint32_t>(CPU_COUNT(&allowed)));
    EXPECT_GE(usableCores(), 1u);
#endif
}

TEST(QpAutoScaleRequested, StaysOffUnlessExplicitlyEnabled) {
    EXPECT_FALSE(qpAutoScaleRequested(nullptr, nullptr));
    EXPECT_FALSE(qpAutoScaleRequested("", nullptr));
    EXPECT_FALSE(qpAutoScaleRequested("0", nullptr));
    EXPECT_TRUE(qpAutoScaleRequested("1", nullptr));
    EXPECT_FALSE(qpAutoScaleRequested("1", "4"));
    EXPECT_FALSE(qpAutoScaleRequested("1", ""));
}

TEST(EndpointQpCount, WithoutMeasurementsScalesWithMemberPorts) {
    // No ceiling measured yet: two pairs per member, so a plain port keeps the
    // two it has always had and a two-member bond gets four rather than two.
    EXPECT_EQ(endpointQpCount(2, true, 1, 96), 2u);
    EXPECT_EQ(endpointQpCount(2, true, 2, 96), 4u);
    EXPECT_EQ(endpointQpCount(2, true, 4, 96), 8u);
    // A striped port still gets one pair per member on a one-core process.
    EXPECT_EQ(endpointQpCount(2, true, 2, 1), 2u);
    // Four usable cores cannot drive the eight pairs four members would want.
    EXPECT_EQ(endpointQpCount(2, true, 4, 4), 4u);
    // MC_NUM_QP_PER_EP is the operator's word and is not second-guessed.
    EXPECT_EQ(endpointQpCount(16, false, 1, 4), 16u);
}

TEST(EndpointQpCount, FollowsTheMeasuredCeilingsWhenTheyAreKnown) {
    // 2 x 200 Gb, one pair capping at 116.5: two pairs per member to reach the
    // port, two more to survive a skewed hash. Eight in total, and the core
    // count does not cut it here.
    EXPECT_EQ(endpointQpCount(0, true, 2, 96, 200.0, 116.5), 8u);
    // A port one pair already fills keeps one pair per member: measuring 4 and
    // 8 pairs slower than 2 on such a port is this rule, not a device
    // exception.
    EXPECT_EQ(endpointQpCount(0, true, 2, 96, 25.0, 40.0), 2u);
    // The core count still caps the answer when it is the tighter limit.
    EXPECT_EQ(endpointQpCount(0, true, 2, 6, 200.0, 116.5), 6u);
}

TEST(PlanEndpointQps, ExtraPairsArePaidForOutOfTheEndpointCache) {
    // Eight pairs per endpoint instead of two must cost cache entries, not
    // device QPs.
    size_t capacity = 65536;
    EXPECT_EQ(planEndpointQps(2, true, 2, 96, 200.0, 116.5, 131072, &capacity),
              8u);
    EXPECT_EQ(capacity, 16384u);
    EXPECT_LE(capacity * 8, 131072u);
}

TEST(PlanEndpointQps, LeavesTheCacheAloneWhenItDoesNotGrow) {
    size_t capacity = 65536;
    // Operator override wins and the plan does not grow.
    EXPECT_EQ(planEndpointQps(2, false, 2, 96, 200.0, 116.5, 131072, &capacity),
              2u);
    EXPECT_EQ(capacity, 65536u);
    // An unknown device budget must not shrink anything on a guess.
    capacity = 65536;
    EXPECT_EQ(planEndpointQps(2, true, 2, 96, 200.0, 116.5, 0, &capacity), 8u);
    EXPECT_EQ(capacity, 65536u);
}

TEST(PlanEndpointQps, NeverShrinksTheCacheBelowOneEndpoint) {
    size_t capacity = 4;
    EXPECT_EQ(planEndpointQps(2, true, 2, 96, 200.0, 116.5, 4, &capacity), 8u);
    EXPECT_EQ(capacity, 1u);
}
