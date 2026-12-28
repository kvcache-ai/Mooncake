// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "rdma_common/qp_share.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <numeric>

using mooncake::rdma::qpShare;

namespace {

std::vector<int> split(const int *slots, size_t lanes, size_t count,
                       size_t rotate = 0) {
    std::vector<int> out(lanes, -1);
    qpShare(slots, lanes, count, rotate, out.data());
    return out;
}

}  // namespace

TEST(QpShare, EqualSlotsReproduceTheEvenSplit) {
    const int slots[4] = {12, 12, 12, 12};
    EXPECT_EQ(split(slots, 4, 8), (std::vector<int>{2, 2, 2, 2}));
    EXPECT_EQ(split(slots, 4, 5), (std::vector<int>{2, 1, 1, 1}));
}

TEST(QpShare, SingleSliceRotatesAcrossLanes) {
    const int slots[4] = {12, 12, 12, 12};
    for (size_t rotate = 0; rotate < 4; ++rotate) {
        auto out = split(slots, 4, 1, rotate);
        int expected[4] = {0, 0, 0, 0};
        expected[rotate] = 1;
        EXPECT_EQ(out, (std::vector<int>{expected[0], expected[1], expected[2],
                                         expected[3]}));
    }
}

TEST(QpShare, IdleQueuesTakeNoSlices) {
    const int slots[4] = {12, 12, 0, 0};
    EXPECT_EQ(split(slots, 4, 8), (std::vector<int>{4, 4, 0, 0}));
    const int interleaved[8] = {12, 0, 12, 0, 12, 0, 12, 0};
    EXPECT_EQ(split(interleaved, 8, 4),
              (std::vector<int>{1, 0, 1, 0, 1, 0, 1, 0}));
}

TEST(QpShare, SlicesFollowFreeSlotsNotQueueCount) {
    // A queue with three times the room absorbs the batch while the deep
    // queue still drains, which is the whole point of the change.
    const int deep[2] = {12, 4};
    EXPECT_EQ(split(deep, 2, 4), (std::vector<int>{3, 1}));
    const int lopsided[3] = {12, 0, 0};
    EXPECT_EQ(split(lopsided, 3, 6), (std::vector<int>{6, 0, 0}));
}

TEST(QpShare, NeverExceedsSlotsOrCount) {
    const int slots[2] = {2, 2};
    EXPECT_EQ(split(slots, 2, 10), (std::vector<int>{2, 2}));
    EXPECT_EQ(split(slots, 2, 0), (std::vector<int>{0, 0}));
    const int none[2] = {0, 0};
    EXPECT_EQ(split(none, 2, 5), (std::vector<int>{0, 0}));
    std::vector<int> out(1, -1);
    EXPECT_EQ(qpShare(slots, 0, 5, 0, out.data()), 0u);
}

TEST(QpShare, AssignmentIsExactAndBounded) {
    // Sweep the shapes the endpoint actually sees: 8 QPs, one leg draining.
    for (int draining = 0; draining <= 8; ++draining) {
        int slots[8];
        for (int i = 0; i < 8; ++i) slots[i] = 12 - (draining * 12 / 8);
        const size_t room = std::accumulate(slots, slots + 8, (size_t)0);
        for (size_t count = 0; count <= 32; ++count) {
            auto out = split(slots, 8, count);
            int assigned = std::accumulate(out.begin(), out.end(), 0);
            EXPECT_EQ((size_t)assigned, std::min(count, room));
            for (int i = 0; i < 8; ++i) EXPECT_LE(out[i], slots[i]);
        }
    }
}
