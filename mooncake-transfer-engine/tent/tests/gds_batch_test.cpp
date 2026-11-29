#include "tent/common/gds_batch.h"

#include <gtest/gtest.h>

#include <array>
#include <vector>

namespace mooncake::tent {
namespace {

struct Slice {
    size_t size;
};

TEST(GdsBatchTest, SplitsLargeSlicesBeforeCountingBatchEntries) {
    const size_t limit = kGdsMaxEntryBytes;
    const std::array<Slice, 3> slices{{{limit + 4096}, {4096}, {limit * 2}}};
    for (const size_t depth : {1U, 2U, 3U, 32U}) {
        std::vector<std::vector<size_t>> batches;
        std::vector<size_t> offsets;
        ASSERT_TRUE(forEachGdsBatchEntry(
            slices, depth,
            [&](const Slice&, size_t offset, size_t length, bool new_batch) {
                if (new_batch) batches.emplace_back();
                batches.back().push_back(length);
                offsets.push_back(offset);
            }));
        EXPECT_EQ(offsets, (std::vector<size_t>{0, limit, 0, 0, limit}));
        ASSERT_EQ(batches.size(), (5 + depth - 1) / depth);
        std::vector<size_t> lengths;
        for (size_t i = 0; i < batches.size(); ++i) {
            EXPECT_EQ(batches[i].size(), std::min(depth, 5 - i * depth));
            lengths.insert(lengths.end(), batches[i].begin(), batches[i].end());
        }
        EXPECT_EQ(lengths,
                  (std::vector<size_t>{limit, 4096, 4096, limit, limit}));
    }
}

TEST(GdsBatchTest, HonorsConfiguredDepthAcrossManySmallSlices) {
    const std::vector<Slice> slices(129, Slice{4096});
    for (const size_t depth : {32U, 128U, 256U}) {
        std::vector<size_t> sizes;
        ASSERT_TRUE(forEachGdsBatchEntry(
            slices, depth, [&](const Slice&, size_t, size_t, bool new_batch) {
                if (new_batch) sizes.push_back(0);
                ++sizes.back();
            }));
        EXPECT_EQ(sizes.size(), (slices.size() + depth - 1) / depth);
        for (size_t i = 0; i < sizes.size(); ++i) {
            EXPECT_EQ(sizes[i], std::min(depth, slices.size() - i * depth));
        }
    }
}

TEST(GdsBatchTest, NoTransportProducesNoEntries) {
    const std::array<Slice, 1> slices{{{4096}}};
    EXPECT_FALSE(
        forEachGdsBatchEntry(slices, 0, [](const Slice&, size_t, size_t, bool) {
            ADD_FAILURE() << "zero batch depth must never submit a transfer";
        }));
}

}  // namespace
}  // namespace mooncake::tent
