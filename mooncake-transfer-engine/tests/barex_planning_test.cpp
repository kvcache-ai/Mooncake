// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Unit tests for the BarexTransport request planning helpers. They need no
// NIC, no accl_barex SDK and no USE_BAREX build, so they run in ordinary CI.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "transport/barex_transport/barex_planning.h"

namespace mooncake {
namespace barex {
namespace {

constexpr size_t kMiB = 1024UL * 1024;
constexpr size_t kGiB = 1024UL * 1024 * 1024;
// Defaults of eic_max_block_size / eic_max_slices.
constexpr size_t kRegChunk = 64 * kMiB;
constexpr size_t kMaxSlices = 64;

TEST(BarexPlanSlicesTest, EmptyRequestPlansNoSlices) {
    auto plan = planSlices(0, kMaxSlices, kRegChunk);
    EXPECT_EQ(plan.slice_count, 0u);
    EXPECT_EQ(plan.block_size, 0u);
}

TEST(BarexPlanSlicesTest, SingleBlockKeepsRequestSize) {
    auto plan = planSlices(1000, kMaxSlices, kRegChunk);
    EXPECT_EQ(plan.block_size, 1000u);
    EXPECT_EQ(plan.slice_count, 1u);
}

TEST(BarexPlanSlicesTest, TwoBlocksAreRoundedUpToAlignment) {
    // 100000 / 2 = 50000, rounded up to the next 4KB multiple.
    auto plan = planSlices(100000, kMaxSlices, kRegChunk);
    EXPECT_EQ(plan.block_size, 53248u);
    EXPECT_EQ(plan.block_size % kBlockAlignment, 0u);
    EXPECT_EQ(plan.slice_count, 2u);
}

TEST(BarexPlanSlicesTest, OneMiBBecomesSixteenSixtyFourKBlocks) {
    auto plan = planSlices(kMiB, kMaxSlices, kRegChunk);
    EXPECT_EQ(plan.block_size, kPlanningBlockSize);
    EXPECT_EQ(plan.slice_count, 16u);
}

// Regression: a block larger than one registration chunk can span more than
// two buffers, which selectDeviceByDichotomy rejects, so the whole request
// used to fail with AddressNotRegistered.
TEST(BarexPlanSlicesTest, BlockNeverExceedsRegistrationChunk) {
    const uint64_t eight_gib = 8ull * kGiB;
    auto plan = planSlices(eight_gib, kMaxSlices, kRegChunk);
    EXPECT_EQ(plan.block_size, kRegChunk);
    EXPECT_LE(plan.block_size, kRegChunk);
    // 8 GiB / 64 MiB; the slice cap is intentionally exceeded here because the
    // chunk size, not eic_max_slices, is the binding constraint.
    EXPECT_EQ(plan.slice_count, 128u);
}

TEST(BarexPlanSlicesTest, SliceCapHoldsWhenChunkIsNotBinding) {
    const uint64_t three_gib = 3ull * kGiB;
    auto plan = planSlices(three_gib, kMaxSlices, kRegChunk);
    EXPECT_EQ(plan.slice_count, kMaxSlices);
    EXPECT_EQ(plan.block_size, 48 * kMiB);
    EXPECT_LE(plan.block_size, kRegChunk);
}

TEST(BarexPlanSlicesTest, SingleSliceIsStillCappedByRegistrationChunk) {
    auto plan = planSlices(200 * kMiB, 1, kRegChunk);
    EXPECT_EQ(plan.block_size, kRegChunk);
    EXPECT_EQ(plan.slice_count, 4u);
}

TEST(BarexPlanSlicesTest, UnsetLimitsAreIgnored) {
    auto plan = planSlices(kMiB, 0, 0);
    EXPECT_EQ(plan.block_size, kPlanningBlockSize);
    EXPECT_EQ(plan.slice_count, 16u);
}

// MC_SLICE_SIZE drives the grid so that barex can trade message count for
// message size the same way the RDMA transport does. The default grid is the
// built-in 64 KiB one, so an explicit zero has to fall back to it.
TEST(BarexPlanSlicesTest, ConfiguredBlockSizeSetsTheGrid) {
    auto plan = planSlices(kMiB, kMaxSlices, kRegChunk, 256 * 1024);
    EXPECT_EQ(plan.block_size, 256 * 1024);
    EXPECT_EQ(plan.slice_count, 4u);
}

TEST(BarexPlanSlicesTest, OneMebibyteFitsInOneWideBlock) {
    auto plan = planSlices(kMiB, kMaxSlices, kRegChunk, kMiB);
    EXPECT_EQ(plan.block_size, kMiB);
    EXPECT_EQ(plan.slice_count, 1u);
}

TEST(BarexPlanSlicesTest, ZeroBlockFallsBackToDefaultGrid) {
    auto plan = planSlices(kMiB, kMaxSlices, kRegChunk, 0);
    EXPECT_EQ(plan.block_size, kPlanningBlockSize);
    EXPECT_EQ(plan.slice_count, 16u);
}

// A wide configured block must not override the two existing caps.
TEST(BarexPlanSlicesTest, ConfiguredBlockIsStillCappedBySliceCount) {
    auto plan = planSlices(4 * kMiB, 2, kRegChunk, kMiB);
    EXPECT_EQ(plan.slice_count, 2u);
    EXPECT_EQ(plan.block_size, 2 * kMiB);
}

TEST(BarexPlanSlicesTest, ConfiguredBlockIsStillCappedByRegistrationChunk) {
    auto plan = planSlices(kMiB, kMaxSlices, 256 * 1024, kMiB);
    EXPECT_EQ(plan.block_size, 256 * 1024);
    EXPECT_EQ(plan.slice_count, 4u);
}

// Mirror of the slice loop in BarexTransport::submitTransferTask: emit a block
// per step and stop as soon as the tail is folded. Returns the emitted slices
// so a test can check the properties the transport relies on.
struct EmittedSlice {
    uint64_t offset;
    uint64_t length;
};

inline std::vector<EmittedSlice> simulateSlices(uint64_t length,
                                                size_t max_slices,
                                                size_t reg_chunk_max,
                                                size_t fragment_limit) {
    std::vector<EmittedSlice> slices;
    const SlicePlan plan = planSlices(length, max_slices, reg_chunk_max);
    if (plan.slice_count == 0) return slices;
    for (uint64_t offset = 0; offset < length; offset += plan.block_size) {
        const bool merge = mergeFinalSlice(length, offset, plan.block_size,
                                           fragment_limit, reg_chunk_max);
        slices.push_back(
            {offset, merge ? length - offset : plan.block_size});
        if (merge) break;
    }
    return slices;
}

// Regression: folding a tail that is wider than one registration chunk used to
// emit a slice spanning three buffers, which selectDeviceByDichotomy rejects,
// after which the whole request failed with AddressNotRegistered.
TEST(BarexSliceLoopTest, SlicesTileTheRequestWithinOneChunk) {
    struct Case {
        uint64_t length;
        size_t chunk;
        size_t fragment;
    };
    const std::vector<Case> cases = {
        {1, kRegChunk, 16384},
        {1000, kRegChunk, 16384},
        {kPlanningBlockSize, kRegChunk, 16384},
        {kMiB + 7, kRegChunk, 16384},
        {3 * kMiB, kRegChunk, 0},
        {200 * kMiB, kRegChunk, 16384},
        // Tail 8 KiB past a chunk boundary, with the block already capped at
        // the chunk size: the most common failing shape before the fix.
        {66 * kRegChunk + 8192, kRegChunk, 16384},
        {66 * kMiB + 8192, kMiB, 16384},
        {8ull * kGiB, kRegChunk, 16384},
        {9ull * kGiB + 12345, kRegChunk, 16384},
        {200 * kMiB, 4096, 16384},
    };
    for (const auto &c : cases) {
        const SlicePlan plan = planSlices(c.length, kMaxSlices, c.chunk);
        const auto slices =
            simulateSlices(c.length, kMaxSlices, c.chunk, c.fragment);
        const std::string ctx = "length=" + std::to_string(c.length) +
                                " chunk=" + std::to_string(c.chunk) +
                                " fragment=" + std::to_string(c.fragment);
        ASSERT_FALSE(slices.empty()) << ctx;

        uint64_t expected_offset = 0;
        for (const auto &slice : slices) {
            EXPECT_EQ(slice.offset, expected_offset)
                << "gap or overlap: " << ctx;
            EXPECT_GT(slice.length, 0u) << ctx;
            // Every emitted slice has to fit in one registration chunk, else
            // the device lookup can need a third buffer and fails.
            EXPECT_LE(slice.length, c.chunk) << ctx;
            EXPECT_LE(slice.length, plan.block_size + c.fragment) << ctx;
            expected_offset += slice.length;
        }
        EXPECT_EQ(expected_offset, c.length) << "coverage: " << ctx;
    }
}

TEST(BarexMergeFinalSliceTest, TailWithinFragmentMarginIsMerged) {
    // Second and last block: 100000 - 53248 = 46752 bytes left.
    EXPECT_TRUE(mergeFinalSlice(100000, 53248, 53248, 0, 0));
}

TEST(BarexMergeFinalSliceTest, FullExtraBlockIsNotMerged) {
    // 106596 - 53248 = 53348 bytes left, just above one block.
    EXPECT_FALSE(mergeFinalSlice(106596, 53248, 53248, 0, 0));
    EXPECT_TRUE(mergeFinalSlice(106596, 53248, 53248, 100, 0));
}

TEST(BarexMergeFinalSliceTest, MergedTailNeverExceedsRegistrationChunk) {
    // Tail 8 KiB past a chunk boundary: folding it would emit a chunk + 8 KiB
    // slice, which can span three buffers once it starts near a chunk
    // boundary, so the merge has to be refused.
    const uint64_t chunk = kRegChunk;
    const uint64_t length = 65 * chunk + 8192;
    // 64 chunks consumed, so a chunk plus 8 KiB is left: folding it would emit
    // a slice wider than one registration chunk.
    EXPECT_FALSE(mergeFinalSlice(length, 64 * chunk, chunk, 16384, chunk));
    // A chunk wide enough to hold the folded slice still merges.
    EXPECT_TRUE(mergeFinalSlice(length, 64 * chunk, chunk, 16384, 2 * chunk));
    // An unset cap is ignored.
    EXPECT_TRUE(mergeFinalSlice(length, 64 * chunk, chunk, 16384, 0));
}

TEST(BarexMergeFinalSliceTest, OffsetPastEndIsRejected) {
    EXPECT_FALSE(mergeFinalSlice(4096, 4096, 4096, 4096, 0));
    EXPECT_FALSE(mergeFinalSlice(4096, 8192, 4096, 4096, 0));
}

TEST(BarexChannelRangesTest, RemainderGoesToTheFirstRanges) {
    auto ranges = channelRanges(10, 3);
    ASSERT_EQ(ranges.size(), 3u);
    EXPECT_EQ(ranges[0], std::make_pair(0, 4));
    EXPECT_EQ(ranges[1], std::make_pair(4, 7));
    EXPECT_EQ(ranges[2], std::make_pair(7, 10));
}

TEST(BarexChannelRangesTest, EvenSplit) {
    auto ranges = channelRanges(8, 4);
    ASSERT_EQ(ranges.size(), 4u);
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(ranges[i], std::make_pair(2 * i, 2 * i + 2));
    }
}

TEST(BarexChannelRangesTest, FewerSlicesThanChannelsLeavesEmptyTail) {
    auto ranges = channelRanges(2, 4);
    ASSERT_EQ(ranges.size(), 4u);
    EXPECT_EQ(ranges[0], std::make_pair(0, 1));
    EXPECT_EQ(ranges[1], std::make_pair(1, 2));
    EXPECT_EQ(ranges[2], std::make_pair(2, 2));
    EXPECT_EQ(ranges[3], std::make_pair(2, 2));
}

TEST(BarexChannelRangesTest, NoSlicesMeansAllRangesEmpty) {
    auto ranges = channelRanges(0, 4);
    ASSERT_EQ(ranges.size(), 4u);
    for (const auto& range : ranges) EXPECT_EQ(range.first, range.second);
}

TEST(BarexChannelRangesTest, NoChannelsMeansNoRanges) {
    EXPECT_TRUE(channelRanges(5, 0).empty());
}

TEST(BarexChannelRangesTest, RangesAreContiguousAndBalanced) {
    for (int total : {1, 7, 64, 1000}) {
        for (int channels : {1, 2, 3, 7, 16}) {
            auto ranges = channelRanges(total, channels);
            ASSERT_EQ(ranges.size(), static_cast<size_t>(channels))
                << "total=" << total << " channels=" << channels;
            int next = 0;
            int min_size = total;
            int max_size = 0;
            int covered = 0;
            for (const auto& range : ranges) {
                EXPECT_EQ(range.first, next)
                    << "total=" << total << " channels=" << channels;
                EXPECT_LE(range.first, range.second);
                next = range.second;
                int size = range.second - range.first;
                covered += size;
                min_size = std::min(min_size, size);
                max_size = std::max(max_size, size);
            }
            EXPECT_EQ(next, total);
            EXPECT_EQ(covered, total);
            EXPECT_LE(max_size - min_size, 1);
        }
    }
}

TEST(BarexSplitByOpcodeTest, MixedRangeKeepsOrderPerOpcode) {
    // R W R W W
    const std::vector<bool> is_read = {true, false, true, false, false};
    auto split = splitByOpcode(0, 5, [&](int idx) { return is_read[idx]; });
    EXPECT_EQ(split.read, (std::vector<int>{0, 2}));
    EXPECT_EQ(split.write, (std::vector<int>{1, 3, 4}));
}

TEST(BarexSplitByOpcodeTest, SubRangeIsRespected) {
    const std::vector<bool> is_read = {true, false, true, false, false};
    auto split = splitByOpcode(1, 4, [&](int idx) { return is_read[idx]; });
    EXPECT_EQ(split.read, (std::vector<int>{2}));
    EXPECT_EQ(split.write, (std::vector<int>{1, 3}));
}

TEST(BarexSplitByOpcodeTest, HomogeneousAndEmptyRanges) {
    auto all_write =
        splitByOpcode(0, 3, [](int) { return false; });
    EXPECT_TRUE(all_write.read.empty());
    EXPECT_EQ(all_write.write, (std::vector<int>{0, 1, 2}));

    auto all_read = splitByOpcode(0, 2, [](int) { return true; });
    EXPECT_EQ(all_read.read, (std::vector<int>{0, 1}));
    EXPECT_TRUE(all_read.write.empty());

    auto empty = splitByOpcode(3, 3, [](int) { return true; });
    EXPECT_TRUE(empty.read.empty());
    EXPECT_TRUE(empty.write.empty());
}

// A request posted through the single-target fast path must never mix the two
// opcodes in one batch: every slice of a range lands in exactly one of the
// partitions, and the partitions together cover the range.
TEST(BarexSplitByOpcodeTest, PartitionsCoverTheRangeExactlyOnce) {
    const std::vector<bool> is_read = {false, true,  false, false,
                                       true,  true,  false, true};
    auto split = splitByOpcode(0, 8, [&](int idx) { return is_read[idx]; });
    ASSERT_EQ(split.read.size() + split.write.size(), 8u);
    std::vector<int> seen(8, 0);
    for (int idx : split.read) ++seen[idx];
    for (int idx : split.write) ++seen[idx];
    for (int count : seen) EXPECT_EQ(count, 1);
    for (int idx : split.read) EXPECT_TRUE(is_read[idx]);
    for (int idx : split.write) EXPECT_FALSE(is_read[idx]);
}

// Two active HCAs, but the buffer was only registered on HCA 0: the second
// slot stays 0 instead of borrowing HCA 0's key, so the selector must never
// hand out HCA 1 for this buffer.
TEST(BarexKeySlotTest, SparseRegistrationExcludesTheMissingNic) {
    const std::vector<uint32_t> keys = {0x1100, 0};
    EXPECT_TRUE(deviceHasKey(keys, 0));
    EXPECT_FALSE(deviceHasKey(keys, 1));
    // Out of range and negative indices are not devices at all.
    EXPECT_FALSE(deviceHasKey(keys, 2));
    EXPECT_FALSE(deviceHasKey(keys, -1));
    EXPECT_FALSE(deviceHasKey(std::vector<uint32_t>{}, 0));
}

// The peer NIC id carried by a channel can name a slot the peer never
// published; that has to resolve to "no key" rather than to some other slot.
TEST(BarexPeerKeyTest, ResolvesOnlyPublishedSlots) {
    const std::vector<uint32_t> keys = {0x2200, 0x2201};
    const auto *first = peerKeyForNic(keys, 0);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(*first, 0x2200u);
    const auto *second = peerKeyForNic(keys, 1);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(*second, 0x2201u);
    // A channel whose peer NIC id equals the key-vector length.
    EXPECT_EQ(peerKeyForNic(keys, 2), nullptr);
    EXPECT_EQ(peerKeyForNic(keys, -1), nullptr);
    // A zero slot means the peer has no registration on that NIC.
    EXPECT_EQ(peerKeyForNic(std::vector<uint32_t>{0}, 0), nullptr);
}

// EFA/CXI widen mr_key_t to 64 bits, so the helper must stay key-type generic.
TEST(BarexPeerKeyTest, KeepsWideKeysIntact) {
    const std::vector<uint64_t> keys = {0x1234567890ull, 0};
    const auto *key = peerKeyForNic(keys, 0);
    ASSERT_NE(key, nullptr);
    EXPECT_EQ(*key, 0x1234567890ull);
    EXPECT_EQ(peerKeyForNic(keys, 1), nullptr);
}

}  // namespace
}  // namespace barex
}  // namespace mooncake