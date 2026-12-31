#include "batch_read_fanout.h"
#include "remote_buffer_grouping.h"

#include <array>
#include <cstring>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

struct FakeOp {
    std::string key;
};

TEST(PlanDuplicateKeysTest, UniqueKeysAreAllPrimariesInOrder) {
    std::vector<FakeOp> ops{{"a"}, {"b"}, {"c"}};

    const auto plan = PlanDuplicateKeys(ops);

    EXPECT_EQ(plan.primaries, (std::vector<size_t>{0, 1, 2}));
    EXPECT_TRUE(plan.duplicates.empty());
}

TEST(PlanDuplicateKeysTest, DuplicatesPairWithFirstOccurrence) {
    std::vector<FakeOp> ops{{"a"}, {"b"}, {"a"}, {"a"}, {"b"}};

    const auto plan = PlanDuplicateKeys(ops);

    EXPECT_EQ(plan.primaries, (std::vector<size_t>{0, 1}));
    EXPECT_EQ(plan.duplicates,
              (std::vector<std::pair<size_t, size_t>>{{2, 0}, {3, 0}, {4, 1}}));
}

struct FakeRangeOp {
    std::string object_key;
    std::vector<void *> destination_buffers;
    std::vector<size_t> source_offsets;
    std::vector<size_t> range_sizes;
};

TEST(PlanDuplicateRangeReadsTest, RequiresSameKeyAndOrderedRanges) {
    std::array<std::array<char, 16>, 6> pages{};
    std::vector<FakeRangeOp> ops{
        {"k", {pages[0].data(), pages[0].data() + 8}, {1, 7}, {4, 4}},
        {"k", {pages[1].data(), pages[1].data() + 8}, {1, 7}, {4, 4}},
        {"k", {pages[2].data(), pages[2].data() + 8}, {7, 1}, {4, 4}},
        {"k", {pages[3].data(), pages[3].data() + 8}, {1, 7}, {2, 6}},
        {"other", {pages[4].data(), pages[4].data() + 8}, {1, 7}, {4, 4}},
        {"k", {pages[5].data(), pages[5].data() + 8}, {7, 1}, {4, 4}},
    };

    const auto plan = PlanDuplicateRangeReads(ops);
    EXPECT_EQ(plan.primaries, (std::vector<size_t>{0, 2, 3, 4}));
    EXPECT_EQ(plan.duplicates,
              (std::vector<std::pair<size_t, size_t>>{{1, 0}, {5, 2}}));
}

TEST(PlanDuplicateRangeReadsTest, AllowsSameDestinationForSameSource) {
    char page[8]{};
    std::vector<FakeRangeOp> ops{{"k", {page}, {0}, {8}},
                                 {"k", {page}, {0}, {8}}};

    const auto plan = PlanDuplicateRangeReads(ops);
    EXPECT_EQ(plan.primaries, (std::vector<size_t>{0}));
    EXPECT_EQ(plan.duplicates,
              (std::vector<std::pair<size_t, size_t>>{{1, 0}}));
}

TEST(PlanDuplicateRangeReadsTest, OverlappingWritesFallBackToDirectReads) {
    char primary[12]{};
    char duplicate[8]{};
    std::vector<FakeRangeOp> ops{{"k", {primary}, {0}, {8}},
                                 {"k", {duplicate}, {0}, {8}},
                                 {"other", {primary + 4}, {0}, {8}}};

    const auto plan = PlanDuplicateRangeReads(ops);
    EXPECT_EQ(plan.primaries, (std::vector<size_t>{0, 1, 2}));
    EXPECT_TRUE(plan.duplicates.empty());
}

TEST(CopySlicesMaybeDeviceTest, ContiguousSingleSlice) {
    char src[] = "hello";
    char dst[sizeof(src)] = {};

    auto r =
        CopySlicesMaybeDevice({Slice{dst, sizeof(src)}},
                              {Slice{src, sizeof(src)}}, sizeof(src), "test");

    ASSERT_TRUE(r.has_value());
    EXPECT_STREQ(dst, src);
}

TEST(CopySlicesMaybeDeviceTest, MismatchedChunkingCopiesAcrossBoundaries) {
    const std::string payload = "0123456789abcdef";
    std::vector<char> src_buf(payload.begin(), payload.end());
    std::vector<char> dst_buf(payload.size(), '\0');

    // Source in 3 chunks, destination in 5; bytes must land identically.
    std::vector<Slice> src{
        {src_buf.data(), 5}, {src_buf.data() + 5, 7}, {src_buf.data() + 12, 4}};
    std::vector<Slice> dst{{dst_buf.data(), 2},
                           {dst_buf.data() + 2, 3},
                           {dst_buf.data() + 5, 1},
                           {dst_buf.data() + 6, 6},
                           {dst_buf.data() + 12, 4}};

    auto r = CopySlicesMaybeDevice(dst, src, payload.size(), "test");

    ASSERT_TRUE(r.has_value());
    EXPECT_EQ(std::string(dst_buf.begin(), dst_buf.end()), payload);
}

TEST(CopySlicesMaybeDeviceTest, ZeroSizeSlicesAreSkipped) {
    char src[] = "ab";
    char dst[sizeof(src)] = {};

    auto r =
        CopySlicesMaybeDevice({Slice{nullptr, 0}, Slice{dst, sizeof(src)}},
                              {Slice{src, sizeof(src)}}, sizeof(src), "test");

    ASSERT_TRUE(r.has_value());
    EXPECT_STREQ(dst, src);
}

TEST(CopySlicesMaybeDeviceTest, ShortDestinationUnderflows) {
    char src[] = "abcd";
    char dst[2] = {};

    auto r = CopySlicesMaybeDevice({Slice{dst, sizeof(dst)}},
                                   {Slice{src, sizeof(src) - 1}},
                                   sizeof(src) - 1, "test");

    ASSERT_FALSE(r.has_value());
    EXPECT_EQ(r.error(), ErrorCode::INVALID_PARAMS);
}

TEST(FanOutDuplicatesTest, SuccessMirrorsPrimaryResult) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(2);
    results[0] = 16;
    char src[] = "data";
    char dst[sizeof(src)] = {};

    FanOutDuplicates({DuplicateFanOutJob{.dup_result_index = 1,
                                         .primary_result_index = 0,
                                         .key = "k",
                                         .dup_bytes = sizeof(src),
                                         .primary_bytes = sizeof(src),
                                         .copy =
                                             [&]() {
                                                 return CopyMaybeDevice(
                                                     dst, src, sizeof(src),
                                                     "test");
                                             }}},
                     results);

    ASSERT_TRUE(results[1].has_value());
    EXPECT_EQ(*results[1], 16);
    EXPECT_STREQ(dst, src);
}

TEST(FanOutDuplicatesTest, PrimaryFailurePropagatesError) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(2);
    results[0] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    bool copy_ran = false;

    FanOutDuplicates(
        {DuplicateFanOutJob{.dup_result_index = 1,
                            .primary_result_index = 0,
                            .key = "k",
                            .dup_bytes = 4,
                            .primary_bytes = 4,
                            .copy =
                                [&]() {
                                    copy_ran = true;
                                    return tl::expected<void, ErrorCode>();
                                }}},
        results);

    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_FALSE(copy_ran);
}

TEST(FanOutDuplicatesTest, SizeMismatchFailsLoudlyWithoutCopying) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(2);
    results[0] = 4;
    bool copy_ran = false;

    FanOutDuplicates(
        {DuplicateFanOutJob{.dup_result_index = 1,
                            .primary_result_index = 0,
                            .key = "k",
                            .dup_bytes = 8,
                            .primary_bytes = 4,
                            .copy =
                                [&]() {
                                    copy_ran = true;
                                    return tl::expected<void, ErrorCode>();
                                }}},
        results);

    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_FALSE(copy_ran);
}

TEST(FanOutDuplicatesTest, CopyFailureRecordsCopyError) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(2);
    results[0] = 4;

    FanOutDuplicates({DuplicateFanOutJob{.dup_result_index = 1,
                                         .primary_result_index = 0,
                                         .key = "k",
                                         .dup_bytes = 4,
                                         .primary_bytes = 4,
                                         .copy =
                                             []() {
                                                 return tl::make_unexpected(
                                                     ErrorCode::TRANSFER_FAIL);
                                             }}},
                     results);

    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::TRANSFER_FAIL);
}

TEST(RemoteBufferGroupingTest, ScopesPartitioningToAscendProtocols) {
    EXPECT_TRUE(ShouldPartitionRemoteBuffers("ascend"));
    EXPECT_TRUE(ShouldPartitionRemoteBuffers("ascend_direct"));
    EXPECT_FALSE(ShouldPartitionRemoteBuffers("rdma"));
    EXPECT_FALSE(ShouldPartitionRemoteBuffers("tcp"));
    EXPECT_FALSE(ShouldPartitionRemoteBuffers("efa"));
    EXPECT_FALSE(ShouldPartitionRemoteBuffers("cxi"));
    EXPECT_FALSE(ShouldPartitionRemoteBuffers(""));
}

TEST(RemoteBufferGroupingTest, SingleOrDuplicateBufferSkipsSplitting) {
    std::vector<RemoteBufferRange> single{{0x10000, 0x1000}};
    EXPECT_TRUE(BuildDisjointRemoteBufferRanges(single).empty());

    // Multi-engine registrations publish identical (addr, length) per engine;
    // when they all refer to a single physical buffer, splitting is skipped.
    std::vector<RemoteBufferRange> dup_single{
        {0x10000, 0x1000},
        {0x10000, 0x1000},
    };
    EXPECT_TRUE(BuildDisjointRemoteBufferRanges(dup_single).empty());
}

TEST(RemoteBufferGroupingTest, DeduplicatesMultiEngineBuffersAndBuckets) {
    // Simulate an 8-device standalone segment in dual-engine mode (16 records,
    // 8 disjoint buffers, inserted out of address order).
    constexpr uint64_t kBufSize = 22ULL * 1024 * 1024 * 1024;
    std::vector<RemoteBufferRange> buffers;
    for (int i = 7; i >= 0; --i) {
        const uint64_t base = 0x280000000000ULL + i * kBufSize;
        buffers.push_back({base, kBufSize});
        buffers.push_back({base, kBufSize});
    }
    const auto ranges = BuildDisjointRemoteBufferRanges(buffers);
    ASSERT_EQ(ranges.size(), 8u);
    for (size_t i = 0; i < 8; ++i) {
        EXPECT_EQ(ranges[i].addr, 0x280000000000ULL + i * kBufSize);
        EXPECT_EQ(ranges[i].length, kBufSize);
        EXPECT_EQ(FindRemoteBufferBucket(ranges, ranges[i].addr, 4096), i);
        EXPECT_EQ(FindRemoteBufferBucket(
                      ranges, ranges[i].addr + kBufSize - 4096, 4096),
                  i);
    }
    // Out-of-range or cross-boundary addresses land in the fallback bucket.
    EXPECT_EQ(FindRemoteBufferBucket(ranges, 0x1000, 64), ranges.size());
    EXPECT_EQ(
        FindRemoteBufferBucket(ranges, ranges[0].addr + kBufSize - 64, 128),
        ranges.size());
    EXPECT_EQ(FindRemoteBufferBucket(ranges, ranges[7].addr + kBufSize, 64),
              ranges.size());
}

TEST(RemoteBufferGroupingTest, RejectsOverlappingAndExcessiveBuffers) {
    std::vector<RemoteBufferRange> overlapping{
        {0x1000, 0x2000},
        {0x2000, 0x2000},
    };
    EXPECT_TRUE(BuildDisjointRemoteBufferRanges(overlapping).empty());

    std::vector<RemoteBufferRange> too_many;
    for (uint64_t i = 0; i < 10; ++i) {
        too_many.push_back({0x10000 + i * 0x1000, 0x1000});
    }
    EXPECT_TRUE(
        BuildDisjointRemoteBufferRanges(too_many, /*max_buffers=*/8).empty());
}

}  // namespace
}  // namespace mooncake
