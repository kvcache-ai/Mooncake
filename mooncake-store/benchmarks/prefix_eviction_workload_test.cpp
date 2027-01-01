#include "prefix_eviction_workload.h"

#include <gtest/gtest.h>

namespace mooncake::benchmarks::prefix {
namespace {

TEST(PrefixEviction, StateComponentsMustMeetAtOneBoundary) {
    // Each endpoint owns a KV page, an index and two state objects.
    const std::vector<Path> paths = {{{0, 2, 4}, {4, 6, 8}}};
    const std::vector<uint64_t> sizes = {10, 1, 100, 5, 10, 1, 100, 5};
    // Equal byte and object coverage can yield zero, partial or full recovery.
    std::vector<uint8_t> live = {1, 1, 1, 0, 1, 1, 0, 1};
    const auto split = Evaluate(paths, 2, true, sizes, live);
    EXPECT_EQ(split.dense_complete, 1);
    EXPECT_EQ(split.live_objects, 6);
    EXPECT_EQ(split.live_bytes, 127);
    EXPECT_EQ(split.stranded_bytes, 127);
    EXPECT_EQ(split.recoverable_tokens, 0);

    std::swap(live[3], live[7]);
    const auto ancestor = Evaluate(paths, 2, true, sizes, live);
    EXPECT_EQ(ancestor.live_bytes, split.live_bytes);
    EXPECT_EQ(ancestor.stranded_bytes, 11);
    EXPECT_EQ(ancestor.recoverable_tokens, kPageTokens);

    std::swap(live[2], live[6]);
    std::swap(live[3], live[7]);
    const auto last = Evaluate(paths, 2, true, sizes, live);
    EXPECT_EQ(last.live_bytes, split.live_bytes);
    EXPECT_EQ(last.full, 1);
    EXPECT_EQ(last.stranded_bytes, 0);
    EXPECT_EQ(last.recoverable_tokens, 2 * kPageTokens);
    // A deeper state cannot restore an earlier request.
    EXPECT_EQ(Evaluate(paths, 1, true, sizes, live).recoverable_tokens, 0);
}

TEST(PrefixEviction, AnIndexHoleBlocksLaterCheckpoints) {
    const std::vector<Path> paths = {{{0, 2, 2}, {2, 4, 6}}};
    const std::vector<uint64_t> sizes(6, 10);
    std::vector<uint8_t> live(6, 1);
    EXPECT_EQ(Evaluate(paths, 2, true, sizes, live).full, 1);
    live[1] = 0;
    const auto score = Evaluate(paths, 2, true, sizes, live);
    EXPECT_EQ(score.dense_complete, 0);
    EXPECT_EQ(score.recoverable_tokens, 0);
    EXPECT_EQ(score.stranded_bytes, 50);
}

TEST(PrefixEviction, CountSharedObjectsOnceButCreditEveryRequest) {
    const std::vector<Path> paths = {{{0, 1, 1}, {1, 2, 2}},
                                     {{0, 1, 1}, {2, 3, 3}}};
    const std::vector<uint64_t> sizes = {10, 20, 30};
    const std::vector<uint8_t> live = {1, 0, 1};
    const auto score = Evaluate(paths, 2, false, sizes, live);
    EXPECT_EQ(score.objects, 3);
    EXPECT_EQ(score.bytes, 60);
    EXPECT_EQ(score.live_bytes, 40);
    EXPECT_EQ(score.stranded_bytes, 0);
    EXPECT_EQ(score.full, 1);
    EXPECT_EQ(score.recoverable_tokens, 3 * kPageTokens);
    EXPECT_EQ(score.requested_tokens, 4 * kPageTokens);
}

}  // namespace
}  // namespace mooncake::benchmarks::prefix
