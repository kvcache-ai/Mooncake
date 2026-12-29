#include "control_plane/collective_selection.h"

#include <gtest/gtest.h>

namespace mooncake {
namespace {

TEST(RecursiveDoublingSelectionTest, RequiresExplicitAllGatherOperation) {
    const auto result = parseCollectiveAlgorithmChoices("recursive_doubling");
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code, PGErrorCode::InvalidArgument);
}

TEST(RecursiveDoublingSelectionTest, AcceptsExplicitAllGatherOperation) {
    const auto result =
        parseCollectiveAlgorithmChoices("allgather:recursive_doubling");
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(result->has_value());
    ASSERT_EQ((*result)->size(), 1);
    EXPECT_EQ((*result)->front().operation, OpType::AllGather);
    EXPECT_EQ((*result)->front().algorithm,
              DeviceCollectiveAlgorithm::RecursiveDoubling);
}

TEST(RecursiveDoublingSelectionTest, RejectsExplicitAllReduceOperation) {
    const auto result =
        parseCollectiveAlgorithmChoices("allreduce:recursive_doubling");
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code, PGErrorCode::InvalidArgument);
}

}  // namespace
}  // namespace mooncake
