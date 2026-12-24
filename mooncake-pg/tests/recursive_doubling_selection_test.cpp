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

TEST(RecursiveDoublingSelectionTest, RejectsMixedProviderVersionsOnAdmission) {
    GroupView view;
    view.gpu_collective_backend = GpuCollectiveBackend::New;
    view.collective_algorithm_choices = {
        {OpType::AllGather, UINT64_MAX,
         DeviceCollectiveAlgorithm::RecursiveDoubling}};
    view.members.resize(2);
    for (auto& member : view.members) {
        member.status = GroupMemberState::Active;
        member.preferred_gpu_collective_backend = GpuCollectiveBackend::New;
        member.endpoint.emplace();
        auto& endpoint = member.endpoint->device_collective;
        endpoint.view_epoch_signal_count = 2;
        endpoint.supported_algorithms = {
            DeviceCollectiveAlgorithm::RecursiveDoubling};
        endpoint.algorithms = {{.key = "recursive_doubling", .version = 2}};
    }
    EXPECT_TRUE(validateCollectiveSelection(view).has_value());
    view.members[1].endpoint->device_collective.algorithms[0].version = 1;
    EXPECT_FALSE(validateCollectiveSelection(view).has_value());
    view.members[1].status = GroupMemberState::Inactive;
    EXPECT_TRUE(validateCollectiveSelection(view).has_value());
    view.members[1].status = GroupMemberState::Active;
    view.members[1].endpoint->device_collective.algorithms.clear();
    EXPECT_FALSE(validateCollectiveSelection(view).has_value());
}

}  // namespace
}  // namespace mooncake
