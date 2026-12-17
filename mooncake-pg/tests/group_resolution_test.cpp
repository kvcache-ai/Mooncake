#include "control_plane/coordinator.h"

#include <gtest/gtest.h>

namespace mooncake {
namespace {

class CoordinatorFixture {
   public:
    CoordinatorFixture() : coordinator(3) {
        for (GlobalRank rank = 0; rank < 3; ++rank) {
            const auto response =
                coordinator.handleRegisterAgent(agent(rank)).response;
            EXPECT_TRUE(response.success);
        }
        for (GlobalRank rank = 0; rank < 3; ++rank) {
            LinkEventReport report;
            report.reporter_rank = rank;
            report.agent_session_id = 100 + rank;
            report.reporter_rank_epoch = 1;
            report.report_id = 1;
            report.events.assign(3, LinkEvent::EventType::Success);
            report.target_rank_epochs.assign(3, 1);
            coordinator.handleLinkEventReport(report);
        }
    }

    static RegisterAgentRequest agent(GlobalRank rank) {
        RegisterAgentRequest request;
        request.rank = rank;
        request.agent_session_id = 100 + rank;
        request.transfer_service_endpoint =
            DeviceTransferEndpoint{4096, 128ull << 20, {}};
        request.collective_workspace_endpoint =
            DeviceCollectiveWorkspaceEndpoint{0, 32ull << 20};
        return request;
    }

    RegisterGroupRequest registration(GlobalRank rank) {
        RegisterGroupRequest request;
        request.rank = rank;
        request.agent_session_id = 100 + rank;
        request.group_bootstrap_id = "test-resolution";
        request.max_group_size = 3;
        request.rank_order = {0, 1};
        return request;
    }

    CentralizedCoordinatorStateMachine coordinator;
};

TEST(GroupResolutionTest, RejectsAmbiguousExactAndHistoricalPrefix) {
    CoordinatorFixture fixture;
    auto short_request = fixture.registration(0);
    auto short_group =
        fixture.coordinator.handleRegisterGroup(short_request).response;
    ASSERT_TRUE(short_group.success) << short_group.reject_reason;
    auto long_request = short_request;
    long_request.rank_order = {0, 1, 2};
    auto long_group =
        fixture.coordinator.handleRegisterGroup(long_request).response;
    ASSERT_TRUE(long_group.success) << long_group.reject_reason;
    ASSERT_NE(short_group.view.group_id, long_group.view.group_id);
    ASSERT_TRUE(fixture.coordinator
                    .handleUnregisterGroup({long_group.view.group_id, 1, 101})
                    .response.success);

    auto replacement = fixture.registration(1);
    replacement.resolve_policy = GroupBootstrapIdResolvePolicy::AttachOrExtend;
    auto result = fixture.coordinator.handleRegisterGroup(replacement).response;
    EXPECT_FALSE(result.success);
    EXPECT_EQ(result.reject_reason, "ambiguous attach or extension target");
}

TEST(GroupResolutionTest, RejectsIncompatibleOrActiveSlot) {
    CoordinatorFixture fixture;
    auto original = fixture.registration(0);
    original.rank_order = {0, 1, 2};
    auto created = fixture.coordinator.handleRegisterGroup(original).response;
    ASSERT_TRUE(created.success) << created.reject_reason;
    auto replacement = fixture.registration(1);
    replacement.resolve_policy = GroupBootstrapIdResolvePolicy::AttachOrExtend;
    EXPECT_FALSE(
        fixture.coordinator.handleRegisterGroup(replacement).response.success);
    ASSERT_TRUE(fixture.coordinator
                    .handleUnregisterGroup({created.view.group_id, 1, 101})
                    .response.success);
    replacement.rank_order = {1, 0};
    EXPECT_FALSE(
        fixture.coordinator.handleRegisterGroup(replacement).response.success);
    replacement.rank_order = {0, 1};
    replacement.max_group_size = 2;
    EXPECT_FALSE(
        fixture.coordinator.handleRegisterGroup(replacement).response.success);
}

TEST(GroupResolutionTest, AcceptsUnregisteredSlotInExtendedOrder) {
    CentralizedCoordinatorStateMachine coordinator(4);
    for (GlobalRank rank = 0; rank < 4; ++rank) {
        auto agent = CoordinatorFixture::agent(rank);
        ASSERT_TRUE(coordinator.handleRegisterAgent(agent).response.success);
    }

    RegisterGroupRequest request;
    request.rank = 0;
    request.agent_session_id = 100;
    request.group_bootstrap_id = "test-prefix";
    request.max_group_size = 4;
    request.rank_order = {0, 1};
    auto created = coordinator.handleRegisterGroup(request).response;
    ASSERT_TRUE(created.success) << created.reject_reason;

    // Rank 3 reserves the complete order before rank 2 has registered.
    request.rank = 3;
    request.agent_session_id = 103;
    request.rank_order = {0, 1, 2, 3};
    request.resolve_policy = GroupBootstrapIdResolvePolicy::AttachOrExtend;
    auto extended = coordinator.handleRegisterGroup(request).response;
    ASSERT_TRUE(extended.success) << extended.reject_reason;
    ASSERT_EQ(extended.view.members[2].status, GroupMemberState::None);

    request.rank = 2;
    request.agent_session_id = 102;
    request.rank_order = {0, 1, 2};
    auto result = coordinator.handleRegisterGroup(request).response;
    ASSERT_TRUE(result.success) << result.reject_reason;
    EXPECT_EQ(result.view.group_id, created.view.group_id);
    EXPECT_EQ(result.view.rank_order, (std::vector<GlobalRank>{0, 1, 2, 3}));
    EXPECT_EQ(result.view.members[2].status, GroupMemberState::Inactive);
}

}  // namespace
}  // namespace mooncake
