#include "control_plane/coordinator.h"

#include "control_plane/agent.h"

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

// Drive the real coordinator without device transport, then inject a negative
// view acknowledgement as if one rank failed to install its plan.
class ViewAckFixture : public testing::Test {
   protected:
    CentralizedCoordinatorStateMachine coordinator{2};
    GroupView view;

    void SetUp() override {
        for (GlobalRank rank = 0; rank < 2; ++rank) {
            RegisterAgentRequest agent;
            agent.rank = rank;
            agent.agent_session_id = 100 + rank;
            ASSERT_TRUE(
                coordinator.handleRegisterAgent(agent).response.success);
        }
        for (GlobalRank rank = 0; rank < 2; ++rank) {
            LinkEventReport report;
            report.reporter_rank = rank;
            report.agent_session_id = 100 + rank;
            report.reporter_rank_epoch = 1;
            report.report_id = 1;
            report.events.assign(2, LinkEvent::EventType::Success);
            report.target_rank_epochs.assign(2, 1);
            coordinator.handleLinkEventReport(report);
        }
        for (GlobalRank rank = 0; rank < 2; ++rank) {
            RegisterGroupRequest req;
            req.rank = rank;
            req.agent_session_id = 100 + rank;
            req.group_bootstrap_id = "view-ack-test";
            req.rank_order = {0, 1};
            req.max_group_size = 2;
            auto registered = coordinator.handleRegisterGroup(req).response;
            ASSERT_TRUE(registered.success) << registered.reject_reason;
            view = registered.view;
        }
        for (GlobalRank rank = 0; rank < 2; ++rank) {
            PublishEndpointRequest req;
            req.rank = rank;
            req.agent_session_id = 100 + rank;
            req.endpoints.push_back({view.group_id, {}});
            auto published = coordinator.handlePublishEndpoint(req);
            ASSERT_TRUE(published.response.success);
            for (const auto& effect : published.effects) {
                if (const auto* push = std::get_if<PushViewUpdate>(&effect))
                    view = push->view;
            }
        }
        ASSERT_EQ(view.status, GroupStatus::BootstrapSyncing);
    }

    static const GroupView* pushed(const CoordinatorApplyResult<void>& result) {
        for (const auto& effect : result.effects)
            if (const auto* push = std::get_if<PushViewUpdate>(&effect))
                return &push->view;
        return nullptr;
    }
};

TEST_F(ViewAckFixture, NackBroadcastsTerminalViewAndLateAckCannotReadyGroup) {
    auto failure = coordinator.handleViewUpdateAck(
        view.group_id, 1, view.epoch, false, "incompatible endpoint");
    const auto* rejected = pushed(failure);
    ASSERT_NE(rejected, nullptr);
    // Use the numeric value so this regression also compiles at the old head.
    EXPECT_EQ(static_cast<uint8_t>(rejected->status), 3);
    EXPECT_GT(rejected->epoch, view.epoch);
    auto late =
        coordinator.handleViewUpdateAck(view.group_id, 0, view.epoch, true);
    EXPECT_EQ(pushed(late), nullptr);
    EXPECT_TRUE(coordinator
                    .handleViewUpdateAck(view.group_id, 1, rejected->epoch,
                                         false, "duplicate")
                    .effects.empty());
}

TEST_F(ViewAckFixture, UnregisterRacingNackCannotCommitBootstrap) {
    EXPECT_TRUE(
        coordinator.handleViewUpdateAck(view.group_id, 0, view.epoch, true)
            .effects.empty());
    auto removed = coordinator.handleUnregisterGroup({view.group_id, 1, 101});
    ASSERT_TRUE(removed.response.success);
    bool failed = false;
    for (const auto& effect : removed.effects) {
        if (const auto* push = std::get_if<PushViewUpdate>(&effect)) {
            EXPECT_NE(push->view.status, GroupStatus::Ready);
            failed |= static_cast<uint8_t>(push->view.status) == 3;
        }
    }
    EXPECT_TRUE(failed);
    EXPECT_TRUE(coordinator
                    .handleViewUpdateAck(view.group_id, 1, view.epoch, false,
                                         "late NACK")
                    .effects.empty());
}

TEST_F(ViewAckFixture, AcknowledgedRankLeavingStillAbortsBootstrap) {
    EXPECT_TRUE(
        coordinator.handleViewUpdateAck(view.group_id, 0, view.epoch, true)
            .effects.empty());
    auto removed = coordinator.handleUnregisterGroup({view.group_id, 0, 100});
    ASSERT_TRUE(removed.response.success);
    bool failed = false;
    for (const auto& effect : removed.effects) {
        if (const auto* push = std::get_if<PushViewUpdate>(&effect)) {
            EXPECT_NE(push->view.status, GroupStatus::Ready);
            failed |= push->view.status == GroupStatus::Failed;
        }
    }
    EXPECT_TRUE(failed);
    EXPECT_TRUE(
        coordinator.handleViewUpdateAck(view.group_id, 1, view.epoch, true)
            .effects.empty());
}

TEST_F(ViewAckFixture, ObsoleteOrAlreadyCountedNackCannotRejectHealthyView) {
    EXPECT_TRUE(coordinator
                    .handleViewUpdateAck(view.group_id, 0, view.epoch - 1,
                                         false, "stale")
                    .effects.empty());
    EXPECT_TRUE(
        coordinator.handleViewUpdateAck(view.group_id, 0, view.epoch, true)
            .effects.empty());
    EXPECT_TRUE(coordinator
                    .handleViewUpdateAck(view.group_id, 0, view.epoch, false,
                                         "duplicate")
                    .effects.empty());
    auto ready =
        coordinator.handleViewUpdateAck(view.group_id, 1, view.epoch, true);
    ASSERT_NE(pushed(ready), nullptr);
    EXPECT_EQ(pushed(ready)->status, GroupStatus::Ready);
}

TEST_F(ViewAckFixture, FailedMembershipProposalTerminatesGroup) {
    auto first =
        coordinator.handleViewUpdateAck(view.group_id, 0, view.epoch, true);
    auto ready =
        coordinator.handleViewUpdateAck(view.group_id, 1, view.epoch, true);
    ASSERT_NE(pushed(ready), nullptr);
    ProposeViewUpdateRequest req;
    req.group_id = view.group_id;
    req.source_rank = 0;
    req.agent_session_id = 100;
    req.requested_ranks = {1};
    req.is_activation = false;
    auto proposal = coordinator.handleProposeViewUpdate(7, req);
    const auto* changed = pushed(proposal);
    ASSERT_NE(changed, nullptr);
    auto rejected = coordinator.handleViewUpdateAck(
        view.group_id, 0, changed->epoch, false, "install failed");
    ASSERT_NE(pushed(rejected), nullptr);
    EXPECT_EQ(static_cast<uint8_t>(pushed(rejected)->status), 3);
    bool saw_rejection = false;
    for (const auto& effect : rejected.effects) {
        if (auto* reply = std::get_if<ReplyProposal>(&effect)) {
            saw_rejection = true;
            EXPECT_EQ(reply->response.status, ProposalStatus::Rejected);
        }
    }
    EXPECT_TRUE(saw_rejection);
    EXPECT_TRUE(
        coordinator.handleViewUpdateAck(view.group_id, 1, changed->epoch, true)
            .effects.empty());
}

TEST(AgentViewCommitTest, CandidateIsNotPublishedUntilCommunicatorApplied) {
    AgentStateMachine agent(0, 2);
    GroupView initial;
    initial.group_id = "agent-view";
    initial.rank_order = {0, 1};
    initial.max_group_size = 2;
    initial.members.resize(2);
    initial.members[0].status = GroupMemberState::Active;
    initial.members[1].status = GroupMemberState::Active;
    agent.registerGroup(initial);
    EXPECT_TRUE(agent.getGroupView(initial.group_id).group_id.empty());
    agent.commitGroupView(initial);

    auto candidate = initial;
    candidate.epoch = 1;
    candidate.status = GroupStatus::Ready;
    auto effects = agent.applyGroupView(candidate);
    ASSERT_TRUE(effects.has_value());
    EXPECT_EQ(agent.getGroupView(initial.group_id).epoch, 0);
    // The caller can decline to commit on a real installation error; the
    // candidate remains eligible for retry and never acknowledges as Ready.
    EXPECT_TRUE(agent.applyGroupView(candidate).has_value());
    agent.commitGroupView(candidate);
    EXPECT_EQ(agent.getGroupView(initial.group_id).status, GroupStatus::Ready);
    auto duplicate = agent.applyGroupView(candidate);
    ASSERT_TRUE(duplicate.has_value());
    EXPECT_TRUE(duplicate->empty());
}

TEST(GroupViewFailureTest, FailureReasonRoundTrips) {
    GroupView view;
    view.group_id = "failed";
    view.epoch = 4;
    view.status = GroupStatus::Failed;
    view.failure_reason = "incompatible endpoint";
    auto encoded = struct_pack::serialize(view);
    GroupView decoded;
    ASSERT_FALSE(struct_pack::deserialize_to(decoded, encoded));
    EXPECT_EQ(decoded, view);
}

}  // namespace
}  // namespace mooncake
