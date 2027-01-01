#include "control_plane/coordinator.h"
#include "control_plane/agent.h"

#include <algorithm>
#include <array>
#include <gtest/gtest.h>

#include "device_comm/device_collective/algorithms/ring/ring_types.cuh"
#include "device_comm/device_collective/algorithms/oneshot/one_shot_types.cuh"
#include "device_comm/device_collective/algorithms/tree/tree_types.cuh"
#include "device_comm/device_collective/device_control_update.h"

namespace mooncake {
namespace {

class CoordinatorFixture {
   public:
    explicit CoordinatorFixture(
        std::optional<DeviceAllReduceAlgorithm> algorithm)
        : coordinator(3, std::chrono::microseconds(50000), algorithm) {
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

    RegisterAgentRequest agent(GlobalRank rank) {
        RegisterAgentRequest request;
        request.rank = rank;
        request.agent_session_id = 100 + rank;
        request.transfer_service_endpoint =
            DeviceTransferEndpoint{4096, 128ull << 20, {}};
        request.collective_workspace_endpoint =
            DeviceCollectiveWorkspaceEndpoint{0, 32ull << 20};
        return request;
    }

    RegisterGroupRequest registration(
        GlobalRank rank, std::optional<GpuCollectiveBackend> preference =
                             GpuCollectiveBackend::New) {
        RegisterGroupRequest request;
        request.rank = rank;
        request.agent_session_id = 100 + rank;
        request.group_bootstrap_id = "test-tree";
        request.max_group_size = 3;
        request.rank_order = rank == 2 ? std::vector<GlobalRank>{0, 1, 2}
                                       : std::vector<GlobalRank>{0, 1};
        request.preferred_gpu_collective_backend = preference;
        request.resolve_policy =
            rank == 2 ? GroupBootstrapIdResolvePolicy::AttachOrExtend
                      : GroupBootstrapIdResolvePolicy::CreateOrAttach;
        return request;
    }

    GroupEndpointInfo endpoint(GlobalRank rank, bool atomic = false) {
        GroupEndpointInfo info;
        auto& endpoint = info.device_collective;
        endpoint.view_epoch_signal = 32ull << 20;
        endpoint.view_epoch_signal_count = 3;
        endpoint.simple.emplace(SimpleEndpoint{(32ull << 20) + 512, 640});
        endpoint.tree.emplace();
        if (atomic) {
            LLEndpoint ll;
            ll.device_uuid[0] = rank;
            for (GlobalRank peer = 0; peer < 3; ++peer) {
                if (peer == rank) continue;
                DeviceUUID uuid{};
                uuid[0] = peer;
                ll.native_atomic_peer_uuids.push_back(uuid);
            }
            endpoint.ll.emplace(ll);
            endpoint.one_shot.emplace(OneShotEndpoint{64ull << 20, 4ull << 20});
        }
        return info;
    }

    PublishEndpointResponse publish(GlobalRank rank, GroupEndpointInfo info) {
        PublishEndpointRequest request;
        request.rank = rank;
        request.agent_session_id = 100 + rank;
        request.endpoints.push_back({group, std::move(info)});
        const auto result = coordinator.handlePublishEndpoint(request);
        for (const auto& effect : result.effects) {
            const auto* update = std::get_if<PushViewUpdate>(&effect);
            if (!update || update->view.status != GroupStatus::BootstrapSyncing)
                continue;
            const auto epoch = update->view.epoch;
            coordinator.handleViewUpdateAck(group, 0, epoch, true);
            coordinator.handleViewUpdateAck(group, 1, epoch, true);
        }
        return result.response;
    }

    GroupView snapshot() {
        const auto response =
            coordinator.handleRegisterAgent(agent(0)).response;
        for (const auto& view : response.groups)
            if (view.group_id == group) return view;
        ADD_FAILURE() << "group snapshot missing";
        return {};
    }

    void ready(bool atomic = false,
               std::optional<GpuCollectiveBackend> preference =
                   GpuCollectiveBackend::New) {
        auto first =
            coordinator.handleRegisterGroup(registration(0, preference));
        ASSERT_TRUE(first.response.success) << first.response.reject_reason;
        group = first.response.view.group_id;
        // Device links become healthy after the current endpoint snapshot is
        // installed by every participant.
        for (const auto& effect : first.effects) {
            const auto* update =
                std::get_if<PushTransferEndpointUpdate>(&effect);
            if (!update) continue;
            const auto& snapshot = update->push.snapshot;
            for (const auto rank : snapshot.participants) {
                coordinator.handleTransferEndpointUpdateAck(
                    {.rank = rank,
                     .rank_epoch = snapshot.rank_epochs[rank],
                     .version = snapshot.version,
                     .applied = true});
            }
        }
        ASSERT_TRUE(coordinator.handleRegisterGroup(registration(1, preference))
                        .response.success);
        ASSERT_TRUE(
            publish(0, preference ? endpoint(0, atomic) : GroupEndpointInfo{})
                .success);
        ASSERT_TRUE(
            publish(1, preference ? endpoint(1, atomic) : GroupEndpointInfo{})
                .success);
        ASSERT_EQ(snapshot().status, GroupStatus::Ready);
    }

    CentralizedCoordinatorStateMachine coordinator;
    GroupId group;
};

TEST(GroupResolutionTest, RejectsAmbiguousExactAndHistoricalPrefix) {
    CoordinatorFixture fixture(std::nullopt);
    auto short_request = fixture.registration(0, std::nullopt);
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

    auto replacement = fixture.registration(1, std::nullopt);
    replacement.resolve_policy = GroupBootstrapIdResolvePolicy::AttachOrExtend;
    auto result = fixture.coordinator.handleRegisterGroup(replacement).response;
    EXPECT_FALSE(result.success);
    EXPECT_EQ(result.reject_reason, "ambiguous attach or extension target");
}

TEST(GroupResolutionTest, RejectsIncompatibleOrActiveSlot) {
    CoordinatorFixture fixture(std::nullopt);
    auto original = fixture.registration(0, std::nullopt);
    original.rank_order = {0, 1, 2};
    auto created = fixture.coordinator.handleRegisterGroup(original).response;
    ASSERT_TRUE(created.success) << created.reject_reason;
    auto replacement = fixture.registration(1, std::nullopt);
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
    CentralizedCoordinatorStateMachine coordinator(
        4, std::chrono::microseconds(50000), std::nullopt);
    for (GlobalRank rank = 0; rank < 4; ++rank) {
        RegisterAgentRequest agent;
        agent.rank = rank;
        agent.agent_session_id = 100 + rank;
        agent.transfer_service_endpoint =
            DeviceTransferEndpoint{4096, 128ull << 20, {}};
        agent.collective_workspace_endpoint =
            DeviceCollectiveWorkspaceEndpoint{0, 32ull << 20};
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

TEST(TreeCoordinatorTest,
     ExplicitTreeSelectsTheWholeByteRangeWithoutAtomicPeers) {
    CoordinatorFixture fixture(DeviceAllReduceAlgorithm::Tree);
    fixture.ready();
    const auto view = fixture.snapshot();
    EXPECT_EQ(view.gpu_collective_backend, GpuCollectiveBackend::New);
    ASSERT_EQ(view.all_reduce_algorithm_choices.size(), 1u);
    EXPECT_EQ(view.all_reduce_algorithm_choices[0].algorithm,
              DeviceAllReduceAlgorithm::Tree);
    EXPECT_EQ(view.all_reduce_algorithm_choices[0].max_bytes, UINT64_MAX);
}

TEST(TreeCoordinatorTest, LegacyRejectionDisallowsLocalFallback) {
    CoordinatorFixture fixture(DeviceAllReduceAlgorithm::Tree);
    const auto response = fixture.coordinator
                              .handleRegisterGroup(fixture.registration(
                                  0, GpuCollectiveBackend::Legacy))
                              .response;
    EXPECT_FALSE(response.success);
    ASSERT_TRUE(response.allow_local_fallback);
    EXPECT_FALSE(*response.allow_local_fallback);
}

TEST(TreeCoordinatorTest, RejectsMissingCapabilityDuringBootstrap) {
    CoordinatorFixture fixture(DeviceAllReduceAlgorithm::Tree);
    const auto first =
        fixture.coordinator.handleRegisterGroup(fixture.registration(0))
            .response;
    ASSERT_TRUE(first.success);
    fixture.group = first.view.group_id;
    auto endpoint = fixture.endpoint(0);
    endpoint.device_collective.tree.reset();
    const auto response = fixture.publish(0, endpoint);
    EXPECT_FALSE(response.success);
    EXPECT_NE(response.reject_reason.find("Tree v1"), std::string::npos);
    EXPECT_FALSE(fixture.snapshot().members[0].endpoint);
}

TEST(TreeCoordinatorTest, RejectsIncompatibleJoinerWithoutChangingActiveTree) {
    for (const auto version : {0u, 2u}) {
        CoordinatorFixture fixture(DeviceAllReduceAlgorithm::Tree);
        fixture.ready();
        ASSERT_TRUE(
            fixture.coordinator.handleRegisterGroup(fixture.registration(2))
                .response.success);
        const auto before = fixture.snapshot();
        auto endpoint = fixture.endpoint(2);
        if (version == 0)
            endpoint.device_collective.tree.reset();
        else
            endpoint.device_collective.tree->version = version;
        EXPECT_FALSE(fixture.publish(2, endpoint).success);
        const auto after = fixture.snapshot();
        EXPECT_EQ(after, before);
        EXPECT_TRUE(after.members[0].isActive());
        EXPECT_TRUE(after.members[1].isActive());
        EXPECT_FALSE(after.members[2].isActive());
        EXPECT_EQ(after.gpu_collective_backend, GpuCollectiveBackend::New);
        EXPECT_EQ(after.all_reduce_algorithm_choices[0].algorithm,
                  DeviceAllReduceAlgorithm::Tree);
        EXPECT_FALSE(
            fixture.coordinator
                .handleConfirmReadyForActivation({fixture.group, 2, 102})
                .response.success);
    }
}

TEST(TreeCoordinatorTest, RejectsInvalidSignalRangesBeforeChangingTheView) {
    CoordinatorFixture fixture(DeviceAllReduceAlgorithm::Tree);
    fixture.ready();
    ASSERT_TRUE(fixture.coordinator.handleRegisterGroup(fixture.registration(2))
                    .response.success);
    const auto before = fixture.snapshot();
    for (uint32_t invalid = 0; invalid < 5; ++invalid) {
        auto endpoint = fixture.endpoint(2);
        auto& device = endpoint.device_collective;
        switch (invalid) {
            case 0:
                device.simple->signal_count = 1;
                break;
            case 1:
                device.simple->signal_offset = UINT64_MAX;
                break;
            case 2:
                device.simple->signal_offset = 16;
                break;
            case 3:
                device.view_epoch_signal = device.simple->signal_offset;
                break;
            case 4:
                device.view_epoch_signal_count = 1;
                break;
        }
        EXPECT_FALSE(fixture.publish(2, endpoint).success);
        EXPECT_EQ(fixture.snapshot(), before);
    }
}

TEST(TreeCoordinatorTest, AutoRingOneShotAndCpuPoliciesRemainUnchanged) {
    for (const auto algorithm :
         {std::optional<DeviceAllReduceAlgorithm>{},
          std::optional{DeviceAllReduceAlgorithm::Ring},
          std::optional{DeviceAllReduceAlgorithm::OneShot}}) {
        CoordinatorFixture fixture(algorithm);
        fixture.ready(true);
        const auto choices = fixture.snapshot().all_reduce_algorithm_choices;
        if (algorithm == DeviceAllReduceAlgorithm::Ring) {
            EXPECT_TRUE(choices.empty());
        } else {
            ASSERT_EQ(choices.size(), 1u);
            EXPECT_EQ(choices[0].algorithm, DeviceAllReduceAlgorithm::OneShot);
            EXPECT_EQ(choices[0].max_bytes,
                      algorithm ? UINT64_MAX : 512ull * 1024);
        }
    }
    CoordinatorFixture unavailable(DeviceAllReduceAlgorithm::OneShot);
    unavailable.ready();
    EXPECT_TRUE(unavailable.snapshot().all_reduce_algorithm_choices.empty());
    CoordinatorFixture cpu(DeviceAllReduceAlgorithm::Tree);
    cpu.ready(false, std::nullopt);
    EXPECT_FALSE(cpu.snapshot().gpu_collective_backend);
    EXPECT_TRUE(cpu.snapshot().all_reduce_algorithm_choices.empty());
}

TEST(ControlPlaneBootstrapTest, RejectsFoundingAgentAndLateRegistration) {
    CoordinatorFixture fixture(std::nullopt);
    auto first = fixture.coordinator
                     .handleRegisterGroup(fixture.registration(0, std::nullopt))
                     .response;
    ASSERT_TRUE(first.success);
    fixture.group = first.view.group_id;
    ASSERT_TRUE(fixture.coordinator
                    .handleRegisterGroup(fixture.registration(1, std::nullopt))
                    .response.success);
    auto termination = fixture.coordinator.handleUnregisterAgent({1, 101});
    ASSERT_TRUE(termination.response.success);
    const auto rejected = fixture.snapshot();
    EXPECT_EQ(rejected.status, GroupStatus::BootstrapRejected);
    ASSERT_TRUE(rejected.bootstrap_reject_reason.has_value());
    EXPECT_NE(rejected.bootstrap_reject_reason.value().find("unregistered"),
              std::string::npos);
    const auto retry =
        fixture.coordinator
            .handleRegisterGroup(fixture.registration(0, std::nullopt))
            .response;
    ASSERT_TRUE(retry.success);
    EXPECT_EQ(retry.view, rejected);
}

TEST(ControlPlaneBootstrapTest, RejectsConfirmedIncompatibleEndpoint) {
    CoordinatorFixture fixture(DeviceAllReduceAlgorithm::Tree);
    auto first =
        fixture.coordinator.handleRegisterGroup(fixture.registration(0));
    ASSERT_TRUE(first.response.success);
    fixture.group = first.response.view.group_id;
    ASSERT_TRUE(fixture.coordinator.handleRegisterGroup(fixture.registration(1))
                    .response.success);
    auto endpoint = fixture.endpoint(1);
    endpoint.device_collective.tree.reset();
    auto response = fixture.publish(1, endpoint);
    EXPECT_FALSE(response.success);
    auto rejected = fixture.snapshot();
    EXPECT_EQ(rejected.status, GroupStatus::BootstrapRejected);
    EXPECT_FALSE(rejected.members[1].endpoint);
}

TEST(ControlPlaneBootstrapTest, LateAckCannotCommitRejectedView) {
    CoordinatorFixture fixture(std::nullopt);
    auto first = fixture.coordinator.handleRegisterGroup(
        fixture.registration(0, std::nullopt));
    ASSERT_TRUE(first.response.success);
    fixture.group = first.response.view.group_id;
    for (const auto& effect : first.effects) {
        const auto* update = std::get_if<PushTransferEndpointUpdate>(&effect);
        if (!update) continue;
        const auto& snapshot = update->push.snapshot;
        for (auto rank : snapshot.participants) {
            fixture.coordinator.handleTransferEndpointUpdateAck(
                {.rank = rank,
                 .rank_epoch = snapshot.rank_epochs[rank],
                 .version = snapshot.version,
                 .applied = true});
        }
    }
    ASSERT_TRUE(fixture.coordinator
                    .handleRegisterGroup(fixture.registration(1, std::nullopt))
                    .response.success);
    for (GlobalRank rank = 0; rank < 2; ++rank) {
        PublishEndpointRequest req;
        req.rank = rank;
        req.agent_session_id = 100 + rank;
        req.endpoints.push_back({fixture.group, GroupEndpointInfo{}});
        ASSERT_TRUE(
            fixture.coordinator.handlePublishEndpoint(req).response.success);
    }
    const auto pending = fixture.snapshot();
    ASSERT_EQ(pending.status, GroupStatus::BootstrapSyncing);
    ASSERT_TRUE(
        fixture.coordinator.handleUnregisterAgent({1, 101}).response.success);
    fixture.coordinator.handleViewUpdateAck(fixture.group, 0, pending.epoch,
                                            true);
    fixture.coordinator.handleViewUpdateAck(fixture.group, 1, pending.epoch,
                                            true);
    EXPECT_EQ(fixture.snapshot().status, GroupStatus::BootstrapRejected);
}

TEST(ControlPlaneBootstrapTest, ReadyGroupIsNotRejectedByUnregister) {
    CoordinatorFixture fixture(std::nullopt);
    fixture.ready(false, std::nullopt);
    ASSERT_TRUE(
        fixture.coordinator.handleUnregisterAgent({1, 101}).response.success);
    EXPECT_EQ(fixture.snapshot().status, GroupStatus::Ready);
}

TEST(ControlPlaneBootstrapTest, AgentDoesNotInstallRejectedView) {
    AgentStateMachine agent(0, 2);
    GroupView view;
    view.group_id = "test-bootstrap";
    view.rank_order = {0, 1};
    view.members.resize(2);
    view.members[0].status = GroupMemberState::Active;
    view.members[1].status = GroupMemberState::Active;
    agent.registerGroup(view);
    view.status = GroupStatus::BootstrapRejected;
    view.bootstrap_reject_reason = "incompatible endpoint";
    ++view.epoch;
    auto result = agent.applyGroupView(view);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1u);
    auto* rejected = std::get_if<NotifyGroupRejected>(&result->front());
    ASSERT_NE(rejected, nullptr);
    EXPECT_EQ(rejected->reason, "incompatible endpoint");
    ++view.epoch;
    view.status = GroupStatus::Ready;
    EXPECT_FALSE(agent.applyGroupView(view).has_value());
}

TEST(CollectiveSelectionTest, RejectsActiveEndpointThatChangesSelection) {
    CoordinatorFixture fixture(DeviceAllReduceAlgorithm::OneShot);
    fixture.ready(true);
    const auto before = fixture.snapshot();
    auto endpoint = fixture.endpoint(0, true);
    endpoint.device_collective.one_shot.reset();
    const auto response = fixture.publish(0, endpoint);
    EXPECT_FALSE(response.success);
    EXPECT_EQ(fixture.snapshot(), before);
}

TEST(CollectiveSelectionTest, IncompatibleActiveRegistrationDisallowsFallback) {
    CoordinatorFixture fixture(std::nullopt);
    fixture.ready(true);
    const auto before = fixture.snapshot();
    const auto response = fixture.coordinator
                              .handleRegisterGroup(fixture.registration(
                                  0, GpuCollectiveBackend::Legacy))
                              .response;
    EXPECT_FALSE(response.success);
    ASSERT_TRUE(response.allow_local_fallback.has_value());
    EXPECT_FALSE(*response.allow_local_fallback);
    EXPECT_EQ(fixture.snapshot(), before);
}

TEST(CollectiveSelectionTest, InvalidPublicationBatchDoesNotChangeView) {
    CoordinatorFixture fixture(std::nullopt);
    fixture.ready(true);
    const auto before = fixture.snapshot();
    PublishEndpointRequest request;
    request.rank = 0;
    request.agent_session_id = 100;
    request.endpoints.push_back({fixture.group, fixture.endpoint(0, true)});
    request.endpoints.push_back({"missing-group", GroupEndpointInfo{}});
    EXPECT_FALSE(
        fixture.coordinator.handlePublishEndpoint(request).response.success);
    EXPECT_EQ(fixture.snapshot(), before);
}

TEST(TreeControlUpdateTest,
     FullRecoveryConfigurationUsesEightOperationsWithinPayload) {
    SimpleBindings simple{};
    LLBindings ll{};
    RingAllReducePlan ring{};
    OneShotAllReducePlan one_shot{};
    TreeAllReducePlan tree{};
    std::array<int32_t, kMaxNumRanks> mirror{};
    std::array<uint64_t, 5 * kMaxDeviceCollectiveChannels * kMaxNumRanks>
        signals{};
    std::array<SimplePeerProgress, kMaxDeviceCollectiveChannels * kMaxNumRanks>
        progress{};
    ControlUpdateBuilder builder;
    ASSERT_TRUE(builder.copyBytes(mirror.data(), mirror.data(), sizeof(mirror))
                    .has_value());
    ASSERT_TRUE(
        builder.copyBytes(&simple, &simple, sizeof(simple)).has_value());
    ASSERT_TRUE(builder.fillU64(signals.data(), 0, signals.size()).has_value());
    ASSERT_TRUE(
        builder.fillBytes(progress.data(), 0, sizeof(progress)).has_value());
    ASSERT_TRUE(builder.copyBytes(&ll, &ll, sizeof(ll)).has_value());
    ASSERT_TRUE(builder.copyBytes(&ring, &ring, sizeof(ring)).has_value());
    ASSERT_TRUE(
        builder.copyBytes(&one_shot, &one_shot, sizeof(one_shot)).has_value());
    ASSERT_TRUE(builder.copyBytes(&tree, &tree, sizeof(tree)).has_value());
    EXPECT_EQ(builder.controlUpdate().operation_count, 8u);
    EXPECT_LE(builder.controlUpdate().payload_size,
              kDeviceControlUpdatePayloadBytes);
    // The eight Tree recovery operations need not exhaust the shared
    // mailbox. Exercise the configured operation limit, not a fixed count.
    while (builder.controlUpdate().operation_count <
           kMaxDeviceControlUpdateOperations) {
        ASSERT_TRUE(builder.fillBytes(progress.data(), 0, 0).has_value());
    }
    EXPECT_EQ(builder.controlUpdate().operation_count,
              kMaxDeviceControlUpdateOperations);
    EXPECT_FALSE(builder.fillBytes(progress.data(), 0, 0).has_value());
}

}  // namespace
}  // namespace mooncake
