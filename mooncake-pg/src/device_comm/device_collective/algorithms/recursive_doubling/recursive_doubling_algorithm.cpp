#include "device_comm/device_collective/algorithms/recursive_doubling/recursive_doubling_algorithm.h"

#include <string>

#include "device_comm/device_collective/device_control_update.h"
#include "device_comm/device_collective/device_collective_workspace.h"
#include "device_comm/device_collective/protocols/simple/simple_protocol.h"

namespace mooncake {

RecursiveDoublingAlgorithm::RecursiveDoublingAlgorithm(
    DeviceCollectiveWorkspace& workspace, const SimpleProtocol& simple)
    : AlgorithmProvider(DeviceCollectiveAlgorithm::RecursiveDoubling,
                        kAlgorithmKey, kEndpointVersion, simple,
                        {OpType::AllGather}),
      workspace_(workspace),
      simple_(simple) {}

PGResult<std::unique_ptr<RecursiveDoublingAlgorithm>>
RecursiveDoublingAlgorithm::create(int device_index,
                                   CollectiveRuntimeBindings collective,
                                   DeviceCollectiveWorkspace& workspace,
                                   const SimpleProtocol& simple) {
    PG_VALIDATE_ARG(simple.state() && collective.transfer_handle &&
                        collective.group_view && collective.invocation_state &&
                        collective.control_mailbox &&
                        collective.view_epoch_signals,
                    "RecursiveDoubling device bindings are incomplete");
    auto algorithm = std::unique_ptr<RecursiveDoublingAlgorithm>(
        new RecursiveDoublingAlgorithm(workspace, simple));
    const RecursiveDoublingDeviceState initial_state{
        .plan = {},
        .collective = collective,
        .simple = simple.state(),
    };
    PG_TRY(algorithm->state_, GpuBuffer<RecursiveDoublingDeviceState>::fromHost(
                                  device_index, initial_state));
    return algorithm;
}

AlgorithmEndpoint RecursiveDoublingAlgorithm::localEndpoint() const {
    return {
        .key = std::string(key()),
        .version = endpointVersion(),
        // RecursiveDoubling uses the shared workspace and Simple protocol
        // endpoints, so it has no algorithm-specific metadata.
        .metadata = {},
    };
}

PGResult<void> RecursiveDoublingAlgorithm::updatePlan(
    const ResolvedGroupView& view, ControlUpdateBuilder& builder) const {
    PG_TRY(auto plan, buildPlan(view));
    return appendPlanUpdate(builder, plan);
}

PGResult<void> RecursiveDoublingAlgorithm::invalidatePlan(
    ControlUpdateBuilder& builder) const {
    return appendPlanUpdate(builder, RecursiveDoublingPlan{});
}

PGResult<RecursiveDoublingPlan> RecursiveDoublingAlgorithm::buildPlan(
    const ResolvedGroupView& view) const {
    if (view.self_active_index < 0) return RecursiveDoublingPlan{};
    const auto index = static_cast<size_t>(view.self_active_index);
    const auto count = view.participants.size();
    PG_VALIDATE_STATE(index < count && count <= kMaxNumRanks,
                      "RecursiveDoubling participants are outside the group");
    PG_VALIDATE_STATE(workspace_.buffer().addr() && view.buffer_size != 0 &&
                          view.buffer_size <= workspace_.buffer().size(),
                      "RecursiveDoubling workspace binding is invalid");

    RecursiveDoublingPlan plan{
        .status = DevicePlanStatus::Ready,
        .workspace = {static_cast<char*>(workspace_.buffer().addr()),
                      view.buffer_size, nullptr},
    };
    if (count == 1) return plan;
    for (size_t participant = 0; participant < count; ++participant) {
        plan.use_ring |= view.participants[participant].in_group_rank !=
                         static_cast<InGroupRank>(participant);
    }
    plan.use_ring |= (count & (count - 1)) != 0;
    if (plan.use_ring) {
        const auto& successor = view.participants[(index + 1) % count];
        PG_TRY(plan.workspace,
               simple_.bindWorkspace(workspace_, successor.global_rank,
                                     view.buffer_size));
        return plan;
    }
    for (size_t span = 1; span < count; span <<= 1) {
        const auto& peer = view.participants[index ^ span];
        PG_VALIDATE_STATE(findEndpoint(peer.algorithms),
                          "XOR peer lacks a recursive-doubling endpoint");
        PG_TRY(auto binding, simple_.bindWorkspace(workspace_, peer.global_rank,
                                                   view.buffer_size));
        if (binding.staging) plan.workspace.staging = binding.staging;
    }
    return plan;
}

PGResult<void> RecursiveDoublingAlgorithm::appendPlanUpdate(
    ControlUpdateBuilder& builder, const RecursiveDoublingPlan& plan) const {
    return builder.copyBytes(&state_.get()->plan, &plan, sizeof(plan));
}

PGResult<void> RecursiveDoublingAlgorithm::enqueueImpl(
    const AllGatherRequest& request, cudaStream_t stream) const {
    PG_TRY(
        launchRecursiveDoublingAllGatherKernel(request, state_.get(), stream));
    return {};
}

}  // namespace mooncake
