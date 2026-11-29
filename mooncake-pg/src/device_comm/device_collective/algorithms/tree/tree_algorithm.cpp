#include "device_comm/device_collective/algorithms/tree/tree_algorithm.h"

#include <string>

#include "device_comm/device_collective/algorithms/tree/tree_topology.h"
#include "device_comm/device_collective/device_collective_workspace.h"
#include "device_comm/device_collective/device_control_update.h"
#include "device_comm/device_collective/protocols/simple/simple_protocol.h"

namespace mooncake {

TreeAlgorithm::TreeAlgorithm(DeviceCollectiveWorkspace& workspace,
                             const SimpleProtocol& simple)
    : AlgorithmProvider(DeviceCollectiveAlgorithm::Tree, kAlgorithmKey,
                        kEndpointVersion, simple, {OpType::AllReduce}),
      workspace_(workspace),
      simple_(simple) {}

PGResult<std::unique_ptr<TreeAlgorithm>> TreeAlgorithm::create(
    int device_index, CollectiveRuntimeBindings collective,
    DeviceCollectiveWorkspace& workspace, const SimpleProtocol& simple) {
    PG_VALIDATE_ARG(simple.state() && collective.transfer_handle &&
                        collective.group_view && collective.invocation_state &&
                        collective.control_mailbox &&
                        collective.view_epoch_signals,
                    "Tree device bindings are incomplete");
    auto algorithm =
        std::unique_ptr<TreeAlgorithm>(new TreeAlgorithm(workspace, simple));
    const TreeDeviceState initial_state{
        .plan = {},
        .collective = collective,
        .simple = simple.state(),
    };
    PG_TRY(algorithm->state_,
           GpuBuffer<TreeDeviceState>::fromHost(device_index, initial_state));
    return algorithm;
}

AlgorithmEndpoint TreeAlgorithm::localEndpoint() const {
    return {
        .key = std::string(key()),
        .version = endpointVersion(),
        .metadata = {},
    };
}

PGResult<void> TreeAlgorithm::updatePlan(const ResolvedGroupView& view,
                                         ControlUpdateBuilder& builder) const {
    PG_TRY(auto plan, buildPlan(view));
    return appendPlanUpdate(builder, plan);
}

PGResult<void> TreeAlgorithm::invalidatePlan(
    ControlUpdateBuilder& builder) const {
    return appendPlanUpdate(builder, TreePlan{});
}

PGResult<TreePlan> TreeAlgorithm::buildPlan(
    const ResolvedGroupView& view) const {
    if (view.self_active_index < 0) return TreePlan{};
    PG_VALIDATE_STATE(static_cast<size_t>(view.self_active_index) <
                              view.participants.size() &&
                          view.participants.size() <= kMaxNumRanks,
                      "Tree participants are outside the group");
    for (size_t index = 0; index < view.participants.size(); ++index) {
        if (index == static_cast<size_t>(view.self_active_index)) continue;
        PG_VALIDATE_STATE(findEndpoint(view.participants[index].algorithms),
                          "Active peer has no compatible Tree endpoint");
    }
    PG_VALIDATE_STATE(workspace_.buffer().addr() && view.buffer_size != 0 &&
                          view.buffer_size <= workspace_.buffer().size(),
                      "Tree workspace binding is invalid");
    PG_VALIDATE_STATE(
        TreeBufferLayout::make(view.buffer_size, 1).chunk_bytes != 0,
        "Tree workspace cannot hold its receive slots");
    PG_TRY(auto indices,
           buildTreeTopology(view.participants.size(), view.self_active_index));
    TreePlan plan{
        .status = DevicePlanStatus::Ready,
        .workspace = {static_cast<char*>(workspace_.buffer().addr()),
                      view.buffer_size, nullptr},
        .tree_count = 1,
    };
    plan.topologies[0] = indices;
    if (indices.parent != kInvalidTreeActiveIndex) {
        PG_TRY(auto parent,
               buildTreeTopology(view.participants.size(), indices.parent));
        PG_VALIDATE_STATE(indices.parent_child_slot < kTreeChildCount &&
                              parent.children[indices.parent_child_slot] ==
                                  view.self_active_index,
                          "Tree parent receive slot is inconsistent");
    }
    for (uint32_t slot = 0; slot < kTreeChildCount; ++slot) {
        if (indices.children[slot] == kInvalidTreeActiveIndex) continue;
        PG_TRY(auto child, buildTreeTopology(view.participants.size(),
                                             indices.children[slot]));
        PG_VALIDATE_STATE(child.parent == view.self_active_index &&
                              child.parent_child_slot == slot,
                          "Tree child receive slot is inconsistent");
    }
    for (const auto active_index :
         {indices.parent, indices.children[0], indices.children[1]}) {
        if (active_index == kInvalidTreeActiveIndex) continue;
        const auto& peer = view.participants[active_index];
        PG_TRY(auto connection_workspace,
               simple_.bindWorkspace(workspace_, peer.global_rank,
                                     view.buffer_size));
        if (connection_workspace.staging)
            plan.workspace.staging = connection_workspace.staging;
    }
    return plan;
}

PGResult<void> TreeAlgorithm::appendPlanUpdate(ControlUpdateBuilder& builder,
                                               const TreePlan& plan) const {
    return builder.copyBytes(&state_.get()->plan, &plan, sizeof(plan));
}

PGResult<void> TreeAlgorithm::enqueueImpl(const AllReduceRequest& request,
                                          cudaStream_t stream) const {
    PG_TRY(launchTreeAllReduceKernel(request, state_.get(), stream));
    return {};
}

}  // namespace mooncake
