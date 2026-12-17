#include "device_comm/device_collective/algorithms/two_shot/two_shot_algorithm.h"

#include <string>

#include "device_comm/device_collective/device_control_update.h"
#include "device_comm/device_collective/device_collective_workspace.h"
#include "device_comm/device_collective/protocols/simple/simple_protocol.h"
#include "device_comm/device_transfer/transfer_service.h"

namespace mooncake {

TwoShotAlgorithm::TwoShotAlgorithm(DeviceTransferService& transfer_service,
                                   DeviceCollectiveWorkspace& workspace,
                                   const SimpleProtocol& simple)
    : AlgorithmProvider(DeviceCollectiveAlgorithm::TwoShot, kAlgorithmKey,
                        kEndpointVersion, simple, {OpType::AllReduce}),
      workspace_(workspace),
      transfer_service_(transfer_service) {}

PGResult<std::unique_ptr<TwoShotAlgorithm>> TwoShotAlgorithm::create(
    DeviceTransferService& transfer_service,
    CollectiveRuntimeBindings collective, DeviceCollectiveWorkspace& workspace,
    const SimpleProtocol& simple) {
    PG_VALIDATE_ARG(simple.state() && collective.transfer_handle &&
                        collective.group_view && collective.invocation_state &&
                        collective.control_mailbox &&
                        collective.view_epoch_signals,
                    "TwoShot device bindings are incomplete");
    const int device_index = transfer_service.deviceIndex();
    auto algorithm = std::unique_ptr<TwoShotAlgorithm>(
        new TwoShotAlgorithm(transfer_service, workspace, simple));
    const TwoShotDeviceState initial_state{
        .plan = {},
        .collective = collective,
        .simple = simple.state(),
    };
    PG_TRY(algorithm->state_, GpuBuffer<TwoShotDeviceState>::fromHost(
                                  device_index, initial_state));
    return algorithm;
}

AlgorithmEndpoint TwoShotAlgorithm::localEndpoint() const {
    return {
        .key = std::string(key()),
        .version = endpointVersion(),
        .metadata = {},
    };
}

PGResult<void> TwoShotAlgorithm::updatePlan(
    const ResolvedGroupView& view, ControlUpdateBuilder& builder) const {
    PG_TRY(auto plan, buildPlan(view));
    return appendPlanUpdate(builder, plan);
}

PGResult<void> TwoShotAlgorithm::invalidatePlan(
    ControlUpdateBuilder& builder) const {
    return appendPlanUpdate(builder, TwoShotPlan{});
}

PGResult<TwoShotPlan> TwoShotAlgorithm::buildPlan(
    const ResolvedGroupView& view) const {
    if (view.self_active_index < 0) return TwoShotPlan{};
    const auto index = static_cast<size_t>(view.self_active_index);
    const auto count = view.participants.size();
    PG_VALIDATE_STATE(index < count,
                      "TwoShot participants are outside the group");
    PG_VALIDATE_STATE(workspace_.buffer().addr() && view.buffer_size != 0 &&
                          view.buffer_size <= workspace_.buffer().size(),
                      "TwoShot workspace binding is invalid");

    TwoShotPlan plan{
        .status = DevicePlanStatus::Ready,
        .workspace = {static_cast<char*>(workspace_.buffer().addr()),
                      view.buffer_size, nullptr},
    };
    PG_VALIDATE_STATE(count <= kMaxNumRanks &&
                          view.buffer_size / count >=
                              kSimplePipelineDepth * kSimplePayloadAlignment,
                      "TwoShot workspace cannot hold one slot per sender");
    for (size_t peer = 0; peer < count; ++peer) {
        if (peer == index) continue;
        const auto& participant = view.participants[peer];
        PG_VALIDATE_STATE(findEndpoint(participant.algorithms),
                          "Active peer has no compatible TwoShot endpoint");
        PG_TRY(auto route,
               transfer_service_.routeInfo(participant.global_rank));
        PG_VALIDATE_STATE(route.reachable && route.directly_addressable &&
                              route.native_atomics,
                          "TwoShot requires a direct route with native atomics "
                          "to every peer");
    }
    return plan;
}

PGResult<void> TwoShotAlgorithm::appendPlanUpdate(
    ControlUpdateBuilder& builder, const TwoShotPlan& plan) const {
    return builder.copyBytes(&state_.get()->plan, &plan, sizeof(plan));
}

PGResult<void> TwoShotAlgorithm::enqueueImpl(const AllReduceRequest& request,
                                             cudaStream_t stream) const {
    PG_TRY(launchTwoShotAllReduceKernel(request, state_.get(), stream));
    return {};
}

}  // namespace mooncake
