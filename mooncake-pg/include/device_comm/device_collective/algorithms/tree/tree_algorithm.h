#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TREE_ALGORITHM_H
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TREE_ALGORITHM_H

#include <memory>

#include "device_comm/device_collective/algorithms/algorithm_provider.h"
#include "device_comm/device_collective/algorithms/tree/tree_algorithm.cuh"
#include "device_comm/device_collective/resolved_group_view.h"
#include "error_types.h"
#include "gpu_runtime.h"

namespace mooncake {

class DeviceCollectiveWorkspace;
class SimpleProtocol;
class ControlUpdateBuilder;

// Implements Tree collectives using the Simple protocol.
class TreeAlgorithm final : public AlgorithmProvider {
   public:
    static constexpr std::string_view kAlgorithmKey = "tree";
    static constexpr uint32_t kEndpointVersion = 1;

    // Workspace and protocol must outlive this algorithm.
    static PGResult<std::unique_ptr<TreeAlgorithm>> create(
        int device_index, CollectiveRuntimeBindings collective,
        DeviceCollectiveWorkspace& workspace, const SimpleProtocol& simple);

    ~TreeAlgorithm() noexcept override = default;

    TreeAlgorithm(const TreeAlgorithm&) = delete;
    TreeAlgorithm& operator=(const TreeAlgorithm&) = delete;

    [[nodiscard]] AlgorithmEndpoint localEndpoint() const override;

    PGResult<void> updatePlan(const ResolvedGroupView& view,
                              ControlUpdateBuilder& builder) const override;
    PGResult<void> invalidatePlan(ControlUpdateBuilder& builder) const override;

   protected:
    PGResult<void> enqueueImpl(const AllReduceRequest& request,
                               cudaStream_t stream) const override;

   private:
    TreeAlgorithm(DeviceCollectiveWorkspace& workspace,
                  const SimpleProtocol& simple);

    PGResult<TreePlan> buildPlan(const ResolvedGroupView& view) const;
    PGResult<void> appendPlanUpdate(ControlUpdateBuilder& builder,
                                    const TreePlan& plan) const;

    DeviceCollectiveWorkspace& workspace_;
    const SimpleProtocol& simple_;
    GpuBuffer<TreeDeviceState> state_;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TREE_ALGORITHM_H
