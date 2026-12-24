#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_RECURSIVE_DOUBLING_ALGORITHM_H
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_RECURSIVE_DOUBLING_ALGORITHM_H

#include <cstddef>
#include <cstdint>
#include <memory>

#include "device_comm/device_collective/algorithms/algorithm_provider.h"
#include "device_comm/device_collective/algorithms/recursive_doubling/recursive_doubling_algorithm.cuh"
#include "device_comm/device_collective/resolved_group_view.h"
#include "error_types.h"
#include "gpu_runtime.h"

namespace mooncake {

class DeviceCollectiveWorkspace;
class ControlUpdateBuilder;
class SimpleProtocol;

// Implements recursive-doubling AllGather using the Simple protocol.
class RecursiveDoublingAlgorithm final : public AlgorithmProvider {
   public:
    static constexpr std::string_view kAlgorithmKey = "recursive_doubling";
    // Channel partitioning changes the peer signal and staging layout.
    static constexpr uint32_t kEndpointVersion = 2;

    static PGResult<std::unique_ptr<RecursiveDoublingAlgorithm>> create(
        int device_index, CollectiveRuntimeBindings collective,
        DeviceCollectiveWorkspace& workspace, const SimpleProtocol& simple);

    ~RecursiveDoublingAlgorithm() noexcept override = default;

    RecursiveDoublingAlgorithm(const RecursiveDoublingAlgorithm&) = delete;
    RecursiveDoublingAlgorithm& operator=(const RecursiveDoublingAlgorithm&) =
        delete;

    [[nodiscard]] AlgorithmEndpoint localEndpoint() const override;

    PGResult<void> updatePlan(const ResolvedGroupView& view,
                              ControlUpdateBuilder& builder) const override;
    PGResult<void> invalidatePlan(ControlUpdateBuilder& builder) const override;

   protected:
    PGResult<void> enqueueImpl(const AllGatherRequest& request,
                               cudaStream_t stream) const override;

   private:
    RecursiveDoublingAlgorithm(DeviceCollectiveWorkspace& workspace,
                               const SimpleProtocol& simple);

    PGResult<RecursiveDoublingPlan> buildPlan(
        const ResolvedGroupView& view) const;
    PGResult<void> appendPlanUpdate(ControlUpdateBuilder& builder,
                                    const RecursiveDoublingPlan& plan) const;

    DeviceCollectiveWorkspace& workspace_;
    const SimpleProtocol& simple_;
    GpuBuffer<RecursiveDoublingDeviceState> state_;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_RECURSIVE_DOUBLING_ALGORITHM_H
