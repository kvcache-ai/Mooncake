#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TWO_SHOT_ALGORITHM_H
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TWO_SHOT_ALGORITHM_H

#include <cstddef>
#include <cstdint>
#include <memory>

#include "device_comm/device_collective/algorithms/algorithm_provider.h"
#include "device_comm/device_collective/algorithms/two_shot/two_shot_algorithm.cuh"
#include "device_comm/device_collective/resolved_group_view.h"
#include "error_types.h"
#include "gpu_runtime.h"

namespace mooncake {

class DeviceCollectiveWorkspace;
class ControlUpdateBuilder;
class SimpleProtocol;
class DeviceTransferService;

// Implements TwoShot collectives using the Simple protocol.
class TwoShotAlgorithm final : public AlgorithmProvider {
   public:
    static constexpr std::string_view kAlgorithmKey = "two_shot";
    static constexpr uint32_t kEndpointVersion = 1;

    // Workspace and protocol must outlive this algorithm.
    static PGResult<std::unique_ptr<TwoShotAlgorithm>> create(
        DeviceTransferService& transfer_service,
        CollectiveRuntimeBindings collective,
        DeviceCollectiveWorkspace& workspace, const SimpleProtocol& simple);

    ~TwoShotAlgorithm() noexcept override = default;

    TwoShotAlgorithm(const TwoShotAlgorithm&) = delete;
    TwoShotAlgorithm& operator=(const TwoShotAlgorithm&) = delete;

    [[nodiscard]] AlgorithmEndpoint localEndpoint() const override;

    PGResult<void> updatePlan(const ResolvedGroupView& view,
                              ControlUpdateBuilder& builder) const override;
    PGResult<void> invalidatePlan(ControlUpdateBuilder& builder) const override;

   protected:
    PGResult<void> enqueueImpl(const AllReduceRequest& request,
                               cudaStream_t stream) const override;

   private:
    TwoShotAlgorithm(DeviceTransferService& transfer_service,
                     DeviceCollectiveWorkspace& workspace,
                     const SimpleProtocol& simple);

    PGResult<TwoShotPlan> buildPlan(const ResolvedGroupView& view) const;
    PGResult<void> appendPlanUpdate(ControlUpdateBuilder& builder,
                                    const TwoShotPlan& plan) const;

    DeviceCollectiveWorkspace& workspace_;
    DeviceTransferService& transfer_service_;
    GpuBuffer<TwoShotDeviceState> state_;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TWO_SHOT_ALGORITHM_H
