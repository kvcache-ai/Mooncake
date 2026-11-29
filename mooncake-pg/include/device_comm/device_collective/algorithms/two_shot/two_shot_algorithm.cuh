#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TWO_SHOT_ALGORITHM_CUH
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TWO_SHOT_ALGORITHM_CUH

#include "device_comm/device_collective/protocols/simple/simple_types.cuh"
#include "error_types.h"

namespace mooncake {

inline constexpr uint64_t kMaxTwoShotChunkBytes = 256ull * 1024;

struct TwoShotPlan {
    DevicePlanStatus status = DevicePlanStatus::Unavailable;
    SimpleWorkspace workspace;
};

struct alignas(256) TwoShotDeviceState {
    TwoShotPlan plan;
    CollectiveRuntimeBindings collective;
    SimpleState* simple = nullptr;
};

PGResult<void> launchTwoShotAllReduceKernel(const AllReduceRequest& request,
                                            TwoShotDeviceState* state,
                                            cudaStream_t stream);

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TWO_SHOT_ALGORITHM_CUH
