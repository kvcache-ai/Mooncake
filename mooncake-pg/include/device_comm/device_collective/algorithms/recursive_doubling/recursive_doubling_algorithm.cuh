#ifndef MOONCAKE_PG_RECURSIVE_DOUBLING_ALGORITHM_CUH
#define MOONCAKE_PG_RECURSIVE_DOUBLING_ALGORITHM_CUH

#include "device_comm/device_collective/device_collective_types.cuh"
#include "device_comm/device_collective/protocols/simple/simple_types.cuh"
#include "error_types.h"

namespace mooncake {

struct RecursiveDoublingPlan {
    DevicePlanStatus status = DevicePlanStatus::Unavailable;
    SimpleWorkspace workspace;
    bool use_ring = false;
};

struct alignas(256) RecursiveDoublingDeviceState {
    RecursiveDoublingPlan plan;
    CollectiveRuntimeBindings collective;
    SimpleState* simple = nullptr;
};

PGResult<void> launchRecursiveDoublingAllGatherKernel(
    const AllGatherRequest& request, RecursiveDoublingDeviceState* state,
    cudaStream_t stream);

}  // namespace mooncake

#endif  // MOONCAKE_PG_RECURSIVE_DOUBLING_ALGORITHM_CUH
