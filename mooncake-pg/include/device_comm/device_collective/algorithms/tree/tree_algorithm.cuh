#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TREE_ALGORITHM_CUH
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TREE_ALGORITHM_CUH

#include "device_comm/device_collective/algorithms/tree/tree_geometry.h"
#include "device_comm/device_collective/protocols/simple/simple_types.cuh"
#include "error_types.h"

namespace mooncake {

static_assert(kTreePipelineDepth == kSimplePipelineDepth);
static_assert(kTreePayloadAlignment == kSimplePayloadAlignment);

struct TreePlan {
    DevicePlanStatus status = DevicePlanStatus::Unavailable;
    SimpleWorkspace workspace;
    uint32_t tree_count = 0;
    TreeTopologyIndices topologies[kTreeTopologyCapacity] = {};
};

struct alignas(256) TreeDeviceState {
    TreePlan plan;
    CollectiveRuntimeBindings collective;
    SimpleState* simple = nullptr;
};

PGResult<void> launchTreeAllReduceKernel(const AllReduceRequest& request,
                                         TreeDeviceState* state,
                                         cudaStream_t stream);

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_ALGORITHMS_TREE_ALGORITHM_CUH
