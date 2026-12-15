#include "device_comm/device_collective/algorithms/ring/ring_all_gather.cuh"

#include <cstdint>

#include "device_comm/device_collective/device_collective_kernel.cuh"
#include "device_comm/device_collective/protocols/simple/simple_primitives.cuh"
#include "device_comm/device_utils/device_utils.cuh"

namespace mooncake {
namespace {

__global__ __launch_bounds__(kRingBlockThreads, 1) void ringAllGatherKernel(
    AllGatherRequest request, uint64_t rank_bytes, RingDeviceState* state) {
    PG_ASSERT(state);
    runCollectiveInvocation<CollectiveExecution::MultiCTA>(
        request, &state->plan, state->collective,
        [&](cooperative_groups::thread_block block) {
            return runRingChannel(request, rank_bytes, state->collective,
                                  *state->simple, state->plan.workspace,
                                  state->plan.predecessor_index,
                                  state->plan.successor_index, blockIdx.x,
                                  RingChannelPartition::chooseChannelCount(
                                      rank_bytes, state->plan.workspace.bytes),
                                  block);
        });
}

}  // namespace

PGResult<void> launchRingAllGatherKernel(const AllGatherRequest& request,
                                         RingDeviceState* state,
                                         cudaStream_t stream) {
    const uint64_t rank_bytes = request.count * elementSize(request.datatype);
    const dim3 grid(kMaxDeviceCollectiveChannels);
    ringAllGatherKernel<<<grid, kRingBlockThreads, 0, stream>>>(
        request, rank_bytes, state);
    PG_TRY_CUDA(cudaGetLastError());
    return {};
}

}  // namespace mooncake
