#include "device_comm/device_collective/algorithms/recursive_doubling/recursive_doubling_algorithm.cuh"

#include "device_comm/device_collective/algorithms/ring/ring_all_gather.cuh"
#include "device_comm/device_collective/device_collective_kernel.cuh"
#include "device_comm/device_collective/protocols/simple/simple_primitives.cuh"
#include "device_comm/device_utils/device_utils.cuh"

namespace mooncake {
namespace {

constexpr uint32_t kBlockThreads = 256;
constexpr uint64_t kMaxChunkBytes = 512ull * 1024;

[[nodiscard]] __device__ __forceinline__ CollectiveResult
runRecursiveDoubling(const AllGatherRequest& request, uint64_t rank_bytes,
                     RecursiveDoublingDeviceState* state,
                     cooperative_groups::thread_block block) {
    if (rank_bytes == 0) return {};
    const auto& view = *state->collective.group_view;
    const auto count = view.participant_count;
    const auto self = static_cast<uint32_t>(view.self_active_index);
    PG_ASSERT(self < count);
    if (state->plan.use_ring) {
        return runRingChannel(request, rank_bytes, state->collective,
                              *state->simple, state->plan.workspace,
                              (self + count - 1) % count, (self + 1) % count, 0,
                              1, block);
    }
    PG_ASSERT((count & (count - 1)) == 0);
    const auto rank = view.participants[self].in_group_rank;
    const auto* input = static_cast<const uint8_t*>(request.send_buffer);
    auto* output = static_cast<uint8_t*>(request.recv_buffer);
    auto* local = output + static_cast<uint64_t>(rank) * rank_bytes;
    if (input != local) copyValuesTo(input, rank_bytes, block, local);
    block.sync();

    // Each round sends the contiguous range already collected and receives
    // an adjacent range of the same length from the XOR partner.
    for (uint32_t span = 1; span < count; span <<= 1) {
        const uint32_t peer = self ^ span;
        const uint32_t own_start = self & ~(span - 1);
        const uint32_t peer_start = peer & ~(span - 1);
        const uint64_t bytes = uint64_t{span} * rank_bytes;
        const auto* send = output + uint64_t{own_start} * rank_bytes;
        auto* receive = output + uint64_t{peer_start} * rank_bytes;
        auto primitives = SimplePrimitives<uint8_t>::bind(
            *state->simple, state->plan.workspace, view, peer, peer, 0, 1,
            kMaxChunkBytes, state->collective.timeout_ticks);
        PG_COLL_TRY(primitives.begin(block));
        for (uint64_t offset = 0; offset < bytes;) {
            const CollectiveChunk<uint8_t> chunk{
                .source = send + offset,
                .destination = receive + offset,
                .count = minimum(primitives.chunkElements(), bytes - offset),
            };
            PG_COLL_TRY(primitives.send(chunk, block));
            PG_COLL_TRY(primitives.recvCopy(chunk, block));
            offset += chunk.count;
        }
        PG_COLL_TRY(primitives.finish(block));
        block.sync();
    }
    return {};
}

__global__
__launch_bounds__(kBlockThreads) void recursiveDoublingAllGatherKernel(
    AllGatherRequest request, uint64_t rank_bytes,
    RecursiveDoublingDeviceState* state) {
    runCollectiveInvocation<CollectiveExecution::SingleCTA>(
        request, &state->plan, state->collective,
        [&](cooperative_groups::thread_block block) {
            return runRecursiveDoubling(request, rank_bytes, state, block);
        });
}

}  // namespace

PGResult<void> launchRecursiveDoublingAllGatherKernel(
    const AllGatherRequest& request, RecursiveDoublingDeviceState* state,
    cudaStream_t stream) {
    const uint64_t rank_bytes = request.count * elementSize(request.datatype);
    recursiveDoublingAllGatherKernel<<<1, kBlockThreads, 0, stream>>>(
        request, rank_bytes, state);
    PG_TRY_CUDA(cudaGetLastError());
    return {};
}

}  // namespace mooncake
