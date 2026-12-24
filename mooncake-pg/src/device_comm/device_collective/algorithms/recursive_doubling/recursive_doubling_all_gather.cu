#include "device_comm/device_collective/algorithms/recursive_doubling/recursive_doubling_algorithm.cuh"

#include "device_comm/device_collective/algorithms/recursive_doubling/recursive_doubling_schedule.h"
#include "device_comm/device_collective/algorithms/ring/ring_kernel.cuh"
#include "device_comm/device_collective/device_collective_kernel.cuh"
#include "device_comm/device_collective/protocols/simple/simple_primitives.cuh"
#include "device_comm/device_utils/device_utils.cuh"

namespace mooncake {
namespace {

constexpr uint32_t kBlockThreads = 256;
constexpr uint64_t kMaxChunkBytes = 512ull * 1024;

[[nodiscard]] __device__ __forceinline__ CollectiveResult
runRecursiveDoubling(const AllGatherRequest& request, uint64_t rank_bytes,
                     RecursiveDoublingDeviceState* state, uint32_t channel,
                     cooperative_groups::thread_block block) {
    if (rank_bytes == 0) return {};
    const auto& view = *state->collective.group_view;
    const auto count = view.participant_count;
    const auto self = static_cast<uint32_t>(view.self_active_index);
    PG_ASSERT(self < count);
    const auto channels = RingChannelPartition::chooseChannelCount(
        rank_bytes, state->plan.workspace.bytes);
    if (channel >= channels) return {};
    const auto partition =
        RingChannelPartition::make(rank_bytes, channel, channels);
    const auto* input =
        static_cast<const uint8_t*>(request.send_buffer) + partition.offset;
    auto* output = static_cast<uint8_t*>(request.recv_buffer);
    const auto slot = [&](uint32_t index) {
        const auto rank = view.participants[index].in_group_rank;
        PG_ASSERT(rank >= 0);
        return output + static_cast<uint64_t>(rank) * rank_bytes +
               partition.offset;
    };
    auto* local = slot(self);
    if (input != local) copyValuesTo(input, partition.count, block, local);
    block.sync();

    for (uint32_t span = 1; span < count; span <<= 1) {
        const auto round = recursiveDoublingRound(self, count, span);
        auto primitives = SimplePrimitives<uint8_t>::bind(
            *state->simple, state->plan.workspace, view, round.receive_peer,
            round.send_peer, channel, channels, kMaxChunkBytes,
            state->collective.timeout_ticks);
        PG_COLL_TRY(primitives.begin(block));
        for (uint32_t index = 0; index < round.blocks; ++index) {
            const auto* send = slot((self + index) % count);
            auto* receive = slot((round.receive_peer + index) % count);
            for (uint64_t offset = 0; offset < partition.count;) {
                const CollectiveChunk<uint8_t> chunk{
                    .source = send + offset,
                    .destination = receive + offset,
                    .count = minimum(primitives.chunkElements(),
                                     partition.count - offset),
                };
                PG_COLL_TRY(primitives.send(chunk, block));
                PG_COLL_TRY(primitives.recvCopy(chunk, block));
                offset += chunk.count;
            }
        }
        PG_COLL_TRY(primitives.finish(block));
        block.sync();
    }
    return {};
}

template <CollectiveExecution execution>
__global__
__launch_bounds__(kBlockThreads, 1) void recursiveDoublingAllGatherKernel(
    AllGatherRequest request, uint64_t rank_bytes,
    RecursiveDoublingDeviceState* state) {
    runCollectiveInvocation<execution>(
        request, &state->plan, state->collective,
        [&](cooperative_groups::thread_block block) {
            return runRecursiveDoubling(request, rank_bytes, state, blockIdx.x,
                                        block);
        });
}

}  // namespace

PGResult<void> launchRecursiveDoublingAllGatherKernel(
    const AllGatherRequest& request, RecursiveDoublingDeviceState* state,
    cudaStream_t stream) {
    const uint64_t rank_bytes = request.count * elementSize(request.datatype);
    // Below this size the shared partition policy cannot select two channels.
    // The graph launch shape depends only on the captured request size.
    if (rank_bytes / 2 < kMinRingBytesPerChannelStep) {
        recursiveDoublingAllGatherKernel<CollectiveExecution::SingleCTA>
            <<<1, kBlockThreads, 0, stream>>>(request, rank_bytes, state);
    } else {
        recursiveDoublingAllGatherKernel<CollectiveExecution::MultiCTA>
            <<<kMaxDeviceCollectiveChannels, kBlockThreads, 0, stream>>>(
                request, rank_bytes, state);
    }
    PG_TRY_CUDA(cudaGetLastError());
    return {};
}

}  // namespace mooncake
