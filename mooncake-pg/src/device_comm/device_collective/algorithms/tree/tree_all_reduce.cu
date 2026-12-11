#include "device_comm/device_collective/algorithms/tree/tree_algorithm.cuh"

#include <new>
#include <type_traits>

#include <cooperative_groups.h>

#include "device_comm/device_collective/device_collective_kernel.cuh"
#include "device_comm/device_collective/protocols/simple/simple_primitives.cuh"
#include "device_comm/device_primitives/value_primitives.cuh"

namespace mooncake {
namespace {

inline constexpr int kTreeBlockThreads = 512;

template <typename T, ReduceOp Op>
[[nodiscard]] __device__ __forceinline__ CollectiveResult
runTreeChannel(const AllReduceRequest& request, TreeDeviceState* state,
               uint32_t channel, cooperative_groups::thread_block block) {
    const auto& plan = state->plan;
    const auto& view = *state->collective.group_view;
    if (request.count == 0) return {};
    const uint32_t channel_count = TreeChannelPartition::chooseChannelCount(
        request.count, sizeof(T), plan.workspace.bytes,
        kMaxDeviceCollectiveChannels);
    PG_ASSERT(channel_count != 0 && plan.tree_count == 1);
    if (channel >= channel_count) return {};
    const auto partition =
        TreeChannelPartition::make(request.count, channel, channel_count);
    const auto* input = static_cast<const T*>(request.send_buffer);
    auto* output = static_cast<T*>(request.recv_buffer);
    const auto buffers =
        TreeBufferLayout::make(plan.workspace.bytes, channel_count);
    const auto chunk_elements = buffers.chunk_bytes / sizeof(T);
    const auto& topology = plan.topologies[partition.tree_id];
    using Primitive = SimplePrimitives<T>;
    static_assert(std::is_trivially_destructible_v<Primitive>);
    // Exactly one object/cursor snapshot per (channel, neighbor), used in both
    // phases. Logical role indices preserve absent child slots.
    alignas(Primitive) unsigned char storage[kTreeReceiveRoleCount]
                                            [sizeof(Primitive)];
    Primitive* connections[kTreeReceiveRoleCount] = {};
    const int32_t peers[kTreeReceiveRoleCount] = {
        topology.children[0], topology.children[1], topology.parent};
    for (uint32_t role = 0; role < kTreeReceiveRoleCount; ++role) {
        if (peers[role] == kInvalidTreeActiveIndex) continue;
        const auto local_role = static_cast<TreeReceiveRole>(role);
        const auto remote_role =
            role == static_cast<uint32_t>(TreeReceiveRole::Parent)
                ? static_cast<TreeReceiveRole>(topology.parent_child_slot)
                : TreeReceiveRole::Parent;
        const auto local = buffers.connection(channel, local_role);
        const auto remote = buffers.connection(channel, remote_role);
        connections[role] = ::new (static_cast<void*>(storage[role])) Primitive(
            Primitive::bindConnection(*state->simple, plan.workspace, view,
                                      peers[role], peers[role], channel,
                                      {{buffers.chunk_bytes},
                                       local.offset,
                                       remote.offset,
                                       local.offset},
                                      state->collective.timeout_ticks));
    }
    for (auto* connection : connections)
        if (connection) connection->publishRecvBufferReady(block);
    for (auto* connection : connections) {
        if (!connection) continue;
        PG_COLL_TRY(connection->waitSendBufferReady(block));
    }

    auto* parent = connections[static_cast<uint32_t>(TreeReceiveRole::Parent)];
    int32_t last_child = -1;
    for (uint32_t child = 0; child < kTreeChildCount; ++child) {
        if (connections[child]) last_child = static_cast<int32_t>(child);
    }
    T avg_factor{};
    if constexpr (Op == ReduceOp::Avg && !std::is_integral_v<T>) {
        avg_factor = reciprocal<T>(view.participant_count);
    }
    const auto chunk_count = partition.chunkCount(chunk_elements);
    // Complete the upward stream before starting the downward stream. With
    // bounded two-slot connections this avoids a cross-phase wait cycle.
    for (uint64_t chunk_index = 0; chunk_index < chunk_count; ++chunk_index) {
        const auto chunk = partition.chunk(chunk_index, chunk_elements);
        const T* partial = input + chunk.offset;
        auto* destination = output + chunk.offset;
        bool has_accumulated = false;
        for (uint32_t child = 0; child < kTreeChildCount; ++child) {
            if (!connections[child]) continue;
            const CollectiveChunk<T> step_chunk{partial, destination,
                                                chunk.count};
            if constexpr (Op == ReduceOp::Avg && !std::is_integral_v<T>) {
                // Scale local input once on its first use; received child
                // partials are already scaled.
                if (!has_accumulated) {
                    PG_COLL_TRY(connections[child]->recvTransformCopy(
                        step_chunk, block, MulAdd<T>{avg_factor}));
                } else {
                    PG_COLL_TRY(connections[child]->recvTransformCopy(
                        step_chunk, block, Reduce<T, ReduceOp::Sum>{}));
                }
            } else if constexpr (Op == ReduceOp::Avg) {
                if (!parent && static_cast<int32_t>(child) == last_child) {
                    PG_COLL_TRY(connections[child]->recvTransformCopy(
                        step_chunk, block, SumDiv<T>{view.participant_count}));
                } else {
                    PG_COLL_TRY(connections[child]->recvTransformCopy(
                        step_chunk, block, Reduce<T, ReduceOp::Sum>{}));
                }
            } else {
                PG_COLL_TRY(connections[child]->recvTransformCopy(
                    step_chunk, block, Reduce<T, Op>{}));
            }
            partial = destination;
            has_accumulated = true;
        }
        if (parent) {
            if constexpr (Op == ReduceOp::Avg && !std::is_integral_v<T>) {
                if (!has_accumulated) {
                    PG_COLL_TRY(
                        parent->transformSend({partial, nullptr, chunk.count},
                                              block, Mul<T>{avg_factor}));
                } else {
                    PG_COLL_TRY(
                        parent->send({partial, nullptr, chunk.count}, block));
                }
            } else {
                PG_COLL_TRY(
                    parent->send({partial, nullptr, chunk.count}, block));
            }
        } else if (partial != destination) {
            copyValuesTo(partial, chunk.count, block, destination);
        }
    }
    for (uint64_t chunk_index = 0; chunk_index < chunk_count; ++chunk_index) {
        const auto chunk = partition.chunk(chunk_index, chunk_elements);
        auto* destination = output + chunk.offset;
        if (parent) {
            PG_COLL_TRY(
                parent->recvCopy({nullptr, destination, chunk.count}, block));
        }
        for (uint32_t child = 0; child < kTreeChildCount; ++child) {
            if (!connections[child]) continue;
            PG_COLL_TRY(connections[child]->send(
                {destination, nullptr, chunk.count}, block));
        }
    }
    for (auto* connection : connections) {
        if (!connection) continue;
        PG_COLL_TRY(connection->finish(block));
    }
    return {};
}

template <typename T, ReduceOp Op>
__global__ __launch_bounds__(kTreeBlockThreads, 1) void treeAllReduceKernel(
    AllReduceRequest request, TreeDeviceState* state) {
    PG_ASSERT(state && state->simple);
    runCollectiveInvocation<CollectiveExecution::MultiCTA>(
        request, &state->plan, state->collective,
        [&](cooperative_groups::thread_block block) {
            return runTreeChannel<T, Op>(request, state, blockIdx.x, block);
        });
}

template <typename T, ReduceOp Op>
PGResult<void> launchKernel(const AllReduceRequest& request,
                            TreeDeviceState* state, cudaStream_t stream) {
    treeAllReduceKernel<T, Op>
        <<<kMaxDeviceCollectiveChannels, kTreeBlockThreads, 0, stream>>>(
            request, state);
    PG_TRY_CUDA(cudaGetLastError());
    return {};
}

}  // namespace

PGResult<void> launchTreeAllReduceKernel(const AllReduceRequest& request,
                                         TreeDeviceState* state,
                                         cudaStream_t stream) {
    PG_DISPATCH_REDUCTION(launchKernel, request, state, stream);
}

}  // namespace mooncake
