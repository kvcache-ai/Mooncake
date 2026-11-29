#include "device_comm/device_collective/algorithms/tree/tree_algorithm.cuh"

#include <new>
#include <type_traits>

#include <cooperative_groups.h>

#include "device_comm/device_collective/device_collective_kernel.cuh"
#include "device_comm/device_collective/protocols/simple/simple_primitives.cuh"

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
    const auto chunk_count = partition.chunkCount(chunk_elements);
    // Complete the upward stream before starting the downward stream. With
    // bounded two-slot connections this avoids a cross-phase wait cycle.
    for (uint64_t chunk_index = 0; chunk_index < chunk_count; ++chunk_index) {
        const auto chunk = partition.chunk(chunk_index, chunk_elements);
        const T* partial = input + chunk.offset;
        auto* destination = output + chunk.offset;
        for (uint32_t child = 0; child < kTreeChildCount; ++child) {
            if (!connections[child]) continue;
            PG_COLL_TRY(connections[child]->template recvReduceCopy<Op>(
                {partial, destination, chunk.count}, block));
            partial = destination;
        }
        if (parent) {
            PG_COLL_TRY(parent->send({partial, nullptr, chunk.count}, block));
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

template <typename T>
PGResult<void> launchForType(const AllReduceRequest& request,
                             TreeDeviceState* state, cudaStream_t stream) {
    switch (request.op) {
        case ReduceOp::Sum:
            return launchKernel<T, ReduceOp::Sum>(request, state, stream);
        case ReduceOp::Product:
            return launchKernel<T, ReduceOp::Product>(request, state, stream);
        case ReduceOp::Min:
            return launchKernel<T, ReduceOp::Min>(request, state, stream);
        case ReduceOp::Max:
            return launchKernel<T, ReduceOp::Max>(request, state, stream);
        default:
            return makePGError(
                PGErrorCode::NotSupported,
                "Tree AllReduce reduction operation is not supported");
    }
}

}  // namespace

PGResult<void> launchTreeAllReduceKernel(const AllReduceRequest& request,
                                         TreeDeviceState* state,
                                         cudaStream_t stream) {
    if (!isDeviceReductionCombinationSupported(request.datatype, request.op))
        return makePGError(PGErrorCode::NotSupported,
                           "Tree AllReduce datatype/reduction combination "
                           "is not supported");
    switch (request.datatype) {
        case DataType::Float16:
            return launchForType<__half>(request, state, stream);
        case DataType::Uint8:
            return launchForType<uint8_t>(request, state, stream);
        case DataType::Int8:
            return launchForType<int8_t>(request, state, stream);
        case DataType::Int16:
            return launchForType<int16_t>(request, state, stream);
        case DataType::Int32:
            return launchForType<int32_t>(request, state, stream);
        case DataType::Int64:
            return launchForType<int64_t>(request, state, stream);
        case DataType::Bfloat16:
            return launchForType<__nv_bfloat16>(request, state, stream);
        case DataType::Float32:
            return launchForType<float>(request, state, stream);
        case DataType::Float64:
            return launchForType<double>(request, state, stream);
        case DataType::Bool:
            return launchForType<bool>(request, state, stream);
        default:
            return makePGError(PGErrorCode::NotSupported,
                               "Tree AllReduce datatype is not supported");
    }
}

}  // namespace mooncake
