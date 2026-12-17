#include "device_comm/device_collective/algorithms/two_shot/two_shot_algorithm.cuh"

#include <cstdint>

#include <cooperative_groups.h>

#include "device_comm/device_collective/device_collective_kernel.cuh"
#include "device_comm/device_collective/device_collective_types.cuh"
#include "device_comm/device_collective/protocols/simple/simple_peer_group.cuh"
#include "device_comm/device_utils/device_utils.cuh"
#include "pg_assert.h"

namespace mooncake {
namespace {

// Keep each participant's shard large enough to amortize peer signaling
// while allowing small collectives to use more of the fixed channel grid.
inline constexpr uint64_t kMinTwoShotBytesPerChannelStep = 8ull << 10;
inline constexpr int kMaxTwoShotBlockThreads = 256;

struct TwoShotChannelPartition {
    uint64_t offset;
    uint64_t count;

    template <typename T>
    [[nodiscard]] __device__ __forceinline__ static uint32_t chooseChannelCount(
        uint64_t element_count, const TwoShotPlan& plan,
        uint32_t participant_count) {
        PG_ASSERT(participant_count != 0);
        const uint64_t payload_size = element_count * sizeof(T);

        // Launch is plan-independent. Each CTA derives the same active channel
        // prefix after the startup leader has applied the latest Plan.
        uint32_t channel_count = gridDim.x;
        while (channel_count > 1) {
            const bool shard_is_too_small =
                payload_size / participant_count / channel_count <
                kMinTwoShotBytesPerChannelStep;
            const auto buffers = SimpleBufferLayout::make(
                plan.workspace.bytes / channel_count / participant_count,
                kMaxTwoShotChunkBytes);
            if (!shard_is_too_small && buffers.chunk_bytes != 0) break;
            channel_count /= 2;
        }
        return channel_count;
    }

    [[nodiscard]] __device__ __forceinline__ static TwoShotChannelPartition
    make(uint64_t count, uint32_t channel, uint32_t channel_count) {
        const uint64_t per_channel = count / channel_count;
        const uint64_t extra = count % channel_count;
        return {static_cast<uint64_t>(channel) * per_channel +
                    minimum(channel, extra),
                per_channel + (channel < extra ? 1 : 0)};
    }
};

// Map each channel to owner shards, then split each shard into chunks that fit
// one pipeline slot.
template <typename T>
struct AllReduceLayout {
    const T* input = nullptr;
    T* output = nullptr;
    uint64_t channel_elements = 0;
    uint64_t shard_element_capacity = 0;
    uint64_t chunk_element_capacity = 0;

    [[nodiscard]] __device__ __forceinline__ CollectiveChunk<T> chunk(
        uint32_t shard_index, uint64_t chunk_index) const {
        // With S = shard_element_capacity, shard i covers the channel-relative
        // interval [i * S, min((i + 1) * S, channel_elements)).
        const uint64_t shard_begin =
            static_cast<uint64_t>(shard_index) * shard_element_capacity;
        const uint64_t shard_elements =
            shard_begin < channel_elements
                ? minimum(shard_element_capacity,
                          channel_elements - shard_begin)
                : 0;

        // With K = chunk_element_capacity, chunk j covers the shard-relative
        // interval [j * K, min((j + 1) * K, shard_elements)).
        const uint64_t chunk_begin = chunk_index * chunk_element_capacity;
        const uint64_t count =
            chunk_begin < shard_elements
                ? minimum(chunk_element_capacity, shard_elements - chunk_begin)
                : 0;

        // Short shards still execute the common message schedule. Keep the
        // base pointers for an empty chunk instead of forming addresses beyond
        // the channel's input/output ranges.
        if (count == 0) {
            return CollectiveChunk<T>{
                .source = input,
                .destination = output,
                .count = 0,
            };
        }

        const uint64_t offset = shard_begin + chunk_begin;
        return CollectiveChunk<T>{
            .source = input + offset,
            .destination = output + offset,
            .count = count,
        };
    }

    [[nodiscard]] __device__ __forceinline__ uint64_t chunkCount() const {
        // Count chunks from the common shard capacity, rather than one shard's
        // clipped length, so every rank executes the same number of actions.
        return ceilDiv(shard_element_capacity, chunk_element_capacity);
    }
};

// Keep each pack's partial sum in registers across all input peers, then
// write that same value to local output and every outgoing AllGather slot.
template <typename T, ReduceOp Op>
__device__ __forceinline__ void reduceAndBroadcast(
    const CollectiveChunk<T>& owned, const SimplePeerGroup& group,
    uint32_t self, uint32_t participants,
    cooperative_groups::thread_block block) {
    const uint64_t packs =
        packCountIfAligned(owned.count, owned.source, owned.destination);
    for (uint64_t index = block.thread_rank(); index < packs;
         index += block.size()) {
        auto value = ValuePack<T>::fromValues(owned.source)[index];
        for (uint32_t peer = 0; peer < participants; ++peer) {
            if (peer == self) continue;
            value = DeviceValuePackReductionTraits<T, Op>::apply(
                value,
                ValuePack<T>::fromValues(group.recvBuffer<T>(peer))[index]);
        }
        ValuePack<T>::fromValues(owned.destination)[index] = value;
        for (uint32_t peer = 0; peer < participants; ++peer) {
            if (peer != self)
                ValuePack<T>::fromValues(group.sendBuffer<T>(peer))[index] =
                    value;
        }
    }
    for (uint64_t index =
             packs * ValuePack<T>::kValueCount + block.thread_rank();
         index < owned.count; index += block.size()) {
        T value = owned.source[index];
        for (uint32_t peer = 0; peer < participants; ++peer) {
            if (peer != self)
                value = DeviceReductionTraits<T, Op>::apply(
                    value, group.recvBuffer<T>(peer)[index]);
        }
        owned.destination[index] = value;
        for (uint32_t peer = 0; peer < participants; ++peer) {
            if (peer != self) group.sendBuffer<T>(peer)[index] = value;
        }
    }
}

template <typename T, ReduceOp Op>
[[nodiscard]] __device__ __forceinline__ CollectiveResult
runTwoShotChannel(const AllReduceRequest& request, TwoShotDeviceState* state,
                  uint32_t channel, SimplePeerGroupStorage& storage,
                  cooperative_groups::thread_block block) {
    // Recovery may update this host-constructed Plan between Graph replays.
    const auto& plan = state->plan;
    const auto& view = *state->collective.group_view;
    if (request.count == 0) {
        return {};
    }

    const uint32_t channel_count =
        TwoShotChannelPartition::chooseChannelCount<T>(request.count, plan,
                                                       view.participant_count);
    if (channel >= channel_count) {
        // The fixed launch capacity keeps host submission independent of the
        // Plan image. Inactive CTAs still participate in invocation completion.
        return {};
    }
    const auto partition =
        TwoShotChannelPartition::make(request.count, channel, channel_count);

    const auto* input =
        static_cast<const T*>(request.send_buffer) + partition.offset;
    auto* output = static_cast<T*>(request.recv_buffer) + partition.offset;

    const auto buffers = SimpleBufferLayout::make(
        plan.workspace.bytes / channel_count / view.participant_count,
        kMaxTwoShotChunkBytes);
    const AllReduceLayout<T> layout{
        .input = input,
        .output = output,
        .channel_elements = partition.count,
        .shard_element_capacity =
            ceilDiv(partition.count, view.participant_count),
        .chunk_element_capacity = buffers.chunk_bytes / sizeof(T),
    };
    const auto self = static_cast<uint32_t>(view.self_active_index);
    SimplePeerGroup group(storage, self, view.participant_count,
                          buffers.chunk_bytes, state->collective.timeout_ticks);
    group.bind(*state->simple, plan.workspace, view, channel, channel_count,
               block);
    PG_COLL_TRY(group.begin(block));

    const uint64_t chunk_count = layout.chunkCount();
    for (uint64_t chunk_index = 0; chunk_index < chunk_count; ++chunk_index) {
        PG_COLL_TRY(group.wait(SimplePeerGroup::SendAvailable, block));
        // No per-peer CTA handshake. Finish all input reads before any
        // in-place output write, including short/empty owner shards.
        for (uint32_t distance = 1; distance < view.participant_count;
             ++distance) {
            const uint32_t peer = (self + distance) % view.participant_count;
            const auto chunk = layout.chunk(peer, chunk_index);
            copyValuesTo(chunk.source, chunk.count, block,
                         group.sendBuffer<T>(peer));
        }
        group.advance<true, false>(block);

        // The second slot can receive AllGather while the first still holds
        // ReduceScatter inputs. Consume all input peers before acknowledging.
        PG_COLL_TRY(group.wait(
            SimplePeerGroup::ReceiveReady | SimplePeerGroup::SendAvailable,
            block));
        reduceAndBroadcast<T, Op>(layout.chunk(self, chunk_index), group, self,
                                  view.participant_count, block);
        group.advance<true, true>(block);

        PG_COLL_TRY(group.wait(SimplePeerGroup::ReceiveReady, block));
        for (uint32_t peer = 0; peer < view.participant_count; ++peer) {
            if (peer == self) continue;
            const auto chunk = layout.chunk(peer, chunk_index);
            copyValuesTo(group.recvBuffer<T>(peer), chunk.count, block,
                         chunk.destination);
        }
        group.advance<false, true>(block);
    }
    return group.finish(block);
}

template <typename T, ReduceOp Op, CollectiveExecution Execution>
__global__ __launch_bounds__(
    kMaxTwoShotBlockThreads,
    1) void twoShotAllReduceKernel(AllReduceRequest request,
                                   TwoShotDeviceState* state) {
    PG_ASSERT(state && state->simple);
    __shared__ SimplePeerGroupStorage storage;
    runCollectiveInvocation<Execution>(
        request, &state->plan, state->collective,
        [&](cooperative_groups::thread_block block) {
            return runTwoShotChannel<T, Op>(request, state, blockIdx.x, storage,
                                            block);
        });
}

template <typename T, ReduceOp Op>
PGResult<void> launchKernel(const AllReduceRequest& request,
                            TwoShotDeviceState* state, cudaStream_t stream) {
    // Request size is stable during Graph replay; membership is not. Bound
    // the grid using size alone, then select active channels on the device.
    const uint64_t bytes = request.count * sizeof(T);
    uint32_t channels = kMaxDeviceCollectiveChannels;
    while (channels > 1 &&
           bytes / channels < 2 * kMinTwoShotBytesPerChannelStep)
        channels /= 2;
    const int threads = bytes <= 4096 ? 128 : kMaxTwoShotBlockThreads;
    if (channels == 1) {
        twoShotAllReduceKernel<T, Op, CollectiveExecution::SingleCTA>
            <<<1, threads, 0, stream>>>(request, state);
    } else {
        twoShotAllReduceKernel<T, Op, CollectiveExecution::MultiCTA>
            <<<channels, threads, 0, stream>>>(request, state);
    }
    PG_TRY_CUDA(cudaGetLastError());
    return {};
}

template <typename T>
PGResult<void> launchForType(const AllReduceRequest& request,
                             TwoShotDeviceState* state, cudaStream_t stream) {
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
                "TwoShot AllReduce reduction operation is not supported");
    }
}

}  // namespace

PGResult<void> launchTwoShotAllReduceKernel(const AllReduceRequest& request,
                                            TwoShotDeviceState* state,
                                            cudaStream_t stream) {
    if (!isDeviceReductionCombinationSupported(request.datatype, request.op))
        return makePGError(PGErrorCode::NotSupported,
                           "TwoShot AllReduce datatype/reduction combination "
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
                               "TwoShot AllReduce datatype is not supported");
    }
}

}  // namespace mooncake
