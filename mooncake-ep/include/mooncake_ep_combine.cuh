#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include <mooncake_ep_configs.cuh>
#include <mooncake_ep_exception.cuh>
#include <mooncake_ep_utils.cuh>
#include <transport/device/comm_device.cuh>

namespace mooncake {

using mooncake::device::CommCtx;
using mooncake::device::make_comm_ctx;
using mooncake::device::mc_atomic_add_release;
using mooncake::device::mc_bar_sync;
using mooncake::device::mc_grid_sync;
using mooncake::device::mc_ld_acquire;
using mooncake::device::mc_ld_nc;
using mooncake::device::mc_rdma_put;
using mooncake::device::mc_route_put;
using mooncake::device::mc_st_na;
using mooncake::device::mc_st_release;
#ifdef MOONCAKE_EP_USE_MUSA
using mooncake::device::mc_atomic_add_relaxed;
using mooncake::device::mc_fence_noflush;
#endif
using mooncake::device::mc_fence;
using mooncake::device::mc_fence_barrier_fence;

struct CombineKernelArgs {
    void* combined_x;
    int32_t* active_ranks;
    void* mxa_buffer;
    int* rdma_send_signal_buffer;
    int* rdma_recv_signal_buffer;
    void* rdma_send_data_buffer;
    void* rdma_recv_data_buffer;
    void* raddrs;
    void* rkeys;
    void* qp_devctxs;
    const int32_t* nvlink_available;
    void* const* ipc_peer_ptrs;
    const void* x;
    const int64_t* topk_idx;
    const float* topk_weights;
    const int* src_info;
    const int64_t* layout_range;
    int* next_clean_buffer;
    int* atomic_clean_flag;
    int num_combined_tokens;
    int num_topk;
    int num_max_dispatch_tokens_per_rank;
    int num_experts;
    int rank;
    int num_ranks;
    int qp_num_ranks;
    int64_t timeout_ticks;
    int phases;
    bool zero_copy;
    int active_qps_per_rank;
};

static_assert(std::is_trivially_copyable<CombineKernelArgs>::value,
              "CombineKernelArgs must be trivially copyable");

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
template <size_t kNumInt4>
__device__ __forceinline__ void ep_warp_copy_int4(int lane_id, int4* dst,
                                                  const int4* src) {
    constexpr size_t kUnroll = 4;
    constexpr size_t kStride = 32 * kUnroll;
    constexpr size_t kMainEnd = (kNumInt4 / kStride) * kStride;
#pragma unroll 1
    for (size_t i = static_cast<size_t>(lane_id); i < kMainEnd; i += kStride) {
        int4 vals[kUnroll];
#pragma unroll
        for (size_t j = 0; j < kUnroll; ++j)
            vals[j] = mc_ld_nc(src + i + j * 32);
#pragma unroll
        for (size_t j = 0; j < kUnroll; ++j)
            mc_st_na(dst + i + j * 32, vals[j]);
    }
    if constexpr (kMainEnd < kNumInt4) {
#pragma unroll 1
        for (size_t i = kMainEnd + static_cast<size_t>(lane_id); i < kNumInt4;
             i += 32) {
            mc_st_na(dst + i, mc_ld_nc(src + i));
        }
    }
}

__device__ __forceinline__ float2 ep_unpack_bf162_to_float2(int packed) {
    nv_bfloat162 pair;
    memcpy(&pair, &packed, sizeof(pair));
    return __bfloat1622float2(pair);
}

__device__ __forceinline__ int ep_pack_float2_to_bf162(float lo, float hi) {
    const nv_bfloat162 pair = __floats2bfloat162_rn(lo, hi);
    int packed;
    memcpy(&packed, &pair, sizeof(packed));
    return packed;
}

__device__ __forceinline__ void ep_accum_bf16_int4(const int4& vec, float w,
                                                   float2& c0, float2& c1,
                                                   float2& c2, float2& c3) {
    const float2 v0 = ep_unpack_bf162_to_float2(vec.x);
    c0.x += v0.x * w;
    c0.y += v0.y * w;
    const float2 v1 = ep_unpack_bf162_to_float2(vec.y);
    c1.x += v1.x * w;
    c1.y += v1.y * w;
    const float2 v2 = ep_unpack_bf162_to_float2(vec.z);
    c2.x += v2.x * w;
    c2.y += v2.y * w;
    const float2 v3 = ep_unpack_bf162_to_float2(vec.w);
    c3.x += v3.x * w;
    c3.y += v3.y * w;
}
#endif

template <int kNumWarpGroups, int kNumWarpsPerGroup, int kHidden,
          int kNumMaxTopk>
__device__ __forceinline__ void combine_kernel_impl(
    const CombineKernelArgs& args) {
    const auto sm_id = static_cast<int>(blockIdx.x);
    const auto num_sms = static_cast<int>(gridDim.x);
    const auto thread_id = static_cast<int>(threadIdx.x);
    const auto warp_id = thread_id / 32, lane_id = get_lane_id();
    const auto num_local_experts = args.num_experts / args.num_ranks;
    const auto warp_group_id = warp_id / kNumWarpsPerGroup;
    const auto sub_warp_id = warp_id % kNumWarpsPerGroup;
    const auto responsible_expert_idx = sm_id * kNumWarpGroups + warp_group_id;

    // Data type staffs
    constexpr int kNumElemsPerInt4 = sizeof(int4) / EP_BF16_SIZE;
    constexpr size_t hidden_bf16_int4 = kHidden / kNumElemsPerInt4;

    // Message package
    constexpr size_t num_bytes_per_slot = kHidden * EP_BF16_SIZE;
    EP_STATIC_ASSERT(num_bytes_per_slot % sizeof(int4) == 0,
                     "Invalid vectorization");

    // Sending phase
    if ((args.phases & LOW_LATENCY_SEND_PHASE) != 0) {
        const CommCtx comm_ctx = make_comm_ctx(
            args.mxa_buffer, args.nvlink_available, args.ipc_peer_ptrs,
            args.raddrs, args.rkeys, args.qp_devctxs,
            args.rdma_send_signal_buffer, args.rdma_recv_signal_buffer,
            args.rank, args.num_ranks, MAX_QP_COUNT);
        const size_t num_qp_per_rank = MAX_QP_COUNT / args.qp_num_ranks;

        // Clean up next buffer
        if (sm_id == 0 and warp_group_id == 0 and sub_warp_id == 0) {
#pragma unroll
            for (int i = lane_id; i < args.qp_num_ranks * num_local_experts;
                 i += 32)
                args.next_clean_buffer[i] = 0;

            // Notify before executing `int_p`
            __syncwarp();
#ifdef MOONCAKE_EP_USE_MUSA
            mc_fence();
            __syncwarp();
            if (lane_id == 0)
                mc_atomic_add_relaxed(args.atomic_clean_flag, args.num_experts);
#else
            if (lane_id == 0)
                mc_atomic_add_release(args.atomic_clean_flag, args.num_experts);
#endif
        }

        // Issue IBGDA sends
        if (responsible_expert_idx < args.num_experts) {
            const auto dst_rank = responsible_expert_idx / num_local_experts;
            const auto local_expert_idx =
                responsible_expert_idx % num_local_experts;
            const auto global_expert_idx =
                args.rank * num_local_experts + local_expert_idx;
            const auto layout =
                __ldg(args.layout_range + local_expert_idx * args.num_ranks +
                      dst_rank);
            const size_t expert_rank_tokens =
                static_cast<size_t>(local_expert_idx) * args.num_ranks *
                args.num_max_dispatch_tokens_per_rank;
            const auto local_x = reinterpret_cast<const int4*>(args.x) +
                                 expert_rank_tokens * hidden_bf16_int4;
            const auto local_src_info = args.src_info + expert_rank_tokens;
            const auto rdma_send_x_vec =
                reinterpret_cast<uint8_t*>(args.rdma_send_data_buffer) +
                expert_rank_tokens * num_bytes_per_slot;

            // Unpack layout
            int offset, num_tokens_to_send;
            unpack2(layout, num_tokens_to_send, offset);
            if (!args.active_ranks[dst_rank]) num_tokens_to_send = 0;

            auto* const routed_recv_base = static_cast<uint8_t*>(
                num_tokens_to_send > 0
                    ? mc_route_put(comm_ctx, dst_rank,
                                   args.rdma_recv_data_buffer)
                    : nullptr);

            // Issue local/P2P copy or IBGDA send
            if (routed_recv_base != nullptr) {
                // Local or P2P path — warp-cooperative copy
                for (int token_idx = offset + sub_warp_id;
                     token_idx < offset + num_tokens_to_send;
                     token_idx += kNumWarpsPerGroup) {
                    const auto* send_x_int4 =
                        args.zero_copy
                            ? reinterpret_cast<const int4*>(
                                  rdma_send_x_vec +
                                  static_cast<size_t>(token_idx) *
                                      num_bytes_per_slot)
                            : (local_x + static_cast<size_t>(token_idx) *
                                             hidden_bf16_int4);
                    const auto src_idx = __ldg(local_src_info + token_idx);
                    const size_t dst_byte_offset =
                        (static_cast<size_t>(global_expert_idx) *
                             args.num_max_dispatch_tokens_per_rank +
                         static_cast<size_t>(src_idx)) *
                        num_bytes_per_slot;
                    auto* const dst_int4_ptr = reinterpret_cast<int4*>(
                        routed_recv_base + dst_byte_offset);
#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
                    ep_warp_copy_int4<hidden_bf16_int4>(lane_id, dst_int4_ptr,
                                                        send_x_int4);
#else
                    UNROLLED_WARP_COPY(7, lane_id, hidden_bf16_int4,
                                       dst_int4_ptr, send_x_int4, mc_ld_nc,
                                       mc_st_na);
#endif
#ifndef MOONCAKE_EP_USE_MUSA
                    mc_fence();
#endif
                }
            } else if (num_tokens_to_send > 0) {
                // IBGDA path — stage to send buffer then RDMA write
                const int qp_channel =
                    ep_qp_channel(local_expert_idx, num_qp_per_rank,
                                  args.active_qps_per_rank);
                for (int token_idx = offset + sub_warp_id;
                     token_idx < offset + num_tokens_to_send;
                     token_idx += kNumWarpsPerGroup) {
                    auto* const buf_ptr = reinterpret_cast<void*>(
                        rdma_send_x_vec +
                        static_cast<size_t>(token_idx) * num_bytes_per_slot);
                    if (not args.zero_copy) {
                        const auto* x_int4 =
                            local_x +
                            static_cast<size_t>(token_idx) * hidden_bf16_int4;
#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
                        ep_warp_copy_int4<hidden_bf16_int4>(
                            lane_id, reinterpret_cast<int4*>(buf_ptr), x_int4);
#else
                        UNROLLED_WARP_COPY(7, lane_id, hidden_bf16_int4,
                                           reinterpret_cast<int4*>(buf_ptr),
                                           x_int4, mc_ld_nc, mc_st_na);
#endif
                    }
                    __syncwarp();
                    const auto src_idx = __ldg(local_src_info + token_idx);
                    const size_t dst_byte_offset =
                        (static_cast<size_t>(global_expert_idx) *
                             args.num_max_dispatch_tokens_per_rank +
                         static_cast<size_t>(src_idx)) *
                        num_bytes_per_slot;
                    void* const dst_ptr = reinterpret_cast<void*>(
                        reinterpret_cast<uint8_t*>(args.rdma_recv_data_buffer) +
                        dst_byte_offset);
#if defined(MOONCAKE_EP_USE_MACA) || defined(MOONCAKE_EP_USE_MUSA)
                    // Match dispatch publication and avoid concurrent posts
                    // from the two 32-lane sub-warps sharing one QP.
                    mc_fence();
                    for (int half = 0; half < 2; ++half) {
                        if ((sub_warp_id & 1) == half) {
#endif
                            mc_rdma_put(comm_ctx, qp_channel, dst_rank,
                                        num_qp_per_rank, buf_ptr, dst_ptr,
                                        num_bytes_per_slot, lane_id);
#if defined(MOONCAKE_EP_USE_MACA) || defined(MOONCAKE_EP_USE_MUSA)
                        }
                        __syncwarp();
                    }
#endif
                }
            }
            // Put finishing flag
            EP_STATIC_ASSERT(kNumWarpsPerGroup > 1,
                             "Requires more than one warp per group");
#ifdef MOONCAKE_EP_USE_MUSA
            // Publish all local/P2P payload stores once for this CTA before any
            // expert completion word is made observable by a peer.
            mc_fence_barrier_fence();
#else
            mc_bar_sync(warp_group_id + 1, kNumWarpsPerGroup * 32);
#endif
            if (sub_warp_id == 1 and lane_id == 0) {
#ifdef MOONCAKE_EP_USE_MUSA
                while (atomicAdd(args.atomic_clean_flag, 0) == 0);
#else
                while (mc_ld_acquire(args.atomic_clean_flag) == 0);
#endif
                if (args.active_ranks[dst_rank]) {
                    if (dst_rank != args.rank) {
                        int* signal_ptr =
                            args.rdma_recv_signal_buffer + global_expert_idx;
                        mc_signal(
                            comm_ctx, dst_rank,
                            ep_qp_channel(local_expert_idx, num_qp_per_rank,
                                          args.active_qps_per_rank),
                            num_qp_per_rank, signal_ptr, 1);
                    } else {
                        mc_st_release(
                            args.rdma_recv_signal_buffer + global_expert_idx,
                            1);
                    }
                }
#ifdef MOONCAKE_EP_USE_MUSA
                // The peer signal already publishes the payload. This local
                // tally is reused after the current kernel completes on the
                // same stream.
                mc_atomic_add_relaxed(args.atomic_clean_flag, -1);
#else
                mc_atomic_add_release(args.atomic_clean_flag, -1);
#endif
            }
            __syncwarp();
        } else {
#ifdef MOONCAKE_EP_USE_MUSA
            mc_fence_barrier_fence();
#else
            mc_bar_sync(warp_group_id + 1, kNumWarpsPerGroup * 32);
#endif
        }
    }

    // Receiving phase
    if ((args.phases & LOW_LATENCY_RECV_PHASE) == 0) return;

    // Wait all ranks to arrive
    if (responsible_expert_idx < args.num_experts) {
        const auto src_rank = responsible_expert_idx / num_local_experts;
        EP_STATIC_ASSERT(kNumWarpsPerGroup > 1,
                         "Invalid number of warps per group");
        if (sub_warp_id == 0 and lane_id == 0 && args.active_ranks[src_rank]) {
            unsigned long long start_time = clock64();
            while (mc_ld_acquire(args.rdma_recv_signal_buffer +
                                 responsible_expert_idx) == 0 &&
                   args.active_ranks[src_rank]) {
                unsigned long long end_time = clock64();
                if (args.timeout_ticks != -1 &&
                    end_time - start_time > args.timeout_ticks) {
                    args.active_ranks[src_rank] = 0;
                }
            }
        }
    }
#ifdef MOONCAKE_EP_SPLIT_SEND_RECV
    // mc_grid_sync() is a no-op on split-kernel platforms; use a block-wide
    // fence/barrier before reduction so threads see peer writes.
    __syncthreads();
#ifndef MOONCAKE_EP_USE_MUSA
    mc_fence();
#endif
    __syncthreads();
#else
    mc_grid_sync();
#endif

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    // Reduce tokens across all CTA warps with warp-coalesced metadata and
    // 2-way pipelined HBM loads.
    EP_DEVICE_ASSERT(args.num_topk <= 32);
    EP_STATIC_ASSERT(kHidden > 0 && kHidden % (32 * kNumElemsPerInt4) == 0,
                     "Invalid vectorization");
    EP_STATIC_ASSERT(kNumElemsPerInt4 == 8,
                     "Expected 8 BF16 elements per int4");
    EP_STATIC_ASSERT(sizeof(nv_bfloat162) == sizeof(int),
                     "Expected 4-byte nv_bfloat162");

    constexpr int kNumWarps = kNumWarpGroups * kNumWarpsPerGroup;
    constexpr int kHiddenInt4 = kHidden / kNumElemsPerInt4;
    constexpr int kWarpsPerToken = kHiddenInt4 / 32;
    constexpr int kActiveWarpsPerToken =
        kWarpsPerToken < kNumWarps ? kWarpsPerToken : kNumWarps;
    constexpr int kTokensPerCTA = kNumWarps / kActiveWarpsPerToken;
    constexpr int kActiveWarps = kTokensPerCTA * kActiveWarpsPerToken;
    constexpr int kVecSteps = (kHiddenInt4 + kActiveWarpsPerToken * 32 - 1) /
                              (kActiveWarpsPerToken * 32);

    if (warp_id < kActiveWarps) {
        const int token_sub_id = warp_id / kActiveWarpsPerToken;
        const int token_warp_id = warp_id % kActiveWarpsPerToken;
        const size_t expert_stride_int4 =
            static_cast<size_t>(args.num_max_dispatch_tokens_per_rank) *
            kHiddenInt4;

        auto reduce_vec = [&](const int4* recv_token_base, int4* dst_token_int4,
                              int token_vec_idx, int lane_topk_idx,
                              float lane_topk_weight,
                              uint32_t valid_topk_mask) {
            const int4* const recv_vec_base = recv_token_base + token_vec_idx;
            float2 c0 = {0.0f, 0.0f};
            float2 c1 = {0.0f, 0.0f};
            float2 c2 = {0.0f, 0.0f};
            float2 c3 = {0.0f, 0.0f};
            uint32_t valid_mask = valid_topk_mask;

#pragma unroll 1
            while (valid_mask & (valid_mask - 1u)) {
                const int slot0 = __ffs(static_cast<int>(valid_mask)) - 1;
                valid_mask &= valid_mask - 1u;
                const int slot1 = __ffs(static_cast<int>(valid_mask)) - 1;
                valid_mask &= valid_mask - 1u;

                const int exp0 = __shfl_sync(0xffffffff, lane_topk_idx, slot0);
                const int exp1 = __shfl_sync(0xffffffff, lane_topk_idx, slot1);

                const int4 x_vec0 =
                    mc_ld_nc(recv_vec_base +
                             static_cast<size_t>(exp0) * expert_stride_int4);
                const int4 x_vec1 =
                    mc_ld_nc(recv_vec_base +
                             static_cast<size_t>(exp1) * expert_stride_int4);

                const float w0 =
                    __shfl_sync(0xffffffff, lane_topk_weight, slot0);
                ep_accum_bf16_int4(x_vec0, w0, c0, c1, c2, c3);
                const float w1 =
                    __shfl_sync(0xffffffff, lane_topk_weight, slot1);
                ep_accum_bf16_int4(x_vec1, w1, c0, c1, c2, c3);
            }

            if (valid_mask != 0u) {
                const int slot0 = __ffs(static_cast<int>(valid_mask)) - 1;
                const int exp0 = __shfl_sync(0xffffffff, lane_topk_idx, slot0);
                const int4 x_vec0 =
                    mc_ld_nc(recv_vec_base +
                             static_cast<size_t>(exp0) * expert_stride_int4);
                const float w0 =
                    __shfl_sync(0xffffffff, lane_topk_weight, slot0);
                ep_accum_bf16_int4(x_vec0, w0, c0, c1, c2, c3);
            }

            int4 combined_int4;
            combined_int4.x = ep_pack_float2_to_bf162(c0.x, c0.y);
            combined_int4.y = ep_pack_float2_to_bf162(c1.x, c1.y);
            combined_int4.z = ep_pack_float2_to_bf162(c2.x, c2.y);
            combined_int4.w = ep_pack_float2_to_bf162(c3.x, c3.y);
            mc_st_na(dst_token_int4 + token_vec_idx, combined_int4);
        };

#pragma unroll 1
        for (int token_idx = sm_id * kTokensPerCTA + token_sub_id;
             token_idx < args.num_combined_tokens;
             token_idx += num_sms * kTokensPerCTA) {
            mc_fence();

            // Warp-coalesced metadata load & coherent active_ranks check:
            // lanes 0..num_topk-1 load one (expert_idx, weight) pair each.
            int lane_topk_idx = -1;
            float lane_topk_weight = 0.0f;
            if (lane_id < args.num_topk) {
                const size_t meta_offset =
                    static_cast<size_t>(token_idx) * args.num_topk + lane_id;
                const int expert_idx =
                    static_cast<int>(__ldg(args.topk_idx + meta_offset));
                if (expert_idx >= 0 &&
                    args.active_ranks[expert_idx / num_local_experts]) {
                    lane_topk_idx = expert_idx;
                    lane_topk_weight = __ldg(args.topk_weights + meta_offset);
                }
            }
            const uint32_t valid_topk_mask =
                __ballot_sync(0xffffffff, lane_topk_idx >= 0);

            const size_t token_base_int4 =
                static_cast<size_t>(token_idx) * kHiddenInt4;
            const int4* const recv_token_base =
                reinterpret_cast<const int4*>(args.rdma_recv_data_buffer) +
                token_base_int4;
            int4* const dst_token_int4 =
                reinterpret_cast<int4*>(args.combined_x) + token_base_int4;

            if constexpr (kVecSteps == 1) {
                const int token_vec_idx = token_warp_id * 32 + lane_id;
                reduce_vec(recv_token_base, dst_token_int4, token_vec_idx,
                           lane_topk_idx, lane_topk_weight, valid_topk_mask);
            } else {
#pragma unroll 1
                for (int step = 0; step < kVecSteps; ++step) {
                    const int token_vec_idx =
                        (step * kActiveWarpsPerToken + token_warp_id) * 32 +
                        lane_id;
                    if (token_vec_idx >= kHiddenInt4) break;
                    reduce_vec(recv_token_base, dst_token_int4, token_vec_idx,
                               lane_topk_idx, lane_topk_weight,
                               valid_topk_mask);
                }
            }
        }
    }
#else
    // MUSA/MACA fallback path
    void* combined_x = args.combined_x;
    int32_t* active_ranks = args.active_ranks;
    int* rdma_recv_signal_buffer = args.rdma_recv_signal_buffer;
    void* rdma_recv_data_buffer = args.rdma_recv_data_buffer;
    const int64_t* topk_idx = args.topk_idx;
    const float* topk_weights = args.topk_weights;
    int num_combined_tokens = args.num_combined_tokens;
    int num_topk = args.num_topk;
    int num_max_dispatch_tokens_per_rank =
        args.num_max_dispatch_tokens_per_rank;
    int num_experts = args.num_experts;
    int64_t timeout_ticks = args.timeout_ticks;
    // Reduce tokens with FP8 cast
    const auto num_threads = static_cast<int>(blockDim.x);
    EP_DEVICE_ASSERT(num_topk <= 32 and hidden_bf16_int4 <= num_threads);
    EP_STATIC_ASSERT(kHidden % (32 * kNumElemsPerInt4) == 0,
                     "Invalid vectorization");
#ifdef MOONCAKE_EP_USE_MUSA
    // A completion word is stable for the entire combine. When the expert
    // count is smaller than the token/expert fanout, acquire the experts
    // selected by every token assigned to this CTA before reducing tokens.
    const bool wait_all_experts = num_experts <= num_combined_tokens * num_topk;
    if (wait_all_experts) {
        const int num_entries =
            cell_div(num_combined_tokens, num_sms) * num_topk;
        for (int entry_idx = thread_id; entry_idx < num_entries;
             entry_idx += num_threads) {
            const int token_offset = entry_idx / num_topk;
            const int topk_offset = entry_idx % num_topk;
            const int token_idx = sm_id + token_offset * num_sms;
            if (token_idx < num_combined_tokens) {
                const int expert_idx = static_cast<int>(
                    __ldg(topk_idx + token_idx * num_topk + topk_offset));
                if (expert_idx >= 0) {
                    const int expert_src_rank = expert_idx / num_local_experts;
                    const unsigned long long start_time = clock64();
                    while (mc_ld_acquire(rdma_recv_signal_buffer +
                                         expert_idx) == 0 &&
                           active_ranks[expert_src_rank]) {
                        const unsigned long long end_time = clock64();
                        if (timeout_ticks != -1 &&
                            end_time - start_time > timeout_ticks)
                            active_ranks[expert_src_rank] = 0;
                    }
                }
            }
        }
    }
    __syncthreads();
    for (int token_idx = sm_id; token_idx < num_combined_tokens;
         token_idx += num_sms) {
        // CUDA's cooperative grid barrier above orders an expert-owning block
        // before every token-reduction block. MUSA has no grid barrier, so
        // the reduction block waits only on the experts selected by its token.
        if (!wait_all_experts && thread_id == 0) {
#pragma unroll
            for (int i = 0; i < num_topk; ++i) {
                const int expert_idx = static_cast<int>(
                    __ldg(topk_idx + token_idx * num_topk + i));
                if (expert_idx < 0) continue;
                const int expert_src_rank = expert_idx / num_local_experts;
                const unsigned long long start_time = clock64();
                while (mc_ld_acquire(rdma_recv_signal_buffer + expert_idx) ==
                           0 &&
                       active_ranks[expert_src_rank]) {
                    const unsigned long long end_time = clock64();
                    if (timeout_ticks != -1 &&
                        end_time - start_time > timeout_ticks)
                        active_ranks[expert_src_rank] = 0;
                }
            }
        }
        __syncthreads();
        if (thread_id < hidden_bf16_int4) {
#else
    if (thread_id < hidden_bf16_int4) {
        for (int token_idx = sm_id; token_idx < num_combined_tokens;
             token_idx += num_sms) {
#endif
#ifndef MOONCAKE_EP_USE_MUSA
            mc_fence();
#endif
            // Read top-k indices and weights
            int reg_topk_idx[kNumMaxTopk];
            float reg_topk_weights[kNumMaxTopk];
#pragma unroll
            for (int i = 0; i < num_topk; ++i) {
                reg_topk_idx[i] = static_cast<int>(
                    __ldg(topk_idx + token_idx * num_topk + i));
                reg_topk_weights[i] =
                    __ldg(topk_weights + token_idx * num_topk + i);
            }

#ifdef MOONCAKE_EP_USE_MUSA
            float2 combined_values[kNumElemsPerInt4 / 2] = {};
#else
            float combined_values[kNumElemsPerInt4] = {0.0f};
#endif
#pragma unroll
            for (int i = 0; i < num_topk; ++i)
                if (reg_topk_idx[i] >= 0) {
                    // Skip experts on inactive ranks (timed out during combine
                    // recv)
                    int expert_src_rank = reg_topk_idx[i] / num_local_experts;
                    if (!active_ranks[expert_src_rank]) continue;
                    // Read from sources
                    auto rdma_buffer_type = reinterpret_cast<const int*>(
                        reinterpret_cast<uint8_t*>(rdma_recv_data_buffer) +
                        (reg_topk_idx[i] * num_max_dispatch_tokens_per_rank +
                         token_idx) *
                            num_bytes_per_slot);
                    auto rdma_buffer_row =
                        reinterpret_cast<const uint8_t*>(rdma_buffer_type);

                    // Reduce
                    auto x_vec = mc_ld_nc(
                        reinterpret_cast<const int4*>(rdma_buffer_row) +
                        thread_id);
#ifdef MOONCAKE_EP_USE_MUSA
                    const auto x_bf162 =
                        reinterpret_cast<nv_bfloat162*>(&x_vec);
#pragma unroll
                    for (int j = 0; j < kNumElemsPerInt4 / 2; ++j) {
                        const float2 values = {__bfloat162float(x_bf162[j].x),
                                               __bfloat162float(x_bf162[j].y)};
                        combined_values[j].x += values.x * reg_topk_weights[i];
                        combined_values[j].y += values.y * reg_topk_weights[i];
                    }
#else
                    const auto x_bf16 = reinterpret_cast<nv_bfloat16*>(&x_vec);
#pragma unroll
                    for (int j = 0; j < kNumElemsPerInt4; ++j)
                        combined_values[j] +=
                            __bfloat162float(x_bf16[j]) * reg_topk_weights[i];
#endif
                }

            // Write results
#ifdef MOONCAKE_EP_USE_MUSA
            int4 combined_int4;
            auto combined_bf162 =
                reinterpret_cast<nv_bfloat162*>(&combined_int4);
#pragma unroll
            for (int j = 0; j < kNumElemsPerInt4 / 2; ++j)
                combined_bf162[j] = __floats2bfloat162_rn(combined_values[j].x,
                                                          combined_values[j].y);
#else
            int4& combined_int4 = *reinterpret_cast<int4*>(combined_values);
            auto combined_bf16 =
                reinterpret_cast<nv_bfloat16*>(&combined_values);
#pragma unroll
            for (int j = 0; j < kNumElemsPerInt4; ++j)
                combined_bf16[j] = __float2bfloat16(combined_values[j]);
#endif
            (reinterpret_cast<int4*>(combined_x) +
             token_idx * hidden_bf16_int4)[thread_id] = combined_int4;
        }
    }
#endif
}

template <int kNumWarpGroups, int kNumWarpsPerGroup, int kHidden,
          int kNumMaxTopk>
__global__ EP_LAUNCH_BOUNDS(kNumWarpGroups* kNumWarpsPerGroup * 32,
                            1) void combine(const CombineKernelArgs args) {
    combine_kernel_impl<kNumWarpGroups, kNumWarpsPerGroup, kHidden,
                        kNumMaxTopk>(args);
}

}  // namespace mooncake
