// Ported from DeepEP official elastic source.
// Mooncake changes: namespace switched to mooncake::elastic and NCCL GIN
// transport references are replaced with Mooncake Device API adapters.
#pragma once

#include <type_traits>

#include <elastic/mooncake_ep_elastic_transport.cuh>

#include <elastic/mooncake_ep_elastic_comm.cuh>
#include <elastic/mooncake_ep_elastic_layout.cuh>
#include <elastic/mooncake_ep_elastic_math.cuh>
#include <elastic/mooncake_ep_elastic_ptx.cuh>

#include <elastic/mooncake_ep_elastic_combine_utils.cuh>

namespace mooncake::elastic {

template <typename Ops>
struct CombineKernelArgs {
    nv_bfloat16* x;
    float* topk_weights;
    int* src_metadata;
    int* psum_num_recv_tokens_per_scaleup_rank;
    typename Ops::Context comm_ctx;
    void* buffer;
    void* workspace;
    int rank_idx;
    int num_reduced_tokens;
};

template <typename Ops, bool kIsScaleupNVLink, bool kUseExpandedLayout,
          bool kAllowMultipleReduction, int kNumSMs, int kNumWarps,
          int kNumRanks, int kHidden, int kNumMaxTokensPerRank, int kNumExperts,
          int kNumTopk, int kNumQPs, int64_t kNumTimeoutCycles,
          int kNumThreads = kNumWarps * 32,
          int kNumHiddenBytes = kHidden * sizeof(nv_bfloat16),
          bool kUseRankLayout =
              use_rank_layout<kAllowMultipleReduction, kNumRanks, kNumTopk>(),
          int kNumTokensInLayout = get_num_tokens_in_layout<
              kAllowMultipleReduction, kNumRanks, kNumTopk>(),
          typename team_t = std::conditional_t<
              kIsScaleupNVLink, transport::ScaleupTeam, transport::WorldTeam>>
__device__ __forceinline__ void combine_kernel_impl(
    const CombineKernelArgs<Ops>& args) {
    static_assert(std::is_trivially_copyable<CombineKernelArgs<Ops>>::value,
                  "CombineKernelArgs must be trivially copyable");

    nv_bfloat16* x = args.x;
    float* topk_weights = args.topk_weights;
    int* src_metadata = args.src_metadata;
    int* psum_num_recv_tokens_per_scaleup_rank =
        args.psum_num_recv_tokens_per_scaleup_rank;
    const typename Ops::Context& comm_ctx = args.comm_ctx;
    void* buffer = args.buffer;
    void* workspace = args.workspace;
    const int rank_idx = args.rank_idx;
    int num_reduced_tokens = args.num_reduced_tokens;

    // Utils
    const auto sm_idx = static_cast<int>(blockIdx.x);
    const auto thread_idx = static_cast<int>(threadIdx.x);
    const auto warp_idx = (ptx::get_warp_idx() + rank_idx) % kNumWarps;
    const auto lane_idx = ptx::get_lane_idx();
    const auto global_warp_idx = warp_idx * kNumSMs + sm_idx;
    constexpr bool kDoExpandedSend =
        not kAllowMultipleReduction and kUseExpandedLayout;

    // We should assign the real number of received tokens if without CPU sync
    if (num_reduced_tokens == kNumMaxTokensPerRank * kNumRanks)
        num_reduced_tokens =
            __ldg(psum_num_recv_tokens_per_scaleup_rank + kNumRanks - 1);

    // Buffer layouts
    extern __shared__ __align__(ptx::kNumTMAAlignBytes) int8_t smem[];
    const auto token_layout =
        layout::TokenLayout(kNumHiddenBytes, 0, kNumTopk, false);
    const auto tma_buffer =
        layout::BufferLayout<true>(token_layout, kNumWarps, 1, smem)
            .get_rank_buffer(warp_idx)
            .get_token_buffer(0);
    const auto recv_buffer = layout::BufferLayout<false>(
        token_layout, kNumTokensInLayout, kNumMaxTokensPerRank, buffer);
    const auto send_buffer = layout::BufferLayout<false>(
        token_layout, kNumRanks,
        kNumMaxTokensPerRank * (kDoExpandedSend ? kNumTopk : 1),
        recv_buffer.get_buffer_end_ptr());

    // Init TMA
    ptx::arrival_phase phase = 0;
    const auto mbarrier_ptr = tma_buffer.get_mbarrier_ptr();
    if (ptx::elect_one_sync()) ptx::mbarrier_init_with_fence(mbarrier_ptr, 1);
    __syncwarp();

    // Expanding mode must not be backward
    if constexpr (kUseExpandedLayout) EP_DEVICE_ASSERT(topk_weights == nullptr);

    // Gin handle
    // We treat each warp as a "channel"
    const auto [qp_idx, sharing_mode] =
        comm::get_qp_mode<kNumSMs, kNumQPs, kNumWarps>(sm_idx, warp_idx);
    const auto gin =
        Ops(comm_ctx, qp_idx, sharing_mode, kNumQPs, 0, 0, 0, kNumRanks);

    // Full barrier to ensure the remote buffer is available
    const auto workspace_layout =
        layout::WorkspaceLayout(workspace, 1, kNumRanks, kNumExperts);
    comm::gpu_barrier<Ops, kIsScaleupNVLink, 1, kNumRanks, kNumSMs, kNumThreads,
                      kNumQPs, kNumTimeoutCycles, comm::kCombineTag0, false,
                      false, true>(gin, workspace_layout, 0, rank_idx, sm_idx,
                                   thread_idx);

    // Do TMA writes into the remote buffers
    int num_tokens_per_warp =
        math::ceil_div(num_reduced_tokens, kNumSMs * kNumWarps);
    const int token_start_idx = num_tokens_per_warp * global_warp_idx;
    const int token_end_idx =
        min(token_start_idx + num_tokens_per_warp, num_reduced_tokens);
    for (int i = token_start_idx; i < token_end_idx; ++i) {
        // The master slot index during dispatch
        constexpr int kMetadataStride = 2 + kNumTopk;
        const int src_token_idx =
            __ldg(src_metadata + i * kMetadataStride) % kNumMaxTokensPerRank;
        const int src_rank_topk_idx =
            __ldg(src_metadata + i * kMetadataStride + 1);
        const int src_rank_idx = src_rank_topk_idx / kNumTopk;
        const int src_topk_idx = src_rank_topk_idx % kNumTopk;

        // Directly to the remote or via RDMA
        const bool nvlink_bypass =
            gin.template is_nvlink_accessible<team_t>(src_rank_idx);
        layout::TokenLayout master_token_buffer = [=]() {
            // NVLink bypass
            if (nvlink_bypass) {
                auto token_buffer =
                    recv_buffer
                        .get_rank_buffer(kUseRankLayout ? rank_idx
                                                        : src_topk_idx)
                        .get_token_buffer(src_token_idx);
                token_buffer.set_base_ptr(gin.template get_sym_ptr<team_t>(
                    token_buffer.get_base_ptr(), src_rank_idx));
                return token_buffer;
            }

            // Use RDMA
            return send_buffer.get_rank_buffer(src_rank_idx)
                .get_token_buffer(src_token_idx);
        }();

        // Hidden requirements
        EP_STATIC_ASSERT(
            kHidden % (32 * sizeof(int4) / sizeof(nv_bfloat16)) == 0,
            "Invalid hidden");
        using combine_vec_t =
            typename CombineVecTraits<kHidden * sizeof(nv_bfloat16)>::vec_t;
        constexpr int kHiddenVec =
            kHidden * sizeof(nv_bfloat16) / sizeof(combine_vec_t);

        // Read source indices for expand mode
        int stored_topk_slot_idx = -1;
        if constexpr (kUseExpandedLayout) {
            if (lane_idx < kNumTopk)
                stored_topk_slot_idx =
                    __ldg(src_metadata + i * kMetadataStride + (2 + lane_idx));
            __syncwarp();
        }

        // 3 cases:
        //  - no expand + no reduce, or expand + no reduce
        //  - expand + reduce
        //  - expand + send all
        auto reduce_valid_mask = ptx::gather(stored_topk_slot_idx >= 0);
        auto no_local_reduce =
            not kUseExpandedLayout or
            (kAllowMultipleReduction and __popc(reduce_valid_mask) == 1);
        if (no_local_reduce) {
            int token_idx_in_tensor = i;
            if constexpr (kUseExpandedLayout)
                token_idx_in_tensor =
                    ptx::exchange(stored_topk_slot_idx,
                                  ptx::get_master_lane_idx(reduce_valid_mask));

            // No reduce
#if defined(MOONCAKE_EP_USE_MUSA) || !defined(__CUDA_ARCH__) || \
    (__CUDA_ARCH__ < 900)
            {
                const auto src_ptr = math::advance_ptr<combine_vec_t>(
                    x, static_cast<int64_t>(token_idx_in_tensor) *
                           kNumHiddenBytes);
                auto* dst_ptr = static_cast<combine_vec_t*>(
                    master_token_buffer.get_base_ptr());
#ifdef MOONCAKE_EP_USE_MUSA
#pragma unroll 1
                for (int vec_idx = lane_idx; vec_idx < kHiddenVec;
                     vec_idx += 32) {
                    ptx::st_na(dst_ptr + vec_idx, src_ptr[vec_idx]);
                }
                __syncwarp();
                __threadfence_system();
#else
                if (((reinterpret_cast<uintptr_t>(src_ptr) |
                      reinterpret_cast<uintptr_t>(dst_ptr)) &
                     (sizeof(combine_vec_t) - 1)) == 0) {
                    UNROLLED_WARP_COPY(4, lane_idx, kHiddenVec, dst_ptr,
                                       src_ptr, device::mc_ld_nc,
                                       device::mc_st_na);
                } else {
                    const auto* src_bytes =
                        reinterpret_cast<const char*>(src_ptr);
                    auto* dst_bytes = reinterpret_cast<char*>(dst_ptr);
                    for (int byte_idx = lane_idx; byte_idx < kNumHiddenBytes;
                         byte_idx += 32) {
                        dst_bytes[byte_idx] = src_bytes[byte_idx];
                    }
                }
                __syncwarp();
#endif
            }
#else
            if (ptx::elect_one_sync()) {
                const auto load_ptr = math::advance_ptr(
                    x, static_cast<int64_t>(token_idx_in_tensor) *
                           kNumHiddenBytes);
                ptx::tma_store_wait();
                ptx::tma_load_1d(tma_buffer.get_base_ptr(), load_ptr,
                                 mbarrier_ptr, kNumHiddenBytes);
                ptx::mbarrier_arrive_and_set_tx(mbarrier_ptr, kNumHiddenBytes);
                ptx::mbarrier_wait_and_flip_phase(mbarrier_ptr, phase);
                ptx::tma_store_1d(master_token_buffer.get_base_ptr(),
                                  tma_buffer.get_base_ptr(), kNumHiddenBytes);
                ptx::tma_store_commit();
            }
            __syncwarp();
#endif
        } else if constexpr (kAllowMultipleReduction) {
            // Do local reduction
            // Sort valid top-k indices to front
            int topk_slot_idx[kNumTopk];
            compute_topk_slots(
                topk_slot_idx, reduce_valid_mask, [=](const int& idx) {
                    return ptx::exchange(stored_topk_slot_idx, idx);
                });

            // Reduce into shared memory
            constexpr int kUnrollFactor =
                get_max_unroll_factor<kHiddenVec, 4>();
            combine_reduce<kHiddenVec, kUnrollFactor,
                           math::constexpr_ceil_div(kNumTopk, kNumRanks)>(
                lane_idx, topk_slot_idx,
                static_cast<combine_vec_t*>(tma_buffer.get_base_ptr()),
                /* Get source base */
                [=](const int& slot_idx) {
                    return math::advance_ptr<combine_vec_t>(
                        x, slot_idx * static_cast<int64_t>(kNumHiddenBytes));
                },
                /* Wait buffer release */
                [=]() {
                    ptx::tma_store_wait();
                    __syncwarp();
                });
            ptx::tma_store_fence();
            __syncwarp();

            // Issue TMA stores
#ifdef MOONCAKE_EP_USE_MUSA
            {
                const auto* src_ptr = static_cast<const combine_vec_t*>(
                    tma_buffer.get_base_ptr());
                auto* dst_ptr = static_cast<combine_vec_t*>(
                    master_token_buffer.get_base_ptr());
#pragma unroll 1
                for (int vec_idx = lane_idx; vec_idx < kHiddenVec;
                     vec_idx += 32) {
                    ptx::st_na(dst_ptr + vec_idx, src_ptr[vec_idx]);
                }
                __syncwarp();
                __threadfence_system();
            }
#else
            ptx::tma_store_1d_warp(master_token_buffer.get_base_ptr(),
                                   tma_buffer.get_base_ptr(), kNumHiddenBytes,
                                   lane_idx);
            __syncwarp();
#endif
        } else {
// No local reduction, send all data (expanded send)
#pragma unroll
            for (int k = 0; k < kNumTopk; ++k) {
                const auto slot_idx = ptx::exchange(stored_topk_slot_idx, k);
                if (slot_idx >= 0) {
                    const auto src_token_ptr = math::advance_ptr<int4>(
                        x, slot_idx * static_cast<int64_t>(kNumHiddenBytes));
                    const auto token_buffer =
                        recv_buffer.get_rank_buffer(k).get_token_buffer(
                            src_token_idx);
#ifdef MOONCAKE_EP_USE_MUSA
                    if (nvlink_bypass) {
                        auto* dst_ptr = static_cast<combine_vec_t*>(
                            gin.template get_sym_ptr<team_t>(
                                token_buffer.get_base_ptr(), src_rank_idx));
#pragma unroll 1
                        for (int vec_idx = lane_idx; vec_idx < kHiddenVec;
                             vec_idx += 32) {
                            ptx::st_na(dst_ptr + vec_idx,
                                       src_token_ptr[vec_idx]);
                        }
                    } else {
                        const auto send_token_buffer =
                            send_buffer.get_rank_buffer(src_rank_idx)
                                .get_token_buffer(src_token_idx * kNumTopk + k);
                        auto* dst_ptr = static_cast<combine_vec_t*>(
                            send_token_buffer.get_base_ptr());
#pragma unroll 1
                        for (int vec_idx = lane_idx; vec_idx < kHiddenVec;
                             vec_idx += 32) {
                            ptx::st_na(dst_ptr + vec_idx,
                                       src_token_ptr[vec_idx]);
                        }
                        __syncwarp();
                        if (ptx::elect_one_sync()) {
                            gin.template put<team_t>(
                                token_buffer.get_base_ptr(),
                                send_token_buffer.get_base_ptr(),
                                kNumHiddenBytes, src_rank_idx);
                        }
                    }
                    __syncwarp();
                    __threadfence_system();
#else
                    if (ptx::elect_one_sync()) {
                        // Load
                        ptx::tma_store_wait();
                        ptx::tma_load_1d(tma_buffer.get_base_ptr(),
                                         src_token_ptr, mbarrier_ptr,
                                         kNumHiddenBytes);
                        ptx::mbarrier_arrive_and_set_tx(mbarrier_ptr,
                                                        kNumHiddenBytes);
                        ptx::mbarrier_wait_and_flip_phase(mbarrier_ptr, phase);

                        if (nvlink_bypass) {
                            // Write into the same position
                            ptx::tma_store_1d(
                                gin.template get_sym_ptr<team_t>(
                                    token_buffer.get_base_ptr(), src_rank_idx),
                                tma_buffer.get_base_ptr(), kNumHiddenBytes);
                            ptx::tma_store_commit();
                        } else {
                            // Write to the RDMA send buffer
                            const auto send_token_buffer =
                                send_buffer.get_rank_buffer(src_rank_idx)
                                    .get_token_buffer(src_token_idx * kNumTopk +
                                                      k);
                            ptx::tma_store_1d(send_token_buffer.get_base_ptr(),
                                              tma_buffer.get_base_ptr(),
                                              kNumHiddenBytes);
                            ptx::tma_store_commit();
                            ptx::tma_store_wait();

                            // Issue RDMA
                            gin.template put<team_t>(
                                token_buffer.get_base_ptr(),
                                send_token_buffer.get_base_ptr(),
                                kNumHiddenBytes, src_rank_idx);
                        }
                    }
                    __syncwarp();
#endif
                }
            }
        }

        // Write topk weights
        if (not kUseExpandedLayout and topk_weights != nullptr and
            lane_idx < kNumTopk) {
            const float value = __ldg(topk_weights + (i * kNumTopk + lane_idx));
#ifdef MOONCAKE_EP_USE_MUSA
            ptx::st_relaxed_sys<float>(
                master_token_buffer.get_topk_weights_ptr() + lane_idx, value);
#else
            master_token_buffer.get_topk_weights_ptr()[lane_idx] = value;
#endif
        }
        __syncwarp();
#ifdef MOONCAKE_EP_USE_MUSA
        __threadfence_system();
#endif

        // Wait send buffer's TMA store and issue RDMA send
        // NOTES: `kDoExpandedSend` mode has already issued
        if (not kDoExpandedSend and not nvlink_bypass) {
#if !defined(MOONCAKE_EP_USE_MUSA) && \
    (!defined(__CUDA_ARCH__) || (__CUDA_ARCH__ < 900))
            // Ensure all warp lanes' stores to the local send buffer (hidden
            // payload and top-k weights) are system-visible before Lane 0
            // rings the NIC doorbell via gin.put.
            __threadfence_system();
            __syncwarp();
#endif
            if (ptx::elect_one_sync()) {
                ptx::tma_store_wait();
                const auto dst_ptr =
                    recv_buffer
                        .get_rank_buffer(kUseRankLayout ? rank_idx
                                                        : src_topk_idx)
                        .get_token_buffer(src_token_idx)
                        .get_base_ptr();
                gin.template put<team_t>(
                    dst_ptr, master_token_buffer.get_base_ptr(),
                    master_token_buffer.get_num_bytes<false>(), src_rank_idx);
            }
        }
    }

#if !defined(MOONCAKE_EP_USE_MUSA) && \
    (!defined(__CUDA_ARCH__) || (__CUDA_ARCH__ < 900))
    // On < SM90, warp stores replace TMA bulk stores on the NVLink/LSA bypass
    // path, so tma_store_wait() inside gpu_barrier is a no-op.
    // IbgdaOps::flush() already issues __threadfence_system() before the
    // leading grid sync, while NcclOps skips gin.flush() when kNumScaleoutRanks
    // == 1. Publish every lane's direct peer/global writes at system scope
    // before gpu_barrier signals remote ranks.
    if constexpr (Ops::kIsNccl) {
        __threadfence_system();
    }
#endif

    // Final barrier to ensure data arrival
    comm::gpu_barrier<Ops, kIsScaleupNVLink, 1, kNumRanks, kNumSMs, kNumThreads,
                      kNumQPs, kNumTimeoutCycles, comm::kCombineTag1, true,
                      true, false>(gin, workspace_layout, 0, rank_idx, sm_idx,
                                   thread_idx);
}

template <typename Ops, bool kIsScaleupNVLink, bool kUseExpandedLayout,
          bool kAllowMultipleReduction, int kNumSMs, int kNumWarps,
          int kNumRanks, int kHidden, int kNumMaxTokensPerRank, int kNumExperts,
          int kNumTopk, int kNumQPs, int64_t kNumTimeoutCycles,
          int kNumThreads = kNumWarps * 32>
__global__ void __launch_bounds__(kNumThreads, 1)
    combine(const CombineKernelArgs<Ops> args) {
    combine_kernel_impl<Ops, kIsScaleupNVLink, kUseExpandedLayout,
                        kAllowMultipleReduction, kNumSMs, kNumWarps, kNumRanks,
                        kHidden, kNumMaxTokensPerRank, kNumExperts, kNumTopk,
                        kNumQPs, kNumTimeoutCycles>(args);
}

}  // namespace mooncake::elastic
