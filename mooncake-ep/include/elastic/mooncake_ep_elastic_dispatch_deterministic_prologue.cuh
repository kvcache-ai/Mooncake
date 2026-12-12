// Ported from DeepEP official elastic source.
// Mooncake changes: namespace switched to mooncake::elastic and NCCL GIN
// transport references are replaced with Mooncake Device API adapters.
#pragma once

#include <cooperative_groups.h>

#include <type_traits>

#include <elastic/mooncake_ep_elastic_compiled.cuh>
#include <elastic/mooncake_ep_elastic_launch.cuh>
#include <elastic/mooncake_ep_elastic_math.cuh>
#include <elastic/mooncake_ep_elastic_ptx.cuh>

namespace mooncake::elastic {

struct DispatchDeterministicPrologueKernelArgs {
    topk_idx_t* topk_idx;
    int* rank_count_buffer;
    int* dst_buffer_slot_idx;
    int num_tokens;
    int scaleup_rank_idx;
    ElasticKernelFault fault;
};

static_assert(
    std::is_trivially_copyable<DispatchDeterministicPrologueKernelArgs>::value,
    "DispatchDeterministicPrologueKernelArgs must be trivially copyable");

// Slot preassignment runs in the active scale-up domain.  Hybrid scale-out
// forwarding is handled by the hybrid dispatch kernel.
template <int kNumSMs, int kNumWarps, int kNumScaleupRanks,
          int kNumMaxTokensPerRank, int kNumExperts, int kNumTopk,
          int kNumThreads = kNumWarps * 32>
__device__ __forceinline__ void dispatch_deterministic_prologue_kernel_impl(
    const DispatchDeterministicPrologueKernelArgs& args) {
    const auto fault = resolve_kernel_fault(args.fault);
    topk_idx_t* topk_idx = args.topk_idx;
    int* rank_count_buffer = args.rank_count_buffer;
    int* dst_buffer_slot_idx = args.dst_buffer_slot_idx;
    int num_tokens = args.num_tokens;
    int scaleup_rank_idx = args.scaleup_rank_idx;

    constexpr int kNumExpertsPerRank = kNumExperts / kNumScaleupRanks;
    EP_STATIC_ASSERT(kNumExperts % kNumScaleupRanks == 0,
                     "Invalid number of experts or ranks");

    // Utils
    const auto sm_idx = static_cast<int>(blockIdx.x),
               thread_idx = static_cast<int>(threadIdx.x);
    const auto warp_idx = ptx::get_warp_idx(), lane_idx = ptx::get_lane_idx();
    const auto global_warp_idx = sm_idx * kNumWarps + warp_idx;

    // Token region the current warp is responsible for
    const auto num_tokens_per_warp =
        math::ceil_div(num_tokens, kNumSMs * kNumWarps);
    const auto start_token_idx = global_warp_idx * num_tokens_per_warp;
    const auto end_token_idx =
        min(start_token_idx + num_tokens_per_warp, num_tokens);

    // Group configs
    // NOTES: Group refers to the tokens that each warp handles concurrently
    constexpr int kNumTokensPerGroup = 32 / kNumTopk;
    const auto token_idx_offset = lane_idx / kNumTopk;
    const unsigned token_mask = ((1u << kNumTopk) - 1)
                                << (token_idx_offset * kNumTopk);
    EP_STATIC_ASSERT(kNumTopk <= 32, "Too many top-k");

    // Shared memory for reduction
    // NOTES: Each warp owns separate shared memory region for separate sum.
    extern __shared__ int8_t smem[];
    const auto rank_count_global_psum = math::advance_ptr<int>(smem, 0);
    const auto rank_count_warp_sum = math::advance_ptr<int>(
        rank_count_global_psum,
        (kNumScaleupRanks + warp_idx * kNumScaleupRanks) * sizeof(int));
    const auto rank_count_warp_psum = math::advance_ptr<int>(
        rank_count_warp_sum, kNumWarps * kNumScaleupRanks * sizeof(int));

    // Initialize to zero before reduce
    for (int i = thread_idx; i < kNumScaleupRanks * (1 + 2 * kNumWarps);
         i += kNumThreads)
        reinterpret_cast<int*>(smem)[i] = 0;
    __syncthreads();

    // Util functions
    const auto map_expert_to_rank_idx = [&](const int& expert_idx) {
        const int rank = expert_idx >= 0 ? expert_idx / kNumExpertsPerRank : -1;
        return rank >= 0 && (!fault.state || (fault.active_scaleup_mask &
                                              (uint64_t{1} << rank)))
                   ? rank
                   : -1;
    };
    const auto is_unique = [&](const int& rank_idx) {
        return ((ptx::match(rank_idx) & token_mask) >> lane_idx) == 1;
    };
    const auto count_ones_before = [&](const unsigned& mask,
                                       const int& bit_idx) {
        return __popc(mask & ((1u << bit_idx) - 1));
    };
    const auto get_other_rank_count_warp_sum = [&](const int& other_warp_idx) {
        // NOTES: pass negative num_bytes to advance pointer
        return math::advance_ptr<int>(
            rank_count_warp_sum,
            (other_warp_idx - warp_idx) * kNumScaleupRanks * sizeof(int));
    };

    // Each warp scan the tokens separately
    for (int i = start_token_idx; i < end_token_idx; i += kNumTokensPerGroup) {
        const auto token_idx = i + token_idx_offset;
        const auto is_active_thread =
            lane_idx < kNumTopk * kNumTokensPerGroup and
            token_idx < end_token_idx;
        const int expert_idx =
            is_active_thread
                ? static_cast<int>(__ldg(topk_idx + i * kNumTopk + lane_idx))
                : -1;
        const auto rank_idx = map_expert_to_rank_idx(expert_idx);

        // Avoid duplicate messages to a single rank
        const auto deduped_rank_idx = is_unique(rank_idx) ? rank_idx : -1;
        const auto rank_idx_mask = ptx::match(deduped_rank_idx);

        // Let the one with the largest lane index send the count
        if ((rank_idx_mask >> lane_idx) == 1 and deduped_rank_idx >= 0)
            rank_count_warp_sum[deduped_rank_idx] += __popc(rank_idx_mask);
    }
    __syncthreads();

    // Get block sum and store to global
    for (int rank_idx = thread_idx; rank_idx < kNumScaleupRanks;
         rank_idx += kNumThreads) {
        int rank_count_block_sum = 0;
        for (int i = 0; i < kNumWarps; i++)
            rank_count_block_sum += get_other_rank_count_warp_sum(i)[rank_idx];
        rank_count_buffer[sm_idx * kNumScaleupRanks + rank_idx] =
            rank_count_block_sum;
    }
    cooperative_groups::this_grid().sync();
    if (fault.device_state &&
        ptx::ld_volatile<int>(&fault.device_state->sticky_abort)) {
        return;
    }

    // Get the prefix sum before the current SM
    for (int rank_idx = lane_idx; rank_idx < kNumScaleupRanks; rank_idx += 32) {
        int rank_count = 0;
        for (int i = warp_idx; i < sm_idx; i += kNumWarps)
            rank_count += rank_count_buffer[i * kNumScaleupRanks + rank_idx];
        atomicAdd_block(rank_count_global_psum + rank_idx, rank_count);
    }
    __syncthreads();

    // Get each warp's prefix sum
    for (int rank_idx = lane_idx; rank_idx < kNumScaleupRanks; rank_idx += 32) {
        int rank_count = rank_count_global_psum[rank_idx];
        for (int i = 0; i < warp_idx; i++)
            rank_count += get_other_rank_count_warp_sum(i)[rank_idx];
        rank_count_warp_psum[rank_idx] = rank_count;
    }
    __syncwarp();

    // Each warp scan the tokens separately
    for (int i = start_token_idx; i < end_token_idx; i += kNumTokensPerGroup) {
        const auto token_idx = i + token_idx_offset;
        const auto is_active_thread =
            lane_idx < kNumTopk * kNumTokensPerGroup and
            token_idx < end_token_idx;
        const auto expert_idx =
            is_active_thread
                ? static_cast<int>(__ldg(topk_idx + i * kNumTopk + lane_idx))
                : -1;
        const auto rank_idx = map_expert_to_rank_idx(expert_idx);

        // Avoid duplicate messages to a single rank
        const auto deduped_rank_idx = is_unique(rank_idx) ? rank_idx : -1;
        const auto rank_idx_mask = ptx::match(deduped_rank_idx);

        // Store to target buffer
        const auto stored_dst_slot_idx =
            deduped_rank_idx >= 0
                ? rank_count_warp_psum[deduped_rank_idx] +
                      count_ones_before(rank_idx_mask, lane_idx)
                : -1;
        const auto value =
            stored_dst_slot_idx >= 0
                ? scaleup_rank_idx * kNumMaxTokensPerRank + stored_dst_slot_idx
                : -1;
        if (is_active_thread)
            dst_buffer_slot_idx[i * kNumTopk + lane_idx] = value;

        // Let the one with the largest lane index send the count
        if ((rank_idx_mask >> lane_idx) == 1 and deduped_rank_idx >= 0)
            rank_count_warp_psum[deduped_rank_idx] += __popc(rank_idx_mask);
        __syncwarp();
    }
}

template <int kNumSMs, int kNumWarps, int kNumScaleupRanks,
          int kNumMaxTokensPerRank, int kNumExperts, int kNumTopk,
          int kNumThreads = kNumWarps * 32>
__global__ void __launch_bounds__(kNumThreads, 1)
    dispatch_deterministic_prologue(
        const DispatchDeterministicPrologueKernelArgs args) {
    dispatch_deterministic_prologue_kernel_impl<
        kNumSMs, kNumWarps, kNumScaleupRanks, kNumMaxTokensPerRank, kNumExperts,
        kNumTopk>(args);
}

}  // namespace mooncake::elastic
