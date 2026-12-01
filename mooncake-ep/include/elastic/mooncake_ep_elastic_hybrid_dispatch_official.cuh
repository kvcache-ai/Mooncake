// Ported from DeepEP official elastic source.
// Mooncake changes: namespace switched to mooncake::elastic and NCCL GIN
// transport references are replaced with Mooncake Device API adapters.
#pragma once

#include <type_traits>

#include <elastic/mooncake_ep_elastic_transport.cuh>

#include <elastic/mooncake_ep_elastic_comm.cuh>
#include <elastic/mooncake_ep_elastic_compiled.cuh>
#include <elastic/mooncake_ep_elastic_exception.cuh>
#include <elastic/mooncake_ep_elastic_layout.cuh>
#include <elastic/mooncake_ep_elastic_math.cuh>
#include <elastic/mooncake_ep_elastic_ptx.cuh>

namespace mooncake::elastic {

template <typename Ops>
struct HybridDispatchKernelArgs {
    void* x;
    sf_pack_t* sf;
    topk_idx_t* topk_idx;
    float* topk_weights;
    topk_idx_t* copied_topk_idx;
    int* cumulative_local_expert_recv_stats;
    int* psum_num_recv_tokens_per_scaleup_rank;
    int* psum_num_recv_tokens_per_expert;
    int* dst_buffer_slot_idx;
    int* token_metadata_at_forward;
    int num_tokens;
    int sf_token_stride;
    int sf_hidden_stride;
    // TODO(NCCL): so many params, plans to optimize?
    typename Ops::Context comm_ctx;
    void* buffer;
    void* workspace;
    void* mapped_host_workspace;
    int scaleout_rank_idx;
    int scaleup_rank_idx;
    ElasticKernelFault fault;
};

template <
    typename Ops, bool kDoCPUSync, bool kReuseSlotIndices, int kNumSMs,
    int kNumNotifyWarps, int kNumScaleoutWarps, int kNumForwardWarps,
    int kNumScaleoutRanks, int kNumScaleupRanks, int kNumHiddenBytes,
    int kNumSFPacks, int kNumMaxTokensPerRank, int kNumExperts, int kNumTopk,
    int kExpertAlignment, int kNumQPs, int64_t kNumTimeoutCycles,
    int kNumScaleupRanksPerLane = math::constexpr_ceil_div(kNumScaleupRanks,
                                                           32),
    int kNumChannelsPerSM = kNumScaleoutWarps,
    int kNumChannels = kNumScaleoutWarps * kNumSMs,
    int kNumMaxTokensPerChannel = math::constexpr_ceil_div(kNumMaxTokensPerRank,
                                                           kNumChannels),
    int kScaleoutUpdateInterval = Ops::kScaleoutUpdateInterval,
    int kNumSlotsPerForwardChunk = kScaleoutUpdateInterval,
    int kNumRanks = kNumScaleoutRanks * kNumScaleupRanks,
    int kNumNotifyThreads = kNumNotifyWarps * 32,
    int kNumScaleoutSendThreads = kNumScaleoutWarps * 32,
    int kNumForwardThreads = kNumForwardWarps * 32,
    int kNumThreads = kNumNotifyThreads + kNumScaleoutSendThreads +
                      kNumForwardThreads>
__device__ __forceinline__ void hybrid_dispatch_kernel_impl(
    const HybridDispatchKernelArgs<Ops>& args) {
    static_assert(
        std::is_trivially_copyable<HybridDispatchKernelArgs<Ops>>::value,
        "HybridDispatchKernelArgs must be trivially copyable");

    void* x = args.x;
    sf_pack_t* sf = args.sf;
    topk_idx_t* topk_idx = args.topk_idx;
    float* topk_weights = args.topk_weights;
    topk_idx_t* copied_topk_idx = args.copied_topk_idx;
    int* cumulative_local_expert_recv_stats =
        args.cumulative_local_expert_recv_stats;
    int* psum_num_recv_tokens_per_scaleup_rank =
        args.psum_num_recv_tokens_per_scaleup_rank;
    int* psum_num_recv_tokens_per_expert = args.psum_num_recv_tokens_per_expert;
    int* dst_buffer_slot_idx = args.dst_buffer_slot_idx;
    int* token_metadata_at_forward = args.token_metadata_at_forward;
    const int num_tokens = args.num_tokens;
    const int sf_token_stride = args.sf_token_stride;
    const int sf_hidden_stride = args.sf_hidden_stride;
    const typename Ops::Context& comm_ctx = args.comm_ctx;
    void* buffer = args.buffer;
    void* workspace = args.workspace;
    void* mapped_host_workspace = args.mapped_host_workspace;
    const int scaleout_rank_idx = args.scaleout_rank_idx;
    const int scaleup_rank_idx = args.scaleup_rank_idx;

    constexpr int kNumExpertsPerRank = kNumExperts / kNumRanks;
    constexpr int kNumExpertsPerScaleout = kNumExperts / kNumScaleoutRanks;
    EP_STATIC_ASSERT(kNumExperts % kNumScaleupRanks == 0,
                     "Invalid number of experts or ranks");
    EP_STATIC_ASSERT(kNumNotifyWarps % 4 == 0, "Invalid warpgroup size");
    EP_STATIC_ASSERT(kNumScaleoutWarps == kNumForwardWarps,
                     "Invalid warp size");

    // Utils
    // NOTES: a warp is a channel (different channels may share QPs)
    const auto sm_idx = static_cast<int>(blockIdx.x),
               thread_idx = static_cast<int>(threadIdx.x);
    const auto warp_idx = ptx::get_warp_idx(), lane_idx = ptx::get_lane_idx();
    const auto rank_idx =
        scaleout_rank_idx * kNumScaleupRanks + scaleup_rank_idx;

    // Workspaces
    const auto workspace_layout = layout::WorkspaceLayout(
        workspace, kNumScaleoutRanks, kNumScaleupRanks, kNumExperts);
    const auto host_workspace_layout =
        layout::WorkspaceLayout(mapped_host_workspace, kNumScaleoutRanks,
                                kNumScaleupRanks, kNumExperts);

    // The kernel uses a fixed space of dynamic shared memory (no static shared
    // memory)
    extern __shared__ __align__(ptx::kNumTMAAlignBytes) int8_t smem[];
    constexpr int kNumSmemBytesForNotify =
        kNumNotifyThreads > 0
            ? math::constexpr_align(kNumRanks + kNumExperts + 1,
                                    kNumNotifyThreads) *
                  sizeof(int)
            : 0;
    EP_STATIC_ASSERT(kNumSmemBytesForNotify % ptx::kNumTMAAlignBytes == 0,
                     "Invalid TMA alignment");

    // Named barrier indices
    constexpr int kNotifyBarrierIndex = 1;

    // Mooncake Gin handle
    // Each warp is a channel
    const auto [qp_idx, sharing_mode] =
        comm::get_qp_mode<kNumSMs, kNumQPs, kNumChannelsPerSM,
                          (kNumNotifyWarps > 0)>(
            sm_idx, (warp_idx - kNumNotifyWarps) % kNumChannelsPerSM,
            warp_idx < kNumNotifyWarps);
    const auto gin =
        Ops(comm_ctx, qp_idx, sharing_mode, kNumQPs, scaleout_rank_idx,
            scaleup_rank_idx, kNumScaleupRanks, kNumRanks);

    // Global parallel barriers for scale-out subteam and scale-up subteam
    if (comm::gpu_barrier<Ops, true, kNumScaleoutRanks, kNumScaleupRanks,
                          kNumSMs, kNumThreads, kNumQPs, kNumTimeoutCycles,
                          comm::kHybridDispatchTag0, false, false, true>(
            gin, workspace_layout, scaleout_rank_idx, scaleup_rank_idx, sm_idx,
            thread_idx, args.fault))
        return;

    // The golden layout during the whole process for both scale-out and forward
    // warps
    const auto token_layout = layout::TokenLayout(
        kNumHiddenBytes, kNumSFPacks * sizeof(sf_pack_t), kNumTopk, true);
    const auto tma_buffer =
        layout::BufferLayout<true>(
            token_layout, kNumScaleoutWarps + kNumForwardWarps, 1,
            math::advance_ptr<int>(smem, kNumSmemBytesForNotify))
            .get_rank_buffer(warp_idx - kNumNotifyWarps)
            .get_token_buffer(0);

    // All the buffers
    auto scaleup_buffer = layout::BufferLayout<false>(
        token_layout, kNumScaleupRanks,
        kNumScaleoutRanks * kNumMaxTokensPerRank, buffer);
    auto scaleout_send_buffer =
        layout::BufferLayout<false>(token_layout, 1, kNumMaxTokensPerRank,
                                    scaleup_buffer.get_buffer_end_ptr());
    auto scaleout_recv_buffer = layout::BufferLayout<false>(
        token_layout, kNumScaleoutRanks, kNumChannels * kNumMaxTokensPerChannel,
        scaleout_send_buffer.get_buffer_end_ptr());

    // Init TMA for scale-out and forward warps
    ptx::arrival_phase phase = 0;
    const auto mbarrier_ptr = tma_buffer.get_mbarrier_ptr();
    if (warp_idx >= kNumNotifyWarps and ptx::elect_one_sync())
        ptx::mbarrier_init_with_fence(mbarrier_ptr, 1);
    __syncwarp();

    // Different warp roles
    if (warp_idx < kNumNotifyWarps) {
        // Assign shared memory
        constexpr int kNumAlignedElems = kNumSmemBytesForNotify / sizeof(int);
        const auto rank_expert_count = math::advance_ptr<int>(smem, 0);

        // Clean initial counts
        // NOTES: if you want to change the order of different warp roles,
        // please take care of the `thread_idx`
        int *rank_count = rank_expert_count,
            *expert_count = rank_expert_count + kNumRanks;
#pragma unroll
        for (int i = 0; i < kNumAlignedElems / kNumNotifyThreads; ++i)
            rank_expert_count[i * kNumNotifyThreads + thread_idx] = 0;
        ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);

        // Atomic add on shared memory
        EP_STATIC_ASSERT(kNumTopk <= 32, "Insufficient lanes");
        const auto global_warp_idx = sm_idx * kNumNotifyWarps + warp_idx;
        for (int i = global_warp_idx; i < num_tokens;
             i += kNumNotifyWarps * kNumSMs) {
            // Expert choice can not be redundant
            // NOTES: no assertions here as they are expensive
            auto dst_expert_idx = lane_idx < kNumTopk
                                      ? static_cast<int>(__ldg(
                                            topk_idx + i * kNumTopk + lane_idx))
                                      : -1;
            if (dst_expert_idx >= 0) {
                const int dst = dst_expert_idx / kNumExpertsPerRank;
                if (!(args.fault.active_so_mask &
                      (uint64_t{1} << (dst / kNumScaleupRanks))) ||
                    !(args.fault.active_su_mask &
                      (uint64_t{1} << (dst % kNumScaleupRanks))))
                    dst_expert_idx = -1;
            }
            if (dst_expert_idx >= 0)
                atomicAdd_block(expert_count + dst_expert_idx, 1);

            // Rank choice should do deduplication here
            const auto dst_rank_idx =
                dst_expert_idx >= 0 ? dst_expert_idx / kNumExpertsPerRank : -1;
            if (ptx::deduplicate(dst_rank_idx, lane_idx) and dst_rank_idx >= 0)
                atomicAdd_block(rank_count + dst_rank_idx, 1);
        }
        ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);

// Do full-grid reduction
#pragma unroll
        for (int i = thread_idx; i < kNumRanks + kNumExperts;
             i += kNumNotifyThreads) {
            const int64_t counter = (1ll << 32ll) | rank_expert_count[i];
            ptx::red_add(
                workspace_layout.get_notify_reduction_workspace_ptr() + i,
                counter);
        }

        // Do the remaining work by SM 0
        if (sm_idx == 0) {
            const auto notify_aborted = [&]() {
                if (!args.fault.state) return false;
                if (thread_idx == 0)
                    rank_expert_count[kNumRanks + kNumExperts] =
                        comm::aborted(args.fault);
                asm volatile("" ::: "memory");
                ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);
                asm volatile("" ::: "memory");
                const bool stop =
                    rank_expert_count[kNumRanks + kNumExperts] != 0;
                asm volatile("" ::: "memory");
                ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);
                asm volatile("" ::: "memory");
                return stop;
            };
            {
// Reduce all SM's count
// Wait all SMs' arrival
#pragma unroll
            for (int i = thread_idx; i < kNumRanks + kNumExperts;
                 i += kNumNotifyThreads) {
                comm::timeout_while_abortable<
                    kNumTimeoutCycles>(args.fault, [=](const bool&
                                                           is_last_check) {
                    const auto status = ptx::ld_volatile<int64_t>(
                        workspace_layout.get_notify_reduction_workspace_ptr() +
                        i);
                    if ((status >> 32) == kNumSMs) {
                        // Encode and write into the send buffer
                        workspace_layout
                            .get_scaleout_rank_expert_count_ptr<true>()[i] =
                            math::encode_decode_positive<int>(status &
                                                              0xffffffffll);

                        // Clean for the next usage
                        workspace_layout
                            .get_notify_reduction_workspace_ptr()[i] = 0;
                        return true;
                    }

                    if (is_last_check) {
                        printf(
                            "DeepEP hybrid notify (GPU reduction) timeout, "
                            "scale-out: %d/%d, scale-up: %d/%d, "
                            "thread: %d, status: %d | %d, expected: %d\n",
                            scaleout_rank_idx, kNumScaleoutRanks,
                            scaleup_rank_idx, kNumScaleupRanks, thread_idx,
                            static_cast<int>(status >> 32),
                            static_cast<int>(status & 0xffffffff), kNumSMs);
                    }
                    return false;
                });
            }
            // The reduction stores are ordinary C++ accesses, so also make
            // the named barrier visible to the compiler as a memory
            // boundary.
            asm volatile("" ::: "memory");
            ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);
            asm volatile("" ::: "memory");
            if (notify_aborted()) goto notify_done;

            // Issue scaleout writes to peers
            EP_STATIC_ASSERT(
                kReuseSlotIndices or kNumScaleoutRanks <= kNumNotifyThreads,
                "kNumScaleoutRanks must be less than kNumNotifyThreads");
            if constexpr (Ops::kIsNccl) {
                if (args.fault.active_so_mask &
                    (uint64_t{1} << scaleout_rank_idx)) {
                    auto* rank_dst =
                        workspace_layout.get_scaleout_rank_count_ptr<false>(
                            scaleout_rank_idx);
                    auto* rank_src =
                        workspace_layout.get_scaleout_rank_count_ptr<true>(
                            scaleout_rank_idx);
                    auto* expert_dst =
                        workspace_layout.get_scaleout_expert_count_ptr<false>(
                            scaleout_rank_idx);
                    auto* expert_src =
                        workspace_layout.get_scaleout_expert_count_ptr<true>(
                            scaleout_rank_idx);
                    for (int i = thread_idx; i < kNumScaleupRanks;
                         i += kNumNotifyThreads)
                        ptx::st_release_gpu(
                            rank_dst + i, ptx::ld_volatile<int>(rank_src + i));
                    for (int i = thread_idx; i < kNumExpertsPerScaleout;
                         i += kNumNotifyThreads)
                        ptx::st_release_gpu(
                            expert_dst + i,
                            ptx::ld_volatile<int>(expert_src + i));
                }
            }
            if (thread_idx < kNumScaleoutRanks &&
                (args.fault.active_so_mask & (uint64_t{1} << thread_idx))) {
                const auto dst_scaleout_rank_idx = thread_idx;
                auto* rank_dst =
                    workspace_layout.get_scaleout_rank_count_ptr<false>(
                        scaleout_rank_idx);
                auto* rank_src =
                    workspace_layout.get_scaleout_rank_count_ptr<true>(
                        dst_scaleout_rank_idx);
                auto* expert_dst =
                    workspace_layout.get_scaleout_expert_count_ptr<false>(
                        scaleout_rank_idx);
                auto* expert_src =
                    workspace_layout.get_scaleout_expert_count_ptr<true>(
                        dst_scaleout_rank_idx);
                if constexpr (Ops::kIsNccl) {
                    if (dst_scaleout_rank_idx != scaleout_rank_idx) {
                        gin.template put<transport::ScaleoutTeam>(
                            rank_dst, rank_src, kNumScaleupRanks * sizeof(int),
                            dst_scaleout_rank_idx,
                            kNumExpertsPerScaleout > 0 ? Ops::kAggregateRequests
                                                       : 0);
                        gin.template put<transport::ScaleoutTeam>(
                            expert_dst, expert_src,
                            kNumExpertsPerScaleout * sizeof(int),
                            dst_scaleout_rank_idx, 0);
                    }
                } else {
                    gin.template put<transport::ScaleoutTeam>(
                        rank_dst, rank_src, kNumScaleupRanks * sizeof(int),
                        dst_scaleout_rank_idx, Ops::kAggregateRequests);
                    gin.template put<transport::ScaleoutTeam>(
                        expert_dst, expert_src,
                        kNumExpertsPerScaleout * sizeof(int),
                        dst_scaleout_rank_idx);
                }
            }
            __syncwarp();

            // Util functions to get metadata from scale-out peers
            // NOTES: this is correct as RDMA operations has a minimum write
            // granularity of 1024 bytes (a whole integer write is atomic)
            const auto recv_and_reduce = [&](const auto& get_ptr_func,
                                             const bool& is_expert_reduction =
                                                 false) -> int {
                int count = 0;
#pragma unroll
                for (int j = 0; j < kNumScaleoutRanks; ++j) {
                    if (!(args.fault.active_so_mask & (uint64_t{1} << j)))
                        continue;
                    const auto ptr = get_ptr_func(j);
                    int decoded = 0;
                    const bool ready =
                        comm::timeout_while_abortable<kNumTimeoutCycles>(
                            args.fault,
                            [&](const bool& is_last_check) {
                                decoded = math::encode_decode_positive(
                                    ptx::ld_acquire_sys<int>(ptr));
                                if (math::is_decoded_positive_ready(decoded))
                                    return true;

                                if (is_last_check) {
                                    printf(
                                        "DeepEP hybrid notify (scale-out %s "
                                        "reduction) "
                                        "timeout, "
                                        "scale-out: %d, scale-up: %d, "
                                        "thread: %d, wait scale-out: %d, "
                                        "decoded: %d\n",
                                        is_expert_reduction ? "expert" : "rank",
                                        scaleout_rank_idx, scaleup_rank_idx,
                                        thread_idx, j, decoded);
                                }
                                return false;
                            },
                            comm::FailedTeam::kScaleout, j);
                    if (!ready) return count;

                    // Add and clean for next usages
                    count += decoded, *ptr = 0;
                }
                return count;
            };

// Write into all scale-up peers' rank-level counters
#pragma unroll
            for (int i = thread_idx; i < kNumScaleupRanks;
                 i += kNumNotifyThreads) {
                if (!(args.fault.active_su_mask & (uint64_t{1} << i))) continue;
                // Wait scale-out arrival and reduce
                const auto count =
                    recv_and_reduce([=](const int& scaleout_peer_idx) {
                        return workspace_layout
                            .get_scaleout_rank_count_ptr<false>(
                                scaleout_peer_idx, i);
                    });

                // Write into the remote scale-up peer
                const int64_t counter =
                    (static_cast<int64_t>(kNumScaleupRanks) << 32ll) | count;
                if (!comm::aborted(args.fault))
                    gin.template put_value<transport::ScaleupTeam>(
                        workspace_layout.get_scaleup_rank_count_ptr<false>() +
                            scaleup_rank_idx,
                        counter, i);
            }
            __syncwarp();

// Atomic add into all scale-up peers' expert-level counters
#pragma unroll
            for (int i = thread_idx; i < kNumExpertsPerScaleout;
                 i += kNumNotifyThreads) {
                if (!(args.fault.active_su_mask &
                      (uint64_t{1} << (i / kNumExpertsPerRank))))
                    continue;
                // Wait scale-out arrival and reduce
                const auto count = recv_and_reduce(
                    [=](const int& scaleout_peer_idx) {
                        return workspace_layout
                            .get_scaleout_expert_count_ptr<false>(
                                scaleout_peer_idx, i);
                    },
                    true);

                // Write into the remote scale-up peer
                const int64_t counter = (1ll << 32ll) | count;
                const auto dst_scaleup_rank_idx = i / kNumExpertsPerRank;
                const auto expert_idx_in_dst_rank = i % kNumExpertsPerRank;
                if (!comm::aborted(args.fault))
                    gin.template red_add_rel<transport::ScaleupTeam>(
                        workspace_layout.get_scaleup_expert_count_ptr<false>() +
                            expert_idx_in_dst_rank,
                        counter, dst_scaleup_rank_idx);
            }
            if constexpr (Ops::kIsNccl) {
                if (thread_idx < kNumScaleoutRanks &&
                    thread_idx != scaleout_rank_idx &&
                    (args.fault.active_so_mask & (uint64_t{1} << thread_idx))) {
                    gin.wait_flush_peer(args.fault, thread_idx);
                }
            }
            // There are shared memory reads above, a barrier is necessary
            ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);
            if (notify_aborted()) goto notify_done;

            // NOTES: from now on, the `rank` and `expert`s size change into
            // the local size
            expert_count = rank_expert_count + kNumScaleupRanks;

            // Wait local counters to be ready
            // NOTES: here we only care the prefix sum by scale-up peers
            // (used for later epilogue), not all ranks
            EP_STATIC_ASSERT(
                kNumNotifyWarps == 0 or kNumScaleupRanks + kNumExpertsPerRank <=
                                            kNumNotifyWarps * 32,
                "Insufficient notify threads");
            const bool inactive_source =
                thread_idx < kNumScaleupRanks &&
                !(args.fault.active_su_mask & (uint64_t{1} << thread_idx));
            if (inactive_source) rank_expert_count[thread_idx] = 0;
            comm::timeout_while_abortable<kNumTimeoutCycles>(
                args.fault,
                thread_idx < kNumScaleupRanks + kNumExpertsPerRank &&
                    !inactive_source,
                [&](const bool& is_last_check) {
                    const auto status = ptx::ld_volatile<int64_t>(
                        workspace_layout
                            .get_scaleup_rank_expert_count_ptr<false>() +
                        thread_idx);
                    const int expected =
                        thread_idx < kNumScaleupRanks
                            ? kNumScaleupRanks
                            : __popc(static_cast<unsigned>(
                                  args.fault.active_su_mask)) +
                                  __popc(static_cast<unsigned>(
                                      args.fault.active_su_mask >> 32));
                    if ((status >> 32ull) == expected) {
                        // Clean GPU workspace and write into host workspace
                        const auto count =
                            static_cast<int>(status & 0xffffffffll);
                        const auto aligned_count = math::align<int>(
                            count, thread_idx < kNumScaleupRanks
                                       ? 1
                                       : kExpertAlignment);

                        workspace_layout.get_scaleup_rank_expert_count_ptr<
                            false>()[thread_idx] = 0;
                        if constexpr (kDoCPUSync) {
                            host_workspace_layout
                                .get_scaleup_rank_expert_count_ptr<
                                    false>()[thread_idx] =
                                math::encode_decode_positive(aligned_count);
                        }

                        // Update statistics counters
                        if (cumulative_local_expert_recv_stats != nullptr and
                            thread_idx >= kNumScaleupRanks)
                            atomicAdd(cumulative_local_expert_recv_stats +
                                          (thread_idx - kNumScaleupRanks),
                                      count);

                        // Save for later prefix sum calculation
                        rank_expert_count[thread_idx] = aligned_count;
                        return true;
                    }

                    if (is_last_check) {
                        printf(
                            "DeepEP hybrid notify (scale-up reduction) "
                            "timeout,"
                            "scale-out: %d/%d, scale-up: %d/%d, "
                            "thread: %d, status: %d | %d, expected: %d\n",
                            scaleout_rank_idx, kNumScaleoutRanks,
                            scaleup_rank_idx, kNumScaleupRanks, thread_idx,
                            static_cast<int>(status >> 32),
                            static_cast<int>(status & 0xffffffff),
                            kNumScaleupRanks);
                    }
                    return false;
                },
                comm::FailedTeam::kScaleup,
                thread_idx < kNumScaleupRanks ? thread_idx : -1);
            ptx::named_barrier<kNumNotifyThreads>(kNotifyBarrierIndex);
            if (notify_aborted()) goto notify_done;

            // Do prefix sum by the warps of the first SM
            // NOTES: we may have fast implementation with `cub::BlockScan`, but
            // it is too heavy to use
            const auto do_psum = [=](const int* count, int* out, const int n,
                                     const int is_exclusive) {
                int psum = 0;
#pragma unroll
                for (int i = 0; i < math::ceil_div(n + is_exclusive, 32); ++i) {
                    const auto idx = i * 32 + lane_idx;
                    const auto mem_idx = idx - is_exclusive;
                    const auto value =
                        (0 <= mem_idx and mem_idx < n) ? count[mem_idx] : 0;
                    const auto sum =
                        psum + ptx::warp_inclusive_sum(value, lane_idx);

                    // Store into global memory
                    if (idx < n + is_exclusive) out[idx] = sum;

                    // Update `psum` by using the last lane's value
                    psum = ptx::exchange(sum, 31);
                }
            };
            if (warp_idx == 0) {
                // Inclusive prefix sum
                do_psum(rank_count, psum_num_recv_tokens_per_scaleup_rank,
                        kNumScaleupRanks, 0);
            } else if (warp_idx == 1) {
                // Exclusive prefix sum for later expanding
                do_psum(expert_count, psum_num_recv_tokens_per_expert,
                        kNumExpertsPerRank, 1);
            }
            }
        notify_done:;
        }
    } else if (warp_idx < kNumNotifyWarps + kNumScaleoutWarps) {
        const int scaleout_warp_idx = warp_idx - kNumNotifyWarps;
        const int channel_idx = sm_idx * kNumChannelsPerSM + scaleout_warp_idx;
        scaleout_recv_buffer =
            scaleout_recv_buffer.get_rank_buffer(scaleout_rank_idx);
        scaleout_recv_buffer =
            scaleout_recv_buffer.get_channel_buffer<kNumMaxTokensPerChannel>(
                channel_idx);

        // Channel metadata maintenance
        EP_STATIC_ASSERT(kNumScaleoutRanks <= 32,
                         "Invalid number of scale-out ranks");
        int stored_scaleout_tail = 0, stored_old_scaleout_tail = 0;
        uint32_t sent_remote_put_mask = 0;
        const auto update_scaleout_tail = [&](const bool& finish_flag = false) {
            if (lane_idx < kNumScaleoutRanks and
                (args.fault.active_so_mask & (uint64_t{1} << lane_idx)) and
                !comm::aborted(args.fault) and
                (stored_scaleout_tail >=
                     stored_old_scaleout_tail + kScaleoutUpdateInterval or
                 finish_flag)) {
                const auto signaled_tail = math::pack2<int, int64_t>(
                    finish_flag, stored_scaleout_tail);
                const auto ptr =
                    workspace_layout.get_scaleout_channel_signaled_tail_ptr(
                        channel_idx, scaleout_rank_idx);
                const auto old_signaled_tail =
                    math::pack2<int, int64_t>(0, stored_old_scaleout_tail);

                // NOTES: the "release" scope will be `sys` for the local rank
                // (we may involve NVLink so not `gpu`) For RDMA requests,
                // "release" is ensured by "atomic"
                if constexpr (Ops::kIsNccl) {
                    gin.template red_add_rel<transport::ScaleoutTeam>(
                        ptr, signaled_tail - old_signaled_tail, lane_idx);
                } else {
                    gin.template publish_tail<transport::ScaleoutTeam>(
                        ptr, channel_idx, signaled_tail,
                        signaled_tail - old_signaled_tail, lane_idx,
                        transport::kRedAddReleaseLowWordLast);
                }
                stored_old_scaleout_tail = stored_scaleout_tail;
            }
            __syncwarp();
        };

        // Preload next token
        const auto preload_next_token = [&](const int& token_idx) {
            if (token_idx >= num_tokens) return;

            // Issue TMA load
            const auto token_i64_idx = static_cast<int64_t>(token_idx);
            if (ptx::elect_one_sync()) {
                ptx::tma_load_1d(
                    tma_buffer.get_hidden_ptr(),
                    math::advance_ptr(x, token_i64_idx * kNumHiddenBytes),
                    mbarrier_ptr, kNumHiddenBytes);
            }
            __syncwarp();

            // Issue SF `cp.async`
            if constexpr (kNumSFPacks > 0) {
                EP_STATIC_ASSERT(sizeof(sf_pack_t) % 4 == 0,
                                 "Unaligned SF element type");
                const auto gmem_src_ptr = math::advance_ptr<sf_pack_t>(
                    sf, token_i64_idx * sf_token_stride * sizeof(sf_pack_t));
                const auto smem_dst_ptr = tma_buffer.get_sf_ptr();

                constexpr auto kNumFullIters = kNumSFPacks / 32;
#pragma unroll
                for (int k = 0; k < kNumFullIters; ++k) {
                    ptx::cp_async_ca(
                        gmem_src_ptr + (k * 32 + lane_idx) * sf_hidden_stride,
                        smem_dst_ptr + k * 32 + lane_idx);
                }
                if (kNumFullIters * 32 + lane_idx < kNumSFPacks) {
                    ptx::cp_async_ca(
                        gmem_src_ptr +
                            (kNumFullIters * 32 + lane_idx) * sf_hidden_stride,
                        smem_dst_ptr + kNumFullIters * 32 + lane_idx);
                }
                ptx::cp_async_mbarrier_arrive(mbarrier_ptr);
                __syncwarp();
            }
        };

        // Iterate all tokens
        preload_next_token(channel_idx);
        for (int token_idx = channel_idx; token_idx < num_tokens;
             token_idx += kNumChannels) {
            // Load top-k indices and weights
            EP_STATIC_ASSERT(kNumTopk <= 32,
                             "Insufficient lanes for loading top-k indices");
            int stored_dst_scaleout_rank_idx = -1;
            if (lane_idx < kNumTopk) {
                const auto uncasted_dst_expert_idx =
                    __ldg(topk_idx + token_idx * kNumTopk + lane_idx);
                auto dst_expert_idx = static_cast<int>(uncasted_dst_expert_idx);
                if (dst_expert_idx >= 0) {
                    const int dst = dst_expert_idx / kNumExpertsPerRank;
                    if (!(args.fault.active_so_mask &
                          (uint64_t{1} << (dst / kNumScaleupRanks))) ||
                        !(args.fault.active_su_mask &
                          (uint64_t{1} << (dst % kNumScaleupRanks))))
                        dst_expert_idx = -1;
                }
                stored_dst_scaleout_rank_idx =
                    dst_expert_idx >= 0
                        ? dst_expert_idx / kNumExpertsPerScaleout
                        : -1;
                tma_buffer.get_topk_idx_ptr()[lane_idx] = dst_expert_idx;
                if (topk_weights != nullptr)
                    tma_buffer.get_topk_weights_ptr()[lane_idx] =
                        __ldg(topk_weights + token_idx * kNumTopk + lane_idx);
                if (copied_topk_idx != nullptr)
                    copied_topk_idx[token_idx * kNumTopk + lane_idx] =
                        uncasted_dst_expert_idx;
            }
            __syncwarp();

            // Add source metadata (rank index and token index)
            if (ptx::elect_one_sync())
                *tma_buffer.get_src_token_global_idx_ptr() =
                    rank_idx * kNumMaxTokensPerRank + token_idx;
            ptx::tma_store_fence();
            __syncwarp();

            // Deduplicate ranks and assign slots
            int stored_dst_slot_idx = -1;
            const auto stored_old_slot_idx = ptx::exchange(
                stored_scaleout_tail, stored_dst_scaleout_rank_idx >= 0
                                          ? stored_dst_scaleout_rank_idx
                                          : 0);
            if (ptx::deduplicate(stored_dst_scaleout_rank_idx, lane_idx) and
                stored_dst_scaleout_rank_idx >= 0)
                stored_dst_slot_idx = stored_old_slot_idx;

            // Update scale-out tail
            const auto scaleout_rank_mask =
                ptx::reduce_or(stored_dst_scaleout_rank_idx >= 0
                                   ? (1u << stored_dst_scaleout_rank_idx)
                                   : 0u);
            stored_scaleout_tail += (scaleout_rank_mask >> lane_idx) & 1;

            // Wait TMA arrival and issue the TMA store into send buffer
            if (ptx::elect_one_sync()) {
                ptx::mbarrier_arrive_and_set_tx(mbarrier_ptr, kNumHiddenBytes);
                ptx::mbarrier_wait_and_flip_phase(mbarrier_ptr, phase);

                // So if no ranks will go by RDMA, we skip the send buffer
                // stores
                if (scaleout_rank_mask & ~(1u << scaleout_rank_idx)) {
                    ptx::tma_store_1d(
                        scaleout_send_buffer.get_token_buffer(token_idx)
                            .get_base_ptr(),
                        tma_buffer.get_base_ptr(),
                        tma_buffer.get_num_bytes<false>());
                }
            }
            __syncwarp();

            // Local rank can be bypassed
            if (stored_dst_slot_idx >= 0 and
                stored_dst_scaleout_rank_idx == scaleout_rank_idx) {
                ptx::tma_store_1d(
                    scaleout_recv_buffer.get_token_buffer(stored_dst_slot_idx)
                        .get_base_ptr(),
                    tma_buffer.get_base_ptr(),
                    tma_buffer.get_num_bytes<false>());
            }
            ptx::tma_store_commit();
            ptx::tma_store_wait();
            __syncwarp();

            // Preload the next token (overlapping with the IBGDA issues)
            preload_next_token(token_idx + kNumChannels);

            // Issue IBGDA requests
            if (stored_dst_slot_idx >= 0 and
                stored_dst_scaleout_rank_idx != scaleout_rank_idx) {
                auto* dst =
                    scaleout_recv_buffer.get_token_buffer(stored_dst_slot_idx)
                        .get_base_ptr();
                auto* src = scaleout_send_buffer.get_token_buffer(token_idx)
                                .get_base_ptr();
                gin.template put<transport::ScaleoutTeam>(
                    dst, src, tma_buffer.get_num_bytes<false>(),
                    stored_dst_scaleout_rank_idx, Ops::kAggregateRequests);
                if constexpr (Ops::kIsNccl) {
                    sent_remote_put_mask |= 1u << stored_dst_scaleout_rank_idx;
                }
            }
            __syncwarp();

            // Issue scale-out tail update
            if constexpr (Ops::kIsNccl)
                sent_remote_put_mask = ptx::reduce_or(sent_remote_put_mask);
            update_scaleout_tail();
        }

        // Flush unflushed tails
        update_scaleout_tail(true);
        if constexpr (Ops::kIsNccl) {
            if (lane_idx < kNumScaleoutRanks && lane_idx != scaleout_rank_idx &&
                (args.fault.active_so_mask & (uint64_t{1} << lane_idx)) &&
                (sent_remote_put_mask & (1u << lane_idx))) {
                gin.wait_flush_peer(args.fault, lane_idx);
            }
            __syncwarp();
        }
    } else {
        const int forward_warp_idx =
            warp_idx - (kNumNotifyWarps + kNumScaleoutWarps);
        const int channel_idx = sm_idx * kNumChannelsPerSM + forward_warp_idx;
        scaleout_recv_buffer =
            scaleout_recv_buffer.get_channel_buffer<kNumMaxTokensPerChannel>(
                channel_idx);
        scaleup_buffer = scaleup_buffer.get_rank_buffer(scaleup_rank_idx);

        // Shape of `token_metadata_at_forward`: `[kNumChannels,
        // kNumScaleoutRanks * kNumMaxTokensPerChannel + 1,
        // kNumForwardMetadataDims]`
        constexpr int kNumForwardMetadataDims = 2 + kNumTopk * 2;
        token_metadata_at_forward +=
            channel_idx * ((kNumScaleoutRanks * kNumMaxTokensPerChannel + 1) *
                           kNumForwardMetadataDims);

        // Shape of `dst_buffer_slot_idx`: `[kNumChannels, kNumScaleoutRanks,
        // kNumMaxTokensPerChannel, kNumTopk]`
        dst_buffer_slot_idx +=
            channel_idx *
            (kNumScaleoutRanks * kNumMaxTokensPerChannel * kNumTopk);

        // Transform linked list index
        const auto transform_linked_list_idx = [=](const int& idx) {
            constexpr int kNumTokensInLinkedList =
                kNumMaxTokensPerChannel * kNumScaleoutRanks + 1;
            return channel_idx * (kNumTokensInLinkedList * kNumScaleupRanks) +
                   idx * kNumScaleupRanks + scaleup_rank_idx;
        };

        // Forward tokens from scale-out ranks
        EP_STATIC_ASSERT(kNumScaleoutRanks <= 32, "Too many scale-out ranks");
        int num_tokens_processed = 0;
        int stored_scaleout_old_tail_idx = 0;
        int stored_scaleup_send_counters[kNumScaleupRanksPerLane] = {};
        int stored_finish_flag =
            lane_idx >= kNumScaleoutRanks ||
            !(args.fault.active_so_mask & (uint64_t{1} << lane_idx));
        int stored_scaleout_tail_idx = 0;
        int recv_scaleout_rank_idx = channel_idx % kNumScaleoutRanks;
        uint32_t wip_mask;
        while ((wip_mask = ptx::gather(stored_scaleout_tail_idx >
                                           stored_scaleout_old_tail_idx or
                                       stored_finish_flag == 0))) {
            // Pick next rank in round-robin
            const auto offset =
                (recv_scaleout_rank_idx + 1) % kNumScaleoutRanks;
            const auto hi_mask = (wip_mask >> offset) << offset;
            recv_scaleout_rank_idx =
                hi_mask ? ptx::ffs(hi_mask) : ptx::ffs(wip_mask);

            // Wait for this rank to have data (or finish)
            const auto check_ready = [&](const bool& is_last_check) {
                const uint32_t arrived_or_finished =
                    stored_scaleout_tail_idx > stored_scaleout_old_tail_idx or
                    stored_finish_flag > 0;
                if (ptx::exchange(arrived_or_finished, recv_scaleout_rank_idx))
                    return true;

                // Timeout
                if (is_last_check) {
                    if (lane_idx < kNumScaleoutRanks) {
                        printf(
                            "DeepEP hybrid dispatch (forwarding) timeout, "
                            "scale-out: %d, scale-up: %d, "
                            "channel: %d, lane: %d, old scale-out tail: "
                            "%d, "
                            "scale-out tail: (%d, %d)\n",
                            scaleout_rank_idx, scaleup_rank_idx, channel_idx,
                            lane_idx, stored_scaleout_old_tail_idx,
                            stored_finish_flag, stored_scaleout_tail_idx);
                    }
                    return false;
                }

                // Read new signaled tails
                if (lane_idx < kNumScaleoutRanks &&
                    (args.fault.active_so_mask & (uint64_t{1} << lane_idx))) {
                    const auto signaled_tail =
                        gin.template read_completion_tail<
                            transport::ScaleoutTeam>(
                            workspace_layout
                                .get_scaleout_channel_signaled_tail_ptr(
                                    channel_idx, lane_idx),
                            channel_idx, lane_idx);
                    math::unpack2<int, int64_t>(signaled_tail,
                                                stored_finish_flag,
                                                stored_scaleout_tail_idx);
                }
                __syncwarp();
                return false;
            };
            const bool ready = comm::timeout_while_warp<kNumTimeoutCycles>(
                args.fault, check_ready, comm::FailedTeam::kScaleout,
                recv_scaleout_rank_idx);
            if (!ready) break;

            // Process one chunk from the current rank
            const auto start_slot_idx = ptx::exchange(
                stored_scaleout_old_tail_idx, recv_scaleout_rank_idx);
            const auto end_slot_idx = std::min(
                ptx::exchange(stored_scaleout_tail_idx, recv_scaleout_rank_idx),
                start_slot_idx + kNumSlotsPerForwardChunk);
            if (lane_idx == recv_scaleout_rank_idx)
                stored_scaleout_old_tail_idx = end_slot_idx;

            const auto recv_buffer =
                scaleout_recv_buffer.get_rank_buffer(recv_scaleout_rank_idx);
            for (int slot_idx = start_slot_idx; slot_idx < end_slot_idx;
                 ++slot_idx) {
                const auto token_buffer =
                    recv_buffer.get_token_buffer(slot_idx);

                // Wait TMA arrival
                ptx::tma_store_wait();
                __syncwarp();

                // TMA load into shared memory
                if (ptx::elect_one_sync()) {
                    ptx::tma_load_1d(tma_buffer.get_base_ptr(),
                                     token_buffer.get_base_ptr(), mbarrier_ptr,
                                     token_layout.get_num_bytes<false>());
                    ptx::mbarrier_arrive_and_set_tx(
                        mbarrier_ptr, token_layout.get_num_bytes<false>());
                    ptx::mbarrier_wait_and_flip_phase(mbarrier_ptr, phase);
                }
                __syncwarp();

                // Read top-k indices
                EP_STATIC_ASSERT(kNumTopk <= 32, "Too many top-k selections");
                int stored_dst_scaleup_rank_idx = -1;
                auto dst_expert_idx =
                    lane_idx < kNumTopk
                        ? tma_buffer.get_topk_idx_ptr()[lane_idx]
                        : -1;
                dst_expert_idx -= scaleout_rank_idx * kNumExpertsPerScaleout;
                stored_dst_scaleup_rank_idx =
                    0 <= dst_expert_idx and
                            dst_expert_idx < kNumExpertsPerScaleout
                        ? dst_expert_idx / kNumExpertsPerRank
                        : -1;
                if (stored_dst_scaleup_rank_idx >= 0 &&
                    !(args.fault.active_su_mask &
                      (uint64_t{1} << stored_dst_scaleup_rank_idx)))
                    stored_dst_scaleup_rank_idx = -1;

                // Write the per-scaleup channel index for this token
                int linked_list_idx = -1;
#pragma unroll
                for (int j = 0; j < kNumScaleupRanksPerLane; ++j) {
                    const auto src_lane_idx =
                        stored_dst_scaleup_rank_idx - j * 32;
                    const bool valid = 0 <= src_lane_idx and src_lane_idx < 32;
                    const auto exchanged =
                        ptx::exchange(stored_scaleup_send_counters[j],
                                      valid ? src_lane_idx : 0);
                    linked_list_idx = valid ? exchanged : linked_list_idx;
                }
                if (not kReuseSlotIndices and lane_idx < kNumTopk) {
                    tma_buffer.get_linked_list_idx_ptr()[lane_idx] =
                        transform_linked_list_idx(linked_list_idx);
                    ptx::tma_store_fence();
                }
                __syncwarp();

                // Deduplicate for scale-up ranks
                int stored_dst_slot_idx = -1;
                const auto dst_slot_idx_ptr =
                    dst_buffer_slot_idx +
                    recv_scaleout_rank_idx *
                        (kNumMaxTokensPerChannel * kNumTopk) +
                    slot_idx * kNumTopk;
                if constexpr (kReuseSlotIndices) {
                    if (lane_idx < kNumTopk)
                        stored_dst_slot_idx =
                            __ldg(dst_slot_idx_ptr + lane_idx);
                    if (stored_dst_scaleup_rank_idx < 0)
                        stored_dst_slot_idx = -1;
                } else {
                    // Deduplicate for NVLink ranks
                    if (ptx::deduplicate(stored_dst_scaleup_rank_idx,
                                         lane_idx) and
                        stored_dst_scaleup_rank_idx >= 0)
                        stored_dst_slot_idx = atomicAdd(
                            workspace_layout
                                    .get_scaleup_atomic_sender_counter() +
                                stored_dst_scaleup_rank_idx,
                            1);
                }
                __syncwarp();

                // Issue TMAs
                if (stored_dst_slot_idx >= 0) {
                    const auto dst_ptr =
                        gin.template get_sym_ptr<transport::ScaleupTeam>(
                            scaleup_buffer.get_token_buffer(stored_dst_slot_idx)
                                .get_base_ptr(),
                            stored_dst_scaleup_rank_idx);
                    ptx::tma_store_1d(dst_ptr, tma_buffer.get_base_ptr(),
                                      tma_buffer.get_num_bytes<false>());
                    ptx::tma_store_commit();
                }
                __syncwarp();

                // Add per-scale-up counter
                EP_STATIC_ASSERT(kNumScaleupRanks <= 64,
                                 "Invalid number of scale-up peers");
                using mask_t = std::conditional_t<kNumScaleupRanks <= 32,
                                                  unsigned, unsigned long long>;
                const auto scaleup_send_mask = ptx::reduce_or(
                    stored_dst_scaleup_rank_idx >= 0
                        ? (mask_t(1) << stored_dst_scaleup_rank_idx)
                        : mask_t(0));
#pragma unroll
                for (int j = 0; j < kNumScaleupRanksPerLane; ++j)
                    stored_scaleup_send_counters[j] +=
                        (scaleup_send_mask >> (j * 32 + lane_idx)) & 1;

                // Record metadata at forward
                if constexpr (not kReuseSlotIndices) {
                    EP_STATIC_ASSERT(kNumTopk <= 32,
                                     "Invalid number of selections");
                    const auto metadata_ptr =
                        token_metadata_at_forward +
                        num_tokens_processed * kNumForwardMetadataDims;

                    // Source token index and last token index flag
                    if (ptx::elect_one_sync()) {
                        metadata_ptr[0] =
                            tma_buffer.get_src_token_global_idx_ptr()[0];
                        metadata_ptr[1] = slot_idx == (end_slot_idx - 1);
                    }

                    // Second, original top-k indices and destination slots
                    if (lane_idx < kNumTopk) {
                        metadata_ptr[2 + lane_idx] =
                            stored_dst_scaleup_rank_idx;
                        metadata_ptr[2 + kNumTopk + lane_idx] =
                            stored_dst_slot_idx;
                        dst_slot_idx_ptr[lane_idx] = stored_dst_slot_idx;
                    }
                }
                num_tokens_processed += 1;
                __syncwarp();
            }
        }

        // Assign the source token index part of the metadata into `-1` as an
        // ending mark
        if (not kReuseSlotIndices and !comm::warp_aborted(args.fault) and
            ptx::elect_one_sync())
            token_metadata_at_forward[num_tokens_processed *
                                      kNumForwardMetadataDims] = -1;
        __syncwarp();

        // Update linked list's ending position
        if constexpr (not kReuseSlotIndices) {
            const bool do_cleanup = !comm::warp_aborted(args.fault);
            const auto tail_ptr = workspace_layout.get_channel_scaleup_tail_ptr(
                channel_idx, scaleup_rank_idx);
#pragma unroll
            for (int i = 0; i < kNumScaleupRanksPerLane; ++i) {
                if (const auto j = i * 32 + lane_idx;
                    (i < (kNumScaleupRanksPerLane - 1) or
                     j < kNumScaleupRanks) &&
                    do_cleanup &&
                    (args.fault.active_su_mask & (uint64_t{1} << j))) {
                    ptx::st_relaxed_sys(
                        gin.template get_sym_ptr<transport::ScaleupTeam>(
                            tail_ptr, j),
                        transform_linked_list_idx(
                            stored_scaleup_send_counters[i]));
                }
            }
        }
        __syncwarp();

        // Clean tails for next usages
        if (lane_idx < kNumScaleoutRanks &&
            (args.fault.active_so_mask & (uint64_t{1} << lane_idx)) &&
            !comm::aborted(args.fault)) {
            gin.template clear_completion_tail<transport::ScaleoutTeam>(
                workspace_layout.get_scaleout_channel_signaled_tail_ptr(
                    channel_idx, lane_idx),
                channel_idx, lane_idx);
        }
        __syncwarp();
    }

    // Scale-up barrier to ensure data arrival
    // As scale-out tokens have already been consumed by forwarders, no need to
    // do scale-out barrier again
    if (comm::gpu_barrier<Ops, true, kNumScaleoutRanks, kNumScaleupRanks,
                          kNumSMs, kNumThreads, kNumQPs, kNumTimeoutCycles,
                          comm::kHybridDispatchTag1, true, true, false>(
            gin, workspace_layout, scaleout_rank_idx, scaleup_rank_idx, sm_idx,
            thread_idx, args.fault, /* do not scale-out */ false, true))
        return;

    // Trigger the copy epilogue kernel
#if !defined(MOONCAKE_EP_USE_MUSA) && defined(__CUDA_ARCH__) && \
    (__CUDA_ARCH__ >= 900)
    cudaTriggerProgrammaticLaunchCompletion();
#endif

    // Clean scale-up counters
    // All scale-out counters should be cleaned before
    EP_STATIC_ASSERT(kNumScaleupRanks <= kNumThreads, "Insufficient threads");
    if (not kReuseSlotIndices and sm_idx == 0 and thread_idx < kNumScaleupRanks)
        workspace_layout.get_scaleup_atomic_sender_counter()[thread_idx] = 0;
}

template <typename Ops, bool kDoCPUSync, bool kReuseSlotIndices, int kNumSMs,
          int kNumNotifyWarps, int kNumScaleoutWarps, int kNumForwardWarps,
          int kNumScaleoutRanks, int kNumScaleupRanks, int kNumHiddenBytes,
          int kNumSFPacks, int kNumMaxTokensPerRank, int kNumExperts,
          int kNumTopk, int kExpertAlignment, int kNumQPs,
          int64_t kNumTimeoutCycles,
          int kNumThreads =
              (kNumNotifyWarps + kNumScaleoutWarps + kNumForwardWarps) * 32>
__global__ void __launch_bounds__(kNumThreads, 1)
    hybrid_dispatch(const HybridDispatchKernelArgs<Ops> args) {
    hybrid_dispatch_kernel_impl<
        Ops, kDoCPUSync, kReuseSlotIndices, kNumSMs, kNumNotifyWarps,
        kNumScaleoutWarps, kNumForwardWarps, kNumScaleoutRanks,
        kNumScaleupRanks, kNumHiddenBytes, kNumSFPacks, kNumMaxTokensPerRank,
        kNumExperts, kNumTopk, kExpertAlignment, kNumQPs, kNumTimeoutCycles>(
        args);
}

}  // namespace mooncake::elastic
