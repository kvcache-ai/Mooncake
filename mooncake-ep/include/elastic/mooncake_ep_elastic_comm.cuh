#pragma once

#include <cooperative_groups.h>
#include <utility>

#include <elastic/mooncake_ep_elastic_layout.cuh>
#include <elastic/mooncake_ep_elastic_ptx.cuh>
#include <elastic/mooncake_ep_elastic_transport.cuh>

namespace mooncake::elastic::comm {

static constexpr int64_t kNumOneSecCycles = 2000000000;

static constexpr int kDeviceBarrierTag = 0;
static constexpr int kKernelBarrierTag = 1;
static constexpr int kDispatchTag0 = 2;
static constexpr int kDispatchTag1 = 3;
static constexpr int kCombineTag0 = 4;
static constexpr int kCombineTag1 = 5;
static constexpr int kHybridDispatchTag0 = 6;
static constexpr int kHybridDispatchTag1 = 7;
static constexpr int kHybridCombineTag0 = 8;
static constexpr int kHybridCombineTag1 = 9;

static constexpr int kFlushAllAllocatedQPs = -1;

enum class FailedTeam { kNone, kScaleout, kScaleup };

__device__ __forceinline__ bool aborted(const ElasticKernelFault& fault) {
    return fault_detail::aborted(fault);
}

__device__ __forceinline__ bool poll_host_abort(
    const ElasticKernelFault& fault) {
    return fault_detail::poll_host_abort(fault);
}

__device__ __forceinline__ bool warp_aborted(const ElasticKernelFault& fault) {
    const int stop = (threadIdx.x & 31) == 0 && aborted(fault);
    return __shfl_sync(0xffffffff, stop, 0);
}

__device__ __forceinline__ void mark_timeout(const ElasticKernelFault& fault,
                                             FailedTeam team, int peer) {
    if (!fault.state) return;
    auto* mask =
        team == FailedTeam::kScaleout  ? &fault.state->failed_scaleout_mask
        : team == FailedTeam::kScaleup ? &fault.state->failed_scaleup_mask
                                       : nullptr;
    fault_detail::mark_timeout(fault, mask, peer);
}

template <int64_t kNumTimeoutCycles, typename func_t>
__device__ __forceinline__ bool timeout_while_abortable(
    const ElasticKernelFault& fault, const bool& condition, const func_t& func,
    FailedTeam team = FailedTeam::kNone, int peer = -1,
    int64_t start_clock = 0) {
    if (!condition || func(false)) return true;
    if (start_clock == 0) start_clock = clock64();
    int64_t last_host_poll = clock64();
#ifdef MOONCAKE_EP_USE_MUSA
    const int64_t timeout_cycles = kNumTimeoutCycles;
#else
    const int64_t timeout_cycles = fault.timeout_cycles;
#endif
    while (condition) {
        if (aborted(fault)) return false;
        const int64_t now = clock64();
        if (now - last_host_poll >= fault_detail::kHostAbortPollCycles) {
            if (poll_host_abort(fault)) return false;
            last_host_poll = now;
        }
        const bool timeout =
            timeout_cycles >= 0 && now - start_clock >= timeout_cycles;
        if (func(timeout)) return true;
        if (timeout) {
#ifdef MOONCAKE_EP_USE_MUSA
            const auto timeout_start = clock64();
            while (clock64() - timeout_start < kNumOneSecCycles) {
            }
#else
            if (!fault.state) ptx::trap();
            mark_timeout(fault, team, peer);
            return false;
#endif
        }
    }
    return true;
}

template <int64_t kNumTimeoutCycles, typename func_t>
__device__ __forceinline__ bool timeout_while_abortable(
    const ElasticKernelFault& fault, const func_t& func,
    FailedTeam team = FailedTeam::kNone, int peer = -1,
    int64_t start_clock = 0) {
    return timeout_while_abortable<kNumTimeoutCycles>(fault, true, func, team,
                                                      peer, start_clock);
}

template <int64_t kNumTimeoutCycles, typename func_t>
__device__ __forceinline__ bool timeout_while_warp(
    const ElasticKernelFault& fault, const func_t& func, FailedTeam team,
    int peer, int64_t start_clock = 0) {
    if (func(false)) return true;
    const int lane = static_cast<int>(threadIdx.x) & 31;
    if (lane == 0 && start_clock == 0) start_clock = clock64();
    int64_t last_host_poll = lane == 0 ? clock64() : 0;
#ifdef MOONCAKE_EP_USE_MUSA
    const int64_t timeout_cycles = kNumTimeoutCycles;
#else
    const int64_t timeout_cycles = fault.timeout_cycles;
#endif
    while (true) {
        int stop = 0, timeout = 0;
        if (lane == 0) {
            const int64_t now = clock64();
            stop = aborted(fault);
            if (!stop &&
                now - last_host_poll >= fault_detail::kHostAbortPollCycles) {
                stop = poll_host_abort(fault);
                last_host_poll = now;
            }
            timeout =
                timeout_cycles >= 0 && now - start_clock >= timeout_cycles;
        }
        stop = __shfl_sync(0xffffffff, stop, 0);
        timeout = __shfl_sync(0xffffffff, timeout, 0);
        if (stop) return false;
        if (func(timeout)) return true;
        if (timeout) {
#ifdef MOONCAKE_EP_USE_MUSA
            const auto timeout_start = clock64();
            while (clock64() - timeout_start < kNumOneSecCycles) {
            }
#else
            if (!fault.state) ptx::trap();
            if (ptx::elect_one_sync()) mark_timeout(fault, team, peer);
            __syncwarp();
            return false;
#endif
        }
    }
}

template <int64_t kNumTimeoutCycles, typename func_t>
__device__ __forceinline__ void timeout_while(const bool& condition,
                                              const func_t& func,
                                              int64_t start_clock = 0) {
    if (start_clock == 0) start_clock = clock64();
    while (condition) {
        const bool timeout = kNumTimeoutCycles >= 0 &&
                             (clock64() - start_clock >= kNumTimeoutCycles);
        if (func(timeout)) break;
        if (timeout) {
            const auto timeout_start = clock64();
            while (clock64() - timeout_start < kNumOneSecCycles) {
            }
#ifndef MOONCAKE_EP_USE_MUSA
            return;
#endif
        }
    }
}

template <int64_t kNumTimeoutCycles, typename func_t>
__device__ __forceinline__ void timeout_while(const func_t& func,
                                              const int64_t& start_clock = 0) {
    timeout_while<kNumTimeoutCycles, func_t>(true, func, start_clock);
}

template <int kNumSMs, int kNumThreads, int64_t kNumTimeoutCycles>
__forceinline__ __device__ void local_grid_sync(
    const layout::WorkspaceLayout& workspace, const int& thread_idx) {
#ifdef MOONCAKE_EP_USE_MUSA
    (void)kNumThreads;
    __shared__ unsigned long long ticket;
    __syncthreads();
    if (thread_idx == 0) {
        ticket = atomicAdd(
            workspace.get_nvl_barrier_counter_ptr(kKernelBarrierTag), 1ULL);
    }
    __syncthreads();
    const auto target = ((ticket / kNumSMs) + 1ULL) * kNumSMs;
    timeout_while<kNumTimeoutCycles>(thread_idx == 0, [=](const bool&) {
        return ptx::ld_volatile<unsigned long long>(
                   workspace.get_nvl_barrier_counter_ptr(kKernelBarrierTag)) >=
               target;
    });
    __syncthreads();
#else
    (void)workspace;
    (void)thread_idx;
    (gridDim.x > 1) ? cooperative_groups::this_grid().sync() : __syncthreads();
#endif
}

template <int kNumSMs, int kNumQPs, int kNumChannelsPerSM,
          bool kWithNotifyWarps = false>
__device__ __forceinline__ std::pair<int, int> get_qp_mode(
    const int& sm_idx, const int& channel_in_sm_idx,
    const bool& is_notify_warp = false) {
    if constexpr (kNumQPs == 1) return {0, 1};
    if (is_notify_warp) return {0, 0};

    constexpr int kQPStartIdx = static_cast<int>(kWithNotifyWarps);
    constexpr int kNumAvailableQPs = kNumQPs - kQPStartIdx;
    if constexpr (kNumSMs <= kNumAvailableQPs) {
        const int num_qps_in_sm = (kNumAvailableQPs / kNumSMs) +
                                  (sm_idx < (kNumAvailableQPs % kNumSMs));
        return {kQPStartIdx + sm_idx +
                    (channel_in_sm_idx % max(1, num_qps_in_sm)) * kNumSMs,
                0};
    } else {
        const auto global_channel_idx =
            sm_idx * kNumChannelsPerSM + channel_in_sm_idx;
        return {kQPStartIdx + (global_channel_idx % max(1, kNumAvailableQPs)),
                1};
    }
}

template <typename Ops, typename team_t, int kNumRanks, int kNumSMs,
          int kNumThreads, int64_t kNumTimeoutCycles,
          int kTag = kDeviceBarrierTag>
__forceinline__ __device__ void mooncake_barrier_wo_local_sync(
    const Ops& gin, const layout::WorkspaceLayout& workspace,
    const int& rank_idx, const int& sm_idx, const int& thread_idx,
    const ElasticKernelFault& fault) {
    if (kNumSMs > 1 && sm_idx > 0) return;

    const auto sequence = *workspace.get_nvl_barrier_counter_ptr(kTag);
    const int status = static_cast<int>(sequence & 3);
    const int phase = status & 1;
    const int sign = status >> 1;
    const int* base_signal = workspace.get_nvl_barrier_signal_ptr(kTag, phase);

    if constexpr (Ops::kIsNccl &&
                  std::is_same_v<team_t, transport::ScaleupTeam>) {
        const auto active_scaleup_mask = resolve_active_scaleup_mask(fault);
        auto* aligned = reinterpret_cast<int*>(
            (reinterpret_cast<uintptr_t>(base_signal) + 31) & ~uintptr_t{31});
        const int epoch = static_cast<int>(sequence + 1);
        if (fault.check_host_abort_at_start) {
            if (thread_idx == 0) poll_host_abort(fault);
            __syncthreads();
        }
        if (thread_idx < kNumRanks &&
            (active_scaleup_mask & (uint64_t{1} << thread_idx)) &&
            !aborted(fault)) {
            auto* dst = static_cast<int*>(gin.template get_sym_ptr<team_t>(
                aligned + rank_idx, thread_idx));
            ptx::st_release_sys(dst, epoch);
        }
        __syncthreads();
        if (thread_idx == 0)
            atomicAdd(workspace.get_nvl_barrier_counter_ptr(kTag), 1ULL);
        if (thread_idx < kNumRanks &&
            (active_scaleup_mask & (uint64_t{1} << thread_idx))) {
            timeout_while_abortable<kNumTimeoutCycles>(
                fault,
                [=](const bool&) {
                    return ptx::ld_acquire_sys(aligned + thread_idx) == epoch;
                },
                FailedTeam::kScaleup, thread_idx);
        }
        return;
    }
    if (thread_idx < kNumRanks) {
        auto* dst_ptr = const_cast<int*>(base_signal) + rank_idx;
        gin.template red_add_rel<team_t>(dst_ptr, sign ? -1 : 1, thread_idx);
    }
    __syncthreads();

    if (thread_idx == 0)
        atomicAdd(workspace.get_nvl_barrier_counter_ptr(kTag), 1ULL);

    timeout_while_abortable<kNumTimeoutCycles>(
        fault, thread_idx == 0, [=](const bool& is_last_check) {
            int observed = 0;
#pragma unroll
            for (int i = 0; i < kNumRanks; ++i) {
                observed +=
                    ptx::ld_acquire_sys<int>(const_cast<int*>(base_signal) + i);
            }
            const auto target = sign ? 0 : kNumRanks;
            if (observed == target) return true;
            if (is_last_check) {
                printf(
                    "Mooncake elastic barrier timeout, tag: %d, rank: %d, "
                    "signal: %d, target: %d\n",
                    kTag, rank_idx, observed, target);
            }
            return false;
        });
}

#ifdef USE_NCCL_DEVICE

// Use one communicator-owned signal per source rank on GIN context 0.
template <typename team_t, int kNumTeamRanks, int kNumThreads,
          int64_t kNumTimeoutCycles, int kTag = kDeviceBarrierTag>
__forceinline__ __device__ void nccl_gin_barrier_wo_local_sync(
    const transport::NcclOps& gin, const layout::WorkspaceLayout& workspace,
    const int& team_rank_idx, const int& barrier_sm_idx, const int& thread_idx,
    const ElasticKernelFault& fault) {
    if (barrier_sm_idx != 0) return;
    (void)workspace;
    const auto active_scaleout_mask = resolve_active_scaleout_mask(fault);

    for (int dst_team_rank = thread_idx; dst_team_rank < kNumTeamRanks;
         dst_team_rank += kNumThreads) {
        if ((active_scaleout_mask & (uint64_t{1} << dst_team_rank)) &&
            !aborted(fault))
            gin.gin_barrier_signal_inc<team_t>(dst_team_rank, team_rank_idx);
    }

    for (int src_team_rank = thread_idx; src_team_rank < kNumTeamRanks;
         src_team_rank += kNumThreads) {
        if (!(active_scaleout_mask & (uint64_t{1} << src_team_rank))) continue;
        const uint64_t target = gin.gin_barrier_advance_shadow(src_team_rank);
        timeout_while_abortable<kNumTimeoutCycles>(
            fault,
            [&](const bool& is_last_check) {
                const uint64_t observed =
                    gin.gin_barrier_read_signal(src_team_rank);
                if (observed >= target) return true;
                if (is_last_check) {
                    printf(
                        "Mooncake NCCL GIN barrier timeout, tag: %d, rank: %d, "
                        "source: %d, signal: %llu, target: %llu\n",
                        kTag, team_rank_idx, src_team_rank,
                        static_cast<unsigned long long>(observed),
                        static_cast<unsigned long long>(target));
                }
                return false;
            },
            FailedTeam::kScaleout, src_team_rank);
    }
}

#endif  // USE_NCCL_DEVICE

template <typename Ops, bool kIsScaleupNVLink, int kNumScaleoutRanks,
          int kNumScaleupRanks, int kNumSMs, int kNumThreads, int kNumQPs,
          int64_t kNumTimeoutCycles, int kTag = kDeviceBarrierTag,
          bool kFlushStores = true, bool kSyncAtStart = true,
          bool kSyncAtEnd = true>
__forceinline__ __device__ bool gpu_barrier(
    const Ops& gin, const layout::WorkspaceLayout& workspace,
    const int& scaleout_rank_idx, const int& scaleup_rank_idx,
    const int& sm_idx, const int& thread_idx, const ElasticKernelFault& fault,
    bool do_scaleout = true, bool do_scaleup = true) {
    // Complete TMA stores before publishing any remote arrival. This is also
    // required for LSA writes because TMA uses a separate async proxy.
    if constexpr (Ops::kIsNccl && kFlushStores) {
        ptx::tma_store_commit();
        ptx::tma_store_wait();
        __syncwarp();
    }
    if constexpr (!Ops::kIsNccl) {
        // Preserve IBGDA's per-thread system fence before the leading grid
        // synchronization. Every producer must publish before block 0 can
        // announce the remote barrier.
        if constexpr (kFlushStores) gin.flush();
        if constexpr (kSyncAtStart) {
            local_grid_sync<kNumSMs, kNumThreads, kNumTimeoutCycles>(
                workspace, thread_idx);
        }
    } else {
        if constexpr (kSyncAtStart) {
            local_grid_sync<kNumSMs, kNumThreads, kNumTimeoutCycles>(
                workspace, thread_idx);
        }
    }

    do_scaleout &= kNumScaleoutRanks > 1;
    do_scaleup &= kNumScaleupRanks > 1;
#ifdef USE_NCCL_DEVICE
    if constexpr (Ops::kIsNccl) {
        if (do_scaleup && !do_scaleout) {
            mooncake_barrier_wo_local_sync<
                Ops, transport::ScaleupTeam, kNumScaleupRanks, kNumSMs,
                kNumThreads, kNumTimeoutCycles, kTag>(
                gin, workspace, scaleup_rank_idx, sm_idx, thread_idx, fault);
        } else if (do_scaleout && !do_scaleup) {
            nccl_gin_barrier_wo_local_sync<transport::ScaleoutTeam,
                                           kNumScaleoutRanks, kNumThreads,
                                           kNumTimeoutCycles, kTag>(
                gin, workspace, scaleout_rank_idx, sm_idx, thread_idx, fault);
        } else if (do_scaleup && do_scaleout) {
            if constexpr (kNumSMs > 1) {
                // Separate blocks let LSA and GIN progress concurrently. They
                // use disjoint signal addresses.
                mooncake_barrier_wo_local_sync<
                    Ops, transport::ScaleupTeam, kNumScaleupRanks, kNumSMs,
                    kNumThreads, kNumTimeoutCycles, kTag>(
                    gin, workspace, scaleup_rank_idx, sm_idx, thread_idx,
                    fault);
                nccl_gin_barrier_wo_local_sync<transport::ScaleoutTeam,
                                               kNumScaleoutRanks, kNumThreads,
                                               kNumTimeoutCycles, kTag>(
                    gin, workspace, scaleout_rank_idx, sm_idx - 1, thread_idx,
                    fault);
            } else {
                // A one-block launch cannot overlap teams safely. Complete LSA
                // first and then the GIN rail barrier.
                mooncake_barrier_wo_local_sync<Ops, transport::ScaleupTeam,
                                               kNumScaleupRanks, 1, kNumThreads,
                                               kNumTimeoutCycles, kTag>(
                    gin, workspace, scaleup_rank_idx, 0, thread_idx, fault);
                nccl_gin_barrier_wo_local_sync<transport::ScaleoutTeam,
                                               kNumScaleoutRanks, kNumThreads,
                                               kNumTimeoutCycles, kTag>(
                    gin, workspace, scaleout_rank_idx, 0, thread_idx, fault);
            }
        }
    } else
#endif
    {
        // Keep the established IBGDA barrier topology.
        if (do_scaleup && !do_scaleout) {
            mooncake_barrier_wo_local_sync<
                Ops, transport::ScaleupTeam, kNumScaleupRanks, kNumSMs,
                kNumThreads, kNumTimeoutCycles, kTag>(
                gin, workspace, scaleup_rank_idx, sm_idx, thread_idx, fault);
        } else if (do_scaleout && !do_scaleup) {
            mooncake_barrier_wo_local_sync<
                Ops, transport::ScaleoutTeam, kNumScaleoutRanks, kNumSMs,
                kNumThreads, kNumTimeoutCycles, kTag>(
                gin, workspace, scaleout_rank_idx, sm_idx, thread_idx, fault);
        } else {
            const int global_rank =
                scaleout_rank_idx * kNumScaleupRanks + scaleup_rank_idx;
            mooncake_barrier_wo_local_sync<
                Ops, transport::WorldTeam, kNumScaleoutRanks * kNumScaleupRanks,
                kNumSMs, kNumThreads, kNumTimeoutCycles, kTag>(
                gin, workspace, global_rank, sm_idx, thread_idx, fault);
        }
    }

    if constexpr (kSyncAtEnd) {
        local_grid_sync<kNumSMs, kNumThreads, kNumTimeoutCycles>(workspace,
                                                                 thread_idx);
        if (!fault.device_state) return false;
        constexpr int slot = (kTag + 6) & 3;
        if (blockIdx.x == 0 && threadIdx.x == 0) {
            if (fault.check_host_abort_at_start) poll_host_abort(fault);
            fault.device_state->phase_snapshots[slot] = aborted(fault);
        }
        cooperative_groups::this_grid().sync();
        return fault_detail::load_gpu(
                   &fault.device_state->phase_snapshots[slot]) != 0;
    }
    return aborted(fault);
}

}  // namespace mooncake::elastic::comm
