// clang-format off

#include <algorithm>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include <mooncake_ep_configs.cuh>
#include <elastic/mooncake_ep_elastic_api.cuh>
#include <elastic/mooncake_ep_elastic_exception.cuh>
#include <elastic/mooncake_ep_elastic_launch.cuh>
#include <transport/device/comm_device.cuh>
#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
#include <jit/elastic_combine_jit.h>
#include <jit/elastic_combine_reduce_epilogue_jit.h>
#include <jit/elastic_dispatch_copy_epilogue_jit.h>
#include <jit/elastic_dispatch_jit.h>
#include <jit/elastic_dispatch_prologue_jit.h>
#include <jit/elastic_hybrid_combine_jit.h>
#include <jit/elastic_hybrid_dispatch_jit.h>
#endif

namespace mooncake {
namespace {

constexpr int kElasticNumNotifyWarps = 4;
#ifdef MOONCAKE_EP_USE_MUSA
constexpr int kElasticNumDispatchWarps = 4;
constexpr int kElasticNumEpilogueWarps = 4;
#else
constexpr int kElasticNumDispatchWarps = 8;
constexpr int kElasticNumEpilogueWarps = 8;
#endif
constexpr int kElasticNumHybridScaleoutWarps = 4;
constexpr int kElasticNumHybridForwardWarps = 4;
constexpr int kElasticNumHybridScaleupWarps = 4;
constexpr int64_t kElasticTimeoutCycles = NUM_TIMEOUT_CYCLES;

#ifdef USE_NCCL_DEVICE
__global__ void nccl_elastic_recovery_fence_kernel(
    ElasticLaunchContext ctx, uint64_t alive_scaleout_mask, uint64_t epoch) {
    const auto gin = elastic::transport::NcclOps(
        ctx.nccl, 0, 0, ctx.num_qps, ctx.scaleout_rank_idx,
        ctx.scaleup_rank_idx, ctx.num_scaleup_ranks, ctx.num_ranks);
    auto* signals = static_cast<uint64_t*>(ctx.recovery_signals);
    const int num_slots = ctx.num_qps * ctx.num_scaleout_ranks;
    for (int i = threadIdx.x; i < num_slots; i += blockDim.x) {
        const int context = i / ctx.num_scaleout_ranks;
        const int peer = i % ctx.num_scaleout_ranks;
        if (!(alive_scaleout_mask & (uint64_t{1} << peer))) continue;
        gin.gin.signalAddWithCounterContext<device::NcclGinTeam::kRail>(
            context, peer,
            signals + context * ctx.num_scaleout_ranks + ctx.scaleout_rank_idx,
            1, peer);
    }
    __syncthreads();
    const int64_t start = clock64();
    for (int i = threadIdx.x; i < num_slots; i += blockDim.x) {
        const int context = i / ctx.num_scaleout_ranks;
        const int peer = i % ctx.num_scaleout_ranks;
        if (!(alive_scaleout_mask & (uint64_t{1} << peer))) continue;
        while (gin.gin.readCounterContext(context, peer) < epoch + 1 ||
               gin.gin.readSignalContext(context, signals + i) < epoch + 1) {
            if (ctx.timeout_cycles >= 0 &&
                clock64() - start >= ctx.timeout_cycles) {
                atomicExch(&ctx.fault_state->fence_ok, 0);
                break;
            }
        }
    }
}

__global__ void nccl_elastic_recovery_cleanup_kernel(
    ElasticLaunchContext ctx, uint64_t fenced_scaleout_mask,
    uint64_t active_scaleout_mask, uint64_t active_scaleup_mask,
    int max_channels_used) {
    const auto workspace = elastic::layout::WorkspaceLayout(
        ctx.workspace, ctx.num_scaleout_ranks, ctx.num_scaleup_ranks,
        ctx.num_ranks);
    const int prefix_ints = static_cast<int>(
        reinterpret_cast<char*>(workspace.get_scaleout_channel_signaled_tail_ptr(0, 0)) -
        static_cast<char*>(ctx.workspace)) / sizeof(int);
    auto* prefix = static_cast<int*>(ctx.workspace);
    for (int i = threadIdx.x; i < prefix_ints; i += blockDim.x) prefix[i] = 0;
    for (int i = threadIdx.x; i < max_channels_used * ctx.num_scaleup_ranks;
         i += blockDim.x) {
        *workspace.get_channel_scaleup_tail_ptr(
            i / ctx.num_scaleup_ranks, i % ctx.num_scaleup_ranks) = 0;
    }
    if (ctx.num_ranks > 1) {
        const auto gin = elastic::transport::NcclOps(
            ctx.nccl, 0, 0, ctx.num_qps, ctx.scaleout_rank_idx,
            ctx.scaleup_rank_idx, ctx.num_scaleup_ranks, ctx.num_ranks);
        for (int i = threadIdx.x; i < max_channels_used * ctx.num_scaleout_ranks;
             i += blockDim.x) {
            const int peer = i % ctx.num_scaleout_ranks;
            if (!(fenced_scaleout_mask & (uint64_t{1} << peer))) continue;
            auto* signal = reinterpret_cast<uint64_t*>(
                workspace.get_scaleout_channel_signaled_tail_ptr(
                    i / ctx.num_scaleout_ranks, peer));
            if (peer == ctx.scaleout_rank_idx) {
                *signal = 0;
                continue;
            }
            for (int context = 0; context < ctx.num_qps; ++context)
                gin.gin.resetSignalContext(context, signal);
        }
        for (int peer = threadIdx.x; peer < ctx.num_scaleout_ranks;
             peer += blockDim.x) {
            if (fenced_scaleout_mask & (uint64_t{1} << peer))
                gin.gin.syncSignalShadowContext0(peer);
        }
    }
    __syncthreads();
    if (threadIdx.x == 0) {
        ctx.fault_state->sticky_abort = 0;
        ctx.fault_state->failed_scaleout_mask = 0;
        ctx.fault_state->failed_scaleup_mask = 0;
        ctx.device_fault_state->sticky_abort = 0;
        for (int& snapshot : ctx.device_fault_state->phase_snapshots)
            snapshot = 0;
        ctx.device_fault_state->active_scaleout_mask = active_scaleout_mask;
        ctx.device_fault_state->active_scaleup_mask = active_scaleup_mask;
    }
}
#endif

inline int ceil_div(int x, int y) { return (x + y - 1) / y; }

inline ElasticKernelFault kernel_fault(const ElasticLaunchContext& ctx) {
    return {ctx.active_scaleout_mask, ctx.active_scaleup_mask,
            ctx.timeout_cycles, ctx.fault_state, ctx.device_fault_state,
            ctx.check_host_abort_at_start};
}

inline void* hybrid_combine_reduce_buffer_ptr(void* buffer, int hidden,
                                             int num_topk,
                                             int num_max_tokens_per_rank,
                                             int num_scaleout_ranks,
                                             int num_scaleup_ranks,
                                             bool allow_multiple_reduction) {
    const int num_tokens_in_scaleup_layout =
        allow_multiple_reduction && num_scaleup_ranks <= num_topk
            ? num_scaleup_ranks
            : num_topk;
    const auto token_layout = elastic::layout::TokenLayout(
        hidden * static_cast<int>(sizeof(nv_bfloat16)), 0, num_topk, false);
    const auto scaleup_buffer = elastic::layout::BufferLayout<false>(
        token_layout, num_tokens_in_scaleup_layout,
        num_scaleout_ranks * num_max_tokens_per_rank, buffer);
    return scaleup_buffer.get_buffer_end_ptr();
}

inline int dispatch_smem_bytes(int hidden, int elem_size, int num_sf_packs,
                               int num_topk, int num_ranks,
                               int num_experts, int num_notify_warps,
                               int num_dispatch_warps) {
    const int notify_smem_bytes = num_notify_warps == 0
        ? 0
        : elastic::math::align(num_ranks + num_experts + 1, num_notify_warps * 32) *
              static_cast<int>(sizeof(int));
    const auto token_layout =
        elastic::layout::TokenLayout(hidden * elem_size,
                                     num_sf_packs * sizeof(sf_pack_t),
                                     num_topk, true);
    return notify_smem_bytes +
           num_dispatch_warps * static_cast<int>(token_layout.get_num_bytes<true>());
}

inline int dispatch_epilogue_smem_bytes(int hidden, int elem_size,
                                        int num_sf_packs, int num_topk,
                                        int num_warps) {
    const auto token_layout =
        elastic::layout::TokenLayout(hidden * elem_size,
                                     num_sf_packs * sizeof(sf_pack_t),
                                     num_topk, true);
    return num_warps * static_cast<int>(token_layout.get_num_bytes<true>());
}

inline int combine_smem_bytes(int hidden, int num_topk, int num_warps) {
    const auto token_layout = elastic::layout::TokenLayout(
        hidden * static_cast<int>(sizeof(nv_bfloat16)), 0, num_topk, false);
    return num_warps * static_cast<int>(token_layout.get_num_bytes<true>());
}

inline int combine_epilogue_smem_bytes(int hidden, int num_warps) {
    const auto token_layout = elastic::layout::TokenLayout(
        hidden * static_cast<int>(sizeof(nv_bfloat16)), 0, 0, false);
    return num_warps * static_cast<int>(token_layout.get_num_bytes<false>());
}

inline elastic::transport::IbgdaOps::Context make_comm_ctx(
    const ElasticLaunchContext& ctx) {
    elastic::transport::IbgdaOps::Context result{};
    auto& comm_ctx = result.comm;
    comm_ctx.rank = ctx.rank;
    comm_ctx.p2p.available = ctx.nvlink_available;
    comm_ctx.p2p.peer_ptrs = ctx.ipc_peer_ptrs;
    comm_ctx.p2p.local_base = ctx.gdr_buffer;
    comm_ctx.ibgda.qp_devctxs =
        reinterpret_cast<mlx5gda_qp_devctx*>(ctx.qp_devctxs);
    comm_ctx.ibgda.raddrs = reinterpret_cast<const uint64_t*>(ctx.raddrs);
    comm_ctx.ibgda.rkeys = reinterpret_cast<const uint32_t*>(ctx.rkeys);
    comm_ctx.ibgda.local_atomic_base = ctx.rdma_send_signal_buffer;
    comm_ctx.ibgda.remote_atomic_base = ctx.rdma_recv_signal_buffer;
    result.logical_to_transport_slots = ctx.logical_to_transport_slots;
    result.qps_per_rank = ctx.qps_per_rank;
    return result;
}

#ifdef MOONCAKE_EP_USE_MUSA

// MUSA currently cannot rely on CUDA-style cooperative grid synchronization for
// the official elastic dispatch notify/prologue.  These prepare kernels keep the
// dispatch algorithm semantics unchanged (slot assignment, count publication and
// prefix-sum generation), but split that prologue into ordinary launches with an
// explicit scale-up barrier so peer count writes cannot race with local clears.
// Payload movement still goes through the common dispatch kernel and Mooncake
// Device API transport primitives; this is only a no-cooperative-grid-sync
// metadata preparation fallback.

__global__ void musa_elastic_prepare_init_kernel(void* workspace,
                                                 int num_scaleup_ranks,
                                                 int num_experts) {
    const auto layout = elastic::layout::WorkspaceLayout(
        workspace, 1, num_scaleup_ranks, num_experts);
    const int tid = blockIdx.x * blockDim.x + threadIdx.x;
    const int stride = blockDim.x * gridDim.x;
    for (int i = tid; i < num_scaleup_ranks + num_experts; i += stride) {
        layout.get_scaleup_rank_expert_count_ptr<true>()[i] = 0;
        layout.get_scaleup_rank_expert_count_ptr<false>()[i] = 0;
    }
    for (int i = tid; i < num_scaleup_ranks; i += stride) {
        layout.get_scaleup_atomic_sender_counter()[i] = 0;
    }
}

__global__ void musa_elastic_prepare_clear_barrier_kernel(
    elastic::transport::IbgdaOps::Context comm_ctx, void* workspace,
    int rank_idx,
    int num_scaleup_ranks, int num_experts, int64_t timeout_cycles) {
    const auto layout = elastic::layout::WorkspaceLayout(
        workspace, 1, num_scaleup_ranks, num_experts);
    const auto gin = elastic::transport::IbgdaOps(
        comm_ctx, 0, 0, 1, 0, rank_idx, num_scaleup_ranks, num_scaleup_ranks);
    constexpr int kTag = elastic::comm::kDeviceBarrierTag;
    const int status =
        static_cast<int>((*layout.get_nvl_barrier_counter_ptr(kTag)) & 3);
    const int phase = status & 1;
    const int sign = status >> 1;
    const int* base_signal = layout.get_nvl_barrier_signal_ptr(kTag, phase);

    if (threadIdx.x < num_scaleup_ranks) {
        auto* dst_ptr = const_cast<int*>(base_signal) + rank_idx;
        gin.red_add_rel<elastic::transport::ScaleupTeam>(
            dst_ptr, sign ? -1 : 1, threadIdx.x);
    }
    __syncthreads();

    if (threadIdx.x == 0) {
        atomicAdd(layout.get_nvl_barrier_counter_ptr(kTag), 1ULL);
        const int target = sign ? 0 : num_scaleup_ranks;
        const auto start_clock = clock64();
        while (true) {
            int sum = 0;
            for (int i = 0; i < num_scaleup_ranks; ++i) {
                sum += elastic::ptx::ld_acquire_sys<int>(
                    const_cast<int*>(base_signal) + i);
            }
            if (sum == target) break;
            if (timeout_cycles >= 0 &&
                clock64() - start_clock >= timeout_cycles) {
                printf(
                    "MUSA prepare clear barrier timeout, rank=%d sum=%d "
                    "target=%d\n",
                    rank_idx, sum, target);
                break;
            }
        }
    }
}

__global__ void musa_elastic_assign_slots_kernel(
    const int64_t* topk_idx, int* dst_buffer_slot_idx, void* workspace,
    int num_tokens, int num_max_tokens_per_rank, int num_experts, int num_topk,
    int num_scaleup_ranks, int rank_idx) {
    const auto layout = elastic::layout::WorkspaceLayout(
        workspace, 1, num_scaleup_ranks, num_experts);
    const int num_experts_per_rank = num_experts / num_scaleup_ranks;
    const int token_stride = blockDim.x * gridDim.x;
    for (int token_idx = blockIdx.x * blockDim.x + threadIdx.x;
         token_idx < num_tokens; token_idx += token_stride) {
        int seen_ranks[32];
        int num_seen = 0;
        for (int k = 0; k < num_topk; ++k) {
            dst_buffer_slot_idx[token_idx * num_topk + k] = -1;
        }
        for (int k = 0; k < num_topk; ++k) {
            const int expert_idx =
                static_cast<int>(topk_idx[token_idx * num_topk + k]);
            if (expert_idx < 0) continue;
            const int dst_rank = expert_idx / num_experts_per_rank;
            bool duplicate_rank = false;
            for (int i = 0; i < num_seen; ++i)
                duplicate_rank |= (seen_ranks[i] == dst_rank);
            if (!duplicate_rank) {
                seen_ranks[num_seen++] = dst_rank;
                const int slot = atomicAdd(
                    layout.get_scaleup_atomic_sender_counter() + dst_rank, 1);
                dst_buffer_slot_idx[token_idx * num_topk + k] =
                    rank_idx * num_max_tokens_per_rank + slot;
                atomicAdd(reinterpret_cast<unsigned long long*>(
                              layout.get_scaleup_rank_count_ptr<true>() +
                              dst_rank),
                          1ULL);
            }
            atomicAdd(reinterpret_cast<unsigned long long*>(
                          layout.get_scaleup_expert_count_ptr<true>() +
                          expert_idx),
                      1ULL);
        }
    }
}

__global__ void musa_elastic_publish_counts_kernel(
    elastic::transport::IbgdaOps::Context comm_ctx, void* workspace,
    int rank_idx,
    int num_scaleup_ranks, int num_experts) {
    const auto layout = elastic::layout::WorkspaceLayout(
        workspace, 1, num_scaleup_ranks, num_experts);
    const int num_experts_per_rank = num_experts / num_scaleup_ranks;
    const auto gin = elastic::transport::IbgdaOps(
        comm_ctx, 0, 0, 1, 0, rank_idx, num_scaleup_ranks, num_scaleup_ranks);
    const int tid = blockIdx.x * blockDim.x + threadIdx.x;
    const int stride = blockDim.x * gridDim.x;
    for (int dst_rank = tid; dst_rank < num_scaleup_ranks; dst_rank += stride) {
        const auto count = static_cast<int>(
            layout.get_scaleup_rank_count_ptr<true>()[dst_rank]);
        auto* dst = reinterpret_cast<int*>(
            layout.get_scaleup_rank_count_ptr<false>() + rank_idx);
        const auto encoded_count =
            elastic::math::encode_decode_positive(count);
        if (dst_rank == rank_idx) {
            elastic::ptx::st_release_sys<int>(dst, encoded_count);
        } else {
            gin.put_value<elastic::transport::ScaleupTeam>(
                dst, encoded_count, dst_rank, 0);
        }
    }
    for (int expert_idx = tid; expert_idx < num_experts; expert_idx += stride) {
        const int dst_rank = expert_idx / num_experts_per_rank;
        const int local_expert_idx = expert_idx % num_experts_per_rank;
        const auto count = static_cast<int>(
            layout.get_scaleup_expert_count_ptr<true>()[expert_idx]);
        auto* dst = reinterpret_cast<int*>(
            layout.get_scaleup_expert_count_ptr<false>() +
            rank_idx * num_experts_per_rank + local_expert_idx);
        const auto encoded_count =
            elastic::math::encode_decode_positive(count);
        if (dst_rank == rank_idx) {
            elastic::ptx::st_release_sys<int>(dst, encoded_count);
        } else {
            gin.put_value<elastic::transport::ScaleupTeam>(
                dst, encoded_count, dst_rank, 0);
        }
    }
}

__global__ void musa_elastic_wait_prefix_counts_kernel(
    void* workspace, int* psum_num_recv_tokens_per_scaleup_rank,
    int* psum_num_recv_tokens_per_expert, int rank_idx, int num_scaleup_ranks,
    int num_experts, int expert_alignment, int64_t timeout_cycles) {
    (void)rank_idx;
    const auto layout = elastic::layout::WorkspaceLayout(
        workspace, 1, num_scaleup_ranks, num_experts);
    const int num_experts_per_rank = num_experts / num_scaleup_ranks;
    if (threadIdx.x == 0 && blockIdx.x == 0) {
        int psum = 0;
        for (int src_rank = 0; src_rank < num_scaleup_ranks; ++src_rank) {
            auto* ptr = layout.get_scaleup_rank_count_ptr<false>() + src_rank;
            const auto start_clock = clock64();
            auto* word_ptr = reinterpret_cast<int*>(ptr);
            int count = elastic::math::encode_decode_positive(
                elastic::ptx::ld_acquire_sys<int>(word_ptr));
            while (!elastic::math::is_decoded_positive_ready(count)) {
                if (timeout_cycles >= 0 &&
                    clock64() - start_clock >= timeout_cycles) {
                    printf("MUSA prepare rank-count timeout, self=%d src=%d decoded=%d\n",
                           rank_idx, src_rank, count);
                    count = 0;
                    break;
                }
                count = elastic::math::encode_decode_positive(
                    elastic::ptx::ld_acquire_sys<int>(word_ptr));
            }
            *ptr = 0;
            psum += count;
            psum_num_recv_tokens_per_scaleup_rank[src_rank] = psum;
        }
        psum = 0;
        psum_num_recv_tokens_per_expert[0] = 0;
        for (int expert_idx = 0; expert_idx < num_experts_per_rank;
             ++expert_idx) {
            int count = 0;
            for (int src_rank = 0; src_rank < num_scaleup_ranks; ++src_rank) {
                auto* ptr = layout.get_scaleup_expert_count_ptr<false>() +
                            src_rank * num_experts_per_rank + expert_idx;
                const auto start_clock = clock64();
                auto* word_ptr = reinterpret_cast<int*>(ptr);
                int encoded_count = elastic::math::encode_decode_positive(
                    elastic::ptx::ld_acquire_sys<int>(word_ptr));
                while (!elastic::math::is_decoded_positive_ready(encoded_count)) {
                    if (timeout_cycles >= 0 &&
                        clock64() - start_clock >= timeout_cycles) {
                        printf("MUSA prepare expert-count timeout, self=%d src=%d expert=%d decoded=%d\n",
                               rank_idx, src_rank, expert_idx, encoded_count);
                        encoded_count = 0;
                        break;
                    }
                    encoded_count = elastic::math::encode_decode_positive(
                        elastic::ptx::ld_acquire_sys<int>(word_ptr));
                }
                count += encoded_count;
                *ptr = 0;
            }
            psum += elastic::math::align(count, expert_alignment);
            psum_num_recv_tokens_per_expert[expert_idx + 1] = psum;
        }
    }
}

void launch_musa_elastic_prepare_dispatch(
    const int64_t* topk_idx, int* psum_num_recv_tokens_per_scaleup_rank,
    int* psum_num_recv_tokens_per_expert, int* dst_buffer_slot_idx,
    int num_tokens, int num_max_tokens_per_rank, int num_experts, int num_topk,
    int expert_alignment,
    const elastic::transport::IbgdaOps::Context& comm_ctx,
    const ElasticLaunchContext& ctx, cudaStream_t stream) {
    constexpr int kThreads = 256;
    const int blocks = std::max(1, std::min(128, ceil_div(num_tokens, kThreads)));
    musa_elastic_prepare_init_kernel<<<blocks, kThreads, 0, stream>>>(
        ctx.workspace, ctx.num_scaleup_ranks, num_experts);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
    // Each rank clears its local receive-count slots in the init kernel above.
    // Without a cross-rank phase boundary, a fast peer may publish counts into
    // this rank while its init kernel is still clearing the same slots, losing
    // the peer write.  CUDA's cooperative prologue gets this ordering from grid
    // synchronization; MUSA needs an explicit scale-up barrier before publish.
    musa_elastic_prepare_clear_barrier_kernel<<<1, kThreads, 0, stream>>>(
        comm_ctx, ctx.workspace, ctx.scaleup_rank_idx, ctx.num_scaleup_ranks,
        num_experts, ctx.timeout_cycles);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
    musa_elastic_assign_slots_kernel<<<blocks, kThreads, 0, stream>>>(
        topk_idx, dst_buffer_slot_idx, ctx.workspace, num_tokens,
        num_max_tokens_per_rank, num_experts, num_topk, ctx.num_scaleup_ranks,
        ctx.scaleup_rank_idx);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
    musa_elastic_publish_counts_kernel<<<blocks, kThreads, 0, stream>>>(
        comm_ctx, ctx.workspace, ctx.scaleup_rank_idx, ctx.num_scaleup_ranks,
        num_experts);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
    musa_elastic_wait_prefix_counts_kernel<<<1, 1, 0, stream>>>(
        ctx.workspace, psum_num_recv_tokens_per_scaleup_rank,
        psum_num_recv_tokens_per_expert, ctx.scaleup_rank_idx,
        ctx.num_scaleup_ranks, num_experts, expert_alignment,
        ctx.timeout_cycles);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
}

#endif

#ifndef MOONCAKE_EP_USE_MUSA
struct ConfiguredKernelAttribute {
    const void* kernel = nullptr;
    int device_id = -1;
    int max_dynamic_smem_bytes = 0;
};

std::mutex configured_kernel_attributes_mutex;
std::vector<ConfiguredKernelAttribute> configured_kernel_attributes;

template <typename Kernel>
void configure_kernel_dynamic_smem_once(Kernel kernel, int device_id,
                                        int smem_bytes) {
    const auto* kernel_ptr = reinterpret_cast<const void*>(kernel);
    std::lock_guard<std::mutex> lock(configured_kernel_attributes_mutex);
    for (auto& entry : configured_kernel_attributes) {
        if (entry.kernel == kernel_ptr && entry.device_id == device_id) {
            if (entry.max_dynamic_smem_bytes >= smem_bytes) return;
            CUDA_CHECK(cudaFuncSetAttribute(
                kernel, cudaFuncAttributeMaxDynamicSharedMemorySize,
                smem_bytes));
            entry.max_dynamic_smem_bytes = smem_bytes;
            return;
        }
    }
    CUDA_CHECK(cudaFuncSetAttribute(
        kernel, cudaFuncAttributeMaxDynamicSharedMemorySize, smem_bytes));
    configured_kernel_attributes.push_back(
        {kernel_ptr, device_id, smem_bytes});
}
#endif

template <typename Kernel, typename... Args>
void launch_cooperative(Kernel kernel, int device_id, int num_sms,
                        int num_threads, int smem_bytes, cudaStream_t stream,
                        Args... args) {
#ifndef MOONCAKE_EP_USE_MUSA
    configure_kernel_dynamic_smem_once(kernel, device_id, smem_bytes);
#else
    (void)device_id;
#endif
#ifdef MOONCAKE_EP_USE_MUSA
    kernel<<<num_sms, num_threads, smem_bytes, stream>>>(args...);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
#else
    cudaLaunchConfig_t cfg = {{num_sms, 1, 1}, {num_threads, 1, 1},
                              static_cast<unsigned int>(smem_bytes), stream,
                              nullptr, 0};
    cudaLaunchAttribute attr[1];
    attr[0].id = cudaLaunchAttributeCooperative;
    attr[0].val.cooperative = 1;
    cfg.attrs = attr;
    cfg.numAttrs = 1;
    CUDA_RUNTIME_CHECK(cudaLaunchKernelEx(&cfg, kernel, args...));
#endif
}

[[noreturn]] void unsupported_elastic_config(const char* op, int hidden,
                                             int num_experts, int num_topk,
                                             int num_max_tokens_per_rank,
                                             int num_sms, int ranks) {
    throw std::runtime_error(
        std::string("Unsupported Mooncake elastic ") + op +
        " static-template config: hidden=" + std::to_string(hidden) +
        ", experts=" + std::to_string(num_experts) +
        ", topk=" + std::to_string(num_topk) +
        ", max_tokens=" + std::to_string(num_max_tokens_per_rank) +
        ", num_sms=" + std::to_string(num_sms) +
        ", ranks=" + std::to_string(ranks));
}

}  // namespace

#ifdef USE_NCCL_DEVICE
void launch_nccl_elastic_recovery_fence(const ElasticLaunchContext& ctx,
                                         uint64_t alive_scaleout_mask,
                                         uint64_t recovery_epoch,
                                         cudaStream_t stream) {
    if (ctx.num_ranks == 1) return;
    nccl_elastic_recovery_fence_kernel<<<1, 128, 0, stream>>>(
        ctx, alive_scaleout_mask, recovery_epoch);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
}

void launch_nccl_elastic_recovery_cleanup(const ElasticLaunchContext& ctx,
                                           uint64_t fenced_scaleout_mask,
                                           uint64_t active_scaleout_mask,
                                           uint64_t active_scaleup_mask,
                                           int max_channels_used,
                                           cudaStream_t stream) {
    nccl_elastic_recovery_cleanup_kernel<<<1, 128, 0, stream>>>(
        ctx, fenced_scaleout_mask, active_scaleout_mask, active_scaleup_mask,
        max_channels_used);
    CUDA_RUNTIME_CHECK(cudaGetLastError());
}
#endif

void launch_elastic_dispatch_deterministic_prologue(
    const int64_t* topk_idx, int* rank_count_buffer, int* dst_buffer_slot_idx,
    int num_tokens,
    int num_max_tokens_per_rank, int num_experts, int num_topk,
    int scaleup_rank_idx, int num_scaleup_ranks, int num_sms,
    int num_smem_bytes, const ElasticLaunchContext& ctx, cudaStream_t stream) {
    constexpr int kNumWarps = kElasticNumEpilogueWarps;
    const int smem_bytes = (1 + 2 * kNumWarps) * num_scaleup_ranks * sizeof(int);
    (void)num_smem_bytes;

    const elastic::DispatchDeterministicPrologueKernelArgs args {
        const_cast<int64_t*>(topk_idx),
        rank_count_buffer,
        dst_buffer_slot_idx,
        num_tokens,
        scaleup_rank_idx,
        kernel_fault(ctx),
    };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    jit::launch_elastic_dispatch_prologue_jit(
        kNumWarps, num_sms, num_scaleup_ranks, num_max_tokens_per_rank,
        num_experts, num_topk, smem_bytes, args, stream);
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    constexpr int kNumThreads = kNumWarps * 32;
#ifdef MOONCAKE_EP_USE_MUSA
    constexpr int device_id = 0;
#else
    int device_id = -1;
    CUDA_CHECK(cudaGetDevice(&device_id));
#endif

#define LAUNCH_PROLOGUE(HIDDEN, EXPERTS, TOPK, MAXTOK, SMS, RANKS)             \
    do {                                                                       \
        auto kernel = elastic::dispatch_deterministic_prologue<                \
            SMS, kNumWarps, RANKS, MAXTOK, EXPERTS, TOPK>;                    \
        launch_cooperative(kernel, device_id, SMS, kNumThreads, smem_bytes, stream,       \
                           args);                                              \
    } while (false)

#define TRY_PROLOGUE(H, E, K, M, S, R)                                         \
    if (hidden == H && num_experts == E && num_topk == K &&                    \
        num_max_tokens_per_rank == M && num_sms == S &&                       \
        num_scaleup_ranks == R) {                                             \
        LAUNCH_PROLOGUE(H, E, K, M, S, R);                                     \
        return;                                                               \
    }

    const int hidden = 0;
    (void)hidden;
#ifdef MOONCAKE_EP_USE_MUSA
    // Keep the MUSA compile set intentionally small while validating the
    // native elastic scale-up path; MUSA non-hybrid dispatch prepares slots in
    // a separate kernel and does not call this CUDA cooperative prologue.
    TRY_PROLOGUE(0, 256, 8, 128, 24, 2);
    TRY_PROLOGUE(0, 256, 8, 128, 24, 8);
#else
    // Common production MoE shapes; hidden is irrelevant for this prologue.
    TRY_PROLOGUE(0, 256, 8, 128, 24, 8);
    TRY_PROLOGUE(0, 256, 8, 128, 24, 2);
#endif

#undef TRY_PROLOGUE
#undef LAUNCH_PROLOGUE
    unsupported_elastic_config("deterministic_prologue", 0, num_experts,
                               num_topk, num_max_tokens_per_rank, num_sms,
                               num_scaleup_ranks);
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
}

void launch_mooncake_elastic_dispatch(
    void* x, void* sf, int64_t* topk_idx, float* topk_weights,
    int64_t* copied_topk_idx, int* cumulative_local_expert_recv_stats,
    int* psum_num_recv_tokens_per_scaleup_rank,
    int* psum_num_recv_tokens_per_expert, int* dst_buffer_slot_idx,
    int* token_metadata_at_forward, int num_tokens,
    int num_max_tokens_per_rank, int hidden, int elem_size, int num_sf_packs,
    int sf_token_stride, int sf_hidden_stride, int num_experts, int num_topk,
    int expert_alignment, int num_sms, int num_channels_per_sm,
    int num_smem_bytes, bool cached_mode, bool deterministic,
    bool do_cpu_sync, const ElasticLaunchContext& ctx, cudaStream_t stream) {
    using elastic::transport::IbgdaOps;
#ifdef USE_NCCL_DEVICE
    using elastic::transport::NcclOps;
    const int num_dispatch_warps = ctx.backend == ElasticTransportBackend::kNccl
                                       ? NcclOps::kNumDispatchWarps
                                       : IbgdaOps::kNumDispatchWarps;
#else
    if (ctx.backend != ElasticTransportBackend::kIbgda)
        throw std::invalid_argument(
            "Mooncake EP was built without NCCL device backend support");
    const int num_dispatch_warps = IbgdaOps::kNumDispatchWarps;
#endif

#ifdef MOONCAKE_EP_USE_MUSA
    const bool musa_use_prepared_slots = !cached_mode && ctx.num_scaleout_ranks == 1;
#else
    const bool musa_use_prepared_slots = false;
#endif
    const bool effective_cached_mode = cached_mode || musa_use_prepared_slots;
    const int num_notify_warps = effective_cached_mode ? 0 : kElasticNumNotifyWarps;
    const int smem_bytes = std::max(
        num_smem_bytes,
        dispatch_smem_bytes(hidden, elem_size, num_sf_packs, num_topk,
                            ctx.num_scaleup_ranks, num_experts,
                            num_notify_warps, num_dispatch_warps));
    const bool reuse_slot_indices = effective_cached_mode || deterministic;
    (void)num_channels_per_sm;

#ifdef MOONCAKE_EP_USE_MUSA
    if (musa_use_prepared_slots) {
        launch_musa_elastic_prepare_dispatch(
            topk_idx, psum_num_recv_tokens_per_scaleup_rank,
            psum_num_recv_tokens_per_expert, dst_buffer_slot_idx, num_tokens,
            num_max_tokens_per_rank, num_experts, num_topk, expert_alignment,
            make_comm_ctx(ctx), ctx, stream);
    }
#endif

    // Neither the JIT nor the prebuilt path instantiates these modes.
    if (expert_alignment != 1 || do_cpu_sync)
        unsupported_elastic_config("dispatch", hidden, num_experts, num_topk,
                                   num_max_tokens_per_rank, num_sms,
                                   ctx.num_scaleup_ranks);

#ifndef MOONCAKE_EP_USE_MUSA
    if (ctx.num_scaleout_ranks != 1) {
        const bool hybrid_reuse_slot_indices = cached_mode;
#ifdef USE_NCCL_DEVICE
        const int hybrid_scaleout_warps =
            ctx.backend == ElasticTransportBackend::kNccl
                ? NcclOps::kNumHybridScaleoutWarps
                : IbgdaOps::kNumHybridScaleoutWarps;
        const int hybrid_forward_warps =
            ctx.backend == ElasticTransportBackend::kNccl
                ? NcclOps::kNumHybridForwardWarps
                : IbgdaOps::kNumHybridForwardWarps;
#else
        const int hybrid_scaleout_warps = IbgdaOps::kNumHybridScaleoutWarps;
        const int hybrid_forward_warps = IbgdaOps::kNumHybridForwardWarps;
#endif
        const int hybrid_smem_bytes = std::max(
            num_smem_bytes,
            dispatch_smem_bytes(hidden, elem_size, num_sf_packs, num_topk,
                                ctx.num_scaleout_ranks * ctx.num_scaleup_ranks,
                                num_experts, num_notify_warps,
                                hybrid_scaleout_warps + hybrid_forward_warps));

#ifdef USE_NCCL_DEVICE
        if (ctx.backend == ElasticTransportBackend::kNccl) {
            const elastic::HybridDispatchKernelArgs<NcclOps> args {
                x,
                static_cast<sf_pack_t*>(sf),
                topk_idx,
                topk_weights,
                copied_topk_idx,
                cumulative_local_expert_recv_stats,
                psum_num_recv_tokens_per_scaleup_rank,
                psum_num_recv_tokens_per_expert,
                dst_buffer_slot_idx,
                token_metadata_at_forward,
                num_tokens,
                sf_token_stride,
                sf_hidden_stride,
                ctx.nccl,
                ctx.buffer,
                ctx.workspace,
                ctx.mapped_host_workspace,
                ctx.scaleout_rank_idx,
                ctx.scaleup_rank_idx,
                kernel_fault(ctx),
            };
            jit::launch_elastic_hybrid_dispatch_jit(
                ctx.backend, hybrid_reuse_slot_indices, num_notify_warps,
                hybrid_scaleout_warps, hybrid_forward_warps, num_sms,
                ctx.num_scaleout_ranks, ctx.num_scaleup_ranks,
                hidden * elem_size, num_sf_packs, num_max_tokens_per_rank,
                num_experts, num_topk, hybrid_smem_bytes, &args, stream);
            return;
        }
#endif

        const elastic::HybridDispatchKernelArgs<IbgdaOps> args {
            x,
            static_cast<sf_pack_t*>(sf),
            topk_idx,
            topk_weights,
            copied_topk_idx,
            cumulative_local_expert_recv_stats,
            psum_num_recv_tokens_per_scaleup_rank,
            psum_num_recv_tokens_per_expert,
            dst_buffer_slot_idx,
            token_metadata_at_forward,
            num_tokens,
            sf_token_stride,
            sf_hidden_stride,
            make_comm_ctx(ctx),
            ctx.buffer,
            ctx.workspace,
            ctx.mapped_host_workspace,
            ctx.scaleout_rank_idx,
            ctx.scaleup_rank_idx,
            kernel_fault(ctx),
        };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
        jit::launch_elastic_hybrid_dispatch_jit(
            ctx.backend, hybrid_reuse_slot_indices, num_notify_warps,
            hybrid_scaleout_warps, hybrid_forward_warps, num_sms,
            ctx.num_scaleout_ranks, ctx.num_scaleup_ranks, hidden * elem_size,
            num_sf_packs, num_max_tokens_per_rank, num_experts, num_topk,
            hybrid_smem_bytes, &args, stream);
        return;
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
        const int hybrid_threads =
            (num_notify_warps + hybrid_scaleout_warps + hybrid_forward_warps) *
            32;

#define LAUNCH_HYBRID_DISPATCH(OPS, HB, SFP, E, K, M, S, SO, SU)               \
        do {                                                                   \
            constexpr int kHiddenBytes = (HB);                                 \
            constexpr int kNumSFPacks = (SFP);                                 \
            if (cached_mode) {                                                 \
                auto kernel = elastic::hybrid_dispatch<OPS,                    \
                    false, true, S, 0, OPS::kNumHybridScaleoutWarps,               \
                    OPS::kNumHybridForwardWarps, SO, SU, kHiddenBytes,       \
                    kNumSFPacks, M, E, K, 1, OPS::kNumQPs,                   \
                    kElasticTimeoutCycles>;                                    \
                launch_cooperative(kernel, ctx.device_id, S, hybrid_threads,                  \
                                   hybrid_smem_bytes, stream, args);           \
            } else if (hybrid_reuse_slot_indices) {                            \
                auto kernel = elastic::hybrid_dispatch<OPS,                    \
                    false, true, S, kElasticNumNotifyWarps,                    \
                    OPS::kNumHybridScaleoutWarps,                              \
                    OPS::kNumHybridForwardWarps, SO, SU, kHiddenBytes,       \
                    kNumSFPacks, M, E, K, 1, OPS::kNumQPs,                   \
                    kElasticTimeoutCycles>;                                    \
                launch_cooperative(kernel, ctx.device_id, S, hybrid_threads,                  \
                                   hybrid_smem_bytes, stream, args);           \
            } else {                                                           \
                auto kernel = elastic::hybrid_dispatch<OPS,                    \
                    false, false, S, kElasticNumNotifyWarps,                   \
                    OPS::kNumHybridScaleoutWarps,                              \
                    OPS::kNumHybridForwardWarps, SO, SU, kHiddenBytes,       \
                    kNumSFPacks, M, E, K, 1, OPS::kNumQPs,                   \
                    kElasticTimeoutCycles>;                                    \
                launch_cooperative(kernel, ctx.device_id, S, hybrid_threads,                  \
                                   hybrid_smem_bytes, stream, args);           \
            }                                                                  \
        } while (false)

#define TRY_HYBRID_DISPATCH_TYPED(OPS, H, E, K, M, S, SO, SU, EL, SFP)         \
        if (hidden == H && num_experts == E && num_topk == K &&                \
            num_max_tokens_per_rank == M && num_sms == S &&                   \
            ctx.num_scaleout_ranks == SO && ctx.num_scaleup_ranks == SU &&     \
            elem_size == EL && num_sf_packs == SFP && expert_alignment == 1 && \
            !do_cpu_sync) {                                                    \
            LAUNCH_HYBRID_DISPATCH(OPS, (H) * (EL), SFP, E, K, M, S, SO, SU);  \
            return;                                                            \
        }

#define TRY_HYBRID_DISPATCH(OPS, H, E, K, M, S, SO, SU)                        \
        TRY_HYBRID_DISPATCH_TYPED(OPS, H, E, K, M, S, SO, SU,                  \
                                  static_cast<int>(sizeof(nv_bfloat16)), 0);   \
        TRY_HYBRID_DISPATCH_TYPED(OPS, H, E, K, M, S, SO, SU, 1, (H) / 128)

#define TRY_HYBRID_DISPATCH_SHAPE(OPS, H, E, K, M, S)                          \
        TRY_HYBRID_DISPATCH(OPS, H, E, K, M, S, 2, 4);                         \
        TRY_HYBRID_DISPATCH(OPS, H, E, K, M, S, 2, 8);                         \
        TRY_HYBRID_DISPATCH(OPS, H, E, K, M, S, 4, 4)

        TRY_HYBRID_DISPATCH_SHAPE(IbgdaOps, 4096, 256, 8, 128, 24);

#undef TRY_HYBRID_DISPATCH_SHAPE
#undef TRY_HYBRID_DISPATCH
#undef TRY_HYBRID_DISPATCH_TYPED
#undef LAUNCH_HYBRID_DISPATCH
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    }
#endif

#ifdef USE_NCCL_DEVICE
    if (ctx.backend == ElasticTransportBackend::kNccl) {
        const elastic::DispatchKernelArgs<NcclOps> args {
            x,
            static_cast<sf_pack_t*>(sf),
            topk_idx,
            topk_weights,
            copied_topk_idx,
            cumulative_local_expert_recv_stats,
            psum_num_recv_tokens_per_scaleup_rank,
            psum_num_recv_tokens_per_expert,
            dst_buffer_slot_idx,
            num_tokens,
            sf_token_stride,
            sf_hidden_stride,
            ctx.nccl,
            ctx.buffer,
            ctx.workspace,
            ctx.mapped_host_workspace,
            ctx.scaleup_rank_idx,
            kernel_fault(ctx),
        };
        jit::launch_elastic_dispatch_jit(
            ctx.backend, reuse_slot_indices, num_notify_warps,
            num_dispatch_warps, num_sms, ctx.num_scaleup_ranks,
            hidden * elem_size, num_sf_packs, num_max_tokens_per_rank,
            num_experts, num_topk, smem_bytes, &args, stream);
        return;
    }
#endif

    const elastic::DispatchKernelArgs<IbgdaOps> args {
        x,
        static_cast<sf_pack_t*>(sf),
        topk_idx,
        topk_weights,
        copied_topk_idx,
        cumulative_local_expert_recv_stats,
        psum_num_recv_tokens_per_scaleup_rank,
        psum_num_recv_tokens_per_expert,
        dst_buffer_slot_idx,
        num_tokens,
        sf_token_stride,
        sf_hidden_stride,
        make_comm_ctx(ctx),
        ctx.buffer,
        ctx.workspace,
        ctx.mapped_host_workspace,
        ctx.scaleup_rank_idx,
        kernel_fault(ctx),
    };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    jit::launch_elastic_dispatch_jit(
        ctx.backend, reuse_slot_indices, num_notify_warps, num_dispatch_warps,
        num_sms, ctx.num_scaleup_ranks, hidden * elem_size, num_sf_packs,
        num_max_tokens_per_rank, num_experts, num_topk, smem_bytes, &args,
        stream);
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    // MUSA / MACA builds have no NCCL backend.
    using Ops = IbgdaOps;
    const int num_threads = (num_notify_warps + num_dispatch_warps) * 32;

#define LAUNCH_DISPATCH(HB, SFP, E, K, M, S, R)                                \
    do {                                                                       \
        constexpr int kHiddenBytes = (HB);                                     \
        constexpr int kNumSFPacks = (SFP);                                     \
        if (effective_cached_mode) {                                           \
            auto kernel = elastic::dispatch<Ops,                               \
                true, false, true, S, 0, Ops::kNumDispatchWarps, R,          \
                kHiddenBytes, kNumSFPacks, M, E, K, 1, Ops::kNumQPs,         \
                kElasticTimeoutCycles>;                                        \
            launch_cooperative(kernel, ctx.device_id, S, num_threads, smem_bytes, stream, args); \
        } else if (reuse_slot_indices) {                                       \
            auto kernel = elastic::dispatch<Ops,                               \
                true, false, true, S, kElasticNumNotifyWarps,                  \
                Ops::kNumDispatchWarps, R, kHiddenBytes, kNumSFPacks, M, E, K, 1, \
                Ops::kNumQPs, kElasticTimeoutCycles>;                       \
            launch_cooperative(kernel, ctx.device_id, S, num_threads, smem_bytes, stream, args); \
        } else {                                                               \
            auto kernel = elastic::dispatch<Ops,                               \
                true, false, false, S, kElasticNumNotifyWarps,                 \
                Ops::kNumDispatchWarps, R, kHiddenBytes, kNumSFPacks, M, E, K, 1, \
                Ops::kNumQPs, kElasticTimeoutCycles>;                       \
            launch_cooperative(kernel, ctx.device_id, S, num_threads, smem_bytes, stream, args); \
        }                                                                      \
    } while (false)

#define TRY_DISPATCH_TYPED(H, E, K, M, S, R, EL, SFP)                          \
    if (hidden == H && num_experts == E && num_topk == K &&                    \
        num_max_tokens_per_rank == M && num_sms == S &&                       \
        ctx.num_scaleup_ranks == R && elem_size == EL &&                       \
        num_sf_packs == SFP && expert_alignment == 1 && !do_cpu_sync) {        \
        LAUNCH_DISPATCH((H) * (EL), SFP, E, K, M, S, R);                       \
        return;                                                               \
    }

#define TRY_DISPATCH(H, E, K, M, S, R)                                         \
    TRY_DISPATCH_TYPED(H, E, K, M, S, R, static_cast<int>(sizeof(nv_bfloat16)), 0); \
    TRY_DISPATCH_TYPED(H, E, K, M, S, R, 1, (H) / 128)

#ifdef MOONCAKE_EP_USE_MUSA
    TRY_DISPATCH_TYPED(4096, 256, 8, 128, 24, 2,
                       static_cast<int>(sizeof(nv_bfloat16)), 0);
    TRY_DISPATCH_TYPED(4096, 256, 8, 128, 24, 8,
                       static_cast<int>(sizeof(nv_bfloat16)), 0);
#else
    TRY_DISPATCH(4096, 256, 8, 128, 24, 8);
    TRY_DISPATCH(4096, 256, 8, 128, 24, 2);
#endif

#undef TRY_DISPATCH
#undef TRY_DISPATCH_TYPED
#undef LAUNCH_DISPATCH
    unsupported_elastic_config("dispatch", hidden, num_experts, num_topk,
                               num_max_tokens_per_rank, num_sms,
                               ctx.num_scaleup_ranks);
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
}

void launch_mooncake_elastic_dispatch_copy_epilogue(
    void* recv_x, void* recv_sf, int64_t* recv_topk_idx,
    float* recv_topk_weights, int* recv_src_metadata,
    int* channel_linked_list, int num_recv_tokens, int num_max_tokens_per_rank,
    int hidden, int elem_size, int num_sf_packs, int recv_sf_token_stride,
    int recv_sf_hidden_stride, int num_experts, int num_topk, int num_sms,
    int num_epilogue_sms, int num_smem_bytes, int num_channels, bool do_expand,
    bool cached_mode,
    const ElasticLaunchContext& ctx, int* psum_num_recv_tokens_per_scaleup_rank,
    int* psum_num_recv_tokens_per_expert, cudaStream_t stream) {
    using elastic::transport::IbgdaOps;
#ifdef USE_NCCL_DEVICE
    using elastic::transport::NcclOps;
    const int num_epilogue_warps =
        ctx.backend == ElasticTransportBackend::kNccl
            ? NcclOps::kNumDispatchEpilogueWarps
            : IbgdaOps::kNumDispatchEpilogueWarps;
#else
    const int num_epilogue_warps = IbgdaOps::kNumDispatchEpilogueWarps;
#endif
    const int smem_bytes = std::max(
        num_smem_bytes,
        dispatch_epilogue_smem_bytes(hidden, elem_size, num_sf_packs, num_topk,
                                     num_epilogue_warps));

    const elastic::DispatchCopyEpilogueKernelArgs args {
        ctx.buffer,
        ctx.workspace,
        psum_num_recv_tokens_per_scaleup_rank,
        psum_num_recv_tokens_per_expert,
        recv_x,
        static_cast<sf_pack_t*>(recv_sf),
        recv_topk_idx,
        recv_topk_weights,
        recv_src_metadata,
        channel_linked_list,
        num_recv_tokens,
        recv_sf_token_stride,
        recv_sf_hidden_stride,
        ctx.scaleout_rank_idx,
        ctx.scaleup_rank_idx,
        kernel_fault(ctx),
    };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    // Expand mode ignores cached_mode and only the hybrid layout has channels,
    // matching the instantiations of the prebuilt path.
    jit::launch_elastic_dispatch_copy_epilogue_jit(
        do_expand, cached_mode && !do_expand,
        ctx.num_scaleout_ranks != 1 ? num_channels : 1, num_epilogue_warps,
        num_epilogue_sms, ctx.num_scaleout_ranks, ctx.num_scaleup_ranks,
        hidden * elem_size, num_sf_packs, num_max_tokens_per_rank, num_experts,
        num_topk, smem_bytes, args, stream);
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    // MUSA / MACA builds have no NCCL backend.
    constexpr int kNumEpilogueWarps = IbgdaOps::kNumDispatchEpilogueWarps;
    const int num_threads = kNumEpilogueWarps * 32;

#ifndef MOONCAKE_EP_USE_MUSA
    if (ctx.num_scaleout_ranks != 1) {
#define LAUNCH_HYBRID_DISPATCH_EPILOGUE(HB, SFP, E, K, M, S, SO, SU, C)         \
        do {                                                                   \
            constexpr int kHiddenBytes = (HB);                                 \
            constexpr int kNumSFPacks = (SFP);                                 \
            auto kernel = do_expand ?                                          \
                elastic::dispatch_copy_epilogue<                               \
                    true, false, 0, C, kNumEpilogueWarps, SO, SU,       \
                    kHiddenBytes, kNumSFPacks, M, E, K> :                      \
                (cached_mode ?                                                 \
                    elastic::dispatch_copy_epilogue<                           \
                        false, true, 0, C, kNumEpilogueWarps, SO, SU,   \
                        kHiddenBytes, kNumSFPacks, M, E, K> :                  \
                    elastic::dispatch_copy_epilogue<                           \
                        false, false, 0, C, kNumEpilogueWarps, SO, SU,  \
                        kHiddenBytes, kNumSFPacks, M, E, K>);                  \
            launch_cooperative(kernel, ctx.device_id, num_epilogue_sms, num_threads,          \
                               smem_bytes, stream, args);                      \
        } while (false)

#define TRY_HYBRID_DISPATCH_EPILOGUE_TYPED(H, E, K, M, S, SO, SU, EL, SFP, CPS) \
        if (hidden == H && num_experts == E && num_topk == K &&                \
            num_max_tokens_per_rank == M && num_sms == S &&                   \
            ctx.num_scaleout_ranks == SO && ctx.num_scaleup_ranks == SU &&     \
            elem_size == EL && num_sf_packs == SFP &&                          \
            num_channels == (S) * (CPS)) {                                     \
            LAUNCH_HYBRID_DISPATCH_EPILOGUE((H) * (EL), SFP, E, K, M, S, SO, SU, \
                                            (S) * (CPS));                       \
            return;                                                            \
        }

#define TRY_HYBRID_DISPATCH_EPILOGUE(H, E, K, M, S, SO, SU, CPS)               \
        TRY_HYBRID_DISPATCH_EPILOGUE_TYPED(H, E, K, M, S, SO, SU,              \
                                           static_cast<int>(sizeof(nv_bfloat16)), 0, CPS); \
        TRY_HYBRID_DISPATCH_EPILOGUE_TYPED(H, E, K, M, S, SO, SU, 1, (H) / 128, CPS)

#define TRY_HYBRID_DISPATCH_EPILOGUE_SHAPE(H, E, K, M, S, CPS)                 \
        TRY_HYBRID_DISPATCH_EPILOGUE(H, E, K, M, S, 2, 4, CPS);                \
        TRY_HYBRID_DISPATCH_EPILOGUE(H, E, K, M, S, 2, 8, CPS);                \
        TRY_HYBRID_DISPATCH_EPILOGUE(H, E, K, M, S, 4, 4, CPS)

        TRY_HYBRID_DISPATCH_EPILOGUE_SHAPE(4096, 256, 8, 128, 24, 4);

#undef TRY_HYBRID_DISPATCH_EPILOGUE_SHAPE
#undef TRY_HYBRID_DISPATCH_EPILOGUE
#undef TRY_HYBRID_DISPATCH_EPILOGUE_TYPED
#undef LAUNCH_HYBRID_DISPATCH_EPILOGUE
    }
#endif

#define LAUNCH_DISPATCH_EPILOGUE(HB, SFP, E, K, M, S, R)                       \
    do {                                                                       \
        constexpr int kHiddenBytes = (HB);                                     \
        constexpr int kNumSFPacks = (SFP);                                     \
        auto kernel = do_expand ?                                              \
            elastic::dispatch_copy_epilogue<                                   \
                true, false, 0, 1, kNumEpilogueWarps, 1, R,             \
                kHiddenBytes, kNumSFPacks, M, E, K> :                          \
            (cached_mode ?                                                     \
                elastic::dispatch_copy_epilogue<                               \
                    false, true, 0, 1, kNumEpilogueWarps, 1, R,         \
                    kHiddenBytes, kNumSFPacks, M, E, K> :                      \
                elastic::dispatch_copy_epilogue<                               \
                    false, false, 0, 1, kNumEpilogueWarps, 1, R,        \
                    kHiddenBytes, kNumSFPacks, M, E, K>);                      \
        launch_cooperative(kernel, ctx.device_id, num_epilogue_sms, num_threads,              \
                           smem_bytes, stream, args);                          \
    } while (false)

#define TRY_DISPATCH_EPILOGUE_TYPED(H, E, K, M, S, R, EL, SFP)                 \
    if (hidden == H && num_experts == E && num_topk == K &&                    \
        num_max_tokens_per_rank == M && num_sms == S &&                       \
        ctx.num_scaleup_ranks == R && elem_size == EL &&                       \
        num_sf_packs == SFP) {                                                 \
        LAUNCH_DISPATCH_EPILOGUE((H) * (EL), SFP, E, K, M, S, R);              \
        return;                                                               \
    }

#define TRY_DISPATCH_EPILOGUE(H, E, K, M, S, R)                                \
    TRY_DISPATCH_EPILOGUE_TYPED(H, E, K, M, S, R, static_cast<int>(sizeof(nv_bfloat16)), 0); \
    TRY_DISPATCH_EPILOGUE_TYPED(H, E, K, M, S, R, 1, (H) / 128)

#ifdef MOONCAKE_EP_USE_MUSA
    TRY_DISPATCH_EPILOGUE_TYPED(4096, 256, 8, 128, 24, 2,
                                static_cast<int>(sizeof(nv_bfloat16)), 0);
    TRY_DISPATCH_EPILOGUE_TYPED(4096, 256, 8, 128, 24, 8,
                                static_cast<int>(sizeof(nv_bfloat16)), 0);
#else
    TRY_DISPATCH_EPILOGUE(4096, 256, 8, 128, 24, 8);
    TRY_DISPATCH_EPILOGUE(4096, 256, 8, 128, 24, 2);
#endif

#undef TRY_DISPATCH_EPILOGUE
#undef TRY_DISPATCH_EPILOGUE_TYPED
#undef LAUNCH_DISPATCH_EPILOGUE
    unsupported_elastic_config("dispatch_copy_epilogue", hidden, num_experts,
                               num_topk, num_max_tokens_per_rank, num_sms,
                               ctx.num_scaleup_ranks);
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
}

void* launch_mooncake_elastic_combine(
    void* x, float* topk_weights, int* src_metadata,
    int* psum_num_recv_tokens_per_scaleup_rank,
    int* token_metadata_at_forward, int* channel_linked_list,
    int num_reduced_tokens, int num_max_tokens_per_rank, int hidden,
    int num_experts, int num_topk, int num_sms, int num_smem_bytes,
    int num_channels, bool use_expanded_layout, bool allow_multiple_reduction,
    const ElasticLaunchContext& ctx, cudaStream_t stream) {
    using elastic::transport::IbgdaOps;
#ifdef USE_NCCL_DEVICE
    using elastic::transport::NcclOps;
    const int num_combine_warps = ctx.backend == ElasticTransportBackend::kNccl
                                      ? NcclOps::kNumCombineWarps
                                      : IbgdaOps::kNumCombineWarps;
#else
    if (ctx.backend != ElasticTransportBackend::kIbgda)
        throw std::invalid_argument(
            "Mooncake EP was built without NCCL device backend support");
    const int num_combine_warps = IbgdaOps::kNumCombineWarps;
#endif

    const int smem_bytes = std::max(
        num_smem_bytes, combine_smem_bytes(hidden, num_topk, num_combine_warps));
    (void)token_metadata_at_forward;
    (void)channel_linked_list;

    // CUDA JIT supports both layouts with multiple reduction.
    if (!allow_multiple_reduction)
        unsupported_elastic_config("combine", hidden, num_experts, num_topk,
                                   num_max_tokens_per_rank, num_sms,
                                   ctx.num_scaleup_ranks);

#ifndef MOONCAKE_EP_USE_MUSA
    if (ctx.num_scaleout_ranks != 1) {
#ifdef USE_NCCL_DEVICE
        const int hybrid_scaleup_warps =
            ctx.backend == ElasticTransportBackend::kNccl
                ? NcclOps::kNumHybridScaleupWarps
                : IbgdaOps::kNumHybridScaleupWarps;
        const int hybrid_forward_warps =
            ctx.backend == ElasticTransportBackend::kNccl
                ? NcclOps::kNumHybridForwardWarps
                : IbgdaOps::kNumHybridForwardWarps;
#else
        const int hybrid_scaleup_warps = IbgdaOps::kNumHybridScaleupWarps;
        const int hybrid_forward_warps = IbgdaOps::kNumHybridForwardWarps;
#endif
        const int hybrid_smem_bytes = std::max(
            num_smem_bytes,
            combine_smem_bytes(hidden, num_topk,
                               hybrid_scaleup_warps + hybrid_forward_warps));
        void* reduce_buffer = hybrid_combine_reduce_buffer_ptr(
            ctx.buffer, hidden, num_topk, num_max_tokens_per_rank,
            ctx.num_scaleout_ranks, ctx.num_scaleup_ranks,
            allow_multiple_reduction);

        // The kernel runs one channel per forward warp on each SM, and the
        // channel linked list is sized for exactly that many channels.
        if (num_channels != num_sms * hybrid_forward_warps ||
            token_metadata_at_forward == nullptr ||
            channel_linked_list == nullptr)
            unsupported_elastic_config("hybrid_combine", hidden, num_experts,
                                       num_topk, num_max_tokens_per_rank,
                                       num_sms, ctx.num_scaleup_ranks);

#ifdef USE_NCCL_DEVICE
        if (ctx.backend == ElasticTransportBackend::kNccl) {
            const elastic::HybridCombineKernelArgs<NcclOps> args {
                static_cast<nv_bfloat16*>(x),
                topk_weights,
                src_metadata,
                psum_num_recv_tokens_per_scaleup_rank,
                token_metadata_at_forward,
                channel_linked_list,
                ctx.nccl,
                ctx.buffer,
                ctx.workspace,
                ctx.scaleout_rank_idx,
                ctx.scaleup_rank_idx,
                num_reduced_tokens,
                kernel_fault(ctx),
            };
            jit::launch_elastic_hybrid_combine_jit(
                ctx.backend, hybrid_scaleup_warps, hybrid_forward_warps,
                num_sms, ctx.num_scaleout_ranks, ctx.num_scaleup_ranks, hidden,
                num_max_tokens_per_rank, num_experts, num_topk,
                use_expanded_layout, hybrid_smem_bytes, &args, stream);
            return reduce_buffer;
        }
#endif

        const elastic::HybridCombineKernelArgs<IbgdaOps> args {
            static_cast<nv_bfloat16*>(x),
            topk_weights,
            src_metadata,
            psum_num_recv_tokens_per_scaleup_rank,
            token_metadata_at_forward,
            channel_linked_list,
            make_comm_ctx(ctx),
            ctx.buffer,
            ctx.workspace,
            ctx.scaleout_rank_idx,
            ctx.scaleup_rank_idx,
            num_reduced_tokens,
            kernel_fault(ctx),
        };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
        jit::launch_elastic_hybrid_combine_jit(
            ctx.backend, hybrid_scaleup_warps, hybrid_forward_warps, num_sms,
            ctx.num_scaleout_ranks, ctx.num_scaleup_ranks, hidden,
            num_max_tokens_per_rank, num_experts, num_topk,
            use_expanded_layout, hybrid_smem_bytes, &args, stream);
        return reduce_buffer;
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
        // MACA builds have no NCCL backend.
        using Ops = IbgdaOps;
        const int hybrid_threads =
            (hybrid_scaleup_warps + hybrid_forward_warps) * 32;

#define LAUNCH_HYBRID_COMBINE(H, E, K, M, S, SO, SU)                           \
        do {                                                                   \
            auto kernel = elastic::hybrid_combine<Ops,                         \
                false, true, S, Ops::kNumHybridScaleupWarps,                   \
                Ops::kNumHybridForwardWarps, SO, SU, H, M, E, K,               \
                Ops::kNumQPs, kElasticTimeoutCycles>;                          \
            launch_cooperative(kernel, ctx.device_id, S, hybrid_threads,       \
                               hybrid_smem_bytes, stream, args);               \
        } while (false)

#define TRY_HYBRID_COMBINE(H, E, K, M, S, SO, SU)                              \
        if (hidden == H && num_experts == E && num_topk == K &&                \
            num_max_tokens_per_rank == M && num_sms == S &&                   \
            ctx.num_scaleout_ranks == SO && ctx.num_scaleup_ranks == SU) {     \
            LAUNCH_HYBRID_COMBINE(H, E, K, M, S, SO, SU);                      \
            return reduce_buffer;                                              \
        }

#define TRY_HYBRID_COMBINE_SHAPE(H, E, K, M, S)                                \
        TRY_HYBRID_COMBINE(H, E, K, M, S, 2, 4);                               \
        TRY_HYBRID_COMBINE(H, E, K, M, S, 2, 8);                               \
        TRY_HYBRID_COMBINE(H, E, K, M, S, 4, 4)

        TRY_HYBRID_COMBINE_SHAPE(4096, 256, 8, 128, 24);

#undef TRY_HYBRID_COMBINE_SHAPE
#undef TRY_HYBRID_COMBINE
#undef LAUNCH_HYBRID_COMBINE
        // Do not fall through to the non-hybrid kernel on a hybrid topology.
        unsupported_elastic_config("hybrid_combine", hidden, num_experts,
                                   num_topk, num_max_tokens_per_rank, num_sms,
                                   ctx.num_scaleup_ranks);
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    }
#endif

    (void)num_channels;

#ifdef USE_NCCL_DEVICE
    if (ctx.backend == ElasticTransportBackend::kNccl) {
        const elastic::CombineKernelArgs<NcclOps> args {
            static_cast<nv_bfloat16*>(x),
            topk_weights,
            src_metadata,
            psum_num_recv_tokens_per_scaleup_rank,
            ctx.nccl,
            ctx.buffer,
            ctx.workspace,
            ctx.scaleup_rank_idx,
            num_reduced_tokens,
            kernel_fault(ctx),
        };
        jit::launch_elastic_combine_jit(
            ctx.backend, num_combine_warps, num_sms, ctx.num_scaleup_ranks,
            hidden, num_max_tokens_per_rank, num_experts, num_topk,
            use_expanded_layout, smem_bytes, &args, stream);
        return ctx.buffer;
    }
#endif

    const elastic::CombineKernelArgs<IbgdaOps> args {
        static_cast<nv_bfloat16*>(x),
        topk_weights,
        src_metadata,
        psum_num_recv_tokens_per_scaleup_rank,
        make_comm_ctx(ctx),
        ctx.buffer,
        ctx.workspace,
        ctx.scaleup_rank_idx,
        num_reduced_tokens,
        kernel_fault(ctx),
    };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    jit::launch_elastic_combine_jit(
        ctx.backend, num_combine_warps, num_sms, ctx.num_scaleup_ranks, hidden,
        num_max_tokens_per_rank, num_experts, num_topk, use_expanded_layout,
        smem_bytes, &args, stream);
    return ctx.buffer;
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    // MUSA / MACA builds have no NCCL backend.
    using Ops = IbgdaOps;
    const int num_threads = num_combine_warps * 32;

#define LAUNCH_COMBINE(H, E, K, M, S, R)                                       \
    do {                                                                       \
        auto kernel = elastic::combine<Ops, true, false, true, S,              \
            Ops::kNumCombineWarps, R, H, M, E, K, Ops::kNumQPs,           \
            kElasticTimeoutCycles>;                                           \
        launch_cooperative(kernel, ctx.device_id, S, num_threads, smem_bytes, stream, args); \
    } while (false)

#define TRY_COMBINE(H, E, K, M, S, R)                                          \
    if (hidden == H && num_experts == E && num_topk == K &&                    \
        num_max_tokens_per_rank == M && num_sms == S &&                       \
        ctx.num_scaleup_ranks == R && !use_expanded_layout &&                  \
        allow_multiple_reduction) {                                            \
        LAUNCH_COMBINE(H, E, K, M, S, R);                                      \
        return ctx.buffer;                                                    \
    }

#ifdef MOONCAKE_EP_USE_MUSA
    TRY_COMBINE(4096, 256, 8, 128, 24, 2);
    TRY_COMBINE(4096, 256, 8, 128, 24, 8);
#else
    TRY_COMBINE(4096, 256, 8, 128, 24, 8);
    TRY_COMBINE(4096, 256, 8, 128, 24, 2);
#endif

#undef TRY_COMBINE
#undef LAUNCH_COMBINE
    unsupported_elastic_config("combine", hidden, num_experts, num_topk,
                               num_max_tokens_per_rank, num_sms,
                               ctx.num_scaleup_ranks);
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
}

void launch_mooncake_elastic_combine_reduce_epilogue(
    void* combined_x, float* combined_topk_weights, int64_t* combined_topk_idx,
    int num_combined_tokens, int num_max_tokens_per_rank, int hidden,
    int num_experts, int num_topk, void* reduce_buffer, void* bias_0,
    void* bias_1, int num_sms, int num_epilogue_sms, int num_smem_bytes,
    bool use_expanded_layout,
    bool allow_multiple_reduction, const ElasticLaunchContext& ctx,
    cudaStream_t stream) {
    using elastic::transport::IbgdaOps;
#ifdef USE_NCCL_DEVICE
    using elastic::transport::NcclOps;
    const int num_epilogue_warps =
        ctx.backend == ElasticTransportBackend::kNccl
            ? NcclOps::kNumCombineEpilogueWarps
            : IbgdaOps::kNumCombineEpilogueWarps;
#else
    const int num_epilogue_warps = IbgdaOps::kNumCombineEpilogueWarps;
#endif
    const int smem_bytes = std::max(
        num_smem_bytes,
        combine_epilogue_smem_bytes(hidden, num_epilogue_warps));

    // CUDA JIT supports both layouts with multiple reduction.
    if (!allow_multiple_reduction)
        unsupported_elastic_config("combine_reduce_epilogue", hidden,
                                   num_experts, num_topk,
                                   num_max_tokens_per_rank, num_sms,
                                   ctx.num_scaleup_ranks);

    const elastic::CombineReduceEpilogueKernelArgs args {
        static_cast<nv_bfloat16*>(combined_x),
        combined_topk_weights,
        combined_topk_idx,
        reduce_buffer,
        bias_0,
        bias_1,
        num_combined_tokens,
        kernel_fault(ctx),
    };

#if !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    jit::launch_elastic_combine_reduce_epilogue_jit(
        num_epilogue_warps, num_epilogue_sms, ctx.num_scaleout_ranks,
        ctx.num_scaleup_ranks, hidden, num_max_tokens_per_rank, num_experts,
        num_topk, use_expanded_layout, smem_bytes, args, stream);
#else // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
    // MUSA / MACA builds have no NCCL backend.
    constexpr int kNumEpilogueWarps = IbgdaOps::kNumCombineEpilogueWarps;
    const int num_threads = kNumEpilogueWarps * 32;

#define LAUNCH_COMBINE_EPILOGUE(H, E, K, M, S, SO, SU)                         \
    do {                                                                       \
        auto kernel = elastic::combine_reduce_epilogue<                        \
            false, true, 0, kNumEpilogueWarps, SO, SU, H, M, E, K>;            \
        launch_cooperative(kernel, ctx.device_id, num_epilogue_sms,            \
                           num_threads, smem_bytes, stream, args);             \
    } while (false)

#define TRY_COMBINE_EPILOGUE(H, E, K, M, S, SO, SU)                            \
    if (hidden == H && num_experts == E && num_topk == K &&                    \
        num_max_tokens_per_rank == M && num_sms == S &&                       \
        ctx.num_scaleout_ranks == SO && ctx.num_scaleup_ranks == SU &&         \
        !use_expanded_layout && allow_multiple_reduction) {                    \
        LAUNCH_COMBINE_EPILOGUE(H, E, K, M, S, SO, SU);                        \
        return;                                                               \
    }

#ifdef MOONCAKE_EP_USE_MUSA
    TRY_COMBINE_EPILOGUE(4096, 256, 8, 128, 24, 1, 2);
    TRY_COMBINE_EPILOGUE(4096, 256, 8, 128, 24, 1, 8);
#else
    TRY_COMBINE_EPILOGUE(4096, 256, 8, 128, 24, 1, 8);
    TRY_COMBINE_EPILOGUE(4096, 256, 8, 128, 24, 1, 2);

#define TRY_HYBRID_COMBINE_EPILOGUE_SHAPE(H, E, K, M, S)                       \
    TRY_COMBINE_EPILOGUE(H, E, K, M, S, 2, 4);                                 \
    TRY_COMBINE_EPILOGUE(H, E, K, M, S, 2, 8);                                 \
    TRY_COMBINE_EPILOGUE(H, E, K, M, S, 4, 4)

    TRY_HYBRID_COMBINE_EPILOGUE_SHAPE(4096, 256, 8, 128, 24);
#endif

#undef TRY_HYBRID_COMBINE_EPILOGUE_SHAPE

#undef TRY_COMBINE_EPILOGUE
#undef LAUNCH_COMBINE_EPILOGUE
    unsupported_elastic_config("combine_reduce_epilogue", hidden, num_experts,
                               num_topk, num_max_tokens_per_rank, num_sms,
                               ctx.num_scaleup_ranks);
#endif // !defined(MOONCAKE_EP_USE_MUSA) && !defined(MOONCAKE_EP_USE_MACA)
}

}  // namespace mooncake
