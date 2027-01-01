// mooncake_worker.cu — GPU kernel functions and launch wrappers.

#include <mooncake_worker_kernels.cuh>

#include <algorithm>
#include <type_traits>
#include <transport/device/device_ops.cuh>

#ifdef __MUSA__
#include <musa_bf16.h>
#include <musa_fp16.h>
#elif defined(__HIPCC__)
#include <hip/hip_bf16.h>
#include <hip/hip_fp16.h>
#define __nv_bfloat16 __hip_bfloat16
#else
#include <cuda_bf16.h>
#include <cuda_fp16.h>
#endif

#include "error_types.h"

namespace mooncake {

// Waits until the host worker releases the slot, then applies an active-ranks
// mirror update requested for it.
static __device__ void waitForRelease(bool* activeRanks,
                                      int32_t* activeRanksMirror,
                                      size_t activeRanksCount, Task* tasks,
                                      size_t taskId);

__global__ void enqueueTaskKernel(
    int opType, size_t dataSize, int64_t broadcastRoot, int bufferOffset,
    uint64_t submitSequence, int32_t* failedRanksHint,
    bool resetFailedRanksHint, uint64_t peerCopyMask, uint64_t peerTableVersion,
    bool holdsPeerCopies, void* meta, bool* activeRanks,
    int32_t* activeRanksMirror, size_t activeRanksCount, Task* tasks,
    size_t taskId) {
    // Copy task into slot
    tasks[taskId].opType = opType;
    tasks[taskId].dataSize = dataSize;
    tasks[taskId].broadcastRoot = broadcastRoot;
    tasks[taskId].bufferOffset = bufferOffset;
    tasks[taskId].submitSequence = submitSequence;
    tasks[taskId].failedRanksHint = failedRanksHint;
    tasks[taskId].resetFailedRanksHint = resetFailedRanksHint;
    tasks[taskId].peerCopyMask = peerCopyMask;
    tasks[taskId].peerTableVersion = peerTableVersion;
    tasks[taskId].peerCopyAllowed = 0;
    tasks[taskId].peerCopyPhase = kPeerCopyPending;
    tasks[taskId].transferGroupMeta = meta;

    // Publish task metadata before notifying the host worker thread.
    __threadfence_system();
    tasks[taskId].active = true;

    // The peer copies after this kernel may store only once the host worker
    // has cleared them; peerCopyStoredKernel then waits for the release.
    if (holdsPeerCopies) {
        while (device::mc_ld_acquire_u64(&tasks[taskId].peerCopyPhase) ==
               kPeerCopyPending) {
        }
        return;
    }

    waitForRelease(activeRanks, activeRanksMirror, activeRanksCount, tasks,
                   taskId);
}

static __device__ void waitForRelease(bool* activeRanks,
                                      int32_t* activeRanksMirror,
                                      size_t activeRanksCount, Task* tasks,
                                      size_t taskId) {
    // Spin-wait until the host worker thread releases the slot
    while (tasks[taskId].active) {
        __threadfence_system();
    }

    const uint64_t mirrorUpdateGeneration = device::mc_ld_acquire_u64(
        &tasks[taskId].activeRanksMirrorRequestGeneration);
    const uint64_t appliedMirrorUpdateGeneration = device::mc_ld_acquire_u64(
        &tasks[taskId].activeRanksMirrorAppliedGeneration);
    if (activeRanksMirror &&
        mirrorUpdateGeneration != appliedMirrorUpdateGeneration) {
        for (size_t rank = 0; rank < activeRanksCount; ++rank) {
            activeRanksMirror[rank] = activeRanks[rank] ? 1 : 0;
        }
        device::mc_st_release_u64(
            &tasks[taskId].activeRanksMirrorAppliedGeneration,
            mirrorUpdateGeneration);
    }
}

__global__ void readDoneKernel(uint32_t* halfReads) {
    // The word is in host memory, where the host worker and the peers read it.
    *halfReads = *halfReads + 1;
    __threadfence_system();
}

namespace {

#ifdef __MUSA__
using Bfloat16 = mt_bfloat16;
#else
using Bfloat16 = __nv_bfloat16;
#endif

template <typename scalar_t>
inline constexpr bool kPromoteToFloat =
    std::is_same_v<scalar_t, __half> || std::is_same_v<scalar_t, Bfloat16>;

template <typename scalar_t>
__device__ __forceinline__ float toFloat(scalar_t val) {
    static_assert(kPromoteToFloat<scalar_t>);
#ifdef __MUSA__
    return static_cast<float>(val);
#else
    if constexpr (std::is_same_v<scalar_t, __half>) {
        return __half2float(val);
    } else {
        return __bfloat162float(val);
    }
#endif
}

template <typename scalar_t>
__device__ __forceinline__ scalar_t fromFloat(float val) {
    static_assert(kPromoteToFloat<scalar_t>);
#ifdef __MUSA__
    return static_cast<scalar_t>(val);
#else
    if constexpr (std::is_same_v<scalar_t, __half>) {
        return __float2half_rn(val);
    } else {
        return __float2bfloat16(val);
    }
#endif
}

}  // namespace

template <typename scalar_t>
__global__ void reduceKernel(scalar_t* dst, const scalar_t* src,
                             size_t numElements, size_t numRanks, int op,
                             bool* activeRanks) {
    size_t thread_idx = blockIdx.x * blockDim.x + threadIdx.x;
    size_t stride = blockDim.x * gridDim.x;

    // Promote 16-bit floating-point types (FP16 and BF16) to FP32 during
    // reduction on both CUDA and MUSA to avoid intermediate overflow and
    // repeated rounding drift. Wider and integer types keep their native
    // accumulator to preserve full precision.
    constexpr bool kPromote = kPromoteToFloat<scalar_t>;
    using acc_t = std::conditional_t<kPromote, float, scalar_t>;

    for (size_t elem_idx = thread_idx; elem_idx < numElements;
         elem_idx += stride) {
        bool valid = false;
        acc_t acc{};
        for (size_t rank = 0; rank < numRanks; ++rank) {
            if (activeRanks[rank]) {
                if (!valid) {
                    if constexpr (kPromote) {
                        acc = toFloat(src[rank * numElements + elem_idx]);
                    } else {
                        acc = src[rank * numElements + elem_idx];
                    }
                    valid = true;
                } else {
                    if constexpr (kPromote) {
                        const float val =
                            toFloat(src[rank * numElements + elem_idx]);
                        switch (op) {
                            case 0:  // SUM
                                acc += val;
                                break;
                            case 2:  // PRODUCT
                                acc *= val;
                                break;
                            case 3:  // MIN
                                acc = fminf(acc, val);
                                break;
                            case 4:  // MAX
                                acc = fmaxf(acc, val);
                                break;
                            default:
                                break;
                        }
                    } else {
                        const scalar_t val = src[rank * numElements + elem_idx];
                        switch (op) {
                            case 0:  // SUM
                                acc += val;
                                break;
                            case 2:  // PRODUCT
                                acc *= val;
                                break;
                            case 3:  // MIN
                                acc = acc < val ? acc : val;
                                break;
                            case 4:  // MAX
                                acc = val < acc ? acc : val;
                                break;
                            default:
                                break;
                        }
                    }
                }
            }
        }
        if constexpr (kPromote) {
            dst[elem_idx] = fromFloat<scalar_t>(acc);
        } else {
            dst[elem_idx] = acc;
        }
    }
}

#if defined(USE_CUDA)
namespace {

template <typename T>
__device__ __forceinline__ void copyStrided(char* dst, const char* src,
                                            uint64_t bytes, uint64_t first,
                                            uint64_t stride) {
    auto* out = reinterpret_cast<T*>(dst);
    const auto* in = reinterpret_cast<const T*>(src);
    const uint64_t count = bytes / sizeof(T);
    uint64_t i = first;
    // Keep independent vector loads in flight without adding blocks.
    // Narrow copies and the final incomplete group use the original loop below.
    if constexpr (sizeof(T) == 16) {
        constexpr unsigned depth = 4;
        for (; i + (depth - 1) * stride < count; i += depth * stride) {
            T pending[depth];
#pragma unroll
            for (unsigned j = 0; j < depth; ++j) {
                pending[j] = in[i + j * stride];
            }
#pragma unroll
            for (unsigned j = 0; j < depth; ++j) {
                out[i + j * stride] = pending[j];
            }
        }
    }
    for (; i < count; i += stride) {
        out[i] = in[i];
    }
}

}  // namespace

// Stores one staged chunk to every target: blockIdx.y selects the target and
// the blocks along x split its bytes.
__global__ void peerCopyKernel(PeerCopyParams params) {
    const uint32_t target = blockIdx.y;
    const bool remote = (params.remoteTargets >> target) & 1;
    if (remote) {
        __shared__ bool storesTarget;
        if (threadIdx.x == 0) {
            const uint32_t peer = params.peer[target];
            storesTarget =
                (!params.allowed ||
                 ((device::mc_ld_acquire_u64(params.allowed) >> peer) & 1)) &&
                device::mc_ld_acquire_u64(&params.replacedAt[peer]) <=
                    params.tableVersion;
        }
        __syncthreads();
        if (!storesTarget) return;
    }

    char* dst = params.dst[target];
    const char* src = params.src + params.srcOffset[target];
    const uint64_t first = uint64_t{blockIdx.x} * blockDim.x + threadIdx.x;
    const uint64_t stride = uint64_t{gridDim.x} * blockDim.x;
    // Use the widest access that both pointers and the length allow. Pieces
    // start at multiples of the chunk size, so a chunk size that is not a
    // multiple of 16 narrows the accesses of every target.
    const uint64_t alignment = reinterpret_cast<uintptr_t>(dst) |
                               reinterpret_cast<uintptr_t>(src) | params.bytes;
    if (alignment % 16 == 0) {
        copyStrided<int4>(dst, src, params.bytes, first, stride);
    } else if (alignment % 8 == 0) {
        copyStrided<uint2>(dst, src, params.bytes, first, stride);
    } else if (alignment % 4 == 0) {
        copyStrided<uint32_t>(dst, src, params.bytes, first, stride);
    } else if (alignment % 2 == 0) {
        copyStrided<uint16_t>(dst, src, params.bytes, first, stride);
    } else {
        copyStrided<uint8_t>(dst, src, params.bytes, first, stride);
    }

    if (remote) {
        // Complete the stores to the peer before the stream-ordered
        // peerCopyStoredKernel lets the host worker signal that peer.
        __threadfence_system();
    }
}

__global__ void peerCopyStoredKernel(bool launched, bool* activeRanks,
                                     int32_t* activeRanksMirror,
                                     size_t activeRanksCount, Task* tasks,
                                     size_t taskId) {
    device::mc_st_release_u64(
        &tasks[taskId].peerCopyPhase,
        launched ? kPeerCopyStored : kPeerCopyNotLaunched);
    waitForRelease(activeRanks, activeRanksMirror, activeRanksCount, tasks,
                   taskId);
}
#endif

}  // namespace mooncake

// ── Kernel launch wrappers ────────────────────────────────────────
// g++ cannot compile <<<>>> syntax, so these wrappers are compiled by
// the GPU compiler (nvcc/mcc) and provide plain C++ functions that the
// host code can call.

#ifdef __MUSA__
#include <musa_runtime.h>
#endif

namespace mooncake {

void launchEnqueueTaskKernel(int opType, size_t dataSize, int64_t broadcastRoot,
                             int bufferOffset, uint64_t submitSequence,
                             int32_t* failedRanksHint,
                             bool resetFailedRanksHint, uint64_t peerCopyMask,
                             uint64_t peerTableVersion, bool holdsPeerCopies,
                             void* meta, bool* activeRanks,
                             int32_t* activeRanksMirror,
                             size_t activeRanksCount, Task* tasks,
                             size_t taskId, cudaStream_t stream) {
    enqueueTaskKernel<<<1, 1, 0, stream>>>(
        opType, dataSize, broadcastRoot, bufferOffset, submitSequence,
        failedRanksHint, resetFailedRanksHint, peerCopyMask, peerTableVersion,
        holdsPeerCopies, meta, activeRanks, activeRanksMirror, activeRanksCount,
        tasks, taskId);
}

void launchReadDoneKernel(uint32_t* halfReads, cudaStream_t stream) {
    readDoneKernel<<<1, 1, 0, stream>>>(halfReads);
}

#if defined(USE_CUDA)
cudaError_t launchPeerCopyKernel(const PeerCopyParams& params,
                                 cudaStream_t stream) {
    if (params.numTargets == 0) return cudaSuccess;
    // A few blocks per target keep a large chunk bandwidth-bound while
    // bounding the SMs one launch can occupy; small chunks use one block.
    constexpr unsigned kThreads = 256;
    constexpr uint64_t kBytesPerBlock = 64 * 1024;
    constexpr unsigned kMaxBlocks = 16;
    const unsigned max_blocks_per_target =
        std::max(1u, kMaxBlocks / params.numTargets);
    const uint64_t wanted_blocks =
        (params.bytes + kBytesPerBlock - 1) / kBytesPerBlock;
    const auto blocks_per_target = static_cast<unsigned>(
        std::clamp<uint64_t>(wanted_blocks, 1, max_blocks_per_target));
    // Unlike cudaGetLastError() after <<<>>>, this does not pick up a
    // non-sticky error left by an earlier, unrelated call.
    void* args[] = {const_cast<PeerCopyParams*>(&params)};
    return cudaLaunchKernel(reinterpret_cast<const void*>(&peerCopyKernel),
                            dim3(blocks_per_target, params.numTargets),
                            dim3(kThreads), args, 0, stream);
}

void launchPeerCopyStoredKernel(bool launched, bool* activeRanks,
                                int32_t* activeRanksMirror,
                                size_t activeRanksCount, Task* tasks,
                                size_t taskId, cudaStream_t stream) {
    peerCopyStoredKernel<<<1, 1, 0, stream>>>(launched, activeRanks,
                                              activeRanksMirror,
                                              activeRanksCount, tasks, taskId);
}
#endif

#define DEF_LAUNCH_REDUCE(scalar_t, suffix)                                   \
    void launchReduceKernel_##suffix(                                         \
        scalar_t* dst, const scalar_t* src, size_t numElements,               \
        size_t numRanks, int op, bool* activeRanks, cudaStream_t stream) {    \
        reduceKernel<<<64, 256, 0, stream>>>(dst, src, numElements, numRanks, \
                                             op, activeRanks);                \
    }

DEF_LAUNCH_REDUCE(uint8_t, uint8)
DEF_LAUNCH_REDUCE(int8_t, int8)
DEF_LAUNCH_REDUCE(int16_t, int16)
DEF_LAUNCH_REDUCE(int, int32)
DEF_LAUNCH_REDUCE(int64_t, int64)
DEF_LAUNCH_REDUCE(float, float)
DEF_LAUNCH_REDUCE(double, double)
DEF_LAUNCH_REDUCE(bool, bool)

#undef DEF_LAUNCH_REDUCE

void launchReduceKernel_fp16(void* dst, const void* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             cudaStream_t stream) {
    reduceKernel<<<64, 256, 0, stream>>>(
        static_cast<__half*>(dst), static_cast<const __half*>(src), numElements,
        numRanks, op, activeRanks);
}

void launchReduceKernel_bf16(void* dst, const void* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             cudaStream_t stream) {
#ifdef __MUSA__
    reduceKernel<<<64, 256, 0, stream>>>((mt_bfloat16*)dst,
                                         (const mt_bfloat16*)src, numElements,
                                         numRanks, op, activeRanks);
#else
    reduceKernel<<<64, 256, 0, stream>>>((__nv_bfloat16*)dst,
                                         (const __nv_bfloat16*)src, numElements,
                                         numRanks, op, activeRanks);
#endif
}

void preloadReduceKernels() {
#ifdef __MUSA__
    // MUSA: mcc has no cudaFuncGetAttributes, kernels are JIT-compiled on
    // first use.
#else
    // CUDA: preload kernels to avoid JIT compilation overhead on first use.
    auto preload = [](const char* name, auto kernel_ptr) {
        cudaFuncAttributes attr{};
        auto err = cudaFuncGetAttributes(&attr, kernel_ptr);
        PG_ASSERT(err == cudaSuccess, "Failed to preload kernel ", name, ": ",
                  cudaGetErrorString(err));
    };
    preload("reduceKernel<uint8_t>",
            reinterpret_cast<const void*>(reduceKernel<uint8_t>));
    preload("reduceKernel<int8_t>",
            reinterpret_cast<const void*>(reduceKernel<int8_t>));
    preload("reduceKernel<int16_t>",
            reinterpret_cast<const void*>(reduceKernel<int16_t>));
    preload("reduceKernel<int>",
            reinterpret_cast<const void*>(reduceKernel<int>));
    preload("reduceKernel<int64_t>",
            reinterpret_cast<const void*>(reduceKernel<int64_t>));
    preload("reduceKernel<float>",
            reinterpret_cast<const void*>(reduceKernel<float>));
    preload("reduceKernel<double>",
            reinterpret_cast<const void*>(reduceKernel<double>));
    preload("reduceKernel<bool>",
            reinterpret_cast<const void*>(reduceKernel<bool>));
    preload("reduceKernel<__half>",
            reinterpret_cast<const void*>(reduceKernel<__half>));
    preload("reduceKernel<BFloat16>",
            reinterpret_cast<const void*>(reduceKernel<__nv_bfloat16>));
    // Its first launch follows a spinning enqueue kernel. A lazy load there
    // can wait for that kernel, and so for every peer to issue the collective.
    preload("readDoneKernel", reinterpret_cast<const void*>(readDoneKernel));
    // The same goes for the peer-copy kernels, and for the enqueue kernel of a
    // collective issued on an independent stream while another one spins.
    preload("enqueueTaskKernel",
            reinterpret_cast<const void*>(enqueueTaskKernel));
#if defined(USE_CUDA)
    preload("peerCopyKernel", reinterpret_cast<const void*>(peerCopyKernel));
    preload("peerCopyStoredKernel",
            reinterpret_cast<const void*>(peerCopyStoredKernel));
#endif
#endif
}

}  // namespace mooncake
