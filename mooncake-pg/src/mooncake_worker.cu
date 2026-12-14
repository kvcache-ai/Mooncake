// mooncake_worker.cu — GPU kernel functions and launch wrappers.

#include <mooncake_worker_kernels.cuh>

#include <algorithm>
#include <type_traits>
#include <transport/device/device_ops.cuh>

#ifdef __MUSA__
#include <musa_bf16.h>
#include <musa_fp16.h>
#else
#include <cuda_bf16.h>
#include <cuda_fp16.h>
#endif

#include "error_types.h"

namespace mooncake {

__global__ void enqueueTaskKernel(int opType, size_t dataSize,
                                  int64_t broadcastRoot, int bufferOffset,
                                  uint64_t submitSequence,
                                  int32_t* failedRanksHint,
                                  bool resetFailedRanksHint, void* meta,
                                  bool* activeRanks, int32_t* activeRanksMirror,
                                  size_t activeRanksCount, Task* tasks,
                                  size_t taskId) {
    // Copy task into slot
    tasks[taskId].opType = opType;
    tasks[taskId].dataSize = dataSize;
    tasks[taskId].broadcastRoot = broadcastRoot;
    tasks[taskId].bufferOffset = bufferOffset;
    tasks[taskId].submitSequence = submitSequence;
    tasks[taskId].failedRanksHint = failedRanksHint;
    tasks[taskId].resetFailedRanksHint = resetFailedRanksHint;
    tasks[taskId].transferGroupMeta = meta;

    // Publish task metadata before notifying the host worker thread.
    __threadfence_system();
    tasks[taskId].active = true;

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

template <typename scalar_t>
__global__ void reduceKernel(scalar_t* dst, const scalar_t* src,
                             size_t numElements, size_t numRanks, int op,
                             bool* activeRanks) {
    size_t thread_idx = blockIdx.x * blockDim.x + threadIdx.x;
    size_t stride = blockDim.x * gridDim.x;

#ifdef __MUSA__
    // mt_bfloat16 lacks arithmetic and comparison operators; use float
    // accumulator and fminf/fmaxf for that type only.  Other types
    // (float, double, int64_t, etc.) use their native accumulator to
    // preserve full precision.
    constexpr bool kIsBf16 = std::is_same_v<scalar_t, mt_bfloat16>;
#else
    constexpr bool kIsBf16 = false;
#endif
    using acc_t = std::conditional_t<kIsBf16, float, scalar_t>;

    for (size_t elem_idx = thread_idx; elem_idx < numElements;
         elem_idx += stride) {
        bool valid = false;
        acc_t acc{};
        for (size_t rank = 0; rank < numRanks; ++rank) {
            if (activeRanks[rank]) {
                if (!valid) {
                    if constexpr (kIsBf16) {
                        acc = (float)src[rank * numElements + elem_idx];
                    } else {
                        acc = src[rank * numElements + elem_idx];
                    }
                    valid = true;
                } else {
                    if constexpr (kIsBf16) {
                        float val = (float)src[rank * numElements + elem_idx];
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
        if constexpr (kIsBf16) {
            dst[elem_idx] = (scalar_t)acc;
        } else {
            dst[elem_idx] = acc;
        }
    }
}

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
                             bool resetFailedRanksHint, void* meta,
                             bool* activeRanks, int32_t* activeRanksMirror,
                             size_t activeRanksCount, Task* tasks,
                             size_t taskId, cudaStream_t stream) {
    enqueueTaskKernel<<<1, 1, 0, stream>>>(
        opType, dataSize, broadcastRoot, bufferOffset, submitSequence,
        failedRanksHint, resetFailedRanksHint, meta, activeRanks,
        activeRanksMirror, activeRanksCount, tasks, taskId);
}

void launchReadDoneKernel(uint32_t* halfReads, cudaStream_t stream) {
    readDoneKernel<<<1, 1, 0, stream>>>(halfReads);
}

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
#endif
}

}  // namespace mooncake
