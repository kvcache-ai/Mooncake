#ifndef MOONCAKE_WORKER_KERNELS_CUH
#define MOONCAKE_WORKER_KERNELS_CUH

#include "pg_gpu_api.h"
#include <cstddef>
#include <cstdint>

namespace mooncake {

struct TransferGroupMeta;

#if defined(__CUDACC__) || defined(__MUSA__)
__global__
#endif
    struct Task {
    volatile bool active = false;
    // Host publishes a new request generation; the resident enqueue kernel
    // publishes the generation only after the device mirror has been updated.
    uint64_t activeRanksMirrorRequestGeneration = 0;
    uint64_t activeRanksMirrorAppliedGeneration = 0;
    int opType =
        0;  // c10d::OpType as int, for ABI compatibility with kernel code
    size_t dataSize;  // In bytes
    int64_t broadcastRoot;
    int bufferOffset;
    uint64_t submitSequence = 0;
    int32_t* failedRanksHint = nullptr;
    bool resetFailedRanksHint = false;
    void* transferGroupMeta;
};

// Kernel function declarations — guarded so g++ doesn't see __global__
#if defined(__CUDACC__) || defined(__MUSA__)
__global__ void enqueueTaskKernel(int opType, size_t dataSize,
                                  int64_t broadcastRoot, int bufferOffset,
                                  uint64_t submitSequence,
                                  int32_t* failedRanksHint,
                                  bool resetFailedRanksHint, void* meta,
                                  bool* activeRanks, int32_t* activeRanksMirror,
                                  size_t activeRanksCount, Task* tasks,
                                  size_t taskId);

__global__ void readDoneKernel(uint32_t* halfReads);

template <typename scalar_t>
__global__ void reduceKernel(scalar_t* dst, const scalar_t* src,
                             size_t numElements, size_t numRanks, int op,
                             bool* activeRanks);
#endif

// Host-callable kernel launch wrappers (compiled by mcc/nvcc, callable from
// g++) g++ cannot compile <<<>>> syntax, so these wrappers are compiled by the
// GPU compiler and provide plain C++ functions that the host code can call.
// Both CUDA and MUSA use cudaStream_t in the declaration: on MUSA,
// cuda_alike.h typedefs cudaStream_t to musaStream_t.

void launchEnqueueTaskKernel(int opType, size_t dataSize, int64_t broadcastRoot,
                             int bufferOffset, uint64_t submitSequence,
                             int32_t* failedRanksHint,
                             bool resetFailedRanksHint, void* meta,
                             bool* activeRanks, int32_t* activeRanksMirror,
                             size_t activeRanksCount, Task* tasks,
                             size_t taskId, cudaStream_t stream);

void launchReadDoneKernel(uint32_t* halfReads, cudaStream_t stream);

#if defined(USE_XPU)
// Intel XPU only, called once the end event after a collective's last chunk
// is recorded and the caller's stream was made to wait for it (callerWaits
// tells whether that wait was installed): stops the process if the work
// queued behind that chunk's gate failed, now or before the end event
// completes, because the end event would not hold the caller's stream back
// until that work is done, or would never complete. Does not wait. See
// mooncake_worker_xpu.cpp.
void checkEnqueueEndEvent(cudaStream_t stream, cudaEvent_t endEvent,
                          bool callerWaits);
#endif

void launchReduceKernel_uint8(uint8_t* dst, const uint8_t* src,
                              size_t numElements, size_t numRanks, int op,
                              bool* activeRanks, cudaStream_t stream);
void launchReduceKernel_int8(int8_t* dst, const int8_t* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             cudaStream_t stream);
void launchReduceKernel_int16(int16_t* dst, const int16_t* src,
                              size_t numElements, size_t numRanks, int op,
                              bool* activeRanks, cudaStream_t stream);
void launchReduceKernel_int32(int* dst, const int* src, size_t numElements,
                              size_t numRanks, int op, bool* activeRanks,
                              cudaStream_t stream);
void launchReduceKernel_int64(int64_t* dst, const int64_t* src,
                              size_t numElements, size_t numRanks, int op,
                              bool* activeRanks, cudaStream_t stream);
void launchReduceKernel_float(float* dst, const float* src, size_t numElements,
                              size_t numRanks, int op, bool* activeRanks,
                              cudaStream_t stream);
void launchReduceKernel_double(double* dst, const double* src,
                               size_t numElements, size_t numRanks, int op,
                               bool* activeRanks, cudaStream_t stream);
void launchReduceKernel_bool(bool* dst, const bool* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             cudaStream_t stream);
void launchReduceKernel_bf16(void* dst, const void* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             cudaStream_t stream);

void preloadReduceKernels();

}  // namespace mooncake

#endif  // MOONCAKE_WORKER_KERNELS_CUH
