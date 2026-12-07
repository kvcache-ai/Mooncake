#ifndef MOONCAKE_PG_XPU_RUNTIME_H
#define MOONCAKE_PG_XPU_RUNTIME_H

// Intel XPU: the subset of the CUDA runtime API that Mooncake PG's legacy
// collective path and P2P proxy call, implemented over SYCL in
// src/xpu/pg_xpu_runtime.cpp. The host core includes only this header, so it
// needs no SYCL compiler; the handles are opaque here.
//
// - A stream is an in-order sycl::queue: PyTorch's XPU stream when the caller
//   passes one, or a queue this runtime creates.
// - An event holds the sycl::event of a barrier on its stream, so it can be
//   recorded again, like a CUDA event.
// - Device and host memory are USM in the platform's default context, which is
//   the context PyTorch XPU allocates in, so PG buffers and tensors mix freely.
// - The current device is per thread, as in CUDA. Devices are numbered as
//   PyTorch numbers them: the discrete GPUs of the first Level Zero platform
//   that has any, or else its integrated GPUs.

#include <cstddef>
#include <string>

const static std::string GPU_PREFIX = "xpu:";

// The XPU worker holds each task's stream with a SYCL host task, which keeps a
// thread of the SYCL host-task pool busy until the worker releases the task.
// Both task slots of a device can be held at once, so the pool needs at least
// two threads per device. The device library sets the pool size to
// kPgXpuDefaultHostTaskThreads when it loads, unless it is set already, and
// GPU communicators reject a smaller value than kPgXpuMinHostTaskThreads.
inline constexpr const char* kPgXpuHostTaskPoolEnv =
    "SYCL_QUEUE_THREAD_POOL_SIZE";
inline constexpr const char* kPgXpuDefaultHostTaskThreads = "4";
inline constexpr int kPgXpuMinHostTaskThreads = 2;

struct MooncakePgXpuQueue;  // a sycl::queue
struct MooncakePgXpuEvent;

using cudaStream_t = MooncakePgXpuQueue*;
using cudaEvent_t = MooncakePgXpuEvent*;

enum cudaError_t : int {
    cudaSuccess = 0,
    cudaErrorInvalidValue = 1,
    cudaErrorMemoryAllocation = 2,
    cudaErrorNoDevice = 100,
    cudaErrorInvalidDevice = 101,
    cudaErrorNotReady = 600,
    cudaErrorNotSupported = 801,
    cudaErrorUnknown = 999,
};

enum cudaStreamCaptureStatus : int {
    cudaStreamCaptureStatusNone = 0,
    cudaStreamCaptureStatusActive = 1,
    cudaStreamCaptureStatusInvalidated = 2,
};

enum cudaMemcpyKind : int {
    cudaMemcpyHostToHost = 0,
    cudaMemcpyHostToDevice = 1,
    cudaMemcpyDeviceToHost = 2,
    cudaMemcpyDeviceToDevice = 3,
    cudaMemcpyDefault = 4,
};

constexpr unsigned int cudaEventDefault = 0x0;
constexpr unsigned int cudaEventDisableTiming = 0x2;
constexpr unsigned int cudaStreamDefault = 0x0;
constexpr unsigned int cudaStreamNonBlocking = 0x1;
constexpr unsigned int cudaHostAllocDefault = 0x0;
constexpr unsigned int cudaHostAllocPortable = 0x1;
constexpr unsigned int cudaHostAllocMapped = 0x2;

const char* cudaGetErrorString(cudaError_t error);
// The error of the last failed call on this thread, which it then clears.
cudaError_t cudaGetLastError();

cudaError_t cudaGetDeviceCount(int* count);
cudaError_t cudaGetDevice(int* device);
cudaError_t cudaSetDevice(int device);
// Waits for every stream of the current device that this runtime has seen.
cudaError_t cudaDeviceSynchronize();

cudaError_t cudaMalloc(void** ptr, size_t size);
// Waits for the device's streams first, as cudaFree does.
cudaError_t cudaFree(void* ptr);
// Host USM is always device-accessible, so every allocation is "mapped" and
// cudaHostGetDevicePointer returns the host pointer itself.
cudaError_t cudaHostAlloc(void** ptr, size_t size, unsigned int flags);
cudaError_t cudaHostGetDevicePointer(void** device_ptr, void* host_ptr,
                                     unsigned int flags);
// Waits for the current device's streams first, as cudaFreeHost does.
cudaError_t cudaFreeHost(void* ptr);

cudaError_t cudaMemcpyAsync(void* dst, const void* src, size_t count,
                            cudaMemcpyKind kind, cudaStream_t stream = nullptr);
cudaError_t cudaMemsetAsync(void* ptr, int value, size_t count,
                            cudaStream_t stream = nullptr);

// The stream is owned by the caller and released by cudaStreamDestroy.
cudaError_t cudaStreamCreateWithFlags(cudaStream_t* stream, unsigned int flags);
cudaError_t cudaStreamDestroy(cudaStream_t stream);
cudaError_t cudaStreamSynchronize(cudaStream_t stream);
cudaError_t cudaStreamWaitEvent(cudaStream_t stream, cudaEvent_t event,
                                unsigned int flags = 0);
// Active while the queue records a SYCL graph (torch.xpu graph capture).
cudaError_t cudaStreamIsCapturing(cudaStream_t stream,
                                  cudaStreamCaptureStatus* status);

// The event is owned by the caller and released by cudaEventDestroy.
cudaError_t cudaEventCreateWithFlags(cudaEvent_t* event, unsigned int flags);
cudaError_t cudaEventDestroy(cudaEvent_t event);
cudaError_t cudaEventRecord(cudaEvent_t event, cudaStream_t stream = nullptr);
// cudaSuccess once the work recorded before it is done, or if it was never
// recorded; cudaErrorNotReady before that.
cudaError_t cudaEventQuery(cudaEvent_t event);

// The typed-pointer overloads the CUDA runtime header also provides.
template <typename T>
inline cudaError_t cudaMalloc(T** ptr, size_t size) {
    return cudaMalloc(reinterpret_cast<void**>(ptr), size);
}

template <typename T>
inline cudaError_t cudaHostAlloc(T** ptr, size_t size, unsigned int flags) {
    return cudaHostAlloc(reinterpret_cast<void**>(ptr), size, flags);
}

template <typename T>
inline cudaError_t cudaHostGetDevicePointer(T** device_ptr, void* host_ptr,
                                            unsigned int flags) {
    return cudaHostGetDevicePointer(reinterpret_cast<void**>(device_ptr),
                                    host_ptr, flags);
}

#endif  // MOONCAKE_PG_XPU_RUNTIME_H
