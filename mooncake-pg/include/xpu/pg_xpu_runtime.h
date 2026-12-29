#ifndef MOONCAKE_PG_XPU_RUNTIME_H
#define MOONCAKE_PG_XPU_RUNTIME_H

// Intel XPU: the runtime API that Mooncake PG's legacy collective path and P2P
// proxy call, implemented over SYCL in src/xpu/pg_xpu_runtime.cpp. It mirrors
// the subset of the CUDA runtime API the PG core is written against, under xpu
// names; the end of this header maps the CUDA names to them, as the transfer
// engine's gpu_vendor headers do for MUSA and MACA. The host core includes
// only this header, so it needs no SYCL compiler; the handles are opaque here.
//
// - A stream is an in-order sycl::queue: PyTorch's XPU stream when the caller
//   passes one, or a queue this runtime creates.
// - An event holds the sycl::event of a barrier on its stream, so it can be
//   recorded again, like a CUDA event.
// - Device and host memory are USM in the platform's default context, which is
//   the context PyTorch XPU allocates in, so PG buffers and tensors mix freely.
// - The current device is per thread, as in CUDA. Devices are numbered as
//   PyTorch numbers them: the discrete GPUs of the first Level Zero platform
//   that has any, or else its integrated GPUs. TENT numbers XPU devices its
//   own way, so PG registers XPU memory with TENT under no device location
//   and this header defines no GPU_PREFIX.

#include <cstddef>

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

using xpuStream_t = MooncakePgXpuQueue*;
using xpuEvent_t = MooncakePgXpuEvent*;

enum xpuError_t : int {
    xpuSuccess = 0,
    xpuErrorInvalidValue = 1,
    xpuErrorMemoryAllocation = 2,
    xpuErrorNoDevice = 100,
    xpuErrorInvalidDevice = 101,
    xpuErrorNotReady = 600,
    xpuErrorNotSupported = 801,
    xpuErrorUnknown = 999,
};

enum xpuStreamCaptureStatus : int {
    xpuStreamCaptureStatusNone = 0,
    xpuStreamCaptureStatusActive = 1,
    xpuStreamCaptureStatusInvalidated = 2,
};

enum xpuMemcpyKind : int {
    xpuMemcpyHostToHost = 0,
    xpuMemcpyHostToDevice = 1,
    xpuMemcpyDeviceToHost = 2,
    xpuMemcpyDeviceToDevice = 3,
    xpuMemcpyDefault = 4,
};

constexpr unsigned int xpuEventDefault = 0x0;
constexpr unsigned int xpuEventDisableTiming = 0x2;
constexpr unsigned int xpuStreamDefault = 0x0;
constexpr unsigned int xpuStreamNonBlocking = 0x1;
constexpr unsigned int xpuHostAllocDefault = 0x0;
constexpr unsigned int xpuHostAllocPortable = 0x1;
constexpr unsigned int xpuHostAllocMapped = 0x2;

const char* xpuGetErrorString(xpuError_t error);
// The error of the last failed call on this thread, which it then clears.
xpuError_t xpuGetLastError();

xpuError_t xpuGetDeviceCount(int* count);
xpuError_t xpuGetDevice(int* device);
xpuError_t xpuSetDevice(int device);
// Waits for every stream of the current device that this runtime has seen.
xpuError_t xpuDeviceSynchronize();

xpuError_t xpuMalloc(void** ptr, size_t size);
// Waits for the device's streams first, as cudaFree does on CUDA.
xpuError_t xpuFree(void* ptr);
// Host USM is always device-accessible, so every allocation is "mapped" and
// xpuHostGetDevicePointer returns the host pointer itself.
xpuError_t xpuHostAlloc(void** ptr, size_t size, unsigned int flags);
xpuError_t xpuHostGetDevicePointer(void** device_ptr, void* host_ptr,
                                   unsigned int flags);
// Waits for the current device's streams first, as cudaFreeHost does on CUDA.
xpuError_t xpuFreeHost(void* ptr);

xpuError_t xpuMemcpyAsync(void* dst, const void* src, size_t count,
                          xpuMemcpyKind kind, xpuStream_t stream = nullptr);
xpuError_t xpuMemsetAsync(void* ptr, int value, size_t count,
                          xpuStream_t stream = nullptr);

// The stream is owned by the caller and released by xpuStreamDestroy.
xpuError_t xpuStreamCreateWithFlags(xpuStream_t* stream, unsigned int flags);
xpuError_t xpuStreamDestroy(xpuStream_t stream);
xpuError_t xpuStreamSynchronize(xpuStream_t stream);
xpuError_t xpuStreamWaitEvent(xpuStream_t stream, xpuEvent_t event,
                              unsigned int flags = 0);
// Active while the queue records a SYCL graph (torch.xpu graph capture).
xpuError_t xpuStreamIsCapturing(xpuStream_t stream,
                                xpuStreamCaptureStatus* status);

// The event is owned by the caller and released by xpuEventDestroy.
xpuError_t xpuEventCreateWithFlags(xpuEvent_t* event, unsigned int flags);
xpuError_t xpuEventDestroy(xpuEvent_t event);
xpuError_t xpuEventRecord(xpuEvent_t event, xpuStream_t stream = nullptr);
// xpuSuccess once the work recorded before it is done, or if it was never
// recorded; xpuErrorNotReady before that. Once it is done, a failure of work
// on its stream that SYCL reported asynchronously is returned as an error,
// once, as xpuStreamSynchronize returns it.
xpuError_t xpuEventQuery(xpuEvent_t event);

// The typed-pointer overloads the CUDA runtime header also provides.
template <typename T>
inline xpuError_t xpuMalloc(T** ptr, size_t size) {
    return xpuMalloc(reinterpret_cast<void**>(ptr), size);
}

template <typename T>
inline xpuError_t xpuHostAlloc(T** ptr, size_t size, unsigned int flags) {
    return xpuHostAlloc(reinterpret_cast<void**>(ptr), size, flags);
}

template <typename T>
inline xpuError_t xpuHostGetDevicePointer(T** device_ptr, void* host_ptr,
                                          unsigned int flags) {
    return xpuHostGetDevicePointer(reinterpret_cast<void**>(device_ptr),
                                   host_ptr, flags);
}

// The CUDA runtime names the PG core uses, mapped to this runtime.
#define cudaError_t xpuError_t
#define cudaStream_t xpuStream_t
#define cudaEvent_t xpuEvent_t
#define cudaStreamCaptureStatus xpuStreamCaptureStatus
#define cudaMemcpyKind xpuMemcpyKind
#define cudaDeviceSynchronize xpuDeviceSynchronize
#define cudaErrorInvalidDevice xpuErrorInvalidDevice
#define cudaErrorInvalidValue xpuErrorInvalidValue
#define cudaErrorMemoryAllocation xpuErrorMemoryAllocation
#define cudaErrorNoDevice xpuErrorNoDevice
#define cudaErrorNotReady xpuErrorNotReady
#define cudaErrorNotSupported xpuErrorNotSupported
#define cudaErrorUnknown xpuErrorUnknown
#define cudaEventCreateWithFlags xpuEventCreateWithFlags
#define cudaEventDefault xpuEventDefault
#define cudaEventDestroy xpuEventDestroy
#define cudaEventDisableTiming xpuEventDisableTiming
#define cudaEventQuery xpuEventQuery
#define cudaEventRecord xpuEventRecord
#define cudaFree xpuFree
#define cudaFreeHost xpuFreeHost
#define cudaGetDevice xpuGetDevice
#define cudaGetDeviceCount xpuGetDeviceCount
#define cudaGetErrorString xpuGetErrorString
#define cudaGetLastError xpuGetLastError
#define cudaHostAlloc xpuHostAlloc
#define cudaHostAllocDefault xpuHostAllocDefault
#define cudaHostAllocMapped xpuHostAllocMapped
#define cudaHostAllocPortable xpuHostAllocPortable
#define cudaHostGetDevicePointer xpuHostGetDevicePointer
#define cudaMalloc xpuMalloc
#define cudaMemcpyAsync xpuMemcpyAsync
#define cudaMemcpyDefault xpuMemcpyDefault
#define cudaMemcpyDeviceToDevice xpuMemcpyDeviceToDevice
#define cudaMemcpyDeviceToHost xpuMemcpyDeviceToHost
#define cudaMemcpyHostToDevice xpuMemcpyHostToDevice
#define cudaMemcpyHostToHost xpuMemcpyHostToHost
#define cudaMemsetAsync xpuMemsetAsync
#define cudaSetDevice xpuSetDevice
#define cudaStreamCaptureStatusActive xpuStreamCaptureStatusActive
#define cudaStreamCaptureStatusInvalidated xpuStreamCaptureStatusInvalidated
#define cudaStreamCaptureStatusNone xpuStreamCaptureStatusNone
#define cudaStreamCreateWithFlags xpuStreamCreateWithFlags
#define cudaStreamDefault xpuStreamDefault
#define cudaStreamDestroy xpuStreamDestroy
#define cudaStreamIsCapturing xpuStreamIsCapturing
#define cudaStreamNonBlocking xpuStreamNonBlocking
#define cudaStreamSynchronize xpuStreamSynchronize
#define cudaStreamWaitEvent xpuStreamWaitEvent
#define cudaSuccess xpuSuccess

#endif  // MOONCAKE_PG_XPU_RUNTIME_H
