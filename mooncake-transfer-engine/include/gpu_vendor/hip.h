#pragma once

#include <hip/hip_runtime.h>
#include <string>

const static std::string GPU_PREFIX = "hip:";

// hipify-perl warning: unsupported HIP identifier: cudaMemoryTypeUnregistered
#define cudaMemoryTypeUnregistered hipMemoryTypeUnregistered

// hipify-perl warning: unsupported HIP identifier: CU_MEM_HANDLE_TYPE_FABRIC
#ifdef USE_HYLINK
// Hygon DTK extends the HIP shareable-handle API with a real fabric handle
// type for hylink cross-machine sharing. 0x8 is outside the enum's
// declared range, so spell it as a cast instead of an enum constant.
#define CU_MEM_HANDLE_TYPE_FABRIC static_cast<hipMemAllocationHandleType>(0x8)
#else
// Note: HIP does not currently support multi-node (fabric-based) transfers.
// Use POSIX file descriptor handle type for now, which only supports
// intra-node (same-machine) memory sharing between processes.
// TODO: Change to appropriate handle type when HIP adds multi-node support.
#define CU_MEM_HANDLE_TYPE_FABRIC hipMemHandleTypePosixFileDescriptor
#endif

// hipify-perl warning: unsupported HIP identifier:
// CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_WITH_CUDA_VMM_SUPPORTED
#define CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_WITH_CUDA_VMM_SUPPORTED \
    hipDeviceAttributeVirtualMemoryManagementSupported

// hipify-perl warning: unsupported HIP identifier: CUmemFabricHandle
#define CUmemFabricHandle void*

// HIP mappings for nvlink_allocator compatibility
// Map CUDA symbols to closest HIP equivalents
#define CUDA_ERROR_NOT_PERMITTED hipErrorNotSupported
#define CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED \
    hipDeviceAttributeVirtualMemoryManagementSupported

// CUDA runtime names used by Mooncake PG, whose sources are not hipified.
#define cudaError_t hipError_t
#define cudaStream_t hipStream_t
#define cudaEvent_t hipEvent_t
#define cudaFuncAttributes hipFuncAttributes
#define cudaStreamCaptureStatus hipStreamCaptureStatus
#define cudaSuccess hipSuccess
#define cudaErrorNotReady hipErrorNotReady
#define cudaStreamCaptureStatusNone hipStreamCaptureStatusNone
#define cudaEventDisableTiming hipEventDisableTiming
#define cudaStreamNonBlocking hipStreamNonBlocking
#define cudaHostAllocMapped hipHostMallocMapped
#define cudaHostAllocPortable hipHostMallocPortable
#define cudaMemcpyDeviceToDevice hipMemcpyDeviceToDevice
#define cudaMemcpyHostToDevice hipMemcpyHostToDevice
#define cudaGetErrorString hipGetErrorString
#define cudaSetDevice hipSetDevice
#define cudaGetDevice hipGetDevice
#define cudaGetDeviceCount hipGetDeviceCount
#define cudaDeviceSynchronize hipDeviceSynchronize
#define cudaMalloc hipMalloc
#define cudaFree hipFree
#define cudaHostAlloc hipHostMalloc
#define cudaFreeHost hipHostFree
#define cudaMemcpyAsync hipMemcpyAsync
#define cudaMemsetAsync hipMemsetAsync
#define cudaStreamCreateWithFlags hipStreamCreateWithFlags
#define cudaStreamDestroy hipStreamDestroy
#define cudaStreamSynchronize hipStreamSynchronize
#define cudaStreamWaitEvent hipStreamWaitEvent
#define cudaStreamIsCapturing hipStreamIsCapturing
#define cudaEventCreateWithFlags hipEventCreateWithFlags
#define cudaEventDestroy hipEventDestroy
#define cudaEventRecord hipEventRecord
#define cudaEventQuery hipEventQuery
#define cudaFuncGetAttributes hipFuncGetAttributes

// HIP has no typed overload of this function.
template <typename T>
static inline hipError_t cudaHostGetDevicePointer(T** devicePtr, void* hostPtr,
                                                  unsigned int flags) {
    return hipHostGetDevicePointer(reinterpret_cast<void**>(devicePtr), hostPtr,
                                   flags);
}
