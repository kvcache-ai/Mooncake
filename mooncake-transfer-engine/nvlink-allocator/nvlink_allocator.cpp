#include "cuda_alike.h"
#include <sys/types.h>

#include <cstdio>
#include <iostream>
#include <mutex>
#include <new>
#include <unordered_map>

// ref: http://github.com/NVIDIA/nccl/blob/v2.28.9-1/src/allocator.cc#L53-L68
static CUresult cuMemCreateTryFabric(CUmemGenericAllocationHandle *handle,
                                     size_t size, CUmemAllocationProp *prop,
                                     unsigned long long flags) {
    CUresult err = MOONCAKE_CUDA_SYMBOL(cuMemCreate)(handle, size, prop, flags);
    if ((prop->requestedHandleTypes & CU_MEM_HANDLE_TYPE_FABRIC) &&
        (err == CUDA_ERROR_NOT_PERMITTED || err == CUDA_ERROR_NOT_SUPPORTED)) {
        prop->requestedHandleTypes = static_cast<CUmemAllocationHandleType>(
            prop->requestedHandleTypes & ~CU_MEM_HANDLE_TYPE_FABRIC);
        err = MOONCAKE_CUDA_SYMBOL(cuMemCreate)(handle, size, prop, flags);
    }
    return err;
}

enum class MemoryBackendType { use_cudamalloc, use_cumemcreate, unknown };

namespace {

MemoryBackendType ProbeAllocatorBackend(int device_id) {
    CUdevice dev;
    CUresult res = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&dev, device_id);
    if (res != CUDA_SUCCESS) {
        return MemoryBackendType::unknown;
    }

    int fabric_attr = 0;
    res = MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
        &fabric_attr, CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED, dev);
    if (res != CUDA_SUCCESS || !fabric_attr) {
        return MemoryBackendType::use_cudamalloc;
    }

    CUmemAllocationProp prop = {};
    prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    prop.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    prop.location.id = dev;
    prop.requestedHandleTypes = CU_MEM_HANDLE_TYPE_FABRIC;

    CUmemGenericAllocationHandle handle;
    size_t size = 4096;

    res = MOONCAKE_CUDA_SYMBOL(cuMemCreate)(&handle, size, &prop, 0);
    if (res == CUDA_SUCCESS) {
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return MemoryBackendType::use_cumemcreate;
    }
    return MemoryBackendType::use_cudamalloc;
}

void *AllocateFabricMemory(ssize_t size, int device, cudaStream_t stream) {
    (void)stream;
    size_t granularity = 0;
    CUdevice currentDev;
    CUmemAllocationProp prop = {};
    CUmemGenericAllocationHandle handle;
    void *ptr = nullptr;
    int flag = 0;
    CUresult result = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&currentDev, device);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuDeviceGet failed: " << result << "\n";
        return nullptr;
    }
    prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    prop.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    prop.location.id = currentDev;

    int fabric_supported = 0;
    result = MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
        &fabric_supported, CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED,
        currentDev);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuDeviceGetAttribute (fabric) failed: " << result << "\n";
        return nullptr;
    }
    // A device may support FABRIC even when this process has no IMEX access.
    static std::mutex fabric_mutex;
    static std::unordered_map<int, bool> fabric_usable;
    bool probe_fabric = false;
    if (fabric_supported) {
        std::lock_guard<std::mutex> lock(fabric_mutex);
        auto it = fabric_usable.find(device);
        probe_fabric = it == fabric_usable.end();
        if (probe_fabric || it->second) {
            prop.requestedHandleTypes = CU_MEM_HANDLE_TYPE_FABRIC;
        }
    }

    result = MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
        &flag, CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_WITH_CUDA_VMM_SUPPORTED,
        currentDev);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuDeviceGetAttribute failed: " << result;
        return nullptr;
    }
    if (flag) prop.allocFlags.gpuDirectRDMACapable = 1;
    result = MOONCAKE_CUDA_SYMBOL(cuMemGetAllocationGranularity)(
        &granularity, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuMemGetAllocationGranularity failed: " << result;
        return nullptr;
    }
    size = (size + granularity - 1) & ~(granularity - 1);
    if (size == 0) size = granularity;
    result = cuMemCreateTryFabric(&handle, size, &prop, 0);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuMemCreateTryFabric failed: " << result;
        return nullptr;
    }
    if (probe_fabric) {
        try {
            std::lock_guard<std::mutex> lock(fabric_mutex);
            // A successful FABRIC allocation wins over a concurrent fallback.
            if (prop.requestedHandleTypes & CU_MEM_HANDLE_TYPE_FABRIC) {
                fabric_usable[device] = true;
            } else {
                fabric_usable.emplace(device, false);
            }
        } catch (const std::bad_alloc &) {
            // The handle is valid. Map it and let the next request probe again.
            std::fputs("Insufficient host memory to cache FABRIC support\n",
                       stderr);
        }
    }
    result = MOONCAKE_CUDA_SYMBOL(cuMemAddressReserve)((CUdeviceptr *)&ptr,
                                                       size, granularity, 0, 0);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuMemAddressReserve failed: " << result;
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return nullptr;
    }
    result =
        MOONCAKE_CUDA_SYMBOL(cuMemMap)((CUdeviceptr)ptr, size, 0, handle, 0);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuMemMap failed: " << result;
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return nullptr;
    }
    int device_count;
    cudaGetDeviceCount(&device_count);
    CUmemAccessDesc accessDesc[device_count];
    for (int idx = 0; idx < device_count; ++idx) {
        accessDesc[idx].location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        accessDesc[idx].location.id = idx;
        accessDesc[idx].flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
    }
    result = MOONCAKE_CUDA_SYMBOL(cuMemSetAccess)((CUdeviceptr)ptr, size,
                                                  accessDesc, device_count);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuMemSetAccess failed: " << result;
        MOONCAKE_CUDA_SYMBOL(cuMemUnmap)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return nullptr;
    }
    // The mapping keeps the allocation alive until FreeFabricMemory().
    MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
    return ptr;
}

void FreeFabricMemory(void *ptr, ssize_t ssize, int device,
                      cudaStream_t stream) {
    (void)ssize;
    (void)device;
    (void)stream;
    CUmemGenericAllocationHandle handle;
    size_t size = 0;
    if (!ptr) return;
    auto result =
        MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(&handle, ptr);
    if (result != CUDA_SUCCESS) {
        std::cerr << "cuMemRetainAllocationHandle failed: " << result << "\n";
        return;
    }
    // Not all runtimes accept a NULL base output; always pass a real pointer.
    CUdeviceptr base = 0;
    result = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(&base, &size,
                                                        (CUdeviceptr)ptr);
    if (result == CUDA_SUCCESS) {
        MOONCAKE_CUDA_SYMBOL(cuMemUnmap)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)ptr, size);
    }
    MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
}

}  // namespace

extern "C" {

MemoryBackendType mc_probe_fabric_support(int device_id) {
    return ProbeAllocatorBackend(device_id);
}

int mc_allocator_probe(int device_id) {
    return static_cast<int>(ProbeAllocatorBackend(device_id));
}

void *mc_allocator_malloc(ssize_t size, int device, cudaStream_t stream) {
    return AllocateFabricMemory(size, device, stream);
}

void *mc_nvlink_malloc(ssize_t size, int device, cudaStream_t stream) {
    return mc_allocator_malloc(size, device, stream);
}

void mc_allocator_free(void *ptr, ssize_t ssize, int device,
                       cudaStream_t stream) {
    FreeFabricMemory(ptr, ssize, device, stream);
}

void mc_nvlink_free(void *ptr, ssize_t ssize, int device, cudaStream_t stream) {
    mc_allocator_free(ptr, ssize, device, stream);
}
}
