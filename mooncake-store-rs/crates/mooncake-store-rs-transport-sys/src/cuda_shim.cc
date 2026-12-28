#include <cstddef>

#ifdef USE_CUDA
#include "cuda_driver.h"
#else
#include <cstdint>
#include <dlfcn.h>
#endif

// Device ordinal zero is valid. Use -1 for host memory.
extern "C" int mooncake_cuda_pointer_device(const void* addr, int* device_id) {
    if (!addr || !device_id) return -1;
    *device_id = -1;
#ifdef USE_CUDA
    if (!mooncake::isCudaDriverAvailable()) return 0;
    // VMM mappings can have a device ordinal but no owning CUcontext.
    unsigned int type = 0;
    int ordinal = -1;
    CUpointer_attribute attrs[] = {CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
                                   CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL};
    void* values[] = {&type, &ordinal};
    CUresult rc = MOONCAKE_CUDA_SYMBOL(cuPointerGetAttributes)(
        2, attrs, values, reinterpret_cast<CUdeviceptr>(addr));
    // Avoid initializing CUDA on behalf of host-only callers.
    if (rc == CUDA_ERROR_NOT_INITIALIZED || rc == CUDA_ERROR_NO_DEVICE)
        return 0;
    if (rc != CUDA_SUCCESS) return rc;
    if (type == 0 || type == CU_MEMORYTYPE_HOST) return 0;
    if (type != CU_MEMORYTYPE_DEVICE && type != CU_MEMORYTYPE_UNIFIED)
        return CUDA_ERROR_INVALID_VALUE;
    if (ordinal < 0) return CUDA_ERROR_INVALID_DEVICE;
    *device_id = ordinal;
#else
    // A CPU-only Store can be embedded in a CUDA process. Don't load or
    // initialize the driver for host applications.
    void* driver = dlopen("libcuda.so.1", RTLD_NOLOAD | RTLD_LAZY);
    if (!driver) return 0;
    using Query = int (*)(unsigned int, int*, void**, uint64_t);
    auto query =
        reinterpret_cast<Query>(dlsym(driver, "cuPointerGetAttributes"));
    int attribute = 2;  // CU_POINTER_ATTRIBUTE_MEMORY_TYPE
    unsigned int type = 0;
    void* output = &type;
    int rc =
        query ? query(1, &attribute, &output, reinterpret_cast<uintptr_t>(addr))
              : -1;
    dlclose(driver);
    // CUDA_ERROR_NOT_INITIALIZED and CUDA_ERROR_NO_DEVICE allow host buffers.
    if (rc == 3 || rc == 100) return 0;
    if (rc != 0) return rc;
    // Unregistered host memory is 0, CU_MEMORYTYPE_HOST is 1.
    if (type != 0 && type != 1) return -2;
#endif
    return 0;
}

extern "C" int mooncake_cuda_device_memcpy_d2h(int device_id, void* dst,
                                               const void* src, size_t len) {
#ifdef USE_CUDA
    CUdevice device;
    CUresult rc = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&device, device_id);
    if (rc != CUDA_SUCCESS) return rc;
    CUcontext primary;
    rc = MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRetain)(&primary, device);
    if (rc != CUDA_SUCCESS) return rc;

    // Preserve the worker's current context, including a non-primary one.
    rc = MOONCAKE_CUDA_SYMBOL(cuCtxPushCurrent)(primary);
    if (rc == CUDA_SUCCESS) {
        rc = MOONCAKE_CUDA_SYMBOL(cuMemcpyDtoH)(
            dst, reinterpret_cast<CUdeviceptr>(src), len);
        CUcontext popped;
        CUresult pop = MOONCAKE_CUDA_SYMBOL(cuCtxPopCurrent)(&popped);
        if (rc == CUDA_SUCCESS) rc = pop;
    }
    CUresult release = MOONCAKE_CUDA_SYMBOL(cuDevicePrimaryCtxRelease)(device);
    return rc == CUDA_SUCCESS ? release : rc;
#else
    (void)device_id;
    (void)dst;
    (void)src;
    (void)len;
    return -1;
#endif
}
