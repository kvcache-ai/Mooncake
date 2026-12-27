#include <cuda.h>

extern "C" {
int range_calls = 0;

CUresult cuMemGetAddressRange_v2(CUdeviceptr* base, size_t* size,
                                 CUdeviceptr address) {
    ++range_calls;
    *base = address == 0x101000 ? 0x100000 : address;
    *size = 8192;
    return CUDA_SUCCESS;
}

CUresult cuMemRetainAllocationHandle(CUmemGenericAllocationHandle*, void*) {
    return CUDA_ERROR_INVALID_VALUE;
}
}

extern "C" {
int fabric_calls = 0;
int plain_calls = 0;
CUresult fabric_result = CUDA_ERROR_NOT_PERMITTED;
CUresult plain_result = CUDA_SUCCESS;

CUresult cuDeviceGet(CUdevice* device, int ordinal) {
    *device = ordinal;
    return CUDA_SUCCESS;
}

CUresult cuDeviceGetAttribute(int* value, CUdevice_attribute, CUdevice) {
    *value = 1;
    return CUDA_SUCCESS;
}

CUresult cuMemGetAllocationGranularity(size_t* size, const CUmemAllocationProp*,
                                       CUmemAllocationGranularity_flags) {
    *size = 2 << 20;
    return CUDA_SUCCESS;
}

CUresult cuMemCreate(CUmemGenericAllocationHandle* handle, size_t,
                     const CUmemAllocationProp* prop, unsigned long long) {
    *handle = 1;
    if (prop->requestedHandleTypes) {
        ++fabric_calls;
        return fabric_result;
    }
    ++plain_calls;
    return plain_result;
}

CUresult cuMemAddressReserve(CUdeviceptr* ptr, size_t, size_t, CUdeviceptr,
                             unsigned long long) {
    *ptr = 0x200000;
    return CUDA_SUCCESS;
}

CUresult cuMemMap(CUdeviceptr, size_t, size_t, CUmemGenericAllocationHandle,
                  unsigned long long) {
    return CUDA_SUCCESS;
}

CUresult cuMemSetAccess(CUdeviceptr, size_t, const CUmemAccessDesc*, size_t) {
    return CUDA_SUCCESS;
}

CUresult cuMemRelease(CUmemGenericAllocationHandle) { return CUDA_SUCCESS; }
}
