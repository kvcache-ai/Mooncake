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
