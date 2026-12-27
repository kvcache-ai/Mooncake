#include <cassert>
#include <sys/types.h>

#include "cuda_alike.h"

extern "C" {
void* mc_allocator_malloc(ssize_t size, int device, cudaStream_t stream);
extern int fabric_calls, plain_calls;
extern CUresult fabric_result, plain_result;

cudaError_t cudaGetDeviceCount(int* count) {
    *count = 4;
    return cudaSuccess;
}
}

int main() {
    auto allocate = [](int device) {
        return mc_allocator_malloc(2 << 20, device, nullptr);
    };

    for (int device : {0, 1}) {
        fabric_result =
            device == 0 ? CUDA_ERROR_NOT_PERMITTED : CUDA_ERROR_NOT_SUPPORTED;
        fabric_calls = plain_calls = 0;
        assert(allocate(device));
        assert(allocate(device));
        assert(fabric_calls == 1 && plain_calls == 2);
    }

    // A failed fallback does not establish a usable allocation mode.
    fabric_calls = plain_calls = 0;
    plain_result = CUDA_ERROR_OUT_OF_MEMORY;
    assert(!allocate(2));
    plain_result = CUDA_SUCCESS;
    assert(allocate(2));
    assert(fabric_calls == 2 && plain_calls == 2);

    // Preserve FABRIC on a device where it has already worked.
    fabric_calls = plain_calls = 0;
    fabric_result = CUDA_SUCCESS;
    assert(allocate(3));
    fabric_result = CUDA_ERROR_NOT_PERMITTED;
    assert(allocate(3));
    fabric_result = CUDA_SUCCESS;
    assert(allocate(3));
    assert(fabric_calls == 3 && plain_calls == 1);
}
