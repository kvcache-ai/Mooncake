#include <cassert>
#include <cstdlib>
#include <new>
#include <sys/types.h>

#include "cuda_alike.h"

extern "C" {
void* mc_allocator_malloc(ssize_t size, int device, cudaStream_t stream);
extern int fabric_calls, plain_calls, live_handles;
extern CUresult fabric_result, plain_result;

cudaError_t cudaGetDeviceCount(int* count) {
    *count = 4;
    return cudaSuccess;
}
}

// Fail the first operator new after the driver hands us a live handle.
static thread_local bool fail_cache_insert = false;

[[gnu::noinline]] void* operator new(size_t size) {
    if (fail_cache_insert && live_handles > 0) {
        fail_cache_insert = false;
        throw std::bad_alloc();
    }
    if (void* ptr = std::malloc(size ? size : 1)) return ptr;
    throw std::bad_alloc();
}

[[gnu::noinline]] void operator delete(void* ptr) noexcept { std::free(ptr); }
[[gnu::noinline]] void operator delete(void* ptr, size_t) noexcept {
    std::free(ptr);
}

int main() {
    auto allocate = [](int device) {
        return mc_allocator_malloc(2 << 20, device, nullptr);
    };

    // A failed cache insert must neither leak the handle nor suppress a probe.
    for (auto result : {CUDA_SUCCESS, CUDA_ERROR_NOT_PERMITTED}) {
        fabric_result = result;
        fail_cache_insert = true;
        assert(allocate(0));
        assert(!fail_cache_insert && live_handles == 0);
    }
    assert(fabric_calls == 2 && plain_calls == 1);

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
