#pragma once

#include <cuda_runtime.h>
#include <cstddef>

namespace mooncake {
struct GdsScatterSlice {
    void* destination;
    size_t offset;
    size_t size;
};

cudaError_t LaunchGdsReadScatter(const void* source,
                                const GdsScatterSlice* device_slices,
                                unsigned count, cudaStream_t stream);
}  // namespace mooncake
