#include "gds/gds_read_scatter.h"

#include <cstdint>

namespace mooncake {
namespace {
__global__ void Scatter(const char* source, const GdsScatterSlice* slices) {
    const auto s = slices[blockIdx.x];
    auto* dst = static_cast<char*>(s.destination);
    const auto* src = source + s.offset;
    const size_t index = blockIdx.y * blockDim.x + threadIdx.x;
    const size_t stride = gridDim.y * blockDim.x;
    if ((reinterpret_cast<uintptr_t>(src) % 16 == 0) &&
        (reinterpret_cast<uintptr_t>(dst) % 16 == 0)) {
        auto* d = reinterpret_cast<uint4*>(dst);
        const auto* p = reinterpret_cast<const uint4*>(src);
        for (size_t i = index; i < s.size / 16; i += stride) d[i] = p[i];
        for (size_t i = (s.size / 16) * 16 + index; i < s.size; i += stride)
            dst[i] = src[i];
    } else {
        for (size_t i = index; i < s.size; i += stride) dst[i] = src[i];
    }
}
}  // namespace

cudaError_t LaunchGdsReadScatter(const void* source,
                                const GdsScatterSlice* device_slices,
                                unsigned count, cudaStream_t stream) {
    if (count == 0) return cudaSuccess;
    Scatter<<<dim3(count, 8), 256, 0, stream>>>(
        static_cast<const char*>(source), device_slices);
    return cudaGetLastError();
}
}  // namespace mooncake
