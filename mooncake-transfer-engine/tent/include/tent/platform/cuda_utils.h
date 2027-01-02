// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef TENT_PLATFORM_CUDA_UTILS_H
#define TENT_PLATFORM_CUDA_UTILS_H

#include "cuda_driver.h"

#include <cstdlib>
#include <filesystem>
#include <mutex>

#include "tent/common/config.h"

namespace mooncake {
namespace tent {

// cuInit() is idempotent and creates no context; the driver API does not
// initialize itself lazily, so it must run before any driver query.
inline CUresult cudaDriverInitResult() {
    static std::once_flag flag;
    static CUresult result = CUDA_ERROR_NOT_INITIALIZED;
    std::call_once(flag, []() {
        // A missing driver permits the same host fallback as no visible
        // devices. Preserve all errors from a loaded driver's cuInit.
        if (!isCudaDriverAvailable()) {
            result = CUDA_ERROR_NO_DEVICE;
            return;
        }
        result = MOONCAKE_CUDA_SYMBOL(cuInit)(0);
#ifdef USE_HYGON
        // Hygon DTK ships libcuda.so.1 inside the container toolkit image, and
        // its cuInit(0) returns CUDA_ERROR_INVALID_DEVICE (101) instead of
        // CUDA_ERROR_NO_DEVICE (100) when no DCU / host hyhal driver is
        // exposed to the container or visible via *_VISIBLE_DEVICES.
        if (result == CUDA_ERROR_INVALID_DEVICE) {
            result = CUDA_ERROR_NO_DEVICE;
        }
#endif
    });
    return result;
}

inline bool ensureCudaDriverInit() {
    return cudaDriverInitResult() == CUDA_SUCCESS;
}

// ibv_reg_mr() on CUDA-compatible device memory requires a loaded peer-memory
// module unless WITH_NVIDIA_PEERMEM explicitly overrides the selection.
// Hygon's hycu kernel module provides built-in peer-memory support (and on
// DTK/mlx5 hosts, ibv_reg_dmabuf_mr returns EINVAL while an open DMA-BUF export
// also blocks ibv_reg_mr), so treat hycu like nvidia_peermem/nv_peer_mem.
// alixpu_peermem is an additional fallback used only when DMA-BUF is
// unavailable.
inline bool useCudaPeerMemoryModule(
    bool dmabuf_unavailable = false,
    const std::filesystem::path& modules = "/sys/module",
    const char* override_value = std::getenv("WITH_NVIDIA_PEERMEM")) {
    const bool loaded = std::filesystem::exists(modules / "nvidia_peermem") ||
                        std::filesystem::exists(modules / "nv_peer_mem") ||
                        std::filesystem::exists(modules / "hycu") ||
                        (dmabuf_unavailable &&
                         std::filesystem::exists(modules / "alixpu_peermem"));
    return override_value ? ConfigHelper::parseBool(override_value, loaded)
                          : loaded;
}

enum class CudaMemoryKind { Unknown, Host, Device, Managed };

struct CudaPointerInfo {
    CudaMemoryKind kind = CudaMemoryKind::Unknown;
    int device = -1;
    bool registered_host = false;

    // Both device and managed allocations can be copied or freed through CUDA.
    bool isCuda() const {
        return kind == CudaMemoryKind::Device ||
               kind == CudaMemoryKind::Managed;
    }
};

// Use the Driver API to avoid creating or switching contexts.
// cuPointerGetAttributes() returns default attributes for unregistered host
// pointers. These attributes do not establish address validity or ownership.
inline CUresult getCudaPointerInfo(const void* ptr, CudaPointerInfo& info) {
    info = {};
    if (!ptr) return CUDA_ERROR_INVALID_VALUE;
    CUresult res = cudaDriverInitResult();
    if (res != CUDA_SUCCESS) return res;
    unsigned int mem_type = 0;
    unsigned int managed = 0;
    int device = -1;
    CUpointer_attribute attributes[] = {CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
                                        CU_POINTER_ATTRIBUTE_IS_MANAGED,
                                        CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL};
    void* values[] = {&mem_type, &managed, &device};
    res = MOONCAKE_CUDA_SYMBOL(cuPointerGetAttributes)(3, attributes, values,
                                                       (CUdeviceptr)ptr);
    if (res != CUDA_SUCCESS) return res;
    if (managed > 1 ||
        (mem_type != 0 && mem_type != CU_MEMORYTYPE_HOST &&
         mem_type != CU_MEMORYTYPE_DEVICE &&
         mem_type != CU_MEMORYTYPE_UNIFIED) ||
        (managed && mem_type == 0))
        return CUDA_ERROR_INVALID_VALUE;
    CudaPointerInfo result;
    if (managed || mem_type == CU_MEMORYTYPE_UNIFIED) {
        result.kind = CudaMemoryKind::Managed;
    } else if (mem_type == CU_MEMORYTYPE_DEVICE) {
        result.kind = CudaMemoryKind::Device;
    } else if (mem_type == 0 || mem_type == CU_MEMORYTYPE_HOST) {
        result.kind = CudaMemoryKind::Host;
        result.registered_host = mem_type == CU_MEMORYTYPE_HOST;
    } else {
        return CUDA_ERROR_INVALID_VALUE;
    }
    if (result.isCuda()) {
        if (device < 0) return CUDA_ERROR_INVALID_DEVICE;
        CUdevice cu_device;
        res = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&cu_device, device);
        if (res != CUDA_SUCCESS) return res;
        result.device = device;
    }
    info = result;
    return CUDA_SUCCESS;
}

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_PLATFORM_CUDA_UTILS_H
