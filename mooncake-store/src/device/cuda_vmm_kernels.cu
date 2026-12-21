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
//
// Generic CUDA gather/scatter kernels for Mooncake Store VMM staging fallback.
// Loaded via CUDA Driver API (cuModuleLoadData) with no libcudart dependency.
//
// Regenerate cuda_vmm_kernels_ptx.h with:
//   nvcc --ptx -arch=compute_75 -O3 cuda_vmm_kernels.cu -o cuda_vmm_kernels.ptx
// (or -arch=compute_70 on CUDA 11/12).

#include <stddef.h>
#include <stdint.h>

struct SliceDesc {
    uint64_t user_ptr;
    uint64_t stage_offset;
    uint64_t length;
};

static_assert(sizeof(SliceDesc) == 24 && alignof(SliceDesc) == 8 &&
                  offsetof(SliceDesc, user_ptr) == 0 &&
                  offsetof(SliceDesc, stage_offset) == 8 &&
                  offsetof(SliceDesc, length) == 16,
              "SliceDesc layout must match host ABI");

__device__ __forceinline__ void block_copy_bytes(
    uint8_t* __restrict__ dst, const uint8_t* __restrict__ src, uint64_t len) {
    if (len == 0) {
        return;
    }

    const uintptr_t s_addr = reinterpret_cast<uintptr_t>(src);
    const uintptr_t d_addr = reinterpret_cast<uintptr_t>(dst);

    // Fast path 1: mutually 16-byte aligned (vectorized uint4).
    if (((s_addr ^ d_addr) & 15u) == 0u && len >= 32u) {
        const uint64_t prefix = (16u - (s_addr & 15u)) & 15u;
        if (threadIdx.x < prefix) {
            dst[threadIdx.x] = src[threadIdx.x];
        }
        const uint64_t rem = len - prefix;
        const uint64_t vec_count = rem >> 4;
        const uint64_t tail_off = prefix + (vec_count << 4);

        const uint4* __restrict__ s4 =
            reinterpret_cast<const uint4*>(src + prefix);
        uint4* __restrict__ d4 = reinterpret_cast<uint4*>(dst + prefix);
        for (uint64_t i = threadIdx.x; i < vec_count; i += blockDim.x) {
            d4[i] = s4[i];
        }
        for (uint64_t i = tail_off + threadIdx.x; i < len; i += blockDim.x) {
            dst[i] = src[i];
        }
        return;
    }

    // Fast path 2: mutually 4-byte aligned (vectorized uint32_t).
    if (((s_addr ^ d_addr) & 3u) == 0u && len >= 16u) {
        const uint64_t prefix = (4u - (s_addr & 3u)) & 3u;
        if (threadIdx.x < prefix) {
            dst[threadIdx.x] = src[threadIdx.x];
        }
        const uint64_t rem = len - prefix;
        const uint64_t vec_count = rem >> 2;
        const uint64_t tail_off = prefix + (vec_count << 2);

        const uint32_t* __restrict__ s4 =
            reinterpret_cast<const uint32_t*>(src + prefix);
        uint32_t* __restrict__ d4 = reinterpret_cast<uint32_t*>(dst + prefix);
        for (uint64_t i = threadIdx.x; i < vec_count; i += blockDim.x) {
            d4[i] = s4[i];
        }
        for (uint64_t i = tail_off + threadIdx.x; i < len; i += blockDim.x) {
            dst[i] = src[i];
        }
        return;
    }

    // General fallback: arbitrary byte lengths and alignments.
    for (uint64_t i = threadIdx.x; i < len; i += blockDim.x) {
        dst[i] = src[i];
    }
}

extern "C" __global__ void vmm_gather_kernel(
    uint8_t* __restrict__ stage_base, const SliceDesc* __restrict__ descs,
    uint32_t num_descs) {
    for (uint32_t idx = blockIdx.x; idx < num_descs; idx += gridDim.x) {
        const SliceDesc d = descs[idx];
        if (d.length == 0) {
            continue;
        }
        const uint8_t* __restrict__ src = reinterpret_cast<const uint8_t*>(
            static_cast<uintptr_t>(d.user_ptr));
        uint8_t* __restrict__ dst = stage_base + d.stage_offset;
        block_copy_bytes(dst, src, d.length);
    }
}

extern "C" __global__ void vmm_scatter_kernel(
    const uint8_t* __restrict__ stage_base, const SliceDesc* __restrict__ descs,
    uint32_t num_descs) {
    for (uint32_t idx = blockIdx.x; idx < num_descs; idx += gridDim.x) {
        const SliceDesc d = descs[idx];
        if (d.length == 0) {
            continue;
        }
        const uint8_t* __restrict__ src = stage_base + d.stage_offset;
        uint8_t* __restrict__ dst =
            reinterpret_cast<uint8_t*>(static_cast<uintptr_t>(d.user_ptr));
        block_copy_bytes(dst, src, d.length);
    }
}
