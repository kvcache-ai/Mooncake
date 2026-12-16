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

#include "utils.h"

#include <cstring>

namespace mooncake {
namespace tent {

void fillData(void* addr, size_t length, uint8_t seed) {
#ifdef USE_XPU
    if (isXpuMemory(addr)) {
        std::vector<uint8_t> data(length);
        fillData(data.data(), length, seed);
        copyXpuData(addr, data.data(), length);
        return;
    }
#endif
#ifdef USE_MLU
    if (isMluMemory(addr)) {
        std::vector<uint8_t> data(length);
        fillData(data.data(), length, seed);
        copyMluData(data.data(), addr, length, true);
        return;
    }
#endif
#if defined(USE_CUDA)
    if (isCudaMemory(addr)) {
        useCudaDeviceOf(addr);
        auto err = cudaMemset(addr, seed, length);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemset failed: " << cudaGetErrorString(err);
        return;
    }
#elif defined(USE_SUNRISE)
    if (isCudaMemory(addr)) {
        auto err = cudaMemset(addr, seed, length);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemset failed: " << cudaGetErrorString(err);
        return;
    }
#endif
#ifdef USE_HIP
    if (isHipMemory(addr)) {
        auto err = hipMemset(addr, seed, length);
        LOG_ASSERT(err == hipSuccess)
            << "hipMemset failed: " << hipGetErrorString(err);
        return;
    }
#endif
    if (XferBenchConfig::xport_type != "hp_tcp" ||
        !XferBenchConfig::check_consistency) {
        std::memset(addr, seed, length);
        return;
    }
    // A constant byte pattern cannot detect reordered or duplicated slices.
    std::mt19937 data(seed);
    auto* bytes = static_cast<uint8_t*>(addr);
    for (size_t i = 0; i < length; ++i) {
        bytes[i] = static_cast<uint8_t>(data());
    }
}

uint8_t fillData(void* addr, size_t length) {
    uint8_t seed = (uint8_t)SimpleRandom::Get().next(256);
    fillData(addr, length, seed);
    return seed;
}

void verifyData(void* addr, size_t length, uint8_t seed) {
    std::vector<uint8_t> ref_data(length, seed);
#ifdef USE_XPU
    if (isXpuMemory(addr)) {
        fillData(ref_data.data(), length, seed);
        std::vector<uint8_t> act_data(length);
        copyXpuData(act_data.data(), addr, length);
        if (std::memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#endif
#ifdef USE_MLU
    if (isMluMemory(addr)) {
        fillData(ref_data.data(), length, seed);
        std::vector<uint8_t> act_data(length);
        copyMluData(act_data.data(), addr, length, false);
        if (std::memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#endif
#if defined(USE_CUDA)
    if (isCudaMemory(addr)) {
        useCudaDeviceOf(addr);
        std::vector<uint8_t> act_data(length);
        auto err = cudaMemcpy(act_data.data(), addr, length, cudaMemcpyDefault);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemcpy failed: " << cudaGetErrorString(err);
        if (std::memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#elif defined(USE_SUNRISE)
    if (isCudaMemory(addr)) {
        std::vector<uint8_t> act_data(length);
        auto err =
            cudaMemcpy(act_data.data(), addr, length, cudaMemcpyDeviceToHost);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemcpy failed: " << cudaGetErrorString(err);
        if (std::memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#endif
#ifdef USE_HIP
    if (isHipMemory(addr)) {
        std::vector<uint8_t> act_data(length);
        auto err = hipMemcpy(act_data.data(), addr, length, hipMemcpyDefault);
        LOG_ASSERT(err == hipSuccess)
            << "hipMemcpy failed: " << hipGetErrorString(err);
        if (std::memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#endif
    if (XferBenchConfig::xport_type == "hp_tcp" &&
        XferBenchConfig::check_consistency) {
        fillData(ref_data.data(), length, seed);
    }
    if (std::memcmp(addr, ref_data.data(), length)) {
        LOG(FATAL) << "Inconsistent data detected";
    }
}

}  // namespace tent
}  // namespace mooncake
