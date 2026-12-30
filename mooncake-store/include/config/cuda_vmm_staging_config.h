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

#pragma once

#include <cstddef>

namespace mooncake {

// Configuration for the 3-tier CUDA VMM staging fallback in RealClient.
struct CudaVmmStagingConfig {
    static constexpr size_t kDefaultStagingBytes = 256ULL << 20;  // 256 MiB
    static constexpr size_t kMinStagingBytes = 4ULL << 20;        // 4 MiB
    static constexpr size_t kMaxStagingBytes = 1ULL << 30;        // 1 GiB

    // MC_STORE_VMM_STAGING_BYTES: per-direction staging buffer capacity.
    size_t staging_bytes = kDefaultStagingBytes;
    // MC_STORE_VMM_FORCE_TIER: optional 1/2/3 override (0 = auto 1 -> 2 -> 3).
    int force_tier = 0;

    static CudaVmmStagingConfig FromEnvironment();
};

}  // namespace mooncake
