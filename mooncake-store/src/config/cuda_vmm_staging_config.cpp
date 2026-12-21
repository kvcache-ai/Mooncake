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

#include "config/cuda_vmm_staging_config.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstdint>

#include "ascii_string.h"
#include "environ.h"
#include "environment_variables.h"
#include "integer_parser.h"

namespace mooncake {

CudaVmmStagingConfig CudaVmmStagingConfig::FromEnvironment() {
    using Vars = CudaVmmStagingEnvironmentVariables;
    CudaVmmStagingConfig cfg;

    if (const auto raw = Environ::Read(Vars::MC_STORE_VMM_STAGING_BYTES);
        raw && !raw->empty()) {
        const auto parsed =
            TryParseInteger<uint64_t>(TrimAsciiWhitespace(*raw));
        if (!parsed || *parsed == 0) {
            LOG(WARNING) << "Invalid MC_STORE_VMM_STAGING_BYTES='" << *raw
                         << "', using default " << cfg.staging_bytes;
        } else if (*parsed < kMinStagingBytes || *parsed > kMaxStagingBytes) {
            cfg.staging_bytes = static_cast<size_t>(std::clamp<uint64_t>(
                *parsed, kMinStagingBytes, kMaxStagingBytes));
            LOG(WARNING) << "MC_STORE_VMM_STAGING_BYTES=" << *raw
                         << " outside [" << kMinStagingBytes << ", "
                         << kMaxStagingBytes << "], clamped to "
                         << cfg.staging_bytes;
        } else {
            cfg.staging_bytes = static_cast<size_t>(*parsed);
        }
    }

    if (const auto raw = Environ::Read(Vars::MC_STORE_VMM_FORCE_TIER);
        raw && !raw->empty()) {
        const auto trimmed = TrimAsciiWhitespace(*raw);
        if (trimmed == "1" || trimmed == "2" || trimmed == "3") {
            cfg.force_tier = trimmed[0] - '0';
        } else {
            LOG(WARNING) << "Invalid MC_STORE_VMM_FORCE_TIER='" << *raw
                         << "', using auto tier selection";
        }
    }

    return cfg;
}

}  // namespace mooncake
