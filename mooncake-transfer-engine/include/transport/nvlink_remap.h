// Copyright 2024 KVCache.AI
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

#include <glog/logging.h>

#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdlib>

namespace mooncake {

// Seconds a peer mapping may stay unused before it is unmapped; 0 disables
// reclaim. Invalid values fall back to the default.
inline uint64_t nvlinkRemapIdleSeconds() {
    constexpr uint64_t kDefaultSec = 60;
    constexpr uint64_t kMaxSec = 24 * 3600;
    const char *value = getenv("MC_NVLINK_REMAP_IDLE_SEC");
    if (!value) return kDefaultSec;
    errno = 0;
    char *end = nullptr;
    const unsigned long long sec = std::strtoull(value, &end, 10);
    // strtoull accepts a sign and leading spaces, and wraps "-1".
    if (!isdigit(static_cast<unsigned char>(value[0])) || *end != '\0' ||
        errno == ERANGE) {
        LOG(WARNING) << "NvlinkTransport: invalid MC_NVLINK_REMAP_IDLE_SEC="
                     << value << ", using " << kDefaultSec;
        return kDefaultSec;
    }
    if (sec > kMaxSec) {
        LOG(WARNING) << "NvlinkTransport: MC_NVLINK_REMAP_IDLE_SEC=" << value
                     << " capped at " << kMaxSec;
        return kMaxSec;
    }
    return sec;
}

}  // namespace mooncake
