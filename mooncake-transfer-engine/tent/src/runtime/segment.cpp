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

#include "tent/runtime/segment_registry.h"

#include <algorithm>
#include <cassert>
#include <set>

#include "tent/common/status.h"
#include "tent/common/utils/os.h"
#include "tent/runtime/control_plane.h"

namespace mooncake {
namespace tent {
BufferDesc *SegmentDesc::findBuffer(uint64_t base, uint64_t length) {
    if (type != SegmentType::Memory) return nullptr;
    // Check for integer overflow in base + length
    const uint64_t query_end = base + length;
    if (query_end < base) return nullptr;
    auto &cast = std::get<MemorySegmentDesc>(detail);
    if (query_end > 0 && cast.hasValidBufferIndex()) {
        const auto &max_ends = cast.buffer_prefix_max_end;
        auto it = std::lower_bound(max_ends.begin(), max_ends.end(), query_end);
        if (it == max_ends.end()) return nullptr;
        const auto idx = static_cast<size_t>(it - max_ends.begin());
        auto &candidate = cast.buffers[idx];
        const uint64_t cand_end = candidate.addr + candidate.length;
        if (cand_end >= candidate.addr && candidate.addr <= base &&
            query_end <= cand_end) {
            return &candidate;
        }
        return nullptr;
    }
    for (auto &entry : cast.buffers) {
        const uint64_t buf_end = entry.addr + entry.length;
        if (buf_end < entry.addr) continue;

        if (entry.addr <= base && query_end <= buf_end) return &entry;
    }
    return nullptr;
}

DeviceDesc *SegmentDesc::findDevice(const std::string &name) {
    if (type != SegmentType::Memory) return nullptr;
    auto &cast = std::get<MemorySegmentDesc>(detail);
    for (auto &entry : cast.devices) {
        if (entry.name == name) return &entry;
    }
    return nullptr;
}
}  // namespace tent
}  // namespace mooncake
