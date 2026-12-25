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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace mooncake {

// Multi-buffer per-peer partitioning is scoped to Ascend protocols, where each
// remote buffer maps to a distinct NPU/target engine (matching
// GroupMultiBufferTransfers() in real_client.cpp).
inline bool ShouldPartitionRemoteBuffers(std::string_view protocol) {
    return protocol == "ascend" || protocol == "ascend_direct";
}

struct RemoteBufferRange {
    uint64_t addr = 0;
    uint64_t length = 0;
};

// Build sorted, strictly disjoint remote buffer ranges from a segment's buffer
// snapshot. Duplicate entries with identical (addr, length) (such as Ascend
// dual-engine or pairwise multi-engine registrations) are collapsed.
//
// Returns empty when splitting is unnecessary (<= 1 distinct buffer),
// ambiguous (overlapping non-identical ranges), or excessive (> max_buffers).
template <typename BufferList>
inline std::vector<RemoteBufferRange> BuildDisjointRemoteBufferRanges(
    const BufferList& buffers, size_t max_buffers = 64) {
    if (buffers.size() <= 1) {
        return {};
    }
    std::vector<RemoteBufferRange> ranges;
    ranges.reserve(buffers.size());
    for (const auto& buf : buffers) {
        if (buf.length == 0) {
            continue;
        }
        ranges.push_back(RemoteBufferRange{buf.addr, buf.length});
    }
    if (ranges.size() <= 1) {
        return {};
    }
    std::sort(ranges.begin(), ranges.end(),
              [](const RemoteBufferRange& a, const RemoteBufferRange& b) {
                  if (a.addr != b.addr) return a.addr < b.addr;
                  return a.length < b.length;
              });
    ranges.erase(
        std::unique(ranges.begin(), ranges.end(),
                    [](const RemoteBufferRange& a, const RemoteBufferRange& b) {
                        return a.addr == b.addr && a.length == b.length;
                    }),
        ranges.end());
    if (ranges.size() <= 1 || ranges.size() > max_buffers) {
        return {};
    }
    for (size_t i = 1; i < ranges.size(); ++i) {
        const auto& prev = ranges[i - 1];
        if (ranges[i].addr - prev.addr < prev.length) {
            return {};
        }
    }
    return ranges;
}

// Return the index in `ranges` that fully covers [addr, addr + length), or
// ranges.size() when no range matches (fallback bucket).
inline size_t FindRemoteBufferBucket(
    const std::vector<RemoteBufferRange>& ranges, uint64_t addr,
    uint64_t length) {
    if (ranges.empty()) {
        return 0;
    }
    auto it = std::upper_bound(ranges.begin(), ranges.end(), addr,
                               [](uint64_t needle, const RemoteBufferRange& r) {
                                   return needle < r.addr;
                               });
    if (it == ranges.begin()) {
        return ranges.size();
    }
    --it;
    const uint64_t offset = addr - it->addr;
    if (length == 0) {
        return offset < it->length ? static_cast<size_t>(it - ranges.begin())
                                   : ranges.size();
    }
    if (offset <= it->length && length <= it->length - offset) {
        return static_cast<size_t>(it - ranges.begin());
    }
    return ranges.size();
}

}  // namespace mooncake
