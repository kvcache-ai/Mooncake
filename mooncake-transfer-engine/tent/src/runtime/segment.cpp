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
#include <iterator>
#include <set>
#include <tuple>

#include "tent/common/status.h"
#include "tent/common/utils/os.h"
#include "tent/runtime/control_plane.h"

namespace mooncake {
namespace tent {
void BufferRangeIndex::rebuild(const std::vector<BufferDesc> &buffers) {
    entries_.clear();
    empty_entries_.clear();
    entries_.reserve(buffers.size());
    for (size_t i = 0; i < buffers.size(); ++i) {
        const uint64_t end = buffers[i].addr + buffers[i].length;
        if (buffers[i].length == 0)
            empty_entries_.push_back({buffers[i].addr, end, i});
        else if (end > buffers[i].addr)
            entries_.push_back({buffers[i].addr, end, i});
    }
    auto by_range = [](const Entry &lhs, const Entry &rhs) {
        return std::tie(lhs.begin, lhs.end, lhs.position) <
               std::tie(rhs.begin, rhs.end, rhs.position);
    };
    auto same_range = [](const Entry &lhs, const Entry &rhs) {
        return lhs.begin == rhs.begin && lhs.end == rhs.end;
    };
    for (auto *list : {&entries_, &empty_entries_}) {
        std::sort(list->begin(), list->end(), by_range);
        list->erase(std::unique(list->begin(), list->end(), same_range),
                    list->end());
    }
    auto overlaps = [](const Entry &lhs, const Entry &rhs) {
        return rhs.begin < lhs.end;
    };
    unique_cover_ = std::adjacent_find(entries_.begin(), entries_.end(),
                                       overlaps) == entries_.end();
    if (!unique_cover_) {
        entries_.clear();
        entries_.shrink_to_fit();
        empty_entries_.clear();
        empty_entries_.shrink_to_fit();
    }
    indexed_count_ = buffers.size();
}

std::optional<size_t> BufferRangeIndex::find(uint64_t base,
                                             uint64_t length) const {
    if (!unique_cover_) return std::nullopt;
    if (length == 0) return findPoint(base);
    return findRange(base, length);
}

std::optional<size_t> BufferRangeIndex::findRange(uint64_t base,
                                                  uint64_t length) const {
    auto after = std::upper_bound(
        entries_.begin(), entries_.end(), base,
        [](uint64_t value, const Entry &entry) { return value < entry.begin; });
    if (after == entries_.begin()) return std::nullopt;
    auto candidate = std::prev(after);
    if (base + length > candidate->end) return std::nullopt;
    return candidate->position;
}

std::optional<size_t> BufferRangeIndex::findPoint(uint64_t base) const {
    auto starts_before = [](const Entry &entry, uint64_t value) {
        return entry.begin < value;
    };
    std::optional<size_t> found;
    auto keep = [&found](size_t position) {
        if (!found || position < *found) found = position;
    };

    auto empty = std::lower_bound(empty_entries_.begin(), empty_entries_.end(),
                                  base, starts_before);
    if (empty != empty_entries_.end() && empty->begin == base)
        keep(empty->position);

    auto right =
        std::lower_bound(entries_.begin(), entries_.end(), base, starts_before);
    if (right != entries_.end() && right->begin == base) keep(right->position);

    if (right != entries_.begin() && std::prev(right)->end >= base)
        keep(std::prev(right)->position);

    return found;
}

BufferDesc *SegmentDesc::findBuffer(uint64_t base, uint64_t length) {
    if (type != SegmentType::Memory) return nullptr;
    auto &cast = std::get<MemorySegmentDesc>(detail);
    if (base + length < base) return nullptr;
    if (cast.buffer_range_index.validFor(cast.buffers)) {
        auto position = cast.buffer_range_index.find(base, length);
        return position ? &cast.buffers[*position] : nullptr;
    }
    for (auto &entry : cast.buffers) {
        if (entry.addr + entry.length < entry.addr) continue;

        if (entry.addr <= base && base + length <= entry.addr + entry.length)
            return &entry;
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
