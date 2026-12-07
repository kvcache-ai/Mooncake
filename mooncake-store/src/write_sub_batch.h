#pragma once

#include <cstddef>
#include <span>
#include <vector>

namespace mooncake {

struct WriteSubBatchRange {
    size_t begin;
    size_t end;
};

// A range contains whole Slices from one file. A small tail joins the
// preceding range so it does not consume a separate worker slot.
inline std::vector<WriteSubBatchRange> SplitWriteSubBatches(
    std::span<const size_t> sizes, size_t target_bytes) {
    std::vector<WriteSubBatchRange> ranges;
    size_t begin = 0;
    size_t bytes = 0;
    for (size_t index = 0; index < sizes.size(); ++index) {
        if (index != begin &&
            (bytes > target_bytes || sizes[index] > target_bytes - bytes)) {
            ranges.push_back({begin, index});
            begin = index;
            bytes = 0;
        }
        bytes += sizes[index];
    }
    if (!ranges.empty() && bytes <= target_bytes / 4) {
        ranges.back().end = sizes.size();
    } else if (begin != sizes.size()) {
        ranges.push_back({begin, sizes.size()});
    }
    return ranges;
}

}  // namespace mooncake
