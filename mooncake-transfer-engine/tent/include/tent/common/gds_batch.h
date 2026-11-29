#pragma once

#include <algorithm>
#include <cstddef>

namespace mooncake::tent {

inline constexpr size_t kGdsMaxEntryBytes = 16ULL << 20;

// cuFile counts entries after large slices are split, across slice boundaries.
template <class Slices, class Emit>
bool forEachGdsBatchEntry(const Slices& slices, size_t batch_depth, Emit emit) {
    if (batch_depth == 0) return false;
    size_t entries = 0;
    for (const auto& slice : slices) {
        for (size_t offset = 0; offset < slice.size;) {
            const size_t length =
                std::min(kGdsMaxEntryBytes, slice.size - offset);
            emit(slice, offset, length, entries == 0);
            offset += length;
            if (++entries == batch_depth) entries = 0;
        }
    }
    return true;
}

}  // namespace mooncake::tent
