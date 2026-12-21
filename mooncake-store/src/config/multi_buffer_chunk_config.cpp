#include "config/multi_buffer_chunk_config.h"

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"
#include "integer_parser.h"

namespace mooncake {

MultiBufferChunkConfig MultiBufferChunkConfig::FromEnvironment() {
    using Variables = MultiBufferChunkEnvironmentVariables;
    MultiBufferChunkConfig config;

    const auto raw_value =
        Environ::Read(Variables::MC_STORE_MULTI_BUFFER_MAX_SLICES);
    if (!raw_value.has_value()) {
        return config;
    }

    const auto parsed = TryParseInteger<size_t>(
        *raw_value,
        {.trim_ascii_whitespace = false, .allow_leading_plus = false});
    if (parsed.has_value()) {
        config.max_slices = *parsed;
    } else {
        LOG(WARNING) << "Invalid value for MC_STORE_MULTI_BUFFER_MAX_SLICES: '"
                     << *raw_value << "', using default " << config.max_slices;
    }
    return config;
}

std::vector<MultiBufferChunkRange> PlanMultiBufferChunks(
    const std::vector<size_t>& slice_counts, size_t max_slices) {
    if (slice_counts.empty()) {
        return {};
    }
    if (max_slices == 0) {
        return {{0, slice_counts.size()}};
    }

    std::vector<MultiBufferChunkRange> chunks;
    size_t chunk_begin = 0;
    size_t current_slices = 0;
    for (size_t i = 0; i < slice_counts.size(); ++i) {
        const size_t count = slice_counts[i];
        if (i > chunk_begin && count > max_slices - current_slices) {
            chunks.push_back({chunk_begin, i});
            chunk_begin = i;
            current_slices = 0;
        }
        if (count > max_slices) {
            // Keep an oversized key atomic in its own 1-key range so we never
            // split a key or overflow current_slices.
            chunks.push_back({chunk_begin, i + 1});
            chunk_begin = i + 1;
            current_slices = 0;
        } else {
            current_slices += count;
        }
    }
    if (chunk_begin < slice_counts.size()) {
        chunks.push_back({chunk_begin, slice_counts.size()});
    }
    return chunks;
}

}  // namespace mooncake
