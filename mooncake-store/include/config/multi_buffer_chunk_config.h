#pragma once

#include <cstddef>
#include <vector>

namespace mooncake {

// Soft slice-budget chunking configuration for multi-buffer batch
// PUT/Upsert/GET calls. Bounding the number of scatter-gather slices submitted
// per internal batch can reduce throughput degradation on large
// high-layer-count batches without extra staging memory or device kernels.
struct MultiBufferChunkConfig {
    static constexpr size_t kDefaultMaxSlices = 32768;

    // MC_STORE_MULTI_BUFFER_MAX_SLICES: soft maximum slices per internal chunk;
    // 0 disables chunking.
    size_t max_slices = kDefaultMaxSlices;

    static MultiBufferChunkConfig FromEnvironment();
};

// Half-open key index range [begin, end) belonging to a single chunk.
struct MultiBufferChunkRange {
    size_t begin = 0;
    size_t end = 0;

    bool operator==(const MultiBufferChunkRange&) const = default;
};

// Partition per-key slice counts into contiguous non-empty ranges whose
// cumulative slice count stays within max_slices.
//
// - Empty slice_counts returns an empty plan.
// - max_slices == 0 disables chunking and returns {{0, slice_counts.size()}}.
// - Every key remains atomic: if a single key alone exceeds max_slices, it is
//   placed in its own 1-key range {i, i + 1}.
// - If total slices <= max_slices, returns {{0, slice_counts.size()}}.
std::vector<MultiBufferChunkRange> PlanMultiBufferChunks(
    const std::vector<size_t>& slice_counts, size_t max_slices);

}  // namespace mooncake
