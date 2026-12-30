#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <utility>
#include <vector>

#include "types.h"

namespace mooncake {

struct ValueWindow {
    uint64_t offset = 0;
    uint64_t length = 0;
};

struct SparseWindowPlannerConfig {
    // Only split two consecutive ranges into separate windows when the gap
    // between them is at least min_gap_bytes (default 16 KiB = 4 x 4 KiB
    // pages).
    uint64_t min_gap_bytes = 16 * 1024;
    // Revert to a single bounding window when a key would require more than
    // max_windows separate windows (default 64, matching RFC #6800).
    size_t max_windows = 64;
};

struct SparseWindowPlan {
    std::vector<ValueWindow> windows;
    // Parallel to the input ranges: index into `windows` covering each range.
    std::vector<size_t> range_to_window;
};

// Computes the single tightest window covering all input (offset, length)
// ranges. Returns INVALID_PARAMS on integer overflow.
inline tl::expected<ValueWindow, ErrorCode> BoundingValueWindow(
    const std::vector<std::pair<size_t, size_t>>& ranges) {
    if (ranges.empty()) return ValueWindow{};
    uint64_t begin = std::numeric_limits<uint64_t>::max();
    uint64_t end = 0;
    for (const auto& [offset, length] : ranges) {
        if (length > std::numeric_limits<uint64_t>::max() - offset) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        begin = std::min(begin, static_cast<uint64_t>(offset));
        end = std::max(end, static_cast<uint64_t>(offset) + length);
    }
    return ValueWindow{begin, end - begin};
}

// Plans one or more sorted, non-overlapping read windows for a key's requested
// (offset, length) ranges within [0, object_size].
//
// Adjacent, overlapping, or nearby ranges separated by fewer than
// config.min_gap_bytes are merged into a single window. If the merged window
// count exceeds config.max_windows (or config.max_windows <= 1), the plan
// collapses to the single bounding window covering all ranges.
inline tl::expected<SparseWindowPlan, ErrorCode> PlanSparseValueWindows(
    const std::vector<std::pair<size_t, size_t>>& ranges, uint64_t object_size,
    const SparseWindowPlannerConfig& config = {}) {
    SparseWindowPlan plan;
    if (ranges.empty()) {
        return plan;
    }

    constexpr uint64_t kMaxInt64 =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    if (object_size > kMaxInt64) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    for (const auto& [offset, length] : ranges) {
        const uint64_t off = static_cast<uint64_t>(offset);
        const uint64_t len = static_cast<uint64_t>(length);
        if (off > object_size || len > object_size - off) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    std::vector<size_t> order(ranges.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        if (ranges[a].first != ranges[b].first) {
            return ranges[a].first < ranges[b].first;
        }
        return ranges[a].second < ranges[b].second;
    });

    plan.range_to_window.assign(ranges.size(), 0);

    const size_t max_windows = std::max<size_t>(config.max_windows, 1);
    uint64_t cur_begin = static_cast<uint64_t>(ranges[order[0]].first);
    uint64_t cur_end =
        cur_begin + static_cast<uint64_t>(ranges[order[0]].second);
    size_t cur_window_idx = 0;
    plan.range_to_window[order[0]] = cur_window_idx;

    for (size_t k = 1; k < order.size(); ++k) {
        const size_t orig_idx = order[k];
        const uint64_t start = static_cast<uint64_t>(ranges[orig_idx].first);
        const uint64_t end =
            start + static_cast<uint64_t>(ranges[orig_idx].second);

        const bool merge =
            start <= cur_end || (start - cur_end) < config.min_gap_bytes;
        if (merge) {
            cur_end = std::max(cur_end, end);
            plan.range_to_window[orig_idx] = cur_window_idx;
        } else {
            plan.windows.push_back(ValueWindow{cur_begin, cur_end - cur_begin});
            cur_begin = start;
            cur_end = end;
            cur_window_idx = plan.windows.size();
            plan.range_to_window[orig_idx] = cur_window_idx;
        }
    }
    plan.windows.push_back(ValueWindow{cur_begin, cur_end - cur_begin});

    if (plan.windows.size() > max_windows) {
        const uint64_t first_offset = plan.windows.front().offset;
        const uint64_t last_end =
            plan.windows.back().offset + plan.windows.back().length;
        plan.windows.clear();
        plan.windows.push_back(
            ValueWindow{first_offset, last_end - first_offset});
        std::fill(plan.range_to_window.begin(), plan.range_to_window.end(), 0);
    }

    return plan;
}

}  // namespace mooncake
