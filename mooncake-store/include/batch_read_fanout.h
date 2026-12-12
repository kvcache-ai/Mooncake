// Duplicate-key and identical-range handling for batch reads.
//
// The transfer batch structures are keyed by string, so a batch that names
// the same key more than once would collapse every occurrence onto one
// destination. Whole-object reads use these helpers to:
// transfer each unique key exactly once (first occurrence is the primary),
// then fan the verified bytes out to each duplicate's own destination with a
// device-aware copy, and mirror the primary's result (success or error).
//
// Session reads can reuse a transfer only when their source ranges also match.
// CopyMaybeDevice / CopySlicesMaybeDevice move bytes for destinations that may
// live on host or device.

#pragma once

#include <glog/logging.h>
#include <ylt/util/tl/expected.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <numeric>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "device/accelerator_registry.h"
#include "types.h"

namespace mooncake {

// Which ops transfer (unique keys, in first-occurrence order) and which wait
// for a local fan-out copy, as (duplicate op, primary op) pairs.
struct DuplicateKeyPlan {
    std::vector<size_t> primaries;
    std::vector<std::pair<size_t, size_t>> duplicates;
};

// Op must have a `.key` string member.
template <typename Op>
DuplicateKeyPlan PlanDuplicateKeys(const std::vector<Op> &ops) {
    DuplicateKeyPlan plan;
    std::unordered_map<std::string, size_t> first_op_by_key;
    for (size_t i = 0; i < ops.size(); ++i) {
        auto [it, inserted] = first_op_by_key.emplace(ops[i].key, i);
        if (inserted) {
            plan.primaries.push_back(i);
        } else {
            plan.duplicates.emplace_back(i, it->second);
        }
    }
    return plan;
}

namespace detail {

struct RangeReadSource {
    std::string_view key;
    std::span<const size_t> offsets;
    std::span<const size_t> sizes;

    bool operator==(const RangeReadSource &other) const {
        return key == other.key && std::ranges::equal(offsets, other.offsets) &&
               std::ranges::equal(sizes, other.sizes);
    }
};

struct RangeReadSourceHash {
    size_t operator()(const RangeReadSource &source) const {
        size_t hash = std::hash<std::string_view>{}(source.key);
        auto combine = [&hash](size_t value) {
            hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2);
        };
        for (size_t i = 0; i < source.offsets.size(); ++i) {
            combine(source.offsets[i]);
            combine(source.sizes[i]);
        }
        return hash;
    }
};

// A primary destination must still contain the original bytes when fan-out
// starts. Fall back to direct reads if unrelated ranges can overwrite it.
template <typename Op>
bool RangeReadDestinationsConflict(const std::vector<Op> &ops) {
    struct Destination {
        uintptr_t begin;
        uintptr_t end;
        std::string_view key;
        size_t source_offset;
    };
    std::vector<Destination> destinations;
    for (const auto &op : ops) {
        for (size_t i = 0; i < op.range_sizes.size(); ++i) {
            const size_t size = op.range_sizes[i];
            if (size == 0) continue;
            const auto begin =
                reinterpret_cast<uintptr_t>(op.destination_buffers[i]);
            if (size > std::numeric_limits<uintptr_t>::max() - begin)
                return true;
            destinations.push_back(
                {begin, begin + size, op.object_key, op.source_offsets[i]});
        }
    }
    std::ranges::sort(destinations, {}, &Destination::begin);
    for (size_t i = 1; i < destinations.size(); ++i) {
        const auto &previous = destinations[i - 1];
        const auto &current = destinations[i];
        if (current.begin < previous.end &&
            (current.begin != previous.begin || current.end != previous.end ||
             current.key != previous.key ||
             current.source_offset != previous.source_offset)) {
            return true;
        }
    }
    return false;
}

}  // namespace detail

// Session reads share a source only when the key and the ordered (offset,
// size) lists match. Inputs have already been validated against the session.
template <typename Op>
DuplicateKeyPlan PlanDuplicateRangeReads(const std::vector<Op> &ops) {
    DuplicateKeyPlan plan;
    plan.primaries.reserve(ops.size());
    std::unordered_map<detail::RangeReadSource, size_t,
                       detail::RangeReadSourceHash>
        first_op_by_source;
    first_op_by_source.reserve(ops.size());
    for (size_t i = 0; i < ops.size(); ++i) {
        const auto &op = ops[i];
        auto [it, inserted] = first_op_by_source.try_emplace(
            detail::RangeReadSource{op.object_key, op.source_offsets,
                                    op.range_sizes},
            i);
        if (inserted) {
            plan.primaries.push_back(i);
        } else {
            plan.duplicates.emplace_back(i, it->second);
        }
    }
    if (!plan.duplicates.empty() &&
        detail::RangeReadDestinationsConflict(ops)) {
        plan.duplicates.clear();
        plan.primaries.resize(ops.size());
        std::iota(plan.primaries.begin(), plan.primaries.end(), size_t{0});
    }
    return plan;
}

// Contiguous copy between buffers that may each be host or device resident.
inline tl::expected<void, ErrorCode> CopyMaybeDevice(
    void *dst, const void *src, size_t size, const std::string &context) {
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (!runtime_accelerator.CopyAuto(dst, src, size)) {
        LOG(ERROR) << "copy failed: " << context;
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }
    return {};
}

// Copy total_size bytes between two slice lists whose chunking may differ
// (e.g. two callers carved the same object into different per-buffer
// layouts). Single-slice lists are the contiguous case.
inline tl::expected<void, ErrorCode> CopySlicesMaybeDevice(
    const std::vector<Slice> &dst, const std::vector<Slice> &src,
    uint64_t total_size, const std::string &context) {
    size_t src_idx = 0, dst_idx = 0, src_off = 0, dst_off = 0;
    uint64_t remaining = total_size;
    while (remaining > 0) {
        while (src_idx < src.size() && src_off == src[src_idx].size) {
            ++src_idx;
            src_off = 0;
        }
        while (dst_idx < dst.size() && dst_off == dst[dst_idx].size) {
            ++dst_idx;
            dst_off = 0;
        }
        if (src_idx >= src.size() || dst_idx >= dst.size()) {
            LOG(ERROR) << "slice lists underflow at "
                       << (total_size - remaining) << "/" << total_size
                       << " bytes: " << context;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const size_t chunk =
            std::min({src[src_idx].size - src_off, dst[dst_idx].size - dst_off,
                      static_cast<size_t>(remaining)});
        if (auto r = CopyMaybeDevice(
                static_cast<char *>(dst[dst_idx].ptr) + dst_off,
                static_cast<const char *>(src[src_idx].ptr) + src_off, chunk,
                context);
            !r) {
            return r;
        }
        src_off += chunk;
        dst_off += chunk;
        remaining -= chunk;
    }
    return {};
}

// One duplicate fan-out: move the primary's verified bytes into the
// duplicate's destination, then mirror the primary's result slot.
struct DuplicateFanOutJob {
    size_t dup_result_index;
    size_t primary_result_index;
    std::string key;
    uint64_t dup_bytes;
    uint64_t primary_bytes;
    std::function<tl::expected<void, ErrorCode>()> copy;
};

// Zip parallel buffer/size lists into slices.
inline std::vector<Slice> SlicesFromBuffers(const std::vector<void *> &buffers,
                                            const std::vector<size_t> &sizes) {
    std::vector<Slice> slices;
    slices.reserve(buffers.size());
    for (size_t j = 0; j < buffers.size(); ++j) {
        slices.push_back(Slice{buffers[j], sizes[j]});
    }
    return slices;
}

// A duplicate whose primary failed inherits the primary's error rather than
// a pre-set success; a size mismatch between same-key destinations fails the
// duplicate loudly instead of copying.
inline void FanOutDuplicates(
    const std::vector<DuplicateFanOutJob> &jobs,
    std::vector<tl::expected<int64_t, ErrorCode>> &results) {
    for (const auto &job : jobs) {
        const auto &primary_result = results[job.primary_result_index];
        if (!primary_result) {
            LOG(ERROR) << "Read failed for key '" << job.key
                       << "': primary read for the same key failed";
            results[job.dup_result_index] =
                tl::make_unexpected(primary_result.error());
            continue;
        }
        if (job.dup_bytes != job.primary_bytes) {
            LOG(ERROR) << "Size mismatch for duplicate key '" << job.key
                       << "': " << job.dup_bytes << " vs " << job.primary_bytes;
            results[job.dup_result_index] =
                tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            continue;
        }
        if (auto r = job.copy(); !r) {
            results[job.dup_result_index] = tl::make_unexpected(r.error());
            continue;
        }
        results[job.dup_result_index] = *primary_result;
    }
}

}  // namespace mooncake
