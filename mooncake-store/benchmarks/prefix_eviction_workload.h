#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace mooncake::benchmarks::prefix {

constexpr size_t kPageTokens = 256;

// Paths share object IDs on their common prefix. The first range holds
// per-page objects, the optional second range a complete endpoint state.
struct Page {
    size_t begin;
    size_t dense_end;
    size_t end;
};

using Path = std::vector<Page>;

struct Score {
    size_t requests = 0;
    size_t dense_complete = 0;
    size_t full = 0;
    uint64_t requested_tokens = 0;
    uint64_t recoverable_tokens = 0;
    uint64_t objects = 0;
    uint64_t live_objects = 0;
    uint64_t bytes = 0;
    uint64_t live_bytes = 0;
    uint64_t stranded_bytes = 0;
};

// Weigh requests by tokens, but charge an object shared by several branches
// only once. A surviving earlier checkpoint remains useful even when a later
// one is also reachable.
inline Score Evaluate(std::span<const Path> requests, size_t pages,
                      bool checkpointed, std::span<const uint64_t> sizes,
                      std::span<const uint8_t> live) {
    std::vector<uint8_t> wanted(sizes.size()), useful(sizes.size());
    auto complete = [&](size_t first, size_t last) {
        return std::all_of(live.begin() + first, live.begin() + last,
                           [](uint8_t present) { return present != 0; });
    };
    Score result;
    result.requests = requests.size();
    result.requested_tokens = requests.size() * pages * kPageTokens;
    for (const auto& path : requests) {
        bool contiguous = true;
        size_t best = 0;
        for (size_t i = 0; i < pages; ++i) {
            const auto& page = path[i];
            std::fill(wanted.begin() + page.begin, wanted.begin() + page.end,
                      1);
            contiguous = contiguous && complete(page.begin, page.dense_end);
            if (!contiguous) continue;
            if (checkpointed && (page.dense_end == page.end ||
                                 !complete(page.dense_end, page.end))) {
                continue;
            }
            best = i + 1;
            std::fill(useful.begin() + page.dense_end,
                      useful.begin() + page.end, 1);
        }
        result.dense_complete += contiguous;
        result.full += best == pages;
        result.recoverable_tokens += best * kPageTokens;
        for (size_t i = 0; i < best; ++i) {
            const auto& page = path[i];
            std::fill(useful.begin() + page.begin,
                      useful.begin() + page.dense_end, 1);
        }
    }
    for (size_t i = 0; i < sizes.size(); ++i) {
        if (!wanted[i]) continue;
        ++result.objects;
        result.bytes += sizes[i];
        if (!live[i]) continue;
        ++result.live_objects;
        result.live_bytes += sizes[i];
        if (!useful[i]) result.stranded_bytes += sizes[i];
    }
    return result;
}

}  // namespace mooncake::benchmarks::prefix
