#pragma once

#include <algorithm>
#include <cstddef>
#include <string_view>
#include <vector>

#include "integer_parser.h"

namespace mooncake::ascend_stripe {

struct Stripe {
    int node;
    size_t bytes;
};

// An empty plan leaves the native single-segment path in charge of rounding,
// backend selection and allocation. One stripe must fit at least one page.
inline std::vector<Stripe> Plan(size_t bytes, std::string_view requested,
                                const std::vector<int>& allowed) {
    constexpr size_t page = size_t{1} << 30;
    if (bytes % page || bytes / page < 2 || allowed.size() < 2) return {};

    std::vector<int> nodes;
    requested = TrimAsciiWhitespace(requested);
    if (requested == "auto") {
        nodes = allowed;
    } else {
        for (;;) {
            auto end = requested.find(',');
            auto node = TryParseInteger<int>(
                TrimAsciiWhitespace(requested.substr(0, end)));
            if (!node || *node < 0) return {};
            if (std::find(allowed.begin(), allowed.end(), *node) !=
                    allowed.end() &&
                std::find(nodes.begin(), nodes.end(), *node) == nodes.end()) {
                nodes.push_back(*node);
            }
            if (end == std::string_view::npos) break;
            requested.remove_prefix(end + 1);
        }
    }
    if (nodes.size() < 2) return {};
    const size_t pages = bytes / page;
    const size_t count = std::min(pages, nodes.size());
    std::vector<Stripe> plan;
    for (size_t i = 0; i < count; ++i) {
        const size_t units = pages / count + (i < pages % count);
        plan.push_back({nodes[i * nodes.size() / count], units * page});
    }
    return plan;
}

}  // namespace mooncake::ascend_stripe
