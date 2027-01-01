#pragma once

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mooncake {
inline std::optional<size_t> ParseSsdPrefetchWorkerCount(
    std::string_view value) {
    if (value.empty()) return std::nullopt;
    size_t count = 0;
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), count);
    if (error != std::errc{} || end != value.data() + value.size() ||
        count == 0 || count > 32) {
        return std::nullopt;
    }
    return count;
}

// The holder receives one RPC per endpoint. Give workers independent ownership
// of bounded batches so that a single large RPC can use the pool.
template <typename Submit>
void SubmitSsdPrefetchBatches(std::vector<std::string> keys, Submit submit) {
    constexpr size_t kKeysPerJob = 128;
    if (keys.empty()) return;
    if (keys.size() <= kKeysPerJob) {
        submit(std::move(keys));
        return;
    }
    for (size_t first = 0; first < keys.size();) {
        const auto last = first + std::min(kKeysPerJob, keys.size() - first);
        submit(std::vector<std::string>(
            std::make_move_iterator(keys.begin() + first),
            std::make_move_iterator(keys.begin() + last)));
        first = last;
    }
}
}  // namespace mooncake
