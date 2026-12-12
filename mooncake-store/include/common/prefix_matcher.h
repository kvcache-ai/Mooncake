#pragma once

#include <algorithm>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mooncake {

// A literal prefix union shared by Master deletion and local cache
// invalidation. Sorting and removing covered prefixes makes the predecessor of
// a key the only possible matching prefix. The immutable matcher can be shared
// across scans.
class PrefixMatcher {
   public:
    static constexpr size_t kMaxPrefixes = 4096;
    static constexpr size_t kMaxTotalBytes = 1024 * 1024;

    static bool IsValid(const std::vector<std::string>& prefixes) {
        if (prefixes.size() > kMaxPrefixes) return false;
        size_t remaining = kMaxTotalBytes;
        for (const auto& prefix : prefixes) {
            if (prefix.empty() || prefix.size() > remaining) return false;
            remaining -= prefix.size();
        }
        return true;
    }

    static std::optional<PrefixMatcher> Create(
        const std::vector<std::string>& input) {
        if (!IsValid(input)) return std::nullopt;
        auto prefixes = input;
        std::sort(prefixes.begin(), prefixes.end());
        size_t kept = 0;
        for (size_t i = 0; i < prefixes.size(); ++i) {
            if (kept && prefixes[i].starts_with(prefixes[kept - 1])) {
                continue;
            }
            if (kept != i) {
                prefixes[kept] = std::move(prefixes[i]);
            }
            ++kept;
        }
        prefixes.resize(kept);
        return PrefixMatcher(std::move(prefixes));
    }

    bool Empty() const { return prefixes_.empty(); }

    bool Matches(std::string_view key) const {
        const auto it = std::upper_bound(
            prefixes_.begin(), prefixes_.end(), key,
            [](std::string_view value, const std::string& prefix) {
                return value < prefix;
            });
        return it != prefixes_.begin() && key.starts_with(*std::prev(it));
    }

   private:
    explicit PrefixMatcher(std::vector<std::string> prefixes)
        : prefixes_(std::move(prefixes)) {}

    std::vector<std::string> prefixes_;
};

}  // namespace mooncake
