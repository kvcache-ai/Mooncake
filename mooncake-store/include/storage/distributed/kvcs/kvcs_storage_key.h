#pragma once

#include <charconv>
#include <string>
#include <string_view>

#include "types.h"

namespace mooncake {

// Tenant IDs cannot start with '_', so versioned keys never alias a legacy
// tenant-scoped key. The provider adapter encodes both with the existing codec.
inline constexpr std::string_view kKvcsVersionedKeyPrefix = "_kvcs/";

inline std::string NewKvcsStorageKey() {
    return std::string(kKvcsVersionedKeyPrefix) + UuidToString(generate_uuid());
}

inline bool IsVersionedKvcsStorageKey(std::string_view key) {
    if (!key.starts_with(kKvcsVersionedKeyPrefix)) return false;
    key.remove_prefix(kKvcsVersionedKeyPrefix.size());
    uint64_t half;
    const auto [dash, first_error] =
        std::from_chars(key.data(), key.data() + key.size(), half);
    if (first_error != std::errc{} || dash == key.data() + key.size() ||
        *dash != '-') {
        return false;
    }
    const auto [end, second_error] =
        std::from_chars(dash + 1, key.data() + key.size(), half);
    return second_error == std::errc{} && end == key.data() + key.size();
}

}  // namespace mooncake
