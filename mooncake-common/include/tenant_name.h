#pragma once

#include <string_view>

namespace mooncake {

// Callers normalize an omitted tenant to their default before validation.
constexpr bool IsValidTenantName(std::string_view name) noexcept {
    if (name.empty() || name.front() == '_') return false;
    for (unsigned char c : name) {
        if (c < 0x20 || c == 0x7f) return false;
    }
    return true;
}

}  // namespace mooncake
