#pragma once

#include <string_view>

namespace mooncake {

enum class ClientLivenessState {
    ACTIVE,
    SUSPECTED,
    OFFLINE,
};

// Readable spelling for log lines and diagnostics; operator-facing messages
// should not print the numeric enum value.
[[nodiscard]] constexpr std::string_view toString(
    ClientLivenessState state) noexcept {
    switch (state) {
        case ClientLivenessState::ACTIVE:
            return "ACTIVE";
        case ClientLivenessState::SUSPECTED:
            return "SUSPECTED";
        case ClientLivenessState::OFFLINE:
            return "OFFLINE";
    }
    return "UNKNOWN";
}

}  // namespace mooncake
