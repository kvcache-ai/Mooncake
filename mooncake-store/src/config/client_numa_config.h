#pragma once

#include <optional>

namespace mooncake {

struct ClientNumaConfig {
    std::optional<int> socket_id;
    bool allow_fallback = false;

    static ClientNumaConfig FromEnvironment();
};

}  // namespace mooncake
