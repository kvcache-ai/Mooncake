#pragma once

#include <cstddef>

namespace mooncake {

struct HugepageConfig {
    bool enabled = false;
    size_t page_size = 0;

    static bool is_enabled_from_environment();
    static HugepageConfig from_environment();
};

}  // namespace mooncake
