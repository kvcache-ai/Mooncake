#pragma once

#include <cstdint>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

struct KvcsEfcTarget {
    uint32_t mountpoint_index = 0;
    std::string mountpoint_id;
};

// Resolve one mountpoint for the Low Level driver.
tl::expected<KvcsEfcTarget, ErrorCode> LoadKvcsEfcTarget(
    const std::string& config_path);

}  // namespace mooncake
