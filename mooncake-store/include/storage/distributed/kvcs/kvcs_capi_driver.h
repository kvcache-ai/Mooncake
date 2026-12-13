#pragma once

#include <cstdint>
#include <memory>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

class KvcsDriver;

// PR1 binds one Low-Level client to one validated EFC mountpoint.
tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsLowLevelDriver(
    uint32_t mountpoint_index);

// Standard mode owns a control-plane client: it resolves replicas through the
// provider so it can read disk pools that are not mounted on this node.
tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsStandardDriver();

}  // namespace mooncake
