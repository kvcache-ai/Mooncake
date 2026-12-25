#pragma once

#include <cstddef>

namespace mooncake {

inline constexpr size_t DEFAULT_REDIS_OP_LOG_WRITE_BATCH_SIZE = 64;
inline constexpr size_t MAX_REDIS_OP_LOG_WRITE_BATCH_SIZE = 1024;

}  // namespace mooncake
