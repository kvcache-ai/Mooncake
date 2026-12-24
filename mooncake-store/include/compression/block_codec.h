#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <ylt/util/tl/expected.hpp>
#include "types.h"

namespace mooncake::compression {

enum class Backend { Cpu, Qat };

using Result = tl::expected<std::string, ErrorCode>;
Result Encode(std::string_view input, Backend backend);
Result Decode(std::string_view frame, Backend backend, size_t max_output);
tl::expected<size_t, ErrorCode> DecodeInto(std::string_view frame,
                                           Backend backend, void* destination,
                                           size_t capacity);

}  // namespace mooncake::compression
