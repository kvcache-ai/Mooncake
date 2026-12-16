#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace mooncake::compression {

enum class Backend { Cpu, Qat };

std::string Encode(std::string_view input, Backend backend);
std::string Decode(std::string_view frame, Backend backend, size_t max_output);

}  // namespace mooncake::compression
