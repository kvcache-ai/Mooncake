#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace mooncake::compression {
inline constexpr size_t kMaxQatDepth = 16;
struct CodecBlock {
    std::string_view input;
    char* destination{};
    size_t capacity{};
    bool raw{};
    uint32_t checksum{};
    size_t produced{};
};
size_t QatDepth();
void QatTransform(std::span<CodecBlock> blocks, std::string* encoded);
}  // namespace mooncake::compression
