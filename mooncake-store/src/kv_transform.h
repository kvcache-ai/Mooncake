#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace mooncake::kv {
inline constexpr size_t kMaxQatDepth = 16;
struct CodecBlock {
    std::string_view input;
    size_t capacity{};
    bool raw{};
    uint32_t checksum{};
    std::string output;
};
size_t QatDepth();
bool TestChecksumEnabled();
void QatTransform(std::span<CodecBlock> blocks, bool compress);
}  // namespace mooncake::kv
