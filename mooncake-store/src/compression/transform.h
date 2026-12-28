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

    void Write(std::string_view bytes, std::string* out) const {
        if (out)
            out->append(bytes);
        else
            bytes.copy(destination, capacity);
    }
};
size_t QatDepth();
void QatTransform(std::span<CodecBlock> blocks, bool compress,
                  std::string* out);
}  // namespace mooncake::compression
