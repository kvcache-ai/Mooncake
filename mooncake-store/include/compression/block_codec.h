#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <ylt/util/tl/expected.hpp>
#include "types.h"

namespace mooncake::compression {

enum class Backend { Cpu, Qat };

inline Backend compression_backend(const std::string& name) {
    if (name == "cpu") return Backend::Cpu;
    if (name == "qat") return Backend::Qat;
    throw std::invalid_argument("KV backend must be 'cpu' or 'qat'");
}

inline std::string compressed_storage_key(const std::string& key) {
    if (key.empty()) throw std::invalid_argument("KV key must be nonempty");
    return "__mc_codec__/deflate-raw-v1/" + key;
}

using Result = tl::expected<std::string, ErrorCode>;
Result Encode(std::string_view input, Backend backend);
Result Decode(std::string_view frame, Backend backend, size_t max_output);
tl::expected<size_t, ErrorCode> DecodeInto(std::string_view frame,
                                           Backend backend, void* destination,
                                           size_t capacity);

}  // namespace mooncake::compression
