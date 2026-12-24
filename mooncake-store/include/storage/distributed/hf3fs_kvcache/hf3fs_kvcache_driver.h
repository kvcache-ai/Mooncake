#pragma once

#include <sys/uio.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

inline bool IsValidHf3fsKvCacheTable(std::string_view table) {
    return !table.empty() && table.size() <= 16 &&
           table.find(':') == std::string_view::npos;
}

struct Hf3fsKvCacheOptions {
    std::string launcher_path;
    std::string table;
    uint64_t timeout_us = 30000000;
    uint64_t buffer_bytes = 64ULL << 20;
    int buffers = 4;
    uint32_t ec_data = 2;
    uint32_t ec_parity = 1;
};

struct Hf3fsKvCachePut {
    std::string_view key;
    const iovec* iov = nullptr;
    int iovcnt = 0;
    size_t size = 0;
};

struct Hf3fsKvCacheGet {
    std::string_view key;
    void* buffer = nullptr;
    size_t size = 0;
};

// SDK boundary for the 3FS vnext KVCache client. Tests supply a fake. The
// production driver is created by CreateHf3fsKvCacheDriver().
class Hf3fsKvCacheDriver {
   public:
    virtual ~Hf3fsKvCacheDriver() = default;

    virtual tl::expected<void, ErrorCode> Init(
        const Hf3fsKvCacheOptions& options) = 0;

    virtual std::vector<tl::expected<void, ErrorCode>> Put(
        std::span<const Hf3fsKvCachePut> requests) = 0;

    virtual std::vector<tl::expected<size_t, ErrorCode>> Get(
        std::span<const Hf3fsKvCacheGet> requests) = 0;

    virtual std::vector<tl::expected<bool, ErrorCode>> Exists(
        std::span<const std::string_view> keys) = 0;

    virtual std::vector<tl::expected<void, ErrorCode>> Delete(
        std::span<const std::string_view> keys) = 0;
};

std::unique_ptr<Hf3fsKvCacheDriver> CreateHf3fsKvCacheDriver();

}  // namespace mooncake
