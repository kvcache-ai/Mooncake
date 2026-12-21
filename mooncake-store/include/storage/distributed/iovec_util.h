#pragma once

#include <sys/uio.h>

#include <cstddef>
#include <cstring>
#include <limits>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

inline tl::expected<size_t, ErrorCode> GetIovecSize(const iovec* iov,
                                                    int iovcnt) {
    if (iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    size_t total = 0;
    for (int i = 0; i < iovcnt; ++i) {
        if ((iov[i].iov_base == nullptr && iov[i].iov_len > 0) ||
            iov[i].iov_len > std::numeric_limits<size_t>::max() - total) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total += iov[i].iov_len;
    }
    return total;
}

inline bool CopyFromIovec(void* dst, size_t size, const iovec* iov,
                          int iovcnt) {
    const auto bytes = GetIovecSize(iov, iovcnt);
    if (!bytes || *bytes != size || (size != 0 && dst == nullptr)) {
        return false;
    }
    auto* out = static_cast<char*>(dst);
    size_t copied = 0;
    for (int i = 0; i < iovcnt; ++i) {
        if (iov[i].iov_len == 0) continue;
        std::memcpy(out + copied, iov[i].iov_base, iov[i].iov_len);
        copied += iov[i].iov_len;
    }
    return true;
}

inline bool CopyToIovec(const iovec* iov, int iovcnt, const void* src,
                        size_t size) {
    const auto bytes = GetIovecSize(iov, iovcnt);
    if (!bytes || *bytes != size || (size != 0 && src == nullptr)) {
        return false;
    }
    const auto* in = static_cast<const char*>(src);
    size_t copied = 0;
    for (int i = 0; i < iovcnt; ++i) {
        if (iov[i].iov_len == 0) continue;
        std::memcpy(iov[i].iov_base, in + copied, iov[i].iov_len);
        copied += iov[i].iov_len;
    }
    return true;
}

}  // namespace mooncake
