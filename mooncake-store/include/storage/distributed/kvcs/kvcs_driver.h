#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

inline constexpr uint32_t kKvcsDefaultMaxKeySize = 256;
inline constexpr uint32_t kKvcsMaxKeySize = 1024;

inline bool IsKvcsKeyStringSafe(std::string_view key,
                                size_t max_key_size = kKvcsDefaultMaxKeySize) {
    return !key.empty() && key.size() <= max_key_size &&
           key.find('\0') == std::string_view::npos;
}

// Provider namespaces are configured per SDK driver. Encode the logical key
// into one printable, injective provider key. Hex avoids NUL ambiguity without
// a provider-specific escaping rule.
inline ObjectKey EncodeKvcsKey(std::string_view logical_key) {
    std::string encoded = "mc1:";
    encoded.reserve(encoded.size() + logical_key.size() * 2);
    auto append_hex = [&encoded](std::string_view value) {
        constexpr char kHexDigits[] = "0123456789abcdef";
        for (unsigned char byte : value) {
            encoded.push_back(kHexDigits[byte >> 4]);
            encoded.push_back(kHexDigits[byte & 0x0f]);
        }
    };
    append_hex(logical_key);
    return encoded;
}

struct KvcsIoRequest {
    ObjectKey logical_key;
    std::vector<Slice> slices;
    uint64_t size = 0;
};

using KvcsIoResults = std::vector<tl::expected<void, ErrorCode>>;

struct KvcsMountpointStat {
    uint32_t index = 0;
    std::string id;
    uint64_t total_bytes = 0;
    uint64_t used_bytes = 0;
};
// Standard mode has no mountpoint to describe: the provider control plane
// accounts a namespace (logical bytes) or, for a namespace without a space
// limit, the disk pool it spans (physical bytes). Both fields come from the
// same source so they stay comparable.
struct KvcsNamespaceUsage {
    uint64_t capacity_bytes = 0;
    uint64_t used_bytes = 0;
};

/**
 * The SDK-facing boundary used by the KVCS backend.
 * Implementations use the public SDK C API; Mooncake does not access EFC
 * internals.
 */
class KvcsDriver {
   public:
    virtual ~KvcsDriver() = default;

    virtual tl::expected<void, ErrorCode> Init() = 0;
    virtual uint64_t MaxValueSize() const = 0;
    virtual uint32_t MaxKeySize() const { return kKvcsDefaultMaxKeySize; }
    // Zero retains native batching. Read concurrency is the number of GET
    // workers in the driver's client; zero retains disabled SDK reads.
    virtual size_t MaxBatchKeys() const { return 0; }
    virtual size_t ReadConcurrency() const { return 1; }
    // Sub-batches the adapter may keep in flight. Kept apart from the client's
    // ring workers so the window can overlap calls without resizing pools.
    virtual size_t ReadWindow() const { return ReadConcurrency(); }
    // Absolute steady-clock nanoseconds, captured before adapter queueing.
    // Drivers without a read timeout retain the existing BatchGet contract.
    virtual int64_t ReadDeadlineNs() const { return INT64_MAX; }

    virtual tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    virtual tl::expected<KvcsNamespaceUsage, ErrorCode> GetNamespaceUsage() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) = 0;
    virtual KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) = 0;
    virtual KvcsIoResults BatchGetUntil(std::span<const KvcsIoRequest> requests,
                                        int64_t deadline_ns) {
        return BatchGet(requests);
    }
    virtual KvcsIoResults BatchDelete(
        std::span<const ObjectKey> logical_keys) = 0;
    // Existence probe: success means the provider reports the key as
    // stored; any error means absent or unknown, and callers fall back to
    // the write path.
    virtual KvcsIoResults BatchQuery(std::span<const ObjectKey> keys) {
        return KvcsIoResults(keys.size(),
                             tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }
};

}  // namespace mooncake
