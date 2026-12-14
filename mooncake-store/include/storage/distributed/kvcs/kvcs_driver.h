#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "storage/distributed/object_storage_adapter.h"
#include "storage/object_layout.h"
#include "types.h"

namespace mooncake {

inline constexpr uint32_t kKvcsDefaultMaxKeySize = 256;
inline constexpr uint32_t kKvcsMaxKeySize = 1024;
inline constexpr uint32_t kKvcsMaxMaterializedShards = 1U << 20;

inline bool IsKvcsTransientError(ErrorCode error) {
    return error == ErrorCode::KVCS_UNAVAILABLE ||
           error == ErrorCode::RPC_FAIL || error == ErrorCode::RPC_TIMEOUT ||
           error == ErrorCode::INTERNAL_ERROR;
}

inline bool IsKvcsKeyStringSafe(std::string_view key,
                                size_t max_key_size = kKvcsDefaultMaxKeySize) {
    return !key.empty() && key.size() <= max_key_size &&
           key.find('\0') == std::string_view::npos;
}

// Provider namespaces are configured per SDK driver, while Mooncake can
// multiplex several tenants through one driver.  Encode both components into
// a printable, injective key before crossing the provider boundary.  Hex
// avoids delimiter and NUL ambiguity without imposing a provider-specific
// escaping rule on logical keys.
inline ObjectKey EncodeKvcsKey(std::string_view tenant_id,
                               std::string_view logical_key) {
    std::string encoded = "mc1:";
    encoded.reserve(encoded.size() +
                    (tenant_id.size() + logical_key.size()) * 2 + 1);
    auto append_hex = [&encoded](std::string_view value) {
        constexpr char kHexDigits[] = "0123456789abcdef";
        for (unsigned char byte : value) {
            encoded.push_back(kHexDigits[byte >> 4]);
            encoded.push_back(kHexDigits[byte & 0x0f]);
        }
    };
    append_hex(tenant_id);
    encoded.push_back('.');
    append_hex(logical_key);
    return encoded;
}

inline ObjectKey EncodeKvcsKey(std::string_view logical_key) {
    return EncodeKvcsKey("default", logical_key);
}

using KvcsShardLocation = ObjectStorageShardContext;
using KvcsManifest = ObjectStorageQueryContext;

struct KvcsPutRequest {
    ObjectKey logical_key;
    std::vector<Slice> slices;
};

// Batch requests may run concurrently. Destinations must not overlap across
// independent keys; prepare factories must support independent concurrent
// calls.
struct KvcsGetRequest {
    ObjectKey logical_key;
    std::vector<Slice> destination_slices;
    ObjectStorageBufferFactory prepare;
    size_t* actual_size = nullptr;
};

struct KvcsIoRequest {
    ObjectKey logical_key;
    uint32_t total_shard = 1;
    uint32_t shard_id = 0;
    std::vector<Slice> slices;
    uint64_t size = 0;
    ObjectStorageBufferFactory prepare;
    size_t* actual_size = nullptr;
    UUID write_generation{};
};

using KvcsShardPutRequest = KvcsIoRequest;
using KvcsShardGetRequest = KvcsIoRequest;
using KvcsIoResults = std::vector<tl::expected<void, ErrorCode>>;

struct KvcsMountpointStat {
    uint32_t index = 0;
    std::string id;
    uint64_t total_bytes = 0;
    uint64_t used_bytes = 0;
};

using KvcsPutShardResults = std::vector<tl::expected<void, ErrorCode>>;
using KvcsGetShardResults = std::vector<tl::expected<void, ErrorCode>>;
using KvcsDeleteResults = std::vector<tl::expected<void, ErrorCode>>;
using KvcsDriverQueryResults =
    std::vector<tl::expected<KvcsManifest, ErrorCode>>;
using KvcsManifestResults = KvcsDriverQueryResults;
using KvcsPutResults = std::vector<tl::expected<void, ErrorCode>>;
using KvcsGetResults = std::vector<tl::expected<void, ErrorCode>>;

/**
 * The SDK-facing boundary used by the KVCS backend.
 * Implementations adapt these methods to the SDK's Go/Rust/Python binding or
 * its native C++ bridge; Mooncake does not access Redis or EFC internals.
 */
class KvcsDriver {
   public:
    using QueryCallback = std::function<void(KvcsDriverQueryResults)>;

    virtual ~KvcsDriver() = default;

    // Owns the keys until completion. Completes exactly once, possibly inline
    // for synchronous drivers. Callbacks must not block waiting on this
    // driver's query pool; they may submit asynchronous continuations instead.
    virtual void BatchQueryAsync(
        std::vector<ObjectKey> logical_keys,
        std::optional<std::chrono::steady_clock::time_point> deadline,
        ObjectStorageQueryMode mode, QueryCallback completed);

    virtual tl::expected<void, ErrorCode> Init() = 0;
    virtual uint64_t MaxValueSize() const = 0;
    virtual bool SinglePartOnly() const { return false; }
    virtual uint32_t MaxKeySize() const { return kKvcsDefaultMaxKeySize; }
    virtual uint32_t MaxKeySizeForShards(uint32_t) const {
        return MaxKeySize();
    }
    // Zero preserves the provider's native batch. Low Level exposes its ring
    // cap.
    virtual size_t MaxBatchKeys() const { return 0; }
    virtual size_t MaxReadBatchKeys() const { return MaxBatchKeys(); }
    virtual size_t ReadConcurrency() const { return 1; }
    virtual size_t ReadWindow() const { return ReadConcurrency(); }
    virtual int64_t ReadDeadlineNs() const {
        const auto timeout = GetTimeout();
        if (timeout == std::chrono::milliseconds::max()) return INT64_MAX;
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch() +
                   timeout)
            .count();
    }
    virtual tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    virtual size_t MaxWriteBatchKeys() const { return MaxBatchKeys(); }
    virtual std::chrono::milliseconds GetTimeout() const {
        return std::chrono::milliseconds::max();
    }
    virtual void SerializeMetrics(std::string&) const {}

    // The adapter combines this capability/route identity with the actual EFC
    // mount identity. Never substitute metadata queries for physical probes.
    virtual std::string PhysicalProbeBackendId() const { return {}; }
    virtual std::vector<tl::expected<bool, ErrorCode>> BatchProbePhysical(
        std::span<const KvcsProbeObject> logical_keys,
        std::chrono::steady_clock::time_point deadline) {
        return std::vector<tl::expected<bool, ErrorCode>>(
            logical_keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    }

    virtual KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) = 0;
    virtual KvcsPutShardResults BatchPutUntil(
        std::span<const KvcsShardPutRequest> requests,
        std::chrono::steady_clock::time_point deadline) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return KvcsPutShardResults(
                requests.size(), tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
        }
        return BatchPut(requests);
    }
    virtual KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> logical_keys) = 0;
    virtual KvcsDriverQueryResults BatchQueryUntil(
        std::span<const ObjectKey> logical_keys,
        std::chrono::steady_clock::time_point deadline) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return KvcsDriverQueryResults(
                logical_keys.size(),
                tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
        }
        return BatchQuery(logical_keys);
    }
    virtual KvcsDriverQueryResults BatchQueryForRead(
        std::span<const ObjectKey> logical_keys,
        std::optional<std::chrono::steady_clock::time_point> deadline =
            std::nullopt) {
        return deadline ? BatchQueryUntil(logical_keys, *deadline)
                        : BatchQuery(logical_keys);
    }
    virtual KvcsDriverQueryResults BatchQueryForExistence(
        std::span<const ObjectKey> logical_keys,
        std::optional<std::chrono::steady_clock::time_point> deadline =
            std::nullopt) {
        return deadline ? BatchQueryUntil(logical_keys, *deadline)
                        : BatchQuery(logical_keys);
    }
    virtual KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) = 0;
    virtual KvcsIoResults BatchGetUntil(std::span<const KvcsIoRequest> requests,
                                        int64_t deadline_ns) {
        return BatchGetUntil(requests,
                             std::chrono::steady_clock::time_point(
                                 std::chrono::nanoseconds(deadline_ns)));
    }
    virtual KvcsGetShardResults BatchGetUntil(
        std::span<const KvcsShardGetRequest> requests,
        std::chrono::steady_clock::time_point deadline) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return KvcsGetShardResults(
                requests.size(), tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
        }
        return BatchGet(requests);
    }
    virtual KvcsDeleteResults BatchDelete(
        std::span<const ObjectKey> logical_keys) = 0;
};

KvcsManifestResults BatchQueryKvcsObjects(
    KvcsDriver& driver, std::span<const ObjectKey> logical_keys,
    std::optional<std::chrono::steady_clock::time_point> deadline =
        std::nullopt,
    ObjectStorageQueryMode mode = ObjectStorageQueryMode::kMetadata);

void BatchQueryKvcsObjectsAsync(
    KvcsDriver& driver, std::vector<ObjectKey> logical_keys,
    std::optional<std::chrono::steady_clock::time_point> deadline,
    ObjectStorageQueryMode mode, KvcsDriver::QueryCallback completed);

KvcsPutResults BatchPutKvcsObjects(
    KvcsDriver& driver, std::span<const KvcsPutRequest> requests,
    std::optional<std::chrono::steady_clock::time_point> deadline =
        std::nullopt);

KvcsGetResults BatchGetKvcsObjects(
    KvcsDriver& driver, std::span<const KvcsGetRequest> requests,
    std::span<const tl::expected<KvcsManifest, ErrorCode>> manifests,
    std::chrono::steady_clock::time_point deadline =
        std::chrono::steady_clock::time_point::max());

tl::expected<void, ErrorCode> ValidateKvcsManifest(
    const KvcsManifest& manifest);

tl::expected<KvcsManifest, ErrorCode> BuildKvcsManifest(
    ObjectKey logical_key, uint64_t total_size, uint64_t max_value_size);

tl::expected<std::vector<KvcsShardPutRequest>, ErrorCode>
BuildKvcsShardPutRequests(ObjectKey logical_key, std::span<const Slice> slices,
                          uint64_t max_value_size);

tl::expected<std::vector<KvcsShardGetRequest>, ErrorCode>
BuildKvcsShardGetRequests(const KvcsManifest& manifest,
                          std::span<const Slice> destination_slices);

}  // namespace mooncake
