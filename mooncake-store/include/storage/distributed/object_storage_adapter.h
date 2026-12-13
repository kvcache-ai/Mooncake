#pragma once

#include <sys/types.h>
#include <sys/uio.h>

#include <functional>
#include <span>
#include <string>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "rpc_types.h"
#include "types.h"

namespace mooncake {

struct KeyInfo {
    // Decoded Mooncake logical key, not a provider-specific physical key.
    std::string logical_key;
    size_t size = 0;
};

struct ObjectPutRequest {
    std::string logical_key;
    const iovec* iov = nullptr;
    int iovcnt = 0;
};

struct ObjectGetRequest {
    std::string logical_key;
    void* buffer = nullptr;
    size_t size = 0;
};

struct ObjectStoragePutLayout {
    uint64_t object_size = 0;
    uint64_t chunk_size = 0;
};

struct ObjectStoragePutRequest {
    std::string logical_key;
    std::vector<Slice> slices;
    bool replace_existing = false;
    ObjectStoragePutLayout* written_layout = nullptr;
};

enum class ObjectStorageQueryMode { kMetadata, kExists, kRead };

// Invoked synchronously once the provider knows the value length. Returned
// destinations and actual_size must remain valid until the read returns.
using ObjectStorageBufferFactory =
    std::function<tl::expected<std::vector<Slice>, ErrorCode>(size_t)>;

struct ObjectStorageGetRequest {
    std::string logical_key;
    std::vector<Slice> slices;
    size_t expected_size = 0;
    ObjectStorageBufferFactory prepare;
    size_t* actual_size = nullptr;
};

struct ObjectStorageShardContext {
    uint32_t shard_id = 0;
    uint64_t size = 0;
};

struct ObjectStorageQueryContext {
    std::string logical_key;
    uint32_t total_shard = 1;
    uint64_t total_size = 0;
    std::vector<ObjectStorageShardContext> shards;
    bool layout_known = true;
    // SDK-local evidence, not inferred from a manifest existence hit.
    bool single_part_known = false;
    bool from_kvcs_index = false;
    UUID write_generation{};
};

using ObjectStorageIoResults = std::vector<tl::expected<void, ErrorCode>>;
using ObjectStorageQueryResults =
    std::vector<tl::expected<ObjectStorageQueryContext, ErrorCode>>;

/**
 * @brief Adapts object storage services to the distributed backend's
 * key-value I/O contract.
 *
 * All key parameters are opaque Mooncake logical keys and may contain
 * arbitrary bytes. Implementations own the reversible mapping between logical
 * keys and their configured physical object namespace, including prefixing,
 * encoding, and provider-specific validation.
 */
class ObjectStorageAdapter {
   public:
    virtual ~ObjectStorageAdapter() = default;

    virtual tl::expected<void, ErrorCode> Put(const std::string& logical_key,
                                              std::span<const char> data) = 0;

    // Atomic, synchronous multi-region write: one commit and one result.
    // Iovecs and payloads must remain valid and unchanged until return.
    virtual tl::expected<void, ErrorCode> PutV(const std::string& logical_key,
                                               const iovec* iov,
                                               int iovcnt) = 0;

    virtual tl::expected<size_t, ErrorCode> Get(const std::string& logical_key,
                                                void* buf, size_t len) = 0;

    // Read exactly len bytes starting at offset. Implementations must reject
    // short or mismatched ranges. An error may leave buf partially written.
    // Optional so existing whole-object adapters remain source compatible.
    virtual tl::expected<size_t, ErrorCode> GetRange(
        const std::string& logical_key, void* buf, size_t len, off_t offset) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    // Batch methods may be overridden by concurrent adapters. The default
    // implementation preserves compatibility by executing requests serially.
    // Return exactly one result per request, in the same order. Referenced
    // buffers and iovec arrays must remain valid until the synchronous batch
    // call returns. Upload descriptors and payloads must remain unchanged.
    virtual std::vector<tl::expected<void, ErrorCode>> PutBatch(
        const std::vector<ObjectPutRequest>& requests) {
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            results.emplace_back(
                PutV(request.logical_key, request.iov, request.iovcnt));
        }
        return results;
    }

    virtual std::vector<tl::expected<size_t, ErrorCode>> GetBatch(
        const std::vector<ObjectGetRequest>& requests) {
        std::vector<tl::expected<size_t, ErrorCode>> results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            results.emplace_back(
                Get(request.logical_key, request.buffer, request.size));
        }
        return results;
    }

    using ReadCompletion =
        std::function<void(size_t, const tl::expected<size_t, ErrorCode>&)>;
    // Synchronous batch with optional early completion, once per index on
    // normal return, on the calling thread after its destination is written.
    // A callback exception stops notifications, drains submitted I/O and is
    // propagated. Borrowed buffers remain live until return or exception.
    // Existing adapters keep their native batching and complete after GetBatch.
    virtual std::vector<tl::expected<size_t, ErrorCode>> GetBatchWithCompletion(
        const std::vector<ObjectGetRequest>& requests,
        const ReadCompletion& completed) {
        auto results = GetBatch(requests);
        if (results.size() != requests.size())
            results.assign(requests.size(),
                           tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        if (completed)
            for (size_t i = 0; i < results.size(); ++i)
                completed(i, results[i]);
        return results;
    }

    virtual tl::expected<bool, ErrorCode> Exists(
        const std::string& logical_key) = 0;

    virtual tl::expected<void, ErrorCode> Delete(
        const std::string& logical_key) = 0;

    virtual ObjectStorageIoResults DeleteBatch(
        std::span<const std::string> logical_keys) {
        ObjectStorageIoResults results;
        results.reserve(logical_keys.size());
        for (const auto& key : logical_keys) results.emplace_back(Delete(key));
        return results;
    }
    virtual ObjectStorageIoResults BatchPutV(
        std::span<const ObjectStoragePutRequest> requests);
    virtual ObjectStorageIoResults BatchGetInto(
        std::span<const ObjectStorageGetRequest> requests);
    virtual ObjectStorageIoResults BatchDelete(
        std::span<const std::string> logical_keys);
    virtual bool SupportsProviderQuery() const { return false; }
    virtual bool SupportsProviderQueryInParallel() const { return false; }
    virtual ObjectStorageQueryResults BatchQueryProvider(
        std::span<const std::string> logical_keys,
        ObjectStorageQueryMode mode = ObjectStorageQueryMode::kMetadata);
    virtual ObjectStorageQueryResults BatchQueryProviderUntil(
        std::span<const std::string> logical_keys,
        std::chrono::steady_clock::time_point deadline,
        ObjectStorageQueryMode mode = ObjectStorageQueryMode::kMetadata) {
        return BatchQueryProvider(logical_keys, mode);
    }
    virtual ObjectStorageIoResults BatchGetIntoWithQueryContexts(
        std::span<const ObjectStorageGetRequest> requests,
        std::span<const tl::expected<ObjectStorageQueryContext, ErrorCode>>
            contexts);

    // Empty means physical verification is unsupported or the data source
    // cannot be identified safely. Probes bypass all local query/value caches;
    // only a definite physical miss may return false. Errors must not trigger
    // metadata deletion. The deadline covers every stage of the batch.
    virtual std::string PhysicalProbeBackendId() const { return {}; }
    virtual std::vector<tl::expected<bool, ErrorCode>> BatchProbePhysical(
        std::span<const KvcsProbeObject> logical_keys,
        std::chrono::steady_clock::time_point deadline) {
        return std::vector<tl::expected<bool, ErrorCode>>(
            logical_keys.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    }

    virtual void SerializeMetrics(std::string& output) const {}

    // Pagination is an implementation detail. Returns decoded logical keys
    // from the adapter's configured physical namespace.
    virtual tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() = 0;

    virtual tl::expected<void, ErrorCode> Init() = 0;

    // Performs an end-to-end service check after Init(). Implementations may
    // create a temporary object but must make a best effort to clean it up.
    // Optional for source compatibility. Enabling health checks on an adapter
    // without an override fails explicitly instead of reporting a false
    // success.
    virtual tl::expected<void, ErrorCode> CheckHealth() {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    virtual const char* GetName() const = 0;

    // Single-attempt entry points for the immutable-object backend. Support
    // must be advertised separately for each path. Never resend an ambiguous
    // upload: a delayed retry could materialize after object deletion.
    // Legacy adapters can reuse
    // Put/PutV only when those operations already avoid retries.
    virtual bool SupportsSinglePutAttempt() const { return false; }
    virtual bool SupportsSinglePutVAttempt() const { return false; }

    virtual tl::expected<void, ErrorCode> PutOnce(
        const std::string& logical_key, std::span<const char> data) {
        if (!SupportsSinglePutAttempt()) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return Put(logical_key, data);
    }

    // Same synchronous buffer lifetime contract as PutV, including empty data.
    virtual tl::expected<void, ErrorCode> PutVOnce(
        const std::string& logical_key, const iovec* iov, int iovcnt) {
        if (!SupportsSinglePutVAttempt()) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return PutV(logical_key, iov, iovcnt);
    }
};

}  // namespace mooncake
