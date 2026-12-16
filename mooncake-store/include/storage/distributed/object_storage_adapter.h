#pragma once

#include <sys/types.h>
#include <sys/uio.h>

#include <functional>
#include <span>
#include <string>
#include <vector>
#include <ylt/util/tl/expected.hpp>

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

using ObjectStorageIoResults = std::vector<tl::expected<void, ErrorCode>>;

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
    // The Transfer Engine segment that this process's buffers are registered
    // under, for adapters that let the storage service move data with RDMA.
    // Called before Init(). Optional; the default ignores it.
    virtual void BindTransferEndpoint(const std::string& /*segment_name*/) {}
    // Host memory that offload sources or load buffers live in, for adapters
    // whose storage service reads and writes it directly (e.g. efa-direct
    // RDMA). RegisterBuffer is called before the memory is used and may come
    // before Init(); UnregisterBuffer is called before the memory is freed.
    // Optional; the default ignores both.
    virtual void RegisterBuffer(void* /*base*/, size_t /*size*/) {}
    virtual void UnregisterBuffer(void* /*base*/) {}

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
