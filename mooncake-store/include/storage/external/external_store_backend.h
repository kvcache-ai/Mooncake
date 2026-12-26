#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "storage/external/external_store_plugin.h"
#include "types.h"

namespace mooncake {

/**
 * @brief Keyed storage accessed independently of Master replicas.
 *
 * Async submissions return a task handle on acceptance, not completion.
 * Consume each accepted handle once with Wait. Source and target memory must
 * remain valid until Wait returns. Operation outputs are supplied to Wait.
 */
class ExternalStoreBackend final {
   public:
    using TaskHandle = void*;

    struct TaskOutput {
        // Values are in input key order and valid only for successful items.
        std::vector<uint8_t> exists;
        std::vector<size_t> actual_sizes;
        // Query metadata for present keys. Empty or zero means size
        // unavailable.
        std::vector<size_t> object_sizes;
    };

    // Opens one external store plugin and binds it to the specified tenant.
    static tl::expected<std::shared_ptr<ExternalStoreBackend>, ErrorCode> Open(
        const std::string& plugin_path, const std::string& config_path,
        const TenantId& tenant);
    ~ExternalStoreBackend();

    ExternalStoreBackend(const ExternalStoreBackend&) = delete;
    ExternalStoreBackend& operator=(const ExternalStoreBackend&) = delete;

    /**
     * @brief Releases backend resources, including registered memory.
     * Call after client operations stop and all accepted tasks have been
     * consumed. Repeated shutdown is safe.
     * @return Success or a shutdown ErrorCode.
     */
    tl::expected<void, ErrorCode> Shutdown();

    /**
     * @brief Submits complete-object writes in slice order.
     * @param keys Object keys to write.
     * @param sources Source slices per key, in object-byte order.
     * Source memory stays valid and unchanged until Wait returns.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchPutAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& sources);

    /**
     * @brief Submits writes at the specified object-byte offsets.
     * @param keys Object keys to write.
     * @param sources Source slices per key; lifetimes follow BatchPutAsync.
     * @param target_offsets Object-byte offsets per source slice.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchPutRangesAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& sources,
        const std::vector<std::vector<size_t>>& target_offsets);

    /**
     * @brief Submits object deletion independently of native replica leases.
     * @param keys Object keys to remove.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchRemoveAsync(
        const std::vector<ObjectKey>& keys);

    /**
     * @brief Submits object existence queries. Wait reports 0 (missing) or 1
     * (present) per key in exists.
     * @param keys Object keys to query.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchExistsAsync(
        const std::vector<ObjectKey>& keys);

    /**
     * @brief Submits complete-object reads. Wait reports complete object sizes
     * in actual_sizes, in input key order.
     * @param keys Object keys to read.
     * @param targets Destination slices per key, in object-byte order. Sizes
     * are writable capacities.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchGetAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& targets);

    /**
     * @brief Submits exact byte-range reads into the corresponding slices.
     * Wait reports bytes read in actual_sizes, in input key order.
     * @param keys Object keys to read.
     * @param targets Destination slices per key; sizes are exact read lengths.
     * @param source_offsets Object-byte offsets matching each target slice.
     * @return Accepted task handle or a submission ErrorCode.
     */
    tl::expected<TaskHandle, ErrorCode> BatchGetRangesAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& targets,
        const std::vector<std::vector<size_t>>& source_offsets);

    /**
     * @brief Waits for completion and consumes the task handle. All task access
     * to memory and registrations ends before return, including on timeout.
     * @param task Handle consumed on entry, including if Wait throws.
     * @param output Operation results, valid only for successful items. Fields
     * not used by the operation are empty. Must remain valid during this call.
     * @return One completion status per input key, in input order. Operation
     * outputs are valid only for successful items.
     */
    std::vector<tl::expected<void, ErrorCode>> Wait(TaskHandle task,
                                                    TaskOutput& output);

    /**
     * @brief Registers a transfer region. Unsupported memory is skipped.
     * @param addr Region start address.
     * @param length Region length in bytes.
     * @param location Memory location or topology hint.
     * @return Success if registered or skipped, otherwise an ErrorCode.
     */
    tl::expected<void, ErrorCode> RegisterMemory(void* addr, size_t length,
                                                 const std::string& location);

    /**
     * @brief Unregisters a region. Keep it alive until this call succeeds.
     * @param addr Start address supplied to RegisterMemory.
     * @return Success or an unregistration ErrorCode.
     */
    tl::expected<void, ErrorCode> UnregisterMemory(void* addr);

   private:
    ExternalStoreBackend() = default;
    // Table members identify operations even when a plugin shares a callback.
    using SubmitEntry = mc_store_batch_fn mc_store_plugin::*;
    struct Task;
    void* library_ = nullptr;
    const mc_store_plugin* api_ = nullptr;
    void* instance_ = nullptr;
    tl::expected<TaskHandle, ErrorCode> Submit(
        SubmitEntry submit, const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>* slices = nullptr,
        const std::vector<std::vector<size_t>>* offsets = nullptr);
};

/**
 * @brief Owns an accepted backend task and waits on destruction if still
 * pending.
 */
class ExternalStoreTaskGuard {
   public:
    ExternalStoreTaskGuard() = default;

    /**
     * @brief Keeps the backend object alive until the task is consumed.
     * @param backend Backend that accepted the task.
     * @param task Handle consumed by Wait or destruction.
     */
    ExternalStoreTaskGuard(std::shared_ptr<ExternalStoreBackend> backend,
                           ExternalStoreBackend::TaskHandle task);
    ~ExternalStoreTaskGuard();

    ExternalStoreTaskGuard(const ExternalStoreTaskGuard&) = delete;
    ExternalStoreTaskGuard& operator=(const ExternalStoreTaskGuard&) = delete;
    ExternalStoreTaskGuard(ExternalStoreTaskGuard&& other) noexcept;
    ExternalStoreTaskGuard& operator=(ExternalStoreTaskGuard&& other);

    explicit operator bool() const { return task_.has_value(); }

    /**
     * @brief Waits for completion and consumes the task.
     * @param output Operation results supplied to the backend Wait.
     * @return Backend statuses, or empty statuses and output for an empty or
     * moved-from guard. Such guards perform no backend work.
     */
    std::vector<tl::expected<void, ErrorCode>> Wait(
        ExternalStoreBackend::TaskOutput& output);

   private:
    std::shared_ptr<ExternalStoreBackend> backend_;
    std::optional<ExternalStoreBackend::TaskHandle> task_;
};

}  // namespace mooncake
