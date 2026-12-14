#pragma once

#ifdef STORE_USE_GDS

#include <cufile.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "types.h"

namespace mooncake {

/**
 * @class GdsFile
 * @brief RAII wrapper for NVIDIA cuFile GPUDirect Storage on a local file.
 *
 * Manages a registered CUfileHandle_t over an O_DIRECT file descriptor,
 * per-device pooled CUfileBatchHandle_t instances, and batched direct GPU HBM
 * <-> NVMe read/write operations. GPU buffer registrations are tracked in a
 * process-wide reference-counted registry.
 */
class GdsFile {
   public:
    static constexpr size_t kAlignment = 4096;
    // Cap cuFile regions and I/O chunks at 16 MiB for driver DMA/BAR1 limits.
    static constexpr size_t kMaxRegionBytes = 16ULL * 1024 * 1024;
    static constexpr unsigned kMaxBatchSize = 64;

    enum class PointerKind {
        kHost,
        kDevice,
        kError,
    };

    struct IoDesc {
        void* dev_ptr = nullptr;
        size_t len = 0;
        off_t file_offset = 0;
        size_t bytes_done = 0;
        ErrorCode error = ErrorCode::OK;
    };

    struct RegisteredRegion {
        void* base_ptr = nullptr;
        size_t size = 0;
    };

    /**
     * @brief Opens a GdsFile taking ownership of an O_DIRECT file descriptor.
     *
     * On failure, closes @p fd before returning an ErrorCode.
     */
    static tl::expected<std::shared_ptr<GdsFile>, ErrorCode> Open(
        const std::string& filename, int fd);

    ~GdsFile();

    GdsFile(const GdsFile&) = delete;
    GdsFile& operator=(const GdsFile&) = delete;

    /**
     * @brief Classifies @p ptr as host memory, CUDA device memory, or error.
     *
     * On PointerKind::kDevice, writes the owning CUDA device ordinal to
     * @p device_id when non-null.
     */
    static PointerKind ClassifyPointer(const void* ptr,
                                       int* device_id = nullptr);

    /**
     * @brief Returns true iff @p ptr is a CUDA device pointer.
     */
    static bool IsDevicePointer(const void* ptr);

    /**
     * @brief Synchronous device<->host fallback copies using the pointer's
     * owning CUDA device context.
     */
    static tl::expected<void, ErrorCode> CopyDeviceToHost(void* host_dst,
                                                          const void* dev_src,
                                                          size_t size);
    static tl::expected<void, ErrorCode> CopyHostToDevice(void* dev_dst,
                                                          const void* host_src,
                                                          size_t size);

    /**
     * @brief Registers a 4 KiB-aligned GPU buffer with cuFile in
     * <= kMaxRegionBytes regions. Rolls back partial registrations on error.
     */
    static tl::expected<void, ErrorCode> RegisterGpuBuffer(void* dev_ptr,
                                                           size_t size);

    /**
     * @brief Deregisters a GPU buffer previously registered via
     * RegisterGpuBuffer once its reference count reaches zero.
     */
    static tl::expected<void, ErrorCode> DeregisterGpuBuffer(void* dev_ptr);

    /**
     * @brief Submits a batch of 4 KiB-aligned GPU HBM <- file direct reads.
     */
    tl::expected<void, ErrorCode> BatchRead(std::span<IoDesc> descs);

    /**
     * @brief Submits a batch of 4 KiB-aligned GPU HBM -> file direct writes.
     */
    tl::expected<void, ErrorCode> BatchWrite(std::span<IoDesc> descs);

    /**
     * @brief Flushes written data to stable storage via fdatasync().
     */
    tl::expected<void, ErrorCode> DataSync();

    /**
     * @brief Advises the OS to drop clean page-cache pages in [offset, offset +
     * len).
     */
    void InvalidatePageCache(off_t offset, size_t len);

    const std::string& filename() const { return filename_; }

   private:
    struct PrivateTag {};

   public:
    GdsFile(PrivateTag, std::string filename, int fd, CUfileHandle_t handle);

   private:
    struct ResolvedSegment {
        void* dev_ptr_base = nullptr;
        off_t dev_ptr_offset = 0;
        size_t size = 0;
        off_t file_offset = 0;
        size_t desc_index = 0;
    };

    static std::vector<ResolvedSegment> BuildSegments(
        std::span<IoDesc> descs, const std::vector<size_t>& order,
        const std::vector<RegisteredRegion>& regions);

    tl::expected<void, ErrorCode> ExecuteBatch(std::span<IoDesc> descs,
                                               bool is_write);

    tl::expected<void, ErrorCode> ExecuteBatchChunkCuFile(
        int dev_id, std::span<IoDesc> descs,
        const std::vector<ResolvedSegment>& segments, bool is_write);

    tl::expected<void, ErrorCode> ExecuteSequentialFallback(
        std::span<IoDesc> descs, const std::vector<ResolvedSegment>& segments,
        bool is_write);

    tl::expected<CUfileBatchHandle_t, ErrorCode> AcquireBatchHandle(int dev_id);
    void ReleaseBatchHandle(int dev_id, CUfileBatchHandle_t batch_id);

    static tl::expected<void, ErrorCode> EnsureDriverOpen();

    std::string filename_;
    int fd_ = -1;
    CUfileHandle_t handle_ = nullptr;

    // Protects batch_handle_pools_ (keyed by CUDA device ordinal).
    std::mutex batch_pool_mutex_;
    std::unordered_map<int, std::vector<CUfileBatchHandle_t>>
        batch_handle_pools_;
};

}  // namespace mooncake

#endif  // STORE_USE_GDS
