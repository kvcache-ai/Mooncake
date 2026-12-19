#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

#include "storage/distributed/posix_fs_adapter.h"

namespace mooncake {

class ThreadPool;

/**
 * @brief POSIX DFS adapter that reads device destinations through cuFile.
 *
 * File management and host I/O are those of PosixFsAdapter. An iovec that
 * points at CUDA device memory is read with cuFileRead() from a second
 * O_DIRECT descriptor of the same file, so on a filesystem that supports
 * GPUDirect Storage the data moves from storage to the GPU without a host
 * buffer. The cuFile library and its cufile.json decide which filesystems
 * qualify; this adapter has no filesystem-specific code.
 *
 * cuFileRead() is synchronous and O_DIRECT has no readahead, so BatchReadAt()
 * reads the requests of a batch concurrently on a pool of `io_threads`
 * threads plus the calling thread.
 *
 * A request often scatters one object over many small device iovecs (e.g. one
 * per layer of a KV cache block). Reading each with its own cuFileRead()
 * makes many small synchronous reads, so consecutive device iovecs on one GPU
 * are read with one cuFileRead() of up to `gather_bytes` into a device staging
 * buffer and then copied device-to-device into place.
 */
class CufileFsAdapter : public PosixFsAdapter {
   public:
    static constexpr int kDefaultIoThreads = 16;
    static constexpr size_t kDefaultGatherBytes = 16ULL << 20;

    // io_threads: size of the read pool shared by all batches; 0 reads each
    // batch in order on the calling thread.
    // gather_bytes: size of a device staging buffer used to read several
    // consecutive device iovecs with one cuFileRead(); 0 reads each device
    // iovec with its own cuFileRead().
    explicit CufileFsAdapter(int io_threads = kDefaultIoThreads,
                             size_t gather_bytes = kDefaultGatherBytes);
    ~CufileFsAdapter() override;

    tl::expected<void, ErrorCode> Init(const std::string& mount_path) override;

    tl::expected<void, ErrorCode> Shutdown() override;

    tl::expected<void, ErrorCode> CloseFile(int fd) override;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override;

    // Shard I/O needs no per-shard serialization: reads and writes are
    // positional on descriptors that stay open.
    bool SupportsBatchIo() const override { return true; }

    std::vector<tl::expected<size_t, ErrorCode>> BatchReadAt(
        std::span<const FdIoRequest> requests) override;

    bool SupportsDeviceReadBuffers() const override { return true; }

    bool IsDeviceReadBuffer(const void* ptr) const override;

    const char* GetName() const override { return "cufile"; }

   private:
    class DeviceFile;
    class StagingBuffer;

    // CUDA device ordinal of `ptr`, or nullopt for host memory.
    static std::optional<int> DeviceOf(const void* ptr);

    tl::expected<std::shared_ptr<DeviceFile>, ErrorCode> GetDeviceFile(int fd);

    tl::expected<size_t, ErrorCode> ReadDevice(int fd, int device, void* dst,
                                               size_t size, int64_t offset);

    // Reads `iovcnt` device iovecs of `device`, which cover consecutive file
    // bytes from `offset`, through a staging buffer. Falls back to one
    // ReadDevice() per iovec when no staging buffer can be allocated.
    tl::expected<size_t, ErrorCode> GatherDevice(int fd, int device,
                                                 const iovec* iov, int iovcnt,
                                                 int64_t offset);

    // Takes an idle staging buffer of `device` or allocates one; nullptr if
    // device memory cannot be allocated. Return it with ReleaseStaging().
    std::unique_ptr<StagingBuffer> AcquireStaging(int device);
    void ReleaseStaging(std::unique_ptr<StagingBuffer> buffer);

    const int io_threads_;
    const size_t gather_bytes_;

    std::mutex mutex_;
    // Read pool, created by Init() when io_threads_ > 0 and released by
    // Shutdown(). Protected by mutex_; a batch holds its own reference, so the
    // pool outlives the batches that use it.
    std::shared_ptr<ThreadPool> io_pool_;
    // Cached POSIX descriptor -> cuFile-registered O_DIRECT descriptor of the
    // same open file. Protected by mutex_. Entries are shared so a read that
    // is in flight keeps its handle registered.
    std::unordered_map<int, std::shared_ptr<DeviceFile>> device_files_;
    // Idle staging buffers per CUDA device. Protected by mutex_. A reader
    // owns a buffer while it uses it, so there are at most as many buffers
    // per device as concurrent readers of that device; all are freed when
    // the adapter is destroyed.
    std::unordered_map<int, std::vector<std::unique_ptr<StagingBuffer>>>
        idle_staging_;
};

}  // namespace mooncake
