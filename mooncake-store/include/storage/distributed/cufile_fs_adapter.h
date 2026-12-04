#pragma once

#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>

#include "storage/distributed/posix_fs_adapter.h"

namespace mooncake {

/**
 * @brief POSIX DFS adapter that reads device destinations through cuFile.
 *
 * File management and host I/O are those of PosixFsAdapter. An iovec that
 * points at CUDA device memory is read with cuFileRead() from a second
 * O_DIRECT descriptor of the same file, so on a filesystem that supports
 * GPUDirect Storage the data moves from storage to the GPU without a host
 * buffer. The cuFile library and its cufile.json decide which filesystems
 * qualify; this adapter has no filesystem-specific code.
 */
class CufileFsAdapter : public PosixFsAdapter {
   public:
    CufileFsAdapter();
    ~CufileFsAdapter() override;

    tl::expected<void, ErrorCode> Init(const std::string& mount_path) override;

    tl::expected<void, ErrorCode> Shutdown() override;

    tl::expected<void, ErrorCode> CloseFile(int fd) override;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override;

    bool SupportsDeviceReadBuffers() const override { return true; }

    bool IsDeviceReadBuffer(const void* ptr) const override;

    const char* GetName() const override { return "cufile"; }

   private:
    class DeviceFile;

    // CUDA device ordinal of `ptr`, or nullopt for host memory.
    static std::optional<int> DeviceOf(const void* ptr);

    tl::expected<std::shared_ptr<DeviceFile>, ErrorCode> GetDeviceFile(int fd);

    tl::expected<size_t, ErrorCode> ReadDevice(int fd, int device, void* dst,
                                               size_t size, int64_t offset);

    std::mutex mutex_;
    // Cached POSIX descriptor -> cuFile-registered O_DIRECT descriptor of the
    // same open file. Protected by mutex_. Entries are shared so a read that
    // is in flight keeps its handle registered.
    std::unordered_map<int, std::shared_ptr<DeviceFile>> device_files_;
};

}  // namespace mooncake
