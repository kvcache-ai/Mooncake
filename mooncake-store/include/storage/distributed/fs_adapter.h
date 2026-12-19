#pragma once

#include <sys/stat.h>
#include <sys/uio.h>

#include <span>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {

struct FileInfo {
    std::string name;
    size_t size;
};

// One positional I/O for FileSystemAdapter::BatchWriteAt/BatchReadAt.
struct FdIoRequest {
    int fd;
    iovec* iov;
    int iovcnt;
    int64_t offset;
};

/**
 * @brief Abstract interface for distributed filesystem adapters.
 *
 * Encapsulates file-level I/O differences across DFS implementations
 * (3FS, CephFS, JuiceFS, etc.). DistributedStorageBackend depends only
 * on this interface and is unaware of the concrete DFS.
 */
class FileSystemAdapter {
   public:
    virtual ~FileSystemAdapter() = default;

    // === File management ===

    virtual tl::expected<void, ErrorCode> DeleteFile(
        const std::string& path) = 0;

    virtual tl::expected<bool, ErrorCode> FileExists(
        const std::string& path) = 0;

    virtual tl::expected<std::vector<std::string>, ErrorCode> ListFiles(
        const std::string& dir) = 0;

    virtual tl::expected<size_t, ErrorCode> GetFileSize(
        const std::string& path) {
        struct stat st;
        if (::stat(path.c_str(), &st) != 0) {
            if (errno == ENOENT) {
                return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
            }
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        return static_cast<size_t>(st.st_size);
    }

    // === Batch operations (default implementations, adapters may override) ===

    virtual tl::expected<void, ErrorCode> DeleteFiles(
        const std::vector<std::string>& paths) {
        for (const auto& path : paths) {
            auto result = DeleteFile(path);
            if (!result) return result;
        }
        return {};
    }

    virtual tl::expected<std::vector<FileInfo>, ErrorCode> ListFilesWithInfo(
        const std::string& dir) {
        auto files = ListFiles(dir);
        if (!files) return tl::make_unexpected(files.error());

        std::vector<FileInfo> result;
        result.reserve(files->size());
        for (const auto& name : *files) {
            std::string full_path = dir + "/" + name;
            auto size = GetFileSize(full_path);
            if (size) {
                result.push_back({name, *size});
            } else if (size.error() != ErrorCode::FILE_NOT_FOUND) {
                return tl::make_unexpected(size.error());
            }
        }
        return result;
    }

    // === fd-based I/O for shard-offset DFS mode ===

    virtual tl::expected<int, ErrorCode> OpenFile(const std::string& /*path*/) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    // Open a file that must already exist. Implementations must not use
    // O_CREAT: bucket descriptors can arrive after whole-bucket eviction.
    virtual tl::expected<int, ErrorCode> OpenExistingFile(
        const std::string& /*path*/) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual tl::expected<void, ErrorCode> CloseFile(int /*fd*/) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual tl::expected<void, ErrorCode> PreallocateFile(
        const std::string& /*path*/, uint64_t /*size*/) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual tl::expected<size_t, ErrorCode> WriteAt(int /*fd*/,
                                                    const iovec* /*iov*/,
                                                    int /*iovcnt*/,
                                                    int64_t /*offset*/) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    virtual tl::expected<size_t, ErrorCode> ReadAt(int /*fd*/, iovec* /*iov*/,
                                                   int /*iovcnt*/,
                                                   int64_t /*offset*/) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    // Whether a hard WriteAt/ReadAt failure can be recovered by closing and
    // reopening the fd (stale-fd self-healing). Only meaningful for adapters
    // backed by a plain long-lived positional fd (POSIX). Adapters whose I/O
    // failures are unrelated to the file fd (e.g. 3FS USRBIO submit/completion
    // or per-thread ior/iov state) must leave this false so the backend does
    // not perform a pointless close/reopen/retry under the shard lock.
    virtual bool SupportsFdReopen() const { return false; }

    // Whether ReadAt calls may run concurrently on one cached fd. Writes and
    // close/reopen remain exclusive. Adapters with shared per-read state keep
    // the default serialized path.
    virtual bool SupportsConcurrentReadAt() const { return false; }

    // Opt in to backend batching and concurrent positional I/O on cached
    // shard fds. Other adapters retain serialized shard I/O; bucket reads may
    // share a request-scoped handle while still completing each read in order.
    // Cached shard reads stay serialized unless SupportsConcurrentReadAt() is
    // enabled.
    virtual bool SupportsBatchIo() const { return false; }

    // Whether ReadAt/BatchReadAt accept iovecs pointing at arbitrary writable
    // host memory, with any length and file offset, without caller-side
    // alignment, padding or buffer registration. Callers may then read
    // straight into user destinations instead of an intermediate buffer.
    // Adapters with such constraints (e.g. O_DIRECT, registered iov memory)
    // must leave this false unless they satisfy them internally.
    virtual bool SupportsArbitraryHostReadBuffers() const { return false; }

    // Whether ReadAt/BatchReadAt also accept iovecs pointing at accelerator
    // device memory and read file data into it without a host staging
    // buffer. Host and device iovecs may be mixed in one request; host iovecs
    // keep the SupportsArbitraryHostReadBuffers() contract.
    virtual bool SupportsDeviceReadBuffers() const { return false; }

    // Whether ReadAt treats `ptr` as device memory. Callers use it to keep
    // host-only processing such as memcpy away from device destinations. Only
    // meaningful when SupportsDeviceReadBuffers() is true.
    virtual bool IsDeviceReadBuffer(const void* /*ptr*/) const { return false; }

    // Batched positional I/O. Adapters may override these to keep several
    // requests in flight; the defaults issue one WriteAt/ReadAt per request,
    // in order. Return exactly one result per request, in the same order,
    // with the same short-transfer semantics as WriteAt/ReadAt. Requests may
    // target the same fd and may be issued concurrently by multiple callers.
    virtual std::vector<tl::expected<size_t, ErrorCode>> BatchWriteAt(
        std::span<const FdIoRequest> requests) {
        std::vector<tl::expected<size_t, ErrorCode>> results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            results.push_back(WriteAt(request.fd, request.iov, request.iovcnt,
                                      request.offset));
        }
        return results;
    }

    virtual std::vector<tl::expected<size_t, ErrorCode>> BatchReadAt(
        std::span<const FdIoRequest> requests) {
        std::vector<tl::expected<size_t, ErrorCode>> results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            results.push_back(ReadAt(request.fd, request.iov, request.iovcnt,
                                     request.offset));
        }
        return results;
    }

    // === Lifecycle ===

    virtual tl::expected<void, ErrorCode> Init(
        const std::string& mount_path) = 0;

    virtual tl::expected<void, ErrorCode> Shutdown() = 0;

    // === Identity ===

    virtual const char* GetName() const = 0;
};

}  // namespace mooncake
