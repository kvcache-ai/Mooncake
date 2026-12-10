#include "storage/distributed/cufile_fs_adapter.h"

#include <cuda.h>
#include <cuda_runtime.h>
#include <cufile.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <string>

#include "thread_pool.h"

namespace mooncake {

namespace {

std::string CufileErrorString(ssize_t result) {
    if (result == -1) return std::strerror(errno);
    return CUFILE_ERRSTR(static_cast<int>(-result));
}

// Makes the primary context of `device` current for cuFile calls and then
// restores the caller's context, which may be none: reads can run on
// application threads that use another GPU or no GPU at all. Restoring the
// context rather than a device ordinal avoids creating a context on a GPU the
// thread never used.
class ScopedCudaDevice {
   public:
    explicit ScopedCudaDevice(int device) {
        if (cuCtxGetCurrent(&previous_) != CUDA_SUCCESS) previous_ = nullptr;
        CUdevice current = -1;
        if (previous_ && cuCtxGetDevice(&current) == CUDA_SUCCESS &&
            current == device) {
            return;
        }
        ok_ = cudaSetDevice(device) == cudaSuccess;
        if (!ok_) {
            cudaGetLastError();
            return;
        }
        restore_ = true;
    }
    ~ScopedCudaDevice() {
        if (restore_) cuCtxSetCurrent(previous_);
    }
    ScopedCudaDevice(const ScopedCudaDevice&) = delete;
    ScopedCudaDevice& operator=(const ScopedCudaDevice&) = delete;

    bool ok() const { return ok_; }

   private:
    CUcontext previous_ = nullptr;
    bool ok_ = true;
    bool restore_ = false;
};

}  // namespace

// O_DIRECT descriptor registered with cuFile. It is opened through
// /proc/self/fd so it refers to the same file as the POSIX descriptor even if
// the path has since been replaced. The destructor deregisters the handle
// before closing the descriptor it was registered with.
class CufileFsAdapter::DeviceFile {
   public:
    static tl::expected<std::shared_ptr<DeviceFile>, ErrorCode> Open(int fd) {
        auto file = std::make_shared<DeviceFile>();
        const auto path = "/proc/self/fd/" + std::to_string(fd);
        do {
            file->fd_ = ::open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC);
        } while (file->fd_ < 0 && errno == EINTR);
        if (file->fd_ < 0) {
            LOG(ERROR) << "Failed to reopen DFS fd " << fd
                       << " with O_DIRECT for cuFile: " << std::strerror(errno);
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        CUfileDescr_t descr{};
        descr.type = CU_FILE_HANDLE_TYPE_OPAQUE_FD;
        descr.handle.fd = file->fd_;
        auto status = cuFileHandleRegister(&file->handle_, &descr);
        if (status.err != CU_FILE_SUCCESS) {
            // CU_FILE_IO_NOT_SUPPORTED: the filesystem has no GPUDirect
            // Storage support and cufile.json disallows compatibility mode.
            LOG(ERROR) << "Failed to register DFS fd " << fd
                       << " with cuFile: " << CUFILE_ERRSTR(status.err);
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        file->registered_ = true;
        return file;
    }

    DeviceFile() = default;
    ~DeviceFile() {
        if (registered_) cuFileHandleDeregister(handle_);
        if (fd_ >= 0) ::close(fd_);
    }
    DeviceFile(const DeviceFile&) = delete;
    DeviceFile& operator=(const DeviceFile&) = delete;

    CUfileHandle_t handle() const { return handle_; }

   private:
    int fd_ = -1;
    CUfileHandle_t handle_{};
    bool registered_ = false;
};

CufileFsAdapter::CufileFsAdapter(int io_threads)
    : io_threads_(std::max(io_threads, 0)) {}

CufileFsAdapter::~CufileFsAdapter() = default;

tl::expected<void, ErrorCode> CufileFsAdapter::Init(
    const std::string& mount_path) {
    auto init = PosixFsAdapter::Init(mount_path);
    if (!init) return init;

    // The driver stays open until the process exits: other cuFile users in
    // the process (e.g. the TENT GDS transport) share it.
    auto status = cuFileDriverOpen();
    if (status.err != CU_FILE_SUCCESS) {
        LOG(ERROR) << "Failed to open the cuFile driver for DFS: "
                   << CUFILE_ERRSTR(status.err);
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (io_threads_ > 0) {
        auto pool = std::make_shared<ThreadPool>(io_threads_);
        std::lock_guard lock(mutex_);
        io_pool_ = std::move(pool);
    }

    CUfileDrvProps_t props{};
    status = cuFileDriverGetProperties(&props);
    if (status.err != CU_FILE_SUCCESS) {
        LOG(WARNING) << "Failed to query cuFile driver properties: "
                     << CUFILE_ERRSTR(status.err);
        return {};
    }
    const bool compat_allowed =
        props.nvfs.dcontrolflags & (1U << CU_FILE_ALLOW_COMPAT_MODE);
    const char* force_compat = std::getenv("CUFILE_FORCE_COMPAT_MODE");
    const bool compat_forced =
        force_compat && std::strcmp(force_compat, "true") == 0;
    LOG(INFO) << "cuFile DFS adapter initialized, mount_path=" << mount_path
              << ", nvfs_version=" << props.nvfs.major_version << "."
              << props.nvfs.minor_version << ", gds_backend_flags=0x"
              << std::hex << props.nvfs.dstatusflags << std::dec
              << ", compat_mode=" << (compat_allowed ? "allowed" : "disallowed")
              << (compat_forced ? " (forced)" : "")
              << ", io_threads=" << io_threads_;
    // Compatibility mode reads into host memory and copies to the device:
    // correct, but not GPUDirect. Make that visible instead of silent.
    if (compat_forced) {
        LOG(WARNING) << "CUFILE_FORCE_COMPAT_MODE is set; DFS device reads "
                        "stage through host memory";
    } else if (props.nvfs.dstatusflags == 0) {
        LOG(WARNING) << "cuFile reports no GPUDirect Storage backend; DFS "
                        "device reads "
                     << (compat_allowed
                             ? "stage through host memory (compatibility mode)"
                             : "fail unless compatibility mode is allowed");
    }
    return {};
}

tl::expected<void, ErrorCode> CufileFsAdapter::Shutdown() {
    std::unordered_map<int, std::shared_ptr<DeviceFile>> device_files;
    std::shared_ptr<ThreadPool> pool;
    {
        std::lock_guard lock(mutex_);
        device_files.swap(device_files_);
        pool.swap(io_pool_);
    }
    // Joins the pool threads unless a batch still holds the pool; that batch
    // then releases it when it returns.
    pool.reset();
    device_files.clear();
    return PosixFsAdapter::Shutdown();
}

tl::expected<void, ErrorCode> CufileFsAdapter::CloseFile(int fd) {
    // Drop the O_DIRECT twin before the POSIX fd number can be reused.
    std::shared_ptr<DeviceFile> device_file;
    {
        std::lock_guard lock(mutex_);
        auto it = device_files_.find(fd);
        if (it != device_files_.end()) {
            device_file = std::move(it->second);
            device_files_.erase(it);
        }
    }
    device_file.reset();
    return PosixFsAdapter::CloseFile(fd);
}

std::optional<int> CufileFsAdapter::DeviceOf(const void* ptr) {
    if (!ptr) return std::nullopt;
    cudaPointerAttributes attributes{};
    if (cudaPointerGetAttributes(&attributes, ptr) != cudaSuccess) {
        cudaGetLastError();
        return std::nullopt;
    }
    // Managed memory stays on the host path: preadv() can fault it in.
    if (attributes.type != cudaMemoryTypeDevice) return std::nullopt;
    return attributes.device;
}

bool CufileFsAdapter::IsDeviceReadBuffer(const void* ptr) const {
    return DeviceOf(ptr).has_value();
}

tl::expected<std::shared_ptr<CufileFsAdapter::DeviceFile>, ErrorCode>
CufileFsAdapter::GetDeviceFile(int fd) {
    {
        std::lock_guard lock(mutex_);
        auto it = device_files_.find(fd);
        if (it != device_files_.end()) return it->second;
    }
    // Open and register outside the lock. Callers do not close an fd while
    // reading it, so a concurrent opener of the same fd can only race to
    // insert; the loser's handle is released by its destructor.
    auto opened = DeviceFile::Open(fd);
    if (!opened) return tl::make_unexpected(opened.error());
    std::lock_guard lock(mutex_);
    return device_files_.try_emplace(fd, std::move(*opened)).first->second;
}

tl::expected<size_t, ErrorCode> CufileFsAdapter::ReadDevice(int fd, int device,
                                                            void* dst,
                                                            size_t size,
                                                            int64_t offset) {
    auto file = GetDeviceFile(fd);
    if (!file) return tl::make_unexpected(file.error());
    ScopedCudaDevice device_guard(device);
    if (!device_guard.ok()) {
        LOG(ERROR) << "Failed to select CUDA device " << device
                   << " for a DFS cuFile read";
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    const ssize_t result =
        cuFileRead((*file)->handle(), dst, size, static_cast<off_t>(offset), 0);
    if (result < 0) {
        LOG(WARNING) << "cuFile read failed, fd=" << fd << ", offset=" << offset
                     << ", size=" << size
                     << ", error=" << CufileErrorString(result);
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return static_cast<size_t>(result);
}

tl::expected<size_t, ErrorCode> CufileFsAdapter::ReadAt(int fd, iovec* iov,
                                                        int iovcnt,
                                                        int64_t offset) {
    if (fd < 0 || offset < 0 || iovcnt < 0 || (iovcnt > 0 && !iov)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Consecutive host iovecs go to one preadv(); each device iovec is one
    // cuFileRead(). A short transfer ends the read, as preadv() would.
    size_t total = 0;
    int host_begin = 0;
    for (int i = 0; i <= iovcnt; ++i) {
        std::optional<int> device;
        if (i < iovcnt) {
            if (iov[i].iov_len == 0) continue;
            device = DeviceOf(iov[i].iov_base);
            if (!device) continue;
        }
        if (i > host_begin) {
            size_t host_bytes = 0;
            for (int j = host_begin; j < i; ++j) host_bytes += iov[j].iov_len;
            auto read =
                PosixFsAdapter::ReadAt(fd, iov + host_begin, i - host_begin,
                                       offset + static_cast<int64_t>(total));
            if (!read) return tl::make_unexpected(read.error());
            total += *read;
            if (*read < host_bytes) return total;
        }
        if (i == iovcnt) break;
        auto read = ReadDevice(fd, *device, iov[i].iov_base, iov[i].iov_len,
                               offset + static_cast<int64_t>(total));
        if (!read) return tl::make_unexpected(read.error());
        total += *read;
        if (*read < iov[i].iov_len) return total;
        host_begin = i + 1;
    }
    return total;
}

std::vector<tl::expected<size_t, ErrorCode>> CufileFsAdapter::BatchReadAt(
    std::span<const FdIoRequest> requests) {
    std::shared_ptr<ThreadPool> pool;
    {
        std::lock_guard lock(mutex_);
        pool = io_pool_;
    }
    if (!pool || requests.size() < 2) {
        return FileSystemAdapter::BatchReadAt(requests);
    }

    // The pool threads and the caller claim requests until none is left, so a
    // batch completes even while other batches keep every pool thread busy.
    // The caller returns once every request has been read, without waiting
    // for helpers still queued behind other batches. A helper touches
    // `requests[i]` and `results[i]` only for an index i it claimed below
    // `count`, and the caller cannot return before that read is counted, so a
    // helper that starts late claims nothing and touches only `progress`.
    struct Progress {
        explicit Progress(size_t count)
            : results(count, tl::make_unexpected(ErrorCode::INTERNAL_ERROR)) {}
        std::atomic<size_t> next{0};
        std::vector<tl::expected<size_t, ErrorCode>> results;
        std::mutex mutex;
        std::condition_variable done;
        size_t finished = 0;  // Requests read; protected by mutex.
    };
    const size_t count = requests.size();
    auto progress = std::make_shared<Progress>(count);
    auto drain = [this, requests, count, progress] {
        size_t completed = 0;
        for (size_t i; (i = progress->next.fetch_add(1)) < count; ++completed) {
            const auto& request = requests[i];
            progress->results[i] =
                ReadAt(request.fd, request.iov, request.iovcnt, request.offset);
        }
        if (completed == 0) return;
        std::lock_guard lock(progress->mutex);
        progress->finished += completed;
        if (progress->finished == count) progress->done.notify_one();
    };
    const size_t helpers = std::min(count - 1, pool->size());
    for (size_t h = 0; h < helpers; ++h) pool->enqueue(drain);
    drain();
    std::unique_lock lock(progress->mutex);
    progress->done.wait(lock, [&] { return progress->finished == count; });
    return std::move(progress->results);
}

}  // namespace mooncake
