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

// Device staging buffer for gathered reads, with the stream its
// device-to-device copies run on. Registered with cuFile when possible so
// cuFileRead() writes into it directly; an unregistered buffer still works
// through cuFile's internal bounce buffers. The destructor deregisters,
// destroys the stream and frees the memory on the buffer's device.
class CufileFsAdapter::StagingBuffer {
   public:
    static std::unique_ptr<StagingBuffer> Create(int device, size_t size) {
        ScopedCudaDevice device_guard(device);
        if (!device_guard.ok()) return nullptr;
        auto buffer = std::make_unique<StagingBuffer>(device, size);
        if (cudaMalloc(&buffer->ptr_, size) != cudaSuccess) {
            cudaGetLastError();
            buffer->ptr_ = nullptr;
            return nullptr;
        }
        if (cudaStreamCreateWithFlags(&buffer->stream_,
                                      cudaStreamNonBlocking) != cudaSuccess) {
            cudaGetLastError();
            buffer->stream_ = nullptr;
            return nullptr;
        }
        auto status = cuFileBufRegister(buffer->ptr_, size, 0);
        buffer->registered_ = status.err == CU_FILE_SUCCESS;
        LOG_IF(WARNING, !buffer->registered_)
            << "cuFileBufRegister failed for a DFS staging buffer on device "
            << device << ": " << CUFILE_ERRSTR(status.err)
            << "; reads use cuFile bounce buffers";
        return buffer;
    }

    StagingBuffer(int device, size_t size) : device_(device), size_(size) {}
    ~StagingBuffer() {
        ScopedCudaDevice device_guard(device_);
        if (registered_) cuFileBufDeregister(ptr_);
        if (stream_) cudaStreamDestroy(stream_);
        if (ptr_) cudaFree(ptr_);
    }
    StagingBuffer(const StagingBuffer&) = delete;
    StagingBuffer& operator=(const StagingBuffer&) = delete;

    int device() const { return device_; }
    char* data() const { return static_cast<char*>(ptr_); }
    size_t size() const { return size_; }
    cudaStream_t stream() const { return stream_; }

   private:
    const int device_;
    const size_t size_;
    void* ptr_ = nullptr;
    cudaStream_t stream_ = nullptr;
    bool registered_ = false;
};

CufileFsAdapter::CufileFsAdapter(int io_threads, size_t gather_bytes)
    : io_threads_(std::max(io_threads, 0)), gather_bytes_(gather_bytes) {}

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
              << ", io_threads=" << io_threads_
              << ", gather_bytes=" << gather_bytes_;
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
    std::unordered_map<int, std::vector<std::unique_ptr<StagingBuffer>>>
        staging;
    {
        std::lock_guard lock(mutex_);
        device_files.swap(device_files_);
        pool.swap(io_pool_);
        staging.swap(idle_staging_);
    }
    // Joins the pool threads unless a batch still holds the pool; that batch
    // then releases it when it returns.
    pool.reset();
    device_files.clear();
    // Buffers still in use are returned to idle_staging_ afterwards and freed
    // with the adapter.
    staging.clear();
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

std::unique_ptr<CufileFsAdapter::StagingBuffer> CufileFsAdapter::AcquireStaging(
    int device) {
    {
        std::lock_guard lock(mutex_);
        auto it = idle_staging_.find(device);
        if (it != idle_staging_.end() && !it->second.empty()) {
            auto buffer = std::move(it->second.back());
            it->second.pop_back();
            return buffer;
        }
    }
    // Allocate outside the lock; cudaMalloc can take long.
    auto buffer = StagingBuffer::Create(device, gather_bytes_);
    LOG_IF_EVERY_N(WARNING, !buffer, 1000)
        << "Failed to allocate a " << gather_bytes_
        << "-byte DFS staging buffer on device " << device
        << "; reading each device iovec separately";
    return buffer;
}

void CufileFsAdapter::ReleaseStaging(std::unique_ptr<StagingBuffer> buffer) {
    if (!buffer) return;
    const int device = buffer->device();
    std::lock_guard lock(mutex_);
    idle_staging_[device].push_back(std::move(buffer));
}

tl::expected<size_t, ErrorCode> CufileFsAdapter::GatherDevice(
    int fd, int device, const iovec* iov, int iovcnt, int64_t offset) {
    auto read_each = [&]() -> tl::expected<size_t, ErrorCode> {
        size_t total = 0;
        for (int i = 0; i < iovcnt; ++i) {
            auto read = ReadDevice(fd, device, iov[i].iov_base, iov[i].iov_len,
                                   offset + static_cast<int64_t>(total));
            if (!read) return tl::make_unexpected(read.error());
            total += *read;
            if (*read < iov[i].iov_len) break;
        }
        return total;
    };
    auto file = GetDeviceFile(fd);
    if (!file) return tl::make_unexpected(file.error());
    auto staging = AcquireStaging(device);
    if (!staging) return read_each();

    ScopedCudaDevice device_guard(device);
    if (!device_guard.ok()) {
        ReleaseStaging(std::move(staging));
        LOG(ERROR) << "Failed to select CUDA device " << device
                   << " for a DFS cuFile read";
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    size_t run_bytes = 0;
    for (int i = 0; i < iovcnt; ++i) run_bytes += iov[i].iov_len;

    // Fill the staging buffer from the file, then copy each overlapping part
    // of the destination iovecs out of it. The copies must finish before the
    // next cuFileRead() overwrites the buffer and before returning, since
    // the caller reads the destinations without synchronizing with our
    // stream.
    size_t total = 0;
    int index = 0;          // First iovec not yet filled completely.
    size_t index_done = 0;  // Bytes of iov[index] already filled.
    tl::expected<size_t, ErrorCode> result = size_t{0};
    while (total < run_bytes) {
        const size_t want = std::min(staging->size(), run_bytes - total);
        const ssize_t got = cuFileRead((*file)->handle(), staging->data(), want,
                                       static_cast<off_t>(offset + total), 0);
        if (got < 0) {
            LOG(WARNING) << "cuFile read failed, fd=" << fd
                         << ", offset=" << offset + total << ", size=" << want
                         << ", error=" << CufileErrorString(got);
            result = tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            break;
        }
        size_t copied = 0;
        while (copied < static_cast<size_t>(got)) {
            const size_t n = std::min(iov[index].iov_len - index_done,
                                      static_cast<size_t>(got) - copied);
            if (cudaMemcpyAsync(
                    static_cast<char*>(iov[index].iov_base) + index_done,
                    staging->data() + copied, n, cudaMemcpyDeviceToDevice,
                    staging->stream()) != cudaSuccess) {
                cudaGetLastError();
                result = tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                break;
            }
            copied += n;
            index_done += n;
            if (index_done == iov[index].iov_len) {
                ++index;
                index_done = 0;
            }
        }
        if (cudaStreamSynchronize(staging->stream()) != cudaSuccess) {
            cudaGetLastError();
            result = tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        if (!result) {
            LOG(WARNING) << "Device copy from a DFS staging buffer failed, fd="
                         << fd << ", device=" << device;
            break;
        }
        total += static_cast<size_t>(got);
        // A short read is the end of the file, as with preadv().
        if (static_cast<size_t>(got) < want) break;
    }
    ReleaseStaging(std::move(staging));
    if (!result) return result;
    return total;
}

tl::expected<size_t, ErrorCode> CufileFsAdapter::ReadAt(int fd, iovec* iov,
                                                        int iovcnt,
                                                        int64_t offset) {
    if (fd < 0 || offset < 0 || iovcnt < 0 || (iovcnt > 0 && !iov)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Consecutive host iovecs go to one preadv(). Consecutive device iovecs
    // of one GPU go through a staging buffer (GatherDevice) when there are
    // several and gathering is enabled; a single one is one cuFileRead().
    // A short transfer ends the read, as preadv() would.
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
        // Extend the run over following device iovecs of the same GPU;
        // empty iovecs inside the run are harmless.
        int end = i + 1;
        size_t run_bytes = iov[i].iov_len;
        if (gather_bytes_ > 0) {
            while (end < iovcnt && (iov[end].iov_len == 0 ||
                                    DeviceOf(iov[end].iov_base) == device)) {
                run_bytes += iov[end].iov_len;
                ++end;
            }
        }
        tl::expected<size_t, ErrorCode> read =
            end - i > 1
                ? GatherDevice(fd, *device, iov + i, end - i,
                               offset + static_cast<int64_t>(total))
                : ReadDevice(fd, *device, iov[i].iov_base, iov[i].iov_len,
                             offset + static_cast<int64_t>(total));
        if (!read) return tl::make_unexpected(read.error());
        total += *read;
        if (*read < run_bytes) return total;
        host_begin = end;
        i = end - 1;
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
