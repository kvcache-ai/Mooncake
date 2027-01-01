#include "storage/distributed/hf3fs_adapter.h"

#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <ctime>
#include <filesystem>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"
#include "hf3fs/hf3fs.h"

namespace mooncake {

namespace {

bool IsMountError(int err) {
    return err == ENOTCONN || err == ESTALE || err == EIO || err == ESHUTDOWN ||
           err == ETIMEDOUT || err == EPIPE;
}

bool IsMountOrFdCqeError(int64_t cqe_result) {
    if (cqe_result >= 0) return false;
    const int err = static_cast<int>(-cqe_result);
    return IsMountError(err) || err == EBADF;
}

// hf3fs_wait_for_ios() compares abs_timeout against
// clock_gettime(CLOCK_REALTIME).
bool MakeAbsoluteRealtimeDeadline(int timeout_ms, struct timespec* deadline) {
    if (timeout_ms <= 0 || deadline == nullptr) return false;
    if (::clock_gettime(CLOCK_REALTIME, deadline) != 0) return false;
    const int64_t add_sec = static_cast<int64_t>(timeout_ms) / 1000;
    const int64_t add_nsec =
        (static_cast<int64_t>(timeout_ms) % 1000) * 1000000LL;
    deadline->tv_sec += add_sec;
    deadline->tv_nsec += add_nsec;
    if (deadline->tv_nsec >= 1000000000L) {
        deadline->tv_sec += 1;
        deadline->tv_nsec -= 1000000000L;
    }
    return true;
}

int RegisterFreshFd(int fd) {
    int reg_ret = hf3fs_reg_fd(fd, 0);
    if (reg_ret == EINVAL) {
        // Because `fd` was just returned by ::open(), no live file owned by
        // this process can occupy regfds[fd]. An EINVAL means 3FS's
        // process-local regfds table retained a stale entry (e.g., after a
        // remount and kernel fd reuse). Evict the stale slot and retry once.
        LOG(WARNING) << "hf3fs_reg_fd returned EINVAL for freshly opened fd="
                     << fd << "; clearing stale registration and retrying";
        hf3fs_dereg_fd(fd);
        reg_ret = hf3fs_reg_fd(fd, 0);
    }
    return reg_ret;
}

}  // namespace

// Destructor must be defined in .cpp where USRBIOResourceManager and
// ThreadUSRBIOResource are complete.
Hf3fsAdapter::~Hf3fsAdapter() { (void)Shutdown(); }

Hf3fsAdapter::Hf3fsAdapter() = default;

Hf3fsAdapter::Hf3fsAdapter(int io_wait_timeout_ms,
                           int recovery_probe_interval_ms)
    : configured_io_wait_timeout_ms_(io_wait_timeout_ms),
      recovery_probe_interval_ms_(recovery_probe_interval_ms > 0
                                      ? recovery_probe_interval_ms
                                      : kDefaultRecoveryProbeIntervalMs) {}

tl::expected<void, ErrorCode> Hf3fsAdapter::Init(
    const std::string& mount_path) {
    if (recovery_thread_.joinable() || resource_manager_) {
        (void)Shutdown();
    }
    {
        std::lock_guard<std::mutex> lock(recovery_mutex_);
        shutting_down_ = false;
        unhealthy_seq_ = 0;
        retired_resources_.clear();
    }
    healthy_.store(true, std::memory_order_release);
    mount_path_ = mount_path;

    int resolved_timeout_ms = configured_io_wait_timeout_ms_;
    if (resolved_timeout_ms <= 0) {
        resolved_timeout_ms =
            Environ::ReadOr(DistributedStorageEnvironmentVariables::
                                MOONCAKE_DFS_HF3FS_IO_TIMEOUT_MS,
                            kDefaultIoWaitTimeoutMs);
        if (resolved_timeout_ms <= 0) {
            LOG(WARNING) << "MOONCAKE_DFS_HF3FS_IO_TIMEOUT_MS="
                         << resolved_timeout_ms
                         << " must be positive; using default "
                         << kDefaultIoWaitTimeoutMs << " ms";
            resolved_timeout_ms = kDefaultIoWaitTimeoutMs;
        }
    }
    io_wait_timeout_ms_ = resolved_timeout_ms;

    resource_manager_ = std::make_unique<USRBIOResourceManager>();
    Hf3fsConfig config{};
    config.io_wait_timeout_ms = io_wait_timeout_ms_;
    char hf3fs_mount_point[PATH_MAX] = {};
    int ret = hf3fs_extract_mount_point(
        hf3fs_mount_point, sizeof(hf3fs_mount_point), mount_path.c_str());
    if (ret > 0 && ret <= static_cast<int>(sizeof(hf3fs_mount_point))) {
        config.mount_root = hf3fs_mount_point;
    } else {
        config.mount_root = mount_path;
    }
    resource_manager_->setDefaultParams(config);
    return {};
}

tl::expected<void, ErrorCode> Hf3fsAdapter::Shutdown() {
    {
        std::lock_guard<std::mutex> lock(recovery_mutex_);
        shutting_down_ = true;
        healthy_.store(false, std::memory_order_release);
    }
    recovery_cv_.notify_all();
    if (recovery_thread_.joinable()) {
        recovery_thread_.join();
    }

    std::vector<std::unique_ptr<ThreadUSRBIOResource>> to_destroy;
    {
        std::lock_guard<std::mutex> lock(recovery_mutex_);
        to_destroy.swap(retired_resources_);
    }
    to_destroy.clear();
    resource_manager_.reset();
    return {};
}

void Hf3fsAdapter::EnterUnhealthyState(
    std::unique_ptr<ThreadUSRBIOResource> retired_resource) {
    std::lock_guard<std::mutex> lock(recovery_mutex_);
    if (retired_resource) {
        retired_resources_.push_back(std::move(retired_resource));
    }
    if (shutting_down_) {
        return;
    }
    const bool was_healthy =
        healthy_.exchange(false, std::memory_order_acq_rel);
    ++unhealthy_seq_;
    if (was_healthy) {
        LOG(ERROR) << "HF3FS adapter entered unhealthy state for mount_path="
                   << mount_path_ << "; failing fast until mount recovers";
    }
    if (!recovery_thread_.joinable()) {
        recovery_thread_ = std::thread(&Hf3fsAdapter::RecoveryLoop, this);
    }
    recovery_cv_.notify_all();
}

bool Hf3fsAdapter::ProbeMountHealthy(std::string* resolved_mount_root) const {
    char hf3fs_mount_point[PATH_MAX] = {};
    const int ret = hf3fs_extract_mount_point(
        hf3fs_mount_point, sizeof(hf3fs_mount_point), mount_path_.c_str());
    if (ret <= 0 || ret > static_cast<int>(sizeof(hf3fs_mount_point))) {
        return false;
    }
    // statvfs() triggers an uncached FUSE_STATFS RPC, blocking this dedicated
    // recovery thread while FUSE is SIGSTOP'd and failing with ENOTCONN while
    // unmounted.
    struct statvfs stv{};
    if (::statvfs(hf3fs_mount_point, &stv) != 0) {
        return false;
    }
    if (resolved_mount_root != nullptr) {
        *resolved_mount_root = hf3fs_mount_point;
    }
    return true;
}

void Hf3fsAdapter::RecoveryLoop() {
    while (true) {
        uint64_t target_seq = 0;
        {
            std::unique_lock<std::mutex> lock(recovery_mutex_);
            recovery_cv_.wait(lock, [this] {
                return shutting_down_ ||
                       !healthy_.load(std::memory_order_acquire) ||
                       !retired_resources_.empty();
            });
            if (shutting_down_) {
                return;
            }
            target_seq = unhealthy_seq_;
        }

        std::string resolved_mount_root;
        if (!ProbeMountHealthy(&resolved_mount_root)) {
            std::unique_lock<std::mutex> lock(recovery_mutex_);
            recovery_cv_.wait_for(
                lock, std::chrono::milliseconds(recovery_probe_interval_ms_),
                [this] { return shutting_down_; });
            continue;
        }

        // The mount responded; safely destroy retired USRBIO rings/iovs now
        // that hf3fs_iordestroy()/hf3fs_iovdestroy() will not hang in FUSE.
        std::vector<std::unique_ptr<ThreadUSRBIOResource>> to_destroy;
        {
            std::lock_guard<std::mutex> lock(recovery_mutex_);
            to_destroy.swap(retired_resources_);
        }
        to_destroy.clear();

        if (resource_manager_) {
            Hf3fsConfig config{};
            config.mount_root = resolved_mount_root;
            config.io_wait_timeout_ms = io_wait_timeout_ms_;
            resource_manager_->setDefaultParams(config);
            resource_manager_->invalidateAll();
        }

        const uint64_t new_epoch =
            recovery_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
        {
            std::lock_guard<std::mutex> lock(recovery_mutex_);
            if (!shutting_down_ && unhealthy_seq_ == target_seq) {
                healthy_.store(true, std::memory_order_release);
                LOG(INFO) << "HF3FS adapter recovered for mount_root="
                          << resolved_mount_root
                          << ", recovery_epoch=" << new_epoch;
            }
        }
    }
}

tl::expected<void, ErrorCode> Hf3fsAdapter::DeleteFile(
    const std::string& path) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (::unlink(path.c_str()) != 0) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        if (IsMountError(errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

// Note: FileExists and DeleteFile use POSIX access()/unlink() via the
// kernel VFS mount. This assumes 3FS's FUSE mount namespace is consistent
// with the USRBIO namespace used for read/write I/O.

tl::expected<bool, ErrorCode> Hf3fsAdapter::FileExists(
    const std::string& path) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (::access(path.c_str(), F_OK) == 0) {
        return true;
    }
    if (errno == ENOENT) {
        return false;
    }
    if (IsMountError(errno)) {
        EnterUnhealthyState();
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
}

tl::expected<std::vector<std::string>, ErrorCode> Hf3fsAdapter::ListFiles(
    const std::string& dir) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    DIR* d = opendir(dir.c_str());
    if (!d) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        if (IsMountError(errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    std::vector<std::string> result;

    struct dirent* entry;
    while ((entry = readdir(d)) != nullptr) {
        std::string name = entry->d_name;
        if (name == "." || name == "..") continue;
        if (entry->d_type == DT_DIR) continue;
        if (entry->d_type == DT_UNKNOWN) {
            struct stat st;
            if (::stat((dir + "/" + name).c_str(), &st) == 0 &&
                S_ISDIR(st.st_mode))
                continue;
        }
        result.push_back(name);
    }
    closedir(d);
    return result;
}

tl::expected<size_t, ErrorCode> Hf3fsAdapter::GetFileSize(
    const std::string& path) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    struct stat st;
    if (::stat(path.c_str(), &st) != 0) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        if (IsMountError(errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return static_cast<size_t>(st.st_size);
}

tl::expected<int, ErrorCode> Hf3fsAdapter::OpenFile(const std::string& path) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    int fd;
    do {
        fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        if (IsMountError(errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    const int reg_ret = RegisterFreshFd(fd);
    if (reg_ret > 0) {
        LOG(WARNING) << "hf3fs_reg_fd failed for path=" << path << ", fd=" << fd
                     << ", err=" << reg_ret;
        close(fd);
        if (IsMountError(reg_ret) || reg_ret == EBADF) {
            EnterUnhealthyState();
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

tl::expected<int, ErrorCode> Hf3fsAdapter::OpenExistingFile(
    const std::string& path) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    int fd;
    do {
        fd = open(path.c_str(), O_RDWR | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        if (IsMountError(errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    const int reg_ret = RegisterFreshFd(fd);
    if (reg_ret > 0) {
        LOG(WARNING) << "hf3fs_reg_fd failed for existing path=" << path
                     << ", fd=" << fd << ", err=" << reg_ret;
        close(fd);
        if (IsMountError(reg_ret) || reg_ret == EBADF) {
            EnterUnhealthyState();
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

tl::expected<void, ErrorCode> Hf3fsAdapter::CloseFile(int fd) {
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    hf3fs_dereg_fd(fd);
    if (close(fd) != 0) {
        return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    }
    return {};
}

tl::expected<void, ErrorCode> Hf3fsAdapter::PreallocateFile(
    const std::string& path, uint64_t size) {
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    int fd;
    do {
        fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        if (IsMountError(errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

#ifdef __linux__
    int rc = fallocate(fd, 0, 0, static_cast<off_t>(size));
    if (rc != 0) {
        rc = ftruncate(fd, static_cast<off_t>(size));
    }
#else
    int rc = ftruncate(fd, static_cast<off_t>(size));
#endif
    int saved_errno = errno;
    close(fd);

    if (rc != 0) {
        errno = saved_errno;
        LOG(ERROR) << "Failed to preallocate DFS file " << path
                   << ", size=" << size << ", error=" << strerror(errno);
        if (IsMountError(saved_errno)) {
            EnterUnhealthyState();
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

tl::expected<size_t, ErrorCode> Hf3fsAdapter::WriteAt(int fd, const iovec* iov,
                                                      int iovcnt,
                                                      int64_t offset) {
    if (fd < 0 || offset < 0 || iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (!iov[i].iov_base && iov[i].iov_len > 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (!resource_manager_) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    auto* resource = resource_manager_->getThreadResource();
    if (!resource || !resource->initialized) {
        EnterUnhealthyState();
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    size_t total_length = 0;
    for (int i = 0; i < iovcnt; ++i) total_length += iov[i].iov_len;
    if (total_length == 0) return size_t{0};

    auto& threefs_iov = resource->iov_;
    auto& ior_write = resource->ior_write_;
    size_t total_written = 0;
    size_t remaining = total_length;
    int iov_idx = 0;
    size_t iov_off = 0;
    off_t current_offset = static_cast<off_t>(offset);
    bool io_needs_recovery = false;

    while (remaining > 0) {
        size_t chunk = std::min(remaining, resource->config_.iov_size);
        size_t copied = 0;
        char* dest = reinterpret_cast<char*>(threefs_iov.base);
        while (copied < chunk && iov_idx < iovcnt) {
            if (iov_off >= iov[iov_idx].iov_len) {
                ++iov_idx;
                iov_off = 0;
                continue;
            }
            size_t n = std::min(chunk - copied, iov[iov_idx].iov_len - iov_off);
            memcpy(dest + copied,
                   static_cast<char*>(iov[iov_idx].iov_base) + iov_off, n);
            copied += n;
            iov_off += n;
        }
        if (copied == 0) break;

        int ret =
            hf3fs_prep_io(&ior_write, &threefs_iov, false, threefs_iov.base, fd,
                          current_offset, copied, nullptr);
        if (ret < 0) {
            LOG(WARNING) << "hf3fs_prep_io write failed, fd=" << fd
                         << ", ret=" << ret;
            io_needs_recovery = true;
            break;
        }
        ret = hf3fs_submit_ios(&ior_write);
        if (ret < 0) {
            LOG(WARNING) << "hf3fs_submit_ios write failed, fd=" << fd
                         << ", ret=" << ret;
            io_needs_recovery = true;
            break;
        }
        struct timespec deadline{};
        const struct timespec* timeout_ptr =
            MakeAbsoluteRealtimeDeadline(resource->config_.io_wait_timeout_ms,
                                         &deadline)
                ? &deadline
                : nullptr;
        struct hf3fs_cqe cqe{};
        ret = hf3fs_wait_for_ios(&ior_write, &cqe, 1, 1, timeout_ptr);
        if (ret == 0) {
            LOG(ERROR) << "hf3fs_wait_for_ios write timed out after "
                       << resource->config_.io_wait_timeout_ms
                       << " ms, fd=" << fd << ", offset=" << current_offset
                       << ", bytes=" << copied;
            io_needs_recovery = true;
            break;
        }
        if (ret < 0 || cqe.result < 0) {
            LOG(WARNING) << "hf3fs_wait_for_ios write failed, fd=" << fd
                         << ", wait_ret=" << ret
                         << ", cqe_result=" << (ret > 0 ? cqe.result : 0);
            if (ret < 0 || IsMountOrFdCqeError(cqe.result)) {
                io_needs_recovery = true;
            }
            break;
        }

        size_t bytes_written = static_cast<size_t>(cqe.result);
        if (bytes_written == 0) break;
        total_written += bytes_written;
        current_offset += bytes_written;
        remaining -= bytes_written;
        if (bytes_written < copied) break;
    }

    if (io_needs_recovery) {
        EnterUnhealthyState(resource_manager_->detachCurrentThreadResource());
    }

    if (total_written != total_length) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return total_written;
}

tl::expected<size_t, ErrorCode> Hf3fsAdapter::ReadAt(int fd, iovec* iov,
                                                     int iovcnt,
                                                     int64_t offset) {
    if (fd < 0 || offset < 0 || iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (!iov[i].iov_base && iov[i].iov_len > 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    if (!IsHealthy()) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (!resource_manager_) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    auto* resource = resource_manager_->getThreadResource();
    if (!resource || !resource->initialized) {
        EnterUnhealthyState();
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    size_t total_length = 0;
    for (int i = 0; i < iovcnt; ++i) total_length += iov[i].iov_len;
    if (total_length == 0) return size_t{0};

    auto& threefs_iov = resource->iov_;
    auto& ior_read = resource->ior_read_;
    size_t total_read = 0;
    size_t remaining = total_length;
    int iov_idx = 0;
    size_t iov_off = 0;
    off_t current_offset = static_cast<off_t>(offset);
    bool io_needs_recovery = false;

    while (remaining > 0) {
        size_t chunk = std::min(remaining, resource->config_.iov_size);
        int ret = hf3fs_prep_io(&ior_read, &threefs_iov, true, threefs_iov.base,
                                fd, current_offset, chunk, nullptr);
        if (ret < 0) {
            LOG(WARNING) << "hf3fs_prep_io read failed, fd=" << fd
                         << ", ret=" << ret;
            io_needs_recovery = true;
            break;
        }
        ret = hf3fs_submit_ios(&ior_read);
        if (ret < 0) {
            LOG(WARNING) << "hf3fs_submit_ios read failed, fd=" << fd
                         << ", ret=" << ret;
            io_needs_recovery = true;
            break;
        }
        struct timespec deadline{};
        const struct timespec* timeout_ptr =
            MakeAbsoluteRealtimeDeadline(resource->config_.io_wait_timeout_ms,
                                         &deadline)
                ? &deadline
                : nullptr;
        struct hf3fs_cqe cqe{};
        ret = hf3fs_wait_for_ios(&ior_read, &cqe, 1, 1, timeout_ptr);
        if (ret == 0) {
            LOG(ERROR) << "hf3fs_wait_for_ios read timed out after "
                       << resource->config_.io_wait_timeout_ms
                       << " ms, fd=" << fd << ", offset=" << current_offset
                       << ", bytes=" << chunk;
            io_needs_recovery = true;
            break;
        }
        if (ret < 0 || cqe.result < 0) {
            LOG(WARNING) << "hf3fs_wait_for_ios read failed, fd=" << fd
                         << ", wait_ret=" << ret
                         << ", cqe_result=" << (ret > 0 ? cqe.result : 0);
            if (ret < 0 || IsMountOrFdCqeError(cqe.result)) {
                io_needs_recovery = true;
            }
            break;
        }

        size_t bytes_read = static_cast<size_t>(cqe.result);
        if (bytes_read == 0) break;

        size_t to_copy = bytes_read;
        char* src = reinterpret_cast<char*>(threefs_iov.base);
        while (to_copy > 0 && iov_idx < iovcnt) {
            if (iov_off >= iov[iov_idx].iov_len) {
                ++iov_idx;
                iov_off = 0;
                continue;
            }
            size_t n = std::min(to_copy, iov[iov_idx].iov_len - iov_off);
            memcpy(static_cast<char*>(iov[iov_idx].iov_base) + iov_off, src, n);
            src += n;
            to_copy -= n;
            total_read += n;
            remaining -= n;
            current_offset += n;
            iov_off += n;
        }
        if (bytes_read < chunk) break;
    }

    if (io_needs_recovery) {
        EnterUnhealthyState(resource_manager_->detachCurrentThreadResource());
    }

    if (total_read != total_length) {
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return total_read;
}

}  // namespace mooncake
