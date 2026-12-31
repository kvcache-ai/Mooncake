#include "storage/distributed/posix_fs_adapter.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>

#include <glog/logging.h>

#include "config/distributed_storage_config.h"

namespace mooncake {

namespace {

template <typename Io>
ssize_t RetryOnEintr(Io io) {
    ssize_t ret;
    do {
        ret = io();
    } while (ret < 0 && errno == EINTR);
    return ret;
}

// Direct I/O through an aligned buffer, for requests that O_DIRECT rejects as
// they are. A write must start at an aligned offset and zero-fills its last
// block: the caller owns the file up to the next multiple of `align`.
ssize_t BouncedIo(int fd, const iovec* iov, int iovcnt, int64_t offset,
                  size_t align, bool write) {
    size_t total = 0;
    for (int i = 0; i < iovcnt; ++i) total += iov[i].iov_len;
    const size_t shift = static_cast<size_t>(offset) % align;
    if (total == 0) return 0;
    if (write && shift != 0) {
        errno = EINVAL;
        return -1;
    }
    const size_t length = (shift + total + align - 1) / align * align;
    void* raw = nullptr;
    if (const int rc = ::posix_memalign(&raw, align, length); rc != 0) {
        errno = rc;
        return -1;
    }
    const std::unique_ptr<void, decltype(&std::free)> owner(raw, &std::free);
    char* const buffer = static_cast<char*>(raw);
    const auto start = static_cast<off_t>(offset - shift);

    if (write) {
        char* to = buffer;
        for (int i = 0; i < iovcnt; ++i) {
            if (iov[i].iov_len == 0) continue;
            std::memcpy(to, iov[i].iov_base, iov[i].iov_len);
            to += iov[i].iov_len;
        }
        std::memset(to, 0, length - total);
        const ssize_t ret =
            RetryOnEintr([&] { return ::pwrite(fd, buffer, length, start); });
        return ret < 0 ? ret
                       : static_cast<ssize_t>(
                             std::min(static_cast<size_t>(ret), total));
    }

    const ssize_t ret =
        RetryOnEintr([&] { return ::pread(fd, buffer, length, start); });
    if (ret < 0) return ret;
    if (static_cast<size_t>(ret) <= shift) return 0;
    const size_t done = std::min(static_cast<size_t>(ret) - shift, total);
    const char* from = buffer + shift;
    size_t left = done;
    for (int i = 0; i < iovcnt && left > 0; ++i) {
        const size_t n = std::min(iov[i].iov_len, left);
        if (n == 0) continue;
        std::memcpy(iov[i].iov_base, from, n);
        from += n;
        left -= n;
    }
    return static_cast<ssize_t>(done);
}

int OpenFlags(bool odirect) {
    return O_RDWR | O_CLOEXEC | (odirect ? O_DIRECT : 0);
}

// Filesystems without direct I/O reject the open with EINVAL.
void LogIfODirectUnsupported(const std::string& path, bool odirect) {
    if (!odirect || errno != EINVAL) return;
    LOG(ERROR) << "Cannot open " << path
               << " with O_DIRECT; unset MOONCAKE_DFS_POSIX_O_DIRECT if the "
                  "filesystem does not support direct I/O";
    errno = EINVAL;
}

tl::expected<void, ErrorCode> ValidateIov(const iovec* iov, int iovcnt) {
    if (iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (!iov[i].iov_base && iov[i].iov_len > 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    return {};
}

ErrorCode ReadOpenError() {
    return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND
                           : ErrorCode::FILE_OPEN_FAIL;
}

}  // namespace

tl::expected<void, ErrorCode> PosixFsAdapter::Init(
    const std::string& mount_path) {
    mount_path_ = mount_path;
    std::error_code ec;
    std::filesystem::create_directories(mount_path_, ec);
    if (ec) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    use_odirect_ = PosixDfsODirectRequested();
    return {};
}

tl::expected<void, ErrorCode> PosixFsAdapter::Shutdown() { return {}; }

tl::expected<void, ErrorCode> PosixFsAdapter::DeleteFile(
    const std::string& path) {
    if (::unlink(path.c_str()) != 0) {
        if (errno == ENOENT)
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

tl::expected<bool, ErrorCode> PosixFsAdapter::FileExists(
    const std::string& path) {
    if (::access(path.c_str(), F_OK) == 0) return true;
    if (errno == ENOENT) return false;
    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
}

tl::expected<std::vector<std::string>, ErrorCode> PosixFsAdapter::ListFiles(
    const std::string& dir) {
    DIR* d = ::opendir(dir.c_str());
    if (!d) {
        if (errno == ENOENT)
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    std::vector<std::string> result;
    while (auto* entry = ::readdir(d)) {
        std::string name = entry->d_name;
        if (name == "." || name == "..") continue;
        if (entry->d_type == DT_DIR) continue;
        if (entry->d_type == DT_UNKNOWN) {
            struct stat st;
            if (::stat((dir + "/" + name).c_str(), &st) == 0 &&
                S_ISDIR(st.st_mode)) {
                continue;
            }
        }
        result.push_back(std::move(name));
    }
    ::closedir(d);
    return result;
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenFile(const std::string& path) {
    int fd = ::open(path.c_str(), OpenFlags(use_odirect_) | O_CREAT, 0644);
    if (fd < 0) {
        LogIfODirectUnsupported(path, use_odirect_);
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenExistingFile(
    const std::string& path) {
    int fd;
    do {
        fd = ::open(path.c_str(), OpenFlags(use_odirect_));
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        LogIfODirectUnsupported(path, use_odirect_);
        return tl::make_unexpected(ReadOpenError());
    }
    return fd;
}

tl::expected<void, ErrorCode> PosixFsAdapter::CloseFile(int fd) {
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    if (::close(fd) != 0) {
        return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    }
    return {};
}

tl::expected<void, ErrorCode> PosixFsAdapter::PreallocateFile(
    const std::string& path, uint64_t size) {
    int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);

    int rc = ::ftruncate(fd, static_cast<off_t>(size));
    int saved_errno = errno;
    ::close(fd);
    errno = saved_errno;
    if (rc != 0) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    return {};
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::WriteAt(int fd,
                                                        const iovec* iov,
                                                        int iovcnt,
                                                        int64_t offset) {
    if (fd < 0 || offset < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (iovcnt == 0) return size_t{0};

    ssize_t ret = RetryOnEintr(
        [&] { return ::pwritev(fd, iov, iovcnt, static_cast<off_t>(offset)); });
    if (ret < 0 && errno == EINVAL && use_odirect_) {
        ret = BouncedIo(fd, iov, iovcnt, offset, DefaultPosixDfsAlignment(),
                        /*write=*/true);
    }
    if (ret < 0) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    return static_cast<size_t>(ret);
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::ReadAt(int fd, iovec* iov,
                                                       int iovcnt,
                                                       int64_t offset) {
    if (fd < 0 || offset < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (iovcnt == 0) return size_t{0};

    ssize_t ret = RetryOnEintr(
        [&] { return ::preadv(fd, iov, iovcnt, static_cast<off_t>(offset)); });
    if (ret < 0 && errno == EINVAL && use_odirect_) {
        ret = BouncedIo(fd, iov, iovcnt, offset, DefaultPosixDfsAlignment(),
                        /*write=*/false);
    }
    if (ret < 0) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    return static_cast<size_t>(ret);
}

}  // namespace mooncake
