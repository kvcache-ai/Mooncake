#pragma once

#include <string>
#include <unordered_map>
#include <sys/uio.h>
#include <cstdio>
#include "types.h"
#include "mutex.h"
#include <atomic>
#include <mutex>
#include <thread>
#include <sys/file.h>
#ifdef USE_URING
#include <liburing.h>
#endif

namespace mooncake {
class FileLockRAII {
   public:
    enum class LockType { READ, WRITE };

    FileLockRAII(int fd, LockType type) : fd_(fd), locked_(false) {
        if (type == LockType::READ) {
            locked_ = (flock(fd_, LOCK_SH) == 0);
        } else {
            locked_ = (flock(fd_, LOCK_EX) == 0);
        }
    }

    ~FileLockRAII() {
        if (locked_) {
            flock(fd_, LOCK_UN);
        }
    }

    FileLockRAII(const FileLockRAII &) = delete;
    FileLockRAII &operator=(const FileLockRAII &) = delete;

    FileLockRAII(FileLockRAII &&other) noexcept
        : fd_(other.fd_), locked_(other.locked_) {
        other.locked_ = false;
    }

    bool is_locked() const { return locked_; }

   private:
    int fd_;
    bool locked_;
};

/**
 * @class LocalFile
 * @brief RAII wrapper for file operations with thread-safe locking support
 *
 * Provides thread-safe file I/O operations including read/write and vectorized
 * I/O. Implements proper resource management through RAII pattern.
 */
class StorageFile {
   public:
    StorageFile(const std::string &filename, int fd)
        : filename_(filename),
          fd_(fd),
          error_code_(ErrorCode::OK),
          is_locked_(false) {}
    /**
     * @brief Destructor
     * @note Automatically closes the file and releases resources
     */
    virtual tl::expected<void, ErrorCode> datasync() { return {}; }

    // Prevent destructor from unlinking the arena file on write failure.
    void SetDeleteOnWriteFail(bool v) { delete_on_write_fail_ = v; }

    virtual ~StorageFile() = default;

    /**
     * @brief Writes data from buffer to file
     * @param buffer Input buffer containing data to write
     * @param length Number of bytes to write
     * @return tl::expected<size_t, ErrorCode> containing number of bytes
     * written on success, or ErrorCode on failure
     * @note Thread-safe operation with write locking
     */
    virtual tl::expected<size_t, ErrorCode> write(const std::string &buffer,
                                                  size_t length) = 0;

    /**
     * @brief Writes data from buffer to file
     * @param data Input span containing data to write
     * @param length Number of bytes to write
     * @return tl::expected<size_t, ErrorCode> containing number of bytes
     * written on success, or ErrorCode on failure
     * @note Thread-safe operation with write locking
     */
    virtual tl::expected<size_t, ErrorCode> write(std::span<const char> data,
                                                  size_t length) = 0;

    /**
     * @brief Reads data from file into buffer
     * @param buffer Output buffer for read data
     * @param length Maximum number of bytes to read
     * @return tl::expected<size_t, ErrorCode> containing number of bytes read
     * on success, or ErrorCode on failure
     * @note Thread-safe operation with read locking
     */
    virtual tl::expected<size_t, ErrorCode> read(std::string &buffer,
                                                 size_t length) = 0;

    /**
     * @brief Scattered write at specified file offset
     * @param iov Array of I/O vectors
     * @param iovcnt Number of elements in iov array
     * @param offset File offset to write at
     * @return tl::expected<size_t, ErrorCode> containing total bytes written on
     * success, or ErrorCode on failure
     * @note Thread-safe operation with write locking
     */
    virtual tl::expected<size_t, ErrorCode> vector_write(const iovec *iov,
                                                         int iovcnt,
                                                         off_t offset) = 0;

    /**
     * @brief Scattered read from specified file offset
     * @param iov Array of I/O vectors
     * @param iovcnt Number of elements in iov array
     * @param offset File offset to read from
     * @return tl::expected<size_t, ErrorCode> containing total bytes read on
     * success, or ErrorCode on failure
     * @note Thread-safe operation with read locking
     */
    virtual tl::expected<size_t, ErrorCode> vector_read(const iovec *iov,
                                                        int iovcnt,
                                                        off_t offset) = 0;

    template <typename T>
    tl::expected<T, ErrorCode> make_error(ErrorCode code) {
        error_code_ = code;
        return tl::make_unexpected(code);
    }

    // errno of the first failed syscall; 0 for logical failures (e.g. EOF).
    int sys_errno() const { return sys_errno_; }

    /**
     * @brief file locking mechanism
     */
    FileLockRAII acquire_write_lock() {
        return FileLockRAII(fd_, FileLockRAII::LockType::WRITE);
    }

    FileLockRAII acquire_read_lock() {
        return FileLockRAII(fd_, FileLockRAII::LockType::READ);
    }

    const std::string &filename() const { return filename_; }

    /**
     * @brief Gets the current error code
     * @return Current error code
     */
    ErrorCode get_error_code() { return error_code_; }

   protected:
    void record_sys_errno(int err) {
        if (sys_errno_ == 0) sys_errno_ = err;
    }

    bool delete_on_write_fail_ = true;
    std::string filename_;
    int fd_;
    ErrorCode error_code_{ErrorCode::OK};
    int sys_errno_ = 0;
    std::atomic<bool> is_locked_{false};
};

class PosixFile : public StorageFile {
   public:
    PosixFile(const std::string &filename, int fd);

    tl::expected<void, ErrorCode> datasync() override;
    ~PosixFile() override;

    tl::expected<size_t, ErrorCode> write(const std::string &buffer,
                                          size_t length) override;
    tl::expected<size_t, ErrorCode> write(std::span<const char> data,
                                          size_t length) override;
    tl::expected<size_t, ErrorCode> read(std::string &buffer,
                                         size_t length) override;
    tl::expected<size_t, ErrorCode> vector_write(const iovec *iov, int iovcnt,
                                                 off_t offset) override;
    tl::expected<size_t, ErrorCode> vector_read(const iovec *iov, int iovcnt,
                                                off_t offset) override;
};

#ifdef USE_URING
/**
 * @class UringFile
 * @brief StorageFile backed by a thread-local io_uring ring.
 *
 * UringFile instances used by the same thread share one ring. Each thread
 * lazily creates its own ring, avoiding cross-thread submission locks and
 * per-file io_uring_queue_init / io_uring_queue_exit.
 */
class UringFile : public StorageFile {
   public:
    UringFile(const std::string &filename, int fd, unsigned queue_depth = 32,
              bool use_direct_io = false);
    ~UringFile() override;

    tl::expected<size_t, ErrorCode> write(const std::string &buffer,
                                          size_t length) override;
    tl::expected<size_t, ErrorCode> write(std::span<const char> data,
                                          size_t length) override;
    tl::expected<size_t, ErrorCode> read(std::string &buffer,
                                         size_t length) override;
    tl::expected<size_t, ErrorCode> vector_write(const iovec *iov, int iovcnt,
                                                 off_t offset) override;
    tl::expected<size_t, ErrorCode> vector_read(const iovec *iov, int iovcnt,
                                                off_t offset) override;

    // Zero-copy interface for O_DIRECT: caller must provide aligned buffer
    tl::expected<size_t, ErrorCode> read_aligned(void *buffer, size_t length,
                                                 off_t offset = 0);
    tl::expected<size_t, ErrorCode> write_aligned(const void *buffer,
                                                  size_t length,
                                                  off_t offset = 0);

    // Writes the concatenation of iov from offset 0 through small per-thread
    // aligned staging slots, overlapping the copy into each slot with the
    // device writes of the slots before it. The end is zero-padded to 4 KiB.
    // Returns the bytes written, padding included.
    tl::expected<size_t, ErrorCode> write_staged(const iovec *iov, int iovcnt);

    // Batch read: submit up to 32 independent reads at once (each at its own
    // offset) before waiting for completions, giving NVMe queue depth > 1.
    // Use in BatchLoadBucket instead of per-key read_aligned() loops.
    struct ReadDesc {
        void *buf;
        size_t len;
        off_t off;
        size_t bytes_read = 0;
        ErrorCode error = ErrorCode::OK;
        bool completed = false;
    };
    tl::expected<void, ErrorCode> batch_read(ReadDesc *descs, int cnt);

    // Sliding-window batch read across files: items may target different
    // UringFile instances of the calling thread, which share one ring. Keeps
    // up to 32 reads in flight and submits a new one as soon as one completes.
    // After the first failed read nothing more is submitted; the reads already
    // in flight are still completed, and every desc records its own result.
    struct BatchReadItem {
        UringFile *file;
        ReadDesc *desc;
    };
    static tl::expected<void, ErrorCode> batch_read_multi(BatchReadItem *items,
                                                          int cnt);

    // Flush data to stable storage via IORING_FSYNC_DATASYNC.
    // Must be called after write_aligned and before writing dependent metadata.
    tl::expected<void, ErrorCode> datasync() override;

    // Buffer registration — delegates to the shared ring (process-wide).
    // Static variant: no file instance needed. Must be called once from a
    // single thread before I/O threads begin. Other threads lazily pick up
    // the registration on their first I/O call via ensure_buf_registered().
    static bool register_global_buffer(void *buffer, size_t length);
    // Unpins the buffer: releases the shared registration and every I/O
    // thread's clone of it. Call after all I/O on the buffer has stopped and
    // before the buffer is freed.
    static void unregister_global_buffer();

    // Whether this process may create an io_uring; container seccomp
    // profiles commonly reject io_uring_setup even when the kernel allows it.
    static bool is_supported();

    bool register_buffer(void *buffer, size_t length);
    void unregister_buffer();
    bool is_buffer_registered() const;

   private:
    bool use_direct_io_;
    static constexpr size_t ALIGNMENT_ = 4096;

    // Lazily populated on the first O_DIRECT write (never touched on read-only
    // files) to distinguish extending writes from in-place preallocated writes.
    mutable std::once_flag write_meta_once_;
    mutable size_t device_single_sqe_max_ = 0;
    mutable std::atomic<int64_t> known_file_size_{-1};

    bool should_use_single_sqe(size_t length, off_t offset) const;
    void advance_known_file_size(off_t end_offset);

    /// After a failed ring call: keep the errno of its first failed CQE.
    void record_ring_errno();

    /// Allocate / free an O_DIRECT aligned bounce buffer.
    void *alloc_aligned_buffer(size_t size) const;
    void free_aligned_buffer(void *ptr) const;

    /// Return true if @p buf falls entirely within the shared registered
    /// buffer.
    bool in_registered_buffer(const void *buf, size_t len) const;
};
#endif  // USE_URING

}  // namespace mooncake
