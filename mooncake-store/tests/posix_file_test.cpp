#include <glog/logging.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sys/uio.h>
#include <string_view>
#include <thread>
#include <vector>
#include "file_interface.h"
#include "../src/iovec_cursor.h"
#include "../src/uring_submit.h"
#include "../src/uring_test_hooks.h"
#ifdef USE_URING
#include <liburing.h>
#endif

namespace mooncake {

class PosixFileTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("PosixFileTest");
        FLAGS_logtostderr = 1;

        // Create and open a test file
        test_filename = "test_file.txt";
        test_fd = open(test_filename.c_str(), O_CREAT | O_RDWR, 0644);
        ASSERT_GE(test_fd, 0) << "Failed to open test file";
    }

    void TearDown() override {
        google::ShutdownGoogleLogging();
        if (test_fd >= 0) {
            close(test_fd);
        }
        remove(test_filename.c_str());
    }

    std::string test_filename;
    int test_fd = -1;
};

// PosixFile continues a short pwritev/preadv on a copy of the caller's
// iovecs. A kernel cannot be made to stop at an arbitrary byte and then
// succeed, so where the continuation starts is tested on the helpers.
class IovecCursorTest : public ::testing::Test {
   protected:
    // iovecs over consecutive slices of `stream_`, one per length.
    std::vector<iovec> Slices(const std::vector<size_t>& lens) {
        size_t total = 0;
        for (size_t len : lens) total += len;
        stream_.resize(total);
        for (size_t i = 0; i < total; ++i)
            stream_[i] = static_cast<char>('!' + i % 89);
        std::vector<iovec> iovs;
        size_t at = 0;
        for (size_t len : lens) {
            iovs.push_back({stream_.data() + at, len});
            at += len;
        }
        return iovs;
    }

    // The bytes the remaining iovecs still describe, in order.
    static std::string Remaining(const std::vector<iovec>& iovs, size_t first) {
        std::string out;
        for (size_t i = first; i < iovs.size(); ++i)
            out.append(static_cast<const char*>(iovs[i].iov_base),
                       iovs[i].iov_len);
        return out;
    }

    char* At(size_t offset) { return stream_.data() + offset; }

    std::string stream_;
};

TEST_F(IovecCursorTest, StopInsideAnIovecResumesAtThatByte) {
    auto iovs = Slices({3000, 3000});
    size_t first = 0;
    ASSERT_TRUE(detail::SkipEmptyIovecs(iovs, first));
    detail::ConsumeIovecs(iovs, first, 4096);
    ASSERT_TRUE(detail::SkipEmptyIovecs(iovs, first));
    EXPECT_EQ(first, 1u);
    EXPECT_EQ(iovs[1].iov_base, At(4096));
    EXPECT_EQ(iovs[1].iov_len, 1904u);
    EXPECT_EQ(Remaining(iovs, first), stream_.substr(4096));
}

TEST_F(IovecCursorTest, StopAtAnIovecBoundaryResumesAtTheNextIovec) {
    auto iovs = Slices({3000, 3000});
    size_t first = 0;
    detail::ConsumeIovecs(iovs, first, 3000);
    EXPECT_EQ(first, 1u);
    EXPECT_EQ(iovs[0].iov_len, 0u);
    EXPECT_EQ(iovs[1].iov_base, At(3000));
    EXPECT_EQ(iovs[1].iov_len, 3000u);
    EXPECT_EQ(Remaining(iovs, first), stream_.substr(3000));
}

TEST_F(IovecCursorTest, StopAcrossSeveralBoundaries) {
    auto iovs = Slices({100, 200, 300, 400});
    size_t first = 0;
    detail::ConsumeIovecs(iovs, first, 350);
    EXPECT_EQ(first, 2u);
    EXPECT_EQ(iovs[2].iov_base, At(350));
    EXPECT_EQ(iovs[2].iov_len, 250u);
    EXPECT_EQ(iovs[3].iov_base, At(600));
    EXPECT_EQ(iovs[3].iov_len, 400u);
    EXPECT_EQ(Remaining(iovs, first), stream_.substr(350));

    detail::ConsumeIovecs(iovs, first, 650);
    EXPECT_EQ(first, 4u);
    EXPECT_FALSE(detail::SkipEmptyIovecs(iovs, first));
}

TEST_F(IovecCursorTest, ZeroLengthIovecsAreSkipped) {
    // Empty iovecs at the front, in the middle and at the end.
    auto iovs = Slices({0, 100, 0, 0, 200, 0});
    size_t first = 0;
    ASSERT_TRUE(detail::SkipEmptyIovecs(iovs, first));
    EXPECT_EQ(first, 1u);

    detail::ConsumeIovecs(iovs, first, 100);
    EXPECT_EQ(first, 2u);
    ASSERT_TRUE(detail::SkipEmptyIovecs(iovs, first));
    EXPECT_EQ(first, 4u);

    detail::ConsumeIovecs(iovs, first, 50);
    EXPECT_EQ(iovs[4].iov_base, At(150));
    EXPECT_EQ(iovs[4].iov_len, 150u);
    EXPECT_EQ(Remaining(iovs, first), stream_.substr(150));

    detail::ConsumeIovecs(iovs, first, 150);
    EXPECT_FALSE(detail::SkipEmptyIovecs(iovs, first));
    EXPECT_EQ(first, 6u);

    // ConsumeIovecs also steps over empty iovecs on its own.
    iovs = Slices({10, 0, 0, 20});
    first = 0;
    detail::ConsumeIovecs(iovs, first, 15);
    EXPECT_EQ(first, 3u);
    EXPECT_EQ(iovs[3].iov_base, At(15));
    EXPECT_EQ(iovs[3].iov_len, 15u);
}

// The same loop as PosixFile::vector_write, with a fake pwritev that moves
// at most `max_per_call` bytes: the destination must equal the stream for
// every short count, including stops inside, at and across iovec bounds.
TEST_F(IovecCursorTest, EveryShortCountCopiesTheStreamInOrder) {
    const std::vector<size_t> lens = {0, 3000, 0, 1096, 1, 0, 2903, 0};
    for (size_t max_per_call :
         {size_t{1}, size_t{7}, size_t{1095}, size_t{1096}, size_t{2999},
          size_t{3000}, size_t{3001}, size_t{4096}, size_t{7000}}) {
        auto iovs = Slices(lens);
        std::string dest(stream_.size(), '\0');
        size_t first = 0;
        size_t written = 0;
        while (detail::SkipEmptyIovecs(iovs, first)) {
            size_t moved = 0;
            for (size_t i = first; i < iovs.size() && moved < max_per_call;
                 ++i) {
                const size_t n =
                    std::min(iovs[i].iov_len, max_per_call - moved);
                std::memcpy(dest.data() + written + moved, iovs[i].iov_base, n);
                moved += n;
            }
            written += moved;
            detail::ConsumeIovecs(iovs, first, moved);
        }
        EXPECT_EQ(written, stream_.size()) << "max_per_call=" << max_per_call;
        EXPECT_EQ(dest, stream_) << "max_per_call=" << max_per_call;
    }
}

#ifdef USE_URING
TEST(UringSubmitTest, ContinuesAfterPositiveShortSubmit) {
    unsigned pending = 8;
    std::vector<unsigned> requested;
    std::array<int, 2> returns{3, 5};
    size_t call = 0;

    auto result = detail::submit_all_pending(
        [&] { return pending; },
        [&](unsigned requested_count) {
            requested.push_back(requested_count);
            int submitted = returns[call++];
            pending -= static_cast<unsigned>(submitted);
            return submitted;
        },
        [] {});

    EXPECT_EQ(result.error, 0);
    EXPECT_EQ(result.submitted, 8U);
    EXPECT_EQ(result.pending, 0U);
    EXPECT_EQ(requested, (std::vector<unsigned>{8, 5}));
}

TEST(UringSubmitTest, RetriesTransientSubmissionErrors) {
    unsigned pending = 4;
    std::array<int, 3> returns{-EINTR, -EAGAIN, 4};
    size_t call = 0;
    unsigned yields = 0;

    auto result = detail::submit_all_pending(
        [&] { return pending; },
        [&](unsigned) {
            int ret = returns[call++];
            if (ret > 0) pending -= static_cast<unsigned>(ret);
            return ret;
        },
        [&] { ++yields; });

    EXPECT_EQ(result.error, 0);
    EXPECT_EQ(result.submitted, 4U);
    EXPECT_EQ(result.pending, 0U);
    EXPECT_EQ(yields, 2U);
}

TEST(UringSubmitTest, StopsAfterBoundedNoProgress) {
    unsigned pending = 4;
    unsigned calls = 0;
    auto submit = [&](unsigned) {
        ++calls;
        return -ENOMEM;
    };

    auto result =
        detail::submit_all_pending([&] { return pending; }, submit, [] {}, 2);

    EXPECT_EQ(result.error, -ENOMEM);
    EXPECT_EQ(result.submitted, 0U);
    EXPECT_EQ(result.pending, pending);
    EXPECT_EQ(calls, 3U);
}
#endif

// Test basic file lifecycle
TEST_F(PosixFileTest, FileLifecycle) {
    PosixFile posix_file(test_filename, test_fd);
    EXPECT_EQ(posix_file.get_error_code(), ErrorCode::OK);
    // Destructor will close the file
}

// Test basic write operation
TEST_F(PosixFileTest, BasicWrite) {
    PosixFile posix_file(test_filename, test_fd);

    std::string test_data = "Test write data";
    auto result = posix_file.write(test_data, test_data.size());

    ASSERT_TRUE(result) << "Write failed with error: "
                        << toString(result.error());
    EXPECT_EQ(*result, test_data.size());
    EXPECT_EQ(posix_file.get_error_code(), ErrorCode::OK);
}

// Test basic read operation
TEST_F(PosixFileTest, BasicRead) {
    // Clear file content
    ASSERT_EQ(ftruncate(test_fd, 0), 0) << "Failed to truncate file";
    ASSERT_NE(lseek(test_fd, 0, SEEK_SET), -1) << "Seek failed";

    // Write test data
    const char* test_data = "Test read data";
    ssize_t written = write(test_fd, test_data, strlen(test_data));
    ASSERT_EQ(written, static_cast<ssize_t>(strlen(test_data)))
        << "Write failed";
    ASSERT_NE(lseek(test_fd, 0, SEEK_SET), -1) << "Seek failed";

    PosixFile posix_file(test_filename, test_fd);

    std::string buffer;
    auto result = posix_file.read(
        buffer, strlen(test_data));  // Read up to test_data bytes

    ASSERT_TRUE(result) << "Read failed with error: "
                        << toString(result.error());
    EXPECT_EQ(*result, strlen(test_data));
    EXPECT_EQ(buffer, test_data);
    EXPECT_EQ(posix_file.get_error_code(), ErrorCode::OK);
}

// Test vectorized write operation
TEST_F(PosixFileTest, VectorizedWrite) {
    PosixFile posix_file(test_filename, test_fd);

    std::string data1 = "First part ";
    std::string data2 = "Second part";

    iovec iov[2];
    iov[0].iov_base = const_cast<char*>(data1.data());
    iov[0].iov_len = data1.size();
    iov[1].iov_base = const_cast<char*>(data2.data());
    iov[1].iov_len = data2.size();

    auto result = posix_file.vector_write(iov, 2, 0);

    ASSERT_TRUE(result) << "Vector write failed with error: "
                        << toString(result.error());
    EXPECT_EQ(*result, data1.size() + data2.size());
    EXPECT_EQ(posix_file.get_error_code(), ErrorCode::OK);
}

// A write that cannot complete must fail, so that the PosixFile destructor
// removes the partial object instead of leaving it truncated on disk.
TEST_F(PosixFileTest, ShortVectorizedWriteRemovesPartialFile) {
#if defined(RLIMIT_FSIZE) && defined(SIGXFSZ)
    const std::string partial_filename =
        "short_vector_write_" + std::to_string(getpid()) + ".tmp";

    pid_t child = fork();
    ASSERT_GE(child, 0) << "Failed to fork short-write test";

    if (child == 0) {
        if (signal(SIGXFSZ, SIG_IGN) == SIG_ERR) _exit(10);

        const struct rlimit limit = {4096, 4096};
        if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(11);

        int fd =
            open(partial_filename.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
        if (fd < 0) _exit(12);

        std::string data(8192, 'x');
        {
            PosixFile posix_file(partial_filename, fd);
            iovec iov{data.data(), data.size()};
            auto result = posix_file.vector_write(&iov, 1, 0);
            if (result || result.error() != ErrorCode::FILE_WRITE_FAIL)
                _exit(13);
        }

        if (access(partial_filename.c_str(), F_OK) == 0) _exit(14);
        if (errno != ENOENT) _exit(15);
        _exit(0);
    }

    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    unlink(partial_filename.c_str());
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
#else
    GTEST_SKIP() << "RLIMIT_FSIZE/SIGXFSZ is unavailable on this platform";
#endif
}

// A failed syscall keeps its errno (the first one wins), so the disk fence
// can classify it; the ErrorCode alone cannot.
TEST_F(PosixFileTest, FailedSyscallKeepsFirstErrno) {
    int full_fd = open("/dev/full", O_RDWR);
    if (full_fd < 0) GTEST_SKIP() << "/dev/full is unavailable";
    {
        PosixFile full("/dev/full", full_fd);
        // A failed write would otherwise unlink the path on destruction.
        full.SetDeleteOnWriteFail(false);
        EXPECT_EQ(full.sys_errno(), 0);
        std::string data(4096, 'x');
        auto written = full.write(data, data.size());
        ASSERT_FALSE(written);
        EXPECT_EQ(written.error(), ErrorCode::FILE_WRITE_FAIL);
        EXPECT_EQ(full.sys_errno(), ENOSPC);

        iovec iov{data.data(), data.size()};
        ASSERT_FALSE(full.vector_write(&iov, 1, 0));
        EXPECT_EQ(full.sys_errno(), ENOSPC);
    }

    // preadv on a write-only descriptor fails with EBADF.
    int write_only_fd = open(test_filename.c_str(), O_WRONLY);
    ASSERT_GE(write_only_fd, 0);
    PosixFile write_only(test_filename, write_only_fd);
    char buf[16];
    iovec iov{buf, sizeof(buf)};
    auto read = write_only.vector_read(&iov, 1, 0);
    ASSERT_FALSE(read);
    EXPECT_EQ(read.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(write_only.sys_errno(), EBADF);
}

// A short read is a logical failure: no syscall failed, so errno stays 0.
TEST_F(PosixFileTest, ShortReadHasNoErrno) {
    PosixFile posix_file(test_filename, test_fd);
    test_fd = -1;  // owned by posix_file now
    std::string buffer;
    auto read = posix_file.read(buffer, 64);  // the file is empty
    ASSERT_FALSE(read);
    EXPECT_EQ(read.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(posix_file.sys_errno(), 0);
}

#if defined(RLIMIT_FSIZE) && defined(SIGXFSZ)
// Runs `body` in a child whose file size limit is `limit_bytes`. With SIGXFSZ
// ignored, a write that crosses the limit is short, and the next write at the
// limit fails with EFBIG: a short write followed by the real error.
static int RunWithFileSizeLimit(rlim_t limit_bytes,
                                const std::function<int()>& body) {
    pid_t child = fork();
    if (child < 0) return -1;
    if (child == 0) {
        if (signal(SIGXFSZ, SIG_IGN) == SIG_ERR) _exit(100);
        const struct rlimit limit = {limit_bytes, limit_bytes};
        if (setrlimit(RLIMIT_FSIZE, &limit) != 0) _exit(101);
        _exit(body());
    }
    int status = 0;
    if (waitpid(child, &status, 0) != child || !WIFEXITED(status)) return -1;
    return WEXITSTATUS(status);
}
#endif

// A short pwritev is continued, so the caller sees the errno of the call that
// really failed (EFBIG here, EIO on a dying disk) instead of a bare failure.
TEST_F(PosixFileTest, ShortVectorWriteContinuesToTheRealErrno) {
#if defined(RLIMIT_FSIZE) && defined(SIGXFSZ)
    const std::string path =
        "short_write_errno_" + std::to_string(getpid()) + ".tmp";
    int rc = RunWithFileSizeLimit(4096, [&]() -> int {
        int fd = open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
        if (fd < 0) return 10;
        PosixFile file(path, fd);
        std::string data(8192, 'x');
        iovec iov{data.data(), data.size()};
        auto result = file.vector_write(&iov, 1, 0);
        if (result) return 11;
        if (result.error() != ErrorCode::FILE_WRITE_FAIL) return 12;
        if (file.sys_errno() != EFBIG) return 13;
        return 0;
    });
    unlink(path.c_str());
    EXPECT_EQ(rc, 0) << "11: write succeeded, 12: wrong ErrorCode, "
                        "13: errno is not EFBIG";
#else
    GTEST_SKIP() << "RLIMIT_FSIZE/SIGXFSZ is unavailable on this platform";
#endif
}

// The first pwritev stops inside the second iovec, at the file size limit,
// and the continuation fails there with EFBIG. The caller sees that errno, its
// iovecs are not modified, and the bytes before the stop are on disk. (The
// continuation writes nothing here; where it resumes is tested by
// IovecCursorTest.)
TEST_F(PosixFileTest, ShortVectorWriteInsideSecondIovecKeepsTheRealErrno) {
#if defined(RLIMIT_FSIZE) && defined(SIGXFSZ)
    const std::string path =
        "short_write_iov_" + std::to_string(getpid()) + ".tmp";
    int rc = RunWithFileSizeLimit(4096, [&]() -> int {
        int fd = open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
        if (fd < 0) return 10;
        PosixFile file(path, fd);
        file.SetDeleteOnWriteFail(false);  // keep the bytes for the check
        std::string a(3000, 'a');
        std::string b(3000, 'b');
        iovec iov[2] = {{a.data(), a.size()}, {b.data(), b.size()}};
        auto result = file.vector_write(iov, 2, 0);
        if (result) return 11;
        if (file.sys_errno() != EFBIG) return 12;
        // The caller's iovecs are not modified.
        if (iov[0].iov_base != a.data() || iov[0].iov_len != a.size() ||
            iov[1].iov_base != b.data() || iov[1].iov_len != b.size())
            return 13;
        return 0;
    });
    EXPECT_EQ(rc, 0) << "11: write succeeded, 12: errno is not EFBIG, "
                        "13: caller's iovecs changed";

    // 3000 'a' then the first 1096 bytes of the second iovec.
    std::string on_disk;
    {
        int fd = open(path.c_str(), O_RDONLY);
        ASSERT_GE(fd, 0);
        char buf[8192];
        ssize_t n = pread(fd, buf, sizeof(buf), 0);
        close(fd);
        ASSERT_GE(n, 0);
        on_disk.assign(buf, static_cast<size_t>(n));
    }
    unlink(path.c_str());
    EXPECT_EQ(on_disk, std::string(3000, 'a') + std::string(1096, 'b'));
#else
    GTEST_SKIP() << "RLIMIT_FSIZE/SIGXFSZ is unavailable on this platform";
#endif
}

// vector_read returns fewer bytes than asked only at EOF. A short preadv
// before EOF is continued, so the caller sees the errno of the call that
// really failed: here the second iovec is an inaccessible page, the kernel
// fills the first iovec and returns that short count, and the continuation
// fails with EFAULT (on a disk, a bad block gives a short read, then EIO).
TEST_F(PosixFileTest, VectorReadIsShortOnlyAtEof) {
    const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    std::string content(2 * page, '\0');
    for (size_t i = 0; i < content.size(); ++i)
        content[i] = static_cast<char>('0' + i % 75);
    ASSERT_EQ(pwrite(test_fd, content.data(), content.size(), 0),
              static_cast<ssize_t>(content.size()));
    PosixFile file(test_filename, test_fd);
    test_fd = -1;  // owned by file now

    // EOF inside the third iovec: the short count, no error, iovecs in order.
    char c1[30], c2[30], c3[30];
    iovec eof_iov[3] = {{c1, 30}, {c2, 30}, {c3, 30}};
    auto at_eof = file.vector_read(eof_iov, 3, content.size() - 50);
    ASSERT_TRUE(at_eof);
    EXPECT_EQ(*at_eof, 50u);
    EXPECT_EQ(std::string(c1, 30) + std::string(c2, 20),
              content.substr(content.size() - 50));
    EXPECT_EQ(file.sys_errno(), 0);

    // Short before EOF: continued, and the continuation's errno is kept.
    void* mem = mmap(nullptr, 2 * page, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mem, MAP_FAILED);
    char* base = static_cast<char*>(mem);
    ASSERT_EQ(mprotect(base + page, page, PROT_NONE), 0);
    iovec iov[2] = {{base, page}, {base + page, page}};
    auto result = file.vector_read(iov, 2, 0);
    EXPECT_FALSE(result);
    EXPECT_EQ(file.sys_errno(), EFAULT);
    EXPECT_EQ(std::string(base, page), content.substr(0, page));
    munmap(mem, 2 * page);
}

// Test vectorized read operation
TEST_F(PosixFileTest, VectorizedRead) {
    // Clear file content
    ASSERT_EQ(ftruncate(test_fd, 0), 0) << "Failed to truncate file";
    ASSERT_NE(lseek(test_fd, 0, SEEK_SET), -1) << "Seek failed";

    // Write test data
    const char* test_data = "Vectorized read test data";
    ssize_t written = write(test_fd, test_data, strlen(test_data));
    ASSERT_EQ(written, static_cast<ssize_t>(strlen(test_data)))
        << "Write failed";
    ASSERT_NE(lseek(test_fd, 0, SEEK_SET), -1) << "Seek failed";

    PosixFile posix_file(test_filename, test_fd);

    char buf1[11] = {0};  // "Vectorized" + null
    char buf2[16] = {0};  // " read test data" + null

    iovec iov[2];
    iov[0].iov_base = buf1;
    iov[0].iov_len = 10;  // Exact length of "Vectorized"
    iov[1].iov_base = buf2;
    iov[1].iov_len = 15;  // Exact length of " read test data"

    auto result = posix_file.vector_read(iov, 2, 0);

    ASSERT_TRUE(result) << "Vector read failed with error: "
                        << toString(result.error());
    EXPECT_EQ(*result, strlen(test_data));
    EXPECT_STREQ(buf1, "Vectorized");
    EXPECT_STREQ(buf2, " read test data");
    EXPECT_EQ(posix_file.get_error_code(), ErrorCode::OK);
}

// Test error cases
TEST_F(PosixFileTest, ErrorCases) {
    // Test invalid file descriptor
    PosixFile posix_file("invalid.txt", -1);
    EXPECT_EQ(posix_file.get_error_code(), ErrorCode::FILE_INVALID_HANDLE);

    // Test write to invalid file
    std::string test_data = "test";
    auto write_result = posix_file.write(test_data, test_data.size());
    EXPECT_FALSE(write_result);
    EXPECT_EQ(write_result.error(), ErrorCode::FILE_NOT_FOUND);

    // Test read from invalid file
    std::string buffer;
    auto read_result = posix_file.read(buffer, test_data.size());
    EXPECT_FALSE(read_result);
    EXPECT_EQ(read_result.error(), ErrorCode::FILE_NOT_FOUND);
}

// Test file locking
TEST_F(PosixFileTest, FileLocking) {
    PosixFile posix_file(test_filename, test_fd);

    {
        // Acquire write lock
        auto lock = posix_file.acquire_write_lock();
        EXPECT_TRUE(lock.is_locked());

        // Try to read while locked
        std::string buffer;
        auto result = posix_file.read(buffer, 10);
        EXPECT_FALSE(result);
    }

    {
        // Acquire read lock
        auto lock = posix_file.acquire_read_lock();
        EXPECT_TRUE(lock.is_locked());
    }
}

#ifdef USE_URING
TEST_F(PosixFileTest, UringBatchReadReportsPerRequestResultsAcrossQueueDepth) {
    constexpr size_t kBlockSize = 128;
    constexpr int kRequestCount = 40;
    std::vector<std::array<char, kBlockSize>> expected(kRequestCount);
    for (int i = 0; i < kRequestCount; ++i) {
        expected[i].fill(static_cast<char>('A' + i % 26));
        ASSERT_EQ(pwrite(test_fd, expected[i].data(), expected[i].size(),
                         static_cast<off_t>(i * kBlockSize)),
                  static_cast<ssize_t>(expected[i].size()));
    }

    int uring_fd = dup(test_fd);
    ASSERT_GE(uring_fd, 0);
    UringFile uring_file(test_filename, uring_fd, 32, false);
    std::vector<std::array<char, kBlockSize>> actual(kRequestCount);
    std::vector<UringFile::ReadDesc> descs;
    descs.reserve(kRequestCount);
    for (int i = 0; i < kRequestCount; ++i) {
        descs.push_back(
            UringFile::ReadDesc{actual[i].data(), actual[i].size(),
                                static_cast<off_t>(i * kBlockSize)});
    }

    auto result = uring_file.batch_read(descs.data(), descs.size());
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    for (int i = 0; i < kRequestCount; ++i) {
        EXPECT_TRUE(descs[i].completed);
        EXPECT_EQ(descs[i].error, ErrorCode::OK);
        EXPECT_EQ(descs[i].bytes_read, kBlockSize);
        EXPECT_EQ(actual[i], expected[i]);
    }
}

// Sliding-window batch read across files: reads from two files are
// interleaved and outnumber the 32-entry ring; every desc must get its data.
TEST_F(PosixFileTest, UringBatchReadMultiAcrossFiles) {
    constexpr size_t kBlock = 64;
    constexpr int kPerFile = 100;  // 200 reads in total, well above 32
    const std::string other = "test_file_b.txt";
    int fd_b = open(other.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
    ASSERT_GE(fd_b, 0);
    for (int i = 0; i < kPerFile; ++i) {
        std::array<char, kBlock> a, b;
        a.fill(static_cast<char>('A' + i % 26));
        b.fill(static_cast<char>('a' + i % 26));
        ASSERT_EQ(pwrite(test_fd, a.data(), kBlock, i * kBlock),
                  static_cast<ssize_t>(kBlock));
        ASSERT_EQ(pwrite(fd_b, b.data(), kBlock, i * kBlock),
                  static_cast<ssize_t>(kBlock));
    }

    UringFile file_a(test_filename, dup(test_fd), 32, false);
    UringFile file_b(other, dup(fd_b), 32, false);
    std::vector<std::array<char, kBlock>> out(2 * kPerFile);
    std::vector<UringFile::ReadDesc> descs(2 * kPerFile);
    std::vector<UringFile::BatchReadItem> items(2 * kPerFile);
    for (int i = 0; i < 2 * kPerFile; ++i) {
        descs[i] = UringFile::ReadDesc{out[i].data(), kBlock,
                                       static_cast<off_t>((i / 2) * kBlock)};
        items[i] =
            UringFile::BatchReadItem{i % 2 ? &file_b : &file_a, &descs[i]};
    }
    auto result = UringFile::batch_read_multi(items.data(),
                                              static_cast<int>(items.size()));
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    for (int i = 0; i < 2 * kPerFile; ++i) {
        char expect = static_cast<char>((i % 2 ? 'a' : 'A') + (i / 2) % 26);
        EXPECT_TRUE(descs[i].completed);
        EXPECT_EQ(descs[i].bytes_read, kBlock);
        EXPECT_EQ(out[i][0], expect) << "desc " << i;
        EXPECT_EQ(out[i][kBlock - 1], expect) << "desc " << i;
    }
    close(fd_b);
    remove(other.c_str());
}

// After the first failed read the window is not refilled. The caller discards
// the whole batch, so the reads that have not been submitted yet must stay
// untouched instead of being issued to the device.
TEST_F(PosixFileTest, UringBatchReadMultiStopsAfterFirstError) {
    constexpr size_t kBlock = 64;
    constexpr int kReads = 400;  // far more than the 32-entry window
    for (int i = 0; i < kReads; ++i) {
        std::array<char, kBlock> block;
        block.fill(static_cast<char>('A' + i % 26));
        ASSERT_EQ(pwrite(test_fd, block.data(), kBlock, i * kBlock),
                  static_cast<ssize_t>(kBlock));
    }

    // Reads on a write-only descriptor fail with EBADF.
    int write_only_fd = open(test_filename.c_str(), O_WRONLY);
    ASSERT_GE(write_only_fd, 0);
    int valid_fd = dup(test_fd);
    ASSERT_GE(valid_fd, 0);
    UringFile write_only(test_filename, write_only_fd, 32, false);
    UringFile valid(test_filename, valid_fd, 32, false);

    std::vector<std::array<char, kBlock>> out(kReads);
    std::vector<UringFile::ReadDesc> descs(kReads);
    std::vector<UringFile::BatchReadItem> items(kReads);
    for (int i = 0; i < kReads; ++i) {
        descs[i] = UringFile::ReadDesc{out[i].data(), kBlock,
                                       static_cast<off_t>(i * kBlock)};
        items[i] =
            UringFile::BatchReadItem{i == 0 ? &write_only : &valid, &descs[i]};
    }

    auto result = UringFile::batch_read_multi(items.data(),
                                              static_cast<int>(items.size()));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(descs[0].error, ErrorCode::FILE_READ_FAIL);
    // Only the file of the failed read keeps the errno.
    EXPECT_EQ(write_only.sys_errno(), EBADF);
    EXPECT_EQ(valid.sys_errno(), 0);

    int completed = 0;
    for (const auto& desc : descs) completed += desc.completed ? 1 : 0;
    EXPECT_LT(completed, kReads);
    EXPECT_FALSE(descs.back().completed);
}

// Whether this liburing and kernel can clone a registered buffer table onto
// another ring, which is how UringFile shares its fixed buffer. Without it
// (liburing < 2.9 or kernel < 6.13) UringFile uses unfixed I/O by design.
static bool uringCanCloneBuffers() {
#if defined(IO_URING_VERSION_MAJOR) && \
    (IO_URING_VERSION_MAJOR > 2 ||     \
     (IO_URING_VERSION_MAJOR == 2 && IO_URING_VERSION_MINOR >= 9))
    struct io_uring src{}, dst{};
    if (io_uring_queue_init(1, &src, 0) < 0) return false;
    if (io_uring_queue_init(1, &dst, 0) < 0) {
        io_uring_queue_exit(&src);
        return false;
    }
    alignas(4096) static char page[4096];
    struct iovec iov{page, sizeof(page)};
    bool ok = io_uring_register_buffers(&src, &iov, 1) == 0 &&
              io_uring_clone_buffers(&dst, &src) == 0;
    io_uring_queue_exit(&dst);
    io_uring_queue_exit(&src);
    return ok;
#else
    return false;
#endif
}

// Pages this process has pinned, in KiB (VmPin). io_uring charges the
// fixed buffers it pins here unless the process has CAP_IPC_LOCK.
static long pinnedKib() {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        if (line.rfind("VmPin:", 0) == 0) return std::stol(line.substr(6));
    }
    return -1;
}

// A buffer larger than the kernel's 1 GiB cap on one fixed buffer, with
// three blocks of the test file: X, Y, Z.
class UringLargeBuffer {
   public:
    static constexpr size_t kGiB = 1ULL << 30;
    static constexpr size_t kLen = kGiB + (16ULL << 20);
    static constexpr size_t kBlock = 4096;

    bool allocate() {
        void* raw = nullptr;
        if (posix_memalign(&raw, kBlock, kLen) != 0) return false;
        owner_.reset(raw);
        memset(raw, 0, kLen);
        return true;
    }
    char* base() const { return static_cast<char*>(owner_.get()); }

    static bool memlockTooSmall() {
        struct rlimit rl{};
        return geteuid() != 0 && getrlimit(RLIMIT_MEMLOCK, &rl) == 0 &&
               rl.rlim_cur != RLIM_INFINITY && rl.rlim_cur < kLen;
    }

    // Reads into the first piece, the second piece, and across the piece
    // boundary, from this thread and from another one.
    static void expectReads(int test_fd, const std::string& test_filename,
                            char* base) {
        const char fill[3] = {'X', 'Y', 'Z'};
        for (int i = 0; i < 3; ++i) {
            std::vector<char> block(kBlock, fill[i]);
            ASSERT_EQ(pwrite(test_fd, block.data(), kBlock,
                             static_cast<off_t>(i * kBlock)),
                      static_cast<ssize_t>(kBlock));
        }
        int uring_fd = dup(test_fd);
        ASSERT_GE(uring_fd, 0);
        UringFile uring_file(test_filename, uring_fd, 32, false);
        // One read in piece 0, one in piece 1, one across the boundary.
        std::array<UringFile::ReadDesc, 3> descs{
            UringFile::ReadDesc{base + kBlock, kBlock, 0},
            UringFile::ReadDesc{base + kGiB + kBlock, kBlock, kBlock},
            UringFile::ReadDesc{base + kGiB - kBlock / 2, kBlock, 2 * kBlock}};
        auto result = uring_file.batch_read(descs.data(), descs.size());
        ASSERT_TRUE(result.has_value()) << toString(result.error());
        for (int i = 0; i < 3; ++i) {
            EXPECT_EQ(descs[i].error, ErrorCode::OK);
            EXPECT_EQ(descs[i].bytes_read, kBlock);
            const char* got = static_cast<const char*>(descs[i].buf);
            EXPECT_EQ(std::count(got, got + kBlock, fill[i]),
                      static_cast<std::ptrdiff_t>(kBlock))
                << "read " << i;
        }

        memset(base + kGiB + kBlock, 0, kBlock);
        bool other_ok = false;
        std::thread reader([&] {
            UringFile::ReadDesc d{base + kGiB + kBlock, kBlock, kBlock};
            auto r = uring_file.batch_read(&d, 1);
            other_ok =
                r.has_value() && d.error == ErrorCode::OK &&
                d.bytes_read == kBlock &&
                std::count(base + kGiB + kBlock, base + kGiB + 2 * kBlock,
                           fill[1]) == static_cast<std::ptrdiff_t>(kBlock);
        });
        reader.join();
        EXPECT_TRUE(other_ok);
    }

   private:
    std::unique_ptr<void, decltype(&free)> owner_{nullptr, free};
};

// The kernel caps one fixed buffer at 1 GiB; a larger global buffer is
// registered in pieces, and another thread's ring clones the registration
// instead of pinning the buffer again.
TEST_F(PosixFileTest, UringRegistersGlobalBufferLargerThanOneGiB) {
    if (!uringCanCloneBuffers()) {
        GTEST_SKIP() << "io_uring cannot clone buffers here; covered by "
                        "UringReadsUnfixedWithoutBufferClone";
    }
    if (UringLargeBuffer::memlockTooSmall()) {
        GTEST_SKIP() << "RLIMIT_MEMLOCK too small to pin "
                     << UringLargeBuffer::kLen << " bytes";
    }
    UringLargeBuffer buffer;
    ASSERT_TRUE(buffer.allocate());
    ASSERT_TRUE(UringFile::register_global_buffer(buffer.base(),
                                                  UringLargeBuffer::kLen));
    UringLargeBuffer::expectReads(test_fd, test_filename, buffer.base());
    UringFile::unregister_global_buffer();
}

// Where buffers cannot be cloned, registration reports failure and every read
// falls back to unfixed I/O. On hosts that can clone, no buffer is registered,
// which takes the same unfixed path.
TEST_F(PosixFileTest, UringReadsUnfixedWithoutBufferClone) {
    UringLargeBuffer buffer;
    ASSERT_TRUE(buffer.allocate());
    const bool can_clone = uringCanCloneBuffers();
    if (!can_clone) {
        const long pinned_before = pinnedKib();
        // The second attempt runs on a ring whose clone already failed.
        for (int attempt = 0; attempt < 2; ++attempt) {
            EXPECT_FALSE(UringFile::register_global_buffer(
                buffer.base(), UringLargeBuffer::kLen));
            // The failed registration must not keep the buffer pinned.
            EXPECT_LE(pinnedKib(), pinned_before) << "attempt " << attempt;
        }
    }
    UringLargeBuffer::expectReads(test_fd, test_filename, buffer.base());
    if (!can_clone) UringFile::unregister_global_buffer();
}

// Runs tasks on one long-lived thread, whose thread-local ring keeps its
// clone of the fixed buffer between tasks, like an RPC or offload worker that
// outlives the storage which registered the buffer.
class RingWorker {
   public:
    RingWorker() : thread_([this] { loop(); }) {}
    ~RingWorker() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        thread_.join();
    }

    void run(std::function<void()> fn) {
        std::unique_lock<std::mutex> lock(mu_);
        task_ = std::move(fn);
        cv_.notify_all();
        cv_.wait(lock, [this] { return !task_; });
    }

   private:
    void loop() {
        std::unique_lock<std::mutex> lock(mu_);
        while (true) {
            cv_.wait(lock, [this] { return stop_ || task_; });
            if (stop_) return;
            task_();
            task_ = nullptr;
            cv_.notify_all();
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    std::function<void()> task_;
    bool stop_ = false;
    std::thread thread_;
};

// An anonymous mapping that can be replaced in place by fresh pages, the way
// a freed staging buffer's address is reused by the next allocation.
class UringRemappableBuffer {
   public:
    static constexpr size_t kLen = 64ULL << 20;
    static constexpr size_t kBlock = 4096;

    ~UringRemappableBuffer() {
        if (base_) munmap(base_, kLen);
    }
    bool map() {
        void* p = mmap(nullptr, kLen, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) return false;
        base_ = static_cast<char*>(p);
        return true;
    }
    bool remap() {
        return mmap(base_, kLen, PROT_READ | PROT_WRITE,
                    MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1,
                    0) == static_cast<void*>(base_);
    }
    char* base() const { return base_; }

    static bool memlockTooSmall() {
        struct rlimit rl{};
        return geteuid() != 0 && getrlimit(RLIMIT_MEMLOCK, &rl) == 0 &&
               rl.rlim_cur != RLIM_INFINITY && rl.rlim_cur < kLen;
    }

   private:
    char* base_ = nullptr;
};

// Reads block `index` of the file into `dst` through io_uring and returns
// whether every byte equals `fill`. `fixed` reports whether the calling
// thread's ring held the fixed buffer during the read.
static bool uringReadBlock(int test_fd, const std::string& test_filename,
                           char* dst, int index, char fill, bool* fixed) {
    constexpr size_t kBlock = UringRemappableBuffer::kBlock;
    int uring_fd = dup(test_fd);
    if (uring_fd < 0) return false;
    UringFile uring_file(test_filename, uring_fd, 32, false);
    UringFile::ReadDesc desc{dst, kBlock, static_cast<off_t>(index * kBlock)};
    auto result = uring_file.batch_read(&desc, 1);
    if (fixed) *fixed = uring_file.is_buffer_registered();
    return result.has_value() && desc.error == ErrorCode::OK &&
           desc.bytes_read == kBlock &&
           std::count(dst, dst + kBlock, fill) ==
               static_cast<std::ptrdiff_t>(kBlock);
}

static void writeBlocks(int test_fd, const std::string& fills) {
    constexpr size_t kBlock = UringRemappableBuffer::kBlock;
    for (size_t i = 0; i < fills.size(); ++i) {
        std::vector<char> block(kBlock, fills[i]);
        ASSERT_EQ(pwrite(test_fd, block.data(), kBlock,
                         static_cast<off_t>(i * kBlock)),
                  static_cast<ssize_t>(kBlock));
    }
}

// Unregistering the global buffer unpins it even while an I/O thread that
// cloned the registration is still alive, so the owner can free it.
TEST_F(PosixFileTest, UringUnregisterUnpinsClonesOfLiveThreads) {
    if (!uringCanCloneBuffers()) {
        GTEST_SKIP() << "io_uring cannot clone buffers here";
    }
    if (UringRemappableBuffer::memlockTooSmall()) {
        GTEST_SKIP() << "RLIMIT_MEMLOCK too small to pin "
                     << UringRemappableBuffer::kLen << " bytes";
    }
    writeBlocks(test_fd, "A");
    UringRemappableBuffer buffer;
    ASSERT_TRUE(buffer.map());
    const long pinned_before = pinnedKib();
    ASSERT_TRUE(UringFile::register_global_buffer(buffer.base(),
                                                  UringRemappableBuffer::kLen));
    EXPECT_GT(pinnedKib(), pinned_before);

    RingWorker worker;
    bool ok = false, fixed = false;
    worker.run([&] {
        ok = uringReadBlock(test_fd, test_filename, buffer.base(), 0, 'A',
                            &fixed);
    });
    EXPECT_TRUE(ok);
    EXPECT_TRUE(fixed) << "the worker's ring should have cloned the buffer";

    UringFile::unregister_global_buffer();
    EXPECT_LE(pinnedKib(), pinned_before)
        << "the live worker's clone must not keep the buffer pinned";

    // The worker keeps working, now with unfixed I/O.
    memset(buffer.base(), 0, UringRemappableBuffer::kBlock);
    worker.run([&] {
        ok = uringReadBlock(test_fd, test_filename, buffer.base(), 0, 'A',
                            &fixed);
    });
    EXPECT_TRUE(ok);
    EXPECT_FALSE(fixed);
}

// A thread that cloned an earlier registration must not read into that
// registration's pages once a new buffer is registered at the same address.
TEST_F(PosixFileTest, UringReregistrationAtSameAddressReachesNewPages) {
    if (!uringCanCloneBuffers()) {
        GTEST_SKIP() << "io_uring cannot clone buffers here";
    }
    if (UringRemappableBuffer::memlockTooSmall()) {
        GTEST_SKIP() << "RLIMIT_MEMLOCK too small to pin "
                     << UringRemappableBuffer::kLen << " bytes";
    }
    writeBlocks(test_fd, "AB");
    UringRemappableBuffer buffer;
    ASSERT_TRUE(buffer.map());
    char* base = buffer.base();
    ASSERT_TRUE(
        UringFile::register_global_buffer(base, UringRemappableBuffer::kLen));

    RingWorker worker;
    bool ok = false, fixed = false;
    worker.run([&] {
        ok = uringReadBlock(test_fd, test_filename, base, 0, 'A', &fixed);
    });
    ASSERT_TRUE(ok);
    ASSERT_TRUE(fixed);

    // Free the buffer and allocate fresh pages at the same address.
    UringFile::unregister_global_buffer();
    ASSERT_TRUE(buffer.remap());
    ASSERT_TRUE(
        UringFile::register_global_buffer(base, UringRemappableBuffer::kLen));

    char* dst = base + UringRemappableBuffer::kBlock;
    worker.run([&] {
        ok = uringReadBlock(test_fd, test_filename, dst, 1, 'B', &fixed);
    });
    EXPECT_TRUE(ok) << "the read must land in the new pages";
    EXPECT_TRUE(fixed) << "the worker should re-clone the new registration";
    UringFile::unregister_global_buffer();
}

// A ring replaced by I/O error recovery must clone the current registration
// again, not stay on unfixed I/O because the old ring already tried it.
TEST_F(PosixFileTest, UringResetRingReclonesTheRegistration) {
    if (!uringCanCloneBuffers()) {
        GTEST_SKIP() << "io_uring cannot clone buffers here";
    }
    if (UringRemappableBuffer::memlockTooSmall()) {
        GTEST_SKIP() << "RLIMIT_MEMLOCK too small to pin "
                     << UringRemappableBuffer::kLen << " bytes";
    }
    writeBlocks(test_fd, "AB");
    UringRemappableBuffer buffer;
    ASSERT_TRUE(buffer.map());
    ASSERT_TRUE(UringFile::register_global_buffer(buffer.base(),
                                                  UringRemappableBuffer::kLen));

    RingWorker worker;
    bool ok = false, fixed = false;
    worker.run([&] {
        ok = uringReadBlock(test_fd, test_filename, buffer.base(), 0, 'A',
                            &fixed);
    });
    ASSERT_TRUE(ok);
    ASSERT_TRUE(fixed);

    worker.run([&] {
        uring_testing::reset_thread_ring();
        ok = uringReadBlock(test_fd, test_filename,
                            buffer.base() + UringRemappableBuffer::kBlock, 1,
                            'B', &fixed);
    });
    EXPECT_TRUE(ok);
    EXPECT_TRUE(fixed) << "the replacement ring should clone the buffer again";
    UringFile::unregister_global_buffer();
}

// An unregister that races with a thread exiting must not return while that
// thread's clone still pins the buffer. The hook holds the exiting ring at the
// point where a concurrent unregister can reach it.
TEST_F(PosixFileTest, UringUnregisterWaitsForAnExitingThreadsClone) {
    if (!uringCanCloneBuffers()) {
        GTEST_SKIP() << "io_uring cannot clone buffers here";
    }
    if (UringRemappableBuffer::memlockTooSmall()) {
        GTEST_SKIP() << "RLIMIT_MEMLOCK too small to pin "
                     << UringRemappableBuffer::kLen << " bytes";
    }
    writeBlocks(test_fd, "A");
    UringRemappableBuffer buffer;
    ASSERT_TRUE(buffer.map());
    const long pinned_before = pinnedKib();
    ASSERT_TRUE(UringFile::register_global_buffer(buffer.base(),
                                                  UringRemappableBuffer::kLen));

    std::atomic<bool> exiting{false};
    std::atomic<bool> hooked{false};
    uring_testing::set_ring_exit_hook([&] {
        if (hooked.exchange(true)) return;
        exiting = true;
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    });
    bool ok = false, fixed = false;
    std::thread reader([&] {
        ok = uringReadBlock(test_fd, test_filename, buffer.base(), 0, 'A',
                            &fixed);
    });
    while (!exiting) std::this_thread::yield();
    UringFile::unregister_global_buffer();
    const long pinned_after = pinnedKib();
    reader.join();
    uring_testing::set_ring_exit_hook(nullptr);

    EXPECT_TRUE(ok);
    EXPECT_TRUE(fixed);
    EXPECT_LE(pinned_after, pinned_before)
        << "unregister returned while the exiting thread's clone was pinned";
}

TEST_F(PosixFileTest, UringBatchReadReportsShortReadPerRequest) {
    constexpr std::string_view data = "abcdef";
    ASSERT_EQ(pwrite(test_fd, data.data(), data.size(), 0),
              static_cast<ssize_t>(data.size()));

    int uring_fd = dup(test_fd);
    ASSERT_GE(uring_fd, 0);
    UringFile uring_file(test_filename, uring_fd, 32, false);
    std::array<char, 3> complete{};
    std::array<char, 8> short_read{};
    std::array<UringFile::ReadDesc, 2> descs{
        UringFile::ReadDesc{complete.data(), complete.size(), 0},
        UringFile::ReadDesc{short_read.data(), short_read.size(), 4}};

    auto result = uring_file.batch_read(descs.data(), descs.size());
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    EXPECT_TRUE(descs[0].completed);
    EXPECT_EQ(descs[0].error, ErrorCode::OK);
    EXPECT_EQ(descs[0].bytes_read, complete.size());
    EXPECT_TRUE(descs[1].completed);
    EXPECT_EQ(descs[1].error, ErrorCode::OK);
    EXPECT_EQ(descs[1].bytes_read, 2U);
}

TEST_F(PosixFileTest, UringBatchReadRejectsMisalignedDirectIoDescriptors) {
    int uring_fd = dup(test_fd);
    ASSERT_GE(uring_fd, 0);
    UringFile uring_file(test_filename, uring_fd, 32, true);

    void* allocation = nullptr;
    ASSERT_EQ(posix_memalign(&allocation, 4096, 8192), 0);
    std::unique_ptr<void, decltype(&std::free)> buffer(allocation, &std::free);
    auto* aligned = static_cast<char*>(buffer.get());

    auto expect_invalid = [&](UringFile::ReadDesc desc) {
        auto result = uring_file.batch_read(&desc, 1);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::FILE_INVALID_BUFFER);
        EXPECT_FALSE(desc.completed);
    };

    expect_invalid(UringFile::ReadDesc{aligned + 1, 4096, 0});
    expect_invalid(UringFile::ReadDesc{aligned, 4095, 0});
    expect_invalid(UringFile::ReadDesc{aligned, 4096, 1});
}

TEST_F(PosixFileTest, UringBatchReadDrainsErrorsBeforeNextOperation) {
    std::array<char, 16> first{};
    std::array<char, 16> second{};
    {
        int invalid_fd = open("/dev/null", O_WRONLY | O_CLOEXEC);
        ASSERT_GE(invalid_fd, 0);
        UringFile invalid_file("/dev/null", invalid_fd, 32, false);
        std::array<UringFile::ReadDesc, 2> invalid_descs{
            UringFile::ReadDesc{first.data(), first.size(), 0},
            UringFile::ReadDesc{second.data(), second.size(), 0}};

        auto invalid_result =
            invalid_file.batch_read(invalid_descs.data(), invalid_descs.size());
        ASSERT_FALSE(invalid_result.has_value());
        EXPECT_EQ(invalid_result.error(), ErrorCode::FILE_READ_FAIL);
        EXPECT_TRUE(invalid_descs[0].completed);
        EXPECT_EQ(invalid_descs[0].error, ErrorCode::FILE_READ_FAIL);
        EXPECT_TRUE(invalid_descs[1].completed);
        EXPECT_EQ(invalid_descs[1].error, ErrorCode::FILE_READ_FAIL);
    }

    constexpr std::string_view data = "ring-remains-usable";
    ASSERT_EQ(pwrite(test_fd, data.data(), data.size(), 0),
              static_cast<ssize_t>(data.size()));
    int valid_fd = dup(test_fd);
    ASSERT_GE(valid_fd, 0);
    UringFile valid_file(test_filename, valid_fd, 32, false);
    std::vector<char> output(data.size());
    UringFile::ReadDesc desc{output.data(), output.size(), 0};

    auto valid_result = valid_file.batch_read(&desc, 1);
    ASSERT_TRUE(valid_result.has_value()) << toString(valid_result.error());
    EXPECT_TRUE(desc.completed);
    EXPECT_EQ(desc.error, ErrorCode::OK);
    EXPECT_EQ(desc.bytes_read, data.size());
    EXPECT_EQ(std::string_view(output.data(), output.size()), data);
}

TEST_F(PosixFileTest, UringVectorIoHandlesUnalignedDirectIo) {
    const std::string direct_filename = "direct_vector_test.bin";
    remove(direct_filename.c_str());

    int direct_fd = open(direct_filename.c_str(),
                         O_CREAT | O_RDWR | O_DIRECT | O_CLOEXEC, 0644);
    ASSERT_GE(direct_fd, 0) << strerror(errno);
    ASSERT_EQ(ftruncate(direct_fd, 16384), 0);

    UringFile uring_file(direct_filename, direct_fd, 32, true);

    // Neighboring data in the same 4KiB block must survive RMW writes.
    const std::string neighbor = "keep-me";
    iovec neighbor_iov;
    neighbor_iov.iov_base = const_cast<char*>(neighbor.data());
    neighbor_iov.iov_len = neighbor.size();
    auto neighbor_write = uring_file.vector_write(&neighbor_iov, 1, 0);
    ASSERT_TRUE(neighbor_write.has_value()) << toString(neighbor_write.error());

    char header[48] = {};
    std::memcpy(header, "HDR", 3);
    const std::string key = "object-key";
    const std::string payload = "payload-bytes-for-direct-io";

    iovec write_iov[3];
    write_iov[0].iov_base = header;
    write_iov[0].iov_len = sizeof(header);
    write_iov[1].iov_base = const_cast<char*>(key.data());
    write_iov[1].iov_len = key.size();
    write_iov[2].iov_base = const_cast<char*>(payload.data());
    write_iov[2].iov_len = payload.size();

    constexpr off_t kOffset = 513;
    auto write_result = uring_file.vector_write(write_iov, 3, kOffset);
    ASSERT_TRUE(write_result.has_value()) << toString(write_result.error());
    const size_t expected = sizeof(header) + key.size() + payload.size();
    EXPECT_EQ(*write_result, expected);

    char out_header[sizeof(header)] = {};
    std::string out_key(key.size(), '\0');
    std::string out_payload(payload.size(), '\0');
    iovec read_iov[3];
    read_iov[0].iov_base = out_header;
    read_iov[0].iov_len = sizeof(out_header);
    read_iov[1].iov_base = out_key.data();
    read_iov[1].iov_len = out_key.size();
    read_iov[2].iov_base = out_payload.data();
    read_iov[2].iov_len = out_payload.size();

    auto read_result = uring_file.vector_read(read_iov, 3, kOffset);
    ASSERT_TRUE(read_result.has_value()) << toString(read_result.error());
    EXPECT_EQ(*read_result, expected);
    EXPECT_EQ(std::string_view(out_header, 3), "HDR");
    EXPECT_EQ(out_key, key);
    EXPECT_EQ(out_payload, payload);

    std::string out_neighbor(neighbor.size(), '\0');
    iovec neighbor_read_iov;
    neighbor_read_iov.iov_base = out_neighbor.data();
    neighbor_read_iov.iov_len = out_neighbor.size();
    auto neighbor_read = uring_file.vector_read(&neighbor_read_iov, 1, 0);
    ASSERT_TRUE(neighbor_read.has_value()) << toString(neighbor_read.error());
    EXPECT_EQ(out_neighbor, neighbor);

    remove(direct_filename.c_str());
}

TEST_F(PosixFileTest, UringVectorWriteAbortsWhenPreservationReadFails) {
    const std::string direct_filename = "direct_vector_preserve_fail.bin";
    remove(direct_filename.c_str());

    {
        int setup_fd = open(direct_filename.c_str(),
                            O_CREAT | O_RDWR | O_DIRECT | O_CLOEXEC, 0644);
        ASSERT_GE(setup_fd, 0) << strerror(errno);
        ASSERT_EQ(ftruncate(setup_fd, 16384), 0);
        UringFile setup_file(direct_filename, setup_fd, 32, true);

        const std::string neighbor = "keep-neighbor-bytes";
        iovec neighbor_iov;
        neighbor_iov.iov_base = const_cast<char*>(neighbor.data());
        neighbor_iov.iov_len = neighbor.size();
        auto neighbor_write = setup_file.vector_write(&neighbor_iov, 1, 0);
        ASSERT_TRUE(neighbor_write.has_value())
            << toString(neighbor_write.error());
    }

    // Re-open write-only so the RMW preservation read must fail. The write
    // must abort without clobbering the already-written neighbor bytes.
    int write_only_fd =
        open(direct_filename.c_str(), O_WRONLY | O_DIRECT | O_CLOEXEC);
    ASSERT_GE(write_only_fd, 0) << strerror(errno);
    {
        UringFile write_only_file(direct_filename, write_only_fd, 32, true);
        char payload[64];
        std::memset(payload, 'X', sizeof(payload));
        iovec write_iov;
        write_iov.iov_base = payload;
        write_iov.iov_len = sizeof(payload);

        constexpr off_t kOffset = 513;
        auto write_result =
            write_only_file.vector_write(&write_iov, 1, kOffset);
        ASSERT_FALSE(write_result.has_value());
        EXPECT_EQ(write_result.error(), ErrorCode::FILE_READ_FAIL);
    }

    int verify_fd =
        open(direct_filename.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC);
    ASSERT_GE(verify_fd, 0) << strerror(errno);
    UringFile verify_file(direct_filename, verify_fd, 32, true);

    const std::string neighbor = "keep-neighbor-bytes";
    std::string out_neighbor(neighbor.size(), '\0');
    iovec neighbor_read_iov;
    neighbor_read_iov.iov_base = out_neighbor.data();
    neighbor_read_iov.iov_len = out_neighbor.size();
    auto neighbor_read = verify_file.vector_read(&neighbor_read_iov, 1, 0);
    ASSERT_TRUE(neighbor_read.has_value()) << toString(neighbor_read.error());
    EXPECT_EQ(out_neighbor, neighbor);

    remove(direct_filename.c_str());
}

// Some sandboxes block io_uring (seccomp); the tests below skip there.
static bool UringAvailable() {
    struct io_uring ring;
    if (io_uring_queue_init(2, &ring, 0) < 0) return false;
    io_uring_queue_exit(&ring);
    return true;
}

// A failed CQE keeps its errno, as a failed syscall does in PosixFile.
TEST_F(PosixFileTest, UringFailedCqeKeepsErrno) {
    if (!UringAvailable()) GTEST_SKIP() << "io_uring is unavailable";
    // Reads on a write-only descriptor fail with EBADF.
    int write_only_fd = open(test_filename.c_str(), O_WRONLY);
    ASSERT_GE(write_only_fd, 0);
    UringFile write_only(test_filename, write_only_fd, 32, false);
    EXPECT_EQ(write_only.sys_errno(), 0);
    std::array<char, 16> buf{};
    UringFile::ReadDesc desc{buf.data(), buf.size(), 0};
    ASSERT_FALSE(write_only.batch_read(&desc, 1));
    EXPECT_EQ(write_only.sys_errno(), EBADF);
    // A new file: the first errno wins, so `write_only` would keep EBADF
    // anyway.
    int write_only_fd2 = open(test_filename.c_str(), O_WRONLY);
    ASSERT_GE(write_only_fd2, 0);
    UringFile write_only2(test_filename, write_only_fd2, 32, false);
    iovec iov{buf.data(), buf.size()};
    ASSERT_FALSE(write_only2.vector_read(&iov, 1, 0));
    EXPECT_EQ(write_only2.sys_errno(), EBADF);
}

#if defined(RLIMIT_FSIZE) && defined(SIGXFSZ)
// Runs `body` on a new thread so that it gets its own io_uring ring: a forked
// child must not submit to the ring it inherited from the parent's thread.
static int OnFreshRing(const std::function<int()>& body) {
    int rc = -1;
    std::thread([&] { rc = body(); }).join();
    return rc;
}

// Whether this kernel applies the file size limit to io_uring writes: a
// write across the limit completes short, and the next one fails with EFBIG.
// Buffered writes can be punted to io-wq workers, which older kernels did
// not run with the submitter's limits.
static bool UringHonorsFileSizeLimit(const std::string& path) {
    int rc = RunWithFileSizeLimit(4096, [&]() -> int {
        int fd = open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
        if (fd < 0) return 10;
        struct io_uring ring;
        if (io_uring_queue_init(2, &ring, 0) < 0) return 11;
        std::string data(8192, 'x');
        const off_t offsets[2] = {0, 4096};
        int results[2] = {0, 0};
        for (int i = 0; i < 2; ++i) {
            struct io_uring_sqe* sqe = io_uring_get_sqe(&ring);
            io_uring_prep_write(sqe, fd, data.data(), data.size(), offsets[i]);
            struct io_uring_cqe* cqe = nullptr;
            if (io_uring_submit_and_wait(&ring, 1) < 0) return 12;
            if (io_uring_wait_cqe(&ring, &cqe) < 0) return 12;
            results[i] = cqe->res;
            io_uring_cqe_seen(&ring, cqe);
        }
        return results[0] == 4096 && results[1] == -EFBIG ? 0 : 13;
    });
    unlink(path.c_str());
    return rc == 0;
}
#endif

// A write that completes short (here it crosses the file size limit) is
// continued, so the caller sees the errno of the part that really failed
// (EFBIG here, EIO on a dying disk) instead of a short success.
TEST_F(PosixFileTest, UringShortWriteContinuesToTheRealErrno) {
#if defined(RLIMIT_FSIZE) && defined(SIGXFSZ)
    if (!UringAvailable()) GTEST_SKIP() << "io_uring is unavailable";
    const std::string path =
        "uring_short_write_" + std::to_string(getpid()) + ".tmp";
    if (!UringHonorsFileSizeLimit(path))
        GTEST_SKIP() << "this kernel does not apply RLIMIT_FSIZE to io_uring "
                        "writes";
    int rc = RunWithFileSizeLimit(5000, [&]() -> int {
        return OnFreshRing([&]() -> int {
            int fd = open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
            if (fd < 0) return 10;
            UringFile file(path, fd, 32, false);
            std::string data(8192, 'x');
            if (file.write_aligned(data.data(), data.size(), 0)) return 11;
            if (file.sys_errno() != EFBIG) return 12;
            return 0;
        });
    });
    unlink(path.c_str());
    EXPECT_EQ(rc, 0) << "11: write succeeded, 12: errno is not EFBIG";

    // One SQE per iovec: the second iovec stops at the limit, and its rest is
    // resubmitted and fails with EFBIG. The caller's iovecs are not modified.
    rc = RunWithFileSizeLimit(4096, [&]() -> int {
        return OnFreshRing([&]() -> int {
            int fd = open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0644);
            if (fd < 0) return 10;
            UringFile file(path, fd, 32, false);
            file.SetDeleteOnWriteFail(false);  // keep the bytes for the check
            std::string a(3000, 'a');
            std::string b(3000, 'b');
            iovec iov[2] = {{a.data(), a.size()}, {b.data(), b.size()}};
            if (file.vector_write(iov, 2, 0)) return 11;
            if (file.sys_errno() != EFBIG) return 12;
            if (iov[0].iov_base != a.data() || iov[0].iov_len != a.size() ||
                iov[1].iov_base != b.data() || iov[1].iov_len != b.size())
                return 13;
            return 0;
        });
    });
    EXPECT_EQ(rc, 0) << "11: write succeeded, 12: errno is not EFBIG, "
                        "13: caller's iovecs changed";
    std::string on_disk;
    {
        int fd = open(path.c_str(), O_RDONLY);
        ASSERT_GE(fd, 0);
        char buf[8192];
        ssize_t n = pread(fd, buf, sizeof(buf), 0);
        close(fd);
        ASSERT_GE(n, 0);
        on_disk.assign(buf, static_cast<size_t>(n));
    }
    unlink(path.c_str());
    EXPECT_EQ(on_disk, std::string(3000, 'a') + std::string(1096, 'b'));
#else
    GTEST_SKIP() << "RLIMIT_FSIZE/SIGXFSZ is unavailable on this platform";
#endif
}

// A read completes short only at EOF. A short CQE before EOF is continued,
// so the caller sees the errno of the part that really failed: here the
// buffer runs into an inaccessible page, the kernel fills the accessible
// half and completes short, and the continuation fails with EFAULT.
TEST_F(PosixFileTest, UringReadIsShortOnlyAtEof) {
    if (!UringAvailable()) GTEST_SKIP() << "io_uring is unavailable";
    // A short completion resumes only on a 4 KiB boundary (O_DIRECT), and
    // the inaccessible page below must start on one.
    const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    if (page != 4096) GTEST_SKIP() << "needs 4 KiB pages, not " << page;
    std::string content(3 * page, '\0');
    for (size_t i = 0; i < content.size(); ++i)
        content[i] = static_cast<char>('0' + i % 75);
    ASSERT_EQ(pwrite(test_fd, content.data(), content.size(), 0),
              static_cast<ssize_t>(content.size()));
    int uring_fd = dup(test_fd);
    ASSERT_GE(uring_fd, 0);
    UringFile file(test_filename, uring_fd, 32, false);

    // EOF: the short count, no error.
    std::string tail(page, '\0');
    auto at_eof = file.read_aligned(tail.data(), page, content.size() - 100);
    ASSERT_TRUE(at_eof) << toString(at_eof.error());
    EXPECT_EQ(*at_eof, 100u);
    EXPECT_EQ(tail.substr(0, 100), content.substr(content.size() - 100));
    EXPECT_EQ(file.sys_errno(), 0);

    // Short before EOF: continued, and the continuation's errno is kept.
    void* mem = mmap(nullptr, 2 * page, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mem, MAP_FAILED);
    char* base = static_cast<char*>(mem);
    ASSERT_EQ(mprotect(base + page, page, PROT_NONE), 0);
    char* buf = base + page / 2;  // half a page, then the inaccessible page
    auto result = file.read_aligned(buf, page, page / 2);
    EXPECT_FALSE(result);
    EXPECT_EQ(file.sys_errno(), EFAULT);
    EXPECT_EQ(std::string(buf, page / 2), content.substr(page / 2, page / 2));

    // The same through batch_read and vector_read, each on a new file (the
    // first errno wins).
    {
        int fd = dup(uring_fd);
        ASSERT_GE(fd, 0);
        UringFile batch_file(test_filename, fd, 32, false);
        std::memset(buf, 0, page / 2);
        UringFile::ReadDesc desc{buf, page, static_cast<off_t>(page / 2)};
        EXPECT_FALSE(batch_file.batch_read(&desc, 1));
        EXPECT_EQ(batch_file.sys_errno(), EFAULT);
        EXPECT_EQ(std::string(buf, page / 2),
                  content.substr(page / 2, page / 2));
    }
    {
        int fd = dup(uring_fd);
        ASSERT_GE(fd, 0);
        UringFile vector_file(test_filename, fd, 32, false);
        std::memset(buf, 0, page / 2);
        iovec iov{buf, page};
        EXPECT_FALSE(vector_file.vector_read(&iov, 1, page / 2));
        EXPECT_EQ(vector_file.sys_errno(), EFAULT);
        EXPECT_EQ(std::string(buf, page / 2),
                  content.substr(page / 2, page / 2));
    }
    munmap(mem, 2 * page);
}

TEST_F(PosixFileTest, UringDirectWriteRoundTrip) {
    if (!UringAvailable()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string path =
        "uring_direct_policy_" + std::to_string(getpid()) + ".tmp";
    int fd = open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC | O_DIRECT, 0644);
    if (fd < 0) {
        GTEST_SKIP() << "O_DIRECT unsupported on test filesystem ("
                     << strerror(errno) << ")";
    }

    struct stat st{};
    ASSERT_EQ(::fstat(fd, &st), 0);
    const size_t device_limit =
        detail::read_device_single_sqe_write_max(st.st_dev);

    constexpr size_t kAlign = 4096;
    // On a local block device (device_limit > 0, capped at 2 MiB), pick a size
    // strictly above device_limit so the first write exercises the extending
    // single-SQE path and the follow-up overwrite at offset 0 exercises the
    // split in-place path after advance_known_file_size() updates the size.
    const size_t write_size =
        device_limit > 0 ? device_limit + kAlign : 256 * 1024;
    void* raw_write = nullptr;
    void* raw_read = nullptr;
    ASSERT_EQ(posix_memalign(&raw_write, kAlign, write_size), 0);
    ASSERT_EQ(posix_memalign(&raw_read, kAlign, write_size), 0);
    std::unique_ptr<void, void (*)(void*)> write_buf(raw_write, std::free);
    std::unique_ptr<void, void (*)(void*)> read_buf(raw_read, std::free);

    auto* wbytes = static_cast<unsigned char*>(write_buf.get());
    for (size_t i = 0; i < write_size; ++i) {
        wbytes[i] = static_cast<unsigned char>((i * 31 + 7) & 0xFF);
    }

    {
        UringFile file(path, fd, 32, true);

        // 1. Extending O_DIRECT write from offset 0 on a newly created file:
        //    1 SQE on a local block device; split on non-block filesystems.
        const unsigned sqes_before_ext = uring_testing::thread_ring_sqe_tail();
        auto wres = file.write_aligned(write_buf.get(), write_size, 0);
        ASSERT_TRUE(wres) << toString(wres.error());
        EXPECT_EQ(*wres, write_size);
        const unsigned ext_sqes =
            uring_testing::thread_ring_sqe_tail() - sqes_before_ext;
        if (device_limit > 0) {
            EXPECT_EQ(ext_sqes, 1u);
        } else {
            EXPECT_GT(ext_sqes, 1u);
        }

        // 2. Follow-up in-place O_DIRECT overwrite of the same range (> limit):
        //    known_file_size_ must have advanced, so this takes the split path.
        for (size_t i = 0; i < write_size; ++i) {
            wbytes[i] = static_cast<unsigned char>((i * 17 + 3) & 0xFF);
        }
        const unsigned sqes_before_ow = uring_testing::thread_ring_sqe_tail();
        auto wres2 = file.write_aligned(write_buf.get(), write_size, 0);
        ASSERT_TRUE(wres2) << toString(wres2.error());
        EXPECT_EQ(*wres2, write_size);
        EXPECT_GT(uring_testing::thread_ring_sqe_tail() - sqes_before_ow, 1u);

        // 3. Small in-place O_DIRECT overwrite (<= device_limit) -> 1 SQE.
        if (device_limit > 0) {
            const size_t small_size = std::min<size_t>(device_limit, 64 * 1024);
            for (size_t i = 0; i < small_size; ++i) {
                wbytes[i] = static_cast<unsigned char>((i * 13 + 5) & 0xFF);
            }
            const unsigned sqes_before_small =
                uring_testing::thread_ring_sqe_tail();
            auto wres3 = file.write_aligned(write_buf.get(), small_size, 0);
            ASSERT_TRUE(wres3) << toString(wres3.error());
            EXPECT_EQ(*wres3, small_size);
            EXPECT_EQ(uring_testing::thread_ring_sqe_tail() - sqes_before_small,
                      1u);
        }

        std::memset(read_buf.get(), 0, write_size);
        auto rres = file.read_aligned(read_buf.get(), write_size, 0);
        ASSERT_TRUE(rres) << toString(rres.error());
        EXPECT_EQ(*rres, write_size);
        EXPECT_EQ(std::memcmp(read_buf.get(), write_buf.get(), write_size), 0);
    }

    unlink(path.c_str());
}

TEST_F(PosixFileTest, UringVectorWriteEdgeRmwPreservesNeighbors) {
    if (!UringAvailable()) GTEST_SKIP() << "io_uring is unavailable";
    struct UnlinkOnExit {
        std::string path;
        ~UnlinkOnExit() { unlink(path.c_str()); }
    } cleanup{"uring_edge_rmw_" + std::to_string(getpid()) + ".tmp"};
    const std::string& path = cleanup.path;
    unlink(path.c_str());

    constexpr size_t kFileSize = 32 * 1024;  // 8 x 4 KiB blocks
    std::string expected(kFileSize, '\0');
    for (size_t i = 0; i < kFileSize; ++i) {
        expected[i] = static_cast<char>(0xA0 + (i % 29));
    }

    int fd = open(path.c_str(),
                  O_CREAT | O_RDWR | O_TRUNC | O_DIRECT | O_CLOEXEC, 0644);
    if (fd < 0 && errno == EINVAL) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(fd, 0) << strerror(errno);

    UringFile file(path, fd, 32, true);
    auto init_res = file.write(expected, expected.size());
    ASSERT_TRUE(init_res) << toString(init_res.error());
    EXPECT_EQ(*init_res, expected.size());

    struct Case {
        off_t offset;
        size_t len;
        char fill;
    };
    const std::vector<Case> cases = {
        // 1. Head=0, tail=0 (unaligned iov pointer only -> 0 edge reads).
        {4096, 8192, 0x11},
        // 2. Single 4 KiB block with both head and tail unaligned.
        {100, 500, 0x22},
        // 3. Multi-block, head-only unaligned.
        {4096 + 333, 8192 - 333, 0x33},
        // 4. Multi-block, tail-only unaligned.
        {8192, 8192 + 555, 0x44},
        // 5. Multi-block, both head and tail unaligned (batch_read of 2).
        {4096 + 777, 16384 + 321, 0x55},
    };

    for (const auto& c : cases) {
        // Allocate +1 byte so payload.data() + 1 is guaranteed unaligned.
        std::vector<char> payload(c.len + 1, c.fill);
        for (size_t i = 0; i < c.len; ++i) {
            payload[i + 1] =
                static_cast<char>(c.fill ^ static_cast<char>(i & 0x1F));
        }
        iovec iov{payload.data() + 1, c.len};
        auto wres = file.vector_write(&iov, 1, c.offset);
        ASSERT_TRUE(wres) << "offset=" << c.offset << " len=" << c.len
                          << " err=" << toString(wres.error());
        EXPECT_EQ(*wres, c.len);

        std::memcpy(expected.data() + c.offset, payload.data() + 1, c.len);

        std::string actual;
        auto rres = file.read(actual, kFileSize);
        ASSERT_TRUE(rres) << toString(rres.error());
        ASSERT_EQ(actual.size(), kFileSize);
        EXPECT_EQ(actual, expected)
            << "mismatch after write offset=" << c.offset << " len=" << c.len;
    }
}

TEST_F(PosixFileTest, UringBounceBufferReuseZeroFillsPastEofAndOversizedIo) {
    if (!UringAvailable()) GTEST_SKIP() << "io_uring is unavailable";
    struct UnlinkOnExit {
        std::vector<std::string> paths;
        ~UnlinkOnExit() {
            for (const auto& p : paths) unlink(p.c_str());
        }
    } cleanup{{"uring_bounce_dirty_" + std::to_string(getpid()) + ".tmp",
               "uring_bounce_target_" + std::to_string(getpid()) + ".tmp",
               "uring_bounce_short_" + std::to_string(getpid()) + ".tmp",
               "uring_bounce_write_" + std::to_string(getpid()) + ".tmp"}};
    const std::string& dirty_path = cleanup.paths[0];
    const std::string& target_path = cleanup.paths[1];
    const std::string& short_path = cleanup.paths[2];
    const std::string& write_path = cleanup.paths[3];
    for (const auto& p : cleanup.paths) unlink(p.c_str());

    auto open_direct = [](const std::string& p) {
        return open(p.c_str(),
                    O_CREAT | O_RDWR | O_TRUNC | O_DIRECT | O_CLOEXEC, 0644);
    };
    auto read_all = [](const std::string& p, size_t n) {
        std::string buf(n, '\x7F');
        int rfd = open(p.c_str(), O_RDONLY | O_CLOEXEC);
        if (rfd >= 0) {
            ssize_t got = pread(rfd, buf.data(), n, 0);
            close(rfd);
            if (got >= 0) buf.resize(static_cast<size_t>(got));
        }
        return buf;
    };

    int dirty_fd = open_direct(dirty_path);
    if (dirty_fd < 0 && errno == EINVAL) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(dirty_fd, 0) << strerror(errno);

    // 1. Poison the thread-local bounce buffer with 0xDD.
    {
        UringFile dirty_file(dirty_path, dirty_fd, 32, true);
        std::vector<char> poison(64 * 1024 + 1, static_cast<char>(0xDD));
        iovec iov{poison.data() + 1, 64 * 1024};
        auto res = dirty_file.vector_write(&iov, 1, 0);
        ASSERT_TRUE(res) << toString(res.error());
        EXPECT_EQ(*res, 64u * 1024u);
    }

    // 2. Write past EOF on a fresh file: unread head/tail bytes must be zero,
    // not 0xDD leaked from the reused bounce buffer.
    {
        int fd = open_direct(target_path);
        ASSERT_GE(fd, 0) << strerror(errno);
        UringFile file(target_path, fd, 32, true);

        std::string first(5000, 'A');
        iovec iov1{first.data(), first.size()};
        auto w1 = file.vector_write(&iov1, 1, 0);
        ASSERT_TRUE(w1) << toString(w1.error());
        EXPECT_EQ(*w1, first.size());

        std::string second(5000, 'B');
        iovec iov2{second.data(), second.size()};
        auto w2 = file.vector_write(&iov2, 1, 8192 + 300);
        ASSERT_TRUE(w2) << toString(w2.error());
        EXPECT_EQ(*w2, second.size());

        std::string expected(16384, '\0');
        std::memcpy(expected.data(), first.data(), first.size());
        std::memcpy(expected.data() + 8192 + 300, second.data(), second.size());
        EXPECT_EQ(read_all(target_path, 16384), expected);
    }

    // 3. Mid-block EOF: head block returns a partial short read (904 B),
    // tail block hits full EOF (0 B). Existing prefix survives and unread tail
    // is zero-filled.
    {
        int init_fd = open(short_path.c_str(),
                           O_CREAT | O_RDWR | O_TRUNC | O_CLOEXEC, 0644);
        ASSERT_GE(init_fd, 0) << strerror(errno);
        std::string initial(5000, 'M');
        ASSERT_EQ(pwrite(init_fd, initial.data(), initial.size(), 0), 5000);
        close(init_fd);

        int fd = open(short_path.c_str(), O_RDWR | O_DIRECT | O_CLOEXEC);
        ASSERT_GE(fd, 0) << strerror(errno);
        UringFile file(short_path, fd, 32, true);

        std::string patch(5000, 'N');
        iovec iov{patch.data(), patch.size()};
        auto wres = file.vector_write(&iov, 1, 4500);
        ASSERT_TRUE(wres) << toString(wres.error());
        EXPECT_EQ(*wres, patch.size());

        std::string expected(12288, '\0');
        std::memcpy(expected.data(), initial.data(), 4500);
        std::memcpy(expected.data() + 4500, patch.data(), patch.size());
        EXPECT_EQ(read_all(short_path, 12288), expected);
    }

    // 4. UringFile::write / read also zero-pad and round-trip cleanly after
    // bounce reuse.
    {
        int fd = open_direct(write_path);
        ASSERT_GE(fd, 0) << strerror(errno);
        UringFile file(write_path, fd, 32, true);
        const std::string small(500, 'C');
        auto wres = file.write(small, small.size());
        ASSERT_TRUE(wres) << toString(wres.error());
        EXPECT_EQ(*wres, small.size());

        std::string out;
        auto rres = file.read(out, small.size());
        ASSERT_TRUE(rres) << toString(rres.error());
        EXPECT_EQ(out, small);

        std::string raw = read_all(write_path, 4096);
        ASSERT_EQ(raw.size(), 4096u);
        EXPECT_EQ(raw.substr(0, small.size()), small);
        EXPECT_EQ(raw.substr(small.size()),
                  std::string(4096 - small.size(), 0));
    }

    // 5. Oversized (> 8 MiB retained cap) unaligned vector_write + vector_read
    // falls back to a one-shot allocation and preserves neighbors.
    {
        int fd = open_direct(target_path);
        ASSERT_GE(fd, 0) << strerror(errno);
        UringFile file(target_path, fd, 32, true);

        constexpr size_t kBigLen = 9 * 1024 * 1024 + 123;
        constexpr off_t kOffset = 77;
        const std::string prefix(kOffset, 'P');
        iovec prefix_iov{const_cast<char*>(prefix.data()), prefix.size()};
        ASSERT_TRUE(file.vector_write(&prefix_iov, 1, 0));

        std::string big(kBigLen, '\0');
        for (size_t i = 0; i < kBigLen; ++i) {
            big[i] = static_cast<char>((i * 31 + 7) & 0xFF);
        }
        iovec wiov{big.data(), big.size()};
        auto wres = file.vector_write(&wiov, 1, kOffset);
        ASSERT_TRUE(wres) << toString(wres.error());
        EXPECT_EQ(*wres, kBigLen);

        std::string read_back(kBigLen, '\0');
        iovec riov{read_back.data(), read_back.size()};
        auto rres = file.vector_read(&riov, 1, kOffset);
        ASSERT_TRUE(rres) << toString(rres.error());
        EXPECT_EQ(*rres, kBigLen);
        EXPECT_EQ(read_back, big);

        std::string check_prefix(kOffset, '\0');
        iovec piov{check_prefix.data(), check_prefix.size()};
        auto pres = file.vector_read(&piov, 1, 0);
        ASSERT_TRUE(pres) << toString(pres.error());
        EXPECT_EQ(check_prefix, prefix);
    }
}

namespace {
struct ScopedUnlink {
    std::string path;
    ~ScopedUnlink() {
        if (!path.empty()) ::remove(path.c_str());
    }
};

struct ScopedFd {
    int fd = -1;
    explicit ScopedFd(int f = -1) : fd(f) {}
    ~ScopedFd() {
        if (fd >= 0) ::close(fd);
    }
    ScopedFd(const ScopedFd&) = delete;
    ScopedFd& operator=(const ScopedFd&) = delete;
    int get() const { return fd; }
    int release() {
        int out = fd;
        fd = -1;
        return out;
    }
};

bool IsDirectIOUnsupportedErrno(int err) {
    return err == EINVAL || err == EOPNOTSUPP || err == ENOTSUP;
}

std::string MakePatternBytes(size_t len, uint8_t seed) {
    std::string out(len, '\0');
    for (size_t i = 0; i < len; ++i) {
        out[i] = static_cast<char>(((i * 131 + seed * 17) ^ (i >> 8)) & 0xFF);
    }
    return out;
}

bool WriteAllToFile(const std::string& path, const std::string& data) {
    int fd =
        ::open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return false;
    size_t done = 0;
    while (done < data.size()) {
        ssize_t n = ::pwrite(fd, data.data() + done, data.size() - done,
                             static_cast<off_t>(done));
        if (n <= 0) {
            ::close(fd);
            return false;
        }
        done += static_cast<size_t>(n);
    }
    ::close(fd);
    return true;
}
}  // namespace

TEST_F(PosixFileTest,
       UringBouncedBatchReadMultiAcrossFilesSlotsAndUnalignedDst) {
    if (!UringFile::is_supported()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string path_a = test_filename + ".bounce_a";
    const std::string path_b = test_filename + ".bounce_b";
    ScopedUnlink guard_a{path_a};
    ScopedUnlink guard_b{path_b};

    constexpr size_t kFileBytes = 4 * 1024 * 1024;
    const std::string data_a = MakePatternBytes(kFileBytes, 1);
    const std::string data_b = MakePatternBytes(kFileBytes, 2);
    ASSERT_TRUE(WriteAllToFile(path_a, data_a));
    ASSERT_TRUE(WriteAllToFile(path_b, data_b));

    ScopedFd fd_a(::open(path_a.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    if (fd_a.get() < 0 && IsDirectIOUnsupportedErrno(errno)) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(fd_a.get(), 0) << strerror(errno);
    ScopedFd fd_b(::open(path_b.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(fd_b.get(), 0) << strerror(errno);

    UringFile file_a(path_a, fd_a.release(), 32, /*use_direct_io=*/true,
                     /*bounce_direct_io=*/true);
    UringFile file_b(path_b, fd_b.release(), 32, /*use_direct_io=*/true,
                     /*bounce_direct_io=*/true);

    // 40 requests (> QUEUE_DEPTH=32) across two files, including multi-slot
    // reads (> 512 KiB slot: 2.5 MiB and 3 MiB) into non-4 KiB-aligned buffers
    // with guard bytes on both sides.
    struct ReqSpec {
        UringFile* file;
        const std::string* src;
        off_t off;
        size_t len;
        size_t misalign;
    };
    std::vector<ReqSpec> specs;
    specs.reserve(42);
    specs.push_back({&file_a, &data_a, 0, 2560 * 1024, 13});
    specs.push_back({&file_b, &data_b, 4096, 3 * 1024 * 1024, 7});
    for (int i = 0; i < 40; ++i) {
        const bool use_b = (i % 2) == 1;
        const off_t off = static_cast<off_t>(i * 16384);
        specs.push_back({use_b ? &file_b : &file_a, use_b ? &data_b : &data_a,
                         off, 16384, static_cast<size_t>((i % 37) + 1)});
    }

    constexpr char kGuard = static_cast<char>(0xA5);
    std::vector<std::vector<char>> buffers(specs.size());
    std::vector<UringFile::ReadDesc> descs(specs.size());
    std::vector<UringFile::BatchReadItem> items(specs.size());
    for (size_t i = 0; i < specs.size(); ++i) {
        buffers[i].assign(specs[i].misalign + specs[i].len + 16, kGuard);
        descs[i] = UringFile::ReadDesc{buffers[i].data() + specs[i].misalign,
                                       specs[i].len, specs[i].off};
        items[i] = UringFile::BatchReadItem{specs[i].file, &descs[i]};
    }

    auto res = UringFile::batch_read_multi(items.data(),
                                           static_cast<int>(items.size()));
    ASSERT_TRUE(res.has_value()) << toString(res.error());
    for (size_t i = 0; i < specs.size(); ++i) {
        EXPECT_TRUE(descs[i].completed) << "req " << i;
        EXPECT_EQ(descs[i].error, ErrorCode::OK) << "req " << i;
        EXPECT_EQ(descs[i].bytes_read, specs[i].len) << "req " << i;
        const std::string_view got(buffers[i].data() + specs[i].misalign,
                                   specs[i].len);
        const std::string_view want(specs[i].src->data() + specs[i].off,
                                    specs[i].len);
        EXPECT_EQ(got, want) << "req " << i;
        for (size_t g = 0; g < specs[i].misalign; ++g) {
            EXPECT_EQ(buffers[i][g], kGuard) << "head guard req " << i;
        }
        for (size_t g = 0; g < 16; ++g) {
            EXPECT_EQ(buffers[i][specs[i].misalign + specs[i].len + g], kGuard)
                << "tail guard req " << i;
        }
    }

    // Single-file batch_read also works on bounced direct files, while
    // misaligned length or offset is still rejected.
    std::vector<char> single_buf(16384 + 5, 0);
    UringFile::ReadDesc good_desc{single_buf.data() + 5, 16384, 8192};
    ASSERT_TRUE(file_a.batch_read(&good_desc, 1).has_value());
    EXPECT_TRUE(good_desc.completed);
    EXPECT_EQ(good_desc.bytes_read, 16384u);
    EXPECT_EQ(std::string_view(single_buf.data() + 5, 16384),
              std::string_view(data_a.data() + 8192, 16384));

    UringFile::ReadDesc bad_len{single_buf.data() + 5, 4095, 0};
    auto bad_len_res = file_a.batch_read(&bad_len, 1);
    ASSERT_FALSE(bad_len_res.has_value());
    EXPECT_EQ(bad_len_res.error(), ErrorCode::FILE_INVALID_BUFFER);

    UringFile::ReadDesc bad_off{single_buf.data() + 5, 4096, 1};
    auto bad_off_res = file_a.batch_read(&bad_off, 1);
    ASSERT_FALSE(bad_off_res.has_value());
    EXPECT_EQ(bad_off_res.error(), ErrorCode::FILE_INVALID_BUFFER);

    UringFile::ReadDesc neg_off{single_buf.data() + 5, 4096, -4096};
    auto neg_off_res = file_a.batch_read(&neg_off, 1);
    ASSERT_FALSE(neg_off_res.has_value());
    EXPECT_EQ(neg_off_res.error(), ErrorCode::FILE_INVALID_BUFFER);
    EXPECT_EQ(neg_off.error, ErrorCode::FILE_INVALID_BUFFER);
}

TEST_F(PosixFileTest, UringBouncedBatchReadShortReadAndEof) {
    if (!UringFile::is_supported()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string unaligned_path = test_filename + ".bounce_eof_unaligned";
    const std::string aligned_path = test_filename + ".bounce_eof_aligned";
    const std::string exact_slot_path = test_filename + ".bounce_eof_slot";
    const std::string empty_path = test_filename + ".bounce_eof_empty";
    ScopedUnlink g1{unaligned_path};
    ScopedUnlink g2{aligned_path};
    ScopedUnlink g3{exact_slot_path};
    ScopedUnlink g4{empty_path};

    constexpr size_t kSlot = 512 * 1024;
    constexpr size_t kMiB = 1024 * 1024;
    const std::string unaligned_data = MakePatternBytes(kMiB + 5000, 11);
    const std::string aligned_data = MakePatternBytes(kMiB + 4096, 12);
    const std::string exact_slot_data = MakePatternBytes(kSlot, 13);
    ASSERT_TRUE(WriteAllToFile(unaligned_path, unaligned_data));
    ASSERT_TRUE(WriteAllToFile(aligned_path, aligned_data));
    ASSERT_TRUE(WriteAllToFile(exact_slot_path, exact_slot_data));
    ASSERT_TRUE(WriteAllToFile(empty_path, ""));

    ScopedFd fd1(
        ::open(unaligned_path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    if (fd1.get() < 0 && IsDirectIOUnsupportedErrno(errno)) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(fd1.get(), 0) << strerror(errno);
    ScopedFd fd2(::open(aligned_path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(fd2.get(), 0) << strerror(errno);
    ScopedFd fd3(
        ::open(exact_slot_path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(fd3.get(), 0) << strerror(errno);
    ScopedFd fd4(::open(empty_path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(fd4.get(), 0) << strerror(errno);

    UringFile f_unaligned(unaligned_path, fd1.release(), 32, true, true);
    UringFile f_aligned(aligned_path, fd2.release(), 32, true, true);
    UringFile f_slot(exact_slot_path, fd3.release(), 32, true, true);
    UringFile f_empty(empty_path, fd4.release(), 32, true, true);

    std::vector<char> out_unaligned(2 * kMiB + 3, 0);
    std::vector<char> out_tail(16384 + 5, 0);
    std::vector<char> out_past_eof(8192 + 7, 0);
    std::vector<char> out_aligned(2 * kMiB + 9, 0);
    std::vector<char> out_slot(2 * kMiB + 11, 0);
    std::vector<char> out_empty(8192 + 13, 0);

    std::array<UringFile::ReadDesc, 6> descs{
        UringFile::ReadDesc{out_unaligned.data() + 3, 2 * kMiB, 0},
        UringFile::ReadDesc{out_tail.data() + 5, 16384,
                            static_cast<off_t>(kMiB + 4096)},
        UringFile::ReadDesc{out_past_eof.data() + 7, 8192,
                            static_cast<off_t>(2 * kMiB)},
        UringFile::ReadDesc{out_aligned.data() + 9, 2 * kMiB, 0},
        UringFile::ReadDesc{out_slot.data() + 11, 2 * kMiB, 0},
        UringFile::ReadDesc{out_empty.data() + 13, 8192, 0}};
    std::array<UringFile::BatchReadItem, 6> items{
        UringFile::BatchReadItem{&f_unaligned, &descs[0]},
        UringFile::BatchReadItem{&f_unaligned, &descs[1]},
        UringFile::BatchReadItem{&f_unaligned, &descs[2]},
        UringFile::BatchReadItem{&f_aligned, &descs[3]},
        UringFile::BatchReadItem{&f_slot, &descs[4]},
        UringFile::BatchReadItem{&f_empty, &descs[5]}};

    auto res = UringFile::batch_read_multi(items.data(),
                                           static_cast<int>(items.size()));
    ASSERT_TRUE(res.has_value()) << toString(res.error());

    for (size_t i = 0; i < descs.size(); ++i) {
        EXPECT_TRUE(descs[i].completed) << "desc " << i;
        EXPECT_EQ(descs[i].error, ErrorCode::OK) << "desc " << i;
    }

    EXPECT_EQ(descs[0].bytes_read, unaligned_data.size());
    EXPECT_EQ(std::string_view(out_unaligned.data() + 3, unaligned_data.size()),
              unaligned_data);

    EXPECT_EQ(descs[1].bytes_read, 904u);
    EXPECT_EQ(std::string_view(out_tail.data() + 5, 904u),
              std::string_view(unaligned_data.data() + kMiB + 4096, 904u));

    EXPECT_EQ(descs[2].bytes_read, 0u);

    EXPECT_EQ(descs[3].bytes_read, aligned_data.size());
    EXPECT_EQ(std::string_view(out_aligned.data() + 9, aligned_data.size()),
              aligned_data);

    EXPECT_EQ(descs[4].bytes_read, exact_slot_data.size());
    EXPECT_EQ(std::string_view(out_slot.data() + 11, exact_slot_data.size()),
              exact_slot_data);

    EXPECT_EQ(descs[5].bytes_read, 0u);
}

TEST_F(PosixFileTest, UringBouncedBatchReadErrorDrainAndRingRecovery) {
    if (!UringFile::is_supported()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string path = test_filename + ".bounce_err";
    ScopedUnlink guard{path};
    constexpr size_t kBlock = 4096;
    constexpr int kReads = 64;
    const std::string data = MakePatternBytes(kReads * kBlock, 21);
    ASSERT_TRUE(WriteAllToFile(path, data));

    ScopedFd write_only_fd(
        ::open(path.c_str(), O_WRONLY | O_DIRECT | O_CLOEXEC));
    if (write_only_fd.get() < 0 && IsDirectIOUnsupportedErrno(errno)) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(write_only_fd.get(), 0) << strerror(errno);
    ScopedFd read_only_fd(
        ::open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(read_only_fd.get(), 0) << strerror(errno);

    UringFile write_only(path, write_only_fd.release(), 32, true, true);
    UringFile valid(path, read_only_fd.release(), 32, true, true);

    std::vector<std::vector<char>> bufs(kReads, std::vector<char>(kBlock + 3));
    std::vector<UringFile::ReadDesc> descs(kReads);
    std::vector<UringFile::BatchReadItem> items(kReads);
    for (int i = 0; i < kReads; ++i) {
        descs[i] = UringFile::ReadDesc{bufs[i].data() + 3, kBlock,
                                       static_cast<off_t>(i * kBlock)};
        items[i] =
            UringFile::BatchReadItem{i == 0 ? &write_only : &valid, &descs[i]};
    }

    auto err_res = UringFile::batch_read_multi(items.data(), kReads);
    ASSERT_FALSE(err_res.has_value());
    EXPECT_EQ(err_res.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_TRUE(descs[0].completed);
    EXPECT_EQ(descs[0].error, ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(write_only.sys_errno(), EBADF);
    EXPECT_EQ(valid.sys_errno(), 0);
    EXPECT_FALSE(descs.back().completed);

    // Same thread's ring and bounce pool must recover cleanly for subsequent
    // bounced reads.
    std::vector<char> verify_buf(kBlock * 4 + 11, 0);
    UringFile::ReadDesc ok_desc{verify_buf.data() + 11, kBlock * 4, kBlock * 2};
    auto ok_res = valid.batch_read(&ok_desc, 1);
    ASSERT_TRUE(ok_res.has_value()) << toString(ok_res.error());
    EXPECT_TRUE(ok_desc.completed);
    EXPECT_EQ(ok_desc.bytes_read, kBlock * 4);
    EXPECT_EQ(std::string_view(verify_buf.data() + 11, kBlock * 4),
              std::string_view(data.data() + kBlock * 2, kBlock * 4));
}

TEST_F(PosixFileTest, UringBouncedReadAlignedWriteAlignedAndVectorIo) {
    if (!UringFile::is_supported()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string path = test_filename + ".bounce_rw";
    ScopedUnlink guard{path};
    ScopedFd fd(::open(
        path.c_str(), O_CREAT | O_RDWR | O_TRUNC | O_DIRECT | O_CLOEXEC, 0644));
    if (fd.get() < 0 && IsDirectIOUnsupportedErrno(errno)) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(fd.get(), 0) << strerror(errno);

    UringFile file(path, fd.release(), 32, /*use_direct_io=*/true,
                   /*bounce_direct_io=*/true);

    // 1. write_aligned > 8 MiB (tests multi-chunk 8 MiB bounce loop) from an
    // unaligned source buffer, followed by read_aligned > 512 KiB slot into an
    // unaligned destination buffer.
    constexpr size_t kBigBytes = 9 * 1024 * 1024;
    const std::string big_pattern = MakePatternBytes(kBigBytes, 31);
    std::vector<char> unaligned_src(kBigBytes + 7, 0);
    std::memcpy(unaligned_src.data() + 7, big_pattern.data(), kBigBytes);

    auto wres = file.write_aligned(unaligned_src.data() + 7, kBigBytes, 0);
    ASSERT_TRUE(wres.has_value()) << toString(wres.error());
    EXPECT_EQ(*wres, kBigBytes);

    constexpr size_t kReadSlice = 2560 * 1024;  // 2.5 MiB (5 x 512 KiB slots)
    constexpr off_t kReadOff = 512 * 1024;
    std::vector<char> unaligned_dst(kReadSlice + 19, 0);
    auto rres =
        file.read_aligned(unaligned_dst.data() + 19, kReadSlice, kReadOff);
    ASSERT_TRUE(rres.has_value()) << toString(rres.error());
    EXPECT_EQ(*rres, kReadSlice);
    EXPECT_EQ(std::string_view(unaligned_dst.data() + 19, kReadSlice),
              std::string_view(big_pattern.data() + kReadOff, kReadSlice));

    std::vector<char> full_dst(kBigBytes + 5, 0);
    auto full_rres = file.read_aligned(full_dst.data() + 5, kBigBytes, 0);
    ASSERT_TRUE(full_rres.has_value()) << toString(full_rres.error());
    EXPECT_EQ(*full_rres, kBigBytes);
    EXPECT_EQ(std::string_view(full_dst.data() + 5, kBigBytes), big_pattern);

    // Length, offset alignment, and negative offset checks still apply.
    EXPECT_FALSE(file.write_aligned(unaligned_src.data() + 7, 4095, 0));
    EXPECT_FALSE(file.write_aligned(unaligned_src.data() + 7, 4096, 1));
    auto neg_w = file.write_aligned(unaligned_src.data() + 7, 4096, -4096);
    ASSERT_FALSE(neg_w.has_value());
    EXPECT_EQ(neg_w.error(), ErrorCode::FILE_INVALID_BUFFER);
    EXPECT_FALSE(file.read_aligned(unaligned_dst.data() + 19, 4095, 0));
    EXPECT_FALSE(file.read_aligned(unaligned_dst.data() + 19, 4096, 1));
    auto neg_r = file.read_aligned(unaligned_dst.data() + 19, 4096, -4096);
    ASSERT_FALSE(neg_r.has_value());
    EXPECT_EQ(neg_r.error(), ErrorCode::FILE_INVALID_BUFFER);

    // 2. vector_write and vector_read with 4 KiB-aligned iovecs and offset
    // still route through the bounce buffer when bounce_direct_io is enabled.
    void* raw_a = nullptr;
    void* raw_b = nullptr;
    ASSERT_EQ(posix_memalign(&raw_a, 4096, 8192), 0);
    ASSERT_EQ(posix_memalign(&raw_b, 4096, 8192), 0);
    std::unique_ptr<void, decltype(&std::free)> buf_a(raw_a, &std::free);
    std::unique_ptr<void, decltype(&std::free)> buf_b(raw_b, &std::free);
    const std::string vec_a = MakePatternBytes(8192, 41);
    const std::string vec_b = MakePatternBytes(8192, 42);
    std::memcpy(buf_a.get(), vec_a.data(), vec_a.size());
    std::memcpy(buf_b.get(), vec_b.data(), vec_b.size());

    std::array<iovec, 2> wiov{iovec{buf_a.get(), 8192},
                              iovec{buf_b.get(), 8192}};
    auto vw = file.vector_write(wiov.data(), 2, 4096);
    ASSERT_TRUE(vw.has_value()) << toString(vw.error());
    EXPECT_EQ(*vw, 16384u);

    std::memset(buf_a.get(), 0, 8192);
    std::memset(buf_b.get(), 0, 8192);
    std::array<iovec, 2> riov{iovec{buf_a.get(), 8192},
                              iovec{buf_b.get(), 8192}};
    auto vr = file.vector_read(riov.data(), 2, 4096);
    ASSERT_TRUE(vr.has_value()) << toString(vr.error());
    EXPECT_EQ(*vr, 16384u);
    EXPECT_EQ(std::string_view(static_cast<const char*>(buf_a.get()), 8192),
              vec_a);
    EXPECT_EQ(std::string_view(static_cast<const char*>(buf_b.get()), 8192),
              vec_b);
}

TEST_F(PosixFileTest, UringBouncedMultiThreadConcurrentReads) {
    if (!UringFile::is_supported()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string path = test_filename + ".bounce_mt";
    ScopedUnlink guard{path};
    constexpr size_t kFileBytes = 3 * 1024 * 1024;
    const std::string data = MakePatternBytes(kFileBytes, 55);
    ASSERT_TRUE(WriteAllToFile(path, data));

    ScopedFd probe_fd(::open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    if (probe_fd.get() < 0 && IsDirectIOUnsupportedErrno(errno)) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(probe_fd.get(), 0) << strerror(errno);

    constexpr int kThreads = 4;
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    struct JoinGuard {
        std::vector<std::thread>& threads;
        ~JoinGuard() {
            for (auto& t : threads) {
                if (t.joinable()) t.join();
            }
        }
    } join_guard{workers};
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t]() {
            int fd = ::open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC);
            if (fd < 0) {
                failures.fetch_add(1);
                return;
            }
            UringFile file(path, fd, 32, /*use_direct_io=*/true,
                           /*bounce_direct_io=*/true);

            // Mix a multi-slot (> 512 KiB) read with > QUEUE_DEPTH small reads
            // on each thread.
            constexpr int kSmall = 36;
            std::vector<std::vector<char>> bufs(kSmall + 1);
            std::vector<UringFile::ReadDesc> descs(kSmall + 1);
            constexpr size_t kLargeLen = 2 * 1024 * 1024 + 4096;
            const size_t shift = static_cast<size_t>(t * 3 + 1);

            for (int iter = 0; iter < 3; ++iter) {
                bufs[0].assign(kLargeLen + shift, 0);
                descs[0] = UringFile::ReadDesc{bufs[0].data() + shift,
                                               kLargeLen, 4096};
                for (int i = 0; i < kSmall; ++i) {
                    bufs[i + 1].assign(8192 + shift, 0);
                    descs[i + 1] =
                        UringFile::ReadDesc{bufs[i + 1].data() + shift, 8192,
                                            static_cast<off_t>(i * 8192)};
                }
                auto r = file.batch_read(descs.data(), kSmall + 1);
                if (!r.has_value() || !descs[0].completed ||
                    descs[0].bytes_read != kLargeLen ||
                    std::memcmp(bufs[0].data() + shift, data.data() + 4096,
                                kLargeLen) != 0) {
                    failures.fetch_add(1);
                    return;
                }
                for (int i = 0; i < kSmall; ++i) {
                    if (!descs[i + 1].completed ||
                        descs[i + 1].bytes_read != 8192 ||
                        std::memcmp(bufs[i + 1].data() + shift,
                                    data.data() + i * 8192, 8192) != 0) {
                        failures.fetch_add(1);
                        return;
                    }
                }
            }
        });
    }
    for (auto& w : workers) w.join();
    EXPECT_EQ(failures.load(), 0);
}

TEST_F(PosixFileTest, UringBouncedBatchReadMultiMixedDirectAndBouncedItems) {
    if (!UringFile::is_supported()) GTEST_SKIP() << "io_uring is unavailable";

    const std::string bounced_path = test_filename + ".mixed_bounced";
    const std::string direct_path = test_filename + ".mixed_direct";
    const std::string buffered_path = test_filename + ".mixed_buffered";
    ScopedUnlink g1{bounced_path};
    ScopedUnlink g2{direct_path};
    ScopedUnlink g3{buffered_path};

    constexpr size_t kBouncedLen = 1536 * 1024;  // 1.5 MiB (3 x 512 KiB slots)
    constexpr size_t kDirectLen = 64 * 1024;
    constexpr size_t kBufferedFileLen = 6000;
    const std::string bounced_data = MakePatternBytes(kBouncedLen, 61);
    const std::string direct_data = MakePatternBytes(kDirectLen, 62);
    const std::string buffered_data = MakePatternBytes(kBufferedFileLen, 63);
    ASSERT_TRUE(WriteAllToFile(bounced_path, bounced_data));
    ASSERT_TRUE(WriteAllToFile(direct_path, direct_data));
    ASSERT_TRUE(WriteAllToFile(buffered_path, buffered_data));

    ScopedFd bounced_fd(
        ::open(bounced_path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    if (bounced_fd.get() < 0 && IsDirectIOUnsupportedErrno(errno)) {
        GTEST_SKIP() << "filesystem does not support O_DIRECT";
    }
    ASSERT_GE(bounced_fd.get(), 0) << strerror(errno);
    ScopedFd direct_fd(
        ::open(direct_path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(direct_fd.get(), 0) << strerror(errno);
    ScopedFd buffered_fd(::open(buffered_path.c_str(), O_RDONLY | O_CLOEXEC));
    ASSERT_GE(buffered_fd.get(), 0) << strerror(errno);

    UringFile f_bounced(bounced_path, bounced_fd.release(), 32,
                        /*use_direct_io=*/true, /*bounce_direct_io=*/true);
    UringFile f_direct(direct_path, direct_fd.release(), 32,
                       /*use_direct_io=*/true, /*bounce_direct_io=*/false);
    UringFile f_buffered(buffered_path, buffered_fd.release(), 32,
                         /*use_direct_io=*/false, /*bounce_direct_io=*/false);

    std::vector<char> bounced_out(kBouncedLen + 11, 0);
    void* raw_direct = nullptr;
    ASSERT_EQ(posix_memalign(&raw_direct, 4096, kDirectLen), 0);
    std::unique_ptr<void, decltype(&std::free)> direct_out(raw_direct,
                                                           &std::free);
    std::vector<char> buffered_out(8192, 0);

    // Buffered item uses non-4 KiB offset and reads across EOF.
    constexpr off_t kBufOff = 17;
    std::array<UringFile::ReadDesc, 3> descs{
        UringFile::ReadDesc{bounced_out.data() + 11, kBouncedLen, 0},
        UringFile::ReadDesc{direct_out.get(), kDirectLen, 0},
        UringFile::ReadDesc{buffered_out.data(), 8192, kBufOff}};
    std::array<UringFile::BatchReadItem, 3> items{
        UringFile::BatchReadItem{&f_bounced, &descs[0]},
        UringFile::BatchReadItem{&f_direct, &descs[1]},
        UringFile::BatchReadItem{&f_buffered, &descs[2]}};

    auto res = UringFile::batch_read_multi(items.data(),
                                           static_cast<int>(items.size()));
    ASSERT_TRUE(res.has_value()) << toString(res.error());

    EXPECT_TRUE(descs[0].completed);
    EXPECT_EQ(descs[0].bytes_read, kBouncedLen);
    EXPECT_EQ(std::string_view(bounced_out.data() + 11, kBouncedLen),
              bounced_data);

    EXPECT_TRUE(descs[1].completed);
    EXPECT_EQ(descs[1].bytes_read, kDirectLen);
    EXPECT_EQ(std::string_view(static_cast<const char*>(direct_out.get()),
                               kDirectLen),
              direct_data);

    const size_t expected_buffered = kBufferedFileLen - kBufOff;
    EXPECT_TRUE(descs[2].completed);
    EXPECT_EQ(descs[2].bytes_read, expected_buffered);
    EXPECT_EQ(
        std::string_view(buffered_out.data(), expected_buffered),
        std::string_view(buffered_data.data() + kBufOff, expected_buffered));

    // Also verify mixed-batch CQE error draining when a direct item fails
    // alongside a bounced item.
    ScopedFd bad_direct_fd(
        ::open(direct_path.c_str(), O_WRONLY | O_DIRECT | O_CLOEXEC));
    ASSERT_GE(bad_direct_fd.get(), 0) << strerror(errno);
    UringFile f_bad_direct(direct_path, bad_direct_fd.release(), 32,
                           /*use_direct_io=*/true, /*bounce_direct_io=*/false);
    std::array<UringFile::ReadDesc, 2> err_descs{
        UringFile::ReadDesc{direct_out.get(), kDirectLen, 0},
        UringFile::ReadDesc{bounced_out.data() + 11, kBouncedLen, 0}};
    std::array<UringFile::BatchReadItem, 2> err_items{
        UringFile::BatchReadItem{&f_bad_direct, &err_descs[0]},
        UringFile::BatchReadItem{&f_bounced, &err_descs[1]}};
    auto err_res = UringFile::batch_read_multi(err_items.data(), 2);
    ASSERT_FALSE(err_res.has_value());
    EXPECT_EQ(err_res.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_TRUE(err_descs[0].completed);
    EXPECT_EQ(err_descs[0].error, ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(f_bad_direct.sys_errno(), EBADF);
}
#endif

TEST(UringWritePolicyTest, ExtendingDirectWriteOnLocalDeviceUsesOneSqe) {
    constexpr size_t kDevLimit = 512 * 1024;  // e.g. md0 max_sectors_kb=256

    // Fresh 0-byte bucket files: 4 MiB, 16 MiB, 64 MiB exceed kDevLimit yet
    // still use one SQE because they extend the file.
    for (size_t len : {size_t{4} << 20, size_t{16} << 20, size_t{64} << 20}) {
        EXPECT_TRUE(detail::use_single_sqe_write(len, /*offset=*/0,
                                                 /*known_file_size=*/0,
                                                 kDevLimit));
    }

    // Appending past the current end of file also uses one SQE.
    EXPECT_TRUE(detail::use_single_sqe_write(4ULL << 20, /*offset=*/4LL << 20,
                                             /*known_file_size=*/4LL << 20,
                                             kDevLimit));
}

TEST(UringWritePolicyTest, InPlaceDirectWriteRespectsDeviceLimit) {
    constexpr int64_t kArenaSize = 16LL << 30;
    constexpr size_t kDevLimit = 512 * 1024;

    // Small/medium in-place writes <= device limit collapse to one SQE.
    for (size_t len : {size_t{128} << 10, size_t{256} << 10, kDevLimit}) {
        EXPECT_TRUE(detail::use_single_sqe_write(len, /*offset=*/4096,
                                                 kArenaSize, kDevLimit));
    }

    // Larger in-place overwrites keep queue-depth splitting.
    for (size_t len : {size_t{1} << 20, size_t{2} << 20, size_t{4} << 20}) {
        EXPECT_FALSE(detail::use_single_sqe_write(len, /*offset=*/4096,
                                                  kArenaSize, kDevLimit));
    }
}

TEST(UringWritePolicyTest, NonBlockFilesystemsKeepSplit) {
    // Non-block / distributed / unknown filesystems (device limit == 0) keep
    // multi-SQE splitting even for extending O_DIRECT writes.
    EXPECT_FALSE(detail::use_single_sqe_write(4ULL << 20, /*offset=*/0,
                                              /*known_file_size=*/0,
                                              /*device_single_sqe_max=*/0));
}

TEST(UringWritePolicyTest, ReadDeviceSingleSqeWriteMaxFromFakeSysfs) {
    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() /
                          ("mc_fake_sysfs_" + std::to_string(getpid()));
    std::error_code ec;
    fs::remove_all(root, ec);

    auto write_text = [](const fs::path& p, const std::string& content) {
        fs::create_directories(p.parent_path());
        std::ofstream ofs(p);
        ofs << content;
    };

    // 1. Direct block device (e.g. md0 with max_sectors_kb=256 -> 512 KiB).
    write_text(root / "dev/block/9:0/queue/max_sectors_kb", "256\n");
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(9, 0), root.c_str()),
        512u * 1024u);

    // 2. Large block device capped at 2 MiB (1280 KiB * 2 > 2 MiB).
    write_text(root / "dev/block/259:0/queue/max_sectors_kb", "1280\n");
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(259, 0), root.c_str()),
        detail::kMaxInPlaceSingleSqeWrite);

    // 3. Partition resolves parent whole-disk ../queue/max_sectors_kb.
    write_text(root / "devices/block/vda/queue/max_sectors_kb", "512\n");
    write_text(root / "devices/block/vda/vda2/partition", "2\n");
    fs::create_directories(root / "dev/block");
    fs::create_symlink("../../devices/block/vda/vda2",
                       root / "dev/block/252:2");
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(252, 2), root.c_str()),
        1024u * 1024u);

    // 4. Non-partition without its own queue/ must NOT traverse `..`.
    fs::create_directories(root / "devices/block/vda/nonpart");
    fs::create_symlink("../../devices/block/vda/nonpart",
                       root / "dev/block/252:9");
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(252, 9), root.c_str()),
        0u);

    // 5. Missing, zero, or malformed entries return 0.
    write_text(root / "dev/block/8:0/queue/max_sectors_kb", "0\n");
    write_text(root / "dev/block/8:1/queue/max_sectors_kb", "bad\n");
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(8, 0), root.c_str()),
        0u);
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(8, 1), root.c_str()),
        0u);
    EXPECT_EQ(
        detail::read_device_single_sqe_write_max(makedev(8, 99), root.c_str()),
        0u);

    fs::remove_all(root, ec);
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
