#pragma once

#include <fcntl.h>
#include <sys/sysmacros.h>
#include <sys/types.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <string>

namespace mooncake::detail {

inline constexpr size_t kMaxInPlaceSingleSqeWrite = 2 * 1024 * 1024;

// Query /sys/dev/block/<major>:<minor>/queue/max_sectors_kb for `dev`
// (from fstat(fd).st_dev) and return min(2 * max_sectors_kb, 2 MiB).
//
// - Partitions fall back to ../queue/max_sectors_kb (only when `partition`
//   exists so we never traverse out of non-partition entries).
// - Non-block / distributed / FUSE / virtual filesystems have no block queue
//   in sysfs and return 0, preserving multi-SQE splitting where overlapping
//   network RTT or backend striping can help.
inline size_t read_device_single_sqe_write_max(
    dev_t dev, const char* sysfs_root = "/sys") {
    if (!sysfs_root || sysfs_root[0] == '\0') return 0;

    auto read_u64 = [](const std::string& path) -> uint64_t {
        int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) return 0;
        char buf[64];
        ssize_t n = ::read(fd, buf, sizeof(buf) - 1);
        ::close(fd);
        if (n <= 0) return 0;
        buf[n] = '\0';
        char* end = nullptr;
        unsigned long long val = std::strtoull(buf, &end, 10);
        if (end == buf || val == 0) return 0;
        while (*end != '\0') {
            if (!std::isspace(static_cast<unsigned char>(*end))) return 0;
            ++end;
        }
        return static_cast<uint64_t>(val);
    };

    const std::string base = std::string(sysfs_root) + "/dev/block/" +
                             std::to_string(major(dev)) + ":" +
                             std::to_string(minor(dev));
    uint64_t kb = read_u64(base + "/queue/max_sectors_kb");
    if (kb == 0 && ::access((base + "/partition").c_str(), F_OK) == 0) {
        kb = read_u64(base + "/../queue/max_sectors_kb");
    }
    if (kb == 0) return 0;

    constexpr uint64_t kMaxKb = kMaxInPlaceSingleSqeWrite / (2 * 1024);
    return kb >= kMaxKb ? kMaxInPlaceSingleSqeWrite
                        : static_cast<size_t>(kb * 2 * 1024);
}

// Whether an O_DIRECT write on a local block device should go out as one SQE
// instead of queue-depth splitting:
// - Extending writes (offset + len > known_file_size, e.g. newly created
//   bucket files): always 1 SQE to avoid inode lock serialization and repeated
//   block allocations.
// - In-place writes in preallocated files (e.g. OffsetAllocator arena): 1 SQE
//   up to `device_single_sqe_max`; split larger overwrites.
inline bool use_single_sqe_write(size_t len, off_t offset,
                                 int64_t known_file_size,
                                 size_t device_single_sqe_max) {
    if (device_single_sqe_max == 0) return false;
    const bool is_extending = known_file_size >= 0 && offset >= 0 &&
                              (static_cast<uint64_t>(offset) >=
                                   static_cast<uint64_t>(known_file_size) ||
                               len > static_cast<uint64_t>(known_file_size) -
                                         static_cast<uint64_t>(offset));
    return is_extending || len <= device_single_sqe_max;
}

struct UringSubmitResult {
    unsigned submitted = 0;
    unsigned pending = 0;
    int error = 0;
};

template <typename PendingFn, typename SubmitFn, typename YieldFn>
UringSubmitResult submit_all_pending(PendingFn&& pending_fn,
                                     SubmitFn&& submit_fn, YieldFn&& yield_fn,
                                     unsigned max_transient_retries = 64) {
    UringSubmitResult result;
    unsigned transient_retries = 0;

    while ((result.pending = pending_fn()) != 0) {
        int ret = submit_fn(result.pending);
        if (ret > 0) {
            if (static_cast<unsigned>(ret) > result.pending) {
                result.error = -EIO;
                return result;
            }
            result.submitted += static_cast<unsigned>(ret);
            transient_retries = 0;
            continue;
        }

        if (ret == -EINTR || ret == -EAGAIN || ret == -ENOMEM) {
            if (transient_retries++ < max_transient_retries) {
                yield_fn();
                continue;
            }
        }

        result.error = ret == 0 ? -EIO : ret;
        result.pending = pending_fn();
        return result;
    }

    return result;
}

}  // namespace mooncake::detail
