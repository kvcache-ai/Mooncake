#pragma once

// USRBIO test double for hf3fs_resource_manager_test and hf3fs_adapter_test.
// No 3FS mount or client library is required.
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>

struct hf3fs_iov {
    uint8_t* base = nullptr;
    size_t size = 0;
};

struct hf3fs_ior {
    bool for_read = false;
    bool has_pending = false;
    int pending_fd = -1;
    void* pending_ptr = nullptr;
    size_t pending_off = 0;
    uint64_t pending_len = 0;
    void* pending_userdata = nullptr;
    bool submitted = false;
};

struct hf3fs_cqe {
    int32_t index = 0;
    int32_t reserved = 0;
    int64_t result = 0;
    void* userdata = nullptr;
};

namespace hf3fs_test {
inline std::atomic<int> live_iovs{0};
inline std::atomic<int> live_rings{0};
inline std::atomic<int> calls{0};
inline std::atomic<int> fail_call{0};
inline std::atomic<bool> block_create{false};
inline std::atomic<bool> create_entered{false};

inline std::atomic<bool> mount_healthy{true};
inline std::atomic<bool> hang_wait{false};
inline std::atomic<bool> block_destroy{false};
inline std::atomic<int> wait_calls{0};
inline std::atomic<int> wait_had_timeout{0};
inline std::atomic<int> reg_fd_calls{0};
inline std::atomic<int> dereg_fd_calls{0};
inline std::atomic<int> destroy_calls{0};
inline std::atomic<int64_t> inject_cqe_result{0};
inline std::atomic<int> inject_prep_ret{0};
inline std::atomic<int> inject_submit_ret{0};

inline std::mutex regfds_mutex;
inline std::unordered_set<int> regfds;

inline bool Fail() { return ++calls == fail_call.load(); }

inline void ResetAdapterStubState() {
    live_iovs = 0;
    live_rings = 0;
    calls = 0;
    fail_call = 0;
    block_create = false;
    create_entered = false;
    mount_healthy = true;
    hang_wait = false;
    block_destroy = false;
    wait_calls = 0;
    wait_had_timeout = 0;
    reg_fd_calls = 0;
    dereg_fd_calls = 0;
    destroy_calls = 0;
    inject_cqe_result = 0;
    inject_prep_ret = 0;
    inject_submit_ret = 0;
    std::lock_guard<std::mutex> lock(regfds_mutex);
    regfds.clear();
}

inline void SeedStaleRegisteredFd(int fd) {
    std::lock_guard<std::mutex> lock(regfds_mutex);
    regfds.insert(fd);
}

inline bool IsFdRegistered(int fd) {
    std::lock_guard<std::mutex> lock(regfds_mutex);
    return regfds.count(fd) > 0;
}
}  // namespace hf3fs_test

inline int hf3fs_extract_mount_point(char* hf3fs_mount_point, int size,
                                     const char* path) {
    if (!hf3fs_test::mount_healthy.load() || !hf3fs_mount_point || !path ||
        size <= 0) {
        return -1;
    }
    const size_t len = std::strlen(path) + 1;
    if (len > static_cast<size_t>(size)) {
        return static_cast<int>(len);
    }
    std::memcpy(hf3fs_mount_point, path, len);
    return static_cast<int>(len);
}

inline int hf3fs_iovcreate(hf3fs_iov* iov, const char*, size_t size, int, int) {
    if (hf3fs_test::block_create) {
        hf3fs_test::create_entered = true;
        while (hf3fs_test::block_create) std::this_thread::yield();
    }
    if (hf3fs_test::Fail()) return -1;
    if (iov) {
        iov->base = static_cast<uint8_t*>(std::malloc(size > 0 ? size : 1));
        if (!iov->base) return -ENOMEM;
        iov->size = size;
    }
    ++hf3fs_test::live_iovs;
    return 0;
}

inline int hf3fs_iorcreate4(hf3fs_ior* ior, const char*, size_t, bool for_read,
                            size_t, int, int, int) {
    if (hf3fs_test::Fail()) return -1;
    if (ior) {
        *ior = hf3fs_ior{};
        ior->for_read = for_read;
    }
    ++hf3fs_test::live_rings;
    return 0;
}

inline void hf3fs_iovdestroy(hf3fs_iov* iov) {
    ++hf3fs_test::destroy_calls;
    while (hf3fs_test::block_destroy.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (iov && iov->base) {
        std::free(iov->base);
        iov->base = nullptr;
        iov->size = 0;
    }
    --hf3fs_test::live_iovs;
}

inline void hf3fs_iordestroy(hf3fs_ior* ior) {
    ++hf3fs_test::destroy_calls;
    while (hf3fs_test::block_destroy.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (ior) {
        *ior = hf3fs_ior{};
    }
    --hf3fs_test::live_rings;
}

inline int hf3fs_reg_fd(int fd, uint64_t) {
    ++hf3fs_test::reg_fd_calls;
    if (!hf3fs_test::mount_healthy.load() || fd < 0) {
        return EBADF;
    }
    std::lock_guard<std::mutex> lock(hf3fs_test::regfds_mutex);
    if (hf3fs_test::regfds.count(fd) > 0) {
        return EINVAL;
    }
    hf3fs_test::regfds.insert(fd);
    return 0;
}

inline void hf3fs_dereg_fd(int fd) {
    ++hf3fs_test::dereg_fd_calls;
    std::lock_guard<std::mutex> lock(hf3fs_test::regfds_mutex);
    hf3fs_test::regfds.erase(fd);
}

inline int hf3fs_prep_io(hf3fs_ior* ior, const hf3fs_iov* iov, bool read,
                         void* ptr, int fd, size_t off, uint64_t len,
                         void* userdata) {
    if (const int injected = hf3fs_test::inject_prep_ret.load(); injected < 0) {
        return injected;
    }
    if (!ior || !iov || !iov->base || read != ior->for_read || len == 0) {
        return -EINVAL;
    }
    if (!hf3fs_test::IsFdRegistered(fd)) {
        return -EBADF;
    }
    ior->has_pending = true;
    ior->pending_fd = fd;
    ior->pending_ptr = ptr;
    ior->pending_off = off;
    ior->pending_len = len;
    ior->pending_userdata = userdata;
    ior->submitted = false;
    return 0;
}

inline int hf3fs_submit_ios(const hf3fs_ior* ior) {
    if (const int injected = hf3fs_test::inject_submit_ret.load();
        injected < 0) {
        return injected;
    }
    if (!ior) return -EINVAL;
    const_cast<hf3fs_ior*>(ior)->submitted = true;
    return 0;
}

inline int hf3fs_wait_for_ios(const hf3fs_ior* ior, hf3fs_cqe* cqes, int cqec,
                              int min_results,
                              const struct timespec* abs_timeout) {
    ++hf3fs_test::wait_calls;
    if (abs_timeout != nullptr) {
        ++hf3fs_test::wait_had_timeout;
    }
    if (!ior || !cqes || cqec <= 0) {
        return -EINVAL;
    }
    if (hf3fs_test::hang_wait.load()) {
        // Mirror FuseIo.cc: wait against CLOCK_REALTIME abs_timeout and return
        // 0 when timed out (or block indefinitely if abs_timeout == nullptr).
        while (hf3fs_test::hang_wait.load()) {
            if (abs_timeout != nullptr) {
                struct timespec now{};
                ::clock_gettime(CLOCK_REALTIME, &now);
                if (abs_timeout->tv_sec < now.tv_sec ||
                    (abs_timeout->tv_sec == now.tv_sec &&
                     abs_timeout->tv_nsec <= now.tv_nsec)) {
                    return 0;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }
    auto* mut_ior = const_cast<hf3fs_ior*>(ior);
    if (!mut_ior->has_pending || !mut_ior->submitted) {
        return min_results == 0 ? 0 : -EINVAL;
    }
    mut_ior->has_pending = false;
    mut_ior->submitted = false;

    cqes[0].index = 0;
    cqes[0].reserved = 0;
    cqes[0].userdata = mut_ior->pending_userdata;

    if (const int64_t injected = hf3fs_test::inject_cqe_result.load();
        injected < 0) {
        cqes[0].result = injected;
        return 1;
    }

    ssize_t n = mut_ior->for_read
                    ? ::pread(mut_ior->pending_fd, mut_ior->pending_ptr,
                              mut_ior->pending_len,
                              static_cast<off_t>(mut_ior->pending_off))
                    : ::pwrite(mut_ior->pending_fd, mut_ior->pending_ptr,
                               mut_ior->pending_len,
                               static_cast<off_t>(mut_ior->pending_off));
    cqes[0].result = (n < 0) ? -errno : static_cast<int64_t>(n);
    return 1;
}
