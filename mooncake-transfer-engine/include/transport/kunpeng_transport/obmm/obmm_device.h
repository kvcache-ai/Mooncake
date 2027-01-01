// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// OBMM device helpers shared by ObmmContext and ub_allocator, which are built
// into separate objects; everything here is inline for that reason.

#ifndef OBMM_DEVICE_H
#define OBMM_DEVICE_H

#include <fcntl.h>
#include <glog/logging.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <type_traits>

namespace mooncake {
namespace obmm {

// MC_UB_BACKEND=obmm selects the OBMM backend of UbTransport.
inline bool backendSelected() {
    const char* backend = std::getenv("MC_UB_BACKEND");
    return backend != nullptr && std::strcmp(backend, "obmm") == 0;
}

// The local exported device, from MC_UB_OBMM_DEV_PATH; empty when unset.
inline std::string exportedDevicePath() {
    const char* path = std::getenv("MC_UB_OBMM_DEV_PATH");
    return path ? std::string(path) : std::string();
}

// The first bytes of every exported device hold a header that says which
// exporter run owns the device. The allocator never hands out that range, and
// a reader reaches it through its mirror to check that the memory it is about
// to copy still belongs to the process it asked about.
constexpr uint32_t kDeviceHeaderMagic = 0x4f424d4d;  // "OBMM"
constexpr uint16_t kDeviceHeaderVersion = 1;
constexpr size_t kDeviceHeaderSize = 4096;

struct DeviceHeader {
    uint32_t magic;
    uint16_t version;
    uint16_t reserved;
    // Random, and new for every start of the exporting process.
    uint64_t boot_id;
    int32_t pid;
    uint32_t pad;
};
static_assert(std::is_trivially_copyable<DeviceHeader>::value,
              "DeviceHeader is read from device memory");

inline bool validDeviceHeader(const DeviceHeader& header) {
    return header.magic == kDeviceHeaderMagic &&
           header.version == kDeviceHeaderVersion && header.boot_id != 0;
}

// Stores magic last, so a reader that races with the writer sees either no
// header or a complete one; magic is cleared first, so that a header left by
// an earlier owner is not taken for the new one while it is being replaced.
// The caller owns the device (see acquireDeviceLock()) and maps its first
// page.
inline void writeDeviceHeader(void* base, uint64_t boot_id, int32_t pid) {
    auto* header = static_cast<DeviceHeader*>(base);
    header->magic = 0;
    std::atomic_thread_fence(std::memory_order_seq_cst);
    header->boot_id = boot_id;
    header->pid = pid;
    header->version = kDeviceHeaderVersion;
    header->reserved = 0;
    header->pad = 0;
    std::atomic_thread_fence(std::memory_order_seq_cst);
    header->magic = kDeviceHeaderMagic;
    std::atomic_thread_fence(std::memory_order_seq_cst);
}

inline std::optional<uint64_t> parseUnsigned(const std::string& text,
                                             int base) {
    if (text.empty()) return std::nullopt;
    const char* begin = text.c_str();
    while (std::isspace(static_cast<unsigned char>(*begin))) ++begin;
    // strtoull() accepts a leading minus sign and wraps it into a huge
    // unsigned value. Configuration sizes and thread counts must not do that.
    if (*begin == '-') return std::nullopt;
    errno = 0;
    char* end = nullptr;
    unsigned long long value = std::strtoull(begin, &end, base);
    if (errno || end == begin) return std::nullopt;
    while (*end == ' ' || *end == '\n') ++end;
    if (*end != '\0') return std::nullopt;
    return static_cast<uint64_t>(value);
}

inline size_t envSize(const char* name, size_t fallback) {
    const char* value = std::getenv(name);
    if (!value || !*value) return fallback;
    auto parsed = parseUnsigned(value, 10);
    if (!parsed || *parsed > std::numeric_limits<size_t>::max()) {
        LOG(WARNING) << "OBMM: ignoring invalid " << name << "=" << value;
        return fallback;
    }
    return static_cast<size_t>(*parsed);
}

// Size of the open OBMM device: the hex `size` sysfs attribute, else the end
// offset of the node (also what a regular file used as a stand-in device
// reports). A size that cannot be probed must come from the deployment, and
// only for the exported device; a mirror is never sized by that override.
inline uint64_t probeDeviceSize(const std::string& path, int fd,
                                uint64_t override) {
    const auto slash = path.rfind('/');
    const std::string node =
        slash == std::string::npos ? path : path.substr(slash + 1);
    std::ifstream sysfs("/sys/devices/obmm/" + node + "/size");
    std::string text;
    if (sysfs && std::getline(sysfs, text)) {
        if (auto size = parseUnsigned(text, 16)) {
            return override && override < *size ? override : *size;
        }
    }
    off_t end = lseek(fd, 0, SEEK_END);
    if (end > 0) {
        const auto size = static_cast<uint64_t>(end);
        return override && override < size ? override : size;
    }
    return override;
}

// Every device is opened for a noncacheable (O_SYNC) mapping: peers reach it
// through noncacheable mirrors and OBMM keeps no cache coherence across
// nodes, so a cacheable mapping would need obmm_set_ownership() around every
// access.
inline int openDevice(const std::string& path) {
    return open(path.c_str(), O_RDWR | O_CLOEXEC | O_SYNC);
}

// Identifies the device node behind a path, so that a node the deployment
// replaced at the same path is not mistaken for the mapped or locked one.
struct NodeIdentity {
    uint64_t dev = 0;
    uint64_t ino = 0;
    uint64_t rdev = 0;
    bool operator==(const NodeIdentity&) const = default;
};

inline NodeIdentity identityOf(const struct stat& st) {
    return NodeIdentity{static_cast<uint64_t>(st.st_dev),
                        static_cast<uint64_t>(st.st_ino),
                        static_cast<uint64_t>(st.st_rdev)};
}

// The exclusive owner of an exported device node: holds an flock() on an open
// file description until the last reference is dropped, which is when the
// device is released. Closing the descriptor releases the lock. A forked
// child inherits the descriptor, so the device stays locked until the child
// exits as well.
struct DeviceLock {
    DeviceLock(std::string device_path, int descriptor, NodeIdentity node)
        : path(std::move(device_path)), fd(descriptor), identity(node) {}
    ~DeviceLock() {
        if (fd >= 0) close(fd);
    }
    DeviceLock(const DeviceLock&) = delete;
    DeviceLock& operator=(const DeviceLock&) = delete;

    const std::string path;
    const int fd;
    const NodeIdentity identity;
    // The process that took the lock; a forked child shares the lock but
    // does not own the device.
    const pid_t pid = getpid();
    // What the header of the device says, so that this process can answer a
    // handshake without reading device memory.
    const uint64_t boot_id = randomBootId();
    // False until this process has written the header through one of its
    // mappings of the device. The allocator and the transport map the device
    // separately; writing the same header twice is harmless.
    bool header_written = false;

   private:
    static uint64_t randomBootId() {
        std::random_device random;
        const uint64_t id = (static_cast<uint64_t>(random()) << 32) | random();
        return id ? id : 1;
    }
};

inline std::mutex& deviceLockMutex() {
    static std::mutex mutex;
    return mutex;
}
// Guarded by deviceLockMutex().
inline std::map<std::string, std::weak_ptr<DeviceLock>>& deviceLocks() {
    static std::map<std::string, std::weak_ptr<DeviceLock>> locks;
    return locks;
}

// A device belongs to one process. Returns the lock this process already
// holds on the node behind `path`, or takes it; returns nullptr and sets
// `error` when another process holds it or the device cannot be opened. The
// allocator and the transport of one process share one lock, although each
// opens the device itself. The lock is matched by node, not by path: when a
// path names a new node, that node is locked and gets its own header.
inline std::shared_ptr<DeviceLock> acquireDeviceLock(const std::string& path,
                                                     std::string& error) {
    std::lock_guard<std::mutex> lock(deviceLockMutex());
    auto& locks = deviceLocks();
    const int fd = openDevice(path);
    if (fd < 0) {
        error = std::string("cannot open it: ") + std::strerror(errno);
        return nullptr;
    }
    struct stat st{};
    if (fstat(fd, &st)) {
        error = std::string("cannot stat it: ") + std::strerror(errno);
        close(fd);
        return nullptr;
    }
    auto it = locks.find(path);
    if (it != locks.end()) {
        auto held = it->second.lock();
        // A forked child inherits the entry, but the lock belongs to its
        // parent: take the lock anew below.
        if (held && held->pid == getpid() && held->identity == identityOf(st)) {
            close(fd);
            return held;
        }
        locks.erase(it);
    }
    if (flock(fd, LOCK_EX | LOCK_NB)) {
        const int saved = errno;
        close(fd);
        error = saved == EWOULDBLOCK ? "another process exports it"
                                     : std::strerror(saved);
        return nullptr;
    }
    auto device_lock = std::make_shared<DeviceLock>(path, fd, identityOf(st));
    locks[path] = device_lock;
    return device_lock;
}

}  // namespace obmm
}  // namespace mooncake

#endif  // OBMM_DEVICE_H
