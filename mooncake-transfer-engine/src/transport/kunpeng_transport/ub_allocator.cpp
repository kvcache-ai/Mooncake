#include <sys/mman.h>
#include <sys/stat.h>

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include <glog/logging.h>
#include <numa.h>

#include "ub_allocator.h"
#include "transport/kunpeng_transport/obmm/obmm_device.h"

namespace mooncake {
struct UbStoreMemRange {
    void* base;
    size_t size;
};
std::mutex g_ub_store_mem_mutex;
std::vector<UbStoreMemRange> g_ub_store_mem_ranges;

namespace {

// Memory handed out from the local exported OBMM device when UbTransport runs
// the OBMM backend: peers reach only memory inside that device, so the Store
// segments allocated for protocol "ub" must live there.
// The device belongs to the deployment; its mapping stays until process exit,
// so a pointer handed out is never invalidated by a later remap.
class ObmmDevicePool {
   public:
    ObmmDevicePool(std::string path, dev_t dev, ino_t ino, char* base,
                   size_t size, std::shared_ptr<obmm::DeviceLock> device_lock)
        : path_(std::move(path)),
          dev_(dev),
          ino_(ino),
          base_(base),
          size_(size),
          device_lock_(std::move(device_lock)) {
        // The first bytes of the device carry its header (see
        // obmm::DeviceHeader) and are never allocated.
        free_[obmm::kDeviceHeaderSize] = size - obmm::kDeviceHeaderSize;
    }

    const std::string& path() const { return path_; }
    // Whether the path still names the node this pool maps.
    bool maps(const std::string& path, const struct stat& st) const {
        return path == path_ && st.st_dev == dev_ && st.st_ino == ino_;
    }
    size_t size() const { return size_; }

    // First fit. Returns nullptr when no free range can hold the request.
    void* allocate(size_t alignment, size_t length) {
        if (length == 0) return nullptr;
        if (alignment == 0) alignment = 1;
        for (auto it = free_.begin(); it != free_.end(); ++it) {
            const size_t offset = it->first;
            const size_t span = it->second;
            const uintptr_t addr = reinterpret_cast<uintptr_t>(base_) + offset;
            const size_t pad = (alignment - addr % alignment) % alignment;
            if (pad > span || length > span - pad) continue;
            free_.erase(it);
            if (pad) free_[offset] = pad;
            const size_t tail = span - pad - length;
            if (tail) free_[offset + pad + length] = tail;
            used_[offset + pad] = length;
            return base_ + offset + pad;
        }
        return nullptr;
    }

    bool owns(void* ptr) const {
        auto* p = static_cast<char*>(ptr);
        return p >= base_ && p < base_ + size_;
    }

    // Returns the length of the released block, 0 if ptr is not one.
    size_t release(void* ptr) {
        const size_t offset = static_cast<char*>(ptr) - base_;
        auto it = used_.find(offset);
        if (it == used_.end()) return 0;
        size_t start = offset, length = it->second;
        used_.erase(it);
        auto next = free_.lower_bound(start);
        if (next != free_.end() && next->first == start + length) {
            length += next->second;
            next = free_.erase(next);
        }
        if (next != free_.begin()) {
            auto prev = std::prev(next);
            if (prev->first + prev->second == start) {
                start = prev->first;
                length += prev->second;
                free_.erase(prev);
            }
        }
        free_[start] = length;
        return length;
    }

   private:
    const std::string path_;
    const dev_t dev_;
    const ino_t ino_;
    char* const base_;
    const size_t size_;
    // Keeps the device owned by this process for as long as the pool lives.
    const std::shared_ptr<obmm::DeviceLock> device_lock_;
    std::map<size_t, size_t> free_;            // offset -> length
    std::unordered_map<size_t, size_t> used_;  // offset -> length
};

// Guarded by g_obmm_pool_mutex. One pool per device node; the path is read
// on every allocation so it follows MC_UB_OBMM_DEV_PATH. Pools are never
// removed, since a pool's mapping outlives its device (see ObmmDevicePool).
std::mutex g_obmm_pool_mutex;
std::vector<std::unique_ptr<ObmmDevicePool>> g_obmm_pools;

ObmmDevicePool* obmm_pool_locked(const std::string& path) {
    // One device belongs to one process: a second process that names the same
    // device in MC_UB_OBMM_DEV_PATH fails here instead of allocating over the
    // first one's memory. The lock comes first, so that no header is written
    // into a device another process owns.
    std::string error;
    auto device_lock = obmm::acquireDeviceLock(path, error);
    if (!device_lock) {
        LOG(ERROR) << "UB: cannot allocate from OBMM device " << path << ": "
                   << error;
        return nullptr;
    }
    const int fd = obmm::openDevice(path);
    if (fd < 0) {
        PLOG(ERROR) << "UB: cannot open OBMM device " << path;
        return nullptr;
    }
    struct stat st{};
    if (fstat(fd, &st)) {
        PLOG(ERROR) << "UB: cannot stat OBMM device " << path;
        close(fd);
        return nullptr;
    }
    for (auto& pool : g_obmm_pools) {
        if (pool->maps(path, st)) {
            close(fd);
            return pool.get();
        }
    }
    const uint64_t size = obmm::probeDeviceSize(
        path, fd, obmm::envSize("MC_UB_OBMM_DEV_SIZE", 0));
    if (size <= obmm::kDeviceHeaderSize) {
        close(fd);
        LOG(ERROR) << "UB: OBMM device " << path << " has " << size
                   << " bytes, too few for its header and a buffer (check "
                      "MC_UB_OBMM_DEV_SIZE)";
        return nullptr;
    }
    void* base = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (base == MAP_FAILED) {
        PLOG(ERROR) << "UB: mmap of OBMM device " << path << " (" << size
                    << " bytes) failed";
        return nullptr;
    }
    if (!device_lock->header_written) {
        obmm::writeDeviceHeader(base, device_lock->boot_id, device_lock->pid);
        device_lock->header_written = true;
    }
    LOG(INFO) << "UB: allocating from OBMM device " << path << " size=" << size;
    g_obmm_pools.push_back(std::make_unique<ObmmDevicePool>(
        path, st.st_dev, st.st_ino, static_cast<char*>(base), size,
        std::move(device_lock)));
    return g_obmm_pools.back().get();
}

void* obmm_allocate_memory(size_t alignment, size_t total_size) {
    const std::string path = obmm::exportedDevicePath();
    if (path.empty()) {
        LOG(ERROR) << "UB: MC_UB_BACKEND=obmm needs MC_UB_OBMM_DEV_PATH to "
                      "name the local exported OBMM device";
        return nullptr;
    }
    std::lock_guard<std::mutex> lock(g_obmm_pool_mutex);
    ObmmDevicePool* pool = obmm_pool_locked(path);
    if (!pool) return nullptr;
    void* ptr = pool->allocate(alignment, total_size);
    if (!ptr) {
        // No fallback to DRAM: peers could not reach a segment placed there.
        LOG(ERROR) << "UB: OBMM device " << path << " (" << pool->size()
                   << " bytes) has no free range of " << total_size
                   << " bytes; it must hold the Store's global segment";
        return nullptr;
    }
    LOG(INFO) << "UB: allocated " << total_size << " bytes from OBMM device "
              << path << " at " << ptr;
    return ptr;
}

// Returns true if ptr came from an OBMM device pool.
bool obmm_free_memory(void* ptr) {
    std::lock_guard<std::mutex> lock(g_obmm_pool_mutex);
    for (auto& pool : g_obmm_pools) {
        if (!pool->owns(ptr)) continue;
        if (!pool->release(ptr)) {
            LOG(ERROR) << "UB: " << ptr << " is not an allocation of OBMM "
                       << "device " << pool->path();
        }
        return true;
    }
    return false;
}

}  // namespace

size_t remove_store_memory_range(void* ptr) {
    std::lock_guard<std::mutex> store_lock(g_ub_store_mem_mutex);

    auto it = std::find_if(
        g_ub_store_mem_ranges.begin(), g_ub_store_mem_ranges.end(),
        [ptr](const UbStoreMemRange& range) { return range.base == ptr; });

    if (it == g_ub_store_mem_ranges.end()) {
        LOG(ERROR) << "failed for UB protocol, addr at " << ptr;
        return 0;
    }

    size_t sz = it->size;
    g_ub_store_mem_ranges.erase(it);
    return sz;
}

static void* record_store_memory(void* ptr, size_t alignment,
                                 size_t total_size) {
    if (!ptr) {
        LOG(ERROR) << "failed for UB protocol, size=" << total_size
                   << ", alignment : " << alignment;
        return nullptr;
    }
    LOG(INFO) << "UB:  allocated total size : " << total_size
              << ", alignment : " << alignment << " addr at " << ptr;

    std::lock_guard<std::mutex> store_lock(g_ub_store_mem_mutex);
    g_ub_store_mem_ranges.push_back({ptr, total_size});

    return ptr;
}

void* ub_allocate_memory(size_t alignment, size_t total_size) {
    void* ptr = obmm::backendSelected()
                    ? obmm_allocate_memory(alignment, total_size)
                    : numa_alloc_local(total_size);
    return record_store_memory(ptr, alignment, total_size);
}

void* ub_allocate_local_memory(size_t alignment, size_t total_size) {
    return record_store_memory(numa_alloc_local(total_size), alignment,
                               total_size);
}

void ub_free_memory(void* ptr) {
    if (!ptr) {
        return;
    }
    auto size = remove_store_memory_range(ptr);
    if (!obmm_free_memory(ptr)) numa_free(ptr, size);
    LOG(INFO) << "UB: freed  bytes at " << ptr;
}

bool ub_is_store_memory(void* addr, size_t length) {
    if (!addr || length == 0) return false;
    auto addr_start = reinterpret_cast<uintptr_t>(addr);
    uintptr_t addr_end = addr_start + length;
    std::lock_guard<std::mutex> lock(g_ub_store_mem_mutex);
    for (const auto& range : g_ub_store_mem_ranges) {
        auto range_start = reinterpret_cast<uintptr_t>(range.base);
        uintptr_t range_end = range_start + range.size;
        if (addr_start >= range_start && addr_end <= range_end) {
            return true;
        }
    }
    return false;
}

}  // namespace mooncake
