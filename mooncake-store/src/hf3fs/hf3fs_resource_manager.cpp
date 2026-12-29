#include "hf3fs/hf3fs.h"

#include <atomic>

namespace mooncake {
// ============================================================================
// USRBIO Resource manager Implementation
// ============================================================================
bool ThreadUSRBIOResource::Initialize(const Hf3fsConfig &config) {
    if (initialized) {
        return true;
    }

    this->config_ = config;

    // Create shared memory
    int ret = hf3fs_iovcreate(&iov_, config.mount_root.c_str(), config.iov_size,
                              0, -1);
    if (ret < 0) {
        return false;
    }

    // Create read I/O ring
    ret = hf3fs_iorcreate4(&ior_read_, config.mount_root.c_str(),
                           config.ior_entries, true, config.io_depth,
                           config.ior_timeout, -1, 0);
    if (ret < 0) {
        hf3fs_iovdestroy(&iov_);
        return false;
    }

    // Create write I/O ring
    ret = hf3fs_iorcreate4(&ior_write_, config.mount_root.c_str(),
                           config.ior_entries, false, config.io_depth,
                           config.ior_timeout, -1, 0);
    if (ret < 0) {
        hf3fs_iordestroy(&ior_read_);
        hf3fs_iovdestroy(&iov_);
        return false;
    }

    initialized = true;
    return true;
}

void ThreadUSRBIOResource::Cleanup() {
    if (!initialized) {
        return;
    }

    // Destroy USRBIO resources
    hf3fs_iordestroy(&ior_write_);
    hf3fs_iordestroy(&ior_read_);
    hf3fs_iovdestroy(&iov_);

    initialized = false;
}

namespace {
struct ThreadResourceCache {
    uint64_t manager_id = 0;
    uint64_t epoch = 0;
    ThreadUSRBIOResource *resource = nullptr;
};

thread_local ThreadResourceCache g_thread_cache;
std::atomic<uint64_t> next_manager_id{1};
}  // namespace

USRBIOResourceManager::USRBIOResourceManager()
    : cache_id_(next_manager_id.fetch_add(1, std::memory_order_relaxed)) {}

void USRBIOResourceManager::setDefaultParams(const Hf3fsConfig &config) {
    std::lock_guard<std::mutex> lock(resource_map_mutex);
    default_config_ = config;
}

struct ThreadUSRBIOResource *USRBIOResourceManager::getThreadResourceLocked(
    const Hf3fsConfig &config, uint64_t current_epoch) {
    auto &resource = thread_resources[std::this_thread::get_id()];
    if (!resource) resource = std::make_unique<ThreadUSRBIOResource>();
    if (resource->initialized && resource->epoch_ != current_epoch) {
        resource->Cleanup();
    }
    // Cleanup() invalidates the fast path. Failed initialization is retried on
    // the next lookup, without caching a partially initialized resource.
    if (!resource->Initialize(config)) return nullptr;
    resource->epoch_ = current_epoch;
    g_thread_cache = {cache_id_, current_epoch, resource.get()};
    return resource.get();
}

// Like the I/O using the returned pointer, lookup must not race destruction
// of this manager. TLS borrows resources; it never extends their lifetime.
struct ThreadUSRBIOResource *USRBIOResourceManager::getThreadResource(
    const Hf3fsConfig &config) {
    const uint64_t current_epoch = epoch_.load(std::memory_order_acquire);

    // Check identity and epoch before dereferencing the borrowed pointer: a
    // previous manager may have been destroyed even at the same address, or
    // invalidateAll() may have retired stale mount resources.
    if (g_thread_cache.manager_id == cache_id_ &&
        g_thread_cache.epoch == current_epoch &&
        g_thread_cache.resource != nullptr &&
        g_thread_cache.resource->initialized) {
        return g_thread_cache.resource;
    }

    std::lock_guard<std::mutex> lock(resource_map_mutex);
    return getThreadResourceLocked(config, current_epoch);
}

struct ThreadUSRBIOResource *USRBIOResourceManager::getThreadResource() {
    const uint64_t current_epoch = epoch_.load(std::memory_order_acquire);

    if (g_thread_cache.manager_id == cache_id_ &&
        g_thread_cache.epoch == current_epoch &&
        g_thread_cache.resource != nullptr &&
        g_thread_cache.resource->initialized) {
        return g_thread_cache.resource;
    }

    std::lock_guard<std::mutex> lock(resource_map_mutex);
    return getThreadResourceLocked(default_config_, current_epoch);
}

std::unique_ptr<ThreadUSRBIOResource>
USRBIOResourceManager::detachCurrentThreadResource() {
    if (g_thread_cache.manager_id == cache_id_) {
        g_thread_cache = {};
    }
    std::lock_guard<std::mutex> lock(resource_map_mutex);
    auto it = thread_resources.find(std::this_thread::get_id());
    if (it == thread_resources.end()) {
        return nullptr;
    }
    auto detached = std::move(it->second);
    thread_resources.erase(it);
    return detached;
}

void USRBIOResourceManager::invalidateAll() {
    epoch_.fetch_add(1, std::memory_order_release);
}

USRBIOResourceManager::~USRBIOResourceManager() = default;

}  // namespace mooncake
