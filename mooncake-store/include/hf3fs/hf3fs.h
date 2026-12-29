#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <mutex>
#include <thread>
#include <hf3fs_usrbio.h>

namespace mooncake {

// Forward declaration of USRBIOResourceManager
struct Hf3fsConfig {
    static constexpr int kDefaultIoWaitTimeoutMs = 30000;

    // 3FS cluster related parameters

    // USRBIO related parameters
    std::string mount_root = "/";  // Mount point root directory
    size_t iov_size = 32 << 20;    // Shared memory size (32MB)
    size_t ior_entries = 16;       // Maximum number of requests in IO ring
    //`0` for no control with I/O depth.
    // If greater than 0, then only when `io_depth` I/O requests are in queue,
    // they will be issued to server as a batch. If smaller than 0, then USRBIO
    // will wait for at most `-io_depth` I/O requests are in queue and issue
    // them in one batch. If io_depth is 0, then USRBIO will issue all the
    // prepared I/O requests to server ASAP.
    size_t io_depth = 0;  // IO batch processing depth
    int ior_timeout = 0;  // IO timeout (milliseconds)
    // Client-side timeout for hf3fs_wait_for_ios() in milliseconds.
    int io_wait_timeout_ms = kDefaultIoWaitTimeoutMs;
};

class USRBIOResourceManager {
   public:
    USRBIOResourceManager();

    void setDefaultParams(const Hf3fsConfig &config);

    struct ThreadUSRBIOResource *getThreadResource(const Hf3fsConfig &config);

    struct ThreadUSRBIOResource *getThreadResource();

    // Detaches the calling thread's resource from this manager and clears its
    // TLS fast-path entry without invoking Cleanup(). Callers can defer
    // destruction to a recovery thread after an I/O timeout so the request
    // thread never blocks on FUSE unlink() inside hf3fs_iordestroy().
    std::unique_ptr<struct ThreadUSRBIOResource> detachCurrentThreadResource();

    // Advances the resource epoch so every thread lazily cleans up and
    // reinitializes its USRBIO rings/iov on its next getThreadResource() call.
    void invalidateAll();

    uint64_t currentEpoch() const {
        return epoch_.load(std::memory_order_acquire);
    }

    ~USRBIOResourceManager();

   private:
    USRBIOResourceManager(const USRBIOResourceManager &) = delete;
    USRBIOResourceManager &operator=(const USRBIOResourceManager &) = delete;
    struct ThreadUSRBIOResource *getThreadResourceLocked(
        const Hf3fsConfig &config, uint64_t current_epoch);

    Hf3fsConfig default_config_;

    // Unique across manager lifetimes, including reuse of the same address.
    const uint64_t cache_id_;

    // Generation bumped by invalidateAll() after a 3FS hang or remount.
    std::atomic<uint64_t> epoch_{1};

    // Thread resources map protection lock
    std::mutex resource_map_mutex;

    // ThreadID to resource mapping
    std::unordered_map<std::thread::id,
                       std::unique_ptr<struct ThreadUSRBIOResource>>
        thread_resources;
};

// Thread level USRBIO resource structure
struct ThreadUSRBIOResource {
    // USRBIO resources
    struct hf3fs_iov iov_;
    struct hf3fs_ior ior_read_;
    struct hf3fs_ior ior_write_;

    // Resource initialization status
    bool initialized;

    // Epoch at which this resource was initialized.
    uint64_t epoch_ = 0;

    // Resource belongs to parameters
    Hf3fsConfig config_;

    ThreadUSRBIOResource() : initialized(false) {}

    // Initialize resource
    bool Initialize(const Hf3fsConfig &config);

    // Cleanup resource
    void Cleanup();

    ~ThreadUSRBIOResource() { Cleanup(); }
};

}  // namespace mooncake
