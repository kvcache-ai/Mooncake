#pragma once

#define MOONCAKE_SHM_NAME "mooncake_shm"

#include <cstddef>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <vector>

namespace mooncake {

class ShmHelper {
   public:
    struct ShmSegment {
        int fd = -1;
        void* base_addr = nullptr;
        size_t size = 0;            // Backing length, including page padding.
        size_t requested_size = 0;  // Bytes requested by the caller.
        std::string name;
        bool registered = false;
        bool is_local = false;
        bool is_hugetlb = false;  // Actual memfd backing for this allocation.

       private:
        friend class ShmHelper;
        std::shared_mutex mapping_mutex_;
        bool active_ = true;  // Guarded by mapping_mutex_.
    };

    // The caller retains the segment while the guard is held. Unlike a
    // shared_ptr alone, this guard prevents free()/cleanup() from unmapping it.
    static std::shared_lock<std::shared_mutex> pin_mapping(
        const std::shared_ptr<ShmSegment>& shm);

    static ShmHelper* get_instance();

    void* allocate(size_t size);
    int free(void* addr);

    bool cleanup();

    // Normal lookup only exposes the caller's requested range.
    std::shared_ptr<ShmSegment> get_shm(void* addr);

    // Registration must distinguish padding from unrelated external memory.
    std::shared_ptr<ShmSegment> get_mapping_for_registration(void* addr);

    const std::vector<std::shared_ptr<ShmSegment>>& get_shms() const {
        return shms_;
    }

    // Host buffers may be registered after setup starts the heartbeat.
    void set_registered(const std::shared_ptr<ShmSegment>& shm, bool value) {
        std::lock_guard<std::mutex> lock(shm_mutex_);
        if (shm) shm->registered = value;
    }

    size_t count_registered() const {
        std::lock_guard<std::mutex> lock(shm_mutex_);
        size_t count = 0;
        for (const auto& shm : shms_) {
            if (shm->registered) ++count;
        }
        return count;
    }

    std::vector<std::shared_ptr<ShmSegment>> get_registered_snapshot() const {
        std::lock_guard<std::mutex> lock(shm_mutex_);
        std::vector<std::shared_ptr<ShmSegment>> registered;
        for (const auto& shm : shms_) {
            if (shm->registered) registered.push_back(shm);
        }
        return registered;
    }

    bool is_hugepage() const { return use_hugepage_; }

    ShmHelper(const ShmHelper&) = delete;
    ShmHelper& operator=(const ShmHelper&) = delete;

   private:
    ShmHelper();
    ~ShmHelper();

    std::shared_ptr<ShmSegment> find_segment_(void* addr, bool include_padding);
    std::vector<std::shared_ptr<ShmSegment>> shms_;
    static std::mutex shm_mutex_;
    bool use_hugepage_ = false;
};

}  // namespace mooncake
