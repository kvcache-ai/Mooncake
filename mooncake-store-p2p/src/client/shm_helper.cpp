#include "client/shm_helper.h"

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <utility>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <glog/logging.h>

#include "common/client_buffer_allocation.h"

namespace mooncake {

std::mutex ShmHelper::shm_mutex_;

static int memfd_create_wrapper(const char* name, unsigned int flags) {
#ifdef __NR_memfd_create
    return syscall(__NR_memfd_create, name, flags);
#else
    return -1;  // Or appropriate fallback/error
#endif
}

ShmHelper* ShmHelper::getInstance() {
    static ShmHelper instance;
    return &instance;
}

ShmHelper::ShmHelper() {
    const char* hp = std::getenv("MC_STORE_USE_HUGEPAGE");
    use_hugepage_ = (hp != nullptr);
}

ShmHelper::~ShmHelper() { cleanup(); }

bool ShmHelper::cleanup() {
    std::lock_guard<std::mutex> lock(shm_mutex_);
    bool ret = true;
    for (auto& shm : shms_) {
        if (shm->fd != -1) {
            close(shm->fd);
            shm->fd = -1;
        }
        if (shm->base_addr) {
            if (munmap(shm->base_addr, shm->size) == -1) {
                LOG(ERROR) << "Failed to unmap shared memory: "
                           << strerror(errno);
                ret = false;
            }
            shm->base_addr = nullptr;
        }
    }
    shms_.clear();
    return ret;
}

void* ShmHelper::allocate(size_t size) {
    std::lock_guard<std::mutex> lock(shm_mutex_);

    const size_t requested_size = size;
    unsigned int flags = MFD_CLOEXEC;
    if (use_hugepage_) {
        const auto page = get_hugepage_size_from_env(&flags, true);
        if (page && size > SIZE_MAX - (page - 1)) {
            LOG(ERROR) << "SHM alignment overflow, size=" << size
                       << ", page=" << page;
            throw std::overflow_error("SHM alignment overflow");
        }
        size = align_up(size, page);
        LOG(INFO) << "Using huge pages for shared memory, size: " << size;
    }
    if (size == 0 || !std::in_range<off_t>(size)) {
        LOG(ERROR) << "Invalid SHM file length: " << size;
        throw std::invalid_argument("Invalid SHM file length");
    }

    // Create memfd
    int fd = memfd_create_wrapper(MOONCAKE_SHM_NAME, flags);
    if (fd == -1) {
        std::string extra_msg =
            use_hugepage_ ? " (Check /proc/sys/vm/nr_hugepages?)" : "";
        throw std::runtime_error("Failed to create anonymous shared memory" +
                                 extra_msg + ": " +
                                 std::string(strerror(errno)));
    }

    // Set size
    if (ftruncate(fd, size) == -1) {
        close(fd);
        throw std::runtime_error("Failed to set shared memory size: " +
                                 std::string(strerror(errno)));
    }

    // Map memory
    void* base_addr = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                           MAP_SHARED | MAP_POPULATE, fd, 0);
    if (base_addr == MAP_FAILED) {
        close(fd);
        throw std::runtime_error("Failed to map shared memory: " +
                                 std::string(strerror(errno)));
    }

    auto shm = std::make_shared<ShmSegment>();
    shm->fd = fd;
    shm->base_addr = base_addr;
    shm->size = size;
    shm->requested_size = requested_size;
    shm->is_hugetlb = (flags & MFD_HUGETLB) != 0;
    shm->name = MOONCAKE_SHM_NAME;
    shm->registered = false;
    shms_.push_back(shm);

    return base_addr;
}

std::shared_ptr<ShmHelper::ShmSegment> ShmHelper::get_shm(void* addr) {
    return find_segment(addr, /*include_padding=*/false);
}

std::shared_ptr<ShmHelper::ShmSegment> ShmHelper::get_mapping_for_registration(
    void* addr) {
    return find_segment(addr, /*include_padding=*/true);
}

std::shared_ptr<ShmHelper::ShmSegment> ShmHelper::find_segment(
    void* addr, bool include_padding) {
    std::lock_guard<std::mutex> lock(shm_mutex_);
    const auto address = reinterpret_cast<uintptr_t>(addr);
    for (const auto& shm : shms_) {
        const auto base = reinterpret_cast<uintptr_t>(shm->base_addr);
        const size_t size = include_padding ? shm->size : shm->requested_size;
        if (address >= base && address - base < size) {
            return shm;
        }
    }
    return nullptr;
}

int ShmHelper::free(void* addr) {
    std::lock_guard<std::mutex> lock(shm_mutex_);
    for (auto it = shms_.begin(); it != shms_.end(); ++it) {
        if ((*it)->base_addr == addr) {
            if ((*it)->fd != -1) {
                close((*it)->fd);
            }
            if ((*it)->base_addr &&
                munmap((*it)->base_addr, (*it)->size) == -1) {
                LOG(ERROR) << "Failed to unmap shared memory during free: "
                           << strerror(errno);
                return -1;
            }
            LOG(INFO) << "Freed shared memory at " << addr
                      << ", size: " << (*it)->size;
            shms_.erase(it);
            return 0;
        }
    }
    LOG(ERROR) << "Attempted to free unknown shared memory address: " << addr;
    return -1;
}

}  // namespace mooncake
