#include "client/shm_helper.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <glog/logging.h>

#include "common/client_buffer_allocation.h"
#include "common/types.h"
#include "config/hugepage_config.h"
#include "environ.h"

namespace mooncake {

std::mutex ShmHelper::shm_mutex_;

static int MemfdCreateWrapper(const char* name, unsigned int flags) {
#ifdef __NR_memfd_create
    return syscall(__NR_memfd_create, name, flags);
#else
    return -1;  // Or appropriate fallback/error
#endif
}

ShmHelper* ShmHelper::get_instance() {
    static ShmHelper instance;
    return &instance;
}

ShmHelper::ShmHelper() {
    use_hugepage_ = HugepageConfig::is_enabled_from_environment();
}

ShmHelper::~ShmHelper() { cleanup(); }

static unsigned int GetShmPrefaultThreads() {
    constexpr EnvironmentVariable<unsigned int> PREFAULT_THREADS{
        "MC_SHM_PREFAULT_THREADS"};
    constexpr unsigned int MAX_THREADS = 32;
    const auto threads = Environ::ReadOr(PREFAULT_THREADS, 0U);
    if (threads > MAX_THREADS) {
        LOG(WARNING) << PREFAULT_THREADS.name << '=' << threads
                     << " exceeds the thread limit, using " << MAX_THREADS;
    }
    return std::min(threads, MAX_THREADS);
}

static void ParallelPrefaultRange(void* base, size_t len,
                                  unsigned int n_threads) {
    if (n_threads <= 1) {
        std::memset(base, 0, len);
        return;
    }
    constexpr size_t PAGE_BYTES = 4096;
    const size_t raw = (len + static_cast<size_t>(n_threads) - 1) /
                       static_cast<size_t>(n_threads);
    const size_t chunk = ((raw + PAGE_BYTES - 1) / PAGE_BYTES) * PAGE_BYTES;

    auto* p = static_cast<uint8_t*>(base);
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(n_threads));
    const size_t first_len = std::min(chunk, len);

    for (size_t off = first_len; off < len; off += chunk) {
        const size_t slen = std::min(chunk, len - off);
        try {
            workers.emplace_back(
                [ptr = p + off, slen] { std::memset(ptr, 0, slen); });
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to start SHM worker at offset " << off
                       << ", prefaulting on the caller thread: " << e.what();
            std::memset(p + off, 0, slen);
        }
    }
    std::memset(p, 0, first_len);
    for (auto& w : workers) {
        if (w.joinable()) w.join();
    }
}

static ErrorCode ReleaseShmSegment(ShmHelper::ShmSegment& shm) {
    // Linux can reuse the fd even if close reports an error. Only retry munmap.
    const int fd = std::exchange(shm.fd, -1);
    if (fd != -1 && close(fd) == -1) {
        const int error = errno;
        LOG(ERROR) << "Failed to close shared memory, fd=" << fd
                   << ", addr=" << shm.base_addr << ", errno=" << error << ": "
                   << strerror(error);
    }
    if (shm.base_addr && munmap(shm.base_addr, shm.size) == -1) {
        const int error = errno;
        LOG(ERROR) << "Failed to unmap shared memory, addr=" << shm.base_addr
                   << ", size=" << shm.size << ", errno=" << error << ": "
                   << strerror(error);
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

bool ShmHelper::cleanup() {
    decltype(shms_) detached;
    {
        std::lock_guard lock(shm_mutex_);
        detached.swap(shms_);
    }
    std::erase_if(detached, [](const auto& shm) {
        if (ReleaseShmSegment(*shm) != ErrorCode::OK) return false;
        shm->base_addr = nullptr;
        return true;
    });
    if (detached.empty()) return true;

    // Keep failed mappings for retry alongside allocations made during cleanup.
    std::lock_guard lock(shm_mutex_);
    if (shms_.empty()) {
        shms_.swap(detached);
    } else {
        shms_.insert(shms_.end(), detached.begin(), detached.end());
    }
    return false;
}

void* ShmHelper::allocate(size_t size) {
    std::lock_guard<std::mutex> lock(shm_mutex_);

    const size_t requested_size = size;
    unsigned int flags = MFD_CLOEXEC;
    if (use_hugepage_) {
        const auto page = GetHugepageSizeFromEnv(&flags, true);
        const auto aligned = TryAlignToPage(size, page);
        if (!aligned) {
            LOG(ERROR) << "SHM alignment overflow, size=" << size
                       << ", page=" << page;
            throw std::overflow_error("SHM alignment overflow");
        }
        size = *aligned;
        LOG(INFO) << "Using huge pages for shared memory, size: " << size;
    }
    if (size == 0 || !std::in_range<off_t>(size)) {
        LOG(ERROR) << "Invalid SHM file length: " << size;
        throw std::invalid_argument("Invalid SHM file length");
    }

    // Opt in to parallel first touch for large, regular-page memfd mappings.
    // Workers inherit the caller's NUMA policy, including MPOL_INTERLEAVE
    // when configured.
    constexpr size_t PARALLEL_MIN_BYTES = 64ULL << 20;  // 64 MiB
    const bool can_prefault = !use_hugepage_ && size >= PARALLEL_MIN_BYTES;
    const auto prefault_threads = can_prefault ? GetShmPrefaultThreads() : 0U;

    // Create memfd
    int fd = MemfdCreateWrapper(MOONCAKE_SHM_NAME, flags);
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

    const bool use_parallel = prefault_threads > 0;
    const int mmap_flags =
        use_parallel ? MAP_SHARED : (MAP_SHARED | MAP_POPULATE);

    void* base_addr =
        mmap(nullptr, size, PROT_READ | PROT_WRITE, mmap_flags, fd, 0);
    if (base_addr == MAP_FAILED) {
        close(fd);
        throw std::runtime_error("Failed to map shared memory: " +
                                 std::string(strerror(errno)));
    }

    auto release_unpublished = [fd, size](void* address) {
        if (munmap(address, size) == -1) {
            const int error = errno;
            LOG(ERROR) << "Failed to unmap unpublished shared memory: "
                       << strerror(error);
        }
        if (close(fd) == -1) {
            const int error = errno;
            LOG(ERROR) << "Failed to close unpublished shared memory: "
                       << strerror(error);
        }
    };
    std::unique_ptr<void, decltype(release_unpublished)> unpublished(
        base_addr, release_unpublished);

    if (use_parallel) {
        auto t0 = std::chrono::steady_clock::now();
        ParallelPrefaultRange(base_addr, size, prefault_threads);
        double elapsed_s =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - t0)
                .count();
        LOG(INFO) << "ShmHelper parallel prefault finished: "
                  << (static_cast<double>(size) / (1024.0 * 1024.0 * 1024.0))
                  << " GiB in " << elapsed_s
                  << "s (threads=" << prefault_threads << ")";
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
    return unpublished.release();
}

std::shared_ptr<ShmHelper::ShmSegment> ShmHelper::get_shm(void* addr) {
    return find_segment_(addr, /*include_padding=*/false);
}

std::shared_ptr<ShmHelper::ShmSegment> ShmHelper::get_mapping_for_registration(
    void* addr) {
    return find_segment_(addr, /*include_padding=*/true);
}

std::shared_ptr<ShmHelper::ShmSegment> ShmHelper::find_segment_(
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
    if (auto shm = get_shm(addr)) {
        std::lock_guard lock(shm_mutex_);
        auto it = std::find(shms_.begin(), shms_.end(), shm);
        if (it != shms_.end() && shm->base_addr == addr) {
            if (ReleaseShmSegment(*shm) != ErrorCode::OK) return -1;
            LOG(INFO) << "Freed shared memory at " << addr
                      << ", size: " << shm->size;
            shms_.erase(it);
            return 0;
        }
    }
    LOG(ERROR) << "Attempted to free unknown shared memory address: " << addr;
    return -1;
}

}  // namespace mooncake
