#include "common/client_buffer_allocation.h"

#include <cerrno>
#include <cstring>
#include <optional>
#include <sys/mman.h>
#include <unistd.h>

#include <glog/logging.h>

namespace mooncake {

// Compute the mmap/munmap size for the fallback (non-arena) path.
// Used by both allocate_buffer_mmap_memory and free_buffer_mmap_memory
// so they agree on the mapping size.
static std::optional<size_t> mmap_map_size(size_t total_size,
                                           size_t hugepage_size) {
    const size_t page_size =
        hugepage_size > 0 ? hugepage_size : static_cast<size_t>(getpagesize());
    const auto map_size = try_align_to_page(total_size, page_size);
    if (!map_size) {
        LOG(ERROR) << "mmap size alignment overflow, size=" << total_size
                   << ", page=" << page_size;
    }
    return map_size;
}

void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment) {
    if (total_size == 0) {
        LOG(ERROR) << "Total size must be greater than 0 for mmap";
        return nullptr;
    }

    unsigned int flags = MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE;
    const size_t hugepage_size = get_hugepage_size_from_env(&flags);
    const auto map_size = mmap_map_size(total_size, hugepage_size);
    if (!map_size) return nullptr;
    const size_t guaranteed_alignment =
        hugepage_size > 0 ? hugepage_size : static_cast<size_t>(getpagesize());
    if (alignment > guaranteed_alignment) {
        LOG_FIRST_N(WARNING, 3)
            << "Fallback mmap cannot honor alignment=" << alignment
            << " (guaranteed=" << guaranteed_alignment
            << "); pointer may be under-aligned"
            << " (further warnings suppressed)";
    }

    void* ptr = mmap(nullptr, *map_size, PROT_READ | PROT_WRITE, flags, -1, 0);
    if (ptr == MAP_FAILED) {
        LOG(ERROR) << "mmap failed, size=" << *map_size << ", errno=" << errno
                   << " (" << strerror(errno) << ")";
        return nullptr;
    }

    VLOG(1) << "Allocated " << total_size << " bytes via mmap() at " << ptr;
    return ptr;
}

void free_buffer_mmap_memory(void* ptr, size_t total_size) {
    if (!ptr || total_size == 0) {
        return;
    }

    // Direct mmap allocation - safe to unmap
    const auto map_size =
        mmap_map_size(total_size, get_hugepage_size_from_env());
    if (!map_size) return;
    if (munmap(ptr, *map_size) != 0) {
        LOG(ERROR) << "munmap hugepage failed, size=" << *map_size
                   << ", errno=" << errno << " (" << strerror(errno) << ")";
    } else {
        VLOG(1) << "Freed direct mmap allocation at " << ptr
                << ", size=" << *map_size;
    }
}

}  // namespace mooncake
