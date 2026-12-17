#include "common/client_buffer_allocation.h"

#include <cerrno>
#include <cstring>
#include <sys/mman.h>
#include <unistd.h>

#include <glog/logging.h>

namespace mooncake {

void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment) {
    size_t mapped_size;
    return allocate_buffer_mmap_memory(total_size, alignment, mapped_size);
}

void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment,
                                  size_t& mapped_size) {
    mapped_size = 0;
    if (total_size == 0) {
        LOG(ERROR) << "Total size must be greater than 0 for mmap";
        return nullptr;
    }

    unsigned int flags = MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE;
    const size_t hugepage_size = get_hugepage_size_from_env(&flags);
    const size_t page_size =
        hugepage_size > 0 ? hugepage_size : static_cast<size_t>(getpagesize());
    const auto map_size = try_align_to_page(total_size, page_size);
    if (!map_size) {
        LOG(ERROR) << "mmap size alignment overflow, size=" << total_size
                   << ", page=" << page_size;
        return nullptr;
    }
    if (alignment > page_size) {
        LOG_FIRST_N(WARNING, 3)
            << "Fallback mmap cannot honor alignment=" << alignment
            << " (guaranteed=" << page_size << "); pointer may be under-aligned"
            << " (further warnings suppressed)";
    }

    void* ptr = mmap(nullptr, *map_size, PROT_READ | PROT_WRITE, flags, -1, 0);
    if (ptr == MAP_FAILED) {
        LOG(ERROR) << "mmap failed, size=" << *map_size << ", errno=" << errno
                   << " (" << strerror(errno) << ")";
        return nullptr;
    }

    mapped_size = *map_size;
    VLOG(1) << "Allocated " << total_size << " bytes via mmap() at " << ptr;
    return ptr;
}

void free_buffer_mmap_memory(void* ptr, size_t mapped_size) {
    if (!ptr || mapped_size == 0) {
        return;
    }

    if (munmap(ptr, mapped_size) != 0) {
        LOG(ERROR) << "munmap hugepage failed, size=" << mapped_size
                   << ", errno=" << errno << " (" << strerror(errno) << ")";
    } else {
        VLOG(1) << "Freed direct mmap allocation at " << ptr
                << ", size=" << mapped_size;
    }
}

}  // namespace mooncake
