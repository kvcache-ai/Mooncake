#include "common/client_buffer_allocation.h"

#include "common/utils.h"

#include <cstdlib>
#include <glog/logging.h>

#ifdef USE_ASCEND_DIRECT
#include "ascend_allocator.h"
#endif

namespace mooncake {

size_t get_hugepage_size_from_env(unsigned int* out_flags, bool use_memfd) {
    const char* use_hp_env = std::getenv("MC_STORE_USE_HUGEPAGE");
    if (use_hp_env == nullptr) {
        return 0;
    }

    constexpr size_t SZ_2MB = 2 * 1024 * 1024;
    constexpr size_t SZ_1GB = 1024 * 1024 * 1024;

    size_t size = SZ_2MB;  // Default to 2MB

    const char* size_env = std::getenv("MC_STORE_HUGEPAGE_SIZE");
    if (size_env != nullptr) {
        size_t parsed_size = string_to_byte_size(size_env);

        if (parsed_size == SZ_2MB || parsed_size == SZ_1GB) {
            size = parsed_size;
        } else {
            LOG(WARNING) << "Invalid MC_STORE_HUGEPAGE_SIZE='" << size_env
                         << "'. Supported: 2MB, 1GB. Fallback to 2MB.";
            size = SZ_2MB;
        }
    }

    if (out_flags != nullptr) {
        if (use_memfd) {
            *out_flags |= MFD_HUGETLB;
        } else {
            *out_flags |= MAP_HUGETLB;
        }

        // Add size specific flag
        if (size == SZ_2MB) {
            if (use_memfd) {
                *out_flags |= MFD_HUGE_2MB;
            } else {
                *out_flags |= MAP_HUGE_2MB;
            }
        } else if (size == SZ_1GB) {
            if (use_memfd) {
                *out_flags |= MFD_HUGE_1GB;
            } else {
                *out_flags |= MAP_HUGE_1GB;
            }
        }
        LOG(INFO) << "Using hugepage size: "
                  << (size == SZ_2MB ? "2MB" : "1GB");
    }

    return size;
}

void* allocate_buffer_allocator_memory(size_t total_size,
                                       const std::string& protocol,
                                       size_t alignment) {
    if (alignment == kDefaultBufferAlignment && total_size < alignment) {
        LOG(ERROR) << "Total size must be at least " << alignment;
        return nullptr;
    }
#ifdef USE_ASCEND_DIRECT
    if (protocol == "ascend" && total_size > 0) {
        return ascend_allocate_memory(total_size, protocol);
    }
#endif
    // Allocate aligned memory
    return aligned_alloc(alignment, total_size);
}

void free_memory(const std::string& protocol, void* ptr) {
#ifdef USE_ASCEND_DIRECT
    if (protocol == "ascend") {
        return ascend_free_memory(protocol, ptr);
    }
#endif
    free(ptr);
}

}  // namespace mooncake
