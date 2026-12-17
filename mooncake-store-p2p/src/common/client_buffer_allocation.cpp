#include "common/client_buffer_allocation.h"

#include "config/hugepage_config.h"

#include <cstdlib>
#include <glog/logging.h>

#ifdef USE_ASCEND_DIRECT
#include "ascend_allocator.h"
#endif

namespace mooncake {

size_t get_hugepage_size_from_env(unsigned int* out_flags, bool use_memfd) {
    const HugepageConfig config = HugepageConfig::FromEnvironment();
    if (!config.enabled) {
        return 0;
    }

    const size_t size = config.page_size;
    if (out_flags == nullptr) {
        return size;
    }
#ifdef __linux__
    if (use_memfd) {
        *out_flags |= MFD_HUGETLB;
        *out_flags |= size == SZ_2MB     ? MFD_HUGE_2MB
                      : size == SZ_512MB ? MFD_HUGE_512MB
                                         : MFD_HUGE_1GB;
    } else {
        *out_flags |= MAP_HUGETLB;
        *out_flags |= size == SZ_2MB     ? MAP_HUGE_2MB
                      : size == SZ_512MB ? MAP_HUGE_512MB
                                         : MAP_HUGE_1GB;
    }
    LOG(INFO) << "Using hugepage size: "
              << (size == SZ_2MB     ? "2MB"
                  : size == SZ_512MB ? "512MB"
                                     : "1GB");
#else
    (void)use_memfd;
    LOG(WARNING) << "Hugepage flags are not supported on this platform; "
                    "ignoring out_flags parameter.";
#endif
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
