#pragma once

#include <cstddef>
#include <limits>
#include <optional>
#include <string>

#ifdef __linux__
#include <linux/memfd.h>
#include <linux/mman.h>
#endif  // __linux__

namespace mooncake {

constexpr size_t SZ_2MB = 2 * 1024 * 1024;
constexpr size_t SZ_512MB = 512 * 1024 * 1024;

#ifdef __linux__
// 512MiB hugepages on arm64 kernels with 64K base pages may not be defined by
// older glibc/kernel headers.
#ifndef MAP_HUGE_512MB
#define MAP_HUGE_512MB (29 << 26)  // MAP_HUGE_SHIFT = 26
#endif
#ifndef MFD_HUGE_512MB
#define MFD_HUGE_512MB (29 << 26)  // MFD_HUGE_SHIFT = 26
#endif
#endif  // __linux__
constexpr size_t SZ_1GB = 1024 * 1024 * 1024;
inline constexpr size_t DEFAULT_BUFFER_ALIGNMENT = 16 * 1024 * 1024;

/**
 * @brief Allocates memory for the `BufferAllocator` class.
 * @param total_size The total size of the memory to allocate.
 * @return A pointer to the allocated memory.
 */
void* AllocateBufferAllocatorMemory(
    size_t total_size, const std::string& protocol = "",
    size_t alignment = DEFAULT_BUFFER_ALIGNMENT);

void FreeMemory(const std::string& protocol, void* ptr);

inline size_t AlignUp(size_t size, size_t alignment) {
    if (alignment == 0) {
        return size;
    }
    return ((size + alignment - 1) / alignment) * alignment;
}

// A zero page size means that no page alignment was requested.
[[nodiscard]] inline std::optional<size_t> TryAlignToPage(size_t size,
                                                          size_t page_size) {
    if (page_size == 0) return size;
    const size_t padding = page_size - 1;
    if (size > std::numeric_limits<size_t>::max() - padding) {
        return std::nullopt;
    }
    return ((size + padding) / page_size) * page_size;
}

[[nodiscard]] size_t GetHugepageSizeFromEnv(unsigned int* out_flags = nullptr,
                                            bool use_memfd = false);

// Use the length-reporting overload when the requested size needs padding.
void* AllocateBufferMmapMemory(size_t total_size, size_t alignment);

// On success, mapped_size is the page-rounded length to pass to munmap.
// On failure it is zero. The requested alignment does not change this length.
void* AllocateBufferMmapMemory(size_t total_size, size_t alignment,
                               size_t& mapped_size);

// Release exactly the supplied extent, independent of the current environment.
void FreeBufferMmapMemory(void* ptr, size_t mapped_size);

}  // namespace mooncake
