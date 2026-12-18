#pragma once

#include <cstddef>
#include <string>
#include <vector>

#ifdef __linux__
#include <linux/memfd.h>
#include <linux/mman.h>
#endif  // __linux__

#include <Slab.h>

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
constexpr double BYTES_PER_GIB = static_cast<double>(SZ_1GB);

class DmaBufferAllocator;

/**
 * @brief Allocates memory for the `BufferAllocator` class.
 * @param total_size The total size of the memory to allocate.
 * @param dma_allocator Optional DMA-specialized allocator (e.g. SPDK hugepage
 * pool). When non-null and total_size > 0, it takes precedence over the
 * generic path; when null the historical protocol→VRAM→aligned_alloc order is
 * preserved.
 * @return A pointer to the allocated memory.
 */
void* allocate_buffer_allocator_memory(
    size_t total_size, const std::string& protocol = "",
    size_t alignment = facebook::cachelib::Slab::kSize,
    DmaBufferAllocator* dma_allocator = nullptr, bool prefer_host_mmap = false);

void free_memory(const std::string& protocol, void* ptr,
                 DmaBufferAllocator* dma_allocator = nullptr);

inline size_t align_up(size_t size, size_t alignment) {
    if (alignment == 0) {
        return size;
    }
    return ((size + alignment - 1) / alignment) * alignment;
}

[[nodiscard]] size_t get_hugepage_size_from_env(
    unsigned int* out_flags = nullptr, bool use_memfd = false);

void populate_hugetlb_mapping(void* ptr, size_t total_size);

void populate_hugetlb_numa_mapping(void* ptr, size_t total_size,
                                   const std::vector<int>& numa_nodes);

// Populate writable anonymous host pages in parallel before CUDA/RDMA
// registration. Uses chunked 64 MiB MADV_POPULATE_WRITE across up to
// min(available_cpus, 8) threads, falling back to non-destructive page-stride
// atomic writes when MADV_POPULATE_WRITE is unavailable. Only whole pages
// strictly inside [ptr, ptr + total_size) are populated.
bool populate_host_memory_parallel(void* ptr, size_t total_size) noexcept;

void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment);

void* allocate_buffer_mmap_memory(size_t total_size, size_t alignment,
                                  bool defer_hugetlb_population);

[[nodiscard]] bool is_mmap_arena_allocation(const void* ptr);

void free_buffer_mmap_memory(void* ptr, size_t total_size);

// The entries of `nodes` this process may allocate from, in order: its
// cpuset's mems_allowed, narrowed to an MPOL_BIND task policy if it has one.
// mbind() to a node outside the cpuset fails with EINVAL, and binding to one
// outside the task policy overrides it, so a NUMA-segmented buffer must use
// only these. Returns `nodes` unchanged if the kernel does not answer (a
// seccomp profile that blocks get_mempolicy blocks mbind too).
std::vector<int> FilterNumaNodesToAllowed(const std::vector<int>& nodes);

// One region per node, each bound to its node. With base pages the mapping is
// advised for THP and total_size must be a multiple of 2MB * numa_nodes.size().
void* allocate_buffer_numa_segments(size_t total_size,
                                    const std::vector<int>& numa_nodes,
                                    size_t page_size = 0);

enum class ThpNumaPolicy {
    // The task's NUMA policy governs the mapping.
    kInheritTask,
    // Interleaved across the allowed NUMA nodes, unless the task has an
    // explicit policy (e.g. numactl --membind), which is left in force.
    kInterleaveIfDefault,
};

// Anonymous slab-aligned (16MB) mapping advised for THP. total_size must be a
// multiple of 2MB. Free with free_buffer_mmap_memory(ptr, total_size).
void* allocate_buffer_thp(size_t total_size, ThpNumaPolicy numa_policy);

}  // namespace mooncake
