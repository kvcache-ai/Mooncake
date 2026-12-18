#include "common/client_buffer_allocation.h"
#include "common.h"

#include "config/hugepage_config.h"
#include "config/mmap_arena_config.h"
#include "mmap_arena.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <numa.h>
#include <numaif.h>
#if defined(__linux__)
#include <sched.h>
#endif
#include <string>
#include <sys/mman.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

DEFINE_bool(use_mmap_arena_allocator, false,
            "Enable the lock-free mmap arena allocator for mmap buffers");
DEFINE_uint64(mmap_arena_pool_size, 8ULL * 1024 * 1024 * 1024,
              "Arena allocator pool size in bytes");

namespace mooncake {

// Global arena instance (lazy initialization)
static std::unique_ptr<MmapArena> g_mmap_arena;
static std::once_flag g_arena_init_flag;
static std::atomic<uint64_t> g_arena_oom_fallback_count{0};
static std::atomic<uint64_t> g_arena_noop_free_count{0};

static void initializeGlobalArena() {
    const MmapArenaConfig config = MmapArenaConfig::FromEnvironment(
        FLAGS_use_mmap_arena_allocator, FLAGS_mmap_arena_pool_size);
    if (!config.enabled) {
        return;
    }

    g_mmap_arena = std::make_unique<MmapArena>();

    bool success =
        g_mmap_arena->initialize(config.pool_size, MmapArena::kMinAlignment,
                                 !config.hugepages_explicitly_requested);

    if (success) {
        auto stats = g_mmap_arena->getStats();
        LOG(INFO) << "=== ARENA ALLOCATOR ENABLED ===";
        LOG(INFO) << "Arena pool size: " << (stats.pool_size / BYTES_PER_GIB)
                  << " GiB";
        LOG(INFO) << "Using lock-free atomic bump allocation";
    } else {
        LOG(ERROR) << "=== ARENA INITIALIZATION FAILED ===";
        LOG(ERROR) << "Falling back to traditional mmap()";
        if (config.hugepages_explicitly_requested) {
            LOG(ERROR) << "MC_STORE_USE_HUGEPAGE is set, so the fallback path "
                          "will also require hugepages";
        }
        LOG(ERROR) << "Arena initialization is only attempted once per "
                      "process; restart after fixing the environment if you "
                      "want to retry arena bring-up";
        g_mmap_arena.reset();
    }
}

// Compute the mmap/munmap size for the fallback (non-arena) path.
// Used by both allocate_buffer_mmap_memory and free_buffer_mmap_memory
// so they agree on the mapping size.
static inline size_t mmap_map_size(size_t total_size, size_t hugepage_size) {
    const size_t page_size =
        hugepage_size > 0 ? hugepage_size : static_cast<size_t>(getpagesize());
    return align_up(total_size, page_size);
}

namespace {

size_t touch_thread_count(size_t page_count) {
    const unsigned int hardware_threads = std::thread::hardware_concurrency();
    const size_t available_threads =
        hardware_threads == 0 ? 1 : std::min<size_t>(hardware_threads, 16);
    return std::min(available_threads, page_count);
}

void touch_page_range(volatile char *data, size_t page_size, size_t begin_page,
                      size_t end_page, int numa_node) {
    if (numa_node >= 0) {
        // numa_run_on_node() fills libnuma's per-node cpumask cache on first
        // use, and these workers start together; see numaNodeCpuCacheMutex().
        int rc;
        int err;
        {
            std::lock_guard<std::mutex> guard(numaNodeCpuCacheMutex());
            rc = numa_run_on_node(numa_node);
            err = errno;
        }
        if (rc != 0) {
            LOG(WARNING)
                << "Failed to bind HugeTLB population worker to NUMA node "
                << numa_node << ": " << std::strerror(err);
        }
    }
    for (size_t page = begin_page; page < end_page; ++page) {
        data[page * page_size] = 0;
    }
}

void touch_mmap_pages(void *ptr, size_t map_size, size_t page_size) {
    if (ptr == nullptr || map_size == 0 || page_size == 0) {
        return;
    }

    const size_t page_count = (map_size + page_size - 1) / page_size;
    const size_t num_threads = touch_thread_count(page_count);

    auto *data = static_cast<volatile char *>(ptr);
    if (num_threads <= 1) {
        touch_page_range(data, page_size, 0, page_count, -1);
        return;
    }

    std::vector<std::jthread> threads;
    threads.reserve(num_threads);
    const size_t pages_per_thread =
        (page_count + num_threads - 1) / num_threads;
    for (size_t thread_index = 0; thread_index < num_threads; ++thread_index) {
        const size_t begin_page = thread_index * pages_per_thread;
        const size_t end_page =
            std::min(begin_page + pages_per_thread, page_count);
        if (begin_page >= end_page) {
            break;
        }
        threads.emplace_back(touch_page_range, data, page_size, begin_page,
                             end_page, -1);
    }
}

void touch_numa_mmap_pages(void *ptr, size_t map_size, size_t page_size,
                           const std::vector<int> &numa_nodes) {
    if (ptr == nullptr || map_size == 0 || page_size == 0 ||
        numa_nodes.empty()) {
        return;
    }

    const size_t node_count = numa_nodes.size();
    if (map_size % node_count != 0 ||
        (map_size / node_count) % page_size != 0) {
        LOG(ERROR) << "Invalid NUMA HugeTLB mapping layout: size=" << map_size
                   << ", page_size=" << page_size << ", nodes=" << node_count;
        return;
    }

    const size_t region_size = map_size / node_count;
    const size_t pages_per_region = region_size / page_size;
    const size_t page_count = pages_per_region * node_count;
    const size_t num_threads =
        std::max(node_count, touch_thread_count(page_count));
    const size_t base_threads_per_node = num_threads / node_count;
    const size_t extra_threads = num_threads % node_count;

    auto *data = static_cast<volatile char *>(ptr);
    std::vector<std::jthread> threads;
    threads.reserve(num_threads);
    for (size_t node_index = 0; node_index < node_count; ++node_index) {
        const size_t node_threads =
            base_threads_per_node + (node_index < extra_threads ? 1 : 0);
        const size_t pages_per_thread =
            (pages_per_region + node_threads - 1) / node_threads;
        const size_t region_begin_page = node_index * pages_per_region;
        for (size_t thread_index = 0; thread_index < node_threads;
             ++thread_index) {
            const size_t begin_page =
                region_begin_page + thread_index * pages_per_thread;
            const size_t end_page =
                std::min(begin_page + pages_per_thread,
                         region_begin_page + pages_per_region);
            if (begin_page >= end_page) {
                continue;
            }
            threads.emplace_back(touch_page_range, data, page_size, begin_page,
                                 end_page, numa_nodes[node_index]);
        }
    }
}

#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23
#endif

enum class PrefaultMethod { kMadvise, kWriteFallback, kUnavailable };

PrefaultMethod probe_madvise_populate_write(size_t page_size) {
    void *probe = mmap(nullptr, page_size, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (probe == MAP_FAILED) return PrefaultMethod::kUnavailable;
    const int rc = madvise(probe, page_size, MADV_POPULATE_WRITE);
    const int err = (rc == 0) ? 0 : errno;
    munmap(probe, page_size);
    if (rc == 0) return PrefaultMethod::kMadvise;
    if (err == EINVAL || err == ENOSYS || err == EPERM) {
        LOG_FIRST_N(INFO, 1) << "MADV_POPULATE_WRITE unavailable ("
                             << strerror(err) << "); using write fallback";
        return PrefaultMethod::kWriteFallback;
    }
    LOG_FIRST_N(WARNING, 3) << "MADV_POPULATE_WRITE probe failed ("
                            << strerror(err) << "); skipping host prefault";
    return PrefaultMethod::kUnavailable;
}

size_t resolve_prefault_thread_count() {
    size_t avail = 0;
#if defined(__linux__)
    cpu_set_t mask;
    CPU_ZERO(&mask);
    if (sched_getaffinity(0, sizeof(mask), &mask) == 0) {
        avail = static_cast<size_t>(CPU_COUNT(&mask));
    }
#endif
    if (avail == 0) avail = std::thread::hardware_concurrency();
    return avail > 0 ? std::min<size_t>(avail, 8) : 1;
}

}  // namespace

void populate_hugetlb_mapping(void *ptr, size_t total_size) {
    const size_t hugepage_size = get_hugepage_size_from_env();
    if (ptr == nullptr || total_size == 0 || hugepage_size == 0) {
        return;
    }

    touch_mmap_pages(ptr, mmap_map_size(total_size, hugepage_size),
                     hugepage_size);
}

void populate_hugetlb_numa_mapping(void *ptr, size_t total_size,
                                   const std::vector<int> &numa_nodes) {
    const size_t hugepage_size = get_hugepage_size_from_env();
    if (ptr == nullptr || total_size == 0 || hugepage_size == 0 ||
        numa_nodes.empty()) {
        return;
    }

    touch_numa_mmap_pages(ptr, total_size, hugepage_size, numa_nodes);
}

bool populate_host_memory_parallel(void *ptr, size_t total_size) noexcept {
    if (!ptr || total_size == 0) return false;
    const size_t page_size = static_cast<size_t>(getpagesize());
    const size_t offset =
        (page_size - reinterpret_cast<uintptr_t>(ptr) % page_size) % page_size;
    if (total_size <= offset) return false;
    const size_t aligned_len = (total_size - offset) / page_size * page_size;
    if (aligned_len == 0) return false;
    char *base = static_cast<char *>(ptr) + offset;

    const PrefaultMethod method = probe_madvise_populate_write(page_size);
    if (method == PrefaultMethod::kUnavailable) return false;
    const bool use_madvise = (method == PrefaultMethod::kMadvise);
    const size_t num_threads =
        std::min(resolve_prefault_thread_count(),
                 std::max<size_t>(1, aligned_len / SZ_2MB));

    constexpr size_t kChunkBytes = 64ULL * 1024 * 1024;
    std::atomic<bool> failed{false};
    std::atomic<int> first_errno{0};

    auto populate_range = [&](char *start, size_t len) {
        for (size_t off = 0;
             off < len && !failed.load(std::memory_order_relaxed);) {
            const size_t n = std::min(kChunkBytes, len - off);
            if (use_madvise) {
                if (madvise(start + off, n, MADV_POPULATE_WRITE) != 0) {
                    int expected = 0;
                    first_errno.compare_exchange_strong(
                        expected, errno, std::memory_order_relaxed);
                    failed.store(true, std::memory_order_relaxed);
                    return;
                }
            } else {
                for (size_t p = 0; p < n; p += page_size) {
                    __atomic_fetch_or(
                        reinterpret_cast<uint8_t *>(start + off + p),
                        uint8_t{0}, __ATOMIC_RELAXED);
                }
            }
            off += n;
        }
    };

    if (num_threads <= 1) {
        populate_range(base, aligned_len);
    } else {
        const size_t stride =
            align_up((aligned_len + num_threads - 1) / num_threads, SZ_2MB);
        std::vector<std::jthread> workers;
        size_t dispatched_off = 0;
        try {
            workers.reserve(num_threads);
            for (size_t i = 0; i < num_threads && dispatched_off < aligned_len;
                 ++i) {
                const size_t len =
                    std::min(stride, aligned_len - dispatched_off);
                workers.emplace_back(populate_range, base + dispatched_off,
                                     len);
                dispatched_off += len;
            }
        } catch (const std::exception &e) {
            LOG_FIRST_N(WARNING, 3)
                << "Failed to spawn prefault worker (" << e.what()
                << "); completing remaining range on calling thread";
        }
        if (dispatched_off < aligned_len) {
            populate_range(base + dispatched_off, aligned_len - dispatched_off);
        }
        workers.clear();
    }

    if (failed.load(std::memory_order_relaxed)) {
        LOG_FIRST_N(WARNING, 3)
            << "Parallel host memory prefault failed: "
            << strerror(first_errno.load(std::memory_order_relaxed))
            << "; continuing without prefault";
        return false;
    }
    return true;
}

void *allocate_buffer_mmap_memory(size_t total_size, size_t alignment) {
    return allocate_buffer_mmap_memory(total_size, alignment, false);
}

void *allocate_buffer_mmap_memory(size_t total_size, size_t alignment,
                                  bool defer_hugetlb_population) {
    if (total_size == 0) {
        LOG(ERROR) << "Total size must be greater than 0 for mmap";
        return nullptr;
    }

    // Initialize arena on first call
    std::call_once(g_arena_init_flag, initializeGlobalArena);

    // Try arena allocation first (if enabled).
    // Forward caller's alignment so the arena honors the contract.
    if (g_mmap_arena && g_mmap_arena->isInitialized()) {
        void *ptr = g_mmap_arena->allocate(total_size, alignment);
        if (ptr != nullptr) {
            VLOG(1) << "Allocated " << total_size << " bytes from arena at "
                    << ptr;
            return ptr;
        }
        // Arena OOM, fall through to traditional mmap
        const uint64_t fallback_count =
            g_arena_oom_fallback_count.fetch_add(1, std::memory_order_relaxed) +
            1;
        LOG_FIRST_N(WARNING, 3)
            << "Arena OOM, falling back to mmap() for size=" << total_size
            << " (count=" << fallback_count << ")"
            << " (further warnings suppressed)";
    }

    // Traditional mmap allocation (fallback or arena disabled).
    const bool defer_direct_population =
        defer_hugetlb_population && HugepageConfig::FromEnvironment().enabled;
    unsigned int flags = MAP_PRIVATE | MAP_ANONYMOUS;
    if (!defer_direct_population) {
        flags |= MAP_POPULATE;
    }
    const size_t hugepage_size = get_hugepage_size_from_env(&flags);
    const size_t map_size = mmap_map_size(total_size, hugepage_size);
    const size_t guaranteed_alignment =
        hugepage_size > 0 ? hugepage_size : static_cast<size_t>(getpagesize());
    if (alignment > guaranteed_alignment) {
        LOG_FIRST_N(WARNING, 3)
            << "Fallback mmap cannot honor alignment=" << alignment
            << " (guaranteed=" << guaranteed_alignment
            << "); pointer may be under-aligned"
            << " (further warnings suppressed)";
    }

    void *ptr = mmap(nullptr, map_size, PROT_READ | PROT_WRITE, flags, -1, 0);
    if (ptr == MAP_FAILED) {
        LOG(ERROR) << "mmap failed, size=" << map_size << ", errno=" << errno
                   << " (" << strerror(errno) << ")";
        return nullptr;
    }

    VLOG(1) << "Allocated " << total_size << " bytes via mmap() at " << ptr;
    return ptr;
}

bool is_mmap_arena_allocation(const void *ptr) {
    return ptr != nullptr && g_mmap_arena && g_mmap_arena->isInitialized() &&
           g_mmap_arena->owns(ptr);
}

void free_buffer_mmap_memory(void *ptr, size_t total_size) {
    if (!ptr || total_size == 0) {
        return;
    }

    // Check if pointer belongs to global arena
    std::call_once(g_arena_init_flag, initializeGlobalArena);

    if (g_mmap_arena && g_mmap_arena->owns(ptr)) {
        const uint64_t noop_free_count =
            g_arena_noop_free_count.fetch_add(1, std::memory_order_relaxed) + 1;
        LOG_FIRST_N(WARNING, 3)
            << "free_buffer_mmap_memory() does not individually release "
               "arena-owned pointer "
            << ptr << "; the global arena releases its pool at process shutdown"
            << " (count=" << noop_free_count << ")"
            << " (further warnings suppressed)";
        return;
    }

    // Direct mmap allocation - safe to unmap
    const size_t map_size =
        mmap_map_size(total_size, get_hugepage_size_from_env());
    if (munmap(ptr, map_size) != 0) {
        LOG(ERROR) << "munmap hugepage failed, size=" << map_size
                   << ", errno=" << errno << " (" << strerror(errno) << ")";
    } else {
        VLOG(1) << "Freed direct mmap allocation at " << ptr
                << ", size=" << map_size;
    }
}

namespace {

// MPOL_MODE_FLAGS from <linux/mempolicy.h>, which clashes with <numaif.h>.
// get_mempolicy() returns these OR'ed into the mode.
constexpr int kMempolicyModeFlags = (1 << 15) | (1 << 14) | (1 << 13);

std::vector<int> BitmaskNodes(const struct bitmask *mask) {
    std::vector<int> nodes;
    for (unsigned long node = 0; node < mask->size; ++node) {
        if (numa_bitmask_isbitset(mask, node)) {
            nodes.push_back(static_cast<int>(node));
        }
    }
    return nodes;
}

bool Contains(const std::vector<int> &nodes, int node) {
    return std::find(nodes.begin(), nodes.end(), node) != nodes.end();
}

// Private anonymous mapping of exactly [ptr, ptr + size), advised for THP. ptr
// is slab-aligned (16MB, a multiple of 2MB), so every PMD in it can be backed
// by a THP and a cachelib master accepts it. Over-reserves by one slab and
// trims. Returns MAP_FAILED on failure, like mmap().
void *mmap_thp_aligned(size_t size) {
    constexpr size_t kAlign = facebook::cachelib::Slab::kSize;
    const size_t reserve_size = size + kAlign;
    void *raw = mmap(nullptr, reserve_size, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (raw == MAP_FAILED) return MAP_FAILED;
    const uintptr_t raw_addr = reinterpret_cast<uintptr_t>(raw);
    const uintptr_t addr = align_up(raw_addr, kAlign);
    if (addr > raw_addr) {
        munmap(raw, addr - raw_addr);
    }
    const uintptr_t tail = addr + size;
    if (raw_addr + reserve_size > tail) {
        munmap(reinterpret_cast<void *>(tail), raw_addr + reserve_size - tail);
    }
    void *ptr = reinterpret_cast<void *>(addr);

    // Request THP explicitly instead of relying on the system default or on
    // GLIBC_TUNABLES=glibc.malloc.hugetlb=1. With THP enabled=madvise a 4KB
    // backed segment needs 512x more NIC page-table entries: EFA reg_mr runs
    // out of them (ENOMEM) once several ranks register large segments, and on
    // ionic a single MR over 2 GiB of 4 KiB pages already fails.
    if (madvise(ptr, size, MADV_HUGEPAGE) != 0) {
        LOG(WARNING) << "madvise(MADV_HUGEPAGE) failed, errno=" << errno << " ("
                     << strerror(errno) << "); segment may be 4KB backed";
    }
    return ptr;
}

}  // namespace

std::vector<int> FilterNumaNodesToAllowed(const std::vector<int> &nodes) {
    if (nodes.empty()) return {};
    struct bitmask *mask = numa_allocate_nodemask();
    if (mask == nullptr) return nodes;
    if (get_mempolicy(nullptr, mask->maskp, mask->size + 1, nullptr,
                      MPOL_F_MEMS_ALLOWED) != 0) {
        const int err = errno;
        numa_bitmask_free(mask);
        LOG(WARNING) << "Cannot read this process's allowed NUMA nodes, errno="
                     << err << " (" << strerror(err)
                     << "); NIC NUMA nodes are used as is";
        return nodes;
    }
    std::vector<int> allowed = BitmaskNodes(mask);

    int mode = MPOL_DEFAULT;
    numa_bitmask_clearall(mask);
    if (get_mempolicy(&mode, mask->maskp, mask->size + 1, nullptr, 0) == 0 &&
        (mode & ~kMempolicyModeFlags) == MPOL_BIND) {
        const std::vector<int> bound = BitmaskNodes(mask);
        allowed.erase(
            std::remove_if(allowed.begin(), allowed.end(),
                           [&](int node) { return !Contains(bound, node); }),
            allowed.end());
    }
    numa_bitmask_free(mask);

    std::vector<int> kept;
    std::string dropped;
    for (int node : nodes) {
        if (Contains(allowed, node)) {
            kept.push_back(node);
        } else {
            if (!dropped.empty()) dropped += ",";
            dropped += std::to_string(node);
        }
    }
    if (!dropped.empty()) {
        LOG(INFO) << "NIC NUMA nodes [" << dropped
                  << "] are outside this process's allowed memory nodes "
                     "(cpuset.mems or an MPOL_BIND task policy); the global "
                     "segment is not placed there";
    }
    return kept;
}

// NUMA-segmented buffer allocation
void *allocate_buffer_numa_segments(size_t total_size,
                                    const std::vector<int> &numa_nodes,
                                    size_t page_size) {
    if (total_size == 0 || numa_nodes.empty()) {
        LOG(ERROR) << "Invalid params: total_size=" << total_size
                   << " numa_nodes.size=" << numa_nodes.size();
        return nullptr;
    }

    if (page_size == 0) page_size = getpagesize();
    size_t n = numa_nodes.size();
    // A THP cannot straddle two regions bound to different nodes.
    const bool thp = page_size == static_cast<size_t>(getpagesize());
    if (thp && total_size % (SZ_2MB * n) != 0) {
        LOG(ERROR) << "Invalid THP segment size " << total_size
                   << ", must be a multiple of " << SZ_2MB * n;
        return nullptr;
    }
    size_t region_size = align_up(total_size / n, page_size);
    size_t map_size = region_size * n;

    // reserve contiguous VMA; use hugepages if page_size indicates so
    unsigned int flags = MAP_PRIVATE | MAP_ANONYMOUS;
    if (page_size == SZ_2MB) {
        flags |= MAP_HUGETLB | MAP_HUGE_2MB;
    } else if (page_size == SZ_512MB) {
        flags |= MAP_HUGETLB | MAP_HUGE_512MB;
    } else if (page_size == SZ_1GB) {
        flags |= MAP_HUGETLB | MAP_HUGE_1GB;
    } else if (!thp) {
        flags |= MAP_HUGETLB;
    }
    void *ptr =
        thp ? mmap_thp_aligned(map_size)
            : mmap(nullptr, map_size, PROT_READ | PROT_WRITE, flags, -1, 0);
    if (ptr == MAP_FAILED) {
        LOG(ERROR) << "mmap failed (hugepage="
                   << ((flags & MAP_HUGETLB) ? "yes" : "no")
                   << "), size=" << map_size << ", errno=" << errno << " ("
                   << strerror(errno) << ")";
        return nullptr;
    }

    // bind each region to its NUMA node
    int max_node = numa_num_possible_nodes();
    for (size_t i = 0; i < n; ++i) {
        struct bitmask *mask = numa_bitmask_alloc(max_node);
        numa_bitmask_setbit(mask, numa_nodes[i]);
        char *region = static_cast<char *>(ptr) + i * region_size;
        long rc =
            mbind(region, region_size, MPOL_BIND, mask->maskp, mask->size, 0);
        numa_bitmask_free(mask);
        if (rc != 0) {
            LOG(ERROR) << "mbind failed for NUMA " << numa_nodes[i]
                       << ", errno=" << errno << " (" << strerror(errno) << ")";
            munmap(ptr, map_size);
            return nullptr;
        }
    }

    // Leave the mapping lazy. The caller may explicitly populate it with
    // NUMA-local workers before registration; otherwise ibv_reg_mr() calls
    // get_user_pages(), whose faults respect the mbind policy.

    LOG(INFO) << "Allocated NUMA-segmented buffer: " << map_size << " bytes, "
              << n << " regions, page_size=" << page_size
              << (thp ? ", thp=madvise" : "") << ", nodes=[" <<
        [&]() {
            std::string s;
            for (size_t i = 0; i < n; ++i) {
                if (i) s += ",";
                s += std::to_string(numa_nodes[i]);
            }
            return s;
        }() << "]";
    return ptr;
}

void *allocate_buffer_thp(size_t total_size, ThpNumaPolicy numa_policy) {
    if (total_size == 0 || total_size % SZ_2MB != 0) {
        LOG(ERROR) << "Invalid THP segment size " << total_size
                   << ", must be a non-zero multiple of " << SZ_2MB;
        return nullptr;
    }

    // The mapping is exactly [ptr, ptr + total_size), which is what
    // free_buffer_mmap_memory() unmaps.
    void *ptr = mmap_thp_aligned(total_size);
    if (ptr == MAP_FAILED) {
        LOG(ERROR) << "mmap failed, size=" << total_size << ", errno=" << errno
                   << " (" << strerror(errno) << ")";
        return nullptr;
    }
    if (numa_policy == ThpNumaPolicy::kInheritTask) {
        LOG(INFO) << "Allocated THP buffer: " << total_size << " bytes at "
                  << ptr;
        return ptr;
    }

    // Interleave across all allowed NUMA nodes. Under the default local
    // policy one node fills first, and from then on every THP fault runs
    // direct compaction on the full node (__GFP_THISNODE) before falling back
    // to the other node. With several ranks registering hundreds of GB each,
    // that turns registration from tens of seconds into tens of minutes.
    // Interleaving also spreads the segment evenly across the NICs' nodes.
    // An explicit task policy (e.g. numactl --membind) is left untouched.
    int task_policy = MPOL_DEFAULT;
    if (get_mempolicy(&task_policy, nullptr, 0, nullptr, 0) != 0) {
        task_policy = MPOL_DEFAULT;
    }
    if (task_policy == MPOL_DEFAULT && numa_available() >= 0) {
        struct bitmask *nodes = numa_get_mems_allowed();
        if (nodes && numa_bitmask_weight(nodes) > 1) {
            if (mbind(ptr, total_size, MPOL_INTERLEAVE, nodes->maskp,
                      nodes->size + 1, 0) != 0) {
                LOG(WARNING) << "mbind(MPOL_INTERLEAVE) failed, errno=" << errno
                             << " (" << strerror(errno) << ")";
            }
        }
        if (nodes) numa_bitmask_free(nodes);
    }

    LOG(INFO) << "Allocated THP-interleaved buffer: " << total_size
              << " bytes at " << ptr;
    return ptr;
}

}  // namespace mooncake
