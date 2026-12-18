// Copyright 2026 KVCache.AI
// Fallback-path tests for the global mmap allocator wrapper.

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <numa.h>
#include <numaif.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

#include "common/client_buffer_allocation.h"

#if defined(__has_feature)
#define MC_HAS_FEATURE(x) __has_feature(x)
#else
#define MC_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_ADDRESS__) || MC_HAS_FEATURE(address_sanitizer) || \
    MC_HAS_FEATURE(leak_sanitizer)
// Suppress false positives from libnuma.so process-wide caches that are
// intentionally retained until process exit.
extern "C" __attribute__((weak, visibility("default"))) const char*
__lsan_default_suppressions() {
    return "leak:libnuma.so\n";
}
#endif

namespace mooncake {

namespace {

bool HostHasReservedHugepages() {
    std::ifstream meminfo("/proc/meminfo");
    std::string key;
    size_t value = 0;
    std::string unit;
    while (meminfo >> key >> value >> unit) {
        if (key == "HugePages_Total:") {
            return value > 0;
        }
    }
    return false;
}

}  // namespace

class MmapArenaFallbackTest : public ::testing::Test {
   protected:
    void SetUp() override {
        FLAGS_logtostderr = 1;
        FLAGS_minloglevel = google::WARNING;
        setenv("MC_DISABLE_MMAP_ARENA", "1", 1);
    }

    void TearDown() override {
        unsetenv("MC_DISABLE_MMAP_ARENA");
        unsetenv("MC_MMAP_ARENA_POOL_SIZE");
        unsetenv("MC_STORE_HUGEPAGE_SIZE");
        unsetenv("MC_STORE_USE_HUGEPAGE");
    }
};

TEST_F(MmapArenaFallbackTest, PopulateHugetlbMappingUsesConfiguredPageStride) {
    setenv("MC_STORE_USE_HUGEPAGE", "1", 1);
    setenv("MC_STORE_HUGEPAGE_SIZE", "2MB", 1);

    constexpr size_t kPageCount = 3;
    constexpr size_t kMapSize = kPageCount * SZ_2MB;
    void* mapping = mmap(nullptr, kMapSize, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mapping, MAP_FAILED);

    auto* bytes = static_cast<unsigned char*>(mapping);
    for (size_t page = 0; page < kPageCount; ++page) {
        bytes[page * SZ_2MB] = 0xAB;
    }

    populate_hugetlb_mapping(mapping, kMapSize);

    for (size_t page = 0; page < kPageCount; ++page) {
        EXPECT_EQ(bytes[page * SZ_2MB], 0);
    }
    EXPECT_EQ(munmap(mapping, kMapSize), 0);
}

TEST_F(MmapArenaFallbackTest, PopulateNumaHugetlbMappingTouchesEveryRegion) {
    if (numa_available() < 0) {
        GTEST_SKIP() << "NUMA is unavailable";
    }
    setenv("MC_STORE_USE_HUGEPAGE", "1", 1);
    setenv("MC_STORE_HUGEPAGE_SIZE", "2MB", 1);

    std::vector<int> numa_nodes;
    for (int node = 0; node <= numa_max_node() && numa_nodes.size() < 2;
         ++node) {
        if (numa_bitmask_isbitset(numa_all_nodes_ptr, node)) {
            numa_nodes.push_back(node);
        }
    }
    ASSERT_FALSE(numa_nodes.empty());

    constexpr size_t kPagesPerRegion = 2;
    const size_t page_count = kPagesPerRegion * numa_nodes.size();
    const size_t map_size = page_count * SZ_2MB;
    void* mapping = mmap(nullptr, map_size, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(mapping, MAP_FAILED);

    auto* bytes = static_cast<unsigned char*>(mapping);
    for (size_t page = 0; page < page_count; ++page) {
        bytes[page * SZ_2MB] = 0xAB;
    }

    populate_hugetlb_numa_mapping(mapping, map_size, numa_nodes);

    for (size_t page = 0; page < page_count; ++page) {
        EXPECT_EQ(bytes[page * SZ_2MB], 0);
    }
    EXPECT_EQ(munmap(mapping, map_size), 0);
}

TEST_F(MmapArenaFallbackTest, ArenaInitFailureIsStickyForProcessLifetime) {
    unsetenv("MC_DISABLE_MMAP_ARENA");
    unsetenv("MC_STORE_USE_HUGEPAGE");

    // "infinite" parses to UINT64_MAX and deterministically trips the arena's
    // overflow guard before any mmap attempt.
    setenv("MC_MMAP_ARENA_POOL_SIZE", "infinite", 1);
    FLAGS_minloglevel = google::INFO;
    testing::internal::CaptureStderr();
    void* first_ptr = allocate_buffer_mmap_memory(64 * 1024, 64);
    ASSERT_NE(first_ptr, nullptr);
    free_buffer_mmap_memory(first_ptr, 64 * 1024);
    const std::string first_logs = testing::internal::GetCapturedStderr();
    EXPECT_NE(first_logs.find("ARENA INITIALIZATION FAILED"),
              std::string::npos);
    EXPECT_NE(first_logs.find("only attempted once per process"),
              std::string::npos);

    // Fix the env and try again in the same process. std::call_once should
    // keep us on the fallback path without re-running initialization.
    setenv("MC_MMAP_ARENA_POOL_SIZE", "2gb", 1);
    testing::internal::CaptureStderr();
    void* second_ptr = allocate_buffer_mmap_memory(64 * 1024, 64);
    ASSERT_NE(second_ptr, nullptr);
    free_buffer_mmap_memory(second_ptr, 64 * 1024);
    const std::string second_logs = testing::internal::GetCapturedStderr();
    EXPECT_EQ(second_logs.find("ARENA INITIALIZATION FAILED"),
              std::string::npos);
    EXPECT_EQ(second_logs.find("ARENA ALLOCATOR ENABLED"), std::string::npos);
}

TEST_F(MmapArenaFallbackTest,
       ExplicitHugepageRequestDoesNotSilentlyFallbackToRegularPages) {
    if (HostHasReservedHugepages()) {
        GTEST_SKIP() << "Host has reserved hugepages; this strict-fallback "
                        "test only proves itself on hugepage-free hosts";
    }

    unsetenv("MC_DISABLE_MMAP_ARENA");
    setenv("MC_STORE_USE_HUGEPAGE", "1", 1);
    setenv("MC_MMAP_ARENA_POOL_SIZE", "2mb", 1);

    FLAGS_minloglevel = google::INFO;
    testing::internal::CaptureStderr();
    void* ptr = allocate_buffer_mmap_memory(64 * 1024, 64);
    const std::string logs = testing::internal::GetCapturedStderr();

    EXPECT_EQ(ptr, nullptr) << logs;
    EXPECT_EQ(logs.find("retrying without huge pages"), std::string::npos)
        << logs;
}

TEST_F(MmapArenaFallbackTest, HonorsPageAlignment) {
    const size_t alloc_size = 64 * 1024;
    constexpr size_t alignment = 64;

    void* ptr = allocate_buffer_mmap_memory(alloc_size, alignment);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % alignment, 0u);

    memset(ptr, 0xAB, alloc_size);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[0], 0xAB);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[alloc_size - 1], 0xAB);

    free_buffer_mmap_memory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, NoHugepagesAllocFree) {
    unsetenv("MC_STORE_USE_HUGEPAGE");

    const size_t alloc_size = 65000;
    constexpr size_t alignment = 64;

    void* ptr = allocate_buffer_mmap_memory(alloc_size, alignment);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 4096, 0u);

    memset(ptr, 0xCD, alloc_size);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[0], 0xCD);

    free_buffer_mmap_memory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, AllocateFreeCycle) {
    constexpr int kCycles = 8;
    constexpr size_t alloc_size = 128 * 1024;
    constexpr size_t alignment = 64;

    for (int i = 0; i < kCycles; ++i) {
        void* ptr = allocate_buffer_mmap_memory(alloc_size, alignment);
        ASSERT_NE(ptr, nullptr) << "Allocation failed on cycle " << i;
        EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % alignment, 0u);
        memset(ptr, static_cast<uint8_t>(i), alloc_size);
        free_buffer_mmap_memory(ptr, alloc_size);
    }
}

TEST_F(MmapArenaFallbackTest, ThpAlignedUnderTaskPolicy) {
    EXPECT_EQ(allocate_buffer_thp(SZ_2MB + 4096, ThpNumaPolicy::kInheritTask),
              nullptr);

    const size_t alloc_size = 2 * SZ_2MB;
    void* ptr = allocate_buffer_thp(alloc_size, ThpNumaPolicy::kInheritTask);
    ASSERT_NE(ptr, nullptr);
    // A cachelib master accepts only slab-aligned segments.
    EXPECT_EQ(
        reinterpret_cast<uintptr_t>(ptr) % facebook::cachelib::Slab::kSize, 0u);
    if (numa_available() >= 0) {
        int mode = -1;
        ASSERT_EQ(get_mempolicy(&mode, nullptr, 0, ptr, MPOL_F_ADDR), 0);
        EXPECT_EQ(mode, MPOL_DEFAULT);
    }
    memset(ptr, 0x5A, alloc_size);
    free_buffer_mmap_memory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, ThpInterleavedRejectsUnalignedSize) {
    EXPECT_EQ(allocate_buffer_thp(0, ThpNumaPolicy::kInterleaveIfDefault),
              nullptr);
    EXPECT_EQ(
        allocate_buffer_thp(SZ_2MB + 4096, ThpNumaPolicy::kInterleaveIfDefault),
        nullptr);
}

TEST_F(MmapArenaFallbackTest, ThpInterleavedAlignedAndInterleaved) {
    const size_t alloc_size = 4 * SZ_2MB;
    void* ptr =
        allocate_buffer_thp(alloc_size, ThpNumaPolicy::kInterleaveIfDefault);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % SZ_2MB, 0u);

    memset(ptr, 0x5A, alloc_size);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[alloc_size - 1], 0x5A);

    if (numa_available() >= 0 && numa_bitmask_weight(numa_all_nodes_ptr) > 1) {
        int mode = -1;
        ASSERT_EQ(get_mempolicy(&mode, nullptr, 0, ptr, MPOL_F_ADDR), 0);
        EXPECT_EQ(mode, MPOL_INTERLEAVE);
    }

    free_buffer_mmap_memory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, ThpInterleavedKeepsExplicitTaskPolicy) {
    if (numa_available() < 0) {
        GTEST_SKIP() << "NUMA is unavailable";
    }
    struct bitmask* node0 = numa_allocate_nodemask();
    numa_bitmask_setbit(node0, 0);
    ASSERT_EQ(set_mempolicy(MPOL_BIND, node0->maskp, node0->size + 1), 0);

    const size_t alloc_size = 2 * SZ_2MB;
    void* ptr =
        allocate_buffer_thp(alloc_size, ThpNumaPolicy::kInterleaveIfDefault);
    int mode = -1;
    const int rc =
        ptr ? get_mempolicy(&mode, nullptr, 0, ptr, MPOL_F_ADDR) : -1;

    set_mempolicy(MPOL_DEFAULT, nullptr, 0);
    numa_bitmask_free(node0);

    ASSERT_NE(ptr, nullptr);
    ASSERT_EQ(rc, 0);
    // No VMA policy was installed (MPOL_F_ADDR reports MPOL_DEFAULT), so the
    // task's MPOL_BIND still governs the segment.
    EXPECT_EQ(mode, MPOL_DEFAULT);

    free_buffer_mmap_memory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, HostMemoryPrefaultInwardAlignmentAndMultiChunk) {
    const size_t ps = static_cast<size_t>(getpagesize());
    void* ptr = mmap(nullptr, 4 * ps, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(ptr, MAP_FAILED);
    (void)madvise(ptr, 4 * ps, MADV_NOHUGEPAGE);
    auto* base = static_cast<char*>(ptr);

    EXPECT_FALSE(populate_host_memory_parallel(nullptr, ps));
    EXPECT_FALSE(populate_host_memory_parallel(base, 0));
    EXPECT_FALSE(populate_host_memory_parallel(base + 1, ps));
    ASSERT_TRUE(populate_host_memory_parallel(base + 1, 4 * ps - 2));

    std::vector<unsigned char> res(4, 0);
    ASSERT_EQ(mincore(base, 4 * ps, res.data()), 0);
    EXPECT_EQ(res[0] & 1, 0);
    EXPECT_EQ(res[1] & 1, 1);
    EXPECT_EQ(res[2] & 1, 1);
    EXPECT_EQ(res[3] & 1, 0);
    munmap(ptr, 4 * ps);

    constexpr size_t kLargeBytes = 68ULL * 1024 * 1024;
    void* large = mmap(nullptr, kLargeBytes, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(large, MAP_FAILED);
    ASSERT_TRUE(populate_host_memory_parallel(large, kLargeBytes));
    std::vector<unsigned char> large_res(kLargeBytes / ps, 0);
    ASSERT_EQ(mincore(large, kLargeBytes, large_res.data()), 0);
    for (auto s : large_res) EXPECT_EQ(s & 1, 1);
    munmap(large, kLargeBytes);
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    return RUN_ALL_TESTS();
}
