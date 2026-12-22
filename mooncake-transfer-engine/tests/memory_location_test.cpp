#include "memory_location.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <linux/memfd.h>
#include <linux/mman.h>
#include <numa.h>
#include <numaif.h>
#include <sys/mman.h>
#include <unistd.h>

#ifdef USE_CUDA
#include <cuda_runtime.h>
#endif

#include <cstdint>
#include <cstring>

TEST(MemoryLocationTest, MallocSimpleNode0) {
    int size = 4096 * 10;
    void *addr = numa_alloc_onnode(size, 0);
    bool only_first_page = false;
    ASSERT_NE(addr, nullptr);

    auto entries = mooncake::getMemoryLocation(addr, size, only_first_page);
    ASSERT_EQ(entries.size(), static_cast<size_t>(1));

    // check the memory location, no node before page fault
    EXPECT_EQ(entries[0].start, reinterpret_cast<uint64_t>(addr));
    EXPECT_EQ(entries[0].location, mooncake::kWildcardLocation);
    EXPECT_EQ(entries[0].len, static_cast<size_t>(size));

    // trigger page fault
    memset(addr, 0, size);

    entries = mooncake::getMemoryLocation(addr, size, only_first_page);
    ASSERT_EQ(entries.size(), static_cast<size_t>(1));

    // check the memory location, node 0 after page fault
    EXPECT_EQ(entries[0].start, reinterpret_cast<uint64_t>(addr));
    EXPECT_EQ(entries[0].location, "cpu:0");
    EXPECT_EQ(entries[0].len, static_cast<size_t>(size));

    numa_free(addr, size);
}

TEST(MemoryLocationTest, MallocSimpleNodeLargest) {
    int node = numa_max_node();
    LOG(INFO) << "node: " << node;

    std::string location = "cpu:" + std::to_string(node);

    int size = 4096 * 10;
    void *addr = numa_alloc_onnode(size, node);
    ASSERT_NE(addr, nullptr);

    bool only_first_page = false;

    // trigger page fault
    memset(addr, 0, size);

    auto entries = mooncake::getMemoryLocation(addr, size, only_first_page);
    ASSERT_EQ(entries.size(), static_cast<size_t>(1));

    // check the memory location
    EXPECT_EQ(entries[0].start, reinterpret_cast<uint64_t>(addr));
    EXPECT_EQ(entries[0].location, location);
    EXPECT_EQ(entries[0].len, static_cast<size_t>(size));

    numa_free(addr, size);
}

TEST(MemoryLocationTest, MallocMultipleNodes) {
    int nodea = 0;
    int nodeb = numa_max_node();
    LOG(INFO) << "node a: " << nodea << " node b: " << nodeb;

    std::string locationa = "cpu:" + std::to_string(nodea);
    std::string locationb = "cpu:" + std::to_string(nodeb);

    int size = 4096 * 10;
    void *addr = numa_alloc_onnode(size, nodea);
    ASSERT_NE(addr, nullptr);
    ASSERT_EQ((uint64_t)addr % 4096, static_cast<uint64_t>(0));  // page aligned

    bool only_first_page = false;

    // trigger page fault
    memset(addr, 0, size);

    int rc;

    // move first two pages & last one page to nodeb
    void *pages[3] = {addr, (void *)((uint64_t)addr + 4096),
                      (void *)((uint64_t)addr + 4096 * 9)};
    int nodes[3] = {nodeb, nodeb, nodeb};
    int status[3];
    rc = numa_move_pages(0, 3, pages, nodes, status, MPOL_MF_MOVE);
    if (rc != 0) {
        PLOG(ERROR) << "numa_move_pages failed, rc: " << rc;
    }
    ASSERT_EQ(rc, 0);

    // not page aligned
    void *start = (void *)((uint64_t)addr + 1024 * 2);

    auto entries =
        mooncake::getMemoryLocation(start, size - 1024 * 4, only_first_page);

    if (nodea == nodeb) {
        // only one numa node
        ASSERT_EQ(entries.size(), static_cast<size_t>(1));

        // check the first memory location
        EXPECT_EQ(entries[0].start, reinterpret_cast<uint64_t>(start));
        EXPECT_EQ(entries[0].location, locationa);
        EXPECT_EQ(entries[0].len, static_cast<size_t>(size - 1024 * 4));

    } else {
        ASSERT_EQ(entries.size(), static_cast<size_t>(3));

        // check the first memory location
        EXPECT_EQ(entries[0].start, reinterpret_cast<uint64_t>(start));
        EXPECT_EQ(entries[0].location, locationb);
        EXPECT_EQ(entries[0].len, static_cast<size_t>(4096 * 2 - 1024 * 2));

        // check the second memory location
        EXPECT_EQ(entries[1].start,
                  reinterpret_cast<uint64_t>(addr) + 4096 * 2);
        EXPECT_EQ(entries[1].location, locationa);
        EXPECT_EQ(entries[1].len, static_cast<size_t>(4096 * 7));

        // check the third memory location
        EXPECT_EQ(entries[2].start,
                  reinterpret_cast<uint64_t>(addr) + 4096 * 9);
        EXPECT_EQ(entries[2].location, locationb);
        EXPECT_EQ(entries[2].len, static_cast<size_t>(4096 - 1024 * 2));
    }

    numa_free(addr, size);
}

namespace {

constexpr size_t kHugePage = 2 * 1024 * 1024;

// Maps `size` bytes aligned to 2MB so that THP can back them.
void *mapAligned(size_t size, void **raw, size_t *raw_size) {
    *raw_size = size + kHugePage;
    *raw = mmap(nullptr, *raw_size, PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (*raw == MAP_FAILED) return nullptr;
    uintptr_t p = reinterpret_cast<uintptr_t>(*raw);
    return reinterpret_cast<void *>((p + kHugePage - 1) & ~(kHugePage - 1));
}

}  // namespace

TEST(MemoryLocationTest, ThpDetectionNoHugepage) {
    void *raw;
    size_t raw_size;
    const size_t size = 2 * kHugePage;
    void *addr = mapAligned(size, &raw, &raw_size);
    ASSERT_NE(addr, nullptr);
    ASSERT_EQ(madvise(addr, size, MADV_NOHUGEPAGE), 0);

    EXPECT_FALSE(mooncake::hasHugepageAdvice(addr));
    memset(addr, 1, size);
    EXPECT_FALSE(mooncake::isThpBacked(addr, size));

    munmap(raw, raw_size);
}

TEST(MemoryLocationTest, ThpDetectionNotFaultedIn) {
    void *raw;
    size_t raw_size;
    const size_t size = 2 * kHugePage;
    void *addr = mapAligned(size, &raw, &raw_size);
    ASSERT_NE(addr, nullptr);
    if (madvise(addr, size, MADV_HUGEPAGE) != 0) {
        munmap(raw, raw_size);
        GTEST_SKIP() << "MADV_HUGEPAGE not supported";
    }

    EXPECT_TRUE(mooncake::hasHugepageAdvice(addr));
    // Nothing resident yet, so it is not THP-backed.
    EXPECT_FALSE(mooncake::isThpBacked(addr, size));

    munmap(raw, raw_size);
}

TEST(MemoryLocationTest, ThpDetectionFullAndPartial) {
    void *raw;
    size_t raw_size;
    const size_t size = 4 * kHugePage;
    char *addr = static_cast<char *>(mapAligned(size, &raw, &raw_size));
    ASSERT_NE(addr, nullptr);
    // First half THP, second half 4KB pages: two VMAs.
    const size_t half = size / 2;
    if (madvise(addr, half, MADV_HUGEPAGE) != 0) {
        munmap(raw, raw_size);
        GTEST_SKIP() << "MADV_HUGEPAGE not supported";
    }
    ASSERT_EQ(madvise(addr + half, half, MADV_NOHUGEPAGE), 0);
    memset(addr, 1, size);

    EXPECT_TRUE(mooncake::hasHugepageAdvice(addr));
    EXPECT_FALSE(mooncake::hasHugepageAdvice(addr + half));
    if (!mooncake::isThpBacked(addr, half)) {
        munmap(raw, raw_size);
        GTEST_SKIP() << "THP did not back the MADV_HUGEPAGE range (THP "
                        "disabled or no free huge pages)";
    }
    EXPECT_TRUE(mooncake::isThpBacked(addr, kHugePage));
    EXPECT_FALSE(mooncake::isThpBacked(addr + half, half));
    EXPECT_FALSE(mooncake::isThpBacked(addr, size));

    munmap(raw, raw_size);
}

TEST(MemoryLocationTest, DetectBufferPageSizeHostAndUnknown) {
    const auto base = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    void *addr = mmap(nullptr, base * 2, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(addr, MAP_FAILED);
    EXPECT_EQ(mooncake::detectBufferPageSize(addr), base);
    EXPECT_EQ(mooncake::detectBufferPageSize(static_cast<char *>(addr) + 1),
              base);
    EXPECT_EQ(munmap(addr, base * 2), 0);
    EXPECT_EQ(mooncake::detectBufferPageSize(addr), base);
    EXPECT_EQ(mooncake::detectBufferPageSize(nullptr), base);

    void *shared = mmap(nullptr, base * 2, PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(shared, MAP_FAILED);
    EXPECT_EQ(mooncake::detectBufferPageSize(shared), base);
    EXPECT_EQ(munmap(shared, base * 2), 0);

    // THP-advised anonymous memory still reports the base kernel page size.
    void *raw = nullptr;
    size_t raw_size = 0;
    void *thp = mapAligned(kHugePage, &raw, &raw_size);
    ASSERT_NE(thp, nullptr);
    (void)madvise(thp, kHugePage, MADV_HUGEPAGE);
    EXPECT_EQ(mooncake::detectBufferPageSize(thp), base);
    EXPECT_EQ(munmap(raw, raw_size), 0);
}

TEST(MemoryLocationTest, DetectBufferPageSizeHugeTlb) {
    // MAP_NORESERVE lets the VMA be inspected without reserving huge pages;
    // do not touch the mapping so an unbacked huge page cannot SIGBUS.
    void *addr = mmap(nullptr, kHugePage, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | MAP_HUGE_2MB |
                          MAP_NORESERVE,
                      -1, 0);
    if (addr == MAP_FAILED) GTEST_SKIP() << "No HugeTLB support available";
    EXPECT_EQ(mooncake::detectBufferPageSize(addr), kHugePage);
    EXPECT_EQ(mooncake::detectBufferPageSize(static_cast<char *>(addr) + 1),
              kHugePage);
    EXPECT_EQ(munmap(addr, kHugePage), 0);

    int fd =
        memfd_create("detect_page_size_hugetlb", MFD_HUGETLB | MFD_HUGE_2MB);
    if (fd >= 0) {
        if (ftruncate(fd, kHugePage) == 0) {
            void *memfd_addr = mmap(nullptr, kHugePage, PROT_READ | PROT_WRITE,
                                    MAP_SHARED | MAP_NORESERVE, fd, 0);
            if (memfd_addr != MAP_FAILED) {
                EXPECT_EQ(mooncake::detectBufferPageSize(memfd_addr),
                          kHugePage);
                EXPECT_EQ(munmap(memfd_addr, kHugePage), 0);
            }
        }
        close(fd);
    }
}

#ifdef USE_CUDA
TEST(MemoryLocationTest, DetectBufferPageSizeCudaAllocations) {
    int devices = 0;
    if (cudaGetDeviceCount(&devices) != cudaSuccess || devices == 0)
        GTEST_SKIP() << "No CUDA device available";
    const auto base = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    void *addr = nullptr;
    ASSERT_EQ(cudaMalloc(&addr, base * 2), cudaSuccess);
    EXPECT_EQ(mooncake::detectBufferPageSize(addr), base);
    EXPECT_EQ(mooncake::detectBufferPageSize(static_cast<char *>(addr) + 1),
              base);
    EXPECT_EQ(cudaFree(addr), cudaSuccess);

    // Unified memory is classified DEVICE too: it must retain host VMA lookup.
    ASSERT_EQ(cudaMallocManaged(&addr, base * 2), cudaSuccess);
    EXPECT_EQ(mooncake::detectBufferPageSize(addr), base);
    EXPECT_EQ(cudaFree(addr), cudaSuccess);

    ASSERT_EQ(cudaMallocHost(&addr, base * 2), cudaSuccess);
    EXPECT_EQ(mooncake::detectBufferPageSize(addr), base);
    EXPECT_EQ(cudaFreeHost(addr), cudaSuccess);
}
#endif
