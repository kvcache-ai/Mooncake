// Copyright 2026 KVCache.AI
// Fallback-path tests for the global mmap allocator wrapper.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <unistd.h>

#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <limits>
#include <string>

#include "common/client_buffer_allocation.h"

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
    }

    void TearDown() override {
        unsetenv("MC_STORE_HUGEPAGE_SIZE");
        unsetenv("MC_STORE_USE_HUGEPAGE");
    }
};

TEST_F(MmapArenaFallbackTest,
       ExplicitHugepageRequestDoesNotSilentlyFallbackToRegularPages) {
    if (HostHasReservedHugepages()) {
        GTEST_SKIP() << "Host has reserved hugepages; this strict-fallback "
                        "test only proves itself on hugepage-free hosts";
    }

    setenv("MC_STORE_USE_HUGEPAGE", "1", 1);

    FLAGS_minloglevel = google::INFO;
    testing::internal::CaptureStderr();
    void* ptr = AllocateBufferMmapMemory(64 * 1024, 64);
    const std::string logs = testing::internal::GetCapturedStderr();

    EXPECT_EQ(ptr, nullptr) << logs;
    EXPECT_EQ(logs.find("retrying without huge pages"), std::string::npos)
        << logs;
}

TEST_F(MmapArenaFallbackTest, HonorsPageAlignment) {
    const size_t alloc_size = 64 * 1024;
    constexpr size_t BUFFER_ALIGNMENT = 64;

    void* ptr = AllocateBufferMmapMemory(alloc_size, BUFFER_ALIGNMENT);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % BUFFER_ALIGNMENT, 0u);

    memset(ptr, 0xAB, alloc_size);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[0], 0xAB);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[alloc_size - 1], 0xAB);

    FreeBufferMmapMemory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, NoHugepagesAllocFree) {
    unsetenv("MC_STORE_USE_HUGEPAGE");

    const size_t alloc_size = 65000;
    constexpr size_t BUFFER_ALIGNMENT = 64;

    void* ptr = AllocateBufferMmapMemory(alloc_size, BUFFER_ALIGNMENT);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % 4096, 0u);

    memset(ptr, 0xCD, alloc_size);
    EXPECT_EQ(static_cast<uint8_t*>(ptr)[0], 0xCD);

    FreeBufferMmapMemory(ptr, alloc_size);
}

TEST_F(MmapArenaFallbackTest, PageAlignmentBoundaries) {
    constexpr size_t MAX = std::numeric_limits<size_t>::max();
    EXPECT_EQ(TryAlignToPage(MAX, 0), MAX);
    for (const size_t page : {SZ_2MB, SZ_512MB, SZ_1GB}) {
        SCOPED_TRACE(page);
        const size_t last = MAX - (page - 1);
        EXPECT_EQ(TryAlignToPage(0, page), 0u);
        EXPECT_EQ(TryAlignToPage(last - 1, page), last);
        EXPECT_EQ(TryAlignToPage(last, page), last);
        EXPECT_FALSE(TryAlignToPage(last + 1, page));
        EXPECT_FALSE(TryAlignToPage(MAX, page));
    }
}

TEST_F(MmapArenaFallbackTest, RejectsAlignmentOverflowBeforeMmap) {
    auto expect_overflow = [] {
        // A wrapped length of zero would also fail in mmap().
        testing::internal::CaptureStderr();
        void* ptr =
            AllocateBufferMmapMemory(std::numeric_limits<size_t>::max(), 0);
        const auto logs = testing::internal::GetCapturedStderr();
        EXPECT_EQ(ptr, nullptr) << logs;
        EXPECT_NE(logs.find("mmap size alignment overflow"), std::string::npos)
            << logs;
        EXPECT_EQ(logs.find("mmap failed"), std::string::npos) << logs;
    };

    ASSERT_EQ(unsetenv("MC_STORE_USE_HUGEPAGE"), 0);
    expect_overflow();
    ASSERT_EQ(setenv("MC_STORE_USE_HUGEPAGE", "1", 1), 0);
    for (const char* size : {"2MB", "512MB", "1GB"}) {
        SCOPED_TRACE(size);
        ASSERT_EQ(setenv("MC_STORE_HUGEPAGE_SIZE", size, 1), 0);
        expect_overflow();
    }
}

TEST_F(MmapArenaFallbackTest, PublishesMappedSizeOnlyOnSuccess) {
    ASSERT_EQ(unsetenv("MC_STORE_USE_HUGEPAGE"), 0);
    const size_t page = getpagesize();
    size_t mapped_size = 0;
    void* ptr = AllocateBufferMmapMemory(page + 1, 64, mapped_size);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(mapped_size, 2 * page);
    FreeBufferMmapMemory(ptr, mapped_size);

    for (size_t size : {size_t{0}, std::numeric_limits<size_t>::max()}) {
        SCOPED_TRACE(size);
        mapped_size = page;
        EXPECT_EQ(AllocateBufferMmapMemory(size, 64, mapped_size), nullptr);
        EXPECT_EQ(mapped_size, 0u);
    }
}

TEST_F(MmapArenaFallbackTest, AllocateFreeCycle) {
    constexpr int CYCLES = 8;
    constexpr size_t ALLOC_SIZE_BYTES = 128 * 1024;
    constexpr size_t BUFFER_ALIGNMENT = 64;

    for (int i = 0; i < CYCLES; ++i) {
        void* ptr =
            AllocateBufferMmapMemory(ALLOC_SIZE_BYTES, BUFFER_ALIGNMENT);
        ASSERT_NE(ptr, nullptr) << "Allocation failed on cycle " << i;
        EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % BUFFER_ALIGNMENT, 0u);
        memset(ptr, static_cast<uint8_t>(i), ALLOC_SIZE_BYTES);
        FreeBufferMmapMemory(ptr, ALLOC_SIZE_BYTES);
    }
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    return RUN_ALL_TESTS();
}
