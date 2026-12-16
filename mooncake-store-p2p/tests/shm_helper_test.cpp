// ShmHelper allocation, prefault and lookup tests.
// Uses memfd_create + mmap, so it runs on Linux/CI.

#include <gtest/gtest.h>

#include <sys/mman.h>
#include <unistd.h>

#include <cstdint>
#include <cstdlib>
#include <string>
#include <vector>

#include "client/shm_helper.h"

namespace mooncake {

// allocate -> get_shm hits within the segment; get_shms contains it;
// after free, get_shm no longer finds it.
TEST(ShmHelperTest, AllocateFindFree) {
    auto* h = ShmHelper::getInstance();
    ASSERT_NE(h, nullptr);

    const size_t kSize = 1 << 20;  // 1 MiB
    void* p = h->allocate(kSize);
    ASSERT_NE(p, nullptr);

    // An address inside the segment resolves to it.
    auto seg = h->get_shm(static_cast<uint8_t*>(p) + 16);
    ASSERT_NE(seg, nullptr);
    EXPECT_EQ(seg->base_addr, p);
    EXPECT_GE(seg->size, kSize);

    // The segment list contains the freshly allocated segment.
    bool found = false;
    for (const auto& s : h->get_shms()) {
        if (s->base_addr == p) {
            found = true;
            break;
        }
    }
    EXPECT_TRUE(found);

    EXPECT_EQ(h->free(p), 0);
    EXPECT_EQ(h->get_shm(p), nullptr);
    EXPECT_EQ(h->free(p), -1);  // freeing an unknown address fails
}

// Verify optional user-space parallel prefault (>= 64 MiB, non-hugepage) and
// rollback to MAP_POPULATE when MC_SHM_PREFAULT_THREADS=0.
TEST(ShmHelperTest, ParallelPrefaultLargeSegment) {
    struct EnvGuard {
        const char* key;
        bool had_old = false;
        std::string old_val;
        explicit EnvGuard(const char* k) : key(k) {
            if (const char* v = std::getenv(k)) {
                had_old = true;
                old_val = v;
            }
        }
        ~EnvGuard() {
            if (had_old) {
                setenv(key, old_val.c_str(), 1);
            } else {
                unsetenv(key);
            }
        }
    } guard("MC_SHM_PREFAULT_THREADS");

    auto* h = ShmHelper::getInstance();
    ASSERT_NE(h, nullptr);
    const long raw_page_size = sysconf(_SC_PAGESIZE);
    ASSERT_GT(raw_page_size, 0);
    const size_t page_size = static_cast<size_t>(raw_page_size);
    const size_t kSize = (64ULL << 20) + 4096;  // 64 MiB + 4 KiB

    // Parallel prefault path
    ASSERT_EQ(setenv("MC_SHM_PREFAULT_THREADS", "4", 1), 0);
    void* p = h->allocate(kSize);
    ASSERT_NE(p, nullptr);
    auto seg = h->get_shm(p);
    ASSERT_NE(seg, nullptr);
    EXPECT_EQ(seg->base_addr, p);
    EXPECT_GE(seg->size, kSize);
    EXPECT_EQ(seg->requested_size, kSize);

    // Check full-range residency BEFORE touching bytes[...] to avoid
    // demand-fault false positives across all worker slices and the tail page.
    std::vector<unsigned char> vec((kSize + page_size - 1) / page_size, 0);
    EXPECT_EQ(mincore(p, kSize, vec.data()), 0);
    size_t non_resident = 0;
    for (unsigned char v : vec) {
        if ((v & 1) == 0) {
            ++non_resident;
        }
    }
    EXPECT_EQ(non_resident, size_t{0});

    auto* bytes = static_cast<uint8_t*>(p);
    EXPECT_EQ(bytes[0], 0);
    EXPECT_EQ(bytes[kSize / 2], 0);
    EXPECT_EQ(bytes[kSize - 1], 0);
    bytes[0] = 0x5a;
    bytes[kSize - 1] = 0xa5;
    EXPECT_EQ(bytes[0], 0x5a);
    EXPECT_EQ(bytes[kSize - 1], 0xa5);
    EXPECT_EQ(h->free(p), 0);

    // Fallback MAP_POPULATE path (disabled)
    ASSERT_EQ(setenv("MC_SHM_PREFAULT_THREADS", "0", 1), 0);
    void* p2 = h->allocate(kSize);
    ASSERT_NE(p2, nullptr);
    EXPECT_EQ(static_cast<uint8_t*>(p2)[0], 0);
    EXPECT_EQ(static_cast<uint8_t*>(p2)[kSize - 1], 0);
    EXPECT_EQ(h->free(p2), 0);
}

}  // namespace mooncake
