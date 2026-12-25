// ShmHelper allocation, prefault and lookup tests.
// Uses memfd_create + mmap, so it runs on Linux/CI.

#include <gtest/gtest.h>

#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>
#include <glog/logging.h>

#include "client/shm_helper.h"

namespace mooncake {

// allocate -> get_shm hits within the segment; get_shms contains it;
// after free, get_shm no longer finds it.
TEST(ShmHelperTest, AllocateFindFree) {
    auto* h = ShmHelper::get_instance();
    ASSERT_NE(h, nullptr);

    const size_t TEST_SIZE = 1 << 20;  // 1 MiB
    void* p = h->allocate(TEST_SIZE);
    ASSERT_NE(p, nullptr);

    // An address inside the segment resolves to it.
    auto seg = h->get_shm(static_cast<uint8_t*>(p) + 16);
    ASSERT_NE(seg, nullptr);
    EXPECT_EQ(seg->base_addr, p);
    EXPECT_GE(seg->size, TEST_SIZE);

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

TEST(ShmHelperTest, FreeRetriesOnlyUnmapAfterFailure) {
    auto* h = ShmHelper::get_instance();
    void* p = h->allocate(4096);
    auto segment = h->get_shm(p);
    ASSERT_NE(segment, nullptr);
    ASSERT_GE(segment->fd, 0);

    // Linux rejects zero-length munmap without changing the mapping.
    const auto size = segment->size;
    segment->size = 0;
    EXPECT_EQ(h->free(p), -1);
    segment->size = size;
    EXPECT_EQ(segment->fd, -1);
    EXPECT_EQ(h->get_shm(p), segment);

    // A new allocation may already own the old descriptor number.
    void* next = h->allocate(4096);
    auto other = h->get_shm(next);
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(h->free(p), 0);
    EXPECT_EQ(h->get_shm(p), nullptr);
    EXPECT_NE(fcntl(other->fd, F_GETFD), -1);
    EXPECT_EQ(h->free(next), 0);
}

TEST(ShmHelperTest, CleanupRetainsOnlyFailedMappingsForRetry) {
    auto* h = ShmHelper::get_instance();
    void* p = h->allocate(4096);
    void* other = h->allocate(4096);
    auto segment = h->get_shm(p);
    ASSERT_NE(segment, nullptr);

    const auto size = segment->size;
    segment->size = 0;
    EXPECT_FALSE(h->cleanup());
    segment->size = size;
    EXPECT_EQ(h->get_shms().size(), 1u);
    EXPECT_EQ(segment->fd, -1);
    EXPECT_EQ(h->get_shm(p), segment);
    EXPECT_EQ(h->get_shm(other), nullptr);

    EXPECT_TRUE(h->cleanup());
    EXPECT_TRUE(h->get_shms().empty());
    EXPECT_EQ(segment->base_addr, nullptr);
    EXPECT_TRUE(h->cleanup());
}

TEST(ShmHelperTest, ParallelPrefaultLargeSegment) {
    constexpr char THREADS_ENV[] = "MC_SHM_PREFAULT_THREADS";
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
            EXPECT_EQ(had_old ? setenv(key, old_val.c_str(), 1) : unsetenv(key),
                      0);
        }
    } guard(THREADS_ENV);

    auto* h = ShmHelper::get_instance();
    ASSERT_NE(h, nullptr);
    const long raw_page_size = sysconf(_SC_PAGESIZE);
    ASSERT_GT(raw_page_size, 0);
    const size_t page_size = static_cast<size_t>(raw_page_size);
    constexpr size_t TEST_SIZE = (64ULL << 20) + 1;
    struct TestCase {
        const char* value;
        int expected_threads;
    };
    const TestCase cases[] = {
        {nullptr, 0}, {"0", 0},
        {"1", 1},     {"3", 3},
        {"100", 32},  {"", 0},
        {"abc", 0},   {"-4", 0},
        {"8x", 0},    {"99999999999999999999", 0},
    };
    auto release = [h](void* address) { EXPECT_EQ(h->free(address), 0); };
    for (const auto& [value, expected_threads] : cases) {
        SCOPED_TRACE(value ? value : "unset");
        ASSERT_EQ(value ? setenv(THREADS_ENV, value, 1) : unsetenv(THREADS_ENV),
                  0);
        std::unique_ptr<void, decltype(release)> allocation(nullptr, release);
        const auto min_log_level = FLAGS_minloglevel;
        const bool log_to_stderr = FLAGS_logtostderr;
        testing::internal::CaptureStderr();
        FLAGS_minloglevel = google::GLOG_INFO;
        FLAGS_logtostderr = true;
        EXPECT_NO_THROW(allocation.reset(h->allocate(TEST_SIZE)));
        FLAGS_logtostderr = log_to_stderr;
        FLAGS_minloglevel = min_log_level;
        const auto logs = testing::internal::GetCapturedStderr();

        void* p = allocation.get();
        ASSERT_NE(p, nullptr) << logs;
        auto seg = h->get_shm(p);
        ASSERT_NE(seg, nullptr);
        EXPECT_EQ(seg->base_addr, p);
        EXPECT_EQ(seg->size, TEST_SIZE);
        EXPECT_EQ(seg->requested_size, TEST_SIZE);

        // Both paths populate pages. Only user-space prefaulting logs
        // completion.
        const auto completion =
            logs.find("ShmHelper parallel prefault finished:");
        if (expected_threads == 0) {
            EXPECT_EQ(completion, std::string::npos) << logs;
        } else {
            ASSERT_NE(completion, std::string::npos) << logs;
            const auto thread_count =
                "(threads=" + std::to_string(expected_threads) + ")";
            EXPECT_NE(logs.find(thread_count, completion), std::string::npos)
                << logs;
        }

        // Check residency before reading any bytes, including the partial page.
        std::vector<unsigned char> pages((TEST_SIZE + page_size - 1) /
                                         page_size);
        ASSERT_EQ(mincore(p, TEST_SIZE, pages.data()), 0);
        EXPECT_TRUE(std::all_of(pages.begin(), pages.end(),
                                [](unsigned char page) { return page & 1; }));

        auto* bytes = static_cast<uint8_t*>(p);
        EXPECT_TRUE(std::all_of(bytes, bytes + TEST_SIZE,
                                [](uint8_t byte) { return byte == 0; }));
        bytes[0] = 0x5a;
        bytes[TEST_SIZE - 1] = 0xa5;
        EXPECT_EQ(bytes[0], 0x5a);
        EXPECT_EQ(bytes[TEST_SIZE - 1], 0xa5);
    }
}

}  // namespace mooncake
