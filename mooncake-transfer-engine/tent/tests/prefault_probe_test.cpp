// Copyright 2025 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/common/utils/prefault.h"

#include <gtest/gtest.h>

#include <cerrno>
#include <cstring>
#include <utility>
#include <vector>

#include <sys/mman.h>

namespace {
int g_probe_calls = 0;
int g_unplaced_answers = 0;
std::vector<std::pair<uintptr_t, size_t>> g_populates;
}  // namespace

extern "C" int __real_madvise(void* addr, size_t length, int advice);
extern "C" int __wrap_madvise(void* addr, size_t length, int advice) {
#ifdef MADV_POPULATE_WRITE
    if (advice == MADV_POPULATE_WRITE)
        g_populates.emplace_back(reinterpret_cast<uintptr_t>(addr), length);
#endif
    return __real_madvise(addr, length, advice);
}

extern "C" long __wrap_numa_move_pages(int, unsigned long count, void** pages,
                                       const int*, int* status, int) {
    ++g_probe_calls;
    for (unsigned long i = 0; i < count; ++i) {
        unsigned char resident = 0;
        bool mapped = mincore(pages[i], 1, &resident) == 0 && (resident & 1);
        status[i] = mapped && g_unplaced_answers == 0 ? 0 : -ENOENT;
    }
    if (g_unplaced_answers > 0) --g_unplaced_answers;
    return 0;
}

namespace mooncake {
namespace tent {
namespace {

class PrefaultProbeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        g_probe_calls = 0;
        g_unplaced_answers = 0;
        g_populates.clear();
    }
};

constexpr size_t kPage = 4096;
constexpr int kPages = 64;
constexpr uintptr_t kHugePage = 2ull << 20;

class HugeAlignedMapping {
   public:
    explicit HugeAlignedMapping(size_t length)
        : raw_length_(length + kHugePage) {
        raw_ = mmap(nullptr, raw_length_, PROT_READ | PROT_WRITE,
                    MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        start_ = (reinterpret_cast<uintptr_t>(raw_) + kHugePage - 1) &
                 ~(kHugePage - 1);
    }
    ~HugeAlignedMapping() {
        if (raw_ != MAP_FAILED) munmap(raw_, raw_length_);
    }
    uintptr_t start() const { return start_; }
    bool ok() const { return raw_ != MAP_FAILED; }

   private:
    size_t raw_length_;
    void* raw_;
    uintptr_t start_;
};

class MappedBuffer {
   public:
    MappedBuffer() : mapping_(kPage * kPages) {}
    uintptr_t start() const { return mapping_.start(); }
    char* data() const { return reinterpret_cast<char*>(mapping_.start()); }
    bool ok() const { return mapping_.ok(); }

   private:
    HugeAlignedMapping mapping_;
};

#ifdef MADV_POPULATE_WRITE
bool populateWriteSupported() {
    HugeAlignedMapping probe(kPage);
    return probe.ok() && __real_madvise(reinterpret_cast<void*>(probe.start()),
                                        kPage, MADV_POPULATE_WRITE) == 0;
}

std::vector<size_t> populatesInside(const MappedBuffer& buffer) {
    std::vector<size_t> lengths;
    for (const auto& [addr, length] : g_populates)
        if (addr >= buffer.start() && addr < buffer.start() + kPage * kPages)
            lengths.push_back(length);
    return lengths;
}
#endif

std::vector<void*> pageList(const MappedBuffer& buffer) {
    std::vector<void*> pages(kPages);
    for (int i = 0; i < kPages; ++i) pages[i] = buffer.data() + i * kPage;
    return pages;
}

TEST_F(PrefaultProbeTest, ResidentOnlyWhenEveryPageIsMapped) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    EXPECT_FALSE(pagesResident(buffer.start(), kPage * kPages));
    memset(buffer.data(), 1, kPage * kPages);
    EXPECT_TRUE(pagesResident(buffer.start(), kPage * kPages));
    ASSERT_EQ(madvise(buffer.data() + 7 * kPage, kPage, MADV_DONTNEED), 0);
    EXPECT_FALSE(pagesResident(buffer.start(), kPage * kPages));
}

TEST_F(PrefaultProbeTest, UnmappedRangeIsNotResident) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    uintptr_t start = buffer.start();
    ASSERT_EQ(munmap(buffer.data(), kPage * kPages), 0);
    EXPECT_FALSE(pagesResident(start, kPage * kPages));
}

TEST_F(PrefaultProbeTest, MissingPagesArePrefaultedBeforeOneProbe) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    auto pages = pageList(buffer);
    std::vector<int> status(kPages, -1);
    EXPECT_EQ(probePageNodes(pages.data(), kPages, buffer.start(),
                             status.data(), false, "PrefaultProbeTest"),
              0);
    EXPECT_TRUE(pagesResident(buffer.start(), kPage * kPages));
    EXPECT_EQ(g_probe_calls, 1);
    for (int node : status) EXPECT_EQ(node, 0);
}

#ifdef MADV_POPULATE_WRITE
TEST_F(PrefaultProbeTest, ResidentPagesAreProbedWithoutPrefault) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    memset(buffer.data(), 1, kPage * kPages);
    auto pages = pageList(buffer);
    std::vector<int> status(kPages, -1);
    EXPECT_EQ(probePageNodes(pages.data(), kPages, buffer.start(),
                             status.data(), false, "PrefaultProbeTest"),
              0);
    EXPECT_EQ(g_probe_calls, 1);
    EXPECT_TRUE(populatesInside(buffer).empty());
    for (int node : status) EXPECT_EQ(node, 0);
}

TEST_F(PrefaultProbeTest, EachHugePageIsWarmedOnce) {
    if (!populateWriteSupported()) GTEST_SKIP() << "MADV_POPULATE_WRITE";
    const size_t length = 3 * kHugePage + kPage;
    HugeAlignedMapping mapping(length);
    ASSERT_TRUE(mapping.ok());
    const uintptr_t start = mapping.start();
    warmHugePagesForRegistration(start, length);
    const size_t page = systemPageSize();
    std::vector<std::pair<uintptr_t, size_t>> expected = {
        {start, page},
        {start + kHugePage, page},
        {start + 2 * kHugePage, page},
        {start + 3 * kHugePage, page}};
    EXPECT_EQ(g_populates, expected);
}

TEST_F(PrefaultProbeTest, UnalignedRangeWarmsEveryHugePageItSpans) {
    if (!populateWriteSupported()) GTEST_SKIP() << "MADV_POPULATE_WRITE";
    HugeAlignedMapping mapping(2 * kHugePage);
    ASSERT_TRUE(mapping.ok());
    const size_t page = systemPageSize();
    const uintptr_t start = mapping.start() + kHugePage - page;
    warmHugePagesForRegistration(start, kHugePage);
    std::vector<std::pair<uintptr_t, size_t>> expected = {
        {start, page}, {mapping.start() + kHugePage, page}};
    EXPECT_EQ(g_populates, expected);
}
#endif

TEST_F(PrefaultProbeTest, UnplacedResidentPagesArePrefaultedAndProbedAgain) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    memset(buffer.data(), 1, kPage * kPages);
    g_unplaced_answers = 1;
    auto pages = pageList(buffer);
    std::vector<int> status(kPages, -1);
    EXPECT_EQ(probePageNodes(pages.data(), kPages, buffer.start(),
                             status.data(), false, "PrefaultProbeTest"),
              0);
    EXPECT_EQ(g_probe_calls, 2);
    for (int node : status) EXPECT_EQ(node, 0);
}

TEST_F(PrefaultProbeTest, PrefaultedPagesAreProbedOnce) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    g_unplaced_answers = 1;
    auto pages = pageList(buffer);
    std::vector<int> status(kPages, -1);
    probePageNodes(pages.data(), kPages, buffer.start(), status.data(), false,
                   "PrefaultProbeTest");
    EXPECT_TRUE(pagesResident(buffer.start(), kPage * kPages));
    EXPECT_EQ(g_probe_calls, 1);
}

TEST_F(PrefaultProbeTest, EmptyPageListIsNotProbed) {
    std::vector<int> status(1, -1);
    EXPECT_EQ(probePageNodes(nullptr, 0, 0, status.data(), false,
                             "PrefaultProbeTest"),
              0);
    EXPECT_EQ(g_probe_calls, 0);
}

TEST_F(PrefaultProbeTest, SkippedPrefaultLeavesPagesAlone) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    auto pages = pageList(buffer);
    std::vector<int> status(kPages, -1);
    probePageNodes(pages.data(), kPages, buffer.start(), status.data(), true,
                   "PrefaultProbeTest");
    EXPECT_FALSE(pagesResident(buffer.start(), kPage * kPages));
    EXPECT_EQ(g_probe_calls, 1);
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
