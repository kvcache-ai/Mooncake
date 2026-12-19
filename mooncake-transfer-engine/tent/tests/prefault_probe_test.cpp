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
    if (advice == MADV_POPULATE_WRITE)
        g_populates.emplace_back(reinterpret_cast<uintptr_t>(addr), length);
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

class MappedBuffer {
   public:
    MappedBuffer() {
        addr_ = mmap(nullptr, kPage * kPages, PROT_READ | PROT_WRITE,
                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    }
    ~MappedBuffer() {
        if (addr_ != MAP_FAILED) munmap(addr_, kPage * kPages);
    }
    uintptr_t start() const { return reinterpret_cast<uintptr_t>(addr_); }
    char* data() const { return static_cast<char*>(addr_); }
    bool ok() const { return addr_ != MAP_FAILED; }

   private:
    void* addr_;
};

std::vector<size_t> populatesInside(const MappedBuffer& buffer) {
    std::vector<size_t> lengths;
    for (const auto& [addr, length] : g_populates)
        if (addr >= buffer.start() && addr < buffer.start() + kPage * kPages)
            lengths.push_back(length);
    return lengths;
}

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

TEST_F(PrefaultProbeTest, ResidentPagesSkipTheFullPrefault) {
    MappedBuffer buffer;
    ASSERT_TRUE(buffer.ok());
    memset(buffer.data(), 1, kPage * kPages);
    auto pages = pageList(buffer);
    std::vector<int> status(kPages, -1);
    EXPECT_EQ(probePageNodes(pages.data(), kPages, buffer.start(),
                             status.data(), false, "PrefaultProbeTest"),
              0);
    EXPECT_EQ(g_probe_calls, 1);
    EXPECT_EQ(populatesInside(buffer), std::vector<size_t>{kPage});
    for (int node : status) EXPECT_EQ(node, 0);
}

TEST_F(PrefaultProbeTest, OnePagePerHugePageIsPopulated) {
    constexpr size_t kHugePage = 2ull << 20;
    const size_t length = 3 * kHugePage + kPage;
    void* addr = mmap(nullptr, length, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(addr, MAP_FAILED);
    const auto start = reinterpret_cast<uintptr_t>(addr);
    populateOnePagePerHugePage(start, length);
    std::vector<std::pair<uintptr_t, size_t>> expected = {
        {start, kPage},
        {start + kHugePage, kPage},
        {start + 2 * kHugePage, kPage},
        {start + 3 * kHugePage, kPage}};
    EXPECT_EQ(g_populates, expected);
    munmap(addr, length);
}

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
