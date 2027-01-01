// Copyright 2026 KVCache.AI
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

#include "tent/common/utils/page_size.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <linux/memfd.h>
#include <linux/mman.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <fstream>
#include <iterator>
#include <string>

namespace mooncake {
namespace tent {
namespace {

constexpr size_t kHugePage = 2 * 1024 * 1024;
const size_t kBasePage = sysconf(_SC_PAGESIZE);

// Memory that is unmapped at the end of the scope.
class Mapping {
   public:
    Mapping(size_t length, int protection, int flags, int fd = -1)
        : address_(mmap(nullptr, length, protection, flags, fd, 0)),
          length_(length) {}
    ~Mapping() {
        if (valid()) munmap(address_, length_);
    }

    Mapping(const Mapping &) = delete;
    Mapping &operator=(const Mapping &) = delete;

    bool valid() const { return address_ != MAP_FAILED; }
    char *at(size_t offset) const {
        return static_cast<char *>(address_) + offset;
    }
    uint64_t pageSizeAt(size_t offset) const {
        return detectPageSize(reinterpret_cast<uint64_t>(at(offset)));
    }

   private:
    void *address_;
    size_t length_;
};

// Bytes this process has read from files so far.
uint64_t bytesRead() {
    std::ifstream io("/proc/self/io");
    std::string name;
    uint64_t bytes = 0;
    io >> name >> bytes;
    EXPECT_EQ(name, "rchar:");
    return bytes;
}

// Never touched, so MAP_NORESERVE makes this work without free huge pages.
constexpr int kAnonymousHugePages =
    MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | MAP_HUGE_2MB | MAP_NORESERVE;

TEST(PageSizeTest, AnonymousMemory) {
    for (int sharing : {MAP_PRIVATE, MAP_SHARED}) {
        SCOPED_TRACE(sharing == MAP_PRIVATE ? "private" : "shared");
        const Mapping memory(4 * kBasePage, PROT_READ | PROT_WRITE,
                             sharing | MAP_ANONYMOUS);
        ASSERT_TRUE(memory.valid()) << std::strerror(errno);
        EXPECT_EQ(memory.pageSizeAt(0), kBasePage);
        EXPECT_EQ(memory.pageSizeAt(2 * kBasePage + 1), kBasePage);
    }
}

TEST(PageSizeTest, FileMapping) {
    const int fd = open("/proc/self/exe", O_RDONLY | O_CLOEXEC);
    ASSERT_GE(fd, 0) << std::strerror(errno);
    const Mapping file(2 * kBasePage, PROT_READ, MAP_PRIVATE, fd);
    close(fd);
    ASSERT_TRUE(file.valid()) << std::strerror(errno);
    EXPECT_EQ(file.pageSizeAt(0), kBasePage);
    EXPECT_EQ(file.pageSizeAt(kBasePage + 1), kBasePage);
}

TEST(PageSizeTest, UnmappedAddress) {
    void *address =
        mmap(nullptr, kBasePage, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ASSERT_NE(address, MAP_FAILED) << std::strerror(errno);
    ASSERT_EQ(munmap(address, kBasePage), 0) << std::strerror(errno);
    EXPECT_EQ(detectPageSize(reinterpret_cast<uint64_t>(address)), kBasePage);
    EXPECT_EQ(detectPageSize(0), kBasePage);
    // Above every mapping.
    EXPECT_EQ(detectPageSize(~uint64_t{0}), kBasePage);
}

TEST(PageSizeTest, AnonymousHugePages) {
    const Mapping memory(3 * kHugePage, PROT_READ | PROT_WRITE,
                         kAnonymousHugePages);
    if (!memory.valid()) {
        GTEST_SKIP() << "cannot map huge pages: " << std::strerror(errno);
    }
    EXPECT_EQ(memory.pageSizeAt(0), kHugePage);
    EXPECT_EQ(memory.pageSizeAt(kHugePage + kBasePage + 1), kHugePage);

    // An unmapped address does not get the page size of its neighbors.
    ASSERT_EQ(munmap(memory.at(kHugePage), kHugePage), 0)
        << std::strerror(errno);
    EXPECT_EQ(memory.pageSizeAt(kHugePage), kBasePage);
}

TEST(PageSizeTest, SharedHugePages) {
    const int fd = memfd_create("tent_page_size_test",
                                MFD_CLOEXEC | MFD_HUGETLB | MFD_HUGE_2MB);
    if (fd < 0) GTEST_SKIP() << "memfd_create: " << std::strerror(errno);
    EXPECT_EQ(ftruncate(fd, kHugePage), 0) << std::strerror(errno);
    const Mapping memory(kHugePage, PROT_READ | PROT_WRITE,
                         MAP_SHARED | MAP_NORESERVE, fd);
    close(fd);
    if (!memory.valid()) {
        GTEST_SKIP() << "cannot map huge pages: " << std::strerror(errno);
    }
    EXPECT_EQ(memory.pageSizeAt(0), kHugePage);
    EXPECT_EQ(memory.pageSizeAt(kBasePage + 1), kHugePage);
}

TEST(PageSizeTest, KernelReleasesWithProcmapQuery) {
    for (const char *release :
         {"6.11.0", "6.11", "6.11.0-rc1", "6.18.44-generic", "7.0.1", "10.2"}) {
        EXPECT_TRUE(kernelReleaseHasProcmapQuery(release)) << release;
    }
    for (const char *release :
         {"6.10.14", "6.9.12", "6.1.0-18-amd64", "5.15.0-131-generic",
          "4.18.0-553.el8.x86_64", "6", "", "linux"}) {
        EXPECT_FALSE(kernelReleaseHasProcmapQuery(release)) << release;
    }
}

TEST(PageSizeTest, ProcessWithManyMappings) {
    const Mapping huge(kHugePage, PROT_READ | PROT_WRITE, kAnonymousHugePages);
    constexpr size_t kPages = 2048;
    const Mapping memory(kPages * kBasePage, PROT_NONE,
                         MAP_PRIVATE | MAP_ANONYMOUS);
    ASSERT_TRUE(memory.valid()) << std::strerror(errno);
    // The kernel cannot merge neighbors that have different permissions, so
    // every page becomes a mapping of its own.
    for (size_t page = 0; page < kPages; page += 2) {
        ASSERT_EQ(mprotect(memory.at(page * kBasePage), kBasePage, PROT_READ),
                  0)
            << std::strerror(errno);
    }
    std::ifstream maps("/proc/self/maps");
    ASSERT_GE(std::count(std::istreambuf_iterator<char>(maps), {}, '\n'), 2000);

    for (size_t page : {size_t{0}, kPages / 2, kPages - 1}) {
        const uint64_t before = bytesRead();
        EXPECT_EQ(memory.pageSizeAt(page * kBasePage), kBasePage);
        // The point of the function: it must not read /proc/self/smaps here,
        // which has more than 1 MB now. /proc/self/maps has about 100 KB.
        EXPECT_LT(bytesRead() - before, 512 * 1024);
    }
    if (!huge.valid()) GTEST_SKIP() << "cannot map huge pages";
    EXPECT_EQ(huge.pageSizeAt(0), kHugePage);
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
