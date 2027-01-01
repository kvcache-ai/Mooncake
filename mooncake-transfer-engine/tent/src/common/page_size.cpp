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
#include <sys/ioctl.h>
#include <sys/utsname.h>
#include <unistd.h>

#include <cerrno>
#include <cinttypes>
#include <cstdio>
#include <fstream>
#include <optional>
#include <string>

namespace mooncake {
namespace tent {

namespace {

// struct procmap_query and PROCMAP_QUERY (Linux 6.11) from <linux/fs.h>,
// spelled out so the build does not depend on the installed kernel headers.
// They are only used if the running kernel is new enough, see
// runningKernelHasProcmapQuery().
struct ProcmapQuery {
    uint64_t size;
    uint64_t query_flags;
    uint64_t query_addr;
    uint64_t vma_start;
    uint64_t vma_end;
    uint64_t vma_flags;
    uint64_t vma_page_size;
    uint64_t vma_offset;
    uint64_t inode;
    uint32_t dev_major;
    uint32_t dev_minor;
    uint32_t vma_name_size;
    uint32_t build_id_size;
    uint64_t vma_name_addr;
    uint64_t build_id_addr;
};
static_assert(sizeof(ProcmapQuery) == 104, "must match struct procmap_query");
constexpr unsigned long kProcmapQuery = _IOWR('f', 17, ProcmapQuery);

bool runningKernelHasProcmapQuery() {
    static const bool supported = [] {
        utsname name{};
        return uname(&name) == 0 && kernelReleaseHasProcmapQuery(name.release);
    }();
    return supported;
}

// Asks the kernel about the one mapping that contains addr. Returns 0 if there
// is none, and nullopt if the kernel is too old for the query or the query
// fails.
std::optional<uint64_t> queryPageSize(uint64_t addr) {
    if (!runningKernelHasProcmapQuery()) return std::nullopt;
    const int fd = ::open("/proc/self/maps", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return std::nullopt;
    ProcmapQuery query{};
    query.size = sizeof(query);
    query.query_addr = addr;
    const int rc = ::ioctl(fd, kProcmapQuery, &query);
    const int error = errno;
    ::close(fd);
    if (rc == 0) return query.vma_page_size;
    if (error == ENOENT) return 0;
    return std::nullopt;
}

// Whether /proc/self/maps, which is cheap to read, already shows that addr has
// base pages: it is not mapped, or its mapping is private and anonymous. The
// kernel backs every hugetlb mapping with a file, even an anonymous one, so its
// device is not 00:00.
bool hasOnlyBasePages(uint64_t addr) {
    std::ifstream maps("/proc/self/maps");
    std::string line;
    while (std::getline(maps, line)) {
        uint64_t start = 0, end = 0, offset = 0, inode = 0;
        unsigned int dev_major = 0, dev_minor = 0;
        char perms[5] = {};
        if (std::sscanf(line.c_str(),
                        "%" SCNx64 "-%" SCNx64 " %4s %" SCNx64
                        " %x:%x %" SCNu64,
                        &start, &end, perms, &offset, &dev_major, &dev_minor,
                        &inode) != 7) {
            return false;
        }
        if (addr < start) return true;  // the mappings are in address order
        if (addr < end) {
            return perms[3] == 'p' && offset == 0 && dev_major == 0 &&
                   dev_minor == 0 && inode == 0;
        }
    }
    return maps.eof() && !maps.bad();
}

// Reads the size from /proc/self/smaps. That is slow in a process with much
// resident memory: for every mapping up to the one with addr, the kernel walks
// all page tables. Returns 0 if the size is not found.
uint64_t readPageSizeFromSmaps(uint64_t addr) {
    std::ifstream smaps("/proc/self/smaps");
    std::string line;
    bool in_range = false;
    while (std::getline(smaps, line)) {
        uint64_t start = 0, end = 0, kb = 0;
        if (std::sscanf(line.c_str(), "%" SCNx64 "-%" SCNx64, &start, &end) ==
            2) {
            if (addr < start) break;
            in_range = addr < end;
        } else if (in_range &&
                   std::sscanf(line.c_str(), "KernelPageSize: %" SCNu64 " kB",
                               &kb) == 1) {
            return kb * 1024;
        }
    }
    return 0;
}

}  // namespace

bool kernelReleaseHasProcmapQuery(const char *release) {
    unsigned int major = 0, minor = 0;
    if (std::sscanf(release, "%u.%u", &major, &minor) != 2) return false;
    return major > 6 || (major == 6 && minor >= 11);
}

uint64_t detectPageSize(uint64_t addr) {
    uint64_t page_size = 0;
    if (const auto queried = queryPageSize(addr)) {
        page_size = *queried;
    } else if (!hasOnlyBasePages(addr)) {
        page_size = readPageSizeFromSmaps(addr);
    }
    return page_size ? page_size : static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
}

}  // namespace tent
}  // namespace mooncake
