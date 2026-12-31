// Copyright 2024 KVCache.AI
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

#include "memory_location.h"

#include <fcntl.h>
#include <sys/ioctl.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdio>
#include <fstream>
#include <optional>

#include "cuda_alike.h"

namespace mooncake {

namespace {

// struct procmap_query and PROCMAP_QUERY (Linux 6.11) from <linux/fs.h>,
// spelled out so the build does not depend on the installed kernel headers.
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

// Ask the kernel for the page size of the VMA containing addr. Returns 0 if
// addr is not mapped, or nullopt if PROCMAP_QUERY is not supported.
std::optional<size_t> queryVmaPageSize(void *addr) {
    int fd = open("/proc/self/maps", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return std::nullopt;
    ProcmapQuery query = {};
    query.size = sizeof(query);
    query.query_addr = reinterpret_cast<uintptr_t>(addr);
    int rc = ioctl(fd, kProcmapQuery, &query);
    const int err = errno;
    close(fd);
    if (rc == 0) return static_cast<size_t>(query.vma_page_size);
    if (err == ENOENT) return 0;
    return std::nullopt;
}

// Skip /proc/self/smaps when /proc/self/maps shows addr is unmapped or a
// private anonymous VMA (00:00 0); file-backed VMAs and errors fall back.
bool mayHaveNonBasePageSize(void *addr) {
    std::ifstream maps("/proc/self/maps");
    if (!maps.is_open()) return true;

    const uintptr_t target = reinterpret_cast<uintptr_t>(addr);
    std::string line;
    while (std::getline(maps, line)) {
        unsigned long start = 0, end = 0, offset = 0, inode = 0;
        unsigned int dev_major = 0, dev_minor = 0;
        char perms[8] = {};
        if (std::sscanf(line.c_str(), "%lx-%lx %7s %lx %x:%x %lu", &start, &end,
                        perms, &offset, &dev_major, &dev_minor, &inode) != 7) {
            return true;
        }
        if (target < start) return false;
        if (target < end) {
            const bool is_private_anon = perms[3] == 'p' && offset == 0 &&
                                         dev_major == 0 && dev_minor == 0 &&
                                         inode == 0;
            return !is_private_anon;
        }
    }
    return !maps.eof() || maps.bad();
}

}  // namespace

size_t detectBufferPageSize(void *addr) {
    const size_t fallback = static_cast<size_t>(sysconf(_SC_PAGESIZE));
#ifdef USE_CUDA
    // GPU device allocations are not HugeTLB host VMAs. Keep managed and
    // unclassified addresses on the existing host-page discovery path.
    CUmemorytype memory_type{};
    unsigned int managed = 1;
    CUpointer_attribute attributes[] = {CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
                                        CU_POINTER_ATTRIBUTE_IS_MANAGED};
    void *values[] = {&memory_type, &managed};
    if (MOONCAKE_CUDA_SYMBOL(cuPointerGetAttributes)(
            2, attributes, values, reinterpret_cast<CUdeviceptr>(addr)) ==
            CUDA_SUCCESS &&
        memory_type == CU_MEMORYTYPE_DEVICE && managed == 0) {
        return fallback;
    }
#endif
    // Reading smaps walks the page tables of every mapping up to and
    // including addr's, which takes hundreds of milliseconds once several GB
    // are resident. PROCMAP_QUERY looks up the one VMA instead.
    if (auto queried = queryVmaPageSize(addr)) {
        return *queried > 0 ? *queried : fallback;
    }

    if (!mayHaveNonBasePageSize(addr)) return fallback;

    std::ifstream smaps("/proc/self/smaps");
    if (!smaps.is_open()) return fallback;

    const uintptr_t target = reinterpret_cast<uintptr_t>(addr);
    std::string line;
    bool in_range = false;

    while (std::getline(smaps, line)) {
        // VMA header: "start-end perms offset dev inode [pathname]".
        if (!line.empty() &&
            std::isxdigit(static_cast<unsigned char>(line[0]))) {
            unsigned long start = 0, end = 0;
            if (std::sscanf(line.c_str(), "%lx-%lx", &start, &end) == 2) {
                if (target < start) break;
                in_range = target >= start && target < end;
            }
        } else if (in_range && line.compare(0, 15, "KernelPageSize:") == 0) {
            unsigned long kb = 0;
            if (std::sscanf(line.c_str(), "KernelPageSize: %lu kB", &kb) == 1 &&
                kb > 0) {
                return kb * 1024;
            }
        }
    }
    return fallback;
}

// Parses a smaps VMA header ("start-end perms ..."). Field lines can start
// with a hex digit too (e.g. "AnonHugePages:"), so a leading hex digit alone
// does not identify a header.
static bool parseVmaHeader(const std::string &line, unsigned long *start,
                           unsigned long *end) {
    char dash = 0;
    return !line.empty() &&
           std::isxdigit(static_cast<unsigned char>(line[0])) &&
           std::sscanf(line.c_str(), "%lx%c%lx", start, &dash, end) == 3 &&
           dash == '-';
}

bool hasHugepageAdvice(void *addr) {
    std::ifstream smaps("/proc/self/smaps");
    if (!smaps.is_open()) return false;

    const uintptr_t target = reinterpret_cast<uintptr_t>(addr);
    std::string line;
    bool in_range = false;

    while (std::getline(smaps, line)) {
        unsigned long start = 0, end = 0;
        if (parseVmaHeader(line, &start, &end)) {
            in_range = target >= start && target < end;
        } else if (in_range && line.compare(0, 8, "VmFlags:") == 0) {
            // Two-letter flags separated by spaces; "hg" is MADV_HUGEPAGE.
            return (line + " ").find(" hg ") != std::string::npos;
        }
    }
    return false;
}

bool isThpBacked(void *addr, size_t length) {
    std::ifstream smaps("/proc/self/smaps");
    if (!smaps.is_open() || length == 0) return false;

    const uintptr_t begin = reinterpret_cast<uintptr_t>(addr);
    const uintptr_t finish = begin + length;
    std::string line;
    bool overlaps = false;
    size_t covered = 0;
    long rss_kb = -1;

    while (std::getline(smaps, line)) {
        unsigned long start = 0, end = 0;
        if (parseVmaHeader(line, &start, &end)) {
            overlaps = start < finish && end > begin;
            if (overlaps)
                covered += std::min<uintptr_t>(end, finish) -
                           std::max<uintptr_t>(start, begin);
            rss_kb = -1;
        } else if (overlaps && line.compare(0, 4, "Rss:") == 0) {
            if (std::sscanf(line.c_str(), "Rss: %ld kB", &rss_kb) != 1)
                return false;
        } else if (overlaps && line.compare(0, 14, "AnonHugePages:") == 0) {
            long thp_kb = -1;
            if (std::sscanf(line.c_str(), "AnonHugePages: %ld kB", &thp_kb) !=
                    1 ||
                rss_kb <= 0 || thp_kb != rss_kb)
                return false;
        }
    }
    return covered == length;
}

uintptr_t alignPage(uintptr_t address) { return address & ~(pagesize - 1); }

std::string genCpuNodeName(int node) {
    if (node >= 0) return "cpu:" + std::to_string(node);
    return kWildcardLocation;
}

std::string genGpuNodeName(int node) {
    if (node >= 0) return GPU_PREFIX + std::to_string(node);
    return kWildcardLocation;
}

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA) || defined(USE_SUNRISE)
// A GPU-less host (e.g. an RDMA-only sidecar) has no device for
// cudaPointerGetAttributes to classify, yet a CUDA-enabled build probes
// every buffer, each call failing and logging a per-buffer ERROR that
// buries real logs. Detect the absence once and skip the probe.
static bool detectCudaDevicePresent() {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        LOG(WARNING) << "No CUDA device detected; treating buffers as "
                        "host memory";
        return false;
    }
    return true;
}
#endif

const std::vector<MemoryLocationEntry> getMemoryLocation(void *start,
                                                         size_t len,
                                                         bool only_first_page) {
    std::vector<MemoryLocationEntry> entries;

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA) || defined(USE_SUNRISE)
    static const bool cuda_device_present = detectCudaDevicePresent();

    if (cuda_device_present) {
        cudaPointerAttributes attributes;
        cudaError_t result = cudaPointerGetAttributes(&attributes, start);
        if (result != cudaSuccess) {
            LOG(ERROR) << "cudaPointerGetAttributes failed (Error code: "
                       << result << " - " << cudaGetErrorString(result) << ")"
                       << std::endl;
            entries.push_back({(uint64_t)start, len, kWildcardLocation});
            return entries;
        }

        if (attributes.type == cudaMemoryTypeDevice) {
            entries.push_back(
                {(uint64_t)start, len, genGpuNodeName(attributes.device)});
            return entries;
        }
    }
#endif

    // start and end address may not be page aligned.
    uintptr_t aligned_start = alignPage((uintptr_t)start);
    long long n =
        only_first_page
            ? 1
            : (uintptr_t(start) - aligned_start + len + pagesize - 1) /
                  pagesize;
    void **pages = (void **)malloc(sizeof(void *) * n);
    int *status = (int *)malloc(sizeof(int) * n);

    for (long long i = 0; i < n; i++) {
        pages[i] = (void *)((char *)aligned_start + i * pagesize);
    }

    int rc = numa_move_pages(0, n, pages, nullptr, status, 0);
    if (rc != 0) {
        PLOG(WARNING) << "Failed to get NUMA node, addr: " << start
                      << ", len: " << len;
        entries.push_back({(uint64_t)start, len, kWildcardLocation});
        free(pages);
        free(status);
        return entries;
    }

    int node = status[0];
    uint64_t start_addr = (uint64_t)start;
    uint64_t new_start_addr;
    for (long long i = 1; i < n; i++) {
        if (status[i] != node) {
            new_start_addr = alignPage((uint64_t)start) + i * pagesize;
            entries.push_back({start_addr, size_t(new_start_addr - start_addr),
                               genCpuNodeName(node)});
            start_addr = new_start_addr;
            node = status[i];
        }
    }
    entries.push_back(
        {start_addr, (uint64_t)start + len - start_addr, genCpuNodeName(node)});
    free(pages);
    free(status);
    return entries;
}

/* ------------------------------------------------------------------ */
/* Segments location helpers                                          */
/* ------------------------------------------------------------------ */

std::string buildSegmentsLocation(size_t page_size,
                                  const std::vector<int> &numa_nodes) {
    std::string result =
        kSegmentsLocationPrefix + std::to_string(page_size) + ":";
    for (size_t i = 0; i < numa_nodes.size(); ++i) {
        if (i > 0) result += ",";
        result += std::to_string(numa_nodes[i]);
    }
    return result;
}

bool parseSegmentsLocation(const std::string &name,
                           SegmentsLocationInfo &info) {
    if (name.rfind(kSegmentsLocationPrefix, 0) != 0) return false;

    try {
        // "segments:<page_size>:<n0>,<n1>,..."
        std::string body = name.substr(kSegmentsLocationPrefix.size());
        auto colon = body.find(':');
        if (colon == std::string::npos) return false;

        info.page_size = std::stoull(body.substr(0, colon));
        info.numa_nodes.clear();

        std::string nodes_str = body.substr(colon + 1);
        size_t pos = 0;
        while (pos < nodes_str.size()) {
            auto comma = nodes_str.find(',', pos);
            std::string tok = (comma == std::string::npos)
                                  ? nodes_str.substr(pos)
                                  : nodes_str.substr(pos, comma - pos);
            if (!tok.empty()) {
                info.numa_nodes.push_back(std::stoi(tok));
            }
            pos = (comma == std::string::npos) ? nodes_str.size() : comma + 1;
        }
    } catch (const std::exception &) {
        return false;
    }
    return !info.numa_nodes.empty();
}

std::string resolveSegmentsLocation(const SegmentsLocationInfo &info,
                                    uint64_t buffer_length, uint64_t offset) {
    size_t n = info.numa_nodes.size();
    if (n == 0) return kWildcardLocation;
    size_t region_size = buffer_length / n;
    if (region_size == 0) return kWildcardLocation;
    size_t idx = offset / region_size;
    if (idx >= n) idx = n - 1;  // clamp for tail bytes
    return "cpu:" + std::to_string(info.numa_nodes[idx]);
}

}  // namespace mooncake
