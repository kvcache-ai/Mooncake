// Opt-in real kernel tests. Run only on an isolated two-NUMA fixture:
// MC_NUMA_TEST_PRIMARY_NODE=0 MC_NUMA_TEST_FALLBACK_NODE=1
// primary: no 2 MiB hugepages; fallback: >= 4 free 2 MiB hugepages;
// vm.nr_overcommit_hugepages=0. Tests never change kernel memory settings.
#include <gtest/gtest.h>
#include <numa.h>
#include <numaif.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <optional>
#include <string>
#include <vector>

#include "common/client_buffer_allocation.h"
#include "common.h"

namespace mooncake {
namespace {
class ScopedEnv {
   public:
    explicit ScopedEnv(const char* name) : name_(name) {
        if (const char* v = std::getenv(name)) old_ = v;
    }
    ~ScopedEnv() {
        if (old_)
            setenv(name_, old_->c_str(), 1);
        else
            unsetenv(name_);
    }

   private:
    const char* name_;
    std::optional<std::string> old_;
};
struct Mapping {
    void* address;
    size_t size;
    ~Mapping() {
        if (address) munmap(address, size);
    }
};
long ReadNumber(const std::string& path) {
    long value = -1;
    std::ifstream(path) >> value;
    return value;
}
std::string HugepagePath(int node, const char* file) {
    return "/sys/devices/system/node/node" + std::to_string(node) +
           "/hugepages/hugepages-2048kB/" + file;
}
class NumaSegmentIntegrationTest : public ::testing::Test {
   protected:
    void SetUp() override {
        const char* primary = std::getenv("MC_NUMA_TEST_PRIMARY_NODE");
        const char* fallback = std::getenv("MC_NUMA_TEST_FALLBACK_NODE");
        if (!primary || !fallback || numa_available() < 0) {
            GTEST_SKIP()
                << "Requires an explicit isolated NUMA/HugeTLB fixture";
        }
        nodes_ = {std::stoi(primary), std::stoi(fallback)};
        ASSERT_GE(nodes_[0], 0);
        ASSERT_GE(nodes_[1], 0);
        ASSERT_NE(nodes_[0], nodes_[1]);
        auto* mask = numa_allocate_nodemask();
        ASSERT_NE(mask, nullptr);
        const int allowed_result = get_mempolicy(
            nullptr, mask->maskp, mask->size + 1, nullptr, MPOL_F_MEMS_ALLOWED);
        const bool allowed = allowed_result == 0 &&
                             numa_bitmask_isbitset(mask, nodes_[0]) &&
                             numa_bitmask_isbitset(mask, nodes_[1]);
        numa_bitmask_clearall(mask);
        numa_bitmask_setbit(mask, nodes_[0]);
        const size_t scratch_size = getpagesize();
        void* scratch = mmap(nullptr, scratch_size, PROT_READ | PROT_WRITE,
                             MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        const bool mapped = scratch != MAP_FAILED;
        const bool bound = allowed && mapped &&
                           mbind(scratch, scratch_size, MPOL_BIND, mask->maskp,
                                 mask->size, 0) == 0;
        numa_bitmask_free(mask);
        int location = -1;
        int location_result = -1;
        if (bound) {
            *static_cast<volatile char*>(scratch) = 1;
            location_result =
                numa_move_pages(0, 1, &scratch, nullptr, &location, 0);
        }
        if (mapped) munmap(scratch, scratch_size);
        if (!allowed || !bound || location_result != 0 || location < 0) {
            GTEST_SKIP()
                << "Fixture requires allowed NUMA nodes and permission "
                   "for mbind and page-location queries";
        }
        ASSERT_EQ(ReadNumber(HugepagePath(nodes_[0], "nr_hugepages")), 0);
        ASSERT_GE(ReadNumber(HugepagePath(nodes_[1], "free_hugepages")), 4);
        ASSERT_EQ(ReadNumber("/proc/sys/vm/nr_overcommit_hugepages"), 0);
        setenv("MC_STORE_USE_HUGEPAGE", "1", 1);
        setenv("MC_STORE_HUGEPAGE_SIZE", "2MB", 1);
        unsetenv("MC_STORE_NUMA_ALLOW_FALLBACK");
        ::testing::GTEST_FLAG(death_test_style) = "threadsafe";
    }
    void ExpectNodes(void* ptr, size_t stride,
                     const std::vector<int>& expected) {
        std::vector<void*> pages;
        for (size_t i = 0; i < expected.size(); ++i) {
            pages.push_back(static_cast<char*>(ptr) + i * stride);
        }
        std::vector<int> status(pages.size(), -1);
        ASSERT_EQ(numa_move_pages(0, pages.size(), pages.data(), nullptr,
                                  status.data(), 0),
                  0);
        EXPECT_EQ(status, expected);
    }
    void ExpectHugepageSize(void* ptr) {
        std::ifstream smaps("/proc/self/smaps");
        std::string line;
        bool selected = false;
        while (std::getline(smaps, line)) {
            unsigned long begin, end, page_kb;
            if (std::sscanf(line.c_str(), "%lx-%lx", &begin, &end) == 2) {
                selected = reinterpret_cast<uintptr_t>(ptr) >= begin &&
                           reinterpret_cast<uintptr_t>(ptr) < end;
            } else if (selected &&
                       std::sscanf(line.c_str(), "KernelPageSize: %lu kB",
                                   &page_kb) == 1) {
                EXPECT_EQ(page_kb, 2048);
                return;
            }
        }
        FAIL() << "No KernelPageSize for mapped address";
    }
    ScopedEnv fallback_env_{"MC_STORE_NUMA_ALLOW_FALLBACK"};
    ScopedEnv huge_env_{"MC_STORE_USE_HUGEPAGE"};
    ScopedEnv size_env_{"MC_STORE_HUGEPAGE_SIZE"};
    std::vector<int> nodes_;
};

TEST_F(NumaSegmentIntegrationTest, OrdinaryPagesKeepEqualPreferredPlacement) {
    setenv("MC_STORE_NUMA_ALLOW_FALLBACK", "1", 1);
    const size_t page = SZ_2MB;
    Mapping map{allocate_buffer_numa_segments(4 * page, nodes_, getpagesize()),
                4 * page};
    ASSERT_NE(map.address, nullptr);
    auto* bytes = static_cast<volatile char*>(map.address);
    for (size_t i = 0; i < 4; ++i) bytes[i * page] = 42;
    ExpectNodes(map.address, page,
                {nodes_[0], nodes_[0], nodes_[1], nodes_[1]});
}

TEST_F(NumaSegmentIntegrationTest,
       StrictHugepagePopulationFailsOnEmptyLocalPool) {
    ASSERT_EXIT(
        {
            struct rlimit limit{};
            setrlimit(RLIMIT_CORE, &limit);
            setenv("MC_STORE_NUMA_ALLOW_FALLBACK", "0", 1);
            void* ptr =
                allocate_buffer_numa_segments(4 * SZ_2MB, nodes_, SZ_2MB);
            if (!ptr) _exit(40);
            populate_hugetlb_numa_mapping(ptr, 4 * SZ_2MB, nodes_);
            _exit(41);
        },
        ::testing::KilledBySignal(SIGBUS), "");
}

TEST_F(NumaSegmentIntegrationTest, HugepagePopulationFallsBackToOtherNode) {
    setenv("MC_STORE_NUMA_ALLOW_FALLBACK", "1", 1);
    Mapping map{allocate_buffer_numa_segments(4 * SZ_2MB, nodes_, SZ_2MB),
                4 * SZ_2MB};
    ASSERT_NE(map.address, nullptr);
    // Exercise the exact production parallel population path, including
    // per-region CPU affinity, rather than touching only one page in a probe.
    populate_hugetlb_numa_mapping(map.address, map.size, nodes_);
    ExpectNodes(map.address, SZ_2MB,
                {nodes_[1], nodes_[1], nodes_[1], nodes_[1]});
    ExpectHugepageSize(map.address);
    auto* bytes = static_cast<volatile char*>(map.address);
    for (size_t i = 0; i < 4; ++i) bytes[i * SZ_2MB] = static_cast<char>(i + 1);
    for (size_t i = 0; i < 4; ++i) EXPECT_EQ(bytes[i * SZ_2MB], i + 1);
}

TEST_F(NumaSegmentIntegrationTest, HugepageExhaustionDoesNotUseOrdinaryMemory) {
    setenv("MC_STORE_NUMA_ALLOW_FALLBACK", "1", 1);
    const long pages =
        ReadNumber("/sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages");
    ASSERT_GE(pages, 4);
    ASSERT_LE(pages, 1024) << "Only run on a bounded isolated fixture";
    const size_t size = (static_cast<size_t>(pages) + 2) * SZ_2MB;
    Mapping map{allocate_buffer_numa_segments(size, nodes_, SZ_2MB), size};
    EXPECT_EQ(map.address, nullptr);
}
}  // namespace
}  // namespace mooncake
