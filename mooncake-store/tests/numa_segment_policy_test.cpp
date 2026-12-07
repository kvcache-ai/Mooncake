#include <gtest/gtest.h>
#include <numaif.h>
#include <sys/mman.h>

#include <cerrno>
#include <cstdlib>
#include <optional>
#include <string>
#include <vector>

#include "common/client_buffer_allocation.h"
#include "common.h"

namespace {
constexpr char kEnv[] = "MC_STORE_NUMA_ALLOW_FALLBACK";
struct BindCall {
    void* address;
    unsigned long length;
    int mode;
    unsigned long mask;
};
std::vector<BindCall> bindings;
bool intercept = false;
bool fail_mmap = false;
int fail_bind_at = -1;
int mmap_calls = 0;
int munmap_calls = 0;
int mmap_flags = 0;
int task_policy = MPOL_DEFAULT;
bool fail_get_policy = false;
size_t mapped_size = 0;
size_t unmapped_size = 0;
}  // namespace

extern "C" {
void* __real_mmap(void*, size_t, int, int, int, off_t);
int __real_munmap(void*, size_t);
long __real_mbind(void*, unsigned long, int, const unsigned long*,
                  unsigned long, unsigned);
int __real_numa_num_possible_nodes();
int __real_get_mempolicy(int*, unsigned long*, unsigned long, void*,
                         unsigned long);

int __wrap_get_mempolicy(int* mode, unsigned long* mask, unsigned long maxnode,
                         void* address, unsigned long flags) {
    if (!intercept)
        return __real_get_mempolicy(mode, mask, maxnode, address, flags);
    if (fail_get_policy) {
        errno = EPERM;
        return -1;
    }
    if (mode) *mode = task_policy;
    return 0;
}

void* __wrap_mmap(void* address, size_t length, int prot, int flags, int fd,
                  off_t offset) {
    if (intercept) {
        ++mmap_calls;
        mmap_flags = flags;
        mapped_size = length;
        if (fail_mmap) {
            errno = ENOMEM;
            return MAP_FAILED;
        }
        // Only this syscall-boundary test substitutes normal backing. Assert
        // the ORIGINAL flags below; real HugeTLB tests use no wrappers.
        flags &= ~(MAP_HUGETLB | (MAP_HUGE_MASK << MAP_HUGE_SHIFT));
    }
    return __real_mmap(address, length, prot, flags, fd, offset);
}
int __wrap_munmap(void* address, size_t length) {
    if (intercept) {
        ++munmap_calls;
        unmapped_size = length;
    }
    return __real_munmap(address, length);
}
int __wrap_numa_num_possible_nodes() {
    return intercept ? 8 : __real_numa_num_possible_nodes();
}
long __wrap_mbind(void* address, unsigned long length, int mode,
                  const unsigned long* mask, unsigned long maxnode,
                  unsigned flags) {
    if (!intercept)
        return __real_mbind(address, length, mode, mask, maxnode, flags);
    bindings.push_back({address, length, mode, mask[0]});
    if (static_cast<int>(bindings.size()) == fail_bind_at) {
        errno = EPERM;
        return -1;
    }
    return 0;
}
}

namespace mooncake {
namespace {
class NumaSegmentPolicyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const char* old = std::getenv(kEnv)) previous_ = old;
        unsetenv(kEnv);
        bindings.clear();
        fail_mmap = false;
        fail_bind_at = -1;
        mmap_calls = munmap_calls = mmap_flags = 0;
        mapped_size = unmapped_size = 0;
        task_policy = MPOL_DEFAULT;
        fail_get_policy = false;
        intercept = true;
    }
    void TearDown() override {
        intercept = false;
        if (previous_)
            setenv(kEnv, previous_->c_str(), 1);
        else
            unsetenv(kEnv);
    }
    std::optional<std::string> previous_;
};

struct PolicyCase {
    const char* value;
    int mode;
};
class NumaEnvPolicyTest : public NumaSegmentPolicyTest,
                          public ::testing::WithParamInterface<PolicyCase> {};

TEST_P(NumaEnvPolicyTest, AppliesPolicyToEveryEqualRegion) {
    if (GetParam().value) {
        ASSERT_EQ(setenv(kEnv, GetParam().value, 1), 0);
    }
    const size_t page = SZ_2MB;
    void* ptr = allocate_buffer_numa_segments(8 * page, {1, 3}, getpagesize());
    ASSERT_NE(ptr, nullptr);
    const auto calls = bindings;
    EXPECT_EQ(munmap(ptr, 8 * page), 0);
    ASSERT_EQ(calls.size(), 2);
    EXPECT_EQ(calls[0].address, ptr);
    EXPECT_EQ(calls[1].address, static_cast<char*>(ptr) + 4 * page);
    for (const auto& call : calls) {
        EXPECT_EQ(call.mode, GetParam().mode);
        EXPECT_EQ(call.length, 4 * page);
    }
    EXPECT_EQ(calls[0].mask, 1UL << 1);
    EXPECT_EQ(calls[1].mask, 1UL << 3);
    EXPECT_EQ(mmap_flags & MAP_HUGETLB, 0);
    EXPECT_EQ(mmap_flags & MAP_POPULATE, 0);
}
INSTANTIATE_TEST_SUITE_P(Environment, NumaEnvPolicyTest,
                         ::testing::Values(PolicyCase{nullptr, MPOL_BIND},
                                           PolicyCase{"0", MPOL_BIND},
                                           PolicyCase{"1", MPOL_PREFERRED}));

struct HugepageCase {
    size_t page_size;
    int flag;
};
class NumaHugepagePolicyTest
    : public NumaSegmentPolicyTest,
      public ::testing::WithParamInterface<HugepageCase> {};

TEST_P(NumaHugepagePolicyTest, PreservesPageSizeWithFallback) {
    ASSERT_EQ(setenv(kEnv, "1", 1), 0);
    const auto [page_size, flag] = GetParam();
    const size_t size = 2 * page_size;
    void* ptr = allocate_buffer_numa_segments(size, {1, 3}, page_size);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(munmap(ptr, size), 0);
    EXPECT_EQ(mapped_size, size);
    EXPECT_NE(mmap_flags & MAP_HUGETLB, 0);
    EXPECT_EQ(mmap_flags & (MAP_HUGE_MASK << MAP_HUGE_SHIFT), flag);
    EXPECT_EQ(mmap_flags & MAP_POPULATE, 0);
    ASSERT_EQ(bindings.size(), 2);
    for (const auto& call : bindings) {
        EXPECT_EQ(call.length, page_size);
        EXPECT_EQ(call.mode, MPOL_PREFERRED);
    }
}
INSTANTIATE_TEST_SUITE_P(PageSizes, NumaHugepagePolicyTest,
                         ::testing::Values(HugepageCase{SZ_2MB, MAP_HUGE_2MB},
                                           HugepageCase{SZ_512MB,
                                                        MAP_HUGE_512MB},
                                           HugepageCase{SZ_1GB, MAP_HUGE_1GB}));

TEST_F(NumaSegmentPolicyTest, PreservesExplicitTaskMemoryBinding) {
    setenv(kEnv, "1", 1);
    task_policy = MPOL_BIND;
    void* ptr = allocate_buffer_numa_segments(4 * SZ_2MB, {1, 3}, SZ_2MB);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(munmap(ptr, 4 * SZ_2MB), 0);
    ASSERT_EQ(bindings.size(), 2);
    EXPECT_EQ(bindings[0].mode, MPOL_BIND);
    EXPECT_EQ(bindings[1].mode, MPOL_BIND);
}
TEST_F(NumaSegmentPolicyTest, UnknownTaskPolicyKeepsStrictBinding) {
    setenv(kEnv, "1", 1);
    fail_get_policy = true;
    void* ptr = allocate_buffer_numa_segments(4 * SZ_2MB, {1, 3}, SZ_2MB);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(munmap(ptr, 4 * SZ_2MB), 0);
    ASSERT_EQ(bindings.size(), 2);
    EXPECT_EQ(bindings[0].mode, MPOL_BIND);
}
TEST_F(NumaSegmentPolicyTest, HugepageFailureDoesNotRetryWithOrdinaryPages) {
    setenv(kEnv, "1", 1);
    fail_mmap = true;
    EXPECT_EQ(allocate_buffer_numa_segments(4 * SZ_2MB, {1, 3}, SZ_2MB),
              nullptr);
    EXPECT_EQ(mmap_calls, 1);
    EXPECT_NE(mmap_flags & MAP_HUGETLB, 0);
    EXPECT_TRUE(bindings.empty());
}
TEST_F(NumaSegmentPolicyTest, PolicyFailureReleasesWholeMappingWithoutRetry) {
    setenv(kEnv, "1", 1);
    fail_bind_at = 2;
    const size_t size = 8 * SZ_2MB;
    EXPECT_EQ(allocate_buffer_numa_segments(size, {1, 3}, SZ_2MB), nullptr);
    EXPECT_EQ(mmap_calls, 1);
    EXPECT_EQ(bindings.size(), 2);
    EXPECT_EQ(munmap_calls, 1);
    EXPECT_EQ(unmapped_size, size);
}
}  // namespace
}  // namespace mooncake
