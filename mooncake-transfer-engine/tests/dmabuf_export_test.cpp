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

// Hardware-free unit tests for DmabufExport and
// RdmaContext::{exportDmabuf, closeDmabufExport}.
//
// No RDMA device or GPU is required.  The tests cover:
//   - DmabufExport struct defaults
//   - closeDmabufExport: closes a real fd, is idempotent, no-ops when fd == -1
//   - exportDmabuf: host memory always yields kHostReg / fd == -1 on every
//     build (CUDA, HIP, or non-GPU), so those cases run in CI without hardware.

#include "transport/rdma_transport/rdma_context.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <vector>

#if defined(USE_CUDA)
#include <cuda_runtime.h>
#endif

#include "rdma_test_peers.h"

using mooncake::DmabufExport;
using mooncake::RdmaContext;
using mooncake::RdmaContextTestPeer;

namespace {

// Open a real fd via pipe() (POSIX, no _GNU_SOURCE required).
// Returns via reference so ASSERT_EQ can abort the test on failure, avoiding
// undefined behaviour from an uninitialized pipefd if pipe() fails.
static void make_test_fd(int &out_fd) {
    int pipefd[2];
    ASSERT_EQ(pipe(pipefd), 0) << "pipe() failed: " << strerror(errno);
    close(pipefd[1]);  // write end not needed
    out_fd = pipefd[0];
}

static bool fd_is_closed(int fd) {
    return fcntl(fd, F_GETFD) == -1 && errno == EBADF;
}

// ── DmabufExport struct defaults ─────────────────────────────────────────────

TEST(DmabufExport, DefaultIsHostRegWithNoFd) {
    DmabufExport exp;
    EXPECT_EQ(exp.method, DmabufExport::Method::kHostReg);
    EXPECT_EQ(exp.fd, -1);
    EXPECT_EQ(exp.offset, 0u);
}

// ── closeDmabufExport ────────────────────────────────────────────────────────

TEST(CloseDmabufExport, NoOpWhenFdIsNegative) {
    DmabufExport exp;  // fd == -1 by default
    RdmaContext::closeDmabufExport(exp);
    EXPECT_EQ(exp.fd, -1);  // still -1, no crash
}

TEST(CloseDmabufExport, ClosesLiveFdAndClearsIt) {
    int fd = -1;
    make_test_fd(fd);
    ASSERT_GE(fd, 0);

    DmabufExport exp;
    exp.method = DmabufExport::Method::kDmabufReg;
    exp.fd = fd;

    RdmaContext::closeDmabufExport(exp);

    EXPECT_EQ(exp.fd, -1);
    EXPECT_TRUE(fd_is_closed(fd)) << "fd " << fd << " should be closed";
}

TEST(CloseDmabufExport, Idempotent) {
    int fd = -1;
    make_test_fd(fd);
    ASSERT_GE(fd, 0);

    DmabufExport exp;
    exp.method = DmabufExport::Method::kDmabufReg;
    exp.fd = fd;

    RdmaContext::closeDmabufExport(exp);  // first close
    RdmaContext::closeDmabufExport(
        exp);  // second call: fd == -1, must not crash
    EXPECT_EQ(exp.fd, -1);
}

// ── exportDmabuf on host memory ──────────────────────────────────────────────
//
// malloc'd memory is host memory on every supported build:
//   - Non-GPU build: the #else branch returns kHostReg immediately.
//   - CUDA build:    cuPointerGetAttribute fails for host addrs → kHostReg.
//   - HIP build:     hipPointerGetAttributes fails / returns hipMemoryTypeHost.
//
// So these tests exercise the "not GPU memory" fast-path on all CI runners.

TEST(ExportDmabuf, HostMemoryYieldsHostReg) {
    std::vector<char> buf(4096);
    DmabufExport exp;
    int ret = RdmaContext::exportDmabuf(buf.data(), buf.size(), exp);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(exp.method, DmabufExport::Method::kHostReg);
    EXPECT_EQ(exp.fd, -1);
    // Closing a kHostReg export is always safe.
    RdmaContext::closeDmabufExport(exp);
}

TEST(ExportDmabuf, LargeHostBufferYieldsHostReg) {
    constexpr size_t kSize = 8ULL * 1024 * 1024;  // 8 MiB
    std::vector<char> buf(kSize);
    DmabufExport exp;
    int ret = RdmaContext::exportDmabuf(buf.data(), kSize, exp);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(exp.method, DmabufExport::Method::kHostReg);
    EXPECT_EQ(exp.fd, -1);
}

TEST(ExportDmabuf, MmapAnonymousYieldsHostReg) {
    void *p = mmap(nullptr, 4096, PROT_READ | PROT_WRITE,
                   MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
    ASSERT_NE(p, MAP_FAILED);

    DmabufExport exp;
    int ret = RdmaContext::exportDmabuf(p, 4096, exp);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(exp.method, DmabufExport::Method::kHostReg);
    EXPECT_EQ(exp.fd, -1);

    munmap(p, 4096);
}

TEST(ExportDmabuf, StackAddressYieldsHostReg) {
    char stack_buf[128];
    DmabufExport exp;
    int ret = RdmaContext::exportDmabuf(stack_buf, sizeof(stack_buf), exp);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(exp.method, DmabufExport::Method::kHostReg);
    EXPECT_EQ(exp.fd, -1);
}

// ── CUDA Data Direct PCIe flag negotiation (hardware-free) ───────────────────

struct FakeCudaDmabufCall {
    uint64_t base;
    size_t size;
    unsigned long long flags;
};

struct FakeCudaDmabufState {
    std::vector<FakeCudaDmabufCall> calls;
    int pcie_flag_rc = 0;
    int default_flag_rc = 0;
    int pcie_flag_fd = 42;
    int default_flag_fd = 77;
};

static thread_local FakeCudaDmabufState *g_fake_dmabuf_state = nullptr;

struct ScopedFakeCudaDmabufState {
    FakeCudaDmabufState state;
    ScopedFakeCudaDmabufState() { g_fake_dmabuf_state = &state; }
    ~ScopedFakeCudaDmabufState() { g_fake_dmabuf_state = nullptr; }
    ScopedFakeCudaDmabufState(const ScopedFakeCudaDmabufState &) = delete;
    ScopedFakeCudaDmabufState &operator=(const ScopedFakeCudaDmabufState &) =
        delete;
};

static int fakeCudaDmabufExport(int *dmabuf_fd, uint64_t export_base,
                                size_t export_size, unsigned long long flags) {
    if (!g_fake_dmabuf_state) return -1;
    g_fake_dmabuf_state->calls.push_back({export_base, export_size, flags});
    if (flags != 0) {
        if (g_fake_dmabuf_state->pcie_flag_rc == 0) {
            *dmabuf_fd = g_fake_dmabuf_state->pcie_flag_fd;
        } else {
            // Simulate a driver writing garbage before returning an error to
            // verify the fallback resets *dmabuf_fd before retrying.
            *dmabuf_fd = 999;
        }
        return g_fake_dmabuf_state->pcie_flag_rc;
    }
    if (g_fake_dmabuf_state->default_flag_rc == 0) {
        *dmabuf_fd = g_fake_dmabuf_state->default_flag_fd;
    }
    return g_fake_dmabuf_state->default_flag_rc;
}

TEST(ExportCudaDmabufWithFallback, DataDirectDisabledUsesDefaultZeroFlags) {
    ScopedFakeCudaDmabufState scope;
    int fd = -1;
    unsigned long long used_flags = 99;
    int rc = RdmaContextTestPeer::exportCudaDmabufWithFallback(
        &fd, 0x100000ULL, 4096, /*data_direct=*/false, &used_flags,
        &fakeCudaDmabufExport);
    EXPECT_EQ(rc, 0);
    EXPECT_EQ(fd, 77);
    EXPECT_EQ(used_flags, 0ULL);
    ASSERT_EQ(scope.state.calls.size(), 1u);
    EXPECT_EQ(scope.state.calls[0].flags, 0ULL);
}

TEST(ExportCudaDmabufWithFallback, DataDirectCoherentGpuSucceedsWithPcieFlag) {
    ScopedFakeCudaDmabufState scope;
    int fd = -1;
    unsigned long long used_flags = 0;
    int rc = RdmaContextTestPeer::exportCudaDmabufWithFallback(
        &fd, 0x200000ULL, 8192, /*data_direct=*/true, &used_flags,
        &fakeCudaDmabufExport);
    EXPECT_EQ(rc, 0);
    EXPECT_EQ(fd, 42);
    EXPECT_EQ(used_flags, 1ULL);
    ASSERT_EQ(scope.state.calls.size(), 1u);
    EXPECT_EQ(scope.state.calls[0].flags, 1ULL);
}

TEST(ExportCudaDmabufWithFallback,
     DataDirectNonCoherentGpuFallsBackOnNotSupported) {
    ScopedFakeCudaDmabufState scope;
    scope.state.pcie_flag_rc =
        801;  // CUDA_ERROR_NOT_SUPPORTED (e.g. x86 HGX B300)
    int fd = -1;
    unsigned long long used_flags = 99;
    int rc = RdmaContextTestPeer::exportCudaDmabufWithFallback(
        &fd, 0x300000ULL, 65536, /*data_direct=*/true, &used_flags,
        &fakeCudaDmabufExport);
    EXPECT_EQ(rc, 0);
    EXPECT_EQ(fd, 77);
    EXPECT_EQ(used_flags, 0ULL);
    ASSERT_EQ(scope.state.calls.size(), 2u);
    EXPECT_EQ(scope.state.calls[0].flags, 1ULL);
    EXPECT_EQ(scope.state.calls[1].flags, 0ULL);
    EXPECT_EQ(scope.state.calls[1].base, 0x300000ULL);
    EXPECT_EQ(scope.state.calls[1].size, 65536u);
}

TEST(ExportCudaDmabufWithFallback,
     DataDirectOlderDriverFallsBackOnInvalidValue) {
    ScopedFakeCudaDmabufState scope;
    scope.state.pcie_flag_rc =
        1;  // CUDA_ERROR_INVALID_VALUE (driver < CUDA 12.8)
    int fd = -1;
    unsigned long long used_flags = 99;
    int rc = RdmaContextTestPeer::exportCudaDmabufWithFallback(
        &fd, 0x400000ULL, 4096, /*data_direct=*/true, &used_flags,
        &fakeCudaDmabufExport);
    EXPECT_EQ(rc, 0);
    EXPECT_EQ(fd, 77);
    EXPECT_EQ(used_flags, 0ULL);
    ASSERT_EQ(scope.state.calls.size(), 2u);
    EXPECT_EQ(scope.state.calls[0].flags, 1ULL);
    EXPECT_EQ(scope.state.calls[1].flags, 0ULL);
}

TEST(ExportCudaDmabufWithFallback, DataDirectDoesNotRetryOtherCudaErrors) {
    ScopedFakeCudaDmabufState scope;
    scope.state.pcie_flag_rc = 2;  // CUDA_ERROR_OUT_OF_MEMORY
    int fd = -1;
    unsigned long long used_flags = 0;
    int rc = RdmaContextTestPeer::exportCudaDmabufWithFallback(
        &fd, 0x500000ULL, 4096, /*data_direct=*/true, &used_flags,
        &fakeCudaDmabufExport);
    EXPECT_EQ(rc, 2);
    EXPECT_EQ(fd, -1);
    EXPECT_EQ(used_flags, 1ULL);
    ASSERT_EQ(scope.state.calls.size(), 1u);
}

TEST(ExportCudaDmabufWithFallback,
     DataDirectFallbackFailureReportsFallbackFlagAndError) {
    ScopedFakeCudaDmabufState scope;
    scope.state.pcie_flag_rc = 801;
    scope.state.default_flag_rc =
        801;  // Device lacks DMA-BUF support completely
    int fd = 123;
    unsigned long long used_flags = 99;
    int rc = RdmaContextTestPeer::exportCudaDmabufWithFallback(
        &fd, 0x600000ULL, 4096, /*data_direct=*/true, &used_flags,
        &fakeCudaDmabufExport);
    EXPECT_EQ(rc, 801);
    EXPECT_EQ(fd, -1);
    EXPECT_EQ(used_flags, 0ULL);
    ASSERT_EQ(scope.state.calls.size(), 2u);
}

TEST(ExportCudaDmabufWithFallback, NullArgumentsReturnInvalidValueSafely) {
    ScopedFakeCudaDmabufState scope;
    int fd = 55;
    unsigned long long used_flags = 99;
    EXPECT_EQ(
        RdmaContextTestPeer::exportCudaDmabufWithFallback(
            nullptr, 0x1000ULL, 4096, true, &used_flags, &fakeCudaDmabufExport),
        1);
    EXPECT_EQ(used_flags, 0ULL);
    EXPECT_EQ(RdmaContextTestPeer::exportCudaDmabufWithFallback(
                  &fd, 0x1000ULL, 4096, true, nullptr, nullptr),
              1);
    EXPECT_EQ(fd, -1);
    EXPECT_EQ(scope.state.calls.size(), 0u);
}

#if defined(USE_CUDA)
// Needs a CUDA device and DMA-BUF support; skipped otherwise. Registering a
// sub-range of a larger cudaMalloc allocation must export only that range:
// exporting the whole allocation makes every import map all of it through
// BAR1, and N concurrent imports of an N-way split (preTouchMemory) run out
// of BAR1 (ibv_reg_dmabuf_mr ENOMEM), e.g. on MIG instances.
TEST(ExportDmabuf, GpuSubRangeExportsOnlyTheRequestedRange) {
    int devices = 0;
    if (cudaGetDeviceCount(&devices) != cudaSuccess || devices == 0)
        GTEST_SKIP() << "no CUDA device";
    constexpr size_t kAlloc = 64ULL << 20;  // one 64 MiB allocation
    constexpr size_t kOffset = 16ULL << 20;
    constexpr size_t kLength = 16ULL << 20;  // register [16 MiB, 32 MiB)
    void *base = nullptr;
    ASSERT_EQ(cudaMalloc(&base, kAlloc), cudaSuccess);
    DmabufExport exp;
    int ret = RdmaContext::exportDmabuf(static_cast<char *>(base) + kOffset,
                                        kLength, exp);
    if (ret != 0 || exp.method != DmabufExport::Method::kDmabufReg) {
        RdmaContext::closeDmabufExport(exp);
        cudaFree(base);
        GTEST_SKIP() << "DMA-BUF path not taken (no DMA-BUF support, or "
                        "WITH_NVIDIA_PEERMEM selects ibv_reg_mr)";
    }
    off_t exported = lseek(exp.fd, 0, SEEK_END);
    ASSERT_GT(exported, 0);
    EXPECT_GE(static_cast<size_t>(exported), exp.offset + kLength);
    EXPECT_LT(static_cast<size_t>(exported), kAlloc)
        << "exported the whole allocation instead of the requested range";
    EXPECT_LT(exp.offset, static_cast<uint64_t>(sysconf(_SC_PAGESIZE)));
    RdmaContext::closeDmabufExport(exp);
    cudaFree(base);
}

// Needs a CUDA device and DMA-BUF support; skipped otherwise. Registering a
// whole cudaMalloc allocation whose size is not a page multiple must still
// export it: cuMemGetAddressRange() reports the unrounded size, and
// cuMemGetHandleForAddressRange() rejects a size that is not page-aligned.
TEST(ExportDmabuf, GpuWholeAllocationWithUnalignedSize) {
    int devices = 0;
    if (cudaGetDeviceCount(&devices) != cudaSuccess || devices == 0)
        GTEST_SKIP() << "no CUDA device";
    const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));

    // A page-aligned allocation first, so that a missing DMA-BUF path skips
    // the test instead of hiding the unaligned case below.
    constexpr size_t kAligned = 4ULL << 20;
    void *aligned = nullptr;
    ASSERT_EQ(cudaMalloc(&aligned, kAligned), cudaSuccess);
    DmabufExport control;
    int ret = RdmaContext::exportDmabuf(aligned, kAligned, control);
    const bool dmabuf =
        ret == 0 && control.method == DmabufExport::Method::kDmabufReg;
    RdmaContext::closeDmabufExport(control);
    cudaFree(aligned);
    if (!dmabuf)
        GTEST_SKIP() << "DMA-BUF path not taken (no DMA-BUF support, or "
                        "WITH_NVIDIA_PEERMEM selects ibv_reg_mr)";

    const size_t kAlloc = (4ULL << 20) + 12345;
    ASSERT_NE(kAlloc % page, 0u);
    void *base = nullptr;
    ASSERT_EQ(cudaMalloc(&base, kAlloc), cudaSuccess);
    DmabufExport exp;
    ret = RdmaContext::exportDmabuf(base, kAlloc, exp);
    EXPECT_EQ(ret, 0);
    EXPECT_EQ(exp.method, DmabufExport::Method::kDmabufReg);
    EXPECT_EQ(exp.offset, 0u);
    if (exp.fd >= 0) {
        off_t exported = lseek(exp.fd, 0, SEEK_END);
        EXPECT_GE(exported, static_cast<off_t>(kAlloc));
        EXPECT_EQ(static_cast<size_t>(exported) % page, 0u);
    }
    RdmaContext::closeDmabufExport(exp);
    cudaFree(base);
}
#endif

}  // namespace
