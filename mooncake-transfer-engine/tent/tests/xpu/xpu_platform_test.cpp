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

// Acceptance test for the Intel XPU platform. Drives XpuPlatform against the
// real oneAPI SYCL backend (USE_XPU is a direct-link build: libsycl is linked
// in, there is no mock adapter). The backend falls back to the OpenCL CPU
// runtime when no Intel GPU is present, so this test runs on any host with a
// SYCL runtime; when no SYCL device is visible at all it skips rather than
// fails.

#include <gtest/gtest.h>
#include <fcntl.h>
#include <sycl/sycl.hpp>
#include <unistd.h>

#include <algorithm>
#include <barrier>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "tent/common/config.h"
#include "tent/platform/xpu.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/topology.h"
#include "../../src/platform/xpu/xpu_sycl_backend.h"

namespace mooncake {
namespace tent {
class XpuSyclBackendTestPeer {
   public:
    static sycl::queue fenceQueue(const XpuPlatform::CopyFence &fence) {
        auto *f = static_cast<XpuSyclBackend::CopyFence *>(fence.get());
        return f->pending_.at(0).cq.queue;
    }
    static std::shared_ptr<std::atomic<uint64_t>> fenceErrors(
        const XpuPlatform::CopyFence &fence) {
        auto *f = static_cast<XpuSyclBackend::CopyFence *>(fence.get());
        return f->pending_.at(0).cq.errors;
    }
    static bool idlePoolContains(int device, const sycl::queue &q) {
        auto &be = XpuSyclBackend::instance();
        std::lock_guard<std::mutex> lock(be.pool_mu_);
        for (const auto &cq : be.idle_copy_queues_.at(device)) {
            if (cq.queue == q) return true;
        }
        return false;
    }
    static bool supportsHostPrepare() {
#ifdef SYCL_EXT_ONEAPI_COPY_OPTIMIZE
        auto &be = XpuSyclBackend::instance();
        be.init();
        std::shared_lock<std::shared_mutex> lock(be.mu_);
        return be.contexts_.size() == 1 &&
               be.contexts_[0].get_backend() ==
                   sycl::backend::ext_oneapi_level_zero;
#else
        return false;
#endif
    }
    static void failNextHostRelease() {
        XpuSyclBackend::instance().fail_next_host_release_.store(
            true, std::memory_order_release);
    }
};

namespace {

// On hardware expected to support dma-buf export, set
// MC_TENT_XPU_REQUIRE_DMABUF_RDMA=1 so missing support fails instead of
// skipping.
bool requireDmabufRdma() {
    const char *value = std::getenv("MC_TENT_XPU_REQUIRE_DMABUF_RDMA");
    return value && std::string_view(value) == "1";
}
#define SKIP_UNLESS_REQUIRED(message)               \
    do {                                            \
        if (requireDmabufRdma()) FAIL() << message; \
        GTEST_SKIP() << message;                    \
    } while (0)

class XpuPlatformTest : public ::testing::Test {
   protected:
    void SetUp() override {
        auto conf = std::make_shared<Config>();
        platform_ = std::make_shared<XpuPlatform>(conf);

        // Count visible XPU devices via probe(); skip the whole suite when the
        // host has no SYCL device (e.g. no oneAPI runtime installed).
        std::vector<Topology::NicEntry> nics;
        std::vector<Topology::MemEntry> mems;
        ASSERT_TRUE(platform_->probe(nics, mems).ok());
        for (const auto &m : mems) {
            if (m.name.rfind("xpu:", 0) == 0) device_count_++;
        }
        if (device_count_ == 0) {
            SKIP_UNLESS_REQUIRED("no SYCL device available; skipping XPU test");
        }
    }

    std::shared_ptr<XpuPlatform> platform_;
    int device_count_ = 0;
};

TEST_F(XpuPlatformTest, TypeString) { EXPECT_EQ(platform_->type(), "xpu"); }

TEST_F(XpuPlatformTest, ProbeRegistersOneMemEntryPerDevice) {
    std::vector<Topology::NicEntry> nics;
    std::vector<Topology::MemEntry> mems;
    Status s = platform_->probe(nics, mems);
    EXPECT_TRUE(s.ok()) << s;

    int xpu_entries = 0;
    for (const auto &m : mems) {
        if (m.name.rfind("xpu:", 0) == 0) xpu_entries++;
    }
    EXPECT_EQ(xpu_entries, device_count_)
        << "probe() should register one node per device";
}

// The oneAPI runtime exposes each Intel GPU through both Level Zero and
// OpenCL; probe() must advertise each physical GPU once, not once per adapter.
TEST_F(XpuPlatformTest, ProbeDoesNotDuplicateGpusAcrossAdapters) {
    int level_zero_gpus = 0;
    for (const auto &d :
         sycl::device::get_devices(sycl::info::device_type::gpu)) {
        if (d.get_backend() == sycl::backend::ext_oneapi_level_zero)
            level_zero_gpus++;
    }
    if (level_zero_gpus == 0) GTEST_SKIP() << "no Level Zero GPU";
    EXPECT_EQ(device_count_, level_zero_gpus)
        << "OpenCL views of the same GPUs must not be advertised as extra "
           "xpu:N nodes";
}

// Acceptance: device allocate -> host->device copy -> device->host copy ->
// byte-equality -> free, all driven through XpuPlatform.
TEST_F(XpuPlatformTest, DeviceAllocCopyFreeRoundTrip) {
    const size_t kSize = 4096;
    MemoryOptions options;
    options.location = "xpu:0";

    void *dev = nullptr;
    Status alloc = platform_->allocate(&dev, kSize, options);
    ASSERT_TRUE(alloc.ok()) << alloc;
    ASSERT_NE(dev, nullptr);

    // classify() == MTYPE_XPU for device USM.
    EXPECT_EQ(platform_->getMemoryType(dev), MTYPE_XPU);

    // getLocation resolves the owning device ordinal.
    auto locs = platform_->getLocation(dev, kSize);
    ASSERT_EQ(locs.size(), 1u);
    EXPECT_EQ(locs[0].location, "xpu:0");

    // host -> device -> host round trip.
    std::vector<uint8_t> src(kSize);
    for (size_t i = 0; i < kSize; ++i) src[i] = static_cast<uint8_t>(i * 7 + 1);
    std::vector<uint8_t> dst(kSize, 0);

    Status h2d = platform_->copy(dev, src.data(), kSize);
    ASSERT_TRUE(h2d.ok()) << h2d;
    Status d2h = platform_->copy(dst.data(), dev, kSize);
    ASSERT_TRUE(d2h.ok()) << d2h;

    EXPECT_EQ(std::memcmp(src.data(), dst.data(), kSize), 0);

    Status freed = platform_->free(dev, kSize);
    EXPECT_TRUE(freed.ok()) << freed;
    // Whether the freed address still classifies as device memory is up to the
    // SYCL runtime (Level Zero keeps freed USM cached and get_pointer_type
    // still reports it as device), so that is deliberately not asserted.
}

// Host<->device copies from many threads at once on one device. Every copy
// draws an in-order queue from the device's idle pool and returns it
// afterwards. Each thread writes its own slice of one allocation, then reads
// back its neighbour's slice, so the read usually runs on a different queue
// than the write did. The io_uring transport reuses its host staging buffer
// as soon as copy() returns, and so does this test: it overwrites the source
// right after a host-to-device copy and checks the destination right after a
// device-to-host copy, so a copy that returns before it has finished leaves
// wrong bytes. The pattern changes every iteration, so leftovers from an
// earlier iteration are caught too.
TEST_F(XpuPlatformTest, ConcurrentHostDeviceCopiesKeepTheirData) {
    const int kThreads = 16;
    const int kIterations = 2;
    const size_t kSlice = 4 << 20;
    auto pattern = [](int owner, int it, size_t i) {
        return static_cast<uint8_t>(i * 131 + owner * 17 + it * 7 + 1);
    };

    MemoryOptions options;
    options.location = "xpu:0";
    void *dev = nullptr;
    Status alloc = platform_->allocate(&dev, kSlice * kThreads, options);
    ASSERT_TRUE(alloc.ok()) << alloc;
    auto slice = [&](int t) {
        return static_cast<uint8_t *>(dev) + t * kSlice;
    };

    // Every thread reaches both barriers even after a failure, or the others
    // would wait forever. Each thread keeps only its first error.
    std::barrier sync(kThreads);
    std::vector<std::string> errors(kThreads);
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            const int peer = (t + 1) % kThreads;
            auto fail = [&](const std::string &what) {
                if (errors[t].empty()) errors[t] = what;
            };
            std::vector<uint8_t> src(kSlice), dst(kSlice);
            for (int it = 0; it < kIterations; ++it) {
                const std::string at = " at iteration " + std::to_string(it);
                for (size_t i = 0; i < kSlice; ++i) src[i] = pattern(t, it, i);
                std::fill(dst.begin(), dst.end(), 0);
                Status h2d = platform_->copy(slice(t), src.data(), kSlice);
                if (!h2d.ok())
                    fail("host-to-device failed" + at + ": " + h2d.ToString());
                for (auto &b : src) b = static_cast<uint8_t>(~b);
                sync.arrive_and_wait();  // every slice written
                Status d2h = platform_->copy(dst.data(), slice(peer), kSlice);
                if (!d2h.ok())
                    fail("device-to-host failed" + at + ": " + d2h.ToString());
                for (size_t i = 0; i < kSlice; ++i) {
                    if (dst[i] != pattern(peer, it, i)) {
                        fail("slice " + std::to_string(peer) + " wrong" + at +
                             ", byte " + std::to_string(i));
                        break;
                    }
                }
                sync.arrive_and_wait();  // every slice read before rewriting
            }
        });
    }
    for (auto &th : threads) th.join();
    for (int t = 0; t < kThreads; ++t)
        EXPECT_TRUE(errors[t].empty()) << "thread " << t << ": " << errors[t];

    Status freed = platform_->free(dev, kSlice * kThreads);
    EXPECT_TRUE(freed.ok()) << freed;
}

TEST_F(XpuPlatformTest, HostPointerClassifiesAsCpu) {
    int host_value = 0;
    EXPECT_EQ(platform_->getMemoryType(&host_value), MTYPE_CPU);
}

// USM device memory the platform did not allocate itself -- the way a PyTorch
// XPU tensor reaches registerLocalMemory -- must still classify as XPU memory
// and be copyable, including at an interior offset. PyTorch allocates from the
// platform default context, so mirror that here.
TEST_F(XpuPlatformTest, ForeignUsmClassifiesAsXpuAndCopies) {
    sycl::device gpu;
    bool found = false;
    for (const auto &d : sycl::device::get_devices()) {
        if (d.is_gpu() && d.has(sycl::aspect::usm_device_allocations)) {
            gpu = d;
            found = true;
            break;
        }
    }
    if (!found) GTEST_SKIP() << "no SYCL GPU device available";

    sycl::context ctx = gpu.get_platform().ext_oneapi_get_default_context();
    sycl::queue q(ctx, gpu);
    const size_t kSize = 8192;
    auto *dev = static_cast<uint8_t *>(sycl::malloc_device(kSize, gpu, ctx));
    ASSERT_NE(dev, nullptr);

    EXPECT_EQ(platform_->getMemoryType(dev), MTYPE_XPU);
    EXPECT_EQ(platform_->getMemoryType(dev + 4096), MTYPE_XPU);
    auto locs = platform_->getLocation(dev, kSize);
    ASSERT_EQ(locs.size(), 1u);
    EXPECT_EQ(locs[0].location.rfind("xpu:", 0), 0u) << locs[0].location;

    std::vector<uint8_t> src(4096), dst(4096, 0);
    for (size_t i = 0; i < src.size(); ++i)
        src[i] = static_cast<uint8_t>(i * 11 + 3);
    Status h2d = platform_->copy(dev + 4096, src.data(), src.size());
    ASSERT_TRUE(h2d.ok()) << h2d;
    Status d2h = platform_->copy(dst.data(), dev + 4096, dst.size());
    ASSERT_TRUE(d2h.ok()) << d2h;
    EXPECT_EQ(src, dst);

    // Cross-check against the owner's own queue: the platform really wrote
    // into this allocation, not a stage.
    std::vector<uint8_t> direct(4096, 0);
    q.memcpy(direct.data(), dev + 4096, direct.size()).wait();
    EXPECT_EQ(src, direct);

    // Host and shared USM are host-accessible and stay classified as CPU.
    void *host_usm = sycl::malloc_host(4096, ctx);
    ASSERT_NE(host_usm, nullptr);
    EXPECT_EQ(platform_->getMemoryType(host_usm), MTYPE_CPU);
    sycl::free(host_usm, ctx);

    sycl::free(dev, ctx);
}

// Interior addresses (chunked staging hands the backend base + offset) must
// classify as device memory, or transfers larger than one chunk corrupt.
TEST_F(XpuPlatformTest, InteriorPointerClassifiesAsXpu) {
    const size_t kSize = 8192;
    MemoryOptions options;
    options.location = "xpu:0";

    void *dev = nullptr;
    ASSERT_TRUE(platform_->allocate(&dev, kSize, options).ok());
    auto *bytes = static_cast<uint8_t *>(dev);

    EXPECT_EQ(platform_->getMemoryType(bytes + 4096), MTYPE_XPU);
    auto locs = platform_->getLocation(bytes + 4096, kSize - 4096);
    ASSERT_EQ(locs.size(), 1u);
    EXPECT_EQ(locs[0].location, "xpu:0");

    // Interior-offset staging copy must round-trip correctly.
    std::vector<uint8_t> src(4096), dst(4096, 0);
    for (size_t i = 0; i < src.size(); ++i)
        src[i] = static_cast<uint8_t>(i * 13 + 5);
    ASSERT_TRUE(platform_->copy(bytes + 4096, src.data(), 4096).ok());
    ASSERT_TRUE(platform_->copy(dst.data(), bytes + 4096, 4096).ok());
    EXPECT_EQ(std::memcmp(src.data(), dst.data(), 4096), 0);

    EXPECT_TRUE(platform_->free(dev, kSize).ok());
}

// A bare "xpu" location (no ordinal) must allocate on device 0, not fall
// through to the host allocator.
TEST_F(XpuPlatformTest, BareXpuLocationAllocatesDeviceZero) {
    MemoryOptions options;
    options.location = "xpu";

    void *dev = nullptr;
    Status alloc = platform_->allocate(&dev, 4096, options);
    ASSERT_TRUE(alloc.ok()) << alloc;
    ASSERT_NE(dev, nullptr);
    EXPECT_EQ(platform_->getMemoryType(dev), MTYPE_XPU);
    EXPECT_TRUE(platform_->free(dev, 4096).ok());
}

// A malformed ordinal ("xpu:<garbage>") must be rejected rather than silently
// allocating on device 0.
TEST_F(XpuPlatformTest, MalformedXpuOrdinalIsRejected) {
    MemoryOptions options;
    options.location = "xpu:notanumber";

    void *dev = nullptr;
    Status alloc = platform_->allocate(&dev, 4096, options);
    EXPECT_FALSE(alloc.ok());
    EXPECT_EQ(dev, nullptr);
}

// Host memory is never exported: the RDMA layer registers it with ibv_reg_mr
// instead, and relies on InvalidArgument (not a hard failure) to get there.
TEST_F(XpuPlatformTest, HostPointerIsNotExportable) {
    int host_value = 0;
    DmabufExport out;
    Status s = platform_->exportDmabuf(&host_value, sizeof(host_value), out);
    EXPECT_TRUE(s.IsInvalidArgument()) << s;
    EXPECT_EQ(out.fd, -1);
}

// Device USM exports as a dma-buf covering the whole allocation, so an
// interior pointer maps to a non-zero offset and the fd is a live descriptor.
// Level Zero owns that fd (it caches one per allocation and returns the same
// number on every export), so the test must not close it. Skips (rather than
// fails) on SYCL backends without Level Zero external-memory export, e.g. the
// OpenCL CPU fallback device.
TEST_F(XpuPlatformTest, DeviceAllocationExportsAsDmabuf) {
    const size_t kSize = 1 << 20;
    MemoryOptions options;
    options.location = "xpu:0";
    void *dev = nullptr;
    ASSERT_TRUE(platform_->allocate(&dev, kSize, options).ok());

    DmabufExport base;
    Status s = platform_->exportDmabuf(dev, kSize, base);
    if (s.IsInternalError()) {
        EXPECT_TRUE(platform_->free(dev, kSize).ok());
        SKIP_UNLESS_REQUIRED("SYCL backend has no dma-buf export: " << s);
    }
    ASSERT_TRUE(s.ok()) << s;
    EXPECT_GE(base.fd, 0);
    EXPECT_EQ(base.offset, 0u);
    EXPECT_NE(fcntl(base.fd, F_GETFD), -1);

    const size_t kInterior = 4096 * 3;
    DmabufExport interior;
    s = platform_->exportDmabuf(static_cast<char *>(dev) + kInterior,
                                kSize - kInterior, interior);
    ASSERT_TRUE(s.ok()) << s;
    EXPECT_GE(interior.fd, 0);
    EXPECT_EQ(interior.offset, kInterior);
    // Both exports still refer to live descriptors; nothing was closed.
    EXPECT_NE(fcntl(base.fd, F_GETFD), -1);
    EXPECT_NE(fcntl(interior.fd, F_GETFD), -1);

    // A range that runs past the allocation is a device-memory failure, not
    // InvalidArgument (which would fall through to the host ibv_reg_mr path).
    // Reusing an output must not retain a previously valid descriptor.
    DmabufExport overrun = interior;
    s = platform_->exportDmabuf(static_cast<char *>(dev) + kInterior,
                                kSize - kInterior + 1, overrun);
    EXPECT_TRUE(s.IsInternalError()) << s;
    EXPECT_EQ(overrun.fd, -1);
    EXPECT_EQ(overrun.offset, 0u);

    EXPECT_TRUE(platform_->free(dev, kSize).ok());
}

// Small allocations made through the platform must not share a dma-buf. The
// Intel compute runtime pools small USM device allocations into 2 MB / 16 MB
// buffers; a pooled allocation exports the pool's fd with no way to recover
// its offset inside, so the backend requests export at allocation time to
// keep its own allocations out of the pool. Two 1 MB buffers therefore export
// two distinct dma-bufs, each sized to its own allocation.
TEST_F(XpuPlatformTest, SeparateAllocationsExportDistinctDmabufs) {
    const size_t kSize = 1 << 20;
    MemoryOptions options;
    options.location = "xpu:0";
    void *a = nullptr;
    void *b = nullptr;
    ASSERT_TRUE(platform_->allocate(&a, kSize, options).ok());
    ASSERT_TRUE(platform_->allocate(&b, kSize, options).ok());

    DmabufExport ea, eb;
    Status s = platform_->exportDmabuf(a, kSize, ea);
    if (s.IsInternalError()) {
        EXPECT_TRUE(platform_->free(a, kSize).ok());
        EXPECT_TRUE(platform_->free(b, kSize).ok());
        SKIP_UNLESS_REQUIRED("SYCL backend has no dma-buf export: " << s);
    }
    ASSERT_TRUE(s.ok()) << s;
    ASSERT_TRUE(platform_->exportDmabuf(b, kSize, eb).ok());
    EXPECT_EQ(ea.offset, 0u);
    EXPECT_EQ(eb.offset, 0u);
    EXPECT_NE(ea.fd, eb.fd);
    EXPECT_EQ(lseek(ea.fd, 0, SEEK_END), static_cast<off_t>(kSize));
    EXPECT_EQ(lseek(eb.fd, 0, SEEK_END), static_cast<off_t>(kSize));

    EXPECT_TRUE(platform_->free(a, kSize).ok());
    EXPECT_TRUE(platform_->free(b, kSize).ok());
}

// Device-to-device copy through copy(): seed device A from the host, copy
// A -> B on the device side, read B back and compare. Both allocations are
// interior-offset by a chunk so the copy exercises interior-pointer
// resolution as well. `dst_location` selects the peer device; "xpu:0" is the
// same-device case.
void deviceToDeviceRoundTrip(XpuPlatform &platform, const char *dst_location) {
    const size_t kSize = (8UL << 20) + 4096;  // crosses the host-bounce chunk
    const size_t kOffset = 4096;
    MemoryOptions a_opts, b_opts;
    a_opts.location = "xpu:0";
    b_opts.location = dst_location;
    void *a = nullptr, *b = nullptr;
    ASSERT_TRUE(platform.allocate(&a, kSize + kOffset, a_opts).ok());
    ASSERT_TRUE(platform.allocate(&b, kSize + kOffset, b_opts).ok());
    auto *a_in = static_cast<uint8_t *>(a) + kOffset;
    auto *b_in = static_cast<uint8_t *>(b) + kOffset;

    std::vector<uint8_t> seed(kSize), zero(kSize, 0), readback(kSize, 0xAA);
    for (size_t i = 0; i < kSize; ++i) seed[i] = static_cast<uint8_t>(i % 251);
    ASSERT_TRUE(platform.copy(a_in, seed.data(), kSize).ok());
    ASSERT_TRUE(platform.copy(b_in, zero.data(), kSize).ok());

    Status d2d = platform.copy(b_in, a_in, kSize);
    ASSERT_TRUE(d2d.ok()) << d2d;

    ASSERT_TRUE(platform.copy(readback.data(), b_in, kSize).ok());
    EXPECT_EQ(readback, seed);

    EXPECT_TRUE(platform.free(a, kSize + kOffset).ok());
    EXPECT_TRUE(platform.free(b, kSize + kOffset).ok());
}

TEST_F(XpuPlatformTest, DeviceToDeviceCopyOnSameDevice) {
    deviceToDeviceRoundTrip(*platform_, "xpu:0");
}

// PCIe P2P acceptance: with two XPUs, a VRAM->VRAM copy between them is
// correct whether the driver grants peer access (direct copy) or not (host
// bounce inside the backend).
TEST_F(XpuPlatformTest, DeviceToDeviceCopyAcrossDevices) {
    if (device_count_ < 2) GTEST_SKIP() << "needs two XPU devices";
    deviceToDeviceRoundTrip(*platform_, "xpu:1");
}

// A copy running past the end of the allocation is rejected, including one so
// long that the interior address plus the length wraps around.
TEST_F(XpuPlatformTest, CopyRejectsRangePastAllocationEnd) {
    const size_t kSize = 4096;
    const size_t kOffset = 1024;
    MemoryOptions opts;
    opts.location = "xpu:0";
    void *dev = nullptr;
    ASSERT_TRUE(platform_->allocate(&dev, kSize, opts).ok());
    auto *interior = static_cast<uint8_t *>(dev) + kOffset;
    std::vector<uint8_t> host(kSize);
    for (size_t len : {kSize - kOffset + 1, SIZE_MAX - kOffset, SIZE_MAX}) {
        EXPECT_FALSE(platform_->copy(interior, host.data(), len).ok()) << len;
        EXPECT_FALSE(platform_->copy(host.data(), interior, len).ok()) << len;
        EXPECT_FALSE(platform_->copy(interior, dev, len).ok()) << len;
    }
    EXPECT_TRUE(platform_->free(dev, kSize).ok());
}

// submitCopies enqueues a batch and reports per copy: host<->host is not
// device memory, a range past the allocation end fails, the rest land once
// the fence is done -- across devices too when there are two.
TEST_F(XpuPlatformTest, SubmitCopiesReportsAndCompletesEachCopy) {
    EXPECT_EQ(XpuPlatform::copyStatus(nullptr),
              XpuPlatform::CopyStatus::kCompleted);
    const size_t kSize = 64 * 1024;
    MemoryOptions opts;
    opts.location = "xpu:0";
    void *a = nullptr;
    void *b = nullptr;
    ASSERT_TRUE(platform_->allocate(&a, kSize, opts).ok());
    opts.location = device_count_ >= 2 ? "xpu:1" : "xpu:0";
    ASSERT_TRUE(platform_->allocate(&b, kSize, opts).ok());
    auto *da = static_cast<uint8_t *>(a);
    auto *db = static_cast<uint8_t *>(b);
    std::vector<uint8_t> seed(kSize), out(kSize, 0), x(16, 1), y(16, 2);
    for (size_t i = 0; i < kSize; ++i) seed[i] = static_cast<uint8_t>(i % 199);
    ASSERT_TRUE(platform_->copy(da, seed.data(), kSize).ok());

    // Copies of one batch may run on different queues, unordered against
    // each other, so these are independent.
    const size_t half = kSize / 2;
    std::vector<XpuPlatform::CopyRequest> copies = {
        {db + half, da, half},           // D2D (cross-device with two XPUs)
        {db, da + half, half},           // D2D, other half
        {out.data(), da, kSize},         // D2H
        {x.data(), y.data(), x.size()},  // host<->host
        {out.data(), da + 1024, kSize},  // past the end of `a`
    };
    std::vector<XpuPlatform::CopyResult> results;
    XpuPlatform::CopyFence fence;
    platform_->submitCopies(copies, results, fence);
    ASSERT_EQ(results.size(), copies.size());
    using R = XpuPlatform::CopyResult;
    EXPECT_EQ(results[0], R::kSubmitted);
    EXPECT_EQ(results[1], R::kSubmitted);
    EXPECT_EQ(results[2], R::kSubmitted);
    EXPECT_EQ(results[3], R::kNotDevice);
    EXPECT_EQ(results[4], R::kFailed);
    ASSERT_NE(fence, nullptr);
    using S = XpuPlatform::CopyStatus;
    while (XpuPlatform::copyStatus(fence) == S::kPending)
        std::this_thread::yield();
    EXPECT_EQ(XpuPlatform::copyStatus(fence), S::kCompleted);
    fence.reset();
    EXPECT_EQ(x[0], 1);
    EXPECT_EQ(0, std::memcmp(out.data(), seed.data(), kSize));

    std::vector<uint8_t> readback(kSize, 0);
    ASSERT_TRUE(platform_->copy(readback.data(), db, kSize).ok());
    EXPECT_EQ(0, std::memcmp(readback.data(), seed.data() + half, half));
    EXPECT_EQ(0, std::memcmp(readback.data() + half, seed.data(), half));

    EXPECT_TRUE(platform_->free(a, kSize).ok());
    EXPECT_TRUE(platform_->free(b, kSize).ok());
}

// Concurrent in-flight submitCopies() sub-batches on the same device must own
// distinct SYCL queues and asynchronous-error counters, so an async error on
// one sub-batch cannot fail a sibling sub-batch or re-enter the idle pool.
TEST_F(XpuPlatformTest, InFlightSubmitCopiesIsolateQueuesAndErrors) {
    const size_t kSize = 64 * 1024;
    MemoryOptions opts;
    opts.location = "xpu:0";
    void *dev_a = nullptr;
    void *dev_b = nullptr;
    ASSERT_TRUE(platform_->allocate(&dev_a, kSize, opts).ok());
    ASSERT_TRUE(platform_->allocate(&dev_b, kSize, opts).ok());

    std::vector<uint8_t> seed_a(kSize, 0x3C), seed_b(kSize, 0xA5),
        out_a(kSize, 0), out_b(kSize, 0), out_c(kSize, 0);
    ASSERT_TRUE(platform_->copy(dev_a, seed_a.data(), kSize).ok());
    ASSERT_TRUE(platform_->copy(dev_b, seed_b.data(), kSize).ok());

    std::vector<XpuPlatform::CopyResult> res_a, res_b, res_c;
    XpuPlatform::CopyFence fence_a, fence_b, fence_c;
    platform_->submitCopies({{out_a.data(), dev_a, kSize}}, res_a, fence_a);
    platform_->submitCopies({{out_b.data(), dev_b, kSize}}, res_b, fence_b);
    ASSERT_NE(fence_a, nullptr);
    ASSERT_NE(fence_b, nullptr);

    const sycl::queue q_a = XpuSyclBackendTestPeer::fenceQueue(fence_a);
    const sycl::queue q_b = XpuSyclBackendTestPeer::fenceQueue(fence_b);
    const auto err_a = XpuSyclBackendTestPeer::fenceErrors(fence_a);
    const auto err_b = XpuSyclBackendTestPeer::fenceErrors(fence_b);
    EXPECT_NE(q_a, q_b);
    EXPECT_NE(err_a.get(), err_b.get());

    // Simulate an asynchronous SYCL queue error delivered to fence_a's queue
    // while fence_b is simultaneously in flight on the same device.
    err_a->fetch_add(1, std::memory_order_acq_rel);

    using S = XpuPlatform::CopyStatus;
    while (XpuPlatform::copyStatus(fence_a) == S::kPending)
        std::this_thread::yield();
    while (XpuPlatform::copyStatus(fence_b) == S::kPending)
        std::this_thread::yield();

    EXPECT_EQ(XpuPlatform::copyStatus(fence_a), S::kFailed);
    EXPECT_EQ(XpuPlatform::copyStatus(fence_b), S::kCompleted);
    EXPECT_EQ(0, std::memcmp(out_b.data(), seed_b.data(), kSize));

    // The faulted queue must be discarded, while the healthy queue returns to
    // the pool and is reused cleanly by a subsequent batch.
    EXPECT_FALSE(XpuSyclBackendTestPeer::idlePoolContains(0, q_a));
    EXPECT_TRUE(XpuSyclBackendTestPeer::idlePoolContains(0, q_b));

    platform_->submitCopies({{out_c.data(), dev_b, kSize}}, res_c, fence_c);
    ASSERT_NE(fence_c, nullptr);
    EXPECT_NE(XpuSyclBackendTestPeer::fenceQueue(fence_c), q_a);
    while (XpuPlatform::copyStatus(fence_c) == S::kPending)
        std::this_thread::yield();
    EXPECT_EQ(XpuPlatform::copyStatus(fence_c), S::kCompleted);
    EXPECT_EQ(0, std::memcmp(out_c.data(), seed_b.data(), kSize));

    EXPECT_TRUE(platform_->free(dev_a, kSize).ok());
    EXPECT_TRUE(platform_->free(dev_b, kSize).ok());
}

// Cross-process sharing primitives, exercised within one process: exportIpc
// describes the allocation (Level Zero IPC handle, base, size), importIpc
// maps that handle as device memory the given local device can address, and
// copies through the mapping land in the original allocation. `import_device`
// selects where the mapping is opened; "1" makes device 1 reach device 0's
// VRAM over PCIe P2P.
void ipcRoundTrip(XpuPlatform &platform, int import_device) {
    const size_t kSize = (2UL << 20) + 4096;
    const size_t kOffset = 4096;
    MemoryOptions opts;
    opts.location = "xpu:0";
    void *dev = nullptr;
    ASSERT_TRUE(platform.allocate(&dev, kSize, opts).ok());

    XpuPlatform::IpcExport exported;
    Status s = platform.exportIpc(static_cast<char *>(dev) + kOffset,
                                  kSize - kOffset, exported);
    if (s.IsInternalError()) {
        EXPECT_TRUE(platform.free(dev, kSize).ok());
        GTEST_SKIP() << "SYCL backend has no Level Zero IPC export: " << s;
    }
    ASSERT_TRUE(s.ok()) << s;
    const XpuPlatform::IpcHandle empty{};
    EXPECT_NE(exported.handle, empty);
    EXPECT_EQ(exported.base, reinterpret_cast<uint64_t>(dev));
    EXPECT_EQ(exported.size, kSize);
    EXPECT_EQ(platform.deviceByUuid(exported.owner), 0);
    // A range running past the allocation is refused, including lengths
    // whose end would wrap around the address space.
    XpuPlatform::IpcExport overflow;
    EXPECT_TRUE(
        platform.exportIpc(dev, kSize + 1, overflow).IsInvalidArgument());
    for (size_t len : {SIZE_MAX - kOffset + 2, SIZE_MAX}) {
        EXPECT_TRUE(
            platform
                .exportIpc(static_cast<char *>(dev) + kOffset, len, overflow)
                .IsInvalidArgument())
            << len;
    }

    // A mapping smaller than the claimed size is refused.
    void *mapped = nullptr;
    EXPECT_FALSE(platform
                     .importIpc(exported.handle, getpid(), exported.size * 4,
                                import_device, &mapped)
                     .ok());
    EXPECT_EQ(mapped, nullptr);

    s = platform.importIpc(exported.handle, getpid(), exported.size,
                           import_device, &mapped);
    if (!s.ok()) {
        EXPECT_TRUE(platform.free(dev, kSize).ok());
        GTEST_SKIP() << "Level Zero IPC import unavailable: " << s;
    }
    ASSERT_NE(mapped, nullptr);
    EXPECT_EQ(platform.getMemoryType(mapped), MTYPE_XPU);
    EXPECT_EQ(platform.deviceIndex(mapped), import_device);
    EXPECT_EQ(platform.getMemoryType(static_cast<char *>(mapped) + kOffset),
              MTYPE_XPU);

    // Host -> mapping (interior offset), read back through the original.
    const size_t kLen = kSize - kOffset;
    std::vector<uint8_t> seed(kLen), zero(kSize, 0), readback(kLen, 0xAA);
    for (size_t i = 0; i < kLen; ++i) seed[i] = static_cast<uint8_t>(i % 241);
    ASSERT_TRUE(platform.copy(dev, zero.data(), kSize).ok());
    Status w =
        platform.copy(static_cast<char *>(mapped) + kOffset, seed.data(), kLen);
    ASSERT_TRUE(w.ok()) << w;
    ASSERT_TRUE(
        platform.copy(readback.data(), static_cast<char *>(dev) + kOffset, kLen)
            .ok());
    EXPECT_EQ(readback, seed);

    // Original -> host through the mapping (device -> host read side).
    std::fill(readback.begin(), readback.end(), 0);
    Status r = platform.copy(readback.data(),
                             static_cast<char *>(mapped) + kOffset, kLen);
    ASSERT_TRUE(r.ok()) << r;
    EXPECT_EQ(readback, seed);

    // Device -> mapping: a VRAM<->VRAM copy whose destination is imported.
    void *other = nullptr;
    ASSERT_TRUE(platform.allocate(&other, kLen, opts).ok());
    for (auto &b : seed) b = static_cast<uint8_t>(b ^ 0x5A);
    ASSERT_TRUE(platform.copy(other, seed.data(), kLen).ok());
    Status d2d =
        platform.copy(static_cast<char *>(mapped) + kOffset, other, kLen);
    ASSERT_TRUE(d2d.ok()) << d2d;
    ASSERT_TRUE(
        platform.copy(readback.data(), static_cast<char *>(dev) + kOffset, kLen)
            .ok());
    EXPECT_EQ(readback, seed);

    EXPECT_TRUE(platform.closeImport(mapped).ok());
    EXPECT_EQ(platform.getMemoryType(mapped), MTYPE_CPU);
    EXPECT_TRUE(platform.closeImport(mapped).IsInternalError());
    EXPECT_TRUE(platform.free(other, kLen).ok());
    EXPECT_TRUE(platform.free(dev, kSize).ok());
}

TEST_F(XpuPlatformTest, IpcImportOnSameDevice) { ipcRoundTrip(*platform_, 0); }

TEST_F(XpuPlatformTest, IpcImportOnPeerDevice) {
    if (device_count_ < 2) GTEST_SKIP() << "needs two XPU devices";
    ipcRoundTrip(*platform_, 1);
}

TEST_F(XpuPlatformTest, HostPointerIsNotIpcExportable) {
    int host_value = 0;
    XpuPlatform::IpcExport out;
    EXPECT_TRUE(platform_->exportIpc(&host_value, sizeof(host_value), out)
                    .IsInvalidArgument());
    EXPECT_EQ(out.handle, XpuPlatform::IpcHandle{});
    EXPECT_EQ(out.size, 0u);
}

TEST_F(XpuPlatformTest, ImportRejectsBadArguments) {
    void *mapped = nullptr;
    const XpuPlatform::IpcHandle handle{};
    EXPECT_FALSE(platform_->importIpc(handle, 0, 4096, 0, &mapped).ok());
    EXPECT_FALSE(platform_->importIpc(handle, getpid(), 0, 0, &mapped).ok());
    EXPECT_FALSE(
        platform_->importIpc(handle, getpid(), 4096, device_count_, &mapped)
            .ok());
    EXPECT_EQ(mapped, nullptr);
}

TEST_F(XpuPlatformTest, PrepareAndReleaseHostMemory) {
    constexpr size_t kSize = 64 * 1024;
    EXPECT_EQ(platform_->prepareHost(nullptr, kSize),
              XpuPlatform::HostPrepareStatus::kFailed);
    int stack_byte = 0;
    EXPECT_EQ(platform_->prepareHost(&stack_byte, 0),
              XpuPlatform::HostPrepareStatus::kFailed);
    EXPECT_EQ(platform_->prepareHost(&stack_byte, SIZE_MAX),
              XpuPlatform::HostPrepareStatus::kFailed);

    MemoryOptions dev_opts;
    dev_opts.location = "xpu:0";
    void *dev = nullptr;
    ASSERT_TRUE(platform_->allocate(&dev, kSize, dev_opts).ok());
    EXPECT_EQ(platform_->prepareHost(dev, kSize),
              XpuPlatform::HostPrepareStatus::kFailed);
    EXPECT_EQ(
        platform_->prepareHost(static_cast<char *>(dev) + 4096, kSize - 4096),
        XpuPlatform::HostPrepareStatus::kFailed);

    MemoryOptions host_opts;
    host_opts.location = "cpu:0";
    void *host = nullptr;
    ASSERT_TRUE(platform_->allocate(&host, 2 * kSize, host_opts).ok());
    ASSERT_NE(host, nullptr);

    std::vector<uint8_t> seed(kSize), readback(kSize, 0);
    for (size_t i = 0; i < kSize; ++i) seed[i] = static_cast<uint8_t>(i % 251);
    std::memcpy(host, seed.data(), kSize);

    const auto status = platform_->prepareHost(host, kSize);
    if (XpuSyclBackendTestPeer::supportsHostPrepare()) {
        ASSERT_EQ(status, XpuPlatform::HostPrepareStatus::kPrepared);
        // Re-preparing the identical range refcounts it until balanced
        // releases run.
        EXPECT_EQ(platform_->prepareHost(host, kSize),
                  XpuPlatform::HostPrepareStatus::kPrepared);
        EXPECT_TRUE(platform_->releaseHost(host, kSize).ok());

        // Non-identical overlapping ranges are rejected before calling
        // prepare_for_device_copy, while adjacent disjoint ranges succeed.
        EXPECT_EQ(platform_->prepareHost(host, 2 * kSize),
                  XpuPlatform::HostPrepareStatus::kFailed);
        EXPECT_EQ(platform_->prepareHost(host, kSize / 2),
                  XpuPlatform::HostPrepareStatus::kFailed);
        EXPECT_EQ(
            platform_->prepareHost(static_cast<char *>(host) + 4096, 4096),
            XpuPlatform::HostPrepareStatus::kFailed);
        EXPECT_EQ(platform_->prepareHost(static_cast<char *>(host) + kSize / 2,
                                         kSize),
                  XpuPlatform::HostPrepareStatus::kFailed);

        void *second_half = static_cast<char *>(host) + kSize;
        EXPECT_EQ(platform_->prepareHost(second_half, kSize),
                  XpuPlatform::HostPrepareStatus::kPrepared);
        EXPECT_TRUE(platform_->releaseHost(second_half, kSize).ok());

        // Prepared host pages stay classified as host memory, support DMA
        // copies, and cannot be NUMA-freed while still imported.
        EXPECT_EQ(platform_->getMemoryType(host), MTYPE_CPU);
        ASSERT_TRUE(platform_->copy(dev, host, kSize).ok());
        std::memset(host, 0, kSize);
        ASSERT_TRUE(platform_->copy(host, dev, kSize).ok());
        EXPECT_EQ(0, std::memcmp(host, seed.data(), kSize));
        EXPECT_TRUE(platform_->free(host, 2 * kSize).IsInvalidArgument());

        // A failed release keeps the range tracked so free() still refuses it.
        XpuSyclBackendTestPeer::failNextHostRelease();
        EXPECT_FALSE(platform_->releaseHost(host, kSize).ok());
        EXPECT_TRUE(platform_->free(host, 2 * kSize).IsInvalidArgument());

        EXPECT_TRUE(platform_->releaseHost(host, kSize).ok());
        EXPECT_FALSE(platform_->releaseHost(host, kSize).ok());
    } else {
        EXPECT_EQ(status, XpuPlatform::HostPrepareStatus::kSkipped);
        ASSERT_TRUE(platform_->copy(dev, host, kSize).ok());
        std::memset(host, 0, kSize);
        ASSERT_TRUE(platform_->copy(host, dev, kSize).ok());
        EXPECT_EQ(0, std::memcmp(host, seed.data(), kSize));
    }

    EXPECT_TRUE(platform_->free(host, 2 * kSize).ok());
    EXPECT_TRUE(platform_->free(dev, kSize).ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
