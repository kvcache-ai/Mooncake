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

// A buffer of hip_gem_allocator.so (mooncake.allocator.HipGemAllocator) lowers
// the KFD free VRAM that hipMemGetInfo reports and new device allocations draw
// from by its size once across allocation and RDMA registration, not twice
// like a registered hipMalloc buffer (amdgpu-dkms 6.18.4 through 7.1.9, and
// guests without the peer-memory client). It is usually charged at allocation;
// on amdgpu-dkms 6.16.13 guests without the peer-memory client, only when the
// whole buffer is registered. It is registered through its own dma-buf, RDMA
// writes into it land, and its location names the GPU it was allocated on.
// With the default VMM import, HIP also reports that GPU for it, and batched
// copies of a buffer on a GPU other than 0 run there.
//
// Needs an AMD GPU and an RDMA NIC that takes dma-buf MRs (the location and
// batch-copy tests two GPUs). Pick NICs with MC_TEST_NICS=nic0[,nic1]; the
// allocator with MC_HIP_GEM_ALLOCATOR (default: the one in this build tree).

#include <dlfcn.h>
#include <gtest/gtest.h>
#include <hip/hip_runtime.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cuda_alike.h"
#include "memory_location.h"
#include "transfer_engine.h"

using namespace mooncake;

namespace {

constexpr size_t kBufferSize = 4ull << 30;
constexpr size_t kCopySize = 64ull << 20;
// KFD reports availability in 2 MiB steps; allow for runtime allocations.
constexpr size_t kSlack = 64ull << 20;
// A second charge of a buffer is kBufferSize; the VMM import and the dma-buf
// MR add up to a few hundred MiB of driver and runtime state on top.
constexpr size_t kChargeSlack = 256ull << 20;

size_t kfdFreeVram() {
    size_t free = 0, total = 0;
    EXPECT_EQ(hipMemGetInfo(&free, &total), hipSuccess);
    return free;
}

std::vector<std::string> testNics() {
    std::vector<std::string> nics;
    if (const char *env = std::getenv("MC_TEST_NICS")) {
        std::stringstream ss(env);
        for (std::string nic; std::getline(ss, nic, ',');)
            if (!nic.empty()) nics.push_back(nic);
    }
    return nics;
}

// Whether this run uses the external import (MC_HIP_GEM_IMPORT=external)
// instead of the default VMM import.
bool externalImport() {
    const char *m = std::getenv("MC_HIP_GEM_IMPORT");
    return m && std::strcmp(m, "external") == 0;
}

// Sets an environment variable for one scope.
struct ScopedEnv {
    std::string name;
    std::string old;
    bool had;
    ScopedEnv(const char *n, const char *value) : name(n) {
        const char *v = std::getenv(n);
        had = v != nullptr;
        if (had) old = v;
        setenv(n, value, 1);
    }
    ~ScopedEnv() {
        if (had)
            setenv(name.c_str(), old.c_str(), 1);
        else
            unsetenv(name.c_str());
    }
};

struct GemAllocator {
    void *(*malloc_fn)(ssize_t, int, hipStream_t) = nullptr;
    void (*free_fn)(void *, ssize_t, int, hipStream_t) = nullptr;
    int (*lookup_fn)(const void *, void **, size_t *, int *, int *) = nullptr;

    bool load() {
        const char *path = std::getenv("MC_HIP_GEM_ALLOCATOR");
        void *lib =
            dlopen(path ? path : HIP_GEM_ALLOCATOR_SO, RTLD_NOW | RTLD_GLOBAL);
        if (!lib) return false;
        malloc_fn = reinterpret_cast<decltype(malloc_fn)>(
            dlsym(lib, "mc_hip_gem_malloc"));
        free_fn =
            reinterpret_cast<decltype(free_fn)>(dlsym(lib, "mc_hip_gem_free"));
        lookup_fn = reinterpret_cast<decltype(lookup_fn)>(
            dlsym(lib, "mc_hip_gem_lookup"));
        return malloc_fn && free_fn && lookup_fn;
    }
};

class HipGemAllocatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(hipSetDevice(0), hipSuccess);
        ASSERT_TRUE(gem_.load())
            << "cannot load hip_gem_allocator.so: " << dlerror();
        if (kfdFreeVram() < 2 * kBufferSize + kSlack)
            GTEST_SKIP() << "needs " << ((2 * kBufferSize + kSlack) >> 20)
                         << " MiB of free VRAM";
        engine_ = std::make_unique<TransferEngine>(true, testNics());
        ASSERT_EQ(engine_->init("P2PHANDSHAKE", "hip_gem_test"), 0);
    }

    void TearDown() override {
        engine_.reset();
        for (auto &b : buffers_) gem_.free_fn(b.ptr, b.size, b.device, nullptr);
    }

    void *allocate(size_t size, int device = 0) {
        void *ptr = gem_.malloc_fn(size, device, nullptr);
        if (ptr) buffers_.push_back({ptr, size, device});
        return ptr;
    }

    struct Buffer {
        void *ptr;
        size_t size;
        int device;
    };
    GemAllocator gem_;
    std::unique_ptr<TransferEngine> engine_;
    std::vector<Buffer> buffers_;
};

TEST_F(HipGemAllocatorTest, AllocationIsLookedUp) {
    void *buf = allocate(kBufferSize);
    ASSERT_NE(buf, nullptr);

    void *base = nullptr;
    size_t size = 0;
    int device = -1;
    ASSERT_EQ(gem_.lookup_fn(static_cast<char *>(buf) + (1 << 20), &base, &size,
                             nullptr, &device),
              0);
    EXPECT_EQ(base, buf);
    EXPECT_EQ(size, kBufferSize);
    EXPECT_EQ(device, 0);
    EXPECT_NE(gem_.lookup_fn(static_cast<char *>(buf) + kBufferSize, nullptr,
                             nullptr, nullptr, nullptr),
              0);
}

// The location, which picks the NICs on both ends of a transfer, must name the
// GPU the buffer was allocated on, with either import (HIP reports memory
// imported with hipImportExternalMemory as device 0's).
TEST_F(HipGemAllocatorTest, LocationNamesTheAllocatingGpu) {
    int count = 0;
    ASSERT_EQ(hipGetDeviceCount(&count), hipSuccess);
    if (count < 2) GTEST_SKIP() << "needs two GPUs";
    const int device = count - 1;
    void *buf = allocate(kCopySize, device);
    ASSERT_NE(buf, nullptr);

    int looked_up = -1;
    ASSERT_EQ(gem_.lookup_fn(buf, nullptr, nullptr, nullptr, &looked_up), 0);
    EXPECT_EQ(looked_up, device);
    const auto entries = getMemoryLocation(buf, kCopySize, true);
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].location, GPU_PREFIX + std::to_string(device));

    hipPointerAttribute_t attr{};
    if (hipPointerGetAttributes(&attr, buf) == hipSuccess)
        std::printf("hipPointerGetAttributes reports device %d for it\n",
                    attr.device);
}

TEST_F(HipGemAllocatorTest, RegistrationKeepsKfdFreeVram) {
    const size_t before = kfdFreeVram();
    void *buf = allocate(kBufferSize);
    ASSERT_NE(buf, nullptr);
    ASSERT_EQ(engine_->registerLocalMemory(buf, kBufferSize), 0);
    const size_t charged = before - kfdFreeVram();
    EXPECT_LE(charged, kBufferSize + kChargeSlack)
        << "registered GEM buffer charged twice";
    EXPECT_GE(charged + kChargeSlack, kBufferSize)
        << "registered GEM buffer not charged at all";
    // A new hardware queue needs VRAM; this is what failed in production.
    hipStream_t stream;
    ASSERT_EQ(hipStreamCreate(&stream), hipSuccess);
    EXPECT_EQ(hipMemsetAsync(buf, 0, 1 << 20, stream), hipSuccess);
    EXPECT_EQ(hipStreamSynchronize(stream), hipSuccess);
    EXPECT_EQ(hipStreamDestroy(stream), hipSuccess);
    // The first stream and kernel keep HIP runtime state in VRAM.
    const size_t registered = kfdFreeVram();
    ASSERT_EQ(engine_->unregisterLocalMemory(buf), 0);
    EXPECT_LE(registered, kfdFreeVram() + kSlack);
}

TEST_F(HipGemAllocatorTest, RdmaWriteLandsInGemBuffer) {
    char *src = static_cast<char *>(allocate(kCopySize));
    char *dst = static_cast<char *>(allocate(kBufferSize));
    ASSERT_NE(src, nullptr);
    ASSERT_NE(dst, nullptr);
    std::vector<uint8_t> pattern(kCopySize), back(kCopySize);
    for (size_t i = 0; i < kCopySize; ++i)
        pattern[i] = (i * 7 + i / 4093) & 0xff;
    ASSERT_EQ(hipMemcpy(src, pattern.data(), kCopySize, hipMemcpyHostToDevice),
              hipSuccess);
    ASSERT_EQ(hipMemset(dst, 0, kBufferSize), hipSuccess);
    ASSERT_EQ(engine_->registerLocalMemory(src, kCopySize), 0);
    ASSERT_EQ(engine_->registerLocalMemory(dst, kBufferSize), 0);

    // Past the first 1 GiB MR chunk of dst, so the chunk offset is exercised.
    const uint64_t target = reinterpret_cast<uint64_t>(dst) + (3ull << 29);
    const SegmentID segment =
        engine_->openSegment(engine_->getLocalIpAndPort());
    const BatchID batch = engine_->allocateBatchID(1);
    TransferRequest entry;
    entry.opcode = TransferRequest::WRITE;
    entry.source = src;
    entry.target_id = segment;
    entry.target_offset = target;
    entry.length = kCopySize;
    ASSERT_TRUE(engine_->submitTransfer(batch, {entry}).ok());
    TransferStatus status;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(60);
    do {
        ASSERT_TRUE(engine_->getTransferStatus(batch, 0, status).ok());
        if (status.s == TransferStatusEnum::COMPLETED ||
            status.s == TransferStatusEnum::FAILED)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
    engine_->freeBatchID(batch);

    ASSERT_EQ(hipMemcpy(back.data(), reinterpret_cast<void *>(target),
                        kCopySize, hipMemcpyDeviceToHost),
              hipSuccess);
    EXPECT_EQ(back, pattern);
    ASSERT_EQ(engine_->unregisterLocalMemory(src), 0);
    ASSERT_EQ(engine_->unregisterLocalMemory(dst), 0);
}

// The default VMM import records the importing device, so HIP itself reports
// the GPU the buffer was allocated on.
TEST_F(HipGemAllocatorTest, VmmImportReportsTheAllocatingDevice) {
    if (externalImport()) GTEST_SKIP() << "MC_HIP_GEM_IMPORT=external";
    int count = 0;
    ASSERT_EQ(hipGetDeviceCount(&count), hipSuccess);
    if (count < 2) GTEST_SKIP() << "needs two GPUs";
    const int device = count - 1;
    void *buf = allocate(kCopySize, device);
    ASSERT_NE(buf, nullptr);
    hipPointerAttribute_t attr{};
    ASSERT_EQ(hipPointerGetAttributes(&attr, buf), hipSuccess);
    EXPECT_EQ(attr.type, hipMemoryTypeDevice);
    EXPECT_EQ(attr.device, device);
}

// hipMemcpyBatchAsync runs each copy on the device of the buffer's HIP memory
// object. With the external import that is device 0 for any buffer, which
// faults for a buffer on another GPU; the VMM import keeps the copy on the
// buffer's own GPU. Device to host and back, 64 copies each way.
TEST_F(HipGemAllocatorTest, BatchCopyOnAnotherDevice) {
    if (externalImport()) GTEST_SKIP() << "MC_HIP_GEM_IMPORT=external faults";
    int count = 0;
    ASSERT_EQ(hipGetDeviceCount(&count), hipSuccess);
    if (count < 2) GTEST_SKIP() << "needs two GPUs";
    using BatchFn = hipError_t (*)(void **, void **, size_t *, size_t, void *,
                                   size_t *, size_t, size_t *, hipStream_t);
    auto batch =
        reinterpret_cast<BatchFn>(dlsym(RTLD_DEFAULT, "hipMemcpyBatchAsync"));
    if (!batch) GTEST_SKIP() << "this HIP has no hipMemcpyBatchAsync";

    const int device = count - 1;
    char *buf = static_cast<char *>(allocate(kCopySize, device));
    ASSERT_NE(buf, nullptr);
    ASSERT_EQ(hipSetDevice(device), hipSuccess);
    constexpr size_t kChunks = 64;
    constexpr size_t kChunk = kCopySize / kChunks;
    std::vector<uint8_t> pattern(kCopySize);
    for (size_t i = 0; i < kCopySize; ++i)
        pattern[i] = (i * 13 + i / 4091) & 0xff;
    ASSERT_EQ(hipMemcpy(buf, pattern.data(), kCopySize, hipMemcpyHostToDevice),
              hipSuccess);
    char *host = nullptr;
    ASSERT_EQ(hipHostMalloc(reinterpret_cast<void **>(&host), kCopySize, 0),
              hipSuccess);
    std::memset(host, 0, kCopySize);
    hipStream_t stream;
    ASSERT_EQ(hipStreamCreate(&stream), hipSuccess);

    void *dsts[kChunks], *srcs[kChunks];
    size_t sizes[kChunks], fail = 0;
    for (size_t i = 0; i < kChunks; ++i) {
        srcs[i] = buf + i * kChunk;
        dsts[i] = host + i * kChunk;
        sizes[i] = kChunk;
    }
    ASSERT_EQ(
        batch(dsts, srcs, sizes, kChunks, nullptr, nullptr, 0, &fail, stream),
        hipSuccess);
    ASSERT_EQ(hipStreamSynchronize(stream), hipSuccess);
    EXPECT_EQ(std::memcmp(host, pattern.data(), kCopySize), 0);

    // Host to device: write the pattern's complement back through the batch.
    for (size_t i = 0; i < kCopySize; ++i) host[i] = ~pattern[i];
    for (size_t i = 0; i < kChunks; ++i) std::swap(dsts[i], srcs[i]);
    ASSERT_EQ(
        batch(dsts, srcs, sizes, kChunks, nullptr, nullptr, 0, &fail, stream),
        hipSuccess);
    ASSERT_EQ(hipStreamSynchronize(stream), hipSuccess);
    std::vector<uint8_t> back(kCopySize);
    ASSERT_EQ(hipMemcpy(back.data(), buf, kCopySize, hipMemcpyDeviceToHost),
              hipSuccess);
    for (size_t i = 0; i < kCopySize; ++i)
        if (back[i] != static_cast<uint8_t>(~pattern[i])) {
            ADD_FAILURE() << "byte " << i << " after the host-to-device batch";
            break;
        }
    EXPECT_EQ(hipStreamDestroy(stream), hipSuccess);
    EXPECT_EQ(hipHostFree(host), hipSuccess);
    ASSERT_EQ(hipSetDevice(0), hipSuccess);
}

// The external import stays available as a fallback: it allocates, looks up
// and registers like the default.
TEST_F(HipGemAllocatorTest, ExternalImportFallback) {
    ScopedEnv env("MC_HIP_GEM_IMPORT", "external");
    void *buf = allocate(kCopySize);
    ASSERT_NE(buf, nullptr);
    int device = -1;
    ASSERT_EQ(gem_.lookup_fn(buf, nullptr, nullptr, nullptr, &device), 0);
    EXPECT_EQ(device, 0);
    ASSERT_EQ(engine_->registerLocalMemory(buf, kCopySize), 0);
    ASSERT_EQ(engine_->unregisterLocalMemory(buf), 0);
}

TEST_F(HipGemAllocatorTest, UnknownImportIsRefused) {
    ScopedEnv env("MC_HIP_GEM_IMPORT", "bogus");
    EXPECT_EQ(allocate(kCopySize), nullptr);
}

}  // namespace
