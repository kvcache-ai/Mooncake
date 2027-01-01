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

#include <gtest/gtest.h>
#include "cuda_memory_test.h"

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <cuda.h>
#include <cuda_runtime.h>

#include "cuda_driver.h"
#include "tent/common/config.h"
#include "tent/common/utils/string_builder.h"
#include "tent/runtime/control_plane.h"
#include "tent/transport/nvlink/nvlink_transport.h"

namespace mooncake {
namespace tent {

class NVLinkTransportTestPeer {
   public:
    static Status relocate(NVLinkTransport& transport, uint64_t& address,
                           uint64_t length, SegmentID target_id) {
        // Open the mapping on the calling thread's current device, matching
        // the pre-fix behavior the cache-reuse tests assert.
        int src_device = 0;
        cudaGetDevice(&src_device);
        return transport.relocateSharedMemoryAddress(address, length, target_id,
                                                     src_device);
    }

    static Status relocateOnDevice(NVLinkTransport& transport,
                                   uint64_t& address, uint64_t length,
                                   SegmentID target_id, int src_device) {
        return transport.relocateSharedMemoryAddress(address, length, target_id,
                                                     src_device);
    }

    // Number of distinct peer buffer addresses with at least one open mapping.
    static size_t mappingCount(NVLinkTransport& transport,
                               SegmentID target_id) {
        std::lock_guard<std::mutex> guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        return it == transport.relocate_map_.end() ? 0 : it->second.size();
    }

    // Total number of open (address, opening-device) mappings. The cache is
    // keyed per (target, address, opening device), so relocating the same
    // peer buffer from two different source devices must yield two entries.
    static size_t deviceMappingCount(NVLinkTransport& transport,
                                     SegmentID target_id) {
        std::lock_guard<std::mutex> guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        if (it == transport.relocate_map_.end()) return 0;
        size_t total = 0;
        for (auto& by_addr : it->second) total += by_addr.second.size();
        return total;
    }
};

namespace {

// A peer BufferDesc can carry a device ordinal that is invalid (or refers to
// a different physical GPU) in the local process: ordinals are relative to
// the PEER's CUDA_VISIBLE_DEVICES. Regression guard for the bug where
// relocateSharedMemoryAddress switched to the peer ordinal before opening
// the IPC handle.
constexpr uint64_t kRemoteAddress = 0x10000000;
constexpr size_t kBufferLength = 4096;
constexpr uint32_t kPattern = 0x5a3c69e7;

// CUDA IPC handles cannot be opened by the process that exported them, so
// these tests obtain a handle from a forked child: the child allocates a
// device buffer, fills it with a known pattern, exports the IPC handle and
// stays alive (holding the allocation) until the parent is done.
//
// The parent must not call into CUDA before fork(): the child would inherit
// the initialized runtime and its own CUDA calls would be unreliable. The
// parent's first CUDA call therefore happens inside
// relocateSharedMemoryAddress(), well after fork().
//
// The exporter is therefore created ONCE for the whole suite, before any
// test has touched CUDA. A per-test PeerExporter would fork after earlier
// tests already initialized CUDA in the parent (gtest runs tests in one
// process), making every exporter after the first test unreliable and the
// later tests silently skip.
class PeerExporter {
   public:
    PeerExporter() {
        if (pipe(ready_pipe_) != 0 || pipe(stop_pipe_) != 0) return;

        pid_t child = fork();
        if (child < 0) return;
        if (child == 0) {
            // Child: allocate, fill, export, then block until the parent is
            // done so the exported allocation stays alive.
            close(ready_pipe_[0]);
            close(stop_pipe_[1]);
            _exit(childMain(ready_pipe_[1], stop_pipe_[0]));
        }

        close(ready_pipe_[1]);
        close(stop_pipe_[0]);
        child_pid_ = child;
        valid_ = readExportResult();
    }

    ~PeerExporter() {
        if (child_pid_ > 0) {
            char done = 1;
            (void)write(stop_pipe_[1], &done, sizeof(done));
            (void)waitpid(child_pid_, nullptr, 0);
        }
        if (ready_pipe_[0] >= 0) close(ready_pipe_[0]);
        if (stop_pipe_[1] >= 0) close(stop_pipe_[1]);
    }

    PeerExporter(const PeerExporter&) = delete;
    PeerExporter& operator=(const PeerExporter&) = delete;

    bool forkOk() const { return child_pid_ > 0; }
    // 0 = handle exported fine; 1 = no CUDA device in the child.
    int childStatus() const { return child_status_; }
    const std::string& serializedHandle() const { return serialized_handle_; }

   private:
    static int childMain(int ready_fd, int stop_fd) {
        int device_count = 0;
        if (cudaGetDeviceCount(&device_count) != cudaSuccess ||
            device_count <= 0) {
            int32_t status = 1;
            (void)write(ready_fd, &status, sizeof(status));
            return 0;
        }

        void* ptr = nullptr;
        if (cudaMalloc(&ptr, kBufferLength) != cudaSuccess) return 2;
        std::vector<uint32_t> pattern(kBufferLength / sizeof(uint32_t),
                                      kPattern);
        if (cudaMemcpy(ptr, pattern.data(), kBufferLength,
                       cudaMemcpyHostToDevice) != cudaSuccess)
            return 3;
        cudaIpcMemHandle_t handle;
        if (cudaIpcGetMemHandle(&handle, ptr) != cudaSuccess) return 4;

        int32_t status = 0;
        size_t length = kBufferLength;
        if (write(ready_fd, &status, sizeof(status)) != sizeof(status))
            return 5;
        if (write(ready_fd, &length, sizeof(length)) != sizeof(length))
            return 6;
        if (write(ready_fd, &handle, sizeof(handle)) != sizeof(handle))
            return 7;

        // Hold the allocation until the parent is done with the mapping.
        char done = 0;
        while (read(stop_fd, &done, sizeof(done)) < 0 && errno == EINTR) {
        }
        return 0;
    }

    bool readExportResult() {
        int32_t status = -1;
        if (read(ready_pipe_[0], &status, sizeof(status)) !=
            (ssize_t)sizeof(status))
            return false;
        child_status_ = status;
        if (status != 0) return true;  // no CUDA in child; skip, not fail

        size_t length = 0;
        cudaIpcMemHandle_t handle{};
        if (read(ready_pipe_[0], &length, sizeof(length)) !=
            (ssize_t)sizeof(length))
            return false;
        if (read(ready_pipe_[0], &handle, sizeof(handle)) !=
            (ssize_t)sizeof(handle))
            return false;
        serialized_handle_ = serializeBinaryData(&handle, sizeof(handle));
        return true;
    }

    int ready_pipe_[2]{-1, -1};
    int stop_pipe_[2]{-1, -1};
    pid_t child_pid_{-1};
    int child_status_{-1};
    std::string serialized_handle_;
    bool valid_{false};

   public:
    bool valid() const { return valid_; }
};

// One exporter for the whole suite: forked in SetUpTestSuite(), before any
// test (and thus the parent process) has initialized CUDA. See PeerExporter.
class NVLinkIpcRelocateTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        exporter_ = std::make_unique<PeerExporter>();
    }

    static void TearDownTestSuite() { exporter_.reset(); }

    static const PeerExporter& exporter() { return *exporter_; }

   private:
    static std::unique_ptr<PeerExporter> exporter_;
};

std::unique_ptr<PeerExporter> NVLinkIpcRelocateTest::exporter_;

// GTEST_SKIP() returns from the test body, so it must stay a macro invoked
// inside the TEST_F body rather than a helper function.
#define SKIP_IF_EXPORTER_UNUSABLE()                                 \
    do {                                                            \
        if (!exporter().forkOk() || !exporter().valid()) {          \
            GTEST_SKIP() << "Peer export failed (fork/pipe error)"; \
        }                                                           \
        if (exporter().childStatus() != 0) {                        \
            GTEST_SKIP() << "No CUDA device available";             \
        }                                                           \
    } while (0)

Status installLocalSegmentWithIpcHandle(ControlService& metadata,
                                        const std::string& serialized_handle,
                                        const std::string& peer_location,
                                        uint64_t remote_addr, size_t length) {
    return metadata.segmentManager().updateLocal(
        [&](SegmentDesc& segment) -> Status {
            segment.name = "nvlink_test_segment";
            segment.machine_id = "nvlink_test_machine";
            segment.type = SegmentType::Memory;
            auto& memory = std::get<MemorySegmentDesc>(segment.detail);
            memory.buffers.clear();
            BufferDesc buffer;
            buffer.addr = remote_addr;
            buffer.length = length;
            buffer.location = peer_location;
            buffer.shm_path = serialized_handle;
            memory.buffers.push_back(std::move(buffer));
            return Status::OK();
        });
}

void verifyRelocatedData(uint64_t address, size_t length) {
    ASSERT_LE(length, kBufferLength);
    std::vector<uint32_t> readback(length / sizeof(uint32_t));
    ASSERT_EQ(cudaMemcpy(readback.data(), reinterpret_cast<void*>(address),
                         length, cudaMemcpyDeviceToHost),
              cudaSuccess);
    for (uint32_t value : readback) {
        EXPECT_EQ(value, kPattern);
    }
}

}  // namespace

TEST_F(NVLinkIpcRelocateTest, RelocateToleratesOutOfRangePeerDeviceOrdinal) {
    SKIP_IF_EXPORTER_UNUSABLE();

    // The peer claims its buffer lives on cuda:99 — an ordinal that is out
    // of range in this process, exactly what a peer with a larger
    // CUDA_VISIBLE_DEVICES produces.
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithIpcHandle(
                    *metadata, exporter().serializedHandle(), "cuda:99",
                    kRemoteAddress, kBufferLength)
                    .ok());

    NVLinkTransport transport;
    std::string local_segment_name = "nvlink_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    uint64_t dest_addr = kRemoteAddress + 64;
    ASSERT_TRUE(NVLinkTransportTestPeer::relocate(
                    transport, dest_addr, kBufferLength - 64, LOCAL_SEGMENT_ID)
                    .ok());
    EXPECT_EQ(
        NVLinkTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID), 1u);
    // The relocated address must alias the child's allocation: dest_addr is
    // now mapped_base + 64.
    verifyRelocatedData(dest_addr, kBufferLength - 64);
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST_F(NVLinkIpcRelocateTest,
       RelocateCachesSingleMappingForConcurrentPeersWithBogusOrdinal) {
    SKIP_IF_EXPORTER_UNUSABLE();

    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    const std::string bogus_location =
        "cuda:" + std::to_string(device_count + 8);
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithIpcHandle(
                    *metadata, exporter().serializedHandle(), bogus_location,
                    kRemoteAddress, kBufferLength)
                    .ok());

    NVLinkTransport transport;
    std::string local_segment_name = "nvlink_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    constexpr size_t kThreadCount = 8;
    std::atomic<size_t> ready{0};
    std::atomic<bool> start{false};
    std::vector<uint64_t> relocated(kThreadCount, kRemoteAddress);
    std::vector<uint8_t> succeeded(kThreadCount, 0);
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);
    for (size_t i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&, i] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            succeeded[i] =
                NVLinkTransportTestPeer::relocate(
                    transport, relocated[i], kBufferLength, LOCAL_SEGMENT_ID)
                    .ok();
        });
    }
    while (ready.load(std::memory_order_acquire) != kThreadCount) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) thread.join();

    for (uint8_t success : succeeded) EXPECT_TRUE(success);
    for (uint64_t address : relocated) EXPECT_EQ(address, relocated.front());
    EXPECT_EQ(
        NVLinkTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID), 1u);
    // All workers relocate from the same (current) device, so the device-keyed
    // cache must also hold exactly one entry for this buffer.
    EXPECT_EQ(NVLinkTransportTestPeer::deviceMappingCount(transport,
                                                          LOCAL_SEGMENT_ID),
              1u);
    verifyRelocatedData(relocated.front(), kBufferLength);
    ASSERT_TRUE(transport.uninstall().ok());
}

// Regression guard for issue #4986: the same peer buffer reached from two
// different source devices needs TWO independent IPC mappings, each opened
// on the source buffer's device so cudaIpcMemLazyEnablePeerAccess establishes
// the direct source->peer P2P path. A cache keyed by address only (the
// pre-fix layout) would reuse the device-0 mapping for the device-1 caller.
TEST_F(NVLinkIpcRelocateTest, RelocateKeysPeerMappingsBySourceDevice) {
    SKIP_IF_EXPORTER_UNUSABLE();

    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 2) {
        GTEST_SKIP() << "Needs at least 2 CUDA devices";
    }

    // The child allocated on its default device (0). The peer ordinal in the
    // location is deliberately valid-but-not-the-opening-device here; the
    // mapping must be opened on the SOURCE device, not this ordinal.
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    ASSERT_TRUE(installLocalSegmentWithIpcHandle(
                    *metadata, exporter().serializedHandle(), "cuda:0",
                    kRemoteAddress, kBufferLength)
                    .ok());

    NVLinkTransport transport;
    std::string local_segment_name = "nvlink_test_segment";
    ASSERT_TRUE(transport
                    .install(local_segment_name, metadata, nullptr,
                             std::make_shared<Config>())
                    .ok());

    uint64_t addr_from_dev0 = kRemoteAddress + 32;
    uint64_t addr_from_dev1 = kRemoteAddress + 32;
    ASSERT_TRUE(
        NVLinkTransportTestPeer::relocateOnDevice(
            transport, addr_from_dev0, kBufferLength - 32, LOCAL_SEGMENT_ID, 0)
            .ok());
    ASSERT_TRUE(
        NVLinkTransportTestPeer::relocateOnDevice(
            transport, addr_from_dev1, kBufferLength - 32, LOCAL_SEGMENT_ID, 1)
            .ok());

    // Independent mappings for the same peer buffer: distinct pointers, one
    // address entry, two (address, device) entries.
    EXPECT_NE(addr_from_dev0, addr_from_dev1);
    EXPECT_EQ(
        NVLinkTransportTestPeer::mappingCount(transport, LOCAL_SEGMENT_ID), 1u);
    EXPECT_EQ(NVLinkTransportTestPeer::deviceMappingCount(transport,
                                                          LOCAL_SEGMENT_ID),
              2u);

    // Both mappings alias the child's allocation, from either device.
    verifyRelocatedData(addr_from_dev0, kBufferLength - 32);
    verifyRelocatedData(addr_from_dev1, kBufferLength - 32);

    // Re-relocating from either device must reuse the cached mapping without
    // opening new ones.
    uint64_t again_dev1 = kRemoteAddress + 32;
    ASSERT_TRUE(NVLinkTransportTestPeer::relocateOnDevice(transport, again_dev1,
                                                          kBufferLength - 32,
                                                          LOCAL_SEGMENT_ID, 1)
                    .ok());
    EXPECT_EQ(again_dev1, addr_from_dev1);
    EXPECT_EQ(NVLinkTransportTestPeer::deviceMappingCount(transport,
                                                          LOCAL_SEGMENT_ID),
              2u);
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(NVLinkVmmMemoryTest, SameAddressKernelAccessAndReuse) {
    cuda_memory_test::roundTrip(NVLINK);
}

TEST(NVLinkVmmMemoryTest, ExplicitUninstallPreservesLiveGvaAllocation) {
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    auto conf = cuda_memory_test::config(NVLINK);
    NVLinkTransport transport;
    std::string name = "allocation_lifecycle";
    ASSERT_TRUE(transport.install(name, metadata, nullptr, conf).ok());
    MemoryOptions options;
    options.type = NVLINK;
    options.location = "cuda:0";
    options.global_address = cuda_memory_test::kAddress;
    void* memory = nullptr;
    auto status = transport.allocateLocalMemory(&memory, 4096, options);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_FALSE(transport.uninstall().ok());
    ASSERT_EQ(cudaMemset(memory, 0x35, 4096), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_TRUE(transport.freeLocalMemory(memory, 4096).ok());
    ASSERT_TRUE(transport.uninstall().ok());
}

TEST(NVLinkVmmMemoryTest, OrdinaryAllocationSurvivesExplicitUninstall) {
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto metadata = std::make_shared<ControlService>("p2p", "", nullptr);
    NVLinkTransport transport;
    std::string name = "ordinary_lifecycle";
    ASSERT_TRUE(
        transport
            .install(name, metadata, nullptr, cuda_memory_test::config(NVLINK))
            .ok());
    MemoryOptions options;
    options.location = "cuda:0";
    options.type = NVLINK;
    void* memory = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&memory, 4096, options).ok());
    ASSERT_TRUE(transport.uninstall().ok());
    ASSERT_EQ(cudaMemset(memory, 0x35, 4096), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_TRUE(transport.freeLocalMemory(memory, 4096).ok());
}

TEST(NVLinkVmmMemoryTest, OrdinaryAllocationRemainsIpcExportable) {
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    NVLinkTransport transport;
    MemoryOptions options;
    options.location = "cuda:0";
    void* memory = nullptr;
    ASSERT_TRUE(transport.allocateLocalMemory(&memory, 4096, options).ok());
    cudaIpcMemHandle_t handle;
    EXPECT_EQ(cudaIpcGetMemHandle(&handle, memory), cudaSuccess);
    ASSERT_TRUE(transport.freeLocalMemory(memory, 4096).ok());
}

TEST(NVLinkVmmMemoryTest, ExternalNonExportableVmmIsSkipped) {
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    ASSERT_EQ(cudaFree(nullptr), cudaSuccess);
    CUmemAllocationProp properties{};
    properties.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    properties.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    properties.location.id = 0;
    std::unique_ptr<CudaSharedMemory> memory;
    ASSERT_TRUE(CudaSharedMemory::create(properties, 4096, &memory).ok());
    ASSERT_TRUE(memory->map({CudaSharedMemory::deviceAccess(0)}).ok());
    BufferDesc desc;
    desc.addr = memory->address();
    desc.length = 4096;
    desc.location = "cuda:0";
    NVLinkTransport transport;
    MemoryOptions options;
    auto status = transport.addMemoryBuffer(desc, options);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_TRUE(desc.transports.empty());
    EXPECT_TRUE(desc.shm_path.empty());
    EXPECT_TRUE(desc.transport_attrs.empty());
}

TEST(NVLinkVmmMemoryTest, FailedFixedMappingCanBeRetriedOnSameObject) {
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    ASSERT_EQ(cudaFree(nullptr), cudaSuccess);
    CUmemAllocationProp properties{};
    properties.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    properties.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    properties.location.id = 0;
    properties.requestedHandleTypes = CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
    std::unique_ptr<CudaSharedMemory> owner, retry;
    ASSERT_TRUE(CudaSharedMemory::create(properties, 4096, &owner).ok());
    ASSERT_TRUE(CudaSharedMemory::create(properties, 4096, &retry).ok());
    auto access =
        std::vector<CUmemAccessDesc>{CudaSharedMemory::deviceAccess(0)};
    ASSERT_TRUE(owner->map(access, cuda_memory_test::kAddress).ok());
    EXPECT_FALSE(retry->map(access, cuda_memory_test::kAddress).ok());
    EXPECT_FALSE(retry->mapped());
    ASSERT_TRUE(owner->release().ok());
    ASSERT_TRUE(retry->map(access, cuda_memory_test::kAddress).ok());
    EXPECT_EQ(retry->address(), cuda_memory_test::kAddress);
}

TEST(NVLinkTransportTest, SmallCopyIsVisibleWhenCompleted) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || !count) GTEST_SKIP();
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    struct Buffers {
        uint8_t *src = nullptr, *host = nullptr;
        cudaStream_t work = nullptr, reader = nullptr;
        ~Buffers() {
            if (reader) cudaStreamDestroy(reader);
            if (work) cudaStreamDestroy(work);
            if (host) cudaFreeHost(host);
            if (src) cudaFree(src);
        }
    } buf;
    constexpr size_t len = kBufferLength, scratch = 32 * 1024 * 1024;
    ASSERT_EQ(cudaMalloc(&buf.src, 2 * len + scratch), cudaSuccess);
    ASSERT_EQ(cudaMallocHost(&buf.host, len), cudaSuccess);
    ASSERT_EQ(cudaStreamCreate(&buf.work), cudaSuccess);
    ASSERT_EQ(cudaStreamCreateWithFlags(&buf.reader, cudaStreamNonBlocking),
              cudaSuccess);
    auto* dst = buf.src + len;
    ASSERT_EQ(cudaMemset(buf.src, 0x5a, len), cudaSuccess);
    ASSERT_EQ(cudaMemset(dst, 0, len), cudaSuccess);
    ASSERT_EQ(cudaStreamSynchronize(nullptr), cudaSuccess);

    NVLinkTransport transport;
    auto meta = std::make_shared<ControlService>("p2p", "", nullptr);
    auto config = std::make_shared<Config>();
    std::string name = "nvlink_test_segment";
    const auto base = reinterpret_cast<uint64_t>(buf.src);
    auto reg =
        installLocalSegmentWithIpcHandle(*meta, {}, "cuda:0", base, 2 * len);
    ASSERT_TRUE(reg.ok()) << reg.ToString();
    ASSERT_TRUE(transport.install(name, meta, nullptr, config).ok());
    NVLinkSubBatch batch;
    batch.max_size = 1;
    Request req{Request::WRITE, buf.src,     LOCAL_SEGMENT_ID, base + len, len,
                PRIO_HIGH,      std::nullopt};

    // Expose early completion if the copy uses the legacy default stream.
    ASSERT_EQ(cudaMemsetAsync(dst + len, 1, scratch, buf.work), cudaSuccess);
    ASSERT_TRUE(transport.submitTransferTasks(&batch, {req}).ok());
    TransferStatus status{};
    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::now() + std::chrono::seconds(10);
    do {
        ASSERT_TRUE(transport.getTransferStatus(&batch, 0, status).ok());
    } while (status.s == PENDING && Clock::now() < deadline);
    ASSERT_EQ(status.s, COMPLETED);
    ASSERT_EQ(
        cudaMemcpyAsync(buf.host, dst, len, cudaMemcpyDeviceToHost, buf.reader),
        cudaSuccess);
    ASSERT_EQ(cudaStreamSynchronize(buf.reader), cudaSuccess);
    for (size_t i = 0; i < len; ++i)
        ASSERT_EQ(buf.host[i], 0x5a) << "byte " << i;
}

TEST(NVLinkTransportTest, WaitSubBatchOnStreamHandlesSyncAndAsyncTasks) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count < 1) {
        GTEST_SKIP() << "Requires at least one CUDA device";
    }
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    NVLinkTransport transport;
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 1).ok());
    auto* nv_batch = dynamic_cast<NVLinkSubBatch*>(batch);
    ASSERT_NE(nv_batch, nullptr);

    cudaStream_t consumer_stream = nullptr;
    ASSERT_EQ(
        cudaStreamCreateWithFlags(&consumer_stream, cudaStreamNonBlocking),
        cudaSuccess);

    // Small synchronous copy: COMPLETED with empty completion_events.
    NVLinkTask task{};
    task.status_word = TransferStatusEnum::COMPLETED;
    nv_batch->task_list.push_back(task);
    EXPECT_TRUE(
        transport.validateSubBatchStreamWait(batch, consumer_stream).ok());
    EXPECT_TRUE(transport.waitSubBatchOnStream(batch, consumer_stream).ok());
    EXPECT_TRUE(transport.validateSubBatchStreamWait(batch, nullptr)
                    .IsInvalidArgument());

    // Failed or eventless pending task must fail closed in preflight.
    nv_batch->task_list[0].status_word = TransferStatusEnum::FAILED;
    EXPECT_FALSE(
        transport.validateSubBatchStreamWait(batch, consumer_stream).ok());
    nv_batch->task_list[0].status_word = TransferStatusEnum::PENDING;
    EXPECT_FALSE(
        transport.validateSubBatchStreamWait(batch, consumer_stream).ok());

    // Pending task with a recorded completion event succeeds.
    CUDAStreamPool pool;
    ASSERT_TRUE(pool.acquire(nv_batch->async_stream, 0).ok());
    nv_batch->stream_device_id = 0;
    cudaEvent_t ev = nullptr;
    ASSERT_EQ(cudaEventCreateWithFlags(&ev, cudaEventDisableTiming),
              cudaSuccess);
    ASSERT_EQ(cudaEventRecord(ev, nv_batch->async_stream.get()), cudaSuccess);
    nv_batch->completion_events.push_back(ev);
    nv_batch->task_list[0].completion_event = ev;

    EXPECT_TRUE(
        transport.validateSubBatchStreamWait(batch, consumer_stream).ok());
    ASSERT_TRUE(transport.waitSubBatchOnStream(batch, consumer_stream).ok());
    ASSERT_EQ(cudaStreamSynchronize(consumer_stream), cudaSuccess);

    ASSERT_EQ(cudaStreamDestroy(consumer_stream), cudaSuccess);
    ASSERT_TRUE(transport.freeSubBatch(batch).ok());
}

TEST(NVLinkTransportTest, FreeSubBatchWaitsForPendingCudaWork) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is required for asynchronous drain test";
    }

    CUDAStreamPool pool;
    CUDAStreamHandle stream;
    ASSERT_TRUE(pool.acquire(stream, 0).ok());

    NVLinkTransport transport;
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 1).ok());
    auto* nv_batch = dynamic_cast<NVLinkSubBatch*>(batch);
    ASSERT_NE(nv_batch, nullptr);
    nv_batch->stream_device_id = 0;
    nv_batch->async_stream = std::move(stream);
    struct CallbackBarrier {
        std::mutex mutex;
        std::condition_variable cv;
        bool entered = false;
        bool release = false;
    } barrier;

    const auto callback = [](void* user_data) {
        auto& state = *static_cast<CallbackBarrier*>(user_data);
        {
            std::lock_guard<std::mutex> guard(state.mutex);
            state.entered = true;
        }
        state.cv.notify_all();
        std::unique_lock<std::mutex> guard(state.mutex);
        state.cv.wait(guard, [&] { return state.release; });
    };

    if (cudaLaunchHostFunc(nv_batch->async_stream.get(), callback, &barrier) !=
        cudaSuccess) {
        ASSERT_TRUE(transport.freeSubBatch(batch).ok());
        GTEST_SKIP() << "CUDA host callback cannot be enqueued";
    }

    {
        std::unique_lock<std::mutex> lock(barrier.mutex);
        if (!barrier.cv.wait_for(lock, std::chrono::seconds(5),
                                 [&] { return barrier.entered; })) {
            barrier.release = true;
            lock.unlock();
            barrier.cv.notify_all();
            ASSERT_TRUE(transport.freeSubBatch(batch).ok());
            GTEST_SKIP() << "CUDA host callback did not start";
        }
    }

    std::atomic<bool> started{false};
    std::atomic<bool> finished{false};
    std::atomic<bool> succeeded{false};
    std::thread cleanup([&] {
        started.store(true, std::memory_order_release);
        const auto status = transport.freeSubBatch(batch);
        succeeded.store(status.ok(), std::memory_order_release);
        finished.store(true, std::memory_order_release);
    });
    while (!started.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const bool prematurely_freed = finished.load(std::memory_order_acquire);

    {
        std::lock_guard<std::mutex> lock(barrier.mutex);
        barrier.release = true;
    }
    barrier.cv.notify_all();
    cleanup.join();

    EXPECT_FALSE(prematurely_freed)
        << "A CUDA stream still using batch resources was released";
    EXPECT_TRUE(succeeded.load(std::memory_order_acquire));
    EXPECT_EQ(batch, nullptr);
}

TEST(NVLinkTransportTest,
     CrossDeviceAsyncSubmitPollAndFreePreserveCallerContext) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count < 2)
        GTEST_SKIP() << "Needs at least 2 CUDA devices";

    struct Cleanup {
        NVLinkTransport transport;
        Transport::SubBatchRef batch = nullptr, cpu_batch = nullptr;
        uint8_t *dev1 = nullptr, *dev0 = nullptr;
        CUcontext custom = nullptr;
        ~Cleanup() {
            if (custom) (void)MOONCAKE_CUDA_SYMBOL(cuCtxDestroy)(custom);
            (void)cudaSetDevice(0);
            if (batch) (void)transport.freeSubBatch(batch);
            if (cpu_batch) (void)transport.freeSubBatch(cpu_batch);
            if (dev0) (void)cudaFree(dev0);
            (void)cudaSetDevice(1);
            if (dev1) (void)cudaFree(dev1);
            (void)cudaSetDevice(0);
        }
    } r;

    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_EQ(cudaMalloc(&r.dev1, 2 * kBufferLength), cudaSuccess);
    ASSERT_EQ(cudaMemset(r.dev1, 0x5a, kBufferLength), cudaSuccess);
    ASSERT_EQ(cudaMemset(r.dev1 + kBufferLength, 0, kBufferLength),
              cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    ASSERT_EQ(cudaMalloc(&r.dev0, kBufferLength), cudaSuccess);
    std::vector<uint8_t> host(kBufferLength, 0x3c);

    auto meta = std::make_shared<ControlService>("p2p", "", nullptr);
    const auto d1 = reinterpret_cast<uint64_t>(r.dev1);
    const auto d0 = reinterpret_cast<uint64_t>(r.dev0);
    const auto h0 = reinterpret_cast<uint64_t>(host.data());
    ASSERT_TRUE(meta->segmentManager()
                    .updateLocal([&](SegmentDesc& seg) {
                        seg.name = "nvlink_xdev";
                        seg.type = SegmentType::Memory;
                        std::get<MemorySegmentDesc>(seg.detail).buffers = {
                            BufferDesc{d1, 2 * kBufferLength, "cuda:1"},
                            BufferDesc{d0, kBufferLength, "cuda:0"},
                            BufferDesc{h0, kBufferLength, "cpu:1"},
                        };
                        return Status::OK();
                    })
                    .ok());
    std::string name = "nvlink_xdev";
    ASSERT_TRUE(
        r.transport.install(name, meta, nullptr, std::make_shared<Config>())
            .ok());

    CUdevice cu_dev0 = 0;
    CUcontext cur = nullptr;
    ASSERT_EQ(MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&cu_dev0, 0), CUDA_SUCCESS);
#if CUDA_VERSION >= 13000
    ASSERT_EQ(MOONCAKE_CUDA_SYMBOL(cuCtxCreate)(&r.custom, nullptr, 0, cu_dev0),
              CUDA_SUCCESS);
#else
    ASSERT_EQ(MOONCAKE_CUDA_SYMBOL(cuCtxCreate)(&r.custom, 0, cu_dev0),
              CUDA_SUCCESS);
#endif
    auto expect_custom = [&] {
        int dev = -1;
        EXPECT_EQ(MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&cur), CUDA_SUCCESS);
        EXPECT_EQ(cur, r.custom);
        EXPECT_EQ(cudaGetDevice(&dev), cudaSuccess);
        EXPECT_EQ(dev, 0);
    };

    ASSERT_TRUE(r.transport.allocateSubBatch(r.batch, 2).ok());
    const size_t half = kBufferLength / 2;
    Request r0{Request::WRITE, r.dev1, LOCAL_SEGMENT_ID, d1 + kBufferLength,
               half};
    Request r1{Request::WRITE, r.dev1 + half, LOCAL_SEGMENT_ID,
               d1 + kBufferLength + half, half};
    ASSERT_TRUE(r.transport.submitTransferTasks(r.batch, {r0, r1}).ok());
    EXPECT_EQ(static_cast<NVLinkSubBatch*>(r.batch)->stream_device_id, 1);
    expect_custom();
    for (int id : {0, 1}) {
        TransferStatus st{};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        do {
            ASSERT_TRUE(r.transport.getTransferStatus(r.batch, id, st).ok());
        } while (st.s == PENDING &&
                 std::chrono::steady_clock::now() < deadline);
        EXPECT_EQ(st.s, COMPLETED);
        expect_custom();
    }
    ASSERT_TRUE(r.transport.freeSubBatch(r.batch).ok());
    expect_custom();
    ASSERT_EQ(
        MOONCAKE_CUDA_SYMBOL(cuCtxDestroy)(std::exchange(r.custom, nullptr)),
        CUDA_SUCCESS);

    // From GPU 1 primary ctx, "cpu:1" -> "cuda:0" must choose GPU 0, not 1.
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_TRUE(r.transport.allocateSubBatch(r.cpu_batch, 1).ok());
    Request cpu_req{Request::WRITE, host.data(), LOCAL_SEGMENT_ID, d0,
                    kBufferLength};
    ASSERT_TRUE(r.transport.submitTransferTasks(r.cpu_batch, {cpu_req}).ok());
    EXPECT_EQ(static_cast<NVLinkSubBatch*>(r.cpu_batch)->stream_device_id, 0);
    ASSERT_TRUE(r.transport.freeSubBatch(r.cpu_batch).ok());

    ASSERT_EQ(cudaMemcpy(host.data(), r.dev1 + kBufferLength, kBufferLength,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    for (uint8_t b : host) EXPECT_EQ(b, 0x5a);
}

TEST(NVLinkTransportTest, FailureDrainsPendingCudaWorkBeforeReportingFailed) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0)
        GTEST_SKIP() << "CUDA device is required";
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    struct Cleanup {
        NVLinkTransport transport;
        Transport::SubBatchRef batch = nullptr;
        uint8_t* dev = nullptr;
        cudaEvent_t orig = nullptr;
        ~Cleanup() {
            if (orig) (void)cudaEventDestroy(orig);
            if (batch) (void)transport.freeSubBatch(batch);
            if (dev) (void)cudaFree(dev);
        }
    } r;

    ASSERT_EQ(cudaMalloc(&r.dev, 2 * kBufferLength), cudaSuccess);
    auto meta = std::make_shared<ControlService>("p2p", "", nullptr);
    const auto base = reinterpret_cast<uint64_t>(r.dev);
    ASSERT_TRUE(installLocalSegmentWithIpcHandle(*meta, {}, "cuda:0", base,
                                                 2 * kBufferLength)
                    .ok());
    std::string name = "nvlink_drain";
    ASSERT_TRUE(
        r.transport.install(name, meta, nullptr, std::make_shared<Config>())
            .ok());
    ASSERT_TRUE(r.transport.allocateSubBatch(r.batch, 6).ok());
    auto* nv_batch = static_cast<NVLinkSubBatch*>(r.batch);

    const size_t half = kBufferLength / 2;
    Request ok0{Request::WRITE, r.dev, LOCAL_SEGMENT_ID, base + kBufferLength,
                half};
    Request ok1{Request::WRITE, r.dev + half, LOCAL_SEGMENT_ID,
                base + kBufferLength + half, half};
    ASSERT_TRUE(r.transport.submitTransferTasks(r.batch, {ok0, ok1}).ok());
    TransferStatus st{};
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (r.transport.getTransferStatus(r.batch, 0, st).ok() &&
           st.s == PENDING && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_EQ(st.s, COMPLETED);

    auto run_blocked = [&](auto&& prep, auto&& fn) {
        struct Gate {
            std::mutex m;
            std::condition_variable cv;
            bool entered = false, release = false;
            cudaStream_t stream = nullptr;
            bool launched = false;
            void unblock() {
                {
                    std::lock_guard<std::mutex> lk(m);
                    release = true;
                }
                cv.notify_all();
            }
            ~Gate() {
                if (!launched) return;
                unblock();
                (void)cudaStreamSynchronize(stream);
            }
        } g;
        g.stream = nv_batch->async_stream.get();
        auto cb = [](void* p) {
            auto& s = *static_cast<Gate*>(p);
            {
                std::lock_guard<std::mutex> lk(s.m);
                s.entered = true;
            }
            s.cv.notify_all();
            std::unique_lock<std::mutex> lk(s.m);
            s.cv.wait(lk, [&] { return s.release; });
        };
        ASSERT_EQ(cudaLaunchHostFunc(g.stream, cb, &g), cudaSuccess);
        g.launched = true;
        bool entered = false;
        {
            std::unique_lock<std::mutex> lk(g.m);
            entered = g.cv.wait_for(lk, std::chrono::seconds(5),
                                    [&] { return g.entered; });
        }
        ASSERT_TRUE(entered) << "CUDA host callback did not start";
        prep();
        if (::testing::Test::HasFatalFailure()) return;
        std::atomic<bool> started{false}, done{false};
        std::thread worker([&] {
            started.store(true, std::memory_order_release);
            fn();
            done.store(true, std::memory_order_release);
        });
        while (!started.load(std::memory_order_acquire))
            std::this_thread::yield();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        const bool premature = done.load(std::memory_order_acquire);
        g.unblock();
        worker.join();
        EXPECT_FALSE(premature)
            << "Failure became visible before async_stream drained";
    };

    // 1) Query failure must drain pending work before reporting FAILED.
    TransferStatus s2{}, s3{};
    run_blocked(
        [&] {
            ASSERT_TRUE(
                r.transport.submitTransferTasks(r.batch, {ok0, ok1}).ok());
            ASSERT_EQ(nv_batch->completions.size(), 2u);
            r.orig = std::exchange(nv_batch->completions[1].event, nullptr);
        },
        [&] {
            ASSERT_TRUE(r.transport.getTransferStatus(r.batch, 2, s2).ok());
            EXPECT_EQ(cudaGetLastError(), cudaSuccess);
        });
    ASSERT_TRUE(r.transport.getTransferStatus(r.batch, 3, s3).ok());
    EXPECT_EQ(s2.s, FAILED);
    EXPECT_EQ(s3.s, FAILED);

    // 2) Copy-enqueue failure must also drain before reporting FAILED.
    Request bad{Request::WRITE, r.dev, LOCAL_SEGMENT_ID, 0, half};
    run_blocked(
        [] {},
        [&] {
            ASSERT_TRUE(
                r.transport.submitTransferTasks(r.batch, {ok0, bad}).ok());
            EXPECT_EQ(cudaGetLastError(), cudaSuccess);
        });
    TransferStatus s4{}, s5{};
    ASSERT_TRUE(r.transport.getTransferStatus(r.batch, 4, s4).ok());
    ASSERT_TRUE(r.transport.getTransferStatus(r.batch, 5, s5).ok());
    EXPECT_EQ(s4.s, FAILED);
    EXPECT_EQ(s5.s, FAILED);
}

}  // namespace tent
}  // namespace mooncake

int main(int argc, char** argv) {
    int child = mooncake::tent::cuda_memory_test::childMain(argc, argv);
    if (child >= 0) return child;
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
