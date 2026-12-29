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
#include <unistd.h>

#include <algorithm>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <cuda.h>
#include <cuda_runtime.h>

#include "tent/common/config.h"
#include "tent/common/utils/string_builder.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment.h"
#include "tent/transport/nvlink/nvlink_transport.h"

namespace {

struct FakeCudaSegment {
    uint64_t base = 0;
    size_t size = 0;
    cudaIpcMemHandle_t handle{};
    bool is_vmm = false;
    bool freed = false;
};

struct MockCudaState {
    int device_count = 2;
    int current_device = 0;
    std::vector<FakeCudaSegment> segments;
    size_t addr_range_calls = 0;
    size_t release_vmm_calls = 0;
    size_t get_handle_calls = 0;
    int last_get_handle_device = -1;
    void* last_get_handle_ptr = nullptr;
    size_t open_handle_calls = 0;
    cudaError_t next_open_error = cudaSuccess;
    uint64_t next_mapped_base = 0x900000000000ULL;
    std::unordered_map<int, uint64_t> last_mapped_by_dev;
    std::set<void*> opened_ptrs;
    std::set<void*> closed_ptrs;
    std::unordered_map<void*, int> opened_on;
    size_t close_calls = 0;
    size_t fail_close_on = 0;
    size_t vmm_import_calls = 0;
    size_t vmm_map_calls = 0;
    size_t vmm_unmap_calls = 0;
    size_t vmm_free_calls = 0;
    uint64_t next_vmm_handle = 100;
    uint64_t next_vmm_mapped_base = 0xA00000000000ULL;

    void reset() { *this = MockCudaState{}; }
};

std::mutex& mockCudaMutex() {
    static std::mutex mutex;
    return mutex;
}

MockCudaState& mockCuda() {
    static MockCudaState state;
    return state;
}

int cuda_driver_handle;

cudaIpcMemHandle_t makeHandle(uint8_t tag) {
    cudaIpcMemHandle_t handle{};
    for (size_t i = 0; i < sizeof(handle.reserved); ++i) {
        handle.reserved[i] = static_cast<char>((tag + i) & 0xFF);
    }
    return handle;
}

}  // namespace

extern "C" {

cudaError_t CUDARTAPI __wrap_cudaGetDevice(int* device) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    *device = mockCuda().current_device;
    return cudaSuccess;
}

cudaError_t CUDARTAPI __wrap_cudaSetDevice(int device) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    if (device < 0 || device >= mockCuda().device_count)
        return cudaErrorInvalidDevice;
    mockCuda().current_device = device;
    return cudaSuccess;
}

cudaError_t CUDARTAPI __wrap_cudaGetDeviceCount(int* count) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    *count = mockCuda().device_count;
    return cudaSuccess;
}

cudaError_t CUDARTAPI __wrap_cudaDeviceCanAccessPeer(int* can_access, int dev,
                                                     int peer) {
    *can_access = (dev != peer) ? 1 : 0;
    return cudaSuccess;
}

cudaError_t CUDARTAPI __wrap_cudaDeviceEnablePeerAccess(int, unsigned int) {
    return cudaSuccess;
}

CUresult CUDAAPI __wrap_cuMemRetainAllocationHandle(
    CUmemGenericAllocationHandle* handle, void* addr) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    const uint64_t target = reinterpret_cast<uint64_t>(addr);
    for (const auto& seg : mockCuda().segments) {
        if (!seg.freed && seg.is_vmm && target >= seg.base &&
            target - seg.base < seg.size) {
            if (handle) *handle = static_cast<CUmemGenericAllocationHandle>(1);
            return CUDA_SUCCESS;
        }
    }
    return CUDA_ERROR_INVALID_VALUE;
}

CUresult CUDAAPI __wrap_cuMemRelease(CUmemGenericAllocationHandle) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    ++mockCuda().release_vmm_calls;
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemImportFromShareableHandle(
    CUmemGenericAllocationHandle* handle, void*, CUmemAllocationHandleType) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    auto& state = mockCuda();
    ++state.vmm_import_calls;
    if (handle) {
        *handle =
            static_cast<CUmemGenericAllocationHandle>(++state.next_vmm_handle);
    }
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemGetAllocationPropertiesFromHandle(
    CUmemAllocationProp* prop, CUmemGenericAllocationHandle) {
    if (prop) {
        *prop = CUmemAllocationProp{};
        prop->type = CU_MEM_ALLOCATION_TYPE_PINNED;
        prop->location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        prop->location.id = 0;
    }
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemGetAllocationGranularity(
    size_t* granularity, const CUmemAllocationProp*,
    CUmemAllocationGranularity_flags) {
    if (granularity) *granularity = 4096;
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemAddressReserve(CUdeviceptr* ptr, size_t size,
                                            size_t, CUdeviceptr addr,
                                            unsigned long long) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    auto& state = mockCuda();
    if (addr != 0) {
        *ptr = addr;
    } else {
        *ptr = static_cast<CUdeviceptr>(state.next_vmm_mapped_base);
        state.next_vmm_mapped_base += std::max<size_t>(size, 0x10000000ULL);
    }
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemMap(CUdeviceptr, size_t, size_t,
                                 CUmemGenericAllocationHandle,
                                 unsigned long long) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    ++mockCuda().vmm_map_calls;
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemSetAccess(CUdeviceptr, size_t,
                                       const CUmemAccessDesc*, size_t) {
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemUnmap(CUdeviceptr, size_t) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    ++mockCuda().vmm_unmap_calls;
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemAddressFree(CUdeviceptr, size_t) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    ++mockCuda().vmm_free_calls;
    return CUDA_SUCCESS;
}

CUresult CUDAAPI __wrap_cuMemGetAddressRange_v2(CUdeviceptr* pbase,
                                                size_t* psize,
                                                CUdeviceptr dptr) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    auto& state = mockCuda();
    ++state.addr_range_calls;
    const uint64_t target = static_cast<uint64_t>(dptr);
    for (const auto& seg : state.segments) {
        if (!seg.freed && target >= seg.base && target - seg.base < seg.size) {
            if (pbase) *pbase = static_cast<CUdeviceptr>(seg.base);
            if (psize) *psize = seg.size;
            return CUDA_SUCCESS;
        }
    }
    return CUDA_ERROR_INVALID_VALUE;
}

void* __real_dlopen(const char* filename, int flags);
void* __real_dlsym(void* handle, const char* name);

void* __wrap_dlopen(const char* filename, int flags) {
    if (filename && std::strcmp(filename, "libcuda.so.1") == 0)
        return &cuda_driver_handle;
    return __real_dlopen(filename, flags);
}

void* __wrap_dlsym(void* handle, const char* name) {
    if (handle != &cuda_driver_handle) return __real_dlsym(handle, name);
    if (std::strcmp(name, "cuMemRetainAllocationHandle") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemRetainAllocationHandle);
    if (std::strcmp(name, "cuMemRelease") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemRelease);
    if (std::strcmp(name, "cuMemImportFromShareableHandle") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemImportFromShareableHandle);
    if (std::strcmp(name, "cuMemGetAllocationPropertiesFromHandle") == 0)
        return reinterpret_cast<void*>(
            &__wrap_cuMemGetAllocationPropertiesFromHandle);
    if (std::strcmp(name, "cuMemGetAllocationGranularity") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemGetAllocationGranularity);
    if (std::strcmp(name, "cuMemAddressReserve") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemAddressReserve);
    if (std::strcmp(name, "cuMemMap") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemMap);
    if (std::strcmp(name, "cuMemSetAccess") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemSetAccess);
    if (std::strcmp(name, "cuMemUnmap") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemUnmap);
    if (std::strcmp(name, "cuMemAddressFree") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemAddressFree);
    if (std::strcmp(name, "cuMemGetAddressRange_v2") == 0)
        return reinterpret_cast<void*>(&__wrap_cuMemGetAddressRange_v2);
    return nullptr;
}

cudaError_t CUDARTAPI __wrap_cudaIpcGetMemHandle(cudaIpcMemHandle_t* handle,
                                                 void* dev_ptr) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    auto& state = mockCuda();
    ++state.get_handle_calls;
    state.last_get_handle_ptr = dev_ptr;
    state.last_get_handle_device = state.current_device;
    const uint64_t target = reinterpret_cast<uint64_t>(dev_ptr);
    for (const auto& seg : state.segments) {
        if (!seg.freed && !seg.is_vmm && seg.base == target) {
            *handle = seg.handle;
            return cudaSuccess;
        }
    }
    return cudaErrorInvalidValue;
}

cudaError_t CUDARTAPI __wrap_cudaIpcOpenMemHandle(void** dev_ptr,
                                                  cudaIpcMemHandle_t,
                                                  unsigned int) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    auto& state = mockCuda();
    ++state.open_handle_calls;
    if (state.next_open_error != cudaSuccess) {
        return std::exchange(state.next_open_error, cudaSuccess);
    }
    const uint64_t mapped = state.next_mapped_base;
    state.next_mapped_base += 0x10000000ULL;
    *dev_ptr = reinterpret_cast<void*>(mapped);
    state.last_mapped_by_dev[state.current_device] = mapped;
    state.opened_ptrs.insert(*dev_ptr);
    state.opened_on[*dev_ptr] = state.current_device;
    return cudaSuccess;
}

cudaError_t CUDARTAPI __wrap_cudaIpcCloseMemHandle(void* dev_ptr) {
    std::lock_guard<std::mutex> lock(mockCudaMutex());
    auto& state = mockCuda();
    if (++state.close_calls == state.fail_close_on)
        return cudaErrorInvalidResourceHandle;
    EXPECT_EQ(state.opened_on.at(dev_ptr), state.current_device);
    EXPECT_TRUE(state.closed_ptrs.insert(dev_ptr).second);
    return cudaSuccess;
}
}

namespace mooncake {
namespace tent {

class NVLinkTransportTestPeer {
   public:
    static Status relocateOnDevice(NVLinkTransport& transport,
                                   uint64_t& address, uint64_t length,
                                   SegmentID target_id, int src_device,
                                   std::shared_ptr<void>* mapping = nullptr) {
        return transport.relocateSharedMemoryAddress(address, length, target_id,
                                                     src_device, mapping);
    }

    static size_t mappingCount(NVLinkTransport& transport,
                               SegmentID target_id) {
        std::lock_guard<std::mutex> guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        return it == transport.relocate_map_.end() ? 0 : it->second.size();
    }

    static size_t deviceMappingCount(NVLinkTransport& transport,
                                     SegmentID target_id) {
        std::lock_guard<std::mutex> guard(transport.relocate_lock_);
        auto it = transport.relocate_map_.find(target_id);
        if (it == transport.relocate_map_.end()) return 0;
        size_t total = 0;
        for (const auto& by_addr : it->second) total += by_addr.second.size();
        return total;
    }
};

namespace {

constexpr uint64_t kSeg1Base = 0x700000000000ULL;
constexpr uint64_t kSeg2Base = 0x710000000000ULL;
constexpr size_t kSegSize = 2 * 1024 * 1024;

struct StageGate {
    std::mutex mu;
    std::condition_variable cv;
    int stage = 0;

    void set(int s) {
        {
            std::lock_guard<std::mutex> lk(mu);
            stage = s;
        }
        cv.notify_all();
    }

    void wait(int s) {
        std::unique_lock<std::mutex> lk(mu);
        cv.wait(lk, [&] { return stage >= s; });
    }
};

class NVLinkIpcAttrTest : public ::testing::Test {
   protected:
    void SetUp() override {
        mockCuda().reset();
        metadata_ = std::make_shared<ControlService>("p2p", "", nullptr);
        ASSERT_TRUE(publish(*metadata_, {}).ok());
        std::string name = "local_seg";
        ASSERT_TRUE(
            transport_
                .install(name, metadata_, nullptr, std::make_shared<Config>())
                .ok());
    }

    void TearDown() override {
        (void)transport_.uninstall();
        mockCuda().reset();
    }

    static Status publish(ControlService& meta, std::vector<BufferDesc> buffers,
                          const std::string& machine_id = "machine-a") {
        return meta.segmentManager().updateLocal(
            [&](SegmentDesc& seg) -> Status {
                seg.name = "nvlink_attr_test_seg";
                seg.machine_id = machine_id;
                seg.type = SegmentType::Memory;
                std::get<MemorySegmentDesc>(seg.detail).buffers =
                    std::move(buffers);
                return Status::OK();
            });
    }

    static BufferDesc makeBuffer(uint64_t addr, uint64_t len,
                                 std::string loc = "cuda:0") {
        BufferDesc desc{};
        desc.addr = addr;
        desc.length = len;
        desc.location = std::move(loc);
        return desc;
    }

    static std::string makeIpcAttrJson(uint64_t base, uint64_t size,
                                       const cudaIpcMemHandle_t& handle) {
        return json{{"version", 1},
                    {"kind", "ipc"},
                    {"base_ptr", base},
                    {"alloc_size", size},
                    {"handle",
                     serializeBinaryData(&handle, sizeof(cudaIpcMemHandle_t))}}
            .dump();
    }

    Status publishIpc(ControlService& meta, uint64_t addr, uint64_t ipc_base,
                      size_t ipc_size, uint8_t tag) {
        auto buf = makeBuffer(addr, 64 * 1024);
        buf.transport_attrs[TransportType::NVLINK] =
            makeIpcAttrJson(ipc_base, ipc_size, makeHandle(tag));
        return publish(meta, {buf});
    }

    Status publishVmm(const std::string& vmm_handle) {
        auto buf = makeBuffer(kSeg1Base, kSegSize);
        buf.transport_attrs[TransportType::NVLINK] = vmm_handle;
        return publish(*metadata_, {buf});
    }

    Status relocate(uint64_t& addr, uint64_t len, int dev = 0,
                    SegmentID id = LOCAL_SEGMENT_ID) {
        return NVLinkTransportTestPeer::relocateOnDevice(transport_, addr, len,
                                                         id, dev);
    }

    size_t mappings(SegmentID id = LOCAL_SEGMENT_ID) {
        return NVLinkTransportTestPeer::mappingCount(transport_, id);
    }

    size_t devMappings(SegmentID id = LOCAL_SEGMENT_ID) {
        return NVLinkTransportTestPeer::deviceMappingCount(transport_, id);
    }

    std::shared_ptr<ControlService> metadata_;
    NVLinkTransport transport_;
};

TEST_F(NVLinkIpcAttrTest, SubBuffersShareEncodedAttrAndPreserveLogicalRange) {
    const auto handle = makeHandle(0x21);
    mockCuda().segments.push_back({kSeg1Base, kSegSize, handle, false, false});
    mockCuda().segments.push_back(
        {kSeg2Base, kSegSize, makeHandle(0x22), true, false});

    MemoryOptions opts;
    auto first = makeBuffer(kSeg1Base + 4096, 64 * 1024, "cuda:1");
    auto second = makeBuffer(kSeg1Base + 1024 * 1024, 128 * 1024, "cuda:1");
    ASSERT_TRUE(transport_.addMemoryBuffer(first, opts).ok());
    ASSERT_TRUE(transport_.addMemoryBuffer(second, opts).ok());

    EXPECT_EQ(first.addr, kSeg1Base + 4096);
    EXPECT_EQ(first.length, 64u * 1024u);
    EXPECT_EQ(second.addr, kSeg1Base + 1024u * 1024u);
    EXPECT_EQ(second.length, 128u * 1024u);
    EXPECT_TRUE(first.shm_path.empty());
    EXPECT_TRUE(second.shm_path.empty());

    ASSERT_TRUE(first.transport_attrs.count(TransportType::NVLINK));
    EXPECT_EQ(first.transport_attrs.at(TransportType::NVLINK),
              second.transport_attrs.at(TransportType::NVLINK));
    json parsed = json::parse(first.transport_attrs.at(TransportType::NVLINK));
    EXPECT_EQ(parsed.at("version").get<uint64_t>(), 1u);
    EXPECT_EQ(parsed.at("kind").get<std::string>(), "ipc");
    EXPECT_EQ(parsed.at("base_ptr").get<uint64_t>(), kSeg1Base);
    EXPECT_EQ(parsed.at("alloc_size").get<uint64_t>(), kSegSize);
    EXPECT_EQ(parsed.at("handle").get<std::string>(),
              serializeBinaryData(&handle, sizeof(cudaIpcMemHandle_t)));

    EXPECT_EQ(mockCuda().get_handle_calls, 1u);
    EXPECT_EQ(mockCuda().last_get_handle_ptr,
              reinterpret_cast<void*>(kSeg1Base));
    EXPECT_EQ(mockCuda().last_get_handle_device, 1);
    EXPECT_EQ(mockCuda().current_device, 0);

    ASSERT_TRUE(transport_.addMemoryBuffer(first, opts).ok());
    EXPECT_EQ(std::count(first.transports.begin(), first.transports.end(),
                         TransportType::NVLINK),
              1);
    EXPECT_EQ(mockCuda().get_handle_calls, 1u);

    auto bad_zero = makeBuffer(0, 4096);
    auto bad_len = makeBuffer(kSeg1Base, 0);
    auto bad_overflow = makeBuffer(UINT64_MAX - 16, 32);
    auto bad_overrun = makeBuffer(kSeg1Base + kSegSize - 1024, 4096, "cuda:1");
    EXPECT_TRUE(transport_.addMemoryBuffer(bad_zero, opts).IsInvalidArgument());
    EXPECT_TRUE(transport_.addMemoryBuffer(bad_len, opts).IsInvalidArgument());
    EXPECT_TRUE(
        transport_.addMemoryBuffer(bad_overflow, opts).IsInvalidArgument());
    EXPECT_TRUE(
        transport_.addMemoryBuffer(bad_overrun, opts).IsInvalidArgument());
    EXPECT_TRUE(bad_overrun.transport_attrs.empty());
    EXPECT_EQ(mockCuda().current_device, 0);

    auto vmm = makeBuffer(kSeg2Base + 4096, 4096, "cuda:1");
    ASSERT_TRUE(transport_.addMemoryBuffer(vmm, opts).ok());
    EXPECT_TRUE(vmm.transport_attrs.empty());
    EXPECT_TRUE(vmm.transports.empty());
    EXPECT_EQ(mockCuda().release_vmm_calls, 1u);
}

TEST_F(NVLinkIpcAttrTest,
       RelocateOffsetsFromEncodedBaseAndEnforcesLogicalBounds) {
    const auto handle = makeHandle(0x51);
    auto first = makeBuffer(kSeg1Base + 4096, 64 * 1024, "cuda:99");
    auto second = makeBuffer(kSeg1Base + 1024 * 1024, 128 * 1024, "cuda:99");
    const std::string attr = makeIpcAttrJson(kSeg1Base, kSegSize, handle);
    first.transport_attrs[TransportType::NVLINK] = attr;
    second.transport_attrs[TransportType::NVLINK] = attr;
    ASSERT_TRUE(publish(*metadata_, {first, second}).ok());

    uint64_t dest1 = first.addr + 128;
    uint64_t dest2 = second.addr + 512;
    ASSERT_TRUE(relocate(dest1, 4096, 0).ok());
    ASSERT_TRUE(relocate(dest2, 8192, 0).ok());
    const uint64_t mapped_dev0 = mockCuda().last_mapped_by_dev.at(0);
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);
    EXPECT_EQ(dest1, mapped_dev0 + (first.addr + 128 - kSeg1Base));
    EXPECT_EQ(dest2, mapped_dev0 + (second.addr + 512 - kSeg1Base));

    uint64_t repeat = first.addr + 128;
    uint64_t cpu_src = second.addr + 1024;
    ASSERT_TRUE(relocate(repeat, 4096, 0).ok());
    ASSERT_TRUE(relocate(cpu_src, 2048, -1).ok());
    EXPECT_EQ(repeat, dest1);
    EXPECT_EQ(cpu_src, mapped_dev0 + (second.addr + 1024 - kSeg1Base));
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);

    uint64_t dev1_first = first.addr + 64;
    uint64_t dev1_second = second.addr + 256;
    ASSERT_TRUE(relocate(dev1_first, 4096, 1).ok());
    ASSERT_TRUE(relocate(dev1_second, 4096, 1).ok());
    const uint64_t mapped_dev1 = mockCuda().last_mapped_by_dev.at(1);
    EXPECT_NE(mapped_dev0, mapped_dev1);
    EXPECT_EQ(mockCuda().open_handle_calls, 2u);
    EXPECT_EQ(mockCuda().current_device, 0);
    EXPECT_EQ(mappings(), 1u);
    EXPECT_EQ(devMappings(), 2u);
    EXPECT_EQ(dev1_first, mapped_dev1 + (first.addr + 64 - kSeg1Base));
    EXPECT_EQ(dev1_second, mapped_dev1 + (second.addr + 256 - kSeg1Base));

    uint64_t gap_before = kSeg1Base + 128;
    uint64_t gap_middle = kSeg1Base + 512 * 1024;
    uint64_t straddle = first.addr + first.length - 64;
    uint64_t overflow = UINT64_MAX - 16;
    EXPECT_TRUE(relocate(gap_before, 256).IsNeedsRefreshCache());
    EXPECT_TRUE(relocate(gap_middle, 4096).IsNeedsRefreshCache());
    EXPECT_TRUE(relocate(straddle, 128).IsNeedsRefreshCache());
    EXPECT_TRUE(relocate(overflow, 32).IsInvalidArgument());
    EXPECT_EQ(mockCuda().open_handle_calls, 2u);
}

TEST_F(NVLinkIpcAttrTest, LegacyShmPathAndVmmBoundary) {
    const auto handle = makeHandle(0x81);
    mockCuda().segments.push_back({kSeg1Base, kSegSize, handle, false, false});

    auto legacy = makeBuffer(0x50000000ULL, 64 * 1024, "cuda:99");
    legacy.shm_path = serializeBinaryData(&handle, sizeof(cudaIpcMemHandle_t));
    auto cpu_shm = makeBuffer(0x60000000ULL, 4096, "cpu:0");
    cpu_shm.shm_path = "/mooncake_shm_cpu_buf";
    auto bad_hex = makeBuffer(0x61000000ULL, 4096, "cuda:0");
    bad_hex.shm_path = "not-valid-hex!";
    ASSERT_TRUE(publish(*metadata_, {legacy, cpu_shm, bad_hex}).ok());

    uint64_t dest = legacy.addr + 256;
    ASSERT_TRUE(relocate(dest, 1024).ok());
    EXPECT_EQ(dest, mockCuda().last_mapped_by_dev.at(0) + 256);

    uint64_t cpu_dest = cpu_shm.addr;
    uint64_t bad_dest = bad_hex.addr;
    EXPECT_TRUE(relocate(cpu_dest, 1024).IsInvalidArgument());
    EXPECT_TRUE(relocate(bad_dest, 1024).IsInvalidArgument());
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);

    auto peer_meta = std::make_shared<ControlService>("p2p", "", nullptr);
    uint16_t peer_port = 0;
    ASSERT_TRUE(peer_meta->start(peer_port, false, 1).ok());

    auto peer_buf = makeBuffer(kSeg1Base + 4096, 64 * 1024);
    ASSERT_TRUE(transport_.addMemoryBuffer(peer_buf, MemoryOptions{}).ok());
    ASSERT_TRUE(publish(*peer_meta, {peer_buf}).ok());

    SegmentID peer_id = 0;
    ASSERT_TRUE(
        metadata_->segmentManager()
            .openRemote(peer_id, "127.0.0.1:" + std::to_string(peer_port))
            .ok());
    EXPECT_TRUE(transport_
                    .mapRemoteMemory(peer_id,
                                     reinterpret_cast<void*>(peer_buf.addr),
                                     peer_buf.length)
                    .IsNotImplemented());

    uint64_t remote_dest = peer_buf.addr + 128;
    ASSERT_TRUE(relocate(remote_dest, 1024, 0, peer_id).ok());
    EXPECT_EQ(remote_dest, mockCuda().last_mapped_by_dev.at(0) +
                               (peer_buf.addr + 128 - kSeg1Base));
}

TEST_F(NVLinkIpcAttrTest, RejectsMalformedAttrsAndOpenFailure) {
    const auto handle = makeHandle(0xA1);
    const std::string hex =
        serializeBinaryData(&handle, sizeof(cudaIpcMemHandle_t));
    constexpr uint64_t kAddr = kSeg1Base + 4096;
    constexpr uint64_t kLen = 64 * 1024;

    auto withField = [&](const char* key, json value) {
        json j = {{"version", 1},
                  {"kind", "ipc"},
                  {"base_ptr", kSeg1Base},
                  {"alloc_size", kSegSize},
                  {"handle", hex}};
        j[key] = std::move(value);
        return j.dump();
    };

    struct BadCase {
        const char* name;
        std::string loc;
        uint64_t addr;
        uint64_t len;
        std::string attr;
    };
    const std::vector<BadCase> cases = {
        {"bad_json", "cuda:0", kAddr, kLen, "{broken"},
        {"bad_version", "cuda:0", kAddr, kLen, withField("version", 2)},
        {"bad_kind", "cuda:0", kAddr, kLen, withField("kind", "vmm")},
        {"zero_size", "cuda:0", kAddr, kLen, withField("alloc_size", 0)},
        {"overflow", "cuda:0", kAddr, kLen,
         withField("base_ptr", UINT64_MAX - 16)},
        {"bad_handle", "cuda:0", kAddr, kLen,
         withField("handle", std::string(hex.size(), 'Z'))},
        {"non_cuda", "cpu:0", kAddr, kLen,
         makeIpcAttrJson(kSeg1Base, kSegSize, handle)},
        {"outside_seg", "cuda:0", kSeg1Base + kSegSize - 1024, 4096,
         makeIpcAttrJson(kSeg1Base, kSegSize, handle)},
    };

    for (const auto& tc : cases) {
        SCOPED_TRACE(tc.name);
        auto buf = makeBuffer(tc.addr, tc.len, tc.loc);
        buf.transport_attrs[TransportType::NVLINK] = tc.attr;
        ASSERT_TRUE(publish(*metadata_, {buf}).ok());
        uint64_t dest = tc.addr;
        EXPECT_TRUE(relocate(dest, 64).IsInvalidArgument());
        EXPECT_EQ(dest, tc.addr);
    }
    EXPECT_EQ(mockCuda().open_handle_calls, 0u);

    auto valid = makeBuffer(kAddr, kLen);
    valid.transport_attrs[TransportType::NVLINK] =
        makeIpcAttrJson(kSeg1Base, kSegSize, handle);
    ASSERT_TRUE(publish(*metadata_, {valid}).ok());
    mockCuda().next_open_error = cudaErrorInvalidResourceHandle;
    uint64_t dest = kAddr;
    EXPECT_FALSE(relocate(dest, 64).ok());
    EXPECT_EQ(mappings(), 0u);
}

TEST_F(NVLinkIpcAttrTest, RemoveRefCountsAfterFreeAndUninstallInvalidates) {
    const auto h1 = makeHandle(0xB1);
    const auto h2 = makeHandle(0xB2);
    mockCuda().segments.push_back({kSeg1Base, kSegSize, h1, false, false});

    MemoryOptions opts;
    auto first = makeBuffer(kSeg1Base + 4096, 64 * 1024);
    auto second = makeBuffer(kSeg1Base + 1024 * 1024, 64 * 1024);
    ASSERT_TRUE(transport_.addMemoryBuffer(first, opts).ok());
    ASSERT_TRUE(transport_.addMemoryBuffer(second, opts).ok());
    EXPECT_EQ(mockCuda().get_handle_calls, 1u);

    first.shm_path = "/other_transport";
    ASSERT_TRUE(transport_.removeMemoryBuffer(first).ok());
    EXPECT_EQ(first.transport_attrs.count(TransportType::NVLINK), 0u);
    EXPECT_EQ(std::count(first.transports.begin(), first.transports.end(),
                         TransportType::NVLINK),
              0);
    EXPECT_EQ(first.shm_path, "/other_transport");
    ASSERT_TRUE(transport_.removeMemoryBuffer(first).ok());

    auto cpu = makeBuffer(0x80000000ULL, 4096, "cpu:0");
    ASSERT_TRUE(transport_.addMemoryBuffer(cpu, opts).ok());
    ASSERT_TRUE(transport_.removeMemoryBuffer(cpu).ok());
    EXPECT_EQ(std::count(cpu.transports.begin(), cpu.transports.end(),
                         TransportType::NVLINK),
              0);

    auto third = makeBuffer(kSeg1Base + 512 * 1024, 32 * 1024);
    ASSERT_TRUE(transport_.addMemoryBuffer(third, opts).ok());
    EXPECT_EQ(mockCuda().get_handle_calls, 1u);
    ASSERT_TRUE(transport_.removeMemoryBuffer(third).ok());

    mockCuda().segments[0].freed = true;
    const size_t addr_range_before = mockCuda().addr_range_calls;
    ASSERT_TRUE(transport_.removeMemoryBuffer(second).ok());
    EXPECT_EQ(mockCuda().addr_range_calls, addr_range_before);

    mockCuda().segments[0].freed = false;
    mockCuda().segments[0].handle = h2;
    auto fresh = makeBuffer(kSeg1Base + 4096, 64 * 1024);
    ASSERT_TRUE(transport_.addMemoryBuffer(fresh, opts).ok());
    EXPECT_EQ(mockCuda().get_handle_calls, 2u);
    EXPECT_EQ(json::parse(fresh.transport_attrs.at(TransportType::NVLINK))
                  .at("handle")
                  .get<std::string>(),
              serializeBinaryData(&h2, sizeof(cudaIpcMemHandle_t)));

    ASSERT_TRUE(publish(*metadata_, {fresh}).ok());
    uint64_t a0 = fresh.addr + 16;
    uint64_t a1 = fresh.addr + 16;
    ASSERT_TRUE(relocate(a0, 1024, 0).ok());
    ASSERT_TRUE(relocate(a1, 1024, 1).ok());
    const auto opened = mockCuda().opened_ptrs;
    ASSERT_EQ(opened.size(), 2u);

    ASSERT_TRUE(transport_.uninstall().ok());
    EXPECT_EQ(mockCuda().closed_ptrs, opened);
    EXPECT_EQ(mappings(), 0u);

    std::string name = "local_seg";
    ASSERT_TRUE(
        transport_.install(name, metadata_, nullptr, std::make_shared<Config>())
            .ok());
    uint64_t reopened = fresh.addr + 16;
    ASSERT_TRUE(relocate(reopened, 1024, 0).ok());
    EXPECT_NE(reopened, a0);
    auto after_reinstall = makeBuffer(kSeg1Base + 4096, 64 * 1024);
    ASSERT_TRUE(transport_.addMemoryBuffer(after_reinstall, opts).ok());
    EXPECT_EQ(mockCuda().get_handle_calls, 3u);
}

TEST_F(NVLinkIpcAttrTest,
       SameBaseReallocationAndUnregistrationInvalidateStaleMappings) {
    ASSERT_TRUE(
        publishIpc(*metadata_, kSeg1Base + 4096, kSeg1Base, kSegSize, 0xC1)
            .ok());

    const uint64_t off_v1 = kSeg1Base + 4096 + 128;
    uint64_t mapped_v1_dev0 = off_v1, hit_v1_dev0 = off_v1;
    ASSERT_TRUE(relocate(mapped_v1_dev0, 4096, 0).ok());
    ASSERT_TRUE(relocate(hit_v1_dev0, 4096, 0).ok());
    EXPECT_EQ(hit_v1_dev0, mapped_v1_dev0);
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);

    // Worker thread caches v1 on sibling device 1 across generations.
    StageGate gate;
    uint64_t mapped_v1_dev1 = 0, mapped_v2_dev1 = 0;
    Status worker_s1, worker_s2;
    std::thread worker([&] {
        mapped_v1_dev1 = off_v1;
        worker_s1 = relocate(mapped_v1_dev1, 4096, 1);
        gate.set(1);
        gate.wait(2);
        mapped_v2_dev1 = off_v1;
        worker_s2 = relocate(mapped_v2_dev1, 4096, 1);
    });

    gate.wait(1);
    EXPECT_TRUE(worker_s1.ok()) << worker_s1.ToString();
    EXPECT_NE(mapped_v1_dev1, mapped_v1_dev0);
    EXPECT_EQ(mockCuda().open_handle_calls, 2u);
    EXPECT_EQ(mappings(), 1u);
    EXPECT_EQ(devMappings(), 2u);

    // Same-base reallocation supersedes both dev0 and dev1 mappings of h1.
    EXPECT_TRUE(
        publishIpc(*metadata_, kSeg1Base + 4096, kSeg1Base, kSegSize, 0xC2)
            .ok());
    uint64_t mapped_v2_dev0 = off_v1;
    EXPECT_TRUE(relocate(mapped_v2_dev0, 4096, 0).ok());
    EXPECT_NE(mapped_v2_dev0, mapped_v1_dev0);
    EXPECT_EQ(mockCuda().open_handle_calls, 3u);
    EXPECT_EQ(mappings(), 1u);
    EXPECT_EQ(devMappings(), 1u);

    gate.set(2);
    worker.join();
    ASSERT_TRUE(worker_s2.ok()) << worker_s2.ToString();
    EXPECT_NE(mapped_v2_dev1, mapped_v1_dev1);
    EXPECT_NE(mapped_v2_dev1, mapped_v2_dev0);
    EXPECT_EQ(mockCuda().open_handle_calls, 4u);
    EXPECT_EQ(mappings(), 1u);
    EXPECT_EQ(devMappings(), 2u);

    // Resized overlapping reallocation at shifted_base retires v2 on all devs.
    const uint64_t shifted_base = kSeg1Base + 512 * 1024;
    const uint64_t off_v3 = kSeg1Base + 1024 * 1024 + 256;
    ASSERT_TRUE(publishIpc(*metadata_, kSeg1Base + 1024 * 1024, shifted_base,
                           2 * kSegSize, 0xC3)
                    .ok());
    uint64_t mapped_v3 = off_v3;
    ASSERT_TRUE(relocate(mapped_v3, 4096, 0).ok());
    EXPECT_NE(mapped_v3, mapped_v2_dev0);
    EXPECT_EQ(mapped_v3,
              mockCuda().last_mapped_by_dev.at(0) + (off_v3 - shifted_base));
    EXPECT_EQ(mockCuda().open_handle_calls, 5u);
    EXPECT_EQ(mappings(), 1u);
    EXPECT_EQ(devMappings(), 1u);

    // Idle thread caches cannot keep retired allocations alive.
    EXPECT_EQ(mockCuda().closed_ptrs.size(), 4u);
    ASSERT_TRUE(publish(*metadata_, {}).ok());
    uint64_t unreg_addr = off_v3;
    EXPECT_TRUE(relocate(unreg_addr, 4096, 0).IsNeedsRefreshCache());

    const auto opened = mockCuda().opened_ptrs;
    ASSERT_EQ(opened.size(), 5u);
    EXPECT_EQ(mockCuda().closed_ptrs, opened);
    EXPECT_EQ(mappings(), 0u);
    ASSERT_TRUE(transport_.uninstall().ok());
    EXPECT_EQ(mockCuda().closed_ptrs, opened);
    EXPECT_EQ(mappings(), 0u);
}

TEST_F(NVLinkIpcAttrTest,
       RemotePeerReallocationConvergesAcrossStaleThreadCaches) {
    auto peer_meta = std::make_shared<ControlService>("p2p", "", nullptr);
    uint16_t peer_port = 0;
    ASSERT_TRUE(peer_meta->start(peer_port, false, 1).ok());
    ASSERT_TRUE(
        publishIpc(*peer_meta, kSeg1Base + 4096, kSeg1Base, kSegSize, 0xD1)
            .ok());

    SegmentID peer_id = 0;
    ASSERT_TRUE(
        metadata_->segmentManager()
            .openRemote(peer_id, "127.0.0.1:" + std::to_string(peer_port))
            .ok());

    const uint64_t off = kSeg1Base + 4096 + 64;
    uint64_t main_v1 = off;
    ASSERT_TRUE(relocate(main_v1, 4096, 0, peer_id).ok());
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);

    StageGate gate;
    uint64_t worker_v1 = 0, worker_v2 = 0;
    Status worker_s1, worker_s2, worker_s3;
    std::thread worker([&] {
        worker_v1 = off;
        worker_s1 = relocate(worker_v1, 4096, 0, peer_id);
        gate.set(1);
        gate.wait(2);
        worker_v2 = off;
        worker_s2 = relocate(worker_v2, 4096, 0, peer_id);
        gate.set(3);
        gate.wait(4);
        uint64_t a3 = off;
        worker_s3 = relocate(a3, 4096, 0, peer_id);
    });

    gate.wait(1);
    EXPECT_TRUE(worker_s1.ok()) << worker_s1.ToString();
    EXPECT_EQ(worker_v1, main_v1);
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);

    // Only main thread refreshes SegmentManager cache; worker still holds v1.
    EXPECT_TRUE(
        publishIpc(*peer_meta, kSeg1Base + 4096, kSeg1Base, kSegSize, 0xD2)
            .ok());
    EXPECT_TRUE(metadata_->segmentManager().invalidateRemote(peer_id).ok());
    uint64_t main_v2 = off;
    EXPECT_TRUE(relocate(main_v2, 4096, 0, peer_id).ok());
    EXPECT_NE(main_v2, main_v1);
    EXPECT_EQ(mockCuda().open_handle_calls, 2u);

    // Worker must discard both its mapping and its cached h1 descriptor.
    gate.set(2);
    gate.wait(3);
    EXPECT_TRUE(worker_s2.ok()) << worker_s2.ToString();
    EXPECT_EQ(worker_v2, main_v2);
    EXPECT_EQ(mockCuda().open_handle_calls, 2u);

    EXPECT_TRUE(publish(*peer_meta, {}).ok());
    EXPECT_TRUE(metadata_->segmentManager().invalidateRemote(peer_id).ok());
    uint64_t removed = off;
    EXPECT_TRUE(relocate(removed, 4096, 0, peer_id).IsInvalidEntry());
    EXPECT_EQ(mappings(peer_id), 0u);
    gate.set(4);
    worker.join();
    EXPECT_TRUE(worker_s3.IsInvalidEntry()) << worker_s3.ToString();

    const auto opened = mockCuda().opened_ptrs;
    ASSERT_EQ(opened.size(), 2u);
    ASSERT_TRUE(transport_.uninstall().ok());
    EXPECT_EQ(mockCuda().closed_ptrs, opened);
}

TEST_F(NVLinkIpcAttrTest, LegacyPeerRemovesOnlyOneSharedSubrange) {
    ControlService peer("p2p", "", nullptr);
    uint16_t port = 0;
    ASSERT_TRUE(peer.start(port, false, 1).ok());
    auto first = makeBuffer(kSeg1Base, 4096);
    auto second = makeBuffer(kSeg1Base + 8192, 4096);
    first.transport_attrs[NVLINK] = second.transport_attrs[NVLINK] =
        makeIpcAttrJson(kSeg1Base, kSegSize, makeHandle(42));
    ASSERT_TRUE(publish(peer, {first, second}).ok());
    SegmentID id = 0;
    ASSERT_TRUE(metadata_->segmentManager()
                    .openRemote(id, "127.0.0.1:" + std::to_string(port))
                    .ok());
    uint64_t addr = first.addr;
    ASSERT_TRUE(relocate(addr, 4096, 0, id).ok());
    ASSERT_TRUE(publish(peer, {second}).ok());
    auto status = std::async(std::launch::async, [&] {
                      uint64_t survivor = second.addr;
                      return relocate(survivor, 4096, 0, id);
                  }).get();
    ASSERT_TRUE(status.ok()) << status.ToString();
    addr = first.addr;
    EXPECT_TRUE(relocate(addr, 4096, 0, id).IsInvalidEntry());
    EXPECT_EQ(mockCuda().open_handle_calls, 1u);
    EXPECT_TRUE(mockCuda().closed_ptrs.empty());
}

TEST_F(NVLinkIpcAttrTest, ConcurrentReadersShareOneMappingPerPublication) {
    constexpr int readers = 6;
    constexpr int rounds = 32;
    StageGate start, done[readers];
    std::vector<std::thread> workers;
    std::vector<uint64_t> results(readers);
    for (int i = 0; i < readers; ++i) {
        workers.emplace_back([&, i] {
            for (int round = 0; round < rounds; ++round) {
                start.wait(round + 1);
                uint64_t addr = kSeg1Base;
                EXPECT_TRUE(relocate(addr, 4096).ok());
                results[i] = addr;
                done[i].set(round + 1);
            }
        });
    }
    uint64_t previous = 0;
    for (int round = 0; round < rounds; ++round) {
        EXPECT_TRUE(
            publishIpc(*metadata_, kSeg1Base, kSeg1Base, kSegSize, round).ok());
        start.set(round + 1);
        for (auto& gate : done) gate.wait(round + 1);
        for (auto addr : results) EXPECT_EQ(addr, results.front());
        EXPECT_NE(previous, results.front());
        previous = results.front();
        EXPECT_EQ(mockCuda().open_handle_calls, round + 1u);
        EXPECT_EQ(mockCuda().closed_ptrs.size(), static_cast<size_t>(round));
    }
    for (auto& worker : workers) worker.join();
}

TEST_F(NVLinkIpcAttrTest, OnlyOutstandingTasksKeepRetiredIpcMappingsAlive) {
    ASSERT_TRUE(publishIpc(*metadata_, kSeg1Base, kSeg1Base, kSegSize, 1).ok());
    uint64_t warm = kSeg1Base;
    ASSERT_TRUE(relocate(warm, 4096, 1).ok());
    NVLinkTask first{}, second{};
    for (auto* task : {&first, &second}) {
        uint64_t addr = kSeg1Base;
        ASSERT_TRUE(
            NVLinkTransportTestPeer::relocateOnDevice(
                transport_, addr, 4096, LOCAL_SEGMENT_ID, 1, &task->mapping)
                .ok());
        EXPECT_EQ(addr, warm);
    }
    for (int tag = 2; tag <= 64; ++tag) {
        ASSERT_TRUE(
            publishIpc(*metadata_, kSeg1Base, kSeg1Base, kSegSize, tag).ok());
        uint64_t addr = kSeg1Base;
        ASSERT_TRUE(relocate(addr, 4096, 1).ok());
        EXPECT_EQ(mockCuda().open_handle_calls - mockCuda().closed_ptrs.size(),
                  2u);
    }
    auto old = reinterpret_cast<void*>(warm);
    first.mapping.reset();
    EXPECT_FALSE(mockCuda().closed_ptrs.count(old));
    second.mapping.reset();
    EXPECT_TRUE(mockCuda().closed_ptrs.count(old));
    EXPECT_EQ(mockCuda().current_device, 0);
}

TEST_F(NVLinkIpcAttrTest, FailedUninstallDoesNotCloseSuccessfulEntriesTwice) {
    ASSERT_TRUE(publishIpc(*metadata_, kSeg1Base, kSeg1Base, kSegSize, 1).ok());
    for (int dev : {0, 1}) {
        uint64_t addr = kSeg1Base;
        ASSERT_TRUE(relocate(addr, 4096, dev).ok());
    }
    mockCuda().fail_close_on = 2;
    EXPECT_FALSE(transport_.uninstall().ok());
    EXPECT_EQ(mockCuda().closed_ptrs.size(), 1u);
    ASSERT_TRUE(transport_.uninstall().ok());
    EXPECT_EQ(mockCuda().closed_ptrs, mockCuda().opened_ptrs);
    EXPECT_EQ(mockCuda().close_calls, 3u);
}

TEST_F(NVLinkIpcAttrTest, StaleRemoteVmmSnapshotCannotReplaceFreshMapping) {
    ControlService peer("p2p", "", nullptr);
    uint16_t port = 0;
    ASSERT_TRUE(peer.start(port, false, 1).ok());
    SegmentID id = 0;
    ASSERT_TRUE(metadata_->segmentManager()
                    .openRemote(id, "127.0.0.1:" + std::to_string(port))
                    .ok());
    auto publish_fd = [&](int fd) {
        auto buf = makeBuffer(kSeg1Base, kSegSize);
        buf.transport_attrs[NVLINK] =
            std::to_string(getpid()) + "-" + std::to_string(fd);
        return publish(peer, {buf});
    };
    int fds[2];
    ASSERT_EQ(pipe(fds), 0);
    EXPECT_TRUE(publish_fd(fds[0]).ok());
    uint64_t stale = kSeg1Base;
    EXPECT_TRUE(relocate(stale, 4096, 0, id).ok());
    EXPECT_TRUE(publish_fd(fds[1]).ok());
    uint64_t fresh = kSeg1Base;
    auto status = std::async(std::launch::async, [&] {
                      return relocate(fresh, 4096, 0, id);
                  }).get();
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_NE(stale, fresh);
    uint64_t again = kSeg1Base;
    EXPECT_TRUE(relocate(again, 4096, 0, id).ok());
    EXPECT_EQ(again, fresh);
    EXPECT_EQ(mockCuda().vmm_import_calls, 2u);
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 1u);
    close(fds[0]);
    close(fds[1]);
}

TEST_F(NVLinkIpcAttrTest, RecreatedPublisherDoesNotRepeatNvlinkVersion) {
    auto firstPublication = [] {
        ControlService publisher("p2p", "", nullptr);
        auto& manager = publisher.segmentManager();
        auto status = manager.updateLocal([](SegmentDesc& segment) {
            segment.name = "same-peer";
            segment.type = SegmentType::Memory;
            std::get<MemorySegmentDesc>(segment.detail)
                .transport_attrs.try_emplace(NVLINK);
            return Status::OK();
        });
        EXPECT_TRUE(status.ok());
        return manager.getLocal()->getMemory().transport_attrs.at(NVLINK);
    };
    const auto before = firstPublication();
    EXPECT_FALSE(before.empty());
    EXPECT_NE(before, firstPublication());
}

TEST_F(NVLinkIpcAttrTest, ReusedVmmFdRequiresFreshImportAfterPublication) {
    int fds[2];
    ASSERT_EQ(pipe(fds), 0);
    const auto handle = std::to_string(getpid()) + "-" + std::to_string(fds[0]);
    for (int i = 0; i < 2; ++i) {
        EXPECT_TRUE(publishVmm(handle).ok());
        uint64_t addr = kSeg1Base;
        EXPECT_TRUE(relocate(addr, 4096).ok());
    }
    EXPECT_EQ(mockCuda().vmm_import_calls, 2u);
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 1u);
    close(fds[0]);
    close(fds[1]);
}

TEST_F(NVLinkIpcAttrTest, VmmReallocationAndUnregistrationUpdateMappings) {
    struct PipeFds {
        int fds[2] = {-1, -1};
        ~PipeFds() {
            for (int fd : fds) {
                if (fd >= 0) close(fd);
            }
        }
    } pipe_guard;
    ASSERT_EQ(pipe(pipe_guard.fds), 0);
    const std::string h1 =
        std::to_string(getpid()) + "-" + std::to_string(pipe_guard.fds[0]);
    const std::string h2 =
        std::to_string(getpid()) + "-" + std::to_string(pipe_guard.fds[1]);

    ASSERT_TRUE(publishVmm(h1).ok());
    uint64_t addr1 = kSeg1Base + 128, addr1_hit = kSeg1Base + 128;
    ASSERT_TRUE(relocate(addr1, 4096, 0).ok());
    NVLinkTask task{};
    ASSERT_TRUE(
        NVLinkTransportTestPeer::relocateOnDevice(
            transport_, addr1_hit, 4096, LOCAL_SEGMENT_ID, 0, &task.mapping)
            .ok());
    EXPECT_EQ(addr1_hit, addr1);
    EXPECT_EQ(mockCuda().vmm_import_calls, 1u);
    EXPECT_EQ(mockCuda().vmm_map_calls, 1u);
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 0u);

    // Replace VMM handle at same base: TL cache must pick up new snapshot.
    ASSERT_TRUE(publishVmm(h2).ok());
    uint64_t addr2 = kSeg1Base + 128;
    ASSERT_TRUE(relocate(addr2, 4096, 0).ok());
    EXPECT_NE(addr2, addr1);
    EXPECT_EQ(mockCuda().vmm_import_calls, 2u);
    EXPECT_EQ(mockCuda().vmm_map_calls, 2u);
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 0u);

    task.mapping.reset();
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 1u);

    // Explicit unmap must defer release while another task owns the region.
    uint64_t hit = kSeg1Base + 128;
    ASSERT_TRUE(NVLinkTransportTestPeer::relocateOnDevice(
                    transport_, hit, 4096, LOCAL_SEGMENT_ID, 0, &task.mapping)
                    .ok());
    ASSERT_TRUE(transport_
                    .unmapRemoteMemory(LOCAL_SEGMENT_ID,
                                       reinterpret_cast<void*>(kSeg1Base))
                    .ok());
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 1u);

    task.mapping.reset();
    EXPECT_EQ(mockCuda().vmm_unmap_calls, 2u);
    uint64_t addr3 = kSeg1Base + 128;
    ASSERT_TRUE(relocate(addr3, 4096, 0).ok());
    EXPECT_NE(addr3, addr2);
    EXPECT_EQ(mockCuda().vmm_import_calls, 3u);
    EXPECT_EQ(mockCuda().vmm_map_calls, 3u);

    // Full unregistration rejects relocation instead of returning stale VMM
    // ptr.
    ASSERT_TRUE(publish(*metadata_, {}).ok());
    uint64_t unreg = kSeg1Base + 128;
    EXPECT_TRUE(relocate(unreg, 4096, 0).IsNeedsRefreshCache());

    EXPECT_EQ(mockCuda().vmm_unmap_calls, 3u);
    ASSERT_TRUE(transport_.uninstall().ok());
    EXPECT_EQ(mockCuda().vmm_unmap_calls, mockCuda().vmm_map_calls);
    EXPECT_EQ(mockCuda().vmm_free_calls, mockCuda().vmm_map_calls);
    EXPECT_EQ(mockCuda().release_vmm_calls, mockCuda().vmm_import_calls);
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
