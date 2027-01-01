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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/serialization.h"
#include "transport/cuda_copy_completion.h"
#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"

namespace {

thread_local int g_current_device = 0;
int g_open_calls = 0;
std::atomic<int> g_close_calls{0};
std::mutex g_close_mutex;
std::condition_variable g_closed;
int g_close_device = -1;
int g_fail_close_on_call = 0;
std::vector<int> g_open_devices;

uint64_t mappingFor(int handle_id, int device) {
    return 0x60000000ULL + static_cast<uint64_t>(handle_id) * 0x10000ULL +
           static_cast<uint64_t>(device) * 0x1000ULL;
}

}  // namespace

extern "C" {

cudaError_t __wrap_cudaGetDevice(int* device) {
    *device = g_current_device;
    return cudaSuccess;
}

cudaError_t __wrap_cudaSetDevice(int device) {
    g_current_device = device;
    return cudaSuccess;
}

cudaError_t __wrap_cudaIpcOpenMemHandle(void** address,
                                        cudaIpcMemHandle_t handle,
                                        unsigned int) {
    const int handle_id = static_cast<unsigned char>(handle.reserved[0]);
    ++g_open_calls;
    g_open_devices.push_back(g_current_device);
    *address = reinterpret_cast<void*>(mappingFor(handle_id, g_current_device));
    return cudaSuccess;
}

cudaError_t __wrap_cudaIpcCloseMemHandle(void*) {
    std::lock_guard guard(g_close_mutex);
    g_close_device = g_current_device;
    const int call = ++g_close_calls;
    g_closed.notify_all();
    if (g_fail_close_on_call == call) return cudaErrorUnknown;
    return cudaSuccess;
}

}  // extern "C"

namespace mooncake {
namespace {

constexpr Transport::SegmentID kRemoteSegment = 42;
constexpr uint64_t kRemoteBase = 0x800000;
constexpr uint64_t kRemoteOffset = 64;
constexpr size_t kRemoteLength = 0x1000;

class TestIntraNodeTransport : public IntraNodeNvlinkTransport {
   public:
    using IntraNodeNvlinkTransport::relocateSharedMemoryAddress;

    int relocate(uint64_t& address, size_t length, uint64_t target_id,
                 int source_device) {
        return relocateSharedMemoryAddress(address, length, target_id,
                                           source_device);
    }
};

class IntraNodeNvlinkRemapTest : public ::testing::Test {
   protected:
    void SetUp() override {
        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        transport_ = std::make_unique<TestIntraNodeTransport>();
        transport_->meta() = metadata_;
        g_current_device = 0;
        g_open_calls = 0;
        g_close_calls = 0;
        g_fail_close_on_call = 0;
        g_open_devices.clear();
    }

    void publish(int handle_id, size_t length = kRemoteLength) {
        cudaIpcMemHandle_t handle{};
        handle.reserved[0] = static_cast<char>(handle_id);
        auto remote = std::make_shared<TransferMetadata::SegmentDesc>();
        remote->name = "remote:1234";
        remote->protocol = "nvlink";
        TransferMetadata::BufferDesc buffer;
        buffer.name = "cuda:0";
        buffer.addr = kRemoteBase;
        buffer.length = length;
        buffer.shm_name = serializeBinaryData(&handle, sizeof(handle));
        remote->buffers.push_back(std::move(buffer));
        ASSERT_EQ(metadata_->addLocalSegment(kRemoteSegment, remote->name,
                                             std::move(remote)),
                  0);
    }

    uint64_t relocate(int device, size_t length = kRemoteLength - kRemoteOffset,
                      uint64_t offset = kRemoteOffset) {
        uint64_t address = kRemoteBase + offset;
        EXPECT_EQ(transport_->relocate(address, length, kRemoteSegment, device),
                  0);
        return address;
    }

    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<TestIntraNodeTransport> transport_;
};

TEST_F(IntraNodeNvlinkRemapTest, MappingsAreOpenedAndCachedPerSourceDevice) {
    publish(1);
    EXPECT_EQ(relocate(0), mappingFor(1, 0) + kRemoteOffset);
    EXPECT_EQ(relocate(1), mappingFor(1, 1) + kRemoteOffset);
    EXPECT_EQ(relocate(0), mappingFor(1, 0) + kRemoteOffset);
    EXPECT_EQ(g_open_calls, 2);
    EXPECT_EQ(g_open_devices, std::vector<int>({0, 1}));
}

TEST_F(IntraNodeNvlinkRemapTest, SameBaseNewHandleOrLengthIsReimported) {
    publish(1);
    EXPECT_EQ(relocate(0), mappingFor(1, 0) + kRemoteOffset);
    publish(2);
    EXPECT_EQ(relocate(0), mappingFor(2, 0) + kRemoteOffset);
    EXPECT_EQ(g_open_calls, 2);

    publish(2, 2 * kRemoteLength);
    EXPECT_EQ(relocate(0, kRemoteOffset, kRemoteLength + kRemoteOffset),
              mappingFor(2, 0) + kRemoteLength + kRemoteOffset);
    EXPECT_EQ(g_open_calls, 3);
}

TEST_F(IntraNodeNvlinkRemapTest, QuiescentResetReleasesActiveAndRetired) {
    publish(1);
    EXPECT_EQ(relocate(0), mappingFor(1, 0) + kRemoteOffset);
    publish(2);
    EXPECT_EQ(relocate(0), mappingFor(2, 0) + kRemoteOffset);
    EXPECT_EQ(g_close_calls.load(), 0)
        << "replacement must not synchronously unmap";

    ASSERT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(g_close_calls.load(), 2);
    EXPECT_EQ(relocate(0), mappingFor(2, 0) + kRemoteOffset);
    EXPECT_EQ(g_open_calls, 3);
}

TEST_F(IntraNodeNvlinkRemapTest, IdleMappingClosesOnOpeningDeviceAndReopens) {
    const char* old = std::getenv("MC_NVLINK_REMAP_IDLE_SEC");
    const std::string saved = old ? old : "";
    const bool had_value = old != nullptr;
    ASSERT_EQ(setenv("MC_NVLINK_REMAP_IDLE_SEC", "1", 1), 0);
    transport_ = std::make_unique<TestIntraNodeTransport>();
    if (had_value)
        setenv("MC_NVLINK_REMAP_IDLE_SEC", saved.c_str(), 1);
    else
        unsetenv("MC_NVLINK_REMAP_IDLE_SEC");
    transport_->meta() = metadata_;
    publish(1);
    EXPECT_EQ(relocate(1), mappingFor(1, 1) + kRemoteOffset);
    {
        std::unique_lock lock(g_close_mutex);
        ASSERT_TRUE(g_closed.wait_for(lock, std::chrono::seconds(5), [] {
            return g_close_calls.load() == 1;
        }));
        EXPECT_EQ(g_close_device, 1);
    }
    EXPECT_EQ(relocate(1), mappingFor(1, 1) + kRemoteOffset);
    EXPECT_EQ(g_open_calls, 2);
}

TEST_F(IntraNodeNvlinkRemapTest, PinSurvivesReplacementUntilSliceCleanup) {
    publish(1);
    uint64_t address = kRemoteBase;
    Transport::Slice slice{};
    slice.status = Transport::Slice::PENDING;
    ASSERT_EQ(transport_->relocateSharedMemoryAddress(
                  address, 64, kRemoteSegment, 1, &slice),
              0);
    ASSERT_NE(slice.cleanup_callback, nullptr);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(g_close_calls.load(), 0);
    publish(2);
    EXPECT_EQ(relocate(1), mappingFor(2, 1) + kRemoteOffset);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(g_close_calls.load(), 1);
    slice.invokeCleanupOnce();
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(g_close_calls.load(), 2);
    EXPECT_EQ(g_current_device, 0);
}

TEST_F(IntraNodeNvlinkRemapTest, EarlyCleanupReleasesCompletionAndMappingOnce) {
    publish(1);
    uint64_t address = kRemoteBase;
    Transport::Slice slice{};
    cuda_completion::init(&slice);
    ASSERT_EQ(transport_->relocateSharedMemoryAddress(
                  address, 64, kRemoteSegment, 1, &slice),
              0);
    // A sibling already observed completion. Keep its reference for inspection.
    cuda_completion::Completion completion{nullptr, 1, nullptr, {2}};
    completion.state.store(cuda_completion::Completion::State::Succeeded);
    slice.local.cuda_event = &completion;
    slice.status = Transport::Slice::POSTED;
    slice.invokeCleanupOnce();
    slice.invokeCleanupOnce();
    EXPECT_EQ(completion.refs.load(), 1u);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(g_close_calls.load(), 1);
}

TEST_F(IntraNodeNvlinkRemapTest, PartialResetDoesNotDoubleCloseOnRetry) {
    publish(1);
    EXPECT_EQ(relocate(0), mappingFor(1, 0) + kRemoteOffset);
    EXPECT_EQ(relocate(1), mappingFor(1, 1) + kRemoteOffset);

    // Whichever device is visited second fails. The first successful close
    // must be erased immediately rather than retained for the retry.
    g_fail_close_on_call = 2;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(g_close_calls.load(), 2);

    g_fail_close_on_call = 0;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(g_close_calls.load(), 3);
    EXPECT_EQ(relocate(0), mappingFor(1, 0) + kRemoteOffset);
    EXPECT_EQ(relocate(1), mappingFor(1, 1) + kRemoteOffset);
    EXPECT_EQ(g_open_calls, 4);
}

TEST_F(IntraNodeNvlinkRemapTest, UnknownSegmentIsRejected) {
    uint64_t address = kRemoteBase;
    EXPECT_EQ(transport_->relocate(address, kRemoteLength, kRemoteSegment, 0),
              ERR_INVALID_ARGUMENT);
    EXPECT_EQ(g_open_calls, 0);
}

}  // namespace
}  // namespace mooncake
