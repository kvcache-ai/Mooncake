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

// Regression test for classic NvlinkTransport submission atomicity: when a
// later request's destination cannot be relocated, no earlier task may keep a
// pending slice, otherwise MultiTransport::freeBatchID defers the batch
// forever. The CUDA calls on the submit path are wrapped at link time, and IPC
// opens and batch copies go through a fake policy, so the test runs without a
// GPU.

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/serialization.h"
#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transport/nvlink_transport/nvlink_transport.h"

// Set by a test to make the caller-sync cudaEventSynchronize fail.
static cudaError_t g_event_sync_result = cudaSuccess;
static int g_current_device = 0;
static int g_source_device = 0;

extern "C" {

cudaError_t __wrap_cudaGetDevice(int* device) {
    *device = g_current_device;
    return cudaSuccess;
}

cudaError_t __wrap_cudaSetDevice(int device) {
    g_current_device = device;
    return cudaSuccess;
}

cudaError_t __wrap_cudaPointerGetAttributes(cudaPointerAttributes* attr,
                                            const void*) {
    attr->type = cudaMemoryTypeDevice;
    attr->device = g_source_device;
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventCreateWithFlags(cudaEvent_t* event, unsigned int) {
    *event = reinterpret_cast<cudaEvent_t>(1);
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventRecord(cudaEvent_t, cudaStream_t) {
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventSynchronize(cudaEvent_t) {
    return g_event_sync_result;
}

cudaError_t __wrap_cudaEventDestroy(cudaEvent_t) { return cudaSuccess; }

cudaError_t __wrap_cudaStreamCreateWithFlags(cudaStream_t* stream,
                                             unsigned int) {
    *stream = reinterpret_cast<cudaStream_t>(1);
    return cudaSuccess;
}

cudaError_t __wrap_cudaStreamDestroy(cudaStream_t) { return cudaSuccess; }

cudaError_t __wrap_cudaStreamQuery(cudaStream_t) { return cudaSuccess; }

}  // extern "C"

namespace mooncake {
namespace {

using TransferRequest = Transport::TransferRequest;
using TransferStatus = Transport::TransferStatus;
using TransferStatusEnum = Transport::TransferStatusEnum;
using TransferTask = Transport::TransferTask;

constexpr Transport::SegmentID kRemoteSegment = 42;
constexpr Transport::SegmentID kUnknownSegment = 43;
constexpr uint64_t kOpenableAddress = 0x800000;
constexpr uint64_t kFailingAddress = 0x900000;
constexpr size_t kRemoteLength = 0x1000;
constexpr uint64_t kMappedAddress = 0x40000000;
constexpr uint64_t kRemoteOffset = 64;

// Opens the IPC handle of the "openable" buffer and fails every other one.
// Batch copies are accepted without touching memory and their destinations
// are recorded.
class FakeIpcPolicy : public GpuIpcTransportPolicy {
   public:
    const char* protocol() const override { return "nvlink"; }
    const char* displayName() const override { return "FakeNvlink"; }

    int selectStreamDevice(const void*, const void*,
                           const void*) const override {
        return 0;
    }

    cudaError_t openIpcMemHandle(void** address, cudaIpcMemHandle_t handle,
                                 const std::string& location,
                                 int& opened_device) const override {
        ++open_calls;
        opened_devices.push_back(g_current_device);
        if (location != "openable") return cudaErrorPeerAccessUnsupported;
        const unsigned int handle_id =
            static_cast<unsigned char>(handle.reserved[0]);
        if (handle_id == 0) {
            *address = reinterpret_cast<void*>(kMappedAddress);
        } else {
            *address = reinterpret_cast<void*>(
                0x50000000ULL + handle_id * 0x10000ULL +
                static_cast<uint64_t>(g_current_device) * 0x1000ULL);
        }
        opened_device = 0;
        return cudaSuccess;
    }

    cudaError_t closeIpcMemHandle(void*, int) const override {
        ++close_calls;
        if (fail_close_on_call == close_calls) return cudaErrorUnknown;
        return cudaSuccess;
    }

    bool submitBatchCopies(const std::vector<void*>&,
                           const std::vector<void*>& dsts,
                           const std::vector<size_t>&, cudaStream_t,
                           size_t& fail_index) const override {
        copied_dsts.insert(copied_dsts.end(), dsts.begin(), dsts.end());
        fail_index = dsts.size();
        return true;
    }

    mutable int open_calls = 0;
    mutable int close_calls = 0;
    mutable int fail_close_on_call = 0;
    mutable std::vector<int> opened_devices;
    mutable std::vector<void*> copied_dsts;
};

class TestNvlinkTransport : public NvlinkTransport {
   public:
    explicit TestNvlinkTransport(std::shared_ptr<GpuIpcTransportPolicy> policy)
        : NvlinkTransport(std::move(policy), /*use_fabric_mem=*/false) {}

    int relocate(uint64_t& address, size_t length,
                 Transport::SegmentID target_id, int source_device) {
        return relocateSharedMemoryAddress(address, length, target_id,
                                           source_device);
    }
};

TransferMetadata::BufferDesc ipcBuffer(const std::string& name, uint64_t addr,
                                       int handle_id = 0,
                                       size_t length = kRemoteLength) {
    cudaIpcMemHandle_t handle{};
    handle.reserved[0] = static_cast<char>(handle_id);
    TransferMetadata::BufferDesc buffer;
    buffer.name = name;
    buffer.addr = addr;
    buffer.length = length;
    buffer.shm_name = serializeBinaryData(&handle, sizeof(handle));
    return buffer;
}

uint64_t handleMapping(int handle_id, int device) {
    return 0x50000000ULL + static_cast<uint64_t>(handle_id) * 0x10000ULL +
           static_cast<uint64_t>(device) * 0x1000ULL;
}

class NvlinkSubmitAtomicityTest : public ::testing::Test {
   protected:
    void SetUp() override {
        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        auto remote = std::make_shared<TransferMetadata::SegmentDesc>();
        remote->name = "remote:1234";
        remote->protocol = "nvlink";
        remote->buffers.push_back(ipcBuffer("openable", kOpenableAddress));
        remote->buffers.push_back(ipcBuffer("failing", kFailingAddress));
        ASSERT_EQ(metadata_->addLocalSegment(kRemoteSegment, remote->name,
                                             std::move(remote)),
                  0);
        policy_ = std::make_shared<FakeIpcPolicy>();
        transport_ = std::make_unique<TestNvlinkTransport>(policy_);
        transport_->meta() = metadata_;
        batches_ = std::make_unique<MultiTransport>(metadata_, server_name_);
        g_current_device = 0;
        g_source_device = 0;
        policy_->close_calls = 0;
        policy_->fail_close_on_call = 0;
    }

    void TearDown() override { g_event_sync_result = cudaSuccess; }

    void publishRemoteBuffer(int handle_id, size_t length = kRemoteLength) {
        auto remote = std::make_shared<TransferMetadata::SegmentDesc>();
        remote->name = "remote:1234";
        remote->protocol = "nvlink";
        remote->buffers.push_back(
            ipcBuffer("openable", kOpenableAddress, handle_id, length));
        ASSERT_EQ(metadata_->addLocalSegment(kRemoteSegment, remote->name,
                                             std::move(remote)),
                  0);
    }

    static TransferRequest localRequest(uint64_t target_offset = 0x200000) {
        TransferRequest request;
        request.opcode = TransferRequest::WRITE;
        request.source = reinterpret_cast<void*>(0x100000);
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = target_offset;
        request.length = 256;
        return request;
    }

    static TransferRequest remoteRequest(
        uint64_t buffer_addr, Transport::SegmentID segment = kRemoteSegment) {
        auto request = localRequest();
        request.target_id = segment;
        request.target_offset = buffer_addr + kRemoteOffset;
        return request;
    }

    // A local request, a remote request whose IPC open succeeds, then one
    // whose IPC open fails: the failure comes after two resolvable tasks.
    static std::vector<TransferRequest> requestsWithLateFailure() {
        return {localRequest(), remoteRequest(kOpenableAddress),
                remoteRequest(kFailingAddress)};
    }

    // Every destination resolves; the remote one maps into the fake IPC range.
    static std::vector<TransferRequest> resolvableRequests() {
        return {localRequest(0x200000), remoteRequest(kOpenableAddress),
                localRequest(0x300000)};
    }

    static std::vector<void*> expectedDestinations() {
        return {reinterpret_cast<void*>(0x200000),
                reinterpret_cast<void*>(kMappedAddress + kRemoteOffset),
                reinterpret_cast<void*>(0x300000)};
    }

    std::vector<TransferTask*> prepareTasks(
        Transport::BatchID batch_id, std::vector<TransferRequest>& requests) {
        auto& batch = Transport::toBatchDesc(batch_id);
        batch.task_list.resize(requests.size());
        std::vector<TransferTask*> tasks;
        for (size_t i = 0; i < requests.size(); ++i) {
            batch.task_list[i].batch_id = batch_id;
            batch.task_list[i].request = &requests[i];
            // As MultiTransport::submitTransfer does, so status polling goes
            // through NvlinkTransport::getTransferStatus.
            batch.task_list[i].transport_ = transport_.get();
            tasks.push_back(&batch.task_list[i]);
        }
        return tasks;
    }

    // Each task must read FAILED through MultiTransport, not as an empty task
    // that looks COMPLETED with zero bytes, and the batch must free.
    void expectEveryTaskFailed(Transport::BatchID batch_id,
                               const std::vector<TransferTask*>& tasks) {
        for (size_t i = 0; i < tasks.size(); ++i) {
            SCOPED_TRACE("task " + std::to_string(i));
            ASSERT_EQ(tasks[i]->slice_list.size(), 1u);
            EXPECT_EQ(tasks[i]->failed_slice_count, 1u);
            TransferStatus task_status;
            ASSERT_TRUE(
                batches_->getTransferStatus(batch_id, i, task_status).ok());
            EXPECT_EQ(task_status.s, TransferStatusEnum::FAILED);
            EXPECT_EQ(task_status.transferred_bytes, 0u);
        }
        EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
    }

    void expectOneSlicePerTask(Transport::BatchID batch_id,
                               const std::vector<TransferTask*>& tasks) {
        const auto expected = expectedDestinations();
        ASSERT_EQ(tasks.size(), expected.size());
        EXPECT_EQ(policy_->copied_dsts, expected);
        for (size_t i = 0; i < tasks.size(); ++i) {
            SCOPED_TRACE("task " + std::to_string(i));
            ASSERT_EQ(tasks[i]->slice_list.size(), 1u);
            EXPECT_EQ(tasks[i]->slice_list[0]->local.dest_addr, expected[i]);
            TransferStatus status;
            ASSERT_TRUE(
                transport_->getTransferStatus(batch_id, i, status).ok());
            EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        }
        EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
    }

    std::shared_ptr<TransferMetadata> metadata_;
    std::shared_ptr<FakeIpcPolicy> policy_;
    std::unique_ptr<TestNvlinkTransport> transport_;
    std::string server_name_{"unit-test:1234"};
    std::unique_ptr<MultiTransport> batches_;
};

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferRejectsWholeRequestGroupBeforeAddingTasks) {
    const auto requests = requestsWithLateFailure();
    auto batch_id = batches_->allocateBatchID(requests.size());

    auto status = transport_->submitTransfer(batch_id, requests);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(policy_->open_calls, 2);
    EXPECT_TRUE(policy_->copied_dsts.empty());
    // The rejected group leaves no task behind, so it neither leaks the
    // batch nor uses up its capacity: a full-size retry still fits.
    EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
    const std::vector<TransferRequest> retry = {localRequest(), localRequest(),
                                                localRequest()};
    EXPECT_TRUE(transport_->submitTransfer(batch_id, retry).ok());
    EXPECT_EQ(Transport::toBatchDesc(batch_id).task_list.size(), retry.size());
    for (size_t i = 0; i < retry.size(); ++i) {
        TransferStatus task_status;
        ASSERT_TRUE(
            transport_->getTransferStatus(batch_id, i, task_status).ok());
    }
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferTaskFailsWholeTaskGroupBeforeCopying) {
    auto requests = requestsWithLateFailure();
    auto batch_id = batches_->allocateBatchID(requests.size());
    auto tasks = prepareTasks(batch_id, requests);

    auto status = transport_->submitTransferTask(tasks);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(policy_->open_calls, 2);
    EXPECT_TRUE(policy_->copied_dsts.empty());
    expectEveryTaskFailed(batch_id, tasks);
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferTaskFailsWholeTaskGroupWhenCallerSyncFails) {
    auto requests = resolvableRequests();
    auto batch_id = batches_->allocateBatchID(requests.size());
    auto tasks = prepareTasks(batch_id, requests);
    g_event_sync_result = cudaErrorUnknown;

    EXPECT_FALSE(transport_->submitTransferTask(tasks).ok());
    EXPECT_EQ(policy_->open_calls, 0);
    EXPECT_TRUE(policy_->copied_dsts.empty());
    expectEveryTaskFailed(batch_id, tasks);
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferRejectionKeepsEarlierTasksAndCapacity) {
    const std::vector<TransferRequest> first = {localRequest()};
    const auto rejected = std::vector<TransferRequest>{
        localRequest(), remoteRequest(kFailingAddress)};
    auto batch_id = batches_->allocateBatchID(first.size() + rejected.size());
    ASSERT_TRUE(transport_->submitTransfer(batch_id, first).ok());

    EXPECT_FALSE(transport_->submitTransfer(batch_id, rejected).ok());

    // The earlier task is untouched and the rejected pair's room is still
    // free: a retry of the same size fits, and every task completes.
    auto& batch = Transport::toBatchDesc(batch_id);
    ASSERT_EQ(batch.task_list.size(), 1u);
    ASSERT_EQ(batch.task_list[0].slice_list.size(), 1u);
    EXPECT_EQ(batch.task_list[0].slice_list[0]->local.dest_addr,
              reinterpret_cast<void*>(0x200000));
    const std::vector<TransferRequest> retry = {localRequest(0x300000),
                                                localRequest(0x400000)};
    ASSERT_TRUE(transport_->submitTransfer(batch_id, retry).ok());
    ASSERT_EQ(batch.task_list.size(), 3u);
    for (size_t i = 0; i < batch.task_list.size(); ++i) {
        SCOPED_TRACE("task " + std::to_string(i));
        TransferStatus task_status;
        ASSERT_TRUE(
            transport_->getTransferStatus(batch_id, i, task_status).ok());
        EXPECT_EQ(task_status.s, TransferStatusEnum::COMPLETED);
    }
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest, UnknownTargetSegmentIsRejected) {
    auto requests = std::vector<TransferRequest>{
        localRequest(), remoteRequest(kOpenableAddress, kUnknownSegment)};
    auto batch_id = batches_->allocateBatchID(requests.size());
    auto tasks = prepareTasks(batch_id, requests);

    EXPECT_FALSE(transport_->submitTransferTask(tasks).ok());
    EXPECT_EQ(policy_->open_calls, 0);
    for (auto* task : tasks) EXPECT_EQ(task->failed_slice_count, 1u);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferPairsEachTaskWithItsResolvedTarget) {
    const auto requests = resolvableRequests();
    auto batch_id = batches_->allocateBatchID(requests.size());

    ASSERT_TRUE(transport_->submitTransfer(batch_id, requests).ok());

    std::vector<TransferTask*> tasks;
    for (auto& task : Transport::toBatchDesc(batch_id).task_list)
        tasks.push_back(&task);
    expectOneSlicePerTask(batch_id, tasks);
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferTaskPairsEachTaskWithItsResolvedTarget) {
    auto requests = resolvableRequests();
    auto batch_id = batches_->allocateBatchID(requests.size());
    auto tasks = prepareTasks(batch_id, requests);

    ASSERT_TRUE(transport_->submitTransferTask(tasks).ok());

    expectOneSlicePerTask(batch_id, tasks);
}

TEST_F(NvlinkSubmitAtomicityTest,
       IpcMappingsAreOpenedAndCachedPerSourceDevice) {
    publishRemoteBuffer(1);
    uint64_t address = kOpenableAddress + kRemoteOffset;

    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(1, 0) + kRemoteOffset);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 1),
              0);
    EXPECT_EQ(address, handleMapping(1, 1) + kRemoteOffset);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(1, 0) + kRemoteOffset);
    EXPECT_EQ(policy_->open_calls, 2);
    EXPECT_EQ(policy_->opened_devices, std::vector<int>({0, 1}));
}

TEST_F(NvlinkSubmitAtomicityTest, SameBaseNewHandleOrLengthIsReimported) {
    publishRemoteBuffer(1);
    uint64_t address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(1, 0) + kRemoteOffset);

    publishRemoteBuffer(2);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(2, 0) + kRemoteOffset);
    EXPECT_EQ(policy_->open_calls, 2);

    // Same handle but a larger published extent still changes allocation
    // identity and must not reuse the old mapping's cached length.
    publishRemoteBuffer(2, 2 * kRemoteLength);
    address = kOpenableAddress + kRemoteLength + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteOffset, kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(2, 0) + kRemoteLength + kRemoteOffset);
    EXPECT_EQ(policy_->open_calls, 3);
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferUsesSourceBufferDeviceForIpcOpen) {
    publishRemoteBuffer(1);
    g_source_device = 1;
    g_current_device = 0;
    auto requests =
        std::vector<TransferRequest>{remoteRequest(kOpenableAddress)};
    auto batch_id = batches_->allocateBatchID(requests.size());

    ASSERT_TRUE(transport_->submitTransfer(batch_id, requests).ok());
    ASSERT_EQ(policy_->opened_devices.size(), 1u);
    EXPECT_EQ(policy_->opened_devices.front(), 1);
    EXPECT_EQ(g_current_device, 0);
    TransferStatus status;
    ASSERT_TRUE(transport_->getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest, QuiescentResetReleasesActiveAndRetired) {
    publishRemoteBuffer(1);
    uint64_t address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    publishRemoteBuffer(2);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);

    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(policy_->close_calls, 2);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(2, 0) + kRemoteOffset);
    EXPECT_EQ(policy_->open_calls, 3);
}

TEST_F(NvlinkSubmitAtomicityTest, PartialResetDoesNotDoubleCloseOnRetry) {
    publishRemoteBuffer(1);
    uint64_t address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 1),
              0);

    policy_->fail_close_on_call = 2;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(policy_->close_calls, 2);

    policy_->fail_close_on_call = 0;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(policy_->close_calls, 3);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 1),
              0);
    EXPECT_EQ(policy_->open_calls, 4);
}

}  // namespace
}  // namespace mooncake
