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
// forever. Also covers the lifetime of the peer mappings a submission pins.
// The CUDA calls on the submit path are wrapped at link time, and IPC opens,
// closes and batch copies go through a fake policy, so the test runs without a
// GPU.

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/serialization.h"
#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transport/cuda_copy_completion.h"
#include "transport/nvlink_transport/nvlink_transport.h"

// Set by a test to make the caller-sync cudaEventSynchronize fail.
static cudaError_t g_event_sync_result = cudaSuccess;
static bool g_fail_completion_record = false;
static cudaError_t g_stream_sync_result = cudaSuccess;
static int g_stream_drains = 0;
static int g_stream_destroys = 0;
static int g_event_sync_calls = 0;
static int g_event_destroys = 0;
// Set by a test to keep copies in flight (cudaErrorNotReady) or fail them.
static cudaError_t g_stream_query_result = cudaSuccess;
static bool g_fail_device_switch = false;
static int g_current_device = 0;
static int g_source_device = 0;

extern "C" {

cudaError_t __wrap_cudaGetDevice(int* device) {
    *device = g_current_device;
    return cudaSuccess;
}

cudaError_t __wrap_cudaSetDevice(int device) {
    if (g_fail_device_switch) return cudaErrorInvalidDevice;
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

cudaError_t __wrap_cudaEventRecord(cudaEvent_t, cudaStream_t stream) {
    if (g_fail_completion_record && stream != cudaStreamPerThread)
        return cudaErrorInvalidResourceHandle;
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventQuery(cudaEvent_t) { return g_stream_query_result; }

cudaError_t __wrap_cudaStreamSynchronize(cudaStream_t) {
    ++g_stream_drains;
    return g_stream_sync_result;
}

cudaError_t __wrap_cudaEventSynchronize(cudaEvent_t) {
    ++g_event_sync_calls;
    return g_event_sync_result;
}

cudaError_t __wrap_cudaEventDestroy(cudaEvent_t) {
    ++g_event_destroys;
    return cudaSuccess;
}

cudaError_t __wrap_cudaStreamCreateWithFlags(cudaStream_t* stream,
                                             unsigned int) {
    *stream = reinterpret_cast<cudaStream_t>(1);
    return cudaSuccess;
}

cudaError_t __wrap_cudaStreamDestroy(cudaStream_t) {
    ++g_stream_destroys;
    return cudaSuccess;
}

cudaError_t __wrap_cudaStreamQuery(cudaStream_t) {
    return g_stream_query_result;
}

}  // extern "C"

namespace mooncake {

class NvlinkTransportTestPeer {
   public:
    static uint64_t RemapIdleNs(const NvlinkTransport& transport) {
        return transport.remap_idle_ns_;
    }
};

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

    cudaError_t closeIpcMemHandle(void* address, int) const override {
        closed.push_back({address, g_current_device});
        if (closed.size() == fail_close_on_call) return cudaErrorUnknown;
        return close_result;
    }

    bool submitBatchCopies(const std::vector<void*>&,
                           const std::vector<void*>& dsts,
                           const std::vector<size_t>&, cudaStream_t,
                           size_t& fail_index) const override {
        copied_dsts.insert(copied_dsts.end(), dsts.begin(), dsts.end());
        fail_index = dsts.size();
        return true;
    }

    struct Close {
        void* address;
        int device;
        bool operator==(const Close&) const = default;
    };

    mutable int open_calls = 0;
    mutable std::vector<int> opened_devices;
    mutable std::vector<void*> copied_dsts;
    mutable std::vector<Close> closed;
    size_t fail_close_on_call = 0;
    cudaError_t close_result = cudaSuccess;
};

class TestNvlinkTransport : public NvlinkTransport {
   public:
    explicit TestNvlinkTransport(std::shared_ptr<GpuIpcTransportPolicy> policy)
        : NvlinkTransport(std::move(policy), /*use_fabric_mem=*/false) {}

    using NvlinkTransport::reclaimIdleMappings;

    // Resolves like a copy that completes at once.
    int relocate(uint64_t& address, size_t length,
                 Transport::SegmentID target_id, int source_device) {
        OpenedShmEntry* mapping = nullptr;
        const int rc = relocateSharedMemoryAddress(address, length, target_id,
                                                   source_device, &mapping);
        unpinMapping(mapping);
        return rc;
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
    }

    void TearDown() override {
        g_event_sync_result = cudaSuccess;
        g_fail_completion_record = false;
        g_stream_sync_result = cudaSuccess;
        g_stream_drains = 0;
        g_stream_query_result = cudaSuccess;
    }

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

    TransferStatusEnum submitRemoteAndPoll(Transport::BatchID batch_id) {
        const std::vector<TransferRequest> requests = {
            remoteRequest(kOpenableAddress)};
        EXPECT_TRUE(transport_->submitTransfer(batch_id, requests).ok());
        const size_t task_id =
            Transport::toBatchDesc(batch_id).task_list.size() - 1;
        return poll(batch_id, task_id);
    }

    TransferStatusEnum poll(Transport::BatchID batch_id, size_t task_id) {
        TransferStatus status;
        EXPECT_TRUE(
            transport_->getTransferStatus(batch_id, task_id, status).ok());
        return status.s;
    }

    size_t closeCalls() const { return policy_->closed.size(); }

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

TEST_F(NvlinkSubmitAtomicityTest, FailedCompletionMarkerDrainsAcceptedCopies) {
    auto requests = resolvableRequests();
    auto batch_id = batches_->allocateBatchID(requests.size());
    auto tasks = prepareTasks(batch_id, requests);
    g_fail_completion_record = true;

    ASSERT_TRUE(transport_->submitTransferTask(tasks).ok());

    EXPECT_EQ(policy_->copied_dsts, expectedDestinations());
    EXPECT_EQ(g_stream_drains, 1);
    expectEveryTaskFailed(batch_id, tasks);
}

TEST_F(NvlinkSubmitAtomicityTest, FailedMarkerAndDrainOutliveSubmitter) {
    auto requests = resolvableRequests();
    auto batch = batches_->allocateBatchID(requests.size());
    auto tasks = prepareTasks(batch, requests);
    g_fail_completion_record = true;
    g_stream_sync_result = cudaErrorUnknown;
    g_stream_query_result = cudaErrorNotReady;
    const int destroyed = g_stream_destroys;
    // Thread exit must not destroy the only remaining drain handle.
    std::thread submitter(
        [&] { EXPECT_TRUE(transport_->submitTransferTask(tasks).ok()); });
    submitter.join();
    ASSERT_EQ(g_stream_drains, 1);
    EXPECT_EQ(g_stream_destroys, destroyed);
    EXPECT_EQ(policy_->copied_dsts, expectedDestinations());
    for (size_t i = 0; i < tasks.size(); ++i) {
        ASSERT_EQ(poll(batch, i), TransferStatusEnum::WAITING);
        EXPECT_EQ(tasks[i]->failed_slice_count, 0u);
        EXPECT_FALSE(tasks[i]->is_finished);
    }
    g_stream_query_result = cudaErrorUnknown;
    EXPECT_EQ(poll(batch, 1), TransferStatusEnum::WAITING);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 0u);

    // Only a successful drain permits retirement. The original failure
    // applies to every slice, even if a later query would fail again.
    g_stream_query_result = cudaSuccess;
    EXPECT_EQ(poll(batch, 1), TransferStatusEnum::FAILED);
    EXPECT_EQ(g_stream_destroys, destroyed);
    g_stream_query_result = cudaErrorNotReady;
    EXPECT_EQ(poll(batch, 0), TransferStatusEnum::FAILED);
    EXPECT_EQ(poll(batch, 2), TransferStatusEnum::FAILED);
    expectEveryTaskFailed(batch, tasks);
    transport_->reclaimIdleMappings(0);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);
    EXPECT_EQ(g_stream_destroys, destroyed + 1);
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

TEST_F(NvlinkSubmitAtomicityTest, InFlightCopyKeepsItsMappingThroughReclaim) {
    auto batch_id = batches_->allocateBatchID(2);
    g_stream_query_result = cudaErrorNotReady;

    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 0u);

    g_stream_query_result = cudaSuccess;
    EXPECT_EQ(poll(batch_id, 0), TransferStatusEnum::COMPLETED);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);

    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(policy_->open_calls, 2);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest, SuccessfulReleaseNeedsNoDeviceSwitch) {
    auto pool = std::make_shared<cuda_completion::EventPool>(0);
    auto event = reinterpret_cast<cudaEvent_t>(42);
    auto* completion = new cuda_completion::Completion{event, 0, pool, {1}};
    completion->state.store(cuda_completion::Completion::State::Succeeded);
    g_current_device = 1;
    g_fail_device_switch = true;
    cuda_completion::release(completion);
    g_fail_device_switch = false;
    EXPECT_EQ(g_current_device, 1);
    g_current_device = 0;
    EXPECT_EQ(pool->take(), event);
}

TEST_F(NvlinkSubmitAtomicityTest, FailedReleaseStillDestroysEvent) {
    auto pool = std::make_shared<cuda_completion::EventPool>(0);
    auto event = reinterpret_cast<cudaEvent_t>(42);
    auto* completion = new cuda_completion::Completion{event, 0, pool, {1}};
    completion->state.store(cuda_completion::Completion::State::Failed);
    const int destroyed = g_event_destroys;
    g_current_device = 1;
    g_fail_device_switch = true;
    cuda_completion::release(completion);
    g_fail_device_switch = false;
    EXPECT_EQ(g_event_destroys, destroyed + 1);
    EXPECT_EQ(g_current_device, 1);
    g_current_device = 0;
}

TEST_F(NvlinkSubmitAtomicityTest, QueryErrorThenRetireDefersMappingRelease) {
    auto batch = batches_->allocateBatchID(1);
    g_stream_query_result = cudaErrorUnknown;
    ASSERT_EQ(submitRemoteAndPoll(batch), TransferStatusEnum::WAITING);
    auto& task = Transport::toBatchDesc(batch).task_list[0];
    EXPECT_FALSE(task.is_finished);
    EXPECT_EQ(task.failed_slice_count, 0u);
    auto* slice = task.slice_list.front();
    const int destroyed = g_event_destroys;
    // Force defensive retirement before the event can be synchronized.
    g_event_sync_result = cudaErrorUnknown;
    slice->cleanup_callback(slice);
    slice->markFailed();
    ASSERT_TRUE(batches_->freeBatchID(batch).ok());
    transport_->reclaimIdleMappings(0);
    g_stream_query_result = cudaErrorNotReady;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(closeCalls(), 0u);
    EXPECT_EQ(g_event_destroys, destroyed);

    g_stream_query_result = cudaSuccess;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);
    EXPECT_EQ(g_event_destroys, destroyed + 1);
}

TEST_F(NvlinkSubmitAtomicityTest, FailedDrainKeepsPinUntilReclaimCanRetry) {
    auto batch_id = batches_->allocateBatchID(1);
    g_stream_query_result = cudaErrorNotReady;
    ASSERT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);
    auto* slice = Transport::toBatchDesc(batch_id).task_list[0].slice_list[0];
    const int sync_calls = g_event_sync_calls;
    g_current_device = 1;
    g_fail_device_switch = true;
    slice->cleanup_callback(slice);
    g_fail_device_switch = false;
    EXPECT_EQ(g_event_sync_calls, sync_calls);

    // The slice can be recycled before a later reclaim observes completion.
    slice->markFailed();
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 0u);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    g_stream_query_result = cudaSuccess;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(g_current_device, 1);
    EXPECT_EQ(closeCalls(), 1u);
}

TEST_F(NvlinkSubmitAtomicityTest, FailedEventSyncKeepsPinThroughShutdown) {
    auto batch_id = batches_->allocateBatchID(1);
    g_stream_query_result = cudaErrorNotReady;
    ASSERT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);
    auto* slice = Transport::toBatchDesc(batch_id).task_list[0].slice_list[0];
    g_event_sync_result = cudaErrorUnknown;
    slice->cleanup_callback(slice);
    slice->markFailed();
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
    transport_.reset();
    EXPECT_EQ(closeCalls(), 0u);
}

TEST_F(NvlinkSubmitAtomicityTest, SliceCleanupDrainsCompletionBeforeUnpinning) {
    auto batch_id = batches_->allocateBatchID(1);
    g_stream_query_result = cudaErrorNotReady;
    ASSERT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);
    auto* slice = Transport::toBatchDesc(batch_id).task_list[0].slice_list[0];
    const int sync_calls = g_event_sync_calls;

    // Exercise defensive slice teardown while the copy is still pending.
    slice->cleanup_callback(slice);
    EXPECT_EQ(g_event_sync_calls, sync_calls + 1);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);

    // Batch retirement can invoke the same callback again.
    slice->markFailed();
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
    EXPECT_EQ(g_event_sync_calls, sync_calls + 1);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);
}

TEST_F(NvlinkSubmitAtomicityTest, ReclaimKeepsMappingsUsedWithinIdleWindow) {
    auto batch_id = batches_->allocateBatchID(1);
    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::COMPLETED);

    transport_->reclaimIdleMappings(UINT64_MAX);

    EXPECT_EQ(closeCalls(), 0u);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest, FailedCopyKeepsItsMappingUntilBatchFree) {
    auto batch_id = batches_->allocateBatchID(1);
    g_stream_query_result = cudaErrorUnknown;

    ASSERT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);
    g_stream_query_result = cudaSuccess;
    EXPECT_EQ(poll(batch_id, 0), TransferStatusEnum::FAILED);
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 0u);

    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);
}

TEST_F(NvlinkSubmitAtomicityTest, RejectedGroupsLeaveNoMappingPinned) {
    const auto requests = requestsWithLateFailure();
    auto batch_id = batches_->allocateBatchID(requests.size());
    EXPECT_FALSE(transport_->submitTransfer(batch_id, requests).ok());
    auto task_requests = requestsWithLateFailure();
    auto tasks = prepareTasks(batch_id, task_requests);
    EXPECT_FALSE(transport_->submitTransferTask(tasks).ok());

    transport_->reclaimIdleMappings(0);

    EXPECT_EQ(closeCalls(), 1u);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest, FailedUnmapKeepsTheMappingForRetry) {
    auto batch_id = batches_->allocateBatchID(2);
    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::COMPLETED);
    policy_->close_result = cudaErrorUnknown;

    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 1u);
    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(policy_->open_calls, 1);

    policy_->close_result = cudaSuccess;
    transport_->reclaimIdleMappings(0);
    EXPECT_EQ(closeCalls(), 2u);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest,
       ReclaimUnmapsOnTheDeviceThatOpenedTheMapping) {
    publishRemoteBuffer(1);
    g_source_device = 1;
    auto batch_id = batches_->allocateBatchID(1);
    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::COMPLETED);
    g_current_device = 0;

    transport_->reclaimIdleMappings(0);

    const std::vector<FakeIpcPolicy::Close> expected = {
        {reinterpret_cast<void*>(handleMapping(1, 1)), 1}};
    EXPECT_EQ(policy_->closed, expected);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
}

TEST_F(NvlinkSubmitAtomicityTest, ReplacedMappingIsUnmappedOnceUnpinned) {
    publishRemoteBuffer(1);
    auto batch_id = batches_->allocateBatchID(2);
    g_stream_query_result = cudaErrorNotReady;
    EXPECT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);

    publishRemoteBuffer(2);
    uint64_t address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(2, 0) + kRemoteOffset);
    transport_->reclaimIdleMappings(UINT64_MAX);
    EXPECT_EQ(closeCalls(), 0u);

    g_stream_query_result = cudaSuccess;
    EXPECT_EQ(poll(batch_id, 0), TransferStatusEnum::COMPLETED);
    transport_->reclaimIdleMappings(UINT64_MAX);
    const std::vector<FakeIpcPolicy::Close> expected = {
        {reinterpret_cast<void*>(handleMapping(1, 0)), 0}};
    EXPECT_EQ(policy_->closed, expected);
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

    ASSERT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment + 1), 0);
    EXPECT_EQ(closeCalls(), 0u);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(closeCalls(), 2u);
    address = kOpenableAddress + kRemoteOffset;
    ASSERT_EQ(transport_->relocate(address, kRemoteLength - kRemoteOffset,
                                   kRemoteSegment, 0),
              0);
    EXPECT_EQ(address, handleMapping(2, 0) + kRemoteOffset);
    EXPECT_EQ(policy_->open_calls, 3);
}

TEST_F(NvlinkSubmitAtomicityTest, ResetDefersPinnedMappingUntilCompletion) {
    auto batch_id = batches_->allocateBatchID(1);
    g_stream_query_result = cudaErrorNotReady;
    ASSERT_EQ(submitRemoteAndPoll(batch_id), TransferStatusEnum::WAITING);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(closeCalls(), 0u);

    g_stream_query_result = cudaSuccess;
    ASSERT_EQ(poll(batch_id, 0), TransferStatusEnum::COMPLETED);
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    EXPECT_EQ(closeCalls(), 1u);
    EXPECT_EQ(batches_->freeBatchID(batch_id), Status::OK());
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

    g_current_device = 0;
    policy_->fail_close_on_call = 2;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), -1);
    EXPECT_EQ(closeCalls(), 2u);

    policy_->fail_close_on_call = 0;
    EXPECT_EQ(transport_->resetPeerMappingsQuiescent(kRemoteSegment), 0);
    ASSERT_EQ(closeCalls(), 3u);
    EXPECT_EQ(policy_->closed[1], policy_->closed[2]);
    EXPECT_NE(policy_->closed[0].address, policy_->closed[2].address);
    EXPECT_EQ(g_current_device, 0);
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

TEST(NvlinkRemapIdleWindowTest, InvalidValuesFallBackToTheDefault) {
    const std::vector<std::pair<const char*, uint64_t>> cases = {
        {"5", 5},         {"0", 0},
        {"", 60},         {"-1", 60},
        {"+5", 60},       {" 5", 60},
        {"5s", 60},       {"abc", 60},
        {"86401", 86400}, {"99999999999999999999999", 60}};
    for (const auto& [value, seconds] : cases) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv("MC_NVLINK_REMAP_IDLE_SEC", value, 1), 0);
        TestNvlinkTransport transport(std::make_shared<FakeIpcPolicy>());
        EXPECT_EQ(NvlinkTransportTestPeer::RemapIdleNs(transport),
                  seconds * 1000000000ull);
    }
    unsetenv("MC_NVLINK_REMAP_IDLE_SEC");
}

}  // namespace
}  // namespace mooncake
