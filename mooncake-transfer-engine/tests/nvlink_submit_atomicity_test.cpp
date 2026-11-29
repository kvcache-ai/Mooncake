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
// forever. The CUDA calls on the caller-sync path are wrapped at link time and
// IPC opens go through a fake policy, so the test runs without a GPU.

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/serialization.h"
#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transport/nvlink_transport/nvlink_transport.h"

extern "C" {

cudaError_t __wrap_cudaGetDevice(int* device) {
    *device = 0;
    return cudaSuccess;
}

cudaError_t __wrap_cudaSetDevice(int) { return cudaSuccess; }

cudaError_t __wrap_cudaEventCreateWithFlags(cudaEvent_t* event, unsigned int) {
    *event = reinterpret_cast<cudaEvent_t>(1);
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventRecord(cudaEvent_t, cudaStream_t) {
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventSynchronize(cudaEvent_t) { return cudaSuccess; }

cudaError_t __wrap_cudaEventDestroy(cudaEvent_t) { return cudaSuccess; }

}  // extern "C"

namespace mooncake {
namespace {

using TransferRequest = Transport::TransferRequest;
using TransferTask = Transport::TransferTask;

constexpr Transport::SegmentID kRemoteSegment = 42;
constexpr uint64_t kOpenableAddress = 0x800000;
constexpr uint64_t kFailingAddress = 0x900000;
constexpr size_t kRemoteLength = 0x1000;

// Opens the IPC handle of the "openable" buffer and fails every other one.
class FakeIpcPolicy : public GpuIpcTransportPolicy {
   public:
    const char* protocol() const override { return "nvlink"; }
    const char* displayName() const override { return "FakeNvlink"; }

    int selectStreamDevice(const void*, const void*,
                           const void*) const override {
        return 0;
    }

    cudaError_t openIpcMemHandle(void** address, cudaIpcMemHandle_t,
                                 const std::string& location,
                                 int& opened_device) const override {
        ++open_calls;
        if (location != "openable") return cudaErrorPeerAccessUnsupported;
        *address = reinterpret_cast<void*>(0x40000000);
        opened_device = 0;
        return cudaSuccess;
    }

    cudaError_t closeIpcMemHandle(void*, int) const override {
        return cudaSuccess;
    }

    mutable int open_calls = 0;
};

class TestNvlinkTransport : public NvlinkTransport {
   public:
    explicit TestNvlinkTransport(std::shared_ptr<GpuIpcTransportPolicy> policy)
        : NvlinkTransport(std::move(policy), /*use_fabric_mem=*/false) {}
};

TransferMetadata::BufferDesc ipcBuffer(const std::string& name, uint64_t addr) {
    cudaIpcMemHandle_t handle{};
    TransferMetadata::BufferDesc buffer;
    buffer.name = name;
    buffer.addr = addr;
    buffer.length = kRemoteLength;
    buffer.shm_name = serializeBinaryData(&handle, sizeof(handle));
    return buffer;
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
    }

    static TransferRequest localRequest() {
        TransferRequest request;
        request.opcode = TransferRequest::WRITE;
        request.source = reinterpret_cast<void*>(0x100000);
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = 0x200000;
        request.length = 256;
        return request;
    }

    static TransferRequest remoteRequest(uint64_t buffer_addr) {
        auto request = localRequest();
        request.target_id = kRemoteSegment;
        request.target_offset = buffer_addr + 64;
        return request;
    }

    // A local request, a remote request whose IPC open succeeds, then one
    // whose IPC open fails: the failure comes after two resolvable tasks.
    static std::vector<TransferRequest> requestsWithLateFailure() {
        return {localRequest(), remoteRequest(kOpenableAddress),
                remoteRequest(kFailingAddress)};
    }

    void expectRejectedWithoutSlices(Transport::BatchID batch_id,
                                     const std::vector<TransferTask*>& tasks,
                                     const Status& status) {
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(policy_->open_calls, 2);
        for (size_t i = 0; i < tasks.size(); ++i) {
            SCOPED_TRACE("task " + std::to_string(i));
            EXPECT_TRUE(tasks[i]->slice_list.empty());
            EXPECT_EQ(tasks[i]->slice_count, 0u);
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
       SubmitTransferRejectsWholeRequestGroupBeforePublishingSlices) {
    const auto requests = requestsWithLateFailure();
    auto batch_id = batches_->allocateBatchID(requests.size());

    auto status = transport_->submitTransfer(batch_id, requests);

    auto& batch = *reinterpret_cast<Transport::BatchDesc*>(batch_id);
    ASSERT_EQ(batch.task_list.size(), requests.size());
    std::vector<TransferTask*> tasks;
    for (auto& task : batch.task_list) tasks.push_back(&task);
    expectRejectedWithoutSlices(batch_id, tasks, status);
}

TEST_F(NvlinkSubmitAtomicityTest,
       SubmitTransferTaskRejectsWholeTaskGroupBeforePublishingSlices) {
    auto requests = requestsWithLateFailure();
    auto batch_id = batches_->allocateBatchID(requests.size());
    auto& batch = *reinterpret_cast<Transport::BatchDesc*>(batch_id);
    batch.task_list.resize(requests.size());
    std::vector<TransferTask*> tasks;
    for (size_t i = 0; i < requests.size(); ++i) {
        batch.task_list[i].batch_id = batch_id;
        batch.task_list[i].request = &requests[i];
        tasks.push_back(&batch.task_list[i]);
    }

    auto status = transport_->submitTransferTask(tasks);

    expectRejectedWithoutSlices(batch_id, tasks, status);
}

}  // namespace
}  // namespace mooncake
