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

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/serialization.h"
#include "config.h"
#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"

namespace {
enum class Fault { Ipc, Stream, Event, Record, Sync };
thread_local Fault fault = Fault::Ipc;
thread_local int ipc_opens = 0;
}  // namespace

extern "C" {

cudaError_t __wrap_cudaGetDevice(int* device) {
    *device = 0;
    return cudaSuccess;
}

cudaError_t __wrap_cudaSetDevice(int) { return cudaSuccess; }

cudaError_t __wrap_cudaGetDeviceProperties(cudaDeviceProp*, int) {
    return cudaErrorInvalidValue;
}

// CUDA 12 aliases cudaGetDeviceProperties to this symbol.
cudaError_t __wrap_cudaGetDeviceProperties_v2(cudaDeviceProp*, int) {
    return cudaErrorInvalidValue;
}

cudaError_t __wrap_cudaPointerGetAttributes(cudaPointerAttributes* attributes,
                                            const void*) {
    std::memset(attributes, 0, sizeof(*attributes));
    attributes->type = cudaMemoryTypeDevice;
    attributes->device = 0;
    return cudaSuccess;
}

cudaError_t __wrap_cudaStreamCreateWithFlags(cudaStream_t* stream,
                                             unsigned int) {
    if (fault == Fault::Stream) return cudaErrorUnknown;
    *stream = reinterpret_cast<cudaStream_t>(1);
    return cudaSuccess;
}

cudaError_t __wrap_cudaStreamDestroy(cudaStream_t) { return cudaSuccess; }

cudaError_t __wrap_cudaEventCreateWithFlags(cudaEvent_t* event, unsigned int) {
    if (fault == Fault::Event) return cudaErrorUnknown;
    *event = reinterpret_cast<cudaEvent_t>(1);
    return cudaSuccess;
}

cudaError_t __wrap_cudaEventRecord(cudaEvent_t, cudaStream_t) {
    return fault == Fault::Record ? cudaErrorUnknown : cudaSuccess;
}

cudaError_t __wrap_cudaEventSynchronize(cudaEvent_t) {
    return fault == Fault::Sync ? cudaErrorUnknown : cudaSuccess;
}

cudaError_t __wrap_cudaEventDestroy(cudaEvent_t) { return cudaSuccess; }

cudaError_t __wrap_cudaIpcOpenMemHandle(void** mapped, cudaIpcMemHandle_t,
                                        unsigned int) {
    if (++ipc_opens > 1) return cudaErrorPeerAccessUnsupported;
    *mapped = reinterpret_cast<void*>(0x900000);
    return cudaSuccess;
}

cudaError_t __wrap_cudaIpcCloseMemHandle(void*) { return cudaSuccess; }

}  // extern "C"

namespace mooncake {
namespace {

using TransferRequest = Transport::TransferRequest;

constexpr Transport::SegmentID kRemoteSegment = 42;
constexpr uint64_t kRemoteAddress = 0x800000;
constexpr size_t kRemoteLength = 0x1000;

class IntraNodeNvlinkSubmitAtomicityTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ipc_opens = 0;
        globalConfig().metacache = true;
        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        auto remote = std::make_shared<TransferMetadata::SegmentDesc>();
        remote->name = "remote:1234";
        remote->protocol = "nvlink_intra";

        for (int i = 0; i < 2; ++i) {
            cudaIpcMemHandle_t handle{};
            std::memset(&handle, i, sizeof(handle));
            TransferMetadata::BufferDesc buffer{};
            buffer.addr = kRemoteAddress + i * kRemoteLength;
            buffer.length = kRemoteLength;
            buffer.shm_name = serializeBinaryData(&handle, sizeof(handle));
            remote->buffers.push_back(std::move(buffer));
        }
        remote->rebuildBufferRangeIndex();
        ASSERT_EQ(metadata_->addLocalSegment(kRemoteSegment, remote->name,
                                             std::move(remote)),
                  0);
        batches_ = std::make_unique<MultiTransport>(metadata_, server_name_);
        transport_ = batches_->installTransport("nvlink_intra",
                                                std::make_shared<Topology>());
        ASSERT_NE(transport_, nullptr);
    }

    void TearDown() override {
        batches_.reset();
        globalConfig().metacache = old_metacache_;
    }

    TransferRequest localRequest() const {
        TransferRequest request;
        request.opcode = TransferRequest::WRITE;
        request.source = reinterpret_cast<void*>(0x100000);
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = 0x200000;
        request.length = 256;
        return request;
    }

    std::vector<TransferRequest> requestsWithLateFailure() const {
        auto first = localRequest();
        first.target_id = kRemoteSegment;
        first.target_offset = kRemoteAddress + 64;
        auto second = first;
        second.target_offset += kRemoteLength;
        return {localRequest(), first, second};
    }

    void checkScatterRejection() {
        const auto requests = requestsWithLateFailure();
        MultiTransport::ScatterSubmission submission;
        auto result = batches_->submitScatter(requests, submission);
        if (fault == Fault::Ipc) {
            EXPECT_TRUE(result.IsMemory()) << result.ToString();
            EXPECT_EQ(ipc_opens, 2);
        } else {
            EXPECT_TRUE(result.IsContext()) << result.ToString();
            EXPECT_EQ(ipc_opens, 0);
        }
        const auto id = submission.batch_id;
        ASSERT_TRUE(Transport::isValidBatchID(id));
        EXPECT_EQ(submission.task_sizes, (std::vector<size_t>{1, 1, 1}));
        const auto& batch = Transport::toBatchDesc(id);
        EXPECT_EQ(batch.finished_task_count.load(), requests.size());
        EXPECT_TRUE(batch.has_failure.load());
        for (size_t i = 0; i < requests.size(); ++i) {
            SCOPED_TRACE(i);
            Transport::TransferStatus status{};
            EXPECT_TRUE(batches_->getTransferStatus(id, i, status).ok());
            EXPECT_EQ(status.s, Transport::FAILED);
            EXPECT_EQ(status.transferred_bytes, 0u);
        }
        Transport::TransferStatus aggregate{};
        EXPECT_TRUE(batches_->getBatchTransferStatus(id, aggregate).ok());
        EXPECT_EQ(aggregate.s, Transport::FAILED);
        EXPECT_EQ(aggregate.transferred_bytes, 0u);
        EXPECT_TRUE(batches_->freeBatchID(id).ok());
    }

    const bool old_metacache_ = globalConfig().metacache;
    std::shared_ptr<TransferMetadata> metadata_;
    std::string server_name_{"unit-test:1234"};
    std::unique_ptr<MultiTransport> batches_;
    Transport* transport_ = nullptr;
};

TEST_F(IntraNodeNvlinkSubmitAtomicityTest,
       DirectRejectLeavesCapacityReusableAndBatchFreeable) {
    const auto requests = requestsWithLateFailure();
    const auto id = transport_->allocateBatchID(requests.size());
    ASSERT_TRUE(Transport::isValidBatchID(id));
    EXPECT_TRUE(transport_->submitTransfer(id, requests).IsMemory());
    EXPECT_EQ(ipc_opens, 2);
    EXPECT_TRUE(Transport::toBatchDesc(id).task_list.empty());

    // A full-size retry must reach IPC again, even with the first mapping
    // cached. No copy should ever be issued to the fake device addresses.
    EXPECT_TRUE(transport_->submitTransfer(id, requests).IsMemory());
    EXPECT_GT(ipc_opens, 2);
    EXPECT_TRUE(Transport::toBatchDesc(id).task_list.empty());
    EXPECT_TRUE(transport_->freeBatchID(id).ok());
}

TEST_F(IntraNodeNvlinkSubmitAtomicityTest,
       ScatterFailsEveryPublishedTaskOnLateIpcError) {
    checkScatterRejection();
}

TEST_F(IntraNodeNvlinkSubmitAtomicityTest,
       CallerSetupErrorsRejectBeforeOpeningIpc) {
    for (auto failure :
         {Fault::Stream, Fault::Event, Fault::Record, Fault::Sync}) {
        // Each thread starts with empty per-device stream and event pools.
        std::thread([this, failure] {
            SCOPED_TRACE(static_cast<int>(failure));
            fault = failure;
            const auto requests = requestsWithLateFailure();
            const auto id = transport_->allocateBatchID(requests.size());
            ASSERT_TRUE(Transport::isValidBatchID(id));
            EXPECT_TRUE(transport_->submitTransfer(id, requests).IsContext());
            EXPECT_TRUE(Transport::toBatchDesc(id).task_list.empty());
            EXPECT_TRUE(transport_->freeBatchID(id).ok());
            checkScatterRejection();
        }).join();
    }
}

}  // namespace
}  // namespace mooncake
