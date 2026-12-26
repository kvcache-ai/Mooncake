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
#include <cuda_runtime.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "transport/cuda_copy_completion.h"
#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"
#include "transport/nvlink_transport/nvlink_transport.h"

namespace mooncake {
namespace {
class StreamGate {
   public:
    explicit StreamGate(cudaStream_t stream) : stream_(stream) {
        EXPECT_EQ(cudaLaunchHostFunc(stream_, wait, &released_), cudaSuccess);
    }
    ~StreamGate() {
        release();
        EXPECT_EQ(cudaStreamSynchronize(stream_), cudaSuccess);
    }
    void release() { released_.store(true, std::memory_order_release); }

   private:
    static void CUDART_CB wait(void* opaque) {
        auto& released = *static_cast<std::atomic<bool>*>(opaque);
        while (!released.load(std::memory_order_acquire))
            std::this_thread::yield();
    }
    cudaStream_t stream_;
    std::atomic<bool> released_{false};
};

class NvlinkCompletionTest : public ::testing::TestWithParam<bool> {
   protected:
    void SetUp() override {
        int count = 0;
        if (cudaGetDeviceCount(&count) != cudaSuccess || count < 2)
            GTEST_SKIP() << "Requires two CUDA devices";
        ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
        int peer = 0;
        ASSERT_EQ(cudaDeviceCanAccessPeer(&peer, 0, 1), cudaSuccess);
        if (!peer) GTEST_SKIP() << "Requires CUDA peer access";
        static bool peer_enabled = false;
        if (!peer_enabled) {
            ASSERT_EQ(cudaDeviceEnablePeerAccess(1, 0), cudaSuccess);
            peer_enabled = true;
        }
        ASSERT_EQ(cudaMalloc(&src_, kBytes), cudaSuccess);
        ASSERT_EQ(cudaMemset(src_, 0x5a, kBytes), cudaSuccess);
        ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
        ASSERT_EQ(cudaMalloc(&dst_, kBytes), cudaSuccess);
        ASSERT_EQ(cudaMemset(dst_, 0, kBytes), cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        if (GetParam())
            transport_ = std::make_unique<IntraNodeNvlinkTransport>();
        else
            transport_ = std::make_unique<NvlinkTransport>();
    }
    void TearDown() override {
        if (!transport_) return;
        EXPECT_EQ(cudaSetDevice(0), cudaSuccess);
        EXPECT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        for (auto batch : batches_) {
            auto& desc = Transport::toBatchDesc(batch);
            for (size_t i = 0; i < desc.task_list.size(); ++i) {
                Transport::TransferStatus status;
                EXPECT_TRUE(
                    transport_->getTransferStatus(batch, i, status).ok());
            }
            EXPECT_TRUE(transport_->freeBatchID(batch).ok());
        }
        transport_.reset();
        if (src_) EXPECT_EQ(cudaFree(src_), cudaSuccess);
        EXPECT_EQ(cudaSetDevice(1), cudaSuccess);
        if (dst_) EXPECT_EQ(cudaFree(dst_), cudaSuccess);
        EXPECT_EQ(cudaSetDevice(0), cudaSuccess);
    }
    Transport::BatchID allocate(size_t capacity = 1) {
        auto batch = transport_->allocateBatchID(capacity);
        batches_.push_back(batch);
        return batch;
    }
    void submit(Transport::BatchID batch, size_t bytes = 4096) {
        Transport::TransferRequest request{};
        request.opcode = Transport::TransferRequest::WRITE;
        request.source = src_;
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(dst_);
        request.length = bytes;
        ASSERT_TRUE(transport_->submitTransfer(batch, {request}).ok());
    }
    cudaStream_t stream(Transport::BatchID batch) {
        return reinterpret_cast<cudaStream_t>(Transport::toBatchDesc(batch)
                                                  .task_list.front()
                                                  .slice_list.front()
                                                  ->local.cuda_stream);
    }
    auto status(Transport::BatchID batch, size_t task = 0) {
        Transport::TransferStatus result;
        EXPECT_TRUE(transport_->getTransferStatus(batch, task, result).ok());
        return result.s;
    }
    static constexpr size_t kBytes = 4 << 20;
    void* src_ = nullptr;
    void* dst_ = nullptr;
    std::unique_ptr<Transport> transport_;
    std::vector<Transport::BatchID> batches_;
};

TEST_P(NvlinkCompletionTest, DeviceGuardFailureRetriesSharedCompletion) {
    auto batch = allocate(2);
    Transport::TransferRequest first{};
    first.opcode = Transport::TransferRequest::WRITE;
    first.source = src_;
    first.target_id = LOCAL_SEGMENT_ID;
    first.target_offset = reinterpret_cast<uint64_t>(dst_);
    first.length = 4096;
    auto second = first;
    second.target_offset += first.length;
    ASSERT_TRUE(transport_->submitTransfer(batch, {first, second}).ok());

    auto& tasks = Transport::toBatchDesc(batch).task_list;
    auto* slice = tasks[0].slice_list.front();
    auto* completion =
        static_cast<cuda_completion::Completion*>(slice->local.cuda_event);
    ASSERT_NE(completion, nullptr);
    ASSERT_EQ(tasks[1].slice_list.front()->local.cuda_event, completion);
    // The second slice keeps the shared completion alive during this poll.
    const int device = completion->device;
    completion->device = -1;
    EXPECT_EQ(status(batch, 0), Transport::WAITING);
    completion->device = device;
    EXPECT_EQ(cudaGetLastError(), cudaErrorInvalidDevice);
    EXPECT_EQ(slice->local.cuda_event, completion);
    EXPECT_EQ(completion->state.load(),
              cuda_completion::Completion::State::Pending);

    ASSERT_EQ(cudaStreamSynchronize(stream(batch)), cudaSuccess);
    EXPECT_EQ(status(batch, 1), Transport::COMPLETED);
    EXPECT_EQ(status(batch, 0), Transport::COMPLETED);
}

TEST_P(NvlinkCompletionTest, LaterSubmissionDoesNotDelayCompletedBatch) {
    auto first = allocate();
    submit(first);
    cudaEvent_t boundary;
    ASSERT_EQ(cudaEventCreateWithFlags(&boundary, cudaEventDisableTiming),
              cudaSuccess);
    ASSERT_EQ(cudaEventRecord(boundary, stream(first)), cudaSuccess);
    StreamGate gate(stream(first));
    auto later = allocate();
    submit(later, kBytes);
    ASSERT_EQ(cudaEventSynchronize(boundary), cudaSuccess);
    EXPECT_EQ(status(first), Transport::COMPLETED);
    EXPECT_EQ(status(later), Transport::WAITING);
    EXPECT_TRUE(transport_->freeBatchID(first).ok());
    batches_.erase(batches_.begin());
    gate.release();
    EXPECT_EQ(cudaStreamSynchronize(stream(later)), cudaSuccess);
    EXPECT_EQ(status(later), Transport::COMPLETED);
    EXPECT_EQ(cudaEventDestroy(boundary), cudaSuccess);
}

TEST_P(NvlinkCompletionTest, AppendedTasksKeepIndependentBoundaries) {
    auto batch = allocate(2);
    submit(batch);
    cudaEvent_t boundary;
    ASSERT_EQ(cudaEventCreateWithFlags(&boundary, cudaEventDisableTiming),
              cudaSuccess);
    ASSERT_EQ(cudaEventRecord(boundary, stream(batch)), cudaSuccess);
    StreamGate gate(stream(batch));
    submit(batch, kBytes);
    ASSERT_EQ(cudaEventSynchronize(boundary), cudaSuccess);
    EXPECT_EQ(status(batch, 0), Transport::COMPLETED);
    EXPECT_EQ(status(batch, 1), Transport::WAITING);
    EXPECT_TRUE(transport_->freeBatchID(batch).IsBatchBusy());
    gate.release();
    EXPECT_EQ(cudaStreamSynchronize(stream(batch)), cudaSuccess);
    EXPECT_EQ(status(batch, 1), Transport::COMPLETED);
    EXPECT_EQ(cudaEventDestroy(boundary), cudaSuccess);
}

TEST_P(NvlinkCompletionTest, SharedBoundarySurvivesPartialTaskRetirement) {
    auto batch = allocate(3);
    std::vector<Transport::TransferRequest> requests;
    for (size_t i = 0; i < 3; ++i) {
        Transport::TransferRequest request{};
        request.opcode = Transport::TransferRequest::WRITE;
        request.source = static_cast<char*>(src_) + i * 4096;
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(dst_) + i * 4096;
        request.length = 4096;
        requests.push_back(request);
    }
    ASSERT_TRUE(transport_->submitTransfer(batch, requests).ok());
    cudaEvent_t boundary;
    ASSERT_EQ(cudaEventCreateWithFlags(&boundary, cudaEventDisableTiming),
              cudaSuccess);
    ASSERT_EQ(cudaEventRecord(boundary, stream(batch)), cudaSuccess);
    StreamGate gate(stream(batch));
    auto later = allocate();
    submit(later, kBytes);
    ASSERT_EQ(cudaEventSynchronize(boundary), cudaSuccess);
    EXPECT_EQ(status(batch, 2), Transport::COMPLETED);
    EXPECT_TRUE(transport_->freeBatchID(batch).IsBatchBusy());
    EXPECT_EQ(status(batch, 0), Transport::COMPLETED);
    EXPECT_EQ(status(batch, 1), Transport::COMPLETED);
    EXPECT_TRUE(transport_->freeBatchID(batch).ok());
    batches_.erase(batches_.begin());
    EXPECT_EQ(status(later), Transport::WAITING);
    gate.release();
    EXPECT_EQ(cudaEventDestroy(boundary), cudaSuccess);
}

TEST_P(NvlinkCompletionTest, ManyUnpolledSubmissionsAndReverseRetirement) {
    for (int round = 0; round < 4; ++round) {
        for (int i = 0; i < 96; ++i) submit(allocate(), kBytes);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        for (auto it = batches_.rbegin(); it != batches_.rend(); ++it) {
            EXPECT_EQ(status(*it), Transport::COMPLETED);
            EXPECT_TRUE(transport_->freeBatchID(*it).ok());
        }
        batches_.clear();
    }
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    std::vector<unsigned char> bytes(kBytes);
    ASSERT_EQ(
        cudaMemcpy(bytes.data(), dst_, bytes.size(), cudaMemcpyDeviceToHost),
        cudaSuccess);
    EXPECT_TRUE(std::all_of(bytes.begin(), bytes.end(),
                            [](unsigned char value) { return value == 0x5a; }));
}

TEST_P(NvlinkCompletionTest, CompletionOutlivesSubmittingThread) {
    auto batch = allocate();
    std::thread submitter([&] {
        EXPECT_EQ(cudaSetDevice(0), cudaSuccess);
        submit(batch, kBytes);
    });
    submitter.join();
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    while (status(batch) == Transport::WAITING) std::this_thread::yield();
    EXPECT_EQ(status(batch), Transport::COMPLETED);
    int current = -1;
    ASSERT_EQ(cudaGetDevice(&current), cudaSuccess);
    EXPECT_EQ(current, 1);
}

TEST_P(NvlinkCompletionTest, ReadCompletionPublishesDestinationBytes) {
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_EQ(cudaMemset(dst_, 0x6b, kBytes), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto batch = allocate();
    Transport::TransferRequest request{};
    request.opcode = Transport::TransferRequest::READ;
    request.source = src_;
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(dst_);
    request.length = kBytes;
    ASSERT_TRUE(transport_->submitTransfer(batch, {request}).ok());
    while (status(batch) == Transport::WAITING) std::this_thread::yield();
    ASSERT_EQ(status(batch), Transport::COMPLETED);
    std::vector<unsigned char> bytes(kBytes);
    ASSERT_EQ(
        cudaMemcpy(bytes.data(), src_, bytes.size(), cudaMemcpyDeviceToHost),
        cudaSuccess);
    EXPECT_TRUE(std::all_of(bytes.begin(), bytes.end(),
                            [](unsigned char value) { return value == 0x6b; }));
}

INSTANTIATE_TEST_SUITE_P(ClassicCuda, NvlinkCompletionTest, ::testing::Bool());
}  // namespace
}  // namespace mooncake
