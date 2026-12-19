#include <cuda_runtime.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <thread>
#include <utility>

#include "gpu_runtime.h"
#include "mooncake_worker.cuh"

namespace mooncake {

class MooncakeWorkerTestAccess {
   public:
    static constexpr size_t kCudaTaskOffset = MooncakeWorker::kCudaTaskOffset_;
    static constexpr size_t kNumCudaTasks = MooncakeWorker::kNumCudaTasks_;
    static constexpr size_t kNumTasks = MooncakeWorker::kNumTasks_;

    static void waitUntilTasksSubmitted(const MooncakeWorker& worker,
                                        size_t task_id, uint64_t sequence) {
        worker.waitUntilTasksSubmitted(task_id, sequence);
    }

    static void storeSubmittedSequence(MooncakeWorker& worker, size_t task_id,
                                       uint64_t sequence) {
        worker.submitted_task_sequence_[task_id].store(
            sequence, std::memory_order_release);
    }

    static cudaEvent_t entryEvent(const MooncakeWorker& worker, size_t slot) {
        return worker.entry_events_[slot].value().get();
    }

    static cudaEvent_t returnEvent(const MooncakeWorker& worker, size_t slot) {
        return worker.return_events_[slot].value().get();
    }

    static Task* tasks(MooncakeWorker& worker) { return worker.tasks_; }
};

namespace {

TEST(MooncakeWorkerTest, WaitUntilTasksSubmittedUnblocksOnTargetSequence) {
    MooncakeWorker worker(-1);
    constexpr size_t kTaskId = MooncakeWorkerTestAccess::kCudaTaskOffset;

    // Fast path: target sequence arrives concurrently within or shortly after
    // the spin window.
    {
        std::promise<void> waiter_started;
        auto started_future = waiter_started.get_future();
        std::promise<void> waiter_done;
        auto done_future = waiter_done.get_future();

        std::thread waiter([&] {
            waiter_started.set_value();
            MooncakeWorkerTestAccess::waitUntilTasksSubmitted(worker, kTaskId,
                                                              1);
            waiter_done.set_value();
        });

        started_future.wait();
        MooncakeWorkerTestAccess::storeSubmittedSequence(worker, kTaskId, 1);
        EXPECT_EQ(done_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        waiter.join();
    }

    // Fallback path: hold sequence below target past the 100 us spin window
    // (into yield/10 us sleep fallback), verify waiter stays blocked, then
    // unblock with the target sequence.
    {
        MooncakeWorkerTestAccess::storeSubmittedSequence(worker, kTaskId, 4);
        std::promise<void> waiter_started;
        auto started_future = waiter_started.get_future();
        std::promise<void> waiter_done;
        auto done_future = waiter_done.get_future();

        std::thread waiter([&] {
            waiter_started.set_value();
            MooncakeWorkerTestAccess::waitUntilTasksSubmitted(worker, kTaskId,
                                                              5);
            waiter_done.set_value();
        });

        started_future.wait();
        EXPECT_EQ(done_future.wait_for(std::chrono::milliseconds(5)),
                  std::future_status::timeout);
        MooncakeWorkerTestAccess::storeSubmittedSequence(worker, kTaskId, 5);
        EXPECT_EQ(done_future.wait_for(std::chrono::seconds(2)),
                  std::future_status::ready);
        waiter.join();
    }
}

TEST(MooncakeWorkerTest, WaitUntilTasksSubmittedHandlesInvalidTaskId) {
    MooncakeWorker worker(-1);
    MooncakeWorkerTestAccess::waitUntilTasksSubmitted(
        worker, MooncakeWorkerTestAccess::kNumTasks, 1);
}

TEST(MooncakeWorkerTest,
     PutTaskCudaReusesPooledEventsAndPreservesGraphCapture) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

    struct ScopeGuard {
        std::function<void()> fn;
        ~ScopeGuard() {
            if (fn) fn();
        }
    };

    MooncakeWorker worker(0);
    std::array<cudaEvent_t, MooncakeWorkerTestAccess::kNumCudaTasks>
        initial_entry_events{};
    std::array<cudaEvent_t, MooncakeWorkerTestAccess::kNumCudaTasks>
        initial_return_events{};
    for (size_t slot = 0; slot < MooncakeWorkerTestAccess::kNumCudaTasks;
         ++slot) {
        initial_entry_events[slot] =
            MooncakeWorkerTestAccess::entryEvent(worker, slot);
        initial_return_events[slot] =
            MooncakeWorkerTestAccess::returnEvent(worker, slot);
        EXPECT_NE(initial_entry_events[slot], nullptr);
        EXPECT_NE(initial_return_events[slot], nullptr);
    }

    auto meta = std::make_shared<TransferGroupMeta>();
    meta->rank = 0;
    meta->globalRank = 0;
    meta->maxGroupSize = 2;
    meta->taskCount = 0;

    void* send_bufs[2]{nullptr, nullptr};
    void* recv_bufs[2]{nullptr, nullptr};
    int32_t* failed_ranks_hint = nullptr;
    cudaGraph_t graph = nullptr;
    cudaGraphExec_t graph_exec = nullptr;

    ScopeGuard cuda_cleanup{[&] {
        if (graph_exec != nullptr) cudaGraphExecDestroy(graph_exec);
        if (graph != nullptr) cudaGraphDestroy(graph);
        if (failed_ranks_hint != nullptr) cudaFree(failed_ranks_hint);
        for (int i = 0; i < 2; ++i) {
            if (send_bufs[i] != nullptr) cudaFree(send_bufs[i]);
            if (recv_bufs[i] != nullptr) cudaFree(recv_bufs[i]);
        }
        if (meta->halfReads != nullptr) cudaFreeHost(meta->halfReads);
        if (meta->activeRanks != nullptr) cudaFreeHost(meta->activeRanks);
    }};

    ASSERT_EQ(cudaHostAlloc(&meta->activeRanks, sizeof(bool) * 2,
                            cudaHostAllocMapped),
              cudaSuccess);
    meta->activeRanks[0] = true;
    meta->activeRanks[1] = false;
    ASSERT_EQ(cudaHostGetDevicePointer(&meta->activeRanksDevice,
                                       meta->activeRanks, 0),
              cudaSuccess);

    ASSERT_EQ(cudaHostAlloc(&meta->halfReads, sizeof(uint32_t) * 2,
                            cudaHostAllocMapped),
              cudaSuccess);
    meta->halfReads[0] = 0;
    meta->halfReads[1] = 0;
    ASSERT_EQ(
        cudaHostGetDevicePointer(&meta->halfReadsDevice, meta->halfReads, 0),
        cudaSuccess);

    for (int i = 0; i < 2; ++i) {
        ASSERT_EQ(cudaMalloc(&send_bufs[i], kBufferSize), cudaSuccess);
        ASSERT_EQ(cudaMalloc(&recv_bufs[i], kBufferSize), cudaSuccess);
        meta->segmentInfos[0].send_buffer[i] =
            reinterpret_cast<uint64_t>(send_bufs[i]);
        meta->segmentInfos[0].recv_buffer[i] =
            reinterpret_cast<uint64_t>(recv_bufs[i]);
    }

    ASSERT_EQ(cudaMalloc(&failed_ranks_hint, sizeof(int32_t) * 2), cudaSuccess);

    auto stream_result = GpuStream::createNonBlocking(0);
    ASSERT_TRUE(stream_result.has_value());
    auto issue_stream = std::move(stream_result).value();

    std::atomic<bool> stop_mock_worker{false};
    std::thread mock_worker([&] {
        Task* tasks = MooncakeWorkerTestAccess::tasks(worker);
        while (!stop_mock_worker.load(std::memory_order_acquire)) {
            for (size_t i = MooncakeWorkerTestAccess::kCudaTaskOffset;
                 i < MooncakeWorkerTestAccess::kNumTasks; ++i) {
                if (tasks[i].active) {
                    const uint64_t seq = tasks[i].submitSequence;
                    MooncakeWorkerTestAccess::storeSubmittedSequence(worker, i,
                                                                     seq);
                    tasks[i].active = false;
                }
            }
        }
    });
    ScopeGuard mock_worker_guard{[&] {
        stop_mock_worker.store(true, std::memory_order_release);
        if (mock_worker.joinable()) mock_worker.join();
    }};

    const auto noop_copy = [](void*, size_t, size_t, cudaStream_t) {};
    const size_t multi_chunk_bytes = (kBufferSize / 2) + 256;
    for (int iter = 0; iter < 4; ++iter) {
        worker.putTaskCuda(OpType::AllReduce, multi_chunk_bytes, 0, meta,
                           issue_stream.get(), failed_ranks_hint, noop_copy,
                           noop_copy);
    }
    ASSERT_EQ(cudaStreamSynchronize(issue_stream.get()), cudaSuccess);

    for (size_t slot = 0; slot < MooncakeWorkerTestAccess::kNumCudaTasks;
         ++slot) {
        EXPECT_EQ(MooncakeWorkerTestAccess::entryEvent(worker, slot),
                  initial_entry_events[slot]);
        EXPECT_EQ(MooncakeWorkerTestAccess::returnEvent(worker, slot),
                  initial_return_events[slot]);
    }

    // Verify CUDA Graph capture path uses fresh scratch events and replays
    // cleanly without touching the pooled events.
    ASSERT_EQ(cudaStreamBeginCapture(issue_stream.get(),
                                     cudaStreamCaptureModeThreadLocal),
              cudaSuccess);
    bool capturing = true;
    ScopeGuard capture_guard{[&] {
        if (capturing) {
            cudaGraph_t abandoned = nullptr;
            cudaStreamEndCapture(issue_stream.get(), &abandoned);
            if (abandoned != nullptr) cudaGraphDestroy(abandoned);
        }
    }};
    worker.putTaskCuda(OpType::AllReduce, 256, 0, meta, issue_stream.get(),
                       failed_ranks_hint, noop_copy, noop_copy);
    capturing = false;
    ASSERT_EQ(cudaStreamEndCapture(issue_stream.get(), &graph), cudaSuccess);
    ASSERT_NE(graph, nullptr);

    for (size_t slot = 0; slot < MooncakeWorkerTestAccess::kNumCudaTasks;
         ++slot) {
        EXPECT_EQ(MooncakeWorkerTestAccess::entryEvent(worker, slot),
                  initial_entry_events[slot]);
        EXPECT_EQ(MooncakeWorkerTestAccess::returnEvent(worker, slot),
                  initial_return_events[slot]);
    }

    ASSERT_EQ(cudaGraphInstantiate(&graph_exec, graph, nullptr, nullptr, 0),
              cudaSuccess);
    ASSERT_EQ(cudaGraphLaunch(graph_exec, issue_stream.get()), cudaSuccess);
    ASSERT_EQ(cudaStreamSynchronize(issue_stream.get()), cudaSuccess);
}

}  // namespace
}  // namespace mooncake
