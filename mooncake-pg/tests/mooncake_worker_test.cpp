#include <cuda_runtime.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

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

struct HostGate {
    std::mutex mu;
    std::condition_variable cv;
    bool released{false};

    void release() {
        {
            std::lock_guard<std::mutex> lock(mu);
            released = true;
        }
        cv.notify_all();
    }

    void wait() {
        std::unique_lock<std::mutex> lock(mu);
        cv.wait(lock, [&] { return released; });
    }
};

void CUDART_CB waitOnHostGate(void* data) {
    static_cast<HostGate*>(data)->wait();
}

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

    // Deterministically verify that eager putTaskCuda records the pooled entry
    // and return events for each CUDA task slot.
    for (size_t slot = 0; slot < MooncakeWorkerTestAccess::kNumCudaTasks;
         ++slot) {
        SCOPED_TRACE(::testing::Message() << "eager slot=" << slot);
        ASSERT_EQ(cudaEventQuery(initial_entry_events[slot]), cudaSuccess);
        ASSERT_EQ(cudaEventQuery(initial_return_events[slot]), cudaSuccess);

        HostGate entry_gate;
        HostGate return_gate;
        bool synced = false;
        ScopeGuard gate_guard{[&] {
            entry_gate.release();
            return_gate.release();
            if (!synced) {
                cudaStreamSynchronize(issue_stream.get());
            }
        }};

        ASSERT_EQ(
            cudaLaunchHostFunc(issue_stream.get(), waitOnHostGate, &entry_gate),
            cudaSuccess);

        bool checked_entry = false;
        bool armed_return = false;
        const auto check_entry_copy = [&](void*, size_t pos, size_t,
                                          cudaStream_t) {
            if (pos == 0) {
                // entry_event.record(issue_stream) is queued behind entry_gate,
                // so the pooled entry event must still be pending here.
                EXPECT_EQ(cudaEventQuery(initial_entry_events[slot]),
                          cudaErrorNotReady);
                checked_entry = true;
                entry_gate.release();
            }
        };
        const auto arm_return_copy = [&](void*, size_t pos, size_t realSize,
                                         cudaStream_t enq_stream) {
            if (pos + realSize == multi_chunk_bytes) {
                // Hold enq_stream right before return_event.record(enq_stream)
                // (and after launchEnqueueTaskKernel so waitUntilTasksSubmitted
                // still completes).
                EXPECT_EQ(cudaLaunchHostFunc(enq_stream, waitOnHostGate,
                                             &return_gate),
                          cudaSuccess);
                armed_return = true;
            }
        };

        worker.putTaskCuda(OpType::AllReduce, multi_chunk_bytes, 0, meta,
                           issue_stream.get(), failed_ranks_hint,
                           check_entry_copy, arm_return_copy);

        EXPECT_TRUE(checked_entry);
        EXPECT_TRUE(armed_return);
        EXPECT_EQ(cudaEventQuery(initial_return_events[slot]),
                  cudaErrorNotReady);

        return_gate.release();
        ASSERT_EQ(cudaStreamSynchronize(issue_stream.get()), cudaSuccess);
        synced = true;
        EXPECT_EQ(cudaEventQuery(initial_entry_events[slot]), cudaSuccess);
        EXPECT_EQ(cudaEventQuery(initial_return_events[slot]), cudaSuccess);
    }

    // Exercise repeated multi-chunk eager reuse across both slots.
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
        EXPECT_EQ(cudaEventQuery(initial_entry_events[slot]), cudaSuccess);
        EXPECT_EQ(cudaEventQuery(initial_return_events[slot]), cudaSuccess);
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

    // If a pooled event were mistakenly recorded on a capturing stream,
    // querying it during active capture returns an error (e.g.
    // cudaErrorCapturedEvent) instead of cudaSuccess. Temporarily relax
    // capture mode around the query because ThreadLocal mode rejects
    // cudaEventQuery even for untouched events and invalidates capture.
    {
        cudaStreamCaptureMode saved_mode = cudaStreamCaptureModeRelaxed;
        ASSERT_EQ(cudaThreadExchangeStreamCaptureMode(&saved_mode),
                  cudaSuccess);
        ScopeGuard mode_guard{
            [&] { cudaThreadExchangeStreamCaptureMode(&saved_mode); }};
        for (size_t slot = 0; slot < MooncakeWorkerTestAccess::kNumCudaTasks;
             ++slot) {
            EXPECT_EQ(cudaEventQuery(initial_entry_events[slot]), cudaSuccess);
            EXPECT_EQ(cudaEventQuery(initial_return_events[slot]), cudaSuccess);
        }
    }

    capturing = false;
    ASSERT_EQ(cudaStreamEndCapture(issue_stream.get(), &graph), cudaSuccess);
    ASSERT_NE(graph, nullptr);

    size_t num_nodes = 0;
    ASSERT_EQ(cudaGraphGetNodes(graph, nullptr, &num_nodes), cudaSuccess);
    std::vector<cudaGraphNode_t> nodes(num_nodes);
    if (num_nodes > 0) {
        ASSERT_EQ(cudaGraphGetNodes(graph, nodes.data(), &num_nodes),
                  cudaSuccess);
    }
    size_t event_record_nodes = 0;
    size_t event_wait_nodes = 0;
    for (cudaGraphNode_t node : nodes) {
        cudaGraphNodeType node_type = cudaGraphNodeTypeEmpty;
        ASSERT_EQ(cudaGraphNodeGetType(node, &node_type), cudaSuccess);
        cudaEvent_t event = nullptr;
        if (node_type == cudaGraphNodeTypeEventRecord) {
            ++event_record_nodes;
            ASSERT_EQ(cudaGraphEventRecordNodeGetEvent(node, &event),
                      cudaSuccess);
        } else if (node_type == cudaGraphNodeTypeWaitEvent) {
            ++event_wait_nodes;
            ASSERT_EQ(cudaGraphEventWaitNodeGetEvent(node, &event),
                      cudaSuccess);
        }
        if (event != nullptr) {
            for (size_t slot = 0;
                 slot < MooncakeWorkerTestAccess::kNumCudaTasks; ++slot) {
                EXPECT_NE(event, initial_entry_events[slot]);
                EXPECT_NE(event, initial_return_events[slot]);
            }
        }
    }
    RecordProperty("captured_graph_nodes", static_cast<int>(num_nodes));
    RecordProperty("captured_event_record_nodes",
                   static_cast<int>(event_record_nodes));
    RecordProperty("captured_event_wait_nodes",
                   static_cast<int>(event_wait_nodes));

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
