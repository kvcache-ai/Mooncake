#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>

#include "collective_peer_mappings.h"
#include "mooncake_worker.cuh"

namespace mooncake {
namespace {
using namespace std::chrono_literals;

// The test links the production CUDA submission path and kernels, replacing
// only peer discovery and the host transport. No second GPU is needed.
struct Scenario {
    bool fail_first;
    cudaEvent_t packed;
    std::promise<void> release{};
    std::promise<void> blocked{};
    size_t slot = 0;
};
thread_local Scenario* scenario;

void holdCopy(void* data) {
    auto& run = *static_cast<Scenario*>(data);
    run.blocked.set_value();
    run.release.get_future().wait();
}

template <typename Ready>
bool pollUntil(Ready ready, std::chrono::milliseconds timeout) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    do {
        if (ready()) return true;
        std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
}
}  // namespace

void CollectivePeerMappings::resolve(bool, CollectivePeerTable&) {
    FAIL() << "No peer mappings in this test";
}

void MooncakeWorker::waitUntilTasksSubmitted(
    const std::vector<CudaTaskSubmissionToken>& tokens) const {
    auto& run = *scenario;
    if (tokens.size() == 2) {
        run.slot = tokens.front().task_id;
    } else {
        // B's pack and enqueue have been issued. Keep A's first copy-out
        // gated while looking for an illegal publication from the other slot.
        EXPECT_NE(tokens.front().task_id, run.slot);
        EXPECT_FALSE(pollUntil(
            [&] { return tasks_[tokens.front().task_id].active; }, 200ms));
        run.release.set_value();
    }
    for (const auto& token : tokens) {
        auto& task = tasks_[token.task_id];
        ASSERT_TRUE(pollUntil([&] { return task.active; }, 5s));
        std::atomic_thread_fence(std::memory_order_acquire);
        EXPECT_EQ(task.submitSequence, token.sequence);
        auto* group = static_cast<TransferGroupMeta*>(task.transferGroupMeta);
        if (tokens.size() == 1) {
            EXPECT_EQ(task.bufferOffset, 0);
            EXPECT_EQ(group->halfReads[0], 1u);
        } else if (task.resetFailedRanksHint) {
            // Delay completion of N until N+1 has packed, then inject the
            // same sticky failure hint that a failed transfer publishes.
            EXPECT_EQ(cudaEventSynchronize(run.packed), cudaSuccess);
            if (run.fail_first) task.failedRanksHint[1] = 1;
        } else {
            EXPECT_EQ(task.bufferOffset, 1);
            EXPECT_EQ(task.failedRanksHint[1], int(run.fail_first));
        }
        task.active = false;
    }
}

namespace {
class WorkerHalfTest : public testing::TestWithParam<bool> {};

TEST_P(WorkerHalfTest, StreamSwitchWaitsForReadDone) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || !count) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    // Match communicator initialization before launching the polling kernel.
    preloadReduceKernels();
    auto first = GpuStream::createNonBlocking(0);
    auto second = GpuStream::createNonBlocking(0);
    auto packed = GpuEvent::create(0);
    ASSERT_TRUE(first && second && packed);
    Scenario run{GetParam(), packed->get()};
    scenario = &run;
    auto meta = std::make_shared<TransferGroupMeta>();
    meta->maxGroupSize = 2;
    meta->rank = 0;
    meta->taskCount = 0;
    ASSERT_EQ(cudaHostAlloc(&meta->halfReads, 2 * sizeof(uint32_t),
                            cudaHostAllocMapped),
              cudaSuccess);
    meta->halfReads[0] = meta->halfReads[1] = 0;
    ASSERT_EQ(
        cudaHostGetDevicePointer(&meta->halfReadsDevice, meta->halfReads, 0),
        cudaSuccess);
    MooncakeWorker worker(0);
    int32_t hints[2]{}, next[2]{};
    auto noop = [](void*, size_t, size_t, cudaStream_t) {};
    worker.putTaskCuda(
        OpType::AllGather, kBufferSize, 0, meta, first->get(), hints,
        [&](void*, size_t pos, size_t, cudaStream_t s) {
            if (pos) {
                EXPECT_EQ(cudaEventRecord(run.packed, s), cudaSuccess);
            }
        },
        [&](void*, size_t pos, size_t, cudaStream_t s) {
            if (!pos) {
                EXPECT_EQ(cudaLaunchHostFunc(s, holdCopy, &run), cudaSuccess);
            }
        },
        true);
    EXPECT_EQ(run.blocked.get_future().wait_for(5s), std::future_status::ready);
    EXPECT_EQ(meta->halfReads[0], 0u);
    worker.putTaskCuda(OpType::AllGather, 1, 0, meta, second->get(), next, noop,
                       noop, false);
    EXPECT_TRUE(second->synchronize());
    EXPECT_TRUE(first->synchronize());
    EXPECT_EQ(hints[1], int(run.fail_first));
    EXPECT_EQ(next[1], 0);
    EXPECT_EQ(meta->halfReads[0], 2u);
    EXPECT_EQ(meta->halfReads[1], 1u);
    EXPECT_EQ(cudaFreeHost(meta->halfReads), cudaSuccess);
    scenario = nullptr;
}

INSTANTIATE_TEST_SUITE_P(NormalAndFailedTransfer, WorkerHalfTest,
                         testing::Bool());
}  // namespace
}  // namespace mooncake
