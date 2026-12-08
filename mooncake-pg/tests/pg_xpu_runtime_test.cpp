// Mooncake PG's Intel XPU runtime must report work that fails after it was
// enqueued. SYCL reports such a failure, for example a kernel it enqueues once
// the host task before it returns, as an asynchronous error; a host task that
// throws produces one. Needs an Intel GPU, and skips without one.

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <stdexcept>
#include <sycl/sycl.hpp>

#include "mooncake_worker_kernels.cuh"
#include "xpu/pg_xpu_queue.h"
#include "xpu/pg_xpu_runtime.h"

namespace mooncake {
namespace {

void failAsynchronously(xpuStream_t stream) {
    pgXpuQueue(stream).submit([](sycl::handler& cgh) {
        cgh.host_task(
            [] { throw std::runtime_error("injected asynchronous error"); });
    });
}

// The event query's result once the event's work is done.
xpuError_t queryWhenDone(xpuEvent_t event) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    xpuError_t result = xpuEventQuery(event);
    while (result == xpuErrorNotReady &&
           std::chrono::steady_clock::now() < deadline) {
        result = xpuEventQuery(event);
    }
    return result;
}

class PgXpuRuntimeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        int count = 0;
        if (xpuGetDeviceCount(&count) != xpuSuccess || count == 0) {
            GTEST_SKIP() << "no Intel XPU device";
        }
        ASSERT_EQ(xpuSetDevice(0), xpuSuccess);
        ASSERT_EQ(xpuStreamCreateWithFlags(&stream_, xpuStreamNonBlocking),
                  xpuSuccess);
        ASSERT_EQ(xpuEventCreateWithFlags(&event_, xpuEventDisableTiming),
                  xpuSuccess);
    }

    void TearDown() override {
        if (event_) xpuEventDestroy(event_);
        if (stream_) xpuStreamDestroy(stream_);
    }

    xpuStream_t stream_ = nullptr;
    xpuEvent_t event_ = nullptr;
};

TEST_F(PgXpuRuntimeTest, EventQueryReportsAFailureOfTheWorkBeforeTheEvent) {
    failAsynchronously(stream_);
    ASSERT_EQ(xpuEventRecord(event_, stream_), xpuSuccess);
    EXPECT_EQ(queryWhenDone(event_), xpuErrorUnknown);
    EXPECT_EQ(xpuGetLastError(), xpuErrorUnknown);

    // The failure is reported once, and the stream keeps working.
    ASSERT_EQ(xpuEventRecord(event_, stream_), xpuSuccess);
    EXPECT_EQ(queryWhenDone(event_), xpuSuccess);
}

TEST_F(PgXpuRuntimeTest, StreamSynchronizeReportsAnAsynchronousFailure) {
    failAsynchronously(stream_);
    EXPECT_EQ(xpuStreamSynchronize(stream_), xpuErrorUnknown);
    EXPECT_EQ(xpuStreamSynchronize(stream_), xpuSuccess);
}

TEST_F(PgXpuRuntimeTest, DeviceSynchronizeReportsAFailureOnTheDefaultStream) {
    failAsynchronously(nullptr);
    EXPECT_EQ(xpuDeviceSynchronize(), xpuErrorUnknown);
    EXPECT_EQ(xpuDeviceSynchronize(), xpuSuccess);
}

// The worker would send the send buffer as soon as the gate publishes the
// task, so a failed copy into it must stop the gate instead.
TEST_F(PgXpuRuntimeTest, EnqueueGateStopsWhenWorkQueuedBeforeItFailed) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            Task tasks[1];
            failAsynchronously(stream_);
            launchEnqueueTaskKernel(
                /*opType=*/0, /*dataSize=*/0, /*broadcastRoot=*/0,
                /*bufferOffset=*/0, /*submitSequence=*/1,
                /*failedRanksHint=*/nullptr, /*resetFailedRanksHint=*/false,
                /*meta=*/nullptr, /*activeRanks=*/nullptr,
                /*activeRanksMirror=*/nullptr, /*activeRanksCount=*/0, tasks,
                /*taskId=*/0, stream_);
        },
        "the enqueue gate failed, so the operation cannot complete: injected "
        "asynchronous error");
}

// Queues work the device cannot run, a work-group larger than the device
// allows. Behind a held gate, SYCL submits it only when the gate returns, and
// the next submission to the queue then fails.
void failToSubmit(xpuStream_t stream) {
    sycl::queue& queue = pgXpuQueue(stream);
    const size_t group =
        2 *
        queue.get_device().get_info<sycl::info::device::max_work_group_size>();
    queue.parallel_for(sycl::nd_range<1>(group, group),
                       [=](sycl::nd_item<1>) {});
}

// When the work queued behind a collective's last gate, such as its reduction,
// fails before putTaskCuda records the collective's end event, the record
// fails, which release builds do not check, or the event completes without
// that work. Either way the caller's stream, which waits for the end event,
// would go on as if the collective were complete. The check after the record
// must stop the process instead.
TEST_F(PgXpuRuntimeTest, EndEventCheckStopsWhenWorkBehindTheGateFailed) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            Task tasks[1];
            launchEnqueueTaskKernel(
                /*opType=*/0, /*dataSize=*/0, /*broadcastRoot=*/0,
                /*bufferOffset=*/0, /*submitSequence=*/1,
                /*failedRanksHint=*/nullptr, /*resetFailedRanksHint=*/false,
                /*meta=*/nullptr, /*activeRanks=*/nullptr,
                /*activeRanksMirror=*/nullptr, /*activeRanksCount=*/0, tasks,
                /*taskId=*/0, stream_);
            failToSubmit(stream_);  // in place of the reduction
            // The host worker releases the slot. The first event record that
            // fails comes after the gate returned and the submission failed.
            std::atomic_ref<bool>(const_cast<bool&>(tasks[0].active))
                .store(false, std::memory_order_release);
            xpuEvent_t probe = nullptr;
            if (xpuEventCreateWithFlags(&probe, xpuEventDisableTiming) !=
                xpuSuccess) {
                std::_Exit(2);
            }
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(20);
            while (xpuEventRecord(probe, stream_) == xpuSuccess) {
                if (std::chrono::steady_clock::now() > deadline) std::_Exit(2);
            }

            // What putTaskCuda does after the last chunk.
            xpuEventRecord(event_, stream_);
            checkEnqueueEndEvent(stream_, event_);
            xpuStream_t caller = nullptr;
            if (xpuStreamCreateWithFlags(&caller, xpuStreamNonBlocking) ==
                    xpuSuccess &&
                xpuStreamWaitEvent(caller, event_, 0) == xpuSuccess &&
                xpuStreamSynchronize(caller) == xpuSuccess) {
                std::_Exit(3);  // the caller's stream went on
            }
            std::_Exit(2);
        },
        "work queued behind the enqueue gate failed, so the operation cannot "
        "complete");
}

// The PG worker stops before it destroys its enqueue streams, so a gate still
// held then, by a collective that never completed, has nobody to release it,
// and the caller tensors that the work queued behind it writes may already be
// released. Destroying the stream must return without waiting for the gate,
// and without running that work.
TEST_F(PgXpuRuntimeTest, StreamDestroyLeavesAnAbandonedEnqueueGateHeld) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT(
        {
            alarm(20);  // SIGALRM fails the test if a call hangs
            xpuStream_t stream = nullptr;
            if (xpuStreamCreateWithFlags(&stream, xpuStreamNonBlocking) !=
                xpuSuccess) {
                std::_Exit(2);
            }
            sycl::queue& queue = pgXpuQueue(stream);
            int* written = sycl::malloc_host<int>(1, queue);
            if (!written) std::_Exit(2);
            *written = 0;
            Task tasks[1];
            launchEnqueueTaskKernel(
                /*opType=*/0, /*dataSize=*/0, /*broadcastRoot=*/0,
                /*bufferOffset=*/0, /*submitSequence=*/1,
                /*failedRanksHint=*/nullptr, /*resetFailedRanksHint=*/false,
                /*meta=*/nullptr, /*activeRanks=*/nullptr,
                /*activeRanksMirror=*/nullptr, /*activeRanksCount=*/0, tasks,
                /*taskId=*/0, stream);
            // In place of the reduction into a caller tensor.
            queue.single_task([=] { *written = 1; });
            if (xpuStreamDestroy(stream) != xpuSuccess) std::_Exit(3);
            if (std::atomic_ref<int>(*written).load() != 0) {
                std::_Exit(4);  // the work behind the gate ran
            }
            // The device's waits do not wait for the abandoned stream.
            std::_Exit(xpuDeviceSynchronize() == xpuSuccess ? 0 : 5);
        },
        ::testing::ExitedWithCode(0), "");
}

}  // namespace
}  // namespace mooncake
