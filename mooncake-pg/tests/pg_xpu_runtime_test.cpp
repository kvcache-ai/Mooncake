// Mooncake PG's Intel XPU runtime must report work that fails after it was
// enqueued. SYCL reports such a failure, for example a kernel it enqueues once
// the host task before it returns, as an asynchronous error; a host task that
// throws produces one. Needs an Intel GPU, and skips without one.

#include <gtest/gtest.h>
#include <level_zero/ze_api.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <sycl/ext/oneapi/backend/level_zero.hpp>
#include <sycl/sycl.hpp>
#include <thread>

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

// xpuMalloc allocates with Level Zero rather than through SYCL. The runtime
// copies and fills with kernels only memory that SYCL reports as device memory
// of the queue's device, and hands other memory to queue.memcpy, which can
// hang (see copyOnStream). SYCL must therefore report this memory as device
// memory of the current device, and copies and fills through it must work.
TEST_F(PgXpuRuntimeTest, MallocReturnsDeviceMemoryOfTheCurrentDevice) {
    constexpr size_t kBytes = 1 << 20;
    void* a = nullptr;
    void* b = nullptr;
    uint8_t* host = nullptr;
    ASSERT_EQ(xpuMalloc(&a, kBytes), xpuSuccess);
    ASSERT_EQ(xpuMalloc(&b, kBytes), xpuSuccess);
    ASSERT_EQ(xpuHostAlloc(reinterpret_cast<void**>(&host), kBytes, 0),
              xpuSuccess);
    const sycl::queue& queue = pgXpuQueue(stream_);
    for (void* ptr : {a, b}) {
        EXPECT_EQ(sycl::get_pointer_type(ptr, queue.get_context()),
                  sycl::usm::alloc::device);
        EXPECT_EQ(sycl::get_pointer_device(ptr, queue.get_context()),
                  queue.get_device());
    }

    for (size_t i = 0; i < kBytes; ++i) host[i] = static_cast<uint8_t>(i * 7);
    ASSERT_EQ(xpuMemcpyAsync(a, host, kBytes, xpuMemcpyHostToDevice, stream_),
              xpuSuccess);
    ASSERT_EQ(xpuMemcpyAsync(b, a, kBytes, xpuMemcpyDeviceToDevice, stream_),
              xpuSuccess);
    ASSERT_EQ(xpuMemsetAsync(b, 0x5a, 4096, stream_), xpuSuccess);
    ASSERT_EQ(xpuMemsetAsync(host, 0, kBytes, stream_), xpuSuccess);
    ASSERT_EQ(xpuMemcpyAsync(host, b, kBytes, xpuMemcpyDeviceToHost, stream_),
              xpuSuccess);
    ASSERT_EQ(xpuStreamSynchronize(stream_), xpuSuccess);
    size_t wrong = 0;
    for (size_t i = 0; i < kBytes; ++i) {
        const uint8_t expected = i < 4096 ? 0x5a : static_cast<uint8_t>(i * 7);
        if (host[i] != expected) ++wrong;
    }
    EXPECT_EQ(wrong, 0u);

    EXPECT_EQ(xpuFree(a), xpuSuccess);
    EXPECT_EQ(xpuFree(b), xpuSuccess);
    EXPECT_EQ(xpuFree(nullptr), xpuSuccess);
    EXPECT_EQ(xpuFreeHost(host), xpuSuccess);
}

// sycl::malloc_device allocates more than the device's maxMemAllocSize, so a
// P2P pool set that large must still allocate. A B60 allows almost all of its
// memory in one allocation, so there the test needs a lower limit from the
// compute runtime: NEOReadDebugKeys=1 OverrideMaxMemAllocSizeMb=1024.
TEST_F(PgXpuRuntimeTest, MallocAllocatesMoreThanTheDeviceAllocationLimit) {
    const sycl::queue& queue = pgXpuQueue(stream_);
    ze_device_properties_t properties{};
    properties.stype = ZE_STRUCTURE_TYPE_DEVICE_PROPERTIES;
    ASSERT_EQ(zeDeviceGetProperties(
                  sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                      queue.get_device()),
                  &properties),
              ZE_RESULT_SUCCESS);
    constexpr size_t kTail = 4096;
    const size_t bytes = properties.maxMemAllocSize + (2u << 20);
    const uint64_t memory =
        queue.get_device().get_info<sycl::info::device::global_mem_size>();
    if (bytes > memory / 4 * 3) {
        GTEST_SKIP() << "maxMemAllocSize " << properties.maxMemAllocSize
                     << " is too close to the device memory " << memory
                     << "; lower it with NEOReadDebugKeys=1 "
                        "OverrideMaxMemAllocSizeMb=1024";
    }
    void* ptr = nullptr;
    ASSERT_EQ(xpuMalloc(&ptr, bytes), xpuSuccess)
        << "maxMemAllocSize " << properties.maxMemAllocSize;
    uint8_t* host = nullptr;
    ASSERT_EQ(xpuHostAlloc(reinterpret_cast<void**>(&host), kTail, 0),
              xpuSuccess);
    uint8_t* tail = static_cast<uint8_t*>(ptr) + bytes - kTail;
    ASSERT_EQ(xpuMemsetAsync(tail, 0x3c, kTail, stream_), xpuSuccess);
    ASSERT_EQ(xpuMemsetAsync(host, 0, kTail, stream_), xpuSuccess);
    ASSERT_EQ(xpuMemcpyAsync(host, tail, kTail, xpuMemcpyDeviceToHost, stream_),
              xpuSuccess);
    ASSERT_EQ(xpuStreamSynchronize(stream_), xpuSuccess);
    size_t wrong = 0;
    for (size_t i = 0; i < kTail; ++i) {
        if (host[i] != 0x3c) ++wrong;
    }
    EXPECT_EQ(wrong, 0u);
    EXPECT_EQ(xpuFree(ptr), xpuSuccess);
    EXPECT_EQ(xpuFreeHost(host), xpuSuccess);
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
                /*peerCopyMask=*/0, /*peerTableVersion=*/0,
                /*holdsPeerCopies=*/false,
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
                /*peerCopyMask=*/0, /*peerTableVersion=*/0,
                /*holdsPeerCopies=*/false,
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
            checkEnqueueEndEvent(stream_, event_, /*callerWaits=*/true);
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

// Holds stream with an enqueue gate on the slot of tasks[0], as putTaskCuda
// does for each chunk.
void launchGate(Task* tasks, xpuStream_t stream) {
    launchEnqueueTaskKernel(
        /*opType=*/0, /*dataSize=*/0, /*broadcastRoot=*/0,
        /*bufferOffset=*/0, /*submitSequence=*/1,
        /*failedRanksHint=*/nullptr, /*resetFailedRanksHint=*/false,
        /*peerCopyMask=*/0, /*peerTableVersion=*/0,
        /*holdsPeerCopies=*/false,
        /*meta=*/nullptr, /*activeRanks=*/nullptr,
        /*activeRanksMirror=*/nullptr, /*activeRanksCount=*/0, tasks,
        /*taskId=*/0, stream);
}

// What the host worker does once it has moved the chunk.
void releaseGate(Task* tasks) {
    std::atomic_ref<bool>(const_cast<bool&>(tasks[0].active))
        .store(false, std::memory_order_release);
}

// When the work behind the last gate fails after checkEnqueueEndEvent
// returned, the end event, queued before the failure, never completes, and
// the caller would wait for it forever. The runtime must keep watching the
// queue and stop the process when the failure arrives.
TEST_F(PgXpuRuntimeTest, EndEventWatchStopsWhenWorkBehindTheGateFailsLater) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            Task tasks[1];
            launchGate(tasks, stream_);
            failToSubmit(stream_);  // in place of the reduction
            if (xpuEventRecord(event_, stream_) != xpuSuccess) std::_Exit(2);
            checkEnqueueEndEvent(stream_, event_, /*callerWaits=*/true);
            releaseGate(tasks);  // the failure comes now
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(20);
            while (std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            std::_Exit(3);  // nothing reported the failure
        },
        "work queued behind the enqueue gate failed, so the operation cannot "
        "complete");
}

// A copy into the send buffer that failed to submit returns an error, which
// release builds do not check. The gate must not publish the task, or the
// worker would send the send buffer's stale contents.
TEST_F(PgXpuRuntimeTest, EnqueueGateStopsWhenACopyIntoItsStreamFailed) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            int dst = 0;
            if (xpuMemcpyAsync(&dst, nullptr, sizeof(dst),
                               xpuMemcpyDeviceToDevice,
                               stream_) == xpuSuccess) {
                std::_Exit(2);
            }
            Task tasks[1];
            launchGate(tasks, stream_);
            std::_Exit(3);  // the gate published the task
        },
        "the enqueue gate failed, so the operation cannot complete: "
        "xpuMemcpyAsync failed");
}

// A copy out of the receive buffer after the last gate that failed to submit
// never runs, so the collective must not complete.
TEST_F(PgXpuRuntimeTest, EndEventCheckStopsWhenACopyAfterTheLastGateFailed) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            Task tasks[1];
            launchGate(tasks, stream_);
            releaseGate(tasks);
            if (xpuMemsetAsync(nullptr, 0, 16, stream_) == xpuSuccess) {
                std::_Exit(2);
            }
            if (xpuEventRecord(event_, stream_) != xpuSuccess) std::_Exit(2);
            checkEnqueueEndEvent(stream_, event_, /*callerWaits=*/true);
            std::_Exit(3);  // the collective would complete
        },
        "work queued behind the enqueue gate failed, so the operation cannot "
        "complete: xpuMemsetAsync failed");
}

// When the caller's stream could not be made to wait for the end event, it
// would read the collective's output at once.
TEST_F(PgXpuRuntimeTest, EndEventCheckStopsWhenTheCallerCannotWait) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            if (xpuEventRecord(event_, stream_) != xpuSuccess) std::_Exit(2);
            checkEnqueueEndEvent(stream_, event_, /*callerWaits=*/false);
            std::_Exit(3);
        },
        "the caller's stream waiting for the collective failed, so the "
        "operation cannot complete");
}

// putTaskCuda records an event on the caller's stream and makes the enqueue
// stream wait for it, so that the copy into the send buffer comes after the
// caller's work. If the record failed, the wait would do nothing, and release
// builds check neither result: the wait must fail, and the gate must stop.
TEST_F(PgXpuRuntimeTest, EnqueueGateStopsWhenItsStreamWaitedForAFailedRecord) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            xpuStream_t caller = nullptr;
            if (xpuStreamCreateWithFlags(&caller, xpuStreamNonBlocking) !=
                xpuSuccess) {
                std::_Exit(2);
            }
            // Make the caller's next submission fail, as in the test above
            // that records the end event after a failure.
            Task held[1];
            launchGate(held, caller);
            failToSubmit(caller);
            releaseGate(held);
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(20);
            while (xpuEventRecord(event_, caller) == xpuSuccess) {
                if (std::chrono::steady_clock::now() > deadline) std::_Exit(2);
            }
            // The injected kernel's asynchronous error, which the gate would
            // report too, is not what this test checks.
            for (xpuStream_t stream : {caller, stream_}) {
                try {
                    pgXpuQueue(stream).throw_asynchronous();
                } catch (const std::exception&) {
                }
            }
            if (xpuStreamWaitEvent(stream_, event_, 0) == xpuSuccess) {
                std::_Exit(4);  // the wait did nothing
            }
            Task tasks[1];
            launchGate(tasks, stream_);
            std::_Exit(3);  // the gate published the task
        },
        "the enqueue gate failed, so the operation cannot complete: "
        "xpuStreamWaitEvent failed");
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
                /*peerCopyMask=*/0, /*peerTableVersion=*/0,
                /*holdsPeerCopies=*/false,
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

// Two ranks' float contributions, summed as the host worker reduces a chunk.
// Returns how many elements are wrong.
size_t wrongSumOfTwoRanks(xpuStream_t stream) {
    constexpr size_t kElems = 4096;
    constexpr size_t kRanks = 2;
    float* src = nullptr;
    float* dst = nullptr;
    bool* active = nullptr;
    if (xpuHostAlloc(reinterpret_cast<void**>(&src),
                     kRanks * kElems * sizeof(float), 0) != xpuSuccess ||
        xpuHostAlloc(reinterpret_cast<void**>(&dst), kElems * sizeof(float),
                     0) != xpuSuccess ||
        xpuHostAlloc(reinterpret_cast<void**>(&active), kRanks * sizeof(bool),
                     0) != xpuSuccess) {
        return kElems;
    }
    for (size_t rank = 0; rank < kRanks; ++rank) {
        active[rank] = true;
        for (size_t i = 0; i < kElems; ++i) {
            src[rank * kElems + i] = static_cast<float>(i + 1000 * rank);
        }
    }
    launchReduceKernel_float(dst, src, kElems, kRanks, /*op=SUM*/ 0, active,
                             stream);
    size_t wrong = kElems;
    if (xpuStreamSynchronize(stream) == xpuSuccess) {
        wrong = 0;
        for (size_t i = 0; i < kElems; ++i) {
            if (dst[i] != static_cast<float>(2 * i + 1000)) ++wrong;
        }
    }
    xpuFreeHost(src);
    xpuFreeHost(dst);
    xpuFreeHost(active);
    return wrong;
}

// A GPU communicator preloads every reduction when it is created. GPUs without
// fp64, such as the Arc A-series, or without fp16 run the integer and float
// collectives, but SYCL rejects the double or half reduction there even with
// no elements, so the preload must not stop the process for it. A collective
// of that dtype still stops at its own launch. Needs such a GPU, and skips on
// one with both.
TEST_F(PgXpuRuntimeTest, PreloadSkipsReductionsTheDeviceCannotRun) {
    const sycl::device device = pgXpuQueue(stream_).get_device();
    const bool fp64 = device.has(sycl::aspect::fp64);
    const bool fp16 = device.has(sycl::aspect::fp16);
    if (fp64 && fp16) {
        GTEST_SKIP() << "the device has fp64 and fp16; needs one without "
                        "either, such as an Arc A-series GPU";
    }
    preloadReduceKernels();
    EXPECT_EQ(wrongSumOfTwoRanks(stream_), 0u);
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    if (!fp64) {
        EXPECT_DEATH(launchReduceKernel_double(nullptr, nullptr, 0, 0, 0,
                                               nullptr, stream_),
                     "launching reduceKernel failed");
    }
    if (!fp16) {
        EXPECT_DEATH(launchReduceKernel_fp16(nullptr, nullptr, 0, 0, 0, nullptr,
                                             stream_),
                     "launching reduceKernel failed");
    }
}

}  // namespace
}  // namespace mooncake
