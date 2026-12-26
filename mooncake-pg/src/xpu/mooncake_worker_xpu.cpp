// mooncake_worker_xpu.cpp — the PG worker kernels and their launch wrappers
// for Intel XPU (SYCL), the counterpart of mooncake_worker.cu.
//
// The CUDA enqueue kernel publishes the task to the host worker, then holds
// its stream by spinning until the worker has moved the chunk. On Intel GPUs
// that would stall the process: the kernels of all of a process's queues on a
// device share the device's compute engine, so while one of them spins, no
// other kernel of the process runs on that device, neither another
// collective's nor the application's. Copies that the driver runs on the copy
// engine, such as the transport's copies to a peer GPU, are not stalled, and
// neither are other processes' kernels. On XPU the launch instead
// waits for the work queued before the gate and publishes the task itself,
// which costs the caller no more than on CUDA, where putTaskCuda waits for the
// gate to publish. A SYCL host task then holds the stream: the SYCL runtime
// keeps the work queued behind it until it returns, and the device stays free
// meanwhile.
//
// The SYCL runtime runs host tasks on a pool of SYCL_QUEUE_THREAD_POOL_SIZE
// threads, one by default. A held gate keeps a pool thread busy until the
// worker releases its task, and a released gate still needs a thread to return
// before the work queued behind it runs. With one thread, a collective held on
// one task slot would stop a multi-chunk collective on the other slot after
// its first chunk, and two groups that two ranks issue in opposite orders
// would deadlock. This library therefore raises the pool size when it loads
// (see kPgXpuMinHostTaskThreads). The device cannot hold the stream instead:
// it has one compute engine, and a wait there on a host-signalled Level Zero
// event stalls the kernels of the process's other queues, as a spinning kernel
// does.

#include <mooncake_worker_kernels.cuh>

#include <sycl/sycl.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>

#include "pg_xpu_queue.h"

namespace mooncake {
namespace {

// Set when this library is unloaded at process exit. A gate still held then,
// by a collective that never completed, is released: the SYCL runtime waits
// for running host tasks when it shuts down, after this library's static
// objects are destroyed. The work queued behind it then runs while the process
// exits.
std::atomic<bool> g_unloading{false};
struct UnloadFlag {
    ~UnloadFlag() { g_unloading.store(true, std::memory_order_relaxed); }
} g_unload_flag;

// The SYCL runtime reads the host-task pool size when it runs its first host
// task, so setting it while this library loads takes effect unless the process
// has run a host task before.
struct HostTaskPoolSize {
    HostTaskPoolSize() {
        setenv(kPgXpuHostTaskPoolEnv, kPgXpuDefaultHostTaskThreads,
               /*overwrite=*/0);
    }
} g_host_task_pool_size;

// The active-rank flags and the read counts are host memory that the host
// worker or peers write. Writes over PCIe do not update this GPU's caches, so
// the kernels read and write those words uncached (hint 0x7: uncached at
// L1-L3) and order them with system-scope fences.
template <typename T>
inline T loadUncached(const T* ptr) {
#ifdef __SYCL_DEVICE_ONLY__
    return *reinterpret_cast<const volatile T*>(
        __builtin_intel_sycl_ptr_annotation(const_cast<T*>(ptr),
                                            "sycl-cache-read-hint", 0x7));
#else
    return *ptr;
#endif
}

template <typename T>
inline void storeUncached(T* ptr, T value) {
#ifdef __SYCL_DEVICE_ONLY__
    *reinterpret_cast<volatile T*>(__builtin_intel_sycl_ptr_annotation(
        ptr, "sycl-cache-write-hint", 0x7)) = value;
#else
    *ptr = value;
#endif
}

inline void fenceRelease() {
    sycl::atomic_fence(sycl::memory_order::release, sycl::memory_scope::system);
}

inline void fenceAcquire() {
    sycl::atomic_fence(sycl::memory_order::acquire, sycl::memory_scope::system);
}

class ActiveRanksMirrorKernel;
class ReadDoneKernel;
template <typename scalar_t>
class ReduceKernel;

constexpr size_t kReduceGroups = 64;
constexpr size_t kReduceGroupSize = 256;

// Publishes the task to the host worker.
void publishTask(int opType, size_t dataSize, int64_t broadcastRoot,
                 int bufferOffset, uint64_t submitSequence,
                 int32_t* failedRanksHint, bool resetFailedRanksHint,
                 uint64_t peerCopyMask, uint64_t peerTableVersion, void* meta,
                 Task* task) {
    task->opType = opType;
    task->dataSize = dataSize;
    task->broadcastRoot = broadcastRoot;
    task->bufferOffset = bufferOffset;
    task->submitSequence = submitSequence;
    task->failedRanksHint = failedRanksHint;
    task->resetFailedRanksHint = resetFailedRanksHint;
    task->peerCopyMask = peerCopyMask;
    task->peerTableVersion = peerTableVersion;
    task->peerCopyAllowed = 0;
    task->peerCopyPhase = kPeerCopyPending;
    task->transferGroupMeta = meta;

    // Publish task metadata before notifying the host worker thread.
    std::atomic_ref<bool> active(const_cast<bool&>(task->active));
    active.store(true, std::memory_order_release);
}

// Waits until the host worker releases the slot. The gate of a collective that
// never completes is not released: the worker stops before its owner destroys
// the enqueue streams, and xpuStreamDestroy then leaves the stream held rather
// than run the work queued behind the gate, which writes caller tensors that
// the PG backend may have released at shutdown. Such a gate keeps its host-task
// thread until the process exits.
void holdUntilReleased(Task* task) {
    std::atomic_ref<bool> active(const_cast<bool&>(task->active));
    // The worker takes microseconds to milliseconds: spin briefly, then
    // yield the core.
    for (int spins = 0; active.load(std::memory_order_acquire); ++spins) {
        if (g_unloading.load(std::memory_order_relaxed)) return;
        if (spins < 1024) {
            __builtin_ia32_pause();
        } else {
            std::this_thread::yield();
        }
    }
}

// What the CUDA enqueue kernel does once released: copy the active-rank flags
// to the device mirror when the host requested it, and publish that.
void updateActiveRanksMirror(bool* activeRanks, int32_t* activeRanksMirror,
                             size_t activeRanksCount, Task* task) {
    const uint64_t mirrorUpdateGeneration =
        loadUncached(&task->activeRanksMirrorRequestGeneration);
    const uint64_t appliedMirrorUpdateGeneration =
        loadUncached(&task->activeRanksMirrorAppliedGeneration);
    if (mirrorUpdateGeneration == appliedMirrorUpdateGeneration) return;
    for (size_t rank = 0; rank < activeRanksCount; ++rank) {
        activeRanksMirror[rank] = loadUncached(&activeRanks[rank]) ? 1 : 0;
    }
    fenceRelease();
    storeUncached(&task->activeRanksMirrorAppliedGeneration,
                  mirrorUpdateGeneration);
}

// Counts a read of a buffer half. The count is host memory that peers read.
void readDone(uint32_t* halfReads) {
    storeUncached(halfReads, loadUncached(halfReads) + 1);
    fenceRelease();
}

template <typename scalar_t>
void launchReduce(scalar_t* dst, const scalar_t* src, size_t numElements,
                  size_t numRanks, int op, bool* activeRanks,
                  xpuStream_t stream) {
    // BFloat16 accumulates in float, like the MUSA kernel; every other type
    // keeps its own precision.
    constexpr bool kIsBf16 =
        std::is_same_v<scalar_t, sycl::ext::oneapi::bfloat16>;
    using acc_t = std::conditional_t<kIsBf16, float, scalar_t>;

    try {
        pgXpuQueue(stream).submit([&](sycl::handler& cgh) {
            // The host changes the flags between collectives; stage them once
            // per work-group.
            sycl::local_accessor<bool, 1> active(
                sycl::range<1>(std::max<size_t>(numRanks, 1)), cgh);
            cgh.parallel_for<ReduceKernel<scalar_t>>(
                sycl::nd_range<1>(kReduceGroups * kReduceGroupSize,
                                  kReduceGroupSize),
                [=](sycl::nd_item<1> item) {
                    for (size_t rank = item.get_local_id(0); rank < numRanks;
                         rank += kReduceGroupSize) {
                        active[rank] = loadUncached(&activeRanks[rank]);
                    }
                    sycl::group_barrier(item.get_group());
                    // Peers wrote src over PCIe, which bypasses this GPU's
                    // caches; read it fresh.
                    fenceAcquire();

                    for (size_t elem = item.get_global_id(0);
                         elem < numElements; elem += item.get_global_range(0)) {
                        bool valid = false;
                        acc_t acc = 0;
                        for (size_t rank = 0; rank < numRanks; ++rank) {
                            if (!active[rank]) continue;
                            const acc_t val = static_cast<acc_t>(
                                src[rank * numElements + elem]);
                            if (!valid) {
                                acc = val;
                                valid = true;
                                continue;
                            }
                            switch (op) {
                                case 0:  // SUM
                                    acc += val;
                                    break;
                                case 2:  // PRODUCT
                                    acc *= val;
                                    break;
                                case 3:  // MIN
                                    acc = acc < val ? acc : val;
                                    break;
                                case 4:  // MAX
                                    acc = val < acc ? acc : val;
                                    break;
                                default:
                                    break;
                            }
                        }
                        dst[elem] = static_cast<scalar_t>(acc);
                    }
                });
        });
    } catch (const std::exception& e) {
        pgXpuLaunchFailed("launching reduceKernel", e);
    }
}

}  // namespace

// Peer copies of collective chunks are CUDA-only (putTaskCuda prepares them
// only under USE_CUDA), so on XPU peerCopyMask is 0 and holdsPeerCopies false:
// the host worker sends every piece through TENT.
void launchEnqueueTaskKernel(int opType, size_t dataSize, int64_t broadcastRoot,
                             int bufferOffset, uint64_t submitSequence,
                             int32_t* failedRanksHint,
                             bool resetFailedRanksHint, uint64_t peerCopyMask,
                             uint64_t peerTableVersion, bool holdsPeerCopies,
                             void* meta, bool* activeRanks,
                             int32_t* activeRanksMirror,
                             size_t activeRanksCount, Task* tasks,
                             size_t taskId, xpuStream_t stream) {
    (void)holdsPeerCopies;
    Task* task = tasks + taskId;
    try {
        sycl::queue& queue = pgXpuQueue(stream);
        auto state = pgXpuStreamState(stream);
        // The worker reads the send buffer as soon as the task is published,
        // and the slot's previous task is released by the host task queued
        // after it, so the queue is drained before the task is published.
        // wait_and_throw() also reports work on the queue that failed
        // asynchronously, such as the copy into the send buffer; wait() would
        // leave it pending, and the worker would send stale data. A copy that
        // failed to submit, or the stream's wait for the caller's work, never
        // ran at all; the stream keeps that failure.
        queue.wait_and_throw();
        pgXpuThrowIfSubmissionFailed(*state);
        publishTask(opType, dataSize, broadcastRoot, bufferOffset,
                    submitSequence, failedRanksHint, resetFailedRanksHint,
                    peerCopyMask, peerTableVersion, meta, task);
        // Counted until it returns, so xpuStreamDestroy can tell a gate that
        // nobody will release.
        state->gates.fetch_add(1, std::memory_order_relaxed);
        queue.submit([&](sycl::handler& cgh) {
            cgh.host_task([task, state] {
                holdUntilReleased(task);
                state->gates.fetch_sub(1, std::memory_order_release);
            });
        });
        if (activeRanksMirror) {
            queue.single_task<ActiveRanksMirrorKernel>([=] {
                updateActiveRanksMirror(activeRanks, activeRanksMirror,
                                        activeRanksCount, task);
            });
        }
    } catch (const std::exception& e) {
        pgXpuLaunchFailed("the enqueue gate", e);
    }
}

void launchReadDoneKernel(uint32_t* halfReads, xpuStream_t stream) {
    try {
        pgXpuQueue(stream).single_task<ReadDoneKernel>(
            [=] { readDone(halfReads); });
    } catch (const std::exception& e) {
        pgXpuLaunchFailed("launching readDoneKernel", e);
    }
}

// The SYCL runtime submits the work queued behind a gate, such as the
// reduction and the copies out of the receive buffer, when the gate returns.
// If it cannot submit a command, the commands queued after it by then never
// run, and it keeps the failure as an asynchronous error of the queue. The
// next submission to the queue fails; later ones run, without the failed
// command. The next chunk's gate reports such a failure for the chunk before
// it: wait_and_throw() throws. After the last chunk, putTaskCuda records the
// end event that the caller's stream waits for, and calls this. The work
// behind the last gate fails either before the record, and then the record
// fails or the event completes without that work, so the caller's stream
// would go on and read the collective's output; or after it, and then the end
// event never completes, so whatever waits for it would wait forever. So the
// process stops if the queue holds an asynchronous error, the end event was
// not recorded, a copy queued after the last gate failed to submit, or the
// caller's stream could not wait for the end event. Then a thread of the
// runtime watches the queue until the end event completes, and stops the
// process if the queue reports an asynchronous error first. Nothing here
// waits for the device.
void checkEnqueueEndEvent(xpuStream_t stream, xpuEvent_t endEvent,
                          bool callerWaits) {
    constexpr const char* kWhat = "work queued behind the enqueue gate";
    sycl::queue& queue = pgXpuQueue(stream);
    auto state = pgXpuStreamState(stream);
    try {
        queue.throw_asynchronous();
        pgXpuThrowIfSubmissionFailed(*state);
        if (!pgXpuEventRecorded(endEvent)) {
            throw std::runtime_error(
                "the collective's end event was not recorded");
        }
    } catch (const std::exception& e) {
        pgXpuLaunchFailed(kWhat, e);
    }
    if (!callerWaits) {
        pgXpuLaunchFailed("the caller's stream waiting for the collective",
                          std::runtime_error("xpuStreamWaitEvent failed on "
                                             "the collective's end event"));
    }
    pgXpuWatchUntilComplete(queue, endEvent, std::move(state), kWhat);
}

#define DEF_LAUNCH_REDUCE(scalar_t, suffix)                               \
    void launchReduceKernel_##suffix(                                     \
        scalar_t* dst, const scalar_t* src, size_t numElements,           \
        size_t numRanks, int op, bool* activeRanks, xpuStream_t stream) { \
        launchReduce(dst, src, numElements, numRanks, op, activeRanks,    \
                     stream);                                             \
    }

DEF_LAUNCH_REDUCE(uint8_t, uint8)
DEF_LAUNCH_REDUCE(int8_t, int8)
DEF_LAUNCH_REDUCE(int16_t, int16)
DEF_LAUNCH_REDUCE(int, int32)
DEF_LAUNCH_REDUCE(int64_t, int64)
DEF_LAUNCH_REDUCE(float, float)
DEF_LAUNCH_REDUCE(double, double)
DEF_LAUNCH_REDUCE(bool, bool)

#undef DEF_LAUNCH_REDUCE

void launchReduceKernel_fp16(void* dst, const void* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             xpuStream_t stream) {
    launchReduce(static_cast<sycl::half*>(dst),
                 static_cast<const sycl::half*>(src), numElements, numRanks, op,
                 activeRanks, stream);
}

void launchReduceKernel_bf16(void* dst, const void* src, size_t numElements,
                             size_t numRanks, int op, bool* activeRanks,
                             xpuStream_t stream) {
    using bf16 = sycl::ext::oneapi::bfloat16;
    launchReduce(static_cast<bf16*>(dst), static_cast<const bf16*>(src),
                 numElements, numRanks, op, activeRanks, stream);
}

void preloadReduceKernels() {
    // Load the reduce and read-done kernels on the current device now, as the
    // CUDA build does, so the first collective does not pay for it. Empty
    // launches put the programs in the SYCL runtime's cache for this context
    // and device.
    // The launches go to the current device's default queue, and only that
    // queue is waited for: xpuFreeHost would wait for every queue of the
    // device, including the gates of other groups' collectives.
    sycl::queue& queue = pgXpuQueue(nullptr);
    void* scratch = nullptr;
    try {
        scratch = sycl::malloc_host(sizeof(uint32_t), queue);
    } catch (const sycl::exception&) {
    }
    if (!scratch) return;  // the kernels load at their first launch instead
    using bf16 = sycl::ext::oneapi::bfloat16;
    launchReadDoneKernel(static_cast<uint32_t*>(scratch), nullptr);
    launchReduce<uint8_t>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<int8_t>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<int16_t>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<int>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<int64_t>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<float>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<bool>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    launchReduce<bf16>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    // SYCL rejects the double or half kernel on a device without fp64 (such as
    // the Arc A-series) or fp16, even with no elements, and a rejected launch
    // stops the process. Collectives of other types still run there.
    const sycl::device device = queue.get_device();
    if (device.has(sycl::aspect::fp64)) {
        launchReduce<double>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    }
    if (device.has(sycl::aspect::fp16)) {
        launchReduce<sycl::half>(nullptr, nullptr, 0, 0, 0, nullptr, nullptr);
    }
    // A failed preload is not an error, and wait_and_throw() takes its errors
    // off the queue, where they would fail a later, unrelated call.
    try {
        queue.wait_and_throw();
    } catch (const std::exception&) {
    }
    sycl::free(scratch, queue);
}

}  // namespace mooncake
