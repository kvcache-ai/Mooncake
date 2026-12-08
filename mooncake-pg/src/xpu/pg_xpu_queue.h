#ifndef MOONCAKE_PG_XPU_QUEUE_H
#define MOONCAKE_PG_XPU_QUEUE_H

// Shared by the two SYCL translation units of the XPU device library.

#include <atomic>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>

#include <sycl/sycl.hpp>

#include "xpu/pg_xpu_runtime.h"

namespace mooncake {

// The queue behind a stream: the queue itself, or the current device's
// default queue for a null stream. The queue is remembered so that
// xpuDeviceSynchronize and xpuFree can wait for it.
sycl::queue& pgXpuQueue(xpuStream_t stream);

// What the runtime keeps about a stream besides its queue, from the first
// call that needs it until xpuStreamDestroy.
struct PgXpuStreamState {
    // The enqueue gates on the stream that were submitted and have not
    // returned. launchEnqueueTaskKernel adds one before it submits a gate, and
    // the gate subtracts it when it returns. xpuStreamDestroy reads it: a gate
    // that has not returned by then is never released, and the stream is left
    // held.
    std::atomic<int> gates{0};
    // Set when xpuStreamDestroy left the stream held.
    std::atomic<bool> abandoned{false};
    // Set by the first call that failed to submit work to the stream:
    // xpuMemcpyAsync, xpuMemsetAsync, xpuEventRecord, or xpuStreamWaitEvent,
    // which also fails for an event whose last record failed. The call returns
    // an error, but PG's worker path checks these results only in debug builds
    // (PG_ASSERT_CUDA, PG_ASSERT_OK), and the work it was to queue never runs.
    // failure, written once before failed is set, says which call failed.
    std::atomic<bool> failed{false};
    std::string failure;
};

std::shared_ptr<PgXpuStreamState> pgXpuStreamState(xpuStream_t stream);

// Throws the stream's first failed submission, if one failed.
inline void pgXpuThrowIfSubmissionFailed(const PgXpuStreamState& state) {
    if (state.failed.load(std::memory_order_acquire)) {
        throw std::runtime_error(state.failure);
    }
}

// Whether xpuEventRecord has recorded the event. It leaves the event as it was
// when it cannot submit the event's barrier.
bool pgXpuEventRecorded(xpuEvent_t event);

// Watches the stream until the recorded event completes, without waiting for
// it, and stops the process (pgXpuLaunchFailed with what) if the stream
// reports an asynchronous error first. A thread of the runtime checks the
// watched streams every 10 ms, and sleeps once no watch has been open for
// that long.
void pgXpuWatchUntilComplete(sycl::queue& queue, xpuEvent_t event,
                             std::shared_ptr<const PgXpuStreamState> state,
                             const char* what);

// Stops the process when work in the worker path fails: a submission, the work
// queued before an enqueue gate, or the work queued behind a collective's last
// gate (checkEnqueueEndEvent). putTaskCuda has no error path, so a reduction
// that never ran would otherwise complete with wrong data, a failed copy into
// the send buffer would be sent, and a gate that never published its task, or
// an end event that never completes, would leave the caller waiting forever.
[[noreturn]] void pgXpuLaunchFailed(const char* what, const std::exception& e);

}  // namespace mooncake

#endif  // MOONCAKE_PG_XPU_QUEUE_H
