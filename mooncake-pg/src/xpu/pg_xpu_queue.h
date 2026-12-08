#ifndef MOONCAKE_PG_XPU_QUEUE_H
#define MOONCAKE_PG_XPU_QUEUE_H

// Shared by the two SYCL translation units of the XPU device library.

#include <atomic>
#include <exception>
#include <memory>

#include <sycl/sycl.hpp>

#include "xpu/pg_xpu_runtime.h"

namespace mooncake {

// The queue behind a stream: the queue itself, or the current device's
// default queue for a null stream. The queue is remembered so that
// xpuDeviceSynchronize and xpuFree can wait for it.
sycl::queue& pgXpuQueue(xpuStream_t stream);

// Set when xpuStreamDestroy is called for the stream, before it waits for the
// stream's work. A host task that holds the stream until another thread
// releases it returns once this is set: the thread that would release it has
// stopped by the time the stream's owner destroys the stream.
std::shared_ptr<const std::atomic<bool>> pgXpuStreamClosing(xpuStream_t stream);

// Whether xpuEventRecord has recorded the event. It leaves the event as it was
// when it cannot submit the event's barrier.
bool pgXpuEventRecorded(xpuEvent_t event);

// Stops the process when work in the worker path fails: a submission, the work
// queued before an enqueue gate, or after a collective's last chunk, the work
// queued behind its gate (checkEnqueueEndEvent). putTaskCuda has no error path,
// so a reduction that never ran would otherwise complete with wrong data, a
// failed copy into the send buffer would be sent, and a gate that never
// published its task would leave the caller waiting for the worker forever.
[[noreturn]] void pgXpuLaunchFailed(const char* what, const std::exception& e);

}  // namespace mooncake

#endif  // MOONCAKE_PG_XPU_QUEUE_H
