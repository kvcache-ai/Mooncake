#ifndef MOONCAKE_PG_XPU_QUEUE_H
#define MOONCAKE_PG_XPU_QUEUE_H

// Shared by the two SYCL translation units of the XPU device library.

#include <exception>

#include <sycl/sycl.hpp>

#include "xpu/pg_xpu_runtime.h"

namespace mooncake {

// The queue behind a stream: the queue itself, or the current device's
// default queue for a null stream. The queue is remembered so that
// cudaDeviceSynchronize and cudaFree can wait for it.
sycl::queue& pgXpuQueue(cudaStream_t stream);

// Stops the process when a submission in the worker path fails. putTaskCuda
// has no error path, so a reduction that never ran would otherwise complete
// with wrong data, and a gate that never published its task would leave the
// caller waiting for the worker forever.
[[noreturn]] void pgXpuLaunchFailed(const char* kernel,
                                    const std::exception& e);

}  // namespace mooncake

#endif  // MOONCAKE_PG_XPU_QUEUE_H
