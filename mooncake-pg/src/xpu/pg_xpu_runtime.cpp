// The CUDA-style runtime subset declared in xpu/pg_xpu_runtime.h, over SYCL.

#include "xpu/pg_xpu_runtime.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "pg_xpu_queue.h"

struct MooncakePgXpuEvent {
    sycl::event event;
    bool recorded = false;
};

namespace mooncake {
namespace {

// This library logs to stderr instead of through glog. The wheel adds the
// device libraries after auditwheel has repaired the others, so a glog
// dependency here would name a library the wheel ships only under another
// name.
void logToStderr(const std::string& message) {
    std::fprintf(stderr, "Mooncake PG (XPU): %s\n", message.c_str());
}

// The async_handler of the queues this runtime creates. SYCL reports a
// command that fails after its submission returned as an asynchronous error;
// a kernel queued behind a host task, for example, is enqueued only once the
// host task returns. wait() and event status queries leave the error pending,
// and wait_and_throw() passes it to this handler. Rethrowing makes
// wait_and_throw() fail, as it does on PyTorch's XPU queues; without a
// handler, SYCL's default one would terminate the process.
void rethrowAsyncError(sycl::exception_list errors) {
    if (errors.size() > 0) std::rethrow_exception(*errors.begin());
}

std::unique_ptr<sycl::queue> newQueue(const sycl::context& context,
                                      const sycl::device& device) {
    return std::make_unique<sycl::queue>(context, device, rethrowAsyncError,
                                         sycl::property::queue::in_order{});
}

struct XpuRuntime {
    std::vector<sycl::device> devices;
    sycl::context context;
    // One in-order queue per device for calls that pass no stream.
    std::vector<std::unique_ptr<sycl::queue>> default_queues;

    std::mutex mu;  // guards seen_queues, gates and abandoned_queues
    // Every queue a call has used, per device, so xpuDeviceSynchronize and
    // xpuFree can wait for work this runtime submitted to them. The set
    // holds copies, which share the queue, so a queue stays valid here after
    // its owner destroys it, as an external stream's owner may. PyTorch's XPU
    // stream pool keeps its queues for the life of the process; queues this
    // runtime creates leave the set in xpuStreamDestroy.
    std::vector<std::unordered_set<sycl::queue>> seen_queues;
    // The count pgXpuStreamGates returns for a queue, created by its first
    // call; xpuStreamDestroy removes it.
    std::unordered_map<sycl::queue, std::shared_ptr<std::atomic<int>>>
        gates;  // guarded by mu
    // Queues destroyed while a gate still held them (see abandonIfGated).
    // They are kept, with the work queued behind their gates, until the
    // process exits; nothing releases them.
    std::vector<sycl::queue> abandoned_queues;  // guarded by mu

    XpuRuntime(std::vector<sycl::device> devs, sycl::context ctx)
        : devices(std::move(devs)),
          context(std::move(ctx)),
          seen_queues(devices.size()) {
        for (const auto& device : devices) {
            default_queues.push_back(newQueue(context, device));
        }
    }
};

// Copies and fills run as kernels on the compute engine wherever this device
// can address both sides. The Level Zero adapter otherwise moves an in-order
// queue's copies (and large fills) to a copy engine ("copy offload"), and on
// Battlemage with compute runtime 26.27 and oneAPI 2026.1 a copy offloaded
// right after its queue waited on another queue's event intermittently never
// completes, which stalls every later copy on the device: the first PG
// collective of a process then hangs. UR_L0_V2_FORCE_DISABLE_COPY_OFFLOAD=1
// also avoids it, but only for a whole process. For the chunk sizes PG copies
// (up to kBufferSize), the kernels are at least as fast as the copy engine.
template <typename T>
class CopyKernel;
template <typename T>
class FillKernel;

constexpr size_t kCopyGroupSize = 256;
constexpr size_t kMaxCopyGroups = 1024;

sycl::nd_range<1> copyRange(size_t elements) {
    const size_t groups = std::clamp<size_t>(
        (elements + kCopyGroupSize - 1) / kCopyGroupSize, 1, kMaxCopyGroups);
    return {groups * kCopyGroupSize, kCopyGroupSize};
}

template <typename T>
void copyAs(sycl::queue& queue, void* dst, const void* src, size_t bytes) {
    T* out = static_cast<T*>(dst);
    const T* in = static_cast<const T*>(src);
    const size_t n = bytes / sizeof(T);
    queue.parallel_for<CopyKernel<T>>(copyRange(n), [=](sycl::nd_item<1> item) {
        const size_t stride = item.get_global_range(0);
        for (size_t i = item.get_global_id(0); i < n; i += stride) {
            out[i] = in[i];
        }
    });
}

template <typename T>
void fillAs(sycl::queue& queue, void* ptr, T pattern, size_t bytes) {
    T* out = static_cast<T*>(ptr);
    const size_t n = bytes / sizeof(T);
    queue.parallel_for<FillKernel<T>>(copyRange(n), [=](sycl::nd_item<1> item) {
        const size_t stride = item.get_global_range(0);
        for (size_t i = item.get_global_id(0); i < n; i += stride) {
            out[i] = pattern;
        }
    });
}

// Whether a kernel on the queue's device can access the pointer. Pageable host
// memory and other devices' allocations take the runtime's copy instead.
bool kernelAccessible(const sycl::queue& queue, const void* ptr) {
    const sycl::context context = queue.get_context();
    switch (sycl::get_pointer_type(ptr, context)) {
        case sycl::usm::alloc::host:
        case sycl::usm::alloc::shared:
            return true;
        case sycl::usm::alloc::device:
            return sycl::get_pointer_device(ptr, context) == queue.get_device();
        default:
            return false;
    }
}

void copyOnStream(sycl::queue& queue, void* dst, const void* src,
                  size_t bytes) {
    if (!kernelAccessible(queue, dst) || !kernelAccessible(queue, src)) {
        queue.memcpy(dst, src, bytes);
        return;
    }
    const uintptr_t alignment = reinterpret_cast<uintptr_t>(dst) |
                                reinterpret_cast<uintptr_t>(src) | bytes;
    if (alignment % sizeof(sycl::uint4) == 0) {
        copyAs<sycl::uint4>(queue, dst, src, bytes);
    } else if (alignment % sizeof(uint32_t) == 0) {
        copyAs<uint32_t>(queue, dst, src, bytes);
    } else {
        copyAs<uint8_t>(queue, dst, src, bytes);
    }
}

void fillOnStream(sycl::queue& queue, void* ptr, int value, size_t bytes) {
    if (!kernelAccessible(queue, ptr)) {
        queue.memset(ptr, value, bytes);
        return;
    }
    const uint8_t byte = static_cast<uint8_t>(value);
    const uint32_t word = 0x01010101u * byte;
    const uintptr_t alignment = reinterpret_cast<uintptr_t>(ptr) | bytes;
    if (alignment % sizeof(sycl::uint4) == 0) {
        fillAs(queue, ptr, sycl::uint4(word), bytes);
    } else if (alignment % sizeof(uint32_t) == 0) {
        fillAs(queue, ptr, word, bytes);
    } else {
        fillAs(queue, ptr, byte, bytes);
    }
}

// The GPUs PyTorch XPU numbers, in its order (c10/xpu/XPUFunctions.cpp): the
// discrete GPUs of the first Level Zero platform that has any, or else the
// integrated GPUs of the first that has any. PyTorch allocates in that
// platform's default context.
std::vector<sycl::device> enumerateDevices() {
    for (const bool integrated : {false, true}) {
        for (const auto& platform : sycl::platform::get_platforms()) {
            if (platform.get_backend() !=
                sycl::backend::ext_oneapi_level_zero) {
                continue;
            }
            std::vector<sycl::device> devices;
            for (const auto& device : platform.get_devices()) {
                if (device.is_gpu() &&
                    device.has(sycl::aspect::ext_oneapi_is_integrated_gpu) ==
                        integrated) {
                    devices.push_back(device);
                }
            }
            if (!devices.empty()) return devices;
        }
    }
    return {};
}

XpuRuntime* runtimeOrNull() {
    // Intentionally never destroyed: SYCL objects must not be released after
    // the SYCL runtime shuts down at process exit.
    static XpuRuntime* const runtime = []() -> XpuRuntime* {
        try {
            auto devices = enumerateDevices();
            if (devices.empty()) return nullptr;
#ifdef SYCL_KHR_DEFAULT_CONTEXT
            auto context =
                devices.front().get_platform().khr_get_default_context();
#else
            auto context =
                devices.front().get_platform().ext_oneapi_get_default_context();
#endif
            return new XpuRuntime(std::move(devices), std::move(context));
        } catch (const sycl::exception& e) {
            logToStderr(std::string("SYCL device discovery failed: ") +
                        e.what());
            return nullptr;
        }
    }();
    return runtime;
}

thread_local int current_device = 0;
thread_local xpuError_t last_error = xpuSuccess;

xpuError_t fail(xpuError_t error) {
    last_error = error;
    return error;
}

xpuError_t failWith(const char* call, const std::exception& e) {
    logToStderr(std::string(call) + " failed: " + e.what());
    return fail(xpuErrorUnknown);
}

int deviceIndexOf(const XpuRuntime& rt, const sycl::device& device) {
    for (size_t i = 0; i < rt.devices.size(); ++i) {
        if (rt.devices[i] == device) return static_cast<int>(i);
    }
    return -1;
}

void rememberQueue(XpuRuntime& rt, sycl::queue* queue) {
    const int device = deviceIndexOf(rt, queue->get_device());
    if (device < 0) return;
    bool inserted = false;
    {
        std::lock_guard<std::mutex> lock(rt.mu);
        inserted = rt.seen_queues[device].insert(*queue).second;
    }
    // PG's buffers live in the platform default context; a kernel on a queue
    // of another context cannot use them.
    if (inserted && queue->get_context() != rt.context) {
        logToStderr("stream on device " + std::to_string(device) +
                    " is not in the platform default context; PG buffers are "
                    "not accessible from it");
    }
}

void forgetQueue(XpuRuntime& rt, sycl::queue* queue) {
    const int device = deviceIndexOf(rt, queue->get_device());
    if (device < 0) return;
    std::lock_guard<std::mutex> lock(rt.mu);
    rt.seen_queues[device].erase(*queue);
}

// Called by xpuStreamDestroy. Returns true, and keeps the queue, if an enqueue
// gate on it has not returned. That gate belongs to a collective that never
// completed: the PG worker stops before its owner destroys the enqueue
// streams, so nothing will release it. Waiting for it would wait forever, and
// releasing it would run the reduction and copies queued behind it into
// caller tensors that the PG backend may have released at shutdown. As with
// cudaStreamDestroy and CUDA's spinning enqueue kernel, the stream is left
// held instead, and the device's waits no longer wait for it.
bool abandonIfGated(XpuRuntime& rt, const sycl::queue& queue) {
    std::lock_guard<std::mutex> lock(rt.mu);
    auto it = rt.gates.find(queue);
    if (it == rt.gates.end()) return false;
    const bool gated = it->second->load(std::memory_order_acquire) > 0;
    rt.gates.erase(it);
    if (!gated) return false;
    const int device = deviceIndexOf(rt, queue.get_device());
    if (device >= 0) rt.seen_queues[device].erase(queue);
    rt.abandoned_queues.push_back(queue);
    return true;
}

// Waits for the device's default queue and every queue seen on it.
void waitDevice(XpuRuntime& rt, int device) {
    std::vector<sycl::queue> queues;
    {
        std::lock_guard<std::mutex> lock(rt.mu);
        queues.assign(rt.seen_queues[device].begin(),
                      rt.seen_queues[device].end());
    }
    rt.default_queues[device]->wait_and_throw();
    for (auto& queue : queues) queue.wait_and_throw();
}

}  // namespace

sycl::queue& pgXpuQueue(xpuStream_t stream) {
    XpuRuntime* rt = runtimeOrNull();
    if (stream) {
        auto* queue = reinterpret_cast<sycl::queue*>(stream);
        if (rt) rememberQueue(*rt, queue);
        return *queue;
    }
    // Callers check xpuGetDeviceCount first, so a runtime exists here.
    return *rt->default_queues[current_device];
}

std::shared_ptr<std::atomic<int>> pgXpuStreamGates(xpuStream_t stream) {
    XpuRuntime* rt = runtimeOrNull();
    if (!rt) return std::make_shared<std::atomic<int>>(0);
    const sycl::queue& queue = pgXpuQueue(stream);
    std::lock_guard<std::mutex> lock(rt->mu);
    auto& gates = rt->gates[queue];
    if (!gates) gates = std::make_shared<std::atomic<int>>(0);
    return gates;
}

bool pgXpuEventRecorded(xpuEvent_t event) { return event && event->recorded; }

void pgXpuLaunchFailed(const char* what, const std::exception& e) {
    logToStderr(std::string(what) +
                " failed, so the operation cannot complete: " + e.what());
    std::abort();
}

}  // namespace mooncake

using mooncake::fail;
using mooncake::failWith;
using mooncake::runtimeOrNull;

const char* xpuGetErrorString(xpuError_t error) {
    switch (error) {
        case xpuSuccess:
            return "no error";
        case xpuErrorInvalidValue:
            return "invalid argument";
        case xpuErrorMemoryAllocation:
            return "out of memory";
        case xpuErrorNoDevice:
            return "no Intel XPU device is available";
        case xpuErrorInvalidDevice:
            return "invalid device ordinal";
        case xpuErrorNotReady:
            return "device not ready";
        case xpuErrorNotSupported:
            return "operation not supported on Intel XPU";
        default:
            return "SYCL error (see the log)";
    }
}

xpuError_t xpuGetLastError() {
    const xpuError_t error = mooncake::last_error;
    mooncake::last_error = xpuSuccess;
    return error;
}

xpuError_t xpuGetDeviceCount(int* count) {
    if (!count) return fail(xpuErrorInvalidValue);
    auto* rt = runtimeOrNull();
    *count = rt ? static_cast<int>(rt->devices.size()) : 0;
    return *count > 0 ? xpuSuccess : fail(xpuErrorNoDevice);
}

xpuError_t xpuGetDevice(int* device) {
    if (!device) return fail(xpuErrorInvalidValue);
    *device = mooncake::current_device;
    return xpuSuccess;
}

xpuError_t xpuSetDevice(int device) {
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    if (device < 0 || device >= static_cast<int>(rt->devices.size())) {
        return fail(xpuErrorInvalidDevice);
    }
    mooncake::current_device = device;
    return xpuSuccess;
}

xpuError_t xpuDeviceSynchronize() {
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    try {
        mooncake::waitDevice(*rt, mooncake::current_device);
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuDeviceSynchronize", e);
    }
}

xpuError_t xpuMalloc(void** ptr, size_t size) {
    if (!ptr) return fail(xpuErrorInvalidValue);
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    try {
        *ptr = sycl::malloc_device(size, rt->devices[mooncake::current_device],
                                   rt->context);
    } catch (const std::exception& e) {
        return failWith("xpuMalloc", e);
    }
    return *ptr ? xpuSuccess : fail(xpuErrorMemoryAllocation);
}

xpuError_t xpuFree(void* ptr) {
    if (!ptr) return xpuSuccess;
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    try {
        const int device = mooncake::deviceIndexOf(
            *rt, sycl::get_pointer_device(ptr, rt->context));
        if (device >= 0) mooncake::waitDevice(*rt, device);
        sycl::free(ptr, rt->context);
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuFree", e);
    }
}

xpuError_t xpuHostAlloc(void** ptr, size_t size, unsigned int /*flags*/) {
    if (!ptr) return fail(xpuErrorInvalidValue);
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    try {
        *ptr = sycl::malloc_host(size, rt->context);
    } catch (const std::exception& e) {
        return failWith("xpuHostAlloc", e);
    }
    return *ptr ? xpuSuccess : fail(xpuErrorMemoryAllocation);
}

xpuError_t xpuHostGetDevicePointer(void** device_ptr, void* host_ptr,
                                   unsigned int /*flags*/) {
    if (!device_ptr || !host_ptr) return fail(xpuErrorInvalidValue);
    *device_ptr = host_ptr;
    return xpuSuccess;
}

xpuError_t xpuFreeHost(void* ptr) {
    if (!ptr) return xpuSuccess;
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    try {
        mooncake::waitDevice(*rt, mooncake::current_device);
        sycl::free(ptr, rt->context);
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuFreeHost", e);
    }
}

xpuError_t xpuMemcpyAsync(void* dst, const void* src, size_t count,
                          xpuMemcpyKind /*kind*/, xpuStream_t stream) {
    if (count == 0) return xpuSuccess;
    if (!dst || !src) return fail(xpuErrorInvalidValue);
    if (!runtimeOrNull()) return fail(xpuErrorNoDevice);
    try {
        mooncake::copyOnStream(mooncake::pgXpuQueue(stream), dst, src, count);
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuMemcpyAsync", e);
    }
}

xpuError_t xpuMemsetAsync(void* ptr, int value, size_t count,
                          xpuStream_t stream) {
    if (count == 0) return xpuSuccess;
    if (!ptr) return fail(xpuErrorInvalidValue);
    if (!runtimeOrNull()) return fail(xpuErrorNoDevice);
    try {
        mooncake::fillOnStream(mooncake::pgXpuQueue(stream), ptr, value, count);
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuMemsetAsync", e);
    }
}

xpuError_t xpuStreamCreateWithFlags(xpuStream_t* stream,
                                    unsigned int /*flags*/) {
    if (!stream) return fail(xpuErrorInvalidValue);
    auto* rt = runtimeOrNull();
    if (!rt) return fail(xpuErrorNoDevice);
    try {
        // SYCL queues never synchronize with each other implicitly, which is
        // what xpuStreamNonBlocking asks for.
        auto queue = mooncake::newQueue(rt->context,
                                        rt->devices[mooncake::current_device]);
        mooncake::rememberQueue(*rt, queue.get());
        // Released by xpuStreamDestroy.
        *stream = reinterpret_cast<xpuStream_t>(queue.release());
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuStreamCreateWithFlags", e);
    }
}

xpuError_t xpuStreamDestroy(xpuStream_t stream) {
    if (!stream) return fail(xpuErrorInvalidValue);
    auto* rt = runtimeOrNull();
    std::unique_ptr<sycl::queue> queue(reinterpret_cast<sycl::queue*>(stream));
    if (rt && mooncake::abandonIfGated(*rt, *queue)) {
        mooncake::logToStderr(
            "stream destroyed while the enqueue gate of a collective that "
            "never completed held it; the work queued behind the gate will "
            "not run");
        return xpuSuccess;
    }
    try {
        queue->wait_and_throw();
    } catch (const std::exception& e) {
        if (rt) mooncake::forgetQueue(*rt, queue.get());
        return failWith("xpuStreamDestroy", e);
    }
    if (rt) mooncake::forgetQueue(*rt, queue.get());
    return xpuSuccess;
}

xpuError_t xpuStreamSynchronize(xpuStream_t stream) {
    if (!runtimeOrNull()) return fail(xpuErrorNoDevice);
    try {
        mooncake::pgXpuQueue(stream).wait_and_throw();
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuStreamSynchronize", e);
    }
}

xpuError_t xpuStreamWaitEvent(xpuStream_t stream, xpuEvent_t event,
                              unsigned int /*flags*/) {
    if (!event) return fail(xpuErrorInvalidValue);
    if (!event->recorded) return xpuSuccess;
    if (!runtimeOrNull()) return fail(xpuErrorNoDevice);
    try {
        // Not a barrier with a wait list: submitting one blocks the caller
        // until the event's command is enqueued, and a command behind a host
        // task (the PG gate) is enqueued only once the host task returns. The
        // runtime holds a command group that only depends on the event.
        sycl::event waited = event->event;
        mooncake::pgXpuQueue(stream).submit(
            [&](sycl::handler& cgh) { cgh.depends_on(waited); });
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuStreamWaitEvent", e);
    }
}

xpuError_t xpuStreamIsCapturing(xpuStream_t stream,
                                xpuStreamCaptureStatus* status) {
    if (!status) return fail(xpuErrorInvalidValue);
    if (!runtimeOrNull()) return fail(xpuErrorNoDevice);
    *status = xpuStreamCaptureStatusNone;
#ifdef SYCL_EXT_ONEAPI_GRAPH
    namespace exp = sycl::ext::oneapi::experimental;
    if (mooncake::pgXpuQueue(stream).ext_oneapi_get_state() ==
        exp::queue_state::recording) {
        *status = xpuStreamCaptureStatusActive;
    }
#else
    (void)stream;
#endif
    return xpuSuccess;
}

xpuError_t xpuEventCreateWithFlags(xpuEvent_t* event, unsigned int /*flags*/) {
    if (!event) return fail(xpuErrorInvalidValue);
    // Released by xpuEventDestroy.
    *event = std::make_unique<MooncakePgXpuEvent>().release();
    return xpuSuccess;
}

xpuError_t xpuEventDestroy(xpuEvent_t event) {
    if (!event) return fail(xpuErrorInvalidValue);
    std::unique_ptr<MooncakePgXpuEvent> owned(event);
    return xpuSuccess;
}

xpuError_t xpuEventRecord(xpuEvent_t event, xpuStream_t stream) {
    if (!event) return fail(xpuErrorInvalidValue);
    if (!runtimeOrNull()) return fail(xpuErrorNoDevice);
    try {
        // On an in-order queue a barrier completes when all earlier work does.
        event->event = mooncake::pgXpuQueue(stream).ext_oneapi_submit_barrier();
        event->recorded = true;
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuEventRecord", e);
    }
}

xpuError_t xpuEventQuery(xpuEvent_t event) {
    if (!event) return fail(xpuErrorInvalidValue);
    if (!event->recorded) return xpuSuccess;
    try {
        if (event->event
                .get_info<sycl::info::event::command_execution_status>() !=
            sycl::info::event_command_status::complete) {
            return xpuErrorNotReady;
        }
        // Complete does not mean the work recorded before the event succeeded:
        // a command of the queue that failed asynchronously is reported only
        // by wait_and_throw(). The event is complete, so this does not wait.
        event->event.wait_and_throw();
        return xpuSuccess;
    } catch (const std::exception& e) {
        return failWith("xpuEventQuery", e);
    }
}
