#ifndef MOONCAKE_PG_TORCH_GPU_H
#define MOONCAKE_PG_TORCH_GPU_H

// The PyTorch GPU API the adapter uses for GPU communicators: CUDA (which the
// MUSA and MACA builds reach through their CUDA compatibility layers) or
// Intel XPU.

#include <mooncake_pg.h>

#ifdef USE_XPU
#include <c10/xpu/XPUFunctions.h>
#include <c10/xpu/XPUStream.h>
#else
#include <ATen/cuda/CUDAContext.h>
#ifdef MOONCAKE_EP_USE_MUSA
#include <ATen/musa/MUSAGraphsUtils.muh>
#else
#include <ATen/cuda/CUDAGraphsUtils.cuh>
#endif
#include <c10/core/StreamGuard.h>
#include <c10/cuda/CUDAStream.h>
#endif

#include <torch/torch.h>

namespace mooncake {

#ifdef USE_XPU
constexpr c10::DeviceType kGpuDeviceType = c10::DeviceType::XPU;
using TorchGpuStream = c10::xpu::XPUStream;

inline bool isGpuTensor(const at::Tensor& tensor) { return tensor.is_xpu(); }

inline c10::DeviceIndex currentGpuDevice() {
    return c10::xpu::current_device();
}

inline TorchGpuStream currentGpuStream(c10::DeviceIndex device = -1) {
    return c10::xpu::getCurrentXPUStream(device);
}

// The PG core's XPU runtime takes the sycl::queue behind a stream; PyTorch
// keeps its stream queues for the life of the process.
inline mooncakePgStream_t toPgStream(const TorchGpuStream& stream) {
    return &stream.queue();
}

// The PG worker kernels hold their stream until the host worker has moved the
// data, which a recorded XPU graph cannot express, so GPU operations reject
// graph capture before they launch anything.
inline void checkGpuCaptureSupported(const TorchGpuStream& stream) {
    TORCH_CHECK(!stream.is_capturing(),
                "Mooncake PG does not support XPU graph capture");
}

inline bool isCapturing(const TorchGpuStream&) { return false; }

inline bool currentStreamCapturing() { return false; }

// Whether the stream is capturing a graph. No XPU Work is captured, and an XPU
// event may be queried while a queue records, so the Work handles treat XPU
// streams as never capturing.
inline bool isStreamCapturing(const TorchGpuStream&) { return false; }

// Makes the stream wait for the event without blocking the calling thread.
// c10::Event::block submits a SYCL barrier with a wait list, and submitting
// one blocks until the event's work leaves the PG gate, that is, until the
// collective completes. The runtime holds a command group that only depends
// on the event instead.
inline void blockStreamOnEvent(const c10::Event& event,
                               const TorchGpuStream& stream) {
    // An XPU c10::Event that has been recorded holds a sycl::event.
    const auto* recorded = static_cast<const sycl::event*>(event.eventId());
    if (!recorded) return;
    const sycl::event waited = *recorded;
    stream.queue().submit([&](sycl::handler& cgh) { cgh.depends_on(waited); });
}

// SYCL reports launch failures as exceptions, so there is no sticky error.
inline void clearGpuLaunchError() {}
#else
#ifdef MOONCAKE_EP_USE_MUSA
constexpr c10::DeviceType kGpuDeviceType = c10::DeviceType::PrivateUse1;
#else
constexpr c10::DeviceType kGpuDeviceType = c10::DeviceType::CUDA;
#endif
using TorchGpuStream = c10::cuda::CUDAStream;

inline bool isGpuTensor(const at::Tensor& tensor) { return tensor.is_cuda(); }

inline c10::DeviceIndex currentGpuDevice() {
    return at::cuda::current_device();
}

inline TorchGpuStream currentGpuStream(c10::DeviceIndex device = -1) {
    return c10::cuda::getCurrentCUDAStream(device);
}

inline mooncakePgStream_t toPgStream(const TorchGpuStream& stream) {
    return reinterpret_cast<mooncakePgStream_t>(stream.stream());
}

inline void checkGpuCaptureSupported(const TorchGpuStream&) {}

inline bool currentStreamCapturing() {
    return at::cuda::currentStreamCaptureStatus() !=
           c10::cuda::CaptureStatus::None;
}

// Whether this stream is capturing. isCapturing below also counts the
// thread's current stream.
inline bool isStreamCapturing(const TorchGpuStream& stream) {
    c10::StreamGuard guard(stream.unwrap());
    return currentStreamCapturing();
}

inline bool isCapturing(const TorchGpuStream& stream) {
    cudaStreamCaptureStatus captureStatus = cudaStreamCaptureStatusNone;
    cudaStreamIsCapturing(stream.stream(), &captureStatus);
    return captureStatus != cudaStreamCaptureStatusNone ||
           currentStreamCapturing();
}

inline void blockStreamOnEvent(const c10::Event& event,
                               const TorchGpuStream& stream) {
    event.block(stream);
}

inline void clearGpuLaunchError() { cudaGetLastError(); }
#endif

}  // namespace mooncake

#endif  // MOONCAKE_PG_TORCH_GPU_H
