#include "device/accelerator_registry.h"
#include "pinned_host_buffer.h"

#include "cuda_alike.h"

#include <span>
#include <unordered_map>

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA) ||   \
    defined(USE_HYGON) || defined(USE_COREX) || defined(USE_SUPA) || \
    defined(USE_MLU)

namespace mooncake {
namespace device {

void EnsureCudaLikeAcceleratorDeviceLinked() {}

namespace {

void FreeCudaLikePinnedHostBuffer(void* addr) { cudaFreeHost(addr); }

cudaMemcpyKind ToKind(CopyDirection direction) {
    switch (direction) {
        case CopyDirection::kHostToDevice:
            return cudaMemcpyHostToDevice;
        case CopyDirection::kDeviceToHost:
            return cudaMemcpyDeviceToHost;
        case CopyDirection::kDeviceToDevice:
            return cudaMemcpyDeviceToDevice;
        case CopyDirection::kHostToHost:
        case CopyDirection::kAuto:
            break;
    }
    return cudaMemcpyDefault;
}

#if defined(USE_CUDA)
// Copy stream of the calling thread for the current device; nullptr if it
// cannot be created. Streams live until the thread exits. The stream is a
// blocking one, so a batched copy waits for work already queued on the legacy
// default stream, as the synchronous cudaMemcpy in Copy() does.
cudaStream_t ThreadCopyStream() {
    struct Streams {
        std::unordered_map<int, cudaStream_t> by_device;
        ~Streams() {
            // A thread can exit after the CUDA runtime is unloaded; then skip
            // the destroy, as CUDAStreamPool does.
            int current = -1;
            if (cudaGetDevice(&current) != cudaSuccess) return;
            for (auto& [device, stream] : by_device) cudaStreamDestroy(stream);
        }
    };
    thread_local Streams streams;
    int device = -1;
    if (cudaGetDevice(&device) != cudaSuccess) return nullptr;
    auto it = streams.by_device.find(device);
    if (it != streams.by_device.end()) return it->second;
    cudaStream_t stream = nullptr;
    if (cudaStreamCreate(&stream) != cudaSuccess) return nullptr;
    streams.by_device.emplace(device, stream);
    return stream;
}
#endif

class CudaLikeAcceleratorDevice final : public ProbeCachedAcceleratorDevice {
   public:
    explicit CudaLikeAcceleratorDevice(AcceleratorVendor vendor)
        : vendor_(vendor) {}

    AcceleratorVendor Vendor() const override { return vendor_; }

    bool ProbeAvailable() const override {
        int count = 0;
        return cudaGetDeviceCount(&count) == cudaSuccess && count > 0;
    }

    PointerInfo QueryPointer(const void* ptr) const override {
        cudaPointerAttributes attr{};
        if (cudaPointerGetAttributes(&attr, ptr) == cudaSuccess &&
            attr.type == cudaMemoryTypeDevice) {
            return PointerInfo{.kind = MemoryKind::kDevice,
                               .device_id = attr.device};
        }
        cudaGetLastError();
        return PointerInfo{.kind = MemoryKind::kHost, .device_id = -1};
    }

    int32_t CurrentDeviceId() const override {
        int device_id = -1;
        return cudaGetDevice(&device_id) == cudaSuccess ? device_id : -1;
    }

    void SetContext(int32_t device_id) const override {
        if (device_id >= 0) cudaSetDevice(device_id);
    }

    bool Copy(void* dst, const void* src, size_t size,
              CopyDirection direction) const override {
        return cudaMemcpy(dst, src, size, ToKind(direction)) == cudaSuccess;
    }

#if defined(USE_CUDA)
    // Queues the ranges on one stream, so they keep their order, and waits
    // once instead of once per range.
    bool CopyBatch(std::span<const CopyRange> ranges,
                   CopyDirection direction) const override {
        if (ranges.empty()) return true;
        cudaStream_t stream = ThreadCopyStream();
        if (stream == nullptr) {
            return AcceleratorDevice::CopyBatch(ranges, direction);
        }
        const cudaMemcpyKind kind = ToKind(direction);
        bool queued = true;
        for (const auto& range : ranges) {
            if (cudaMemcpyAsync(range.dst, range.src, range.size, kind,
                                stream) != cudaSuccess) {
                queued = false;
                break;
            }
        }
        // Wait even after a failed enqueue: queued copies still use the
        // caller's buffers.
        return cudaStreamSynchronize(stream) == cudaSuccess && queued;
    }
#endif

    PinnedHostBuffer AllocatePinnedHost(size_t size) const override {
        void* addr = nullptr;
        if (cudaMallocHost(&addr, size) != cudaSuccess) {
            cudaGetLastError();
            return PinnedHostBuffer();
        }
        return PinnedHostBuffer(addr, size, FreeCudaLikePinnedHostBuffer);
    }

#if !defined(USE_MLU)
    bool SynchronizeEvent(void* event) const override {
        if (!event) return false;
        if (cudaEventSynchronize(static_cast<cudaEvent_t>(event)) ==
            cudaSuccess) {
            return true;
        }
        cudaGetLastError();
        return false;
    }
#endif

   private:
    AcceleratorVendor vendor_;
};

#define REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(name, vendor) \
    const CudaLikeAcceleratorDevice name##_device(vendor);  \
    const AcceleratorDeviceRegistrar name##_registrar(name##_device)

#if defined(USE_CUDA)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(nvidia, AcceleratorVendor::kNvidia);
#endif

#if defined(USE_MUSA)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(musa, AcceleratorVendor::kMusa);
#endif

#if defined(USE_MACA)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(maca, AcceleratorVendor::kMaca);
#endif

#if defined(USE_HYGON)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(hygon, AcceleratorVendor::kHygon);
#endif

#if defined(USE_COREX)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(corex, AcceleratorVendor::kCorex);
#endif

#if defined(USE_SUPA)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(supa, AcceleratorVendor::kSupa);
#endif

#if defined(USE_MLU)
REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE(mlu, AcceleratorVendor::kMlu);
#endif

#undef REGISTER_CUDA_LIKE_ACCELERATOR_DEVICE

}  // namespace
}  // namespace device
}  // namespace mooncake

#endif
