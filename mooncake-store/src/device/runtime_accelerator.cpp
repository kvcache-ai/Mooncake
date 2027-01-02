#include "device/runtime_accelerator.h"

#include <cstring>
#include <utility>

namespace mooncake {
namespace device {

namespace {

// Where one range is copied. A null accelerator means host to host.
struct CopyRoute {
    const AcceleratorDevice* accelerator = nullptr;
    int32_t device_id = -1;
    CopyDirection direction = CopyDirection::kHostToHost;

    bool operator==(const CopyRoute&) const = default;
};

// False if source and destination belong to different accelerator runtimes.
bool FindCopyRoute(const RuntimeAccelerator& runtime_accelerator,
                   const CopyRange& range, CopyRoute* route) {
    PointerInfo src_info, dst_info;
    auto* src_device =
        runtime_accelerator.FindDeviceForPointer(range.src, &src_info);
    auto* dst_device =
        runtime_accelerator.FindDeviceForPointer(range.dst, &dst_info);
    if (src_device && dst_device && src_device != dst_device) return false;
    if (src_device) {
        *route = {src_device, src_info.device_id,
                  dst_device ? CopyDirection::kDeviceToDevice
                             : CopyDirection::kDeviceToHost};
    } else if (dst_device) {
        *route = {dst_device, dst_info.device_id, CopyDirection::kHostToDevice};
    } else {
        *route = {};
    }
    return true;
}

}  // namespace

RuntimeAccelerator::RuntimeAccelerator(
    std::vector<const AcceleratorDevice*> devices)
    : devices_(std::move(devices)) {}

std::span<const AcceleratorDevice* const> RuntimeAccelerator::Devices() const {
    return std::span<const AcceleratorDevice* const>(devices_.data(),
                                                     devices_.size());
}

const AcceleratorDevice* RuntimeAccelerator::FindDeviceForPointer(
    const void* ptr, PointerInfo* out_info) const {
    if (!ptr) return nullptr;
    for (auto* accelerator : devices_) {
        auto info = accelerator->QueryPointer(ptr);
        if (info.kind != MemoryKind::kDevice) continue;
        if (out_info) *out_info = info;
        return accelerator;
    }
    return nullptr;
}

bool RuntimeAccelerator::CopyToHost(void* dst, const void* src,
                                    size_t size) const {
    PointerInfo pointer_info;
    auto* accelerator = FindDeviceForPointer(src, &pointer_info);
    if (!accelerator) {
        std::memcpy(dst, src, size);
        return true;
    }
    accelerator->SetContext(pointer_info.device_id);
    return accelerator->Copy(dst, src, size, CopyDirection::kDeviceToHost);
}

bool RuntimeAccelerator::CopyFromHost(void* dst, const void* src,
                                      size_t size) const {
    PointerInfo pointer_info;
    auto* accelerator = FindDeviceForPointer(dst, &pointer_info);
    if (!accelerator) {
        std::memcpy(dst, src, size);
        return true;
    }
    accelerator->SetContext(pointer_info.device_id);
    return accelerator->Copy(dst, src, size, CopyDirection::kHostToDevice);
}

bool RuntimeAccelerator::CopyAuto(void* dst, const void* src,
                                  size_t size) const {
    PointerInfo src_info, dst_info;
    auto* src_device = FindDeviceForPointer(src, &src_info);
    auto* dst_device = FindDeviceForPointer(dst, &dst_info);
    if (!src_device && !dst_device) {
        std::memcpy(dst, src, size);
        return true;
    }
    // Two different accelerator runtimes cannot serve the same copy (same
    // guard the MemcpyWorkerPool worker applies to its memcpy ops).
    if (src_device && dst_device && src_device != dst_device) {
        return false;
    }
    auto* accelerator = dst_device ? dst_device : src_device;
    const auto& info = dst_device ? dst_info : src_info;
    accelerator->SetContext(info.device_id);
    return accelerator->Copy(dst, src, size, CopyDirection::kAuto);
}

bool RuntimeAccelerator::CopyAuto(std::span<const CopyRange> ranges) const {
    if (devices_.empty()) {
        for (const auto& range : ranges) {
            std::memcpy(range.dst, range.src, range.size);
        }
        return true;
    }
    // `next` is the route of ranges[i + count], so each range is classified
    // once.
    CopyRoute next;
    bool next_ok = !ranges.empty() && FindCopyRoute(*this, ranges[0], &next);
    for (size_t i = 0; i < ranges.size();) {
        if (!next_ok) return false;
        const CopyRoute route = next;
        size_t count = 1;
        while (i + count < ranges.size()) {
            next_ok = FindCopyRoute(*this, ranges[i + count], &next);
            if (!next_ok || !route.accelerator || next != route) break;
            ++count;
        }
        const auto& first = ranges[i];
        if (!route.accelerator) {
            std::memcpy(first.dst, first.src, first.size);
        } else {
            route.accelerator->SetContext(route.device_id);
            const bool copied =
                count == 1
                    ? route.accelerator->Copy(first.dst, first.src, first.size,
                                              route.direction)
                    : route.accelerator->CopyBatch(ranges.subspan(i, count),
                                                   route.direction);
            if (!copied) return false;
        }
        i += count;
    }
    return true;
}

bool RuntimeAccelerator::SynchronizeEvent(void* event) const {
    if (!event) return false;
    for (auto* accelerator : devices_) {
        if (accelerator->SynchronizeEvent(event)) return true;
    }
    return false;
}

}  // namespace device
}  // namespace mooncake
