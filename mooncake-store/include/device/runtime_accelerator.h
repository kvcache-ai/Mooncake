#pragma once

#include <cstddef>
#include <span>
#include <vector>

#include "device/accelerator_device.h"

namespace mooncake {
namespace device {

class RuntimeAccelerator {
   public:
    RuntimeAccelerator() = default;
    explicit RuntimeAccelerator(std::vector<const AcceleratorDevice*> devices);

    std::span<const AcceleratorDevice* const> Devices() const;

    const AcceleratorDevice* FindDeviceForPointer(
        const void* ptr, PointerInfo* out_info = nullptr) const;

    bool CopyToHost(void* dst, const void* src, size_t size) const;

    bool CopyFromHost(void* dst, const void* src, size_t size) const;

    // Copy between two pointers that may each be host or device resident;
    // falls back to memcpy when neither side is on a known accelerator.
    bool CopyAuto(void* dst, const void* src, size_t size) const;

    // Copies the ranges in order; false at the first range that fails.
    // Consecutive device ranges with the same accelerator, device and
    // direction go out as one CopyBatch(). Because CopyBatch() may execute on
    // a non-blocking device stream without implicit synchronization against
    // the legacy default stream, callers must synchronize any producer or
    // consumer device streams touching the source or destination buffers
    // before calling this overload.
    bool CopyAuto(std::span<const CopyRange> ranges) const;

   private:
    std::vector<const AcceleratorDevice*> devices_;
};

}  // namespace device
}  // namespace mooncake
