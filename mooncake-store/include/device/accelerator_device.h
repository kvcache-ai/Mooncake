#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>

#include "pinned_host_buffer.h"

namespace mooncake {
namespace device {

enum class AcceleratorVendor {
    kNvidia,
    kMusa,
    kMaca,
    kHygon,
    kCorex,
    kSupa,
    kHip,
    kAscend,
    kSunrise,
    kIntel,
    kMlu,
};

enum class MemoryKind {
    kHost,
    kDevice,
    kUnknown,
};

enum class CopyDirection {
    kHostToHost,
    kHostToDevice,
    kDeviceToHost,
    kDeviceToDevice,
    kAuto,
};

struct PointerInfo {
    MemoryKind kind = MemoryKind::kUnknown;
    int32_t device_id = -1;
};

struct CopyRange {
    void* dst;
    const void* src;
    size_t size;
};

class AcceleratorDevice {
   public:
    virtual ~AcceleratorDevice() = default;

    virtual AcceleratorVendor Vendor() const = 0;
    virtual bool Available(bool ensure = false) const = 0;
    virtual PointerInfo QueryPointer(const void* ptr) const = 0;
    virtual int32_t CurrentDeviceId() const = 0;
    virtual void SetContext(int32_t device_id) const = 0;
    virtual bool Copy(void* dst, const void* src, size_t size,
                      CopyDirection direction) const = 0;
    // Copies the ranges in order and returns after all of them completed;
    // false if any failed. The default calls Copy() once per range.
    // Implementations may execute the batch on a non-blocking device stream
    // that does not implicitly synchronize with the legacy default stream (or
    // other caller streams); callers must synchronize any producer or consumer
    // device streams touching the source or destination buffers before
    // invoking CopyBatch().
    virtual bool CopyBatch(std::span<const CopyRange> ranges,
                           CopyDirection direction) const {
        for (const auto& range : ranges) {
            if (!Copy(range.dst, range.src, range.size, direction)) {
                return false;
            }
        }
        return true;
    }
    virtual PinnedHostBuffer AllocatePinnedHost(size_t size) const = 0;
};

class ProbeCachedAcceleratorDevice : public AcceleratorDevice {
   public:
    bool Available(bool ensure = false) const override;

   protected:
    virtual bool ProbeAvailable() const = 0;

   private:
    mutable std::atomic<uint8_t> available_state_{0};
};

}  // namespace device
}  // namespace mooncake
