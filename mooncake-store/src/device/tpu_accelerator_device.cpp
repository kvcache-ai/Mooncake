// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Google TPU accelerator device for the Store client.
//
// TPU HBM has no CPU address. What the Store holds as a device pointer is the
// token the serving framework registered with the TPU adapter (see
// tent/platform/tpu_pjrt_abi.h), and only the adapter can copy to or from it.
// This device classifies and copies through TENT's TpuPjrtShim, so the Store
// and TENT agree on which addresses are TPU memory.

#include "device/accelerator_registry.h"
#include "pinned_host_buffer.h"

#if defined(USE_TPU)

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "tent/platform/tpu_pjrt_shim.h"

namespace mooncake {
namespace device {

// Referenced from GetAcceleratorRegistry() so the static registrar below is
// linked in even when mooncake_store is consumed as a static archive.
void EnsureTpuAcceleratorDeviceLinked() {}

namespace {

class TpuAcceleratorDevice final : public ProbeCachedAcceleratorDevice {
   public:
    AcceleratorVendor Vendor() const override {
        return AcceleratorVendor::kTpu;
    }

    bool ProbeAvailable() const override {
        return tent::TpuPjrtShim::instance().available();
    }

    PointerInfo QueryPointer(const void* ptr) const override {
        auto& shim = tent::TpuPjrtShim::instance();
        if (!shim.isDevicePtr(ptr)) {
            return PointerInfo{.kind = MemoryKind::kHost, .device_id = -1};
        }
        return PointerInfo{.kind = MemoryKind::kDevice,
                           .device_id = shim.deviceIndex(ptr)};
    }

    // The adapter finds the device from the token, so there is no current
    // device to track.
    int32_t CurrentDeviceId() const override { return -1; }

    void SetContext(int32_t /*device_id*/) const override {}

    bool Copy(void* dst, const void* src, size_t size,
              CopyDirection direction) const override {
        auto& shim = tent::TpuPjrtShim::instance();
        const bool from_device = shim.isDevicePtr(src);
        const bool to_device = shim.isDevicePtr(dst);
        // Neither side being a device means the token was released after the
        // caller classified it (or this is a host copy): never dereference.
        if (!from_device && !to_device) return false;

        const CopyDirection actual =
            (from_device && to_device) ? CopyDirection::kDeviceToDevice
            : from_device              ? CopyDirection::kDeviceToHost
                                       : CopyDirection::kHostToDevice;
        if (direction != CopyDirection::kAuto && direction != actual) {
            return false;
        }
        if (size == 0) return true;

        if (actual == CopyDirection::kDeviceToHost) {
            return shim.copyD2H(dst, src, size).ok();
        }
        if (actual == CopyDirection::kHostToDevice) {
            return shim.copyH2D(dst, src, size).ok();
        }

        // The adapter ABI has no HBM-to-HBM copy, so stage D2D transfers
        // through a bounded host bounce buffer. Keep every interior offset
        // kBounceBytes-aligned (also 32-byte aligned for providers such as
        // tpu-sync) and walk backwards when dst overlaps the tail of src.
        constexpr size_t kBounceBytes = 4 * 1024 * 1024;
        std::vector<char> bounce(std::min(size, kBounceBytes));
        const auto* src_bytes = static_cast<const char*>(src);
        auto* dst_bytes = static_cast<char*>(dst);
        auto copy_chunk = [&](size_t off, size_t chunk) {
            return shim.copyD2H(bounce.data(), src_bytes + off, chunk).ok() &&
                   shim.copyH2D(dst_bytes + off, bounce.data(), chunk).ok();
        };

        const auto src_addr = reinterpret_cast<uintptr_t>(src);
        const auto dst_addr = reinterpret_cast<uintptr_t>(dst);
        if (dst_addr > src_addr && dst_addr - src_addr < size) {
            for (size_t rem = size; rem > 0;) {
                const size_t off = ((rem - 1) / kBounceBytes) * kBounceBytes;
                if (!copy_chunk(off, rem - off)) return false;
                rem = off;
            }
            return true;
        }
        for (size_t off = 0; off < size;) {
            const size_t chunk = std::min(kBounceBytes, size - off);
            if (!copy_chunk(off, chunk)) return false;
            off += chunk;
        }
        return true;
    }

    // The adapter ABI has no pinned host allocator: callers fall back to
    // pageable memory.
    PinnedHostBuffer AllocatePinnedHost(size_t /*size*/) const override {
        return PinnedHostBuffer();
    }
};

const AcceleratorDevice& TpuDeviceInstance() {
    static TpuAcceleratorDevice device;
    return device;
}

const AcceleratorDeviceRegistrar registered_tpu_device(TpuDeviceInstance());

}  // namespace
}  // namespace device
}  // namespace mooncake

#endif  // USE_TPU
