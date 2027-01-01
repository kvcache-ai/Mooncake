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

// This translation unit links SYCL directly and therefore MUST be compiled by
// the Intel DPC++ compiler (icpx / clang with -fsycl); see xpu_sycl_backend.h.

#include "tent/platform/xpu.h"

#include <glog/logging.h>

#include <string>

#include "tent/common/status.h"
#include "xpu_dmabuf_utils.h"
#include "xpu_sycl_backend.h"

namespace mooncake {
namespace tent {

namespace {
// The SYCL backend is created and initialized lazily on first use. init() is
// idempotent and cheap after the first call.
XpuSyclBackend& backend() {
    XpuSyclBackend& be = XpuSyclBackend::instance();
    be.init();
    return be;
}
}  // namespace

Status XpuPlatform::probe(std::vector<Topology::NicEntry>& nic_list,
                          std::vector<Topology::MemEntry>& mem_list) {
    // Host DRAM + RDMA topology is identical to a CPU host.
    CHECK_STATUS(CpuPlatform::probe(nic_list, mem_list));

    // Register one memory node per visible XPU device so findNearMem("xpu:N")
    // resolves to the nearest host NUMA node for staging. Device I/O never
    // touches the NIC directly in the MVP, so these entries only carry NIC
    // affinity used to place the host staging buffers.
    auto& be = backend();
    int device_count = be.deviceCount();
    for (int i = 0; i < device_count; ++i) {
        Topology::MemEntry entry;
        entry.name = "xpu:" + std::to_string(i);
        entry.numa_node = be.deviceNumaNode(i);
        entry.type = Topology::MEM_UNKNOWN;
        int nic_id = 0;
        for (const auto& nic : nic_list) {
            if (entry.numa_node >= 0 && nic.numa_node == entry.numa_node)
                entry.device_list[0].push_back(nic_id);
            else
                entry.device_list[2].push_back(nic_id);
            nic_id++;
        }
        mem_list.push_back(std::move(entry));
    }
    return Status::OK();
}

Status XpuPlatform::allocate(void** pptr, size_t size, MemoryOptions& options) {
    LocationParser location(options.location);
    // A bare "xpu" location has no ':' and therefore parses as the wildcard
    // type, so match the raw string as well and treat it as device 0.
    const bool bare_xpu = options.location == "xpu";
    if (bare_xpu || location.type() == "xpu") {
        // XPU VRAM is allocated via sycl::malloc_device.
        int device_index;
        if (bare_xpu) {
            device_index = 0;
        } else if (location.index() >= 0) {
            device_index = location.index();
        } else {
            // "xpu:<garbage>" -- a malformed ordinal must not silently fall
            // back to device 0.
            return Status::InvalidArgument(
                "XPU location has a malformed device ordinal: " +
                options.location + LOC_MARK);
        }
        if (backend().allocDevice(pptr, size, device_index) != 0)
            return Status::InternalError(
                "XPU device allocation failed" LOC_MARK);
        return Status::OK();
    }
    // Host DRAM staging buffers use the inherited NUMA-aware allocator.
    return CpuPlatform::allocate(pptr, size, options);
}

Status XpuPlatform::free(void* ptr, size_t size) {
    auto& be = backend();
    if (be.isDevicePtr(ptr)) {
        if (be.freeDevice(ptr) != 0)
            return Status::InternalError("XPU device free failed" LOC_MARK);
        return Status::OK();
    }
    if (be.hasPreparedHostOverlap(ptr, size)) {
        return Status::InvalidArgument(
            "Cannot free XPU-prepared host memory before releasing "
            "it" LOC_MARK);
    }
    return CpuPlatform::free(ptr, size);
}

Status XpuPlatform::copy(void* dst, void* src, size_t length) {
    auto& be = backend();
    bool src_is_device = be.isDevicePtr(src);
    bool dst_is_device = be.isDevicePtr(dst);
    if (src_is_device && dst_is_device) {
        // Same device, or two devices with peer access: one direct copy over
        // PCIe / Xe Link. The backend bounces through host memory for pairs
        // without peer access, so this never fails on topology alone.
        if (be.copyD2D(dst, src, length) != 0)
            return Status::InternalError(
                "XPU device->device copy failed" LOC_MARK);
        return Status::OK();
    }
    if (src_is_device) {
        if (be.copyD2H(dst, src, length) != 0)
            return Status::InternalError(
                "XPU device->host copy failed" LOC_MARK);
        return Status::OK();
    }
    if (dst_is_device) {
        if (be.copyH2D(dst, src, length) != 0)
            return Status::InternalError(
                "XPU host->device copy failed" LOC_MARK);
        return Status::OK();
    }
    // Neither side is XPU memory: plain host copy.
    return CpuPlatform::copy(dst, src, length);
}

Status XpuPlatform::allocatePinnedHost(void** pptr, size_t size) {
    if (backend().allocHost(pptr, size) != 0)
        return Status::InternalError(
            "XPU pinned host allocation failed" LOC_MARK);
    return Status::OK();
}

Status XpuPlatform::freePinnedHost(void* ptr, size_t size) {
    (void)size;
    if (backend().freeHost(ptr) != 0)
        return Status::InternalError("XPU pinned host free failed" LOC_MARK);
    return Status::OK();
}

XpuPlatform::HostPrepareStatus XpuPlatform::prepareHost(void* addr,
                                                        size_t length) {
    switch (backend().prepareHost(addr, length)) {
        case XpuSyclBackend::kHostPrepareOk:
            return HostPrepareStatus::kPrepared;
        case XpuSyclBackend::kHostPrepareSkipped:
            return HostPrepareStatus::kSkipped;
        default:
            return HostPrepareStatus::kFailed;
    }
}

Status XpuPlatform::releaseHost(void* addr, size_t length) {
    if (backend().releaseHost(addr, length) != 0) {
        return Status::InternalError("XPU host DMA release failed" LOC_MARK);
    }
    return Status::OK();
}

void XpuPlatform::submitCopies(const std::vector<CopyRequest>& copies,
                               std::vector<CopyResult>& results,
                               CopyFence& fence) {
    std::vector<XpuSyclBackend::CopyOp> ops;
    ops.reserve(copies.size());
    for (const auto& copy : copies)
        ops.push_back({copy.dst, copy.src, copy.length});
    std::vector<int> codes(copies.size());
    fence = backend().submitCopies(ops.data(), ops.size(), codes.data());
    results.resize(copies.size());
    for (size_t i = 0; i < codes.size(); ++i) {
        switch (codes[i]) {
            case XpuSyclBackend::kCopySubmitted:
                results[i] = CopyResult::kSubmitted;
                break;
            case XpuSyclBackend::kCopyNotDevice:
                results[i] = CopyResult::kNotDevice;
                break;
            default:
                results[i] = CopyResult::kFailed;
                break;
        }
    }
}

XpuPlatform::CopyStatus XpuPlatform::copyStatus(const CopyFence& fence) {
    if (!fence) return CopyStatus::kCompleted;
    auto* f = static_cast<XpuSyclBackend::CopyFence*>(fence.get());
    if (!f->done()) return CopyStatus::kPending;
    return f->failed() ? CopyStatus::kFailed : CopyStatus::kCompleted;
}

MemoryType XpuPlatform::getMemoryType(void* addr) {
    // USM device memory is classified whether it was allocated through this
    // platform or externally (e.g. a PyTorch XPU tensor registered via
    // registerLocalMemory); see XpuSyclBackend::classifyLocked.
    if (backend().isDevicePtr(addr)) return MTYPE_XPU;
    return CpuPlatform::getMemoryType(addr);
}

const std::vector<RangeLocation> XpuPlatform::getLocation(void* start,
                                                          size_t len,
                                                          bool skip_prefault) {
    auto& be = backend();
    if (be.isDevicePtr(start)) {
        int index = be.deviceIndex(start);
        std::string location =
            index >= 0 ? "xpu:" + std::to_string(index) : kWildcardLocation;
        return {RangeLocation{reinterpret_cast<uint64_t>(start), len,
                              std::move(location)}};
    }
    return CpuPlatform::getLocation(start, len, skip_prefault);
}

Status XpuPlatform::exportDmabuf(void* addr, size_t length, DmabufExport& out) {
    out = DmabufExport{};
    auto& be = backend();
    if (!be.isDevicePtr(addr))
        return Status::InvalidArgument("not an XPU device allocation" LOC_MARK);
    int fd = -1;
    uint64_t offset = 0;
    uint64_t alloc_size = 0;
    const int rc = be.exportDmabuf(addr, &fd, &offset, &alloc_size);
    if (rc == XpuSyclBackend::kExportPooled) {
        LOG(WARNING) << "XpuPlatform: " << addr << " (" << length
                     << " bytes) has dma-buf backing that cannot be proven "
                        "to cover only this allocation; "
                        "transfers will be staged through host. Set "
                        "NEOReadDebugKeys=1 EnableDeviceUsmAllocationPool=0 "
                        "to disable pooling in the Intel compute runtime; "
                        "foreign allocations with backing padding still stage";
        return Status::InternalError(
            "USM dma-buf backing is pooled or ambiguous" LOC_MARK);
    }
    if (rc != XpuSyclBackend::kExportOk) {
        LOG(WARNING) << "XpuPlatform: dma-buf export failed for " << addr
                     << " (" << length
                     << " bytes); transfers will be staged through host";
        return Status::InternalError(
            "Level Zero dma-buf export failed" LOC_MARK);
    }
    // The MR is registered as [offset, offset + length) of this dma-buf; a
    // range running past the allocation would describe memory it does not
    // cover.
    CHECK_STATUS(xpu_detail::validateDmabufRange(offset, length, alloc_size));
    out.fd = fd;
    out.offset = offset;
    return Status::OK();
}

Status XpuPlatform::exportIpc(void* addr, size_t length, IpcExport& out) {
    out = IpcExport{};
    auto& be = backend();
    if (!be.isDevicePtr(addr))
        return Status::InvalidArgument("not an XPU device allocation" LOC_MARK);
    uint64_t base = 0, size = 0;
    static_assert(sizeof(IpcHandle) == sizeof(XpuSyclBackend::IpcHandleBytes));
    static_assert(sizeof(DeviceUuid) == sizeof(XpuSyclBackend::DeviceUuid));
    if (be.exportIpc(addr, &base, &size, &out.handle, &out.owner) != 0)
        return Status::InternalError(
            "Level Zero IPC handle export failed" LOC_MARK);
    const uint64_t start = reinterpret_cast<uint64_t>(addr);
    if (start < base ||
        !xpu_detail::validateDmabufRange(start - base, length, size).ok())
        return Status::InvalidArgument(
            "range spans more than one XPU allocation" LOC_MARK);
    out.base = base;
    out.size = size;
    return Status::OK();
}

Status XpuPlatform::importIpc(const IpcHandle& handle, pid_t exporter_pid,
                              size_t size, int device_index, void** pptr) {
    if (backend().importIpc(handle, exporter_pid, size, device_index, pptr) !=
        0)
        return Status::InternalError(
            "Level Zero IPC import of peer XPU allocation failed" LOC_MARK);
    return Status::OK();
}

Status XpuPlatform::closeImport(void* ptr) {
    if (backend().closeImport(ptr) != 0)
        return Status::InternalError(
            "Level Zero IPC close of imported XPU allocation failed" LOC_MARK);
    return Status::OK();
}

int XpuPlatform::deviceIndex(void* addr) { return backend().deviceIndex(addr); }

int XpuPlatform::deviceByUuid(const DeviceUuid& uuid) {
    return backend().deviceByUuid(uuid);
}

bool XpuPlatform::canAccessPeer(int from, int to) {
    return backend().canAccessPeer(from, to);
}

}  // namespace tent
}  // namespace mooncake
