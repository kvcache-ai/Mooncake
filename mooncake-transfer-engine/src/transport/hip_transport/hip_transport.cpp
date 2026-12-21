// Copyright(C) 2025 Advanced Micro Devices, Inc. All rights reserved.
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

#include "transport/hip_transport/hip_transport.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cerrno>
#include <cstring>
#include <map>
#include <mutex>
#include <unordered_map>
#include <unistd.h>
#include <sys/syscall.h>

#include "common.h"
#include "common/serialization.h"
#include "config.h"
#include "hip_device_guard.h"
#include "transfer_metadata.h"
#include "transport/hip_transport/hip_share_handle.h"
#include "transport/hip_transport/ualink_topology.h"
#include "transport/transport.h"

namespace mooncake {

// Pool configuration constants
// These can be overridden via environment variables:
// - MC_HIP_NUM_STREAMS: number of HIP streams per device
// - MC_HIP_NUM_EVENTS: number of HIP events per device
constexpr int kDefaultNumStreams = 64;
constexpr int kDefaultNumEvents = 64;
#ifdef MC_HIP_HAS_MEMCPY_BATCH
// hipMemcpyBatchAsync faults inside the runtime above this many copies.
constexpr size_t kMaxCopiesPerBatch = 8192;
#endif

constexpr auto HIPX_MEM_HANDLE_TYPE_POSIX_FD =
    hipMemHandleTypePosixFileDescriptor;

struct hipxFabricHandle {
    int fd;
    int pid;
};

static_assert(sizeof(hipxFabricHandle) == hip_share::kLegacyPosixFdBytes,
              "legacy POSIX fd share handle layout changed");
static_assert(sizeof(hipIpcMemHandle_t) == hip_share::kLegacyIpcBytes,
              "legacy IPC share handle layout changed");
#ifdef MC_HIP_HAS_FABRIC_HANDLE
static_assert(sizeof(hipMemFabricHandle_t) <= hip_share::kMaxHandleBytes,
              "fabric handle does not fit the share descriptor");
#endif

// RAII wrapper for file descriptor management
struct FdGuard {
    int fd = -1;
    explicit FdGuard(int fd_val) : fd(fd_val) {}
    ~FdGuard() {
        if (fd != -1) {
            close(fd);
        }
    }
    // Disable copy/move
    FdGuard(const FdGuard&) = delete;
    FdGuard& operator=(const FdGuard&) = delete;
    FdGuard(FdGuard&&) = delete;
    FdGuard& operator=(FdGuard&&) = delete;
};

static bool checkHip(hipError_t result, const char* message) {
    if (result != hipSuccess) {
        LOG(ERROR) << message << " (Error code: " << result << " - "
                   << hipGetErrorString(result) << ")";
        return false;
    }
    return true;
}

// Wrapper around hipMemImportFromShareableHandle to handle ROCm version
// differences. In ROCm 7.1+, the signature was changed:
// the second argument is (void*)(uintptr_t)fd instead of a pointer to the fd
static hipError_t importFromShareableHandle(
    hipMemGenericAllocationHandle_t* handle, hipxFabricHandle* export_handle) {
    static const int runtime_version = []() {
        int version = 0;
        if (!checkHip(hipRuntimeGetVersion(&version),
                      "HipTransport: hipRuntimeGetVersion failed")) {
            return -1;
        }
        return version;
    }();

    if (runtime_version < 0) {
        return hipErrorInvalidValue;
    }

    if (runtime_version >= 70100000) {
        return hipMemImportFromShareableHandle(
            handle, (void*)(uintptr_t)export_handle->fd,
            HIPX_MEM_HANDLE_TYPE_POSIX_FD);
    } else {
        return hipMemImportFromShareableHandle(handle, export_handle,
                                               HIPX_MEM_HANDLE_TYPE_POSIX_FD);
    }
}

static int open_fd(const hipxFabricHandle& export_handle) {
    int fd = export_handle.fd;
    int pid = export_handle.pid;

    int pid_fd = (int)syscall(__NR_pidfd_open, pid, 0);
    if (pid_fd == -1) {
        LOG(ERROR) << "HIPTransport: pidfd_open error: " << strerror(errno)
                   << " ( " << pid << " " << fd << ")";
        return -1;
    }

    int open_fd = (int)syscall(__NR_pidfd_getfd, pid_fd, fd, 0);
    if (open_fd == -1) {
        LOG(ERROR) << "HIPTransport: pidfd_getfd error: " << strerror(errno)
                   << " ( " << pid << " " << fd << ")";
        close(pid_fd);
        return -1;
    }

    close(pid_fd);
    return open_fd;
}

static int openIPCHandle(const std::vector<unsigned char>& buffer,
                         void** shm_addr) {
    hipIpcMemHandle_t handle;
    memcpy(&handle, buffer.data(), sizeof(handle));
    if (!checkHip(hipIpcOpenMemHandle(shm_addr, handle,
                                      hipIpcMemLazyEnablePeerAccess),
                  "HipTransport: hipIpcOpenMemHandle failed")) {
        return -1;
    }
    return 0;
}

// IPC handles exported by this process: allocation base → published handle
// (its shm_name) → number of registrations publishing it. HIP cannot open a
// handle in the process that exported it (hipErrorInvalidContext), so a target
// registered by another TransferEngine in this process is copied to at its own
// address instead. Engines exporting the same allocation can publish different
// handles (the handle records the caller's current device), so each is tracked
// on its own. Never destroyed, so engines torn down during static destruction
// can still remove their entries.
using LocalIpcExports =
    std::unordered_map<uint64_t, std::unordered_map<std::string, size_t>>;

static RWSpinlock& localIpcExportsLock() {
    static RWSpinlock& lock = *new RWSpinlock();
    return lock;
}

static LocalIpcExports& localIpcExports() {
    static LocalIpcExports& exports = *new LocalIpcExports();
    return exports;
}

static void addLocalIpcExport(uint64_t base, const std::string& shm_name) {
    RWSpinlock::WriteGuard guard(localIpcExportsLock());
    localIpcExports()[base][shm_name]++;
}

static void removeLocalIpcExport(uint64_t base, const std::string& shm_name) {
    RWSpinlock::WriteGuard guard(localIpcExportsLock());
    auto base_it = localIpcExports().find(base);
    if (base_it == localIpcExports().end()) return;
    auto it = base_it->second.find(shm_name);
    if (it != base_it->second.end() && --it->second == 0) {
        base_it->second.erase(it);
        if (base_it->second.empty()) localIpcExports().erase(base_it);
    }
}

// True when `shm_name` is a handle this process published for `base`.
// Matching the handle, not just the address, keeps a peer process's buffer at
// the same virtual address from being mistaken for a local one.
static bool isLocalIpcExport(uint64_t base, const std::string& shm_name) {
    RWSpinlock::ReadGuard guard(localIpcExportsLock());
    auto base_it = localIpcExports().find(base);
    return base_it != localIpcExports().end() &&
           base_it->second.count(shm_name) > 0;
}

static int openShareableHandle(const std::vector<unsigned char>& buffer,
                               size_t length, void** shm_addr) {
    hipxFabricHandle export_handle;
    memcpy(&export_handle, buffer.data(), sizeof(export_handle));

    int opened_fd = open_fd(export_handle);
    if (opened_fd == -1) {
        LOG(ERROR) << "HIPTransport: failed to open fd";
        return -1;
    }
    // Use RAII guard for automatic fd cleanup
    FdGuard fd_guard(opened_fd);
    export_handle.fd = opened_fd;

    hipMemGenericAllocationHandle_t handle;
    if (!checkHip(importFromShareableHandle(&handle, &export_handle),
                  "HipTransport: importFromShareableHandle failed")) {
        return -1;
    }

    if (!checkHip(hipMemAddressReserve((hipDeviceptr_t*)shm_addr, length, 0,
                                       nullptr, 0),
                  "HipTransport: hipMemAddressReserve failed")) {
        (void)hipMemRelease(handle);
        return -1;
    }

    hipError_t map_err =
        hipMemMap((hipDeviceptr_t)*shm_addr, length, 0, handle, 0);
    // The mapping keeps the allocation alive.
    (void)hipMemRelease(handle);
    if (!checkHip(map_err, "HipTransport: hipMemMap failed")) {
        (void)hipMemAddressFree((hipDeviceptr_t)*shm_addr, length);
        return -1;
    }

    int device_count = 0;
    (void)hipGetDeviceCount(&device_count);
    std::vector<hipMemAccessDesc> accessDesc(device_count);
    for (int device_id = 0; device_id < device_count; ++device_id) {
        accessDesc[device_id].location.type = hipMemLocationTypeDevice;
        accessDesc[device_id].location.id = device_id;
        accessDesc[device_id].flags = hipMemAccessFlagsProtReadWrite;
    }

    if (!checkHip(hipMemSetAccess((hipDeviceptr_t)*shm_addr, length,
                                  accessDesc.data(), device_count),
                  "HipTransport: hipMemSetAccess failed")) {
        (void)hipMemUnmap((hipDeviceptr_t)*shm_addr, length);
        (void)hipMemAddressFree((hipDeviceptr_t)*shm_addr, length);
        return -1;
    }

    return 0;
}

// Device ordinal owning ptr, or -1 for host / unknown memory.
static int pointerDevice(const void* ptr) {
    if (!ptr) return -1;
    hipPointerAttribute_t attributes;
    if (hipPointerGetAttributes(&attributes, ptr) != hipSuccess) {
        // Clear the sticky error so it does not leak into caller HIP calls.
        (void)hipGetLastError();
        return -1;
    }
    return attributes.type == hipMemoryTypeDevice ? attributes.device : -1;
}

static bool memcpyBatchEnabled() {
#ifdef MC_HIP_HAS_MEMCPY_BATCH
    const char* env = getenv("MC_HIP_MEMCPY_BATCH");
    return !env || strcmp(env, "0") != 0;
#else
    return false;
#endif
}

static void setupP2PAccess(int num_devices) {
    // The loop switches devices; the guard restores the caller's on return.
    HipDeviceGuard device_guard;

    auto clearStickyPeerAccessError = [](int src_device, int dst_device) {
        // hipDeviceEnablePeerAccess may leave hipErrorPeerAccessAlreadyEnabled
        // in the runtime's last-error slot. Clear it so subsequent PyTorch HIP
        // calls (for example torch.empty during the next connector init) do not
        // observe a stale error.
        hipError_t last_error = hipGetLastError();
        if (last_error != hipSuccess &&
            last_error != hipErrorPeerAccessAlreadyEnabled) {
            LOG(WARNING) << "HipTransport: unexpected sticky HIP error after "
                            "enabling P2P access from device "
                         << src_device << " to device " << dst_device << " ("
                         << hipGetErrorString(last_error) << ")";
        }
    };

    for (int i = 0; i < num_devices; ++i) {
        if (!checkHip(hipSetDevice(i), "HipTransport: failed to set device")) {
            continue;
        }

        for (int j = 0; j < num_devices; ++j) {
            if (i == j) {
                continue;
            }

            int can_access_peer = 0;
            if (!checkHip(hipDeviceCanAccessPeer(&can_access_peer, i, j),
                          "HipTransport: failed to query peer access")) {
                continue;
            }

            if (can_access_peer) {
                hipError_t result = hipDeviceEnablePeerAccess(j, 0);
                if (result == hipErrorPeerAccessAlreadyEnabled) {
                    clearStickyPeerAccessError(i, j);
                } else if (result != hipSuccess) {
                    clearStickyPeerAccessError(i, j);
                    LOG(WARNING) << "HipTransport: failed to enable P2P access "
                                    "from device "
                                 << i << " to device " << j << " ("
                                 << hipGetErrorString(result) << ")";
                }
            } else if (i < j) {
                LOG(WARNING)
                    << "HipTransport: P2P access not available between device "
                    << i << " and device " << j;
            }
        }
    }
}

static int getNumStreams() {
    const char* env = getenv("MC_HIP_NUM_STREAMS");
    if (env) {
        try {
            int value = std::stoi(env);
            if (value > 0) {
                return value;
            }
            LOG(WARNING) << "MC_HIP_NUM_STREAMS value " << value
                         << " must be positive, using default "
                         << kDefaultNumStreams;
        } catch (...) {
            LOG(WARNING) << "Invalid MC_HIP_NUM_STREAMS value, using default "
                         << kDefaultNumStreams;
        }
    }
    return kDefaultNumStreams;
}

static int getNumEvents() {
    const char* env = getenv("MC_HIP_NUM_EVENTS");
    if (env) {
        try {
            int value = std::stoi(env);
            if (value > 0) {
                return value;
            }
            LOG(WARNING) << "MC_HIP_NUM_EVENTS value " << value
                         << " must be positive, using default "
                         << kDefaultNumEvents;
        } catch (...) {
            LOG(WARNING) << "Invalid MC_HIP_NUM_EVENTS value, using default "
                         << kDefaultNumEvents;
        }
    }
    return kDefaultNumEvents;
}

static bool posixFdMode() {
    // By default, use IPC mode. Same-host sharing of VMM memory through POSIX
    // fds is enabled only when MC_USE_HIP_IPC=0 or MC_USE_NVLINK_IPC=0 is
    // explicitly set.
    const char* hip_ipc = getenv("MC_USE_HIP_IPC");
    const char* nvlink_ipc = getenv("MC_USE_NVLINK_IPC");

    bool posix_fd = (hip_ipc && strcmp(hip_ipc, "0") == 0) ||
                    (nvlink_ipc && strcmp(nvlink_ipc, "0") == 0);

    if (!posix_fd) {
        return false;
    }

    int num_devices = 0;
    if (!checkHip(hipGetDeviceCount(&num_devices),
                  "HipTransport: hipGetDeviceCount failed")) {
        return false;
    }

    if (num_devices == 0) {
        LOG(ERROR) << "HipTransport: no device found";
        return false;
    }

    // Check if all devices support virtual memory management,
    // which is required for POSIX fd sharing
    for (int device_id = 0; device_id < num_devices; ++device_id) {
        hipDevice_t device;
        if (!checkHip(hipDeviceGet(&device, device_id),
                      "HipTransport: hipDeviceGet failed")) {
            return false;
        }

        int vmm_supported = 0;
        hipError_t result = hipDeviceGetAttribute(
            &vmm_supported, hipDeviceAttributeVirtualMemoryManagementSupported,
            device);
        if (result != hipSuccess || !vmm_supported) {
            LOG(WARNING) << "HipTransport: Device " << device_id
                         << " does not support virtual memory management, "
                         << "falling back to IPC mode";
            return false;
        }
    }

    return true;
}

#ifdef MC_HIP_HAS_FABRIC_HANDLE
// The attribute only says the GPU has UALink; an accelerator that is not
// provisioned yet still creates fabric allocations and fails at export. Every
// step is expected to fail off-fabric, so each sticky error is consumed here
// rather than surfacing at an unrelated call later.
static bool fabricRoundTrip(int device) {
    int supported = 0;
    if (hipDeviceGetAttribute(&supported,
                              hipDeviceAttributeHandleTypeFabricSupported,
                              device) != hipSuccess ||
        !supported) {
        (void)hipGetLastError();
        return false;
    }
    // hipMemImportFromShareableHandle imports onto the current device.
    HipDeviceGuard guard(device);
    if (!guard.set_ok()) {
        (void)hipGetLastError();
        return false;
    }
    hipMemAllocationProp prop = {};
    prop.type = hipMemAllocationTypePinned;
    prop.location.type = hipMemLocationTypeDevice;
    prop.location.id = device;
    prop.requestedHandleType = hipMemHandleTypeFabric;
    size_t granularity = 0;
    if (hipMemGetAllocationGranularity(&granularity, &prop,
                                       hipMemAllocationGranularityMinimum) !=
            hipSuccess ||
        granularity == 0) {
        (void)hipGetLastError();
        return false;
    }
    hipMemGenericAllocationHandle_t handle;
    if (hipMemCreate(&handle, granularity, &prop, 0) != hipSuccess) {
        (void)hipGetLastError();
        return false;
    }
    hipMemFabricHandle_t shared = {};
    hipMemGenericAllocationHandle_t imported;
    const bool ok =
        hipMemExportToShareableHandle(&shared, handle, hipMemHandleTypeFabric,
                                      0) == hipSuccess &&
        hipMemImportFromShareableHandle(&imported, &shared,
                                        hipMemHandleTypeFabric) == hipSuccess;
    if (ok)
        (void)hipMemRelease(imported);
    else
        (void)hipGetLastError();
    (void)hipMemRelease(handle);
    if (!ok) {
        LOG(WARNING) << "HipTransport: device " << device
                     << " reports UALink but cannot export or import a fabric "
                        "handle (accelerator not provisioned?); fabric "
                        "sharing is disabled on it";
    }
    return ok;
}
#endif

// Whether memory on `device` is shared through fabric handles.
static bool deviceSupportsFabric(int device) {
#ifdef MC_HIP_HAS_FABRIC_HANDLE
    if (ualink::fabricDisabledByEnv()) return false;
    static std::mutex mutex;
    static std::map<int, bool> cache;
    std::lock_guard<std::mutex> lock(mutex);
    auto it = cache.find(device);
    if (it != cache.end()) return it->second;
    const bool supported = fabricRoundTrip(device);
    cache[device] = supported;
    return supported;
#else
    (void)device;
    return false;
#endif
}

// Whether addr is VMM memory created with the fabric handle type.
static bool isFabricAllocation(void* addr) {
#ifdef MC_HIP_HAS_FABRIC_HANDLE
    hipMemGenericAllocationHandle_t handle;
    if (hipMemRetainAllocationHandle(&handle, addr) != hipSuccess) {
        (void)hipGetLastError();
        return false;
    }
    hipMemAllocationProp prop = {};
    hipError_t err = hipMemGetAllocationPropertiesFromHandle(&prop, handle);
    (void)hipMemRelease(handle);
    if (err != hipSuccess) {
        (void)hipGetLastError();
        return false;
    }
    return (static_cast<int>(prop.requestedHandleTypes) &
            static_cast<int>(hipMemHandleTypeFabric)) != 0;
#else
    (void)addr;
    return false;
#endif
}

static const std::vector<ualink::VpodInfo>& localVpods() {
    static const std::vector<ualink::VpodInfo> vpods = []() {
        std::vector<ualink::VpodInfo> result;
        int count = 0;
        if (hipGetDeviceCount(&count) != hipSuccess) {
            (void)hipGetLastError();
            return result;
        }
        for (int device = 0; device < count; ++device) {
            char bdf[64] = {0};
            if (hipDeviceGetPCIBusId(bdf, sizeof(bdf), device) != hipSuccess) {
                (void)hipGetLastError();
                result.emplace_back();
                continue;
            }
            result.push_back(ualink::resolveVpod(bdf));
        }
        return result;
    }();
    return vpods;
}

static ualink::VpodInfo localVpod(int device) {
    const auto& vpods = localVpods();
    if (device < 0 || static_cast<size_t>(device) >= vpods.size()) return {};
    return vpods[device];
}

#ifdef MC_HIP_HAS_FABRIC_HANDLE
static size_t fabricMapAlignment() {
    static const size_t alignment = []() -> size_t {
        hipMemAllocationProp prop = {};
        prop.type = hipMemAllocationTypePinned;
        prop.location.type = hipMemLocationTypeDevice;
        prop.location.id = 0;
        prop.requestedHandleType = hipMemHandleTypeFabric;
        size_t granularity = 0;
        if (hipMemGetAllocationGranularity(
                &granularity, &prop, hipMemAllocationGranularityRecommended) !=
            hipSuccess) {
            (void)hipGetLastError();
            return 0;
        }
        return granularity;
    }();
    return alignment;
}
#endif

// Maps every chunk of a fabric export into one contiguous VA range. Access
// is granted separately, per device.
static int importFabric(const hip_share::Descriptor& share, uint64_t length,
                        void** base_out) {
#ifdef MC_HIP_HAS_FABRIC_HANDLE
    uint64_t total = 0;
    for (const auto& chunk : share.chunks) total += chunk.size;
    if (total != length) {
        LOG(ERROR) << "HipTransport: fabric chunks cover " << total
                   << " bytes but buffer length is " << length;
        return ERR_INVALID_ARGUMENT;
    }
    void* base = nullptr;
    if (!checkHip(hipMemAddressReserve((hipDeviceptr_t*)&base, length,
                                       fabricMapAlignment(), nullptr, 0),
                  "HipTransport: hipMemAddressReserve failed")) {
        return ERR_MEMORY;
    }
    size_t mapped = 0;
    auto rollback = [&]() {
        for (size_t i = 0; i < mapped; ++i) {
            const auto& chunk = share.chunks[i];
            (void)hipMemUnmap((hipDeviceptr_t)((char*)base + chunk.offset),
                              chunk.size);
        }
        (void)hipMemAddressFree((hipDeviceptr_t)base, length);
    };
    for (const auto& chunk : share.chunks) {
        hipMemFabricHandle_t fabric_handle = {};
        memcpy(fabric_handle.data, chunk.handle.data(),
               std::min(chunk.handle.size(), sizeof(fabric_handle.data)));
        hipMemGenericAllocationHandle_t handle;
        if (!checkHip(hipMemImportFromShareableHandle(&handle, &fabric_handle,
                                                      hipMemHandleTypeFabric),
                      "HipTransport: fabric handle import failed")) {
            rollback();
            return ERR_MEMORY;
        }
        hipError_t err = hipMemMap((hipDeviceptr_t)((char*)base + chunk.offset),
                                   chunk.size, 0, handle, 0);
        // The mapping keeps the allocation alive.
        (void)hipMemRelease(handle);
        if (!checkHip(err, "HipTransport: hipMemMap of fabric chunk failed")) {
            rollback();
            return ERR_MEMORY;
        }
        ++mapped;
    }
    *base_out = base;
    return 0;
#else
    (void)share;
    (void)length;
    (void)base_out;
    LOG(ERROR) << "HipTransport: built without HIP fabric handle support";
    return ERR_NOT_IMPLEMENTED;
#endif
}

// Exports [addr, addr + length) as fabric handles, one per backing
// allocation. The published range is widened to whole allocations.
static int exportFabric(void* addr, size_t length, int device,
                        TransferMetadata::BufferDesc& desc) {
#ifdef MC_HIP_HAS_FABRIC_HANDLE
    hip_share::Descriptor share;
    share.kind = hip_share::Kind::kFabric;
    share.owner_pid = getpid();
    share.owner_device = device;
    auto vpod = localVpod(device);
    if (vpod.valid) {
        share.ppod_id = vpod.ppod_id;
        share.vpod_id = vpod.vpod_id;
    }

    const uint64_t end = (uint64_t)addr + length;
    uint64_t cursor = (uint64_t)addr;
    uint64_t region_base = 0;
    while (cursor < end) {
        hipMemGenericAllocationHandle_t handle;
        if (hipMemRetainAllocationHandle(&handle, (void*)cursor) !=
            hipSuccess) {
            (void)hipGetLastError();
            LOG(WARNING) << "HipTransport: " << (void*)cursor
                         << " is not backed by a VMM allocation";
            return ERR_INVALID_ARGUMENT;
        }
        hipDeviceptr_t base = nullptr;
        size_t size = 0;
        hipError_t err =
            hipMemGetAddressRange(&base, &size, (hipDeviceptr_t)cursor);
        hipMemFabricHandle_t fabric_handle = {};
        if (err == hipSuccess)
            err = hipMemExportToShareableHandle(&fabric_handle, handle,
                                                hipMemHandleTypeFabric, 0);
        (void)hipMemRelease(handle);
        if (err != hipSuccess || size == 0) {
            (void)hipGetLastError();
            LOG(WARNING) << "HipTransport: fabric export at " << (void*)cursor
                         << " failed: " << hipGetErrorString(err);
            return ERR_INVALID_ARGUMENT;
        }
        if (share.chunks.empty()) region_base = (uint64_t)base;
        hip_share::Chunk chunk;
        chunk.offset = (uint64_t)base - region_base;
        chunk.size = size;
        chunk.handle.assign(fabric_handle.data,
                            fabric_handle.data + sizeof(fabric_handle.data));
        if (chunk.offset !=
            (share.chunks.empty()
                 ? 0
                 : share.chunks.back().offset + share.chunks.back().size)) {
            LOG(WARNING) << "HipTransport: allocations under " << addr
                         << " are not virtually contiguous";
            return ERR_INVALID_ARGUMENT;
        }
        share.chunks.push_back(std::move(chunk));
        cursor = (uint64_t)base + size;
    }

    desc.addr = region_base;
    desc.length = cursor - region_base;
    desc.shm_name = hip_share::encodeToShmName(share);
    if (globalConfig().trace) {
        LOG(INFO) << "HipTransport: fabric export " << addr << " +" << length
                  << " -> base " << (void*)region_base << " +" << desc.length
                  << " in " << share.chunks.size() << " chunk(s), vpod "
                  << (vpod.valid ? std::to_string(vpod.vpod_id) : "none");
    }
    return 0;
#else
    (void)addr;
    (void)length;
    (void)device;
    (void)desc;
    return ERR_NOT_IMPLEMENTED;
#endif
}

HipTransport::HipTransport()
    : use_posix_fd_(posixFdMode()),
      memcpy_batch_(memcpyBatchEnabled()),
      stream_pool_(getNumStreams()),
      event_pool_(getNumEvents()) {
    const auto vpod = localVpod(0);
    LOG(INFO) << "HipTransport: memcpy_batch=" << memcpy_batch_
              << " posix_fd=" << use_posix_fd_
              << " fabric=" << deviceSupportsFabric(0) << " vpod="
              << (vpod.valid ? std::to_string(vpod.vpod_id) + "@" +
                                   (vpod.ppod_id.empty() ? "*" : vpod.ppod_id) +
                                   " (" + vpod.source + ")"
                             : std::string("none"));
    // Enable P2P access for IPC mode
    if (!use_posix_fd_) {
        int num_devices = 0;
        if (!checkHip(hipGetDeviceCount(&num_devices),
                      "HipTransport: hipGetDeviceCount failed")) {
            return;
        }

        setupP2PAccess(num_devices);
    }
}

HipTransport::~HipTransport() {
    // An engine can be destroyed without unregistering its buffers
    // (freeEngine() does not), so drop its exports here; otherwise other
    // engines in this process would keep copying to the released buffers.
    {
        std::lock_guard<std::mutex> lock(register_mutex_);
        for (auto& [base, registration] : registered_base_refs_) {
            if (!use_posix_fd_) {
                removeLocalIpcExport(base, registration.shm_name);
            }
            if (registration.export_fd >= 0) close(registration.export_fd);
        }
    }
    for (auto& [key, entry] : remap_entries_) {
        if (entry.kind == hip_share::Kind::kIpc) {
            (void)hipIpcCloseMemHandle(entry.shm_addr);
        } else {
            (void)hipMemUnmap((hipDeviceptr_t)entry.shm_addr, entry.length);
            (void)hipMemAddressFree((hipDeviceptr_t)entry.shm_addr,
                                    entry.length);
        }
    }
    remap_entries_.clear();
}

int HipTransport::install(std::string& local_server_name,
                          std::shared_ptr<TransferMetadata> metadata,
                          std::shared_ptr<Topology> topology) {
    metadata_ = metadata;
    local_server_name_ = local_server_name;

    // Compose with any local segment another transport (e.g. RDMA) already
    // installed instead of overwriting it, so a single-node segment can
    // advertise both protocols (e.g. "rdma,hip"). Work on a copy (the map may
    // hand back a descriptor other threads are reading) and publish the new
    // one atomically via addLocalSegment.
    auto old_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    auto desc = std::make_shared<SegmentDesc>();
    if (!desc) return ERR_MEMORY;
    if (old_desc) *desc = *old_desc;

    desc->name = local_server_name_;
#ifdef ENABLE_MULTI_PROTOCOL
    if (desc->protocol.empty()) {
        desc->protocol = "hip";
    } else if (desc->protocol.find("hip") == std::string::npos) {
        desc->protocol += ",hip";
    }
#else
    desc->protocol = "hip";
#endif

    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

namespace {

// One event recorded after a device's copies. Each of their slices holds a
// reference; the last one to finish returns the event to the pool.
struct HipCompletionEvent {
    hipEvent_t event;
    int device_id;
    EventPool* pool;
    std::atomic<size_t> refs;
};

void releaseCompletionEvent(HipCompletionEvent* completion) {
    if (completion->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        completion->pool->putEvent(completion->event, completion->device_id);
        delete completion;
    }
}

// Only the caller that takes the event may query it and finish the slice.
HipCompletionEvent* takeCompletionEvent(Transport::Slice* slice) {
    return static_cast<HipCompletionEvent*>(__atomic_exchange_n(
        &slice->local.hip_event, nullptr, __ATOMIC_ACQ_REL));
}

// Slice cleanup hook: drop the reference of a slice freed while in flight.
// Finishes the slice if its copies are done (with wait, once they are), and
// returns whether it is finished.
bool finishSlice(Transport::Slice* slice, bool wait) {
    HipCompletionEvent* completion = takeCompletionEvent(slice);
    if (completion == nullptr) return true;
    hipError_t err = wait ? hipEventSynchronize(completion->event)
                          : hipEventQuery(completion->event);
    if (err == hipErrorNotReady) {
        // Still in flight; hand the event back for the next poll.
        __atomic_store_n(&slice->local.hip_event, completion, __ATOMIC_RELEASE);
        return false;
    }
    if (checkHip(err, "HipTransport: waiting for the copy event failed")) {
        slice->markSuccess();
    } else {
        slice->markFailed();
    }
    releaseCompletionEvent(completion);
    return true;
}

void releaseSliceEvent(Transport::Slice* slice) {
    if (auto* completion = takeCompletionEvent(slice)) {
        releaseCompletionEvent(completion);
    }
}

}  // namespace

Status HipTransport::submitDeviceCopies(int device_id,
                                        const std::vector<Prepared*>& items) {
    hipStream_t stream = stream_pool_.getNextStream(device_id);
    hipEvent_t event = stream ? event_pool_.getEvent(device_id) : nullptr;
    if (event == nullptr) {
        LOG(ERROR) << "HipTransport: failed to get a stream or event on device "
                   << device_id;
        for (Prepared* p : items) p->slice->markFailed();
        return Status::Memory("HipTransport: failed to get a stream or event");
    }

    std::vector<Prepared*> posted;
    std::vector<Prepared*> singles;
#ifdef MC_HIP_HAS_MEMCPY_BATCH
    std::vector<Prepared*> batched;
    for (Prepared* p : items) {
        (memcpy_batch_ && p->device_to_device ? batched : singles).push_back(p);
    }
    if (batched.size() == 1) singles.push_back(batched[0]);
    std::vector<void*> dsts, srcs;
    std::vector<size_t> sizes;
    for (size_t begin = 0; batched.size() > 1 && begin < batched.size();
         begin += kMaxCopiesPerBatch) {
        const size_t count =
            std::min(kMaxCopiesPerBatch, batched.size() - begin);
        dsts.resize(count);
        srcs.resize(count);
        sizes.resize(count);
        for (size_t i = 0; i < count; ++i) {
            Prepared* p = batched[begin + i];
            dsts[i] = p->dst;
            srcs[i] = const_cast<void*>(p->src);
            sizes[i] = p->slice->length;
        }
        size_t fail_idx = count;
        hipError_t err =
            hipMemcpyBatchAsync(dsts.data(), srcs.data(), sizes.data(), count,
                                nullptr, nullptr, 0, &fail_idx, stream);
        size_t accepted = count;
        if (err != hipSuccess) {
            (void)hipGetLastError();
            // Copies from fail_idx on are retried with hipMemcpyAsync. If
            // the runtime enqueued some of them anyway, the retry writes the
            // same bytes again.
            accepted = fail_idx < count ? fail_idx : 0;
            LOG_FIRST_N(WARNING, 10)
                << "HipTransport: hipMemcpyBatchAsync failed on device "
                << device_id << " (" << hipGetErrorString(err)
                << "), using hipMemcpyAsync for " << count - accepted << " of "
                << count << " copies";
        }
        auto first = batched.begin() + begin;
        posted.insert(posted.end(), first, first + accepted);
        singles.insert(singles.end(), first + accepted, first + count);
    }
#else
    singles = items;
#endif

    Status status = Status::OK();
    for (Prepared* p : singles) {
        hipError_t err = hipMemcpyAsync(p->dst, p->src, p->slice->length,
                                        hipMemcpyDefault, stream);
        if (checkHip(err, "HipTransport: hipMemcpyAsync failed")) {
            posted.push_back(p);
        } else {
            p->slice->markFailed();
            if (status.ok()) {
                status =
                    Status::Memory("HipTransport: async memory copy failed");
            }
        }
    }
    if (posted.empty()) {
        event_pool_.putEvent(event, device_id);
        return status;
    }

    if (!checkHip(hipEventRecord(event, stream),
                  "HipTransport: hipEventRecord failed")) {
        // Without an event, drain the copies in flight before failing them.
        event_pool_.putEvent(event, device_id);
        (void)hipStreamSynchronize(stream);
        for (Prepared* p : posted) p->slice->markFailed();
        return Status::Memory("HipTransport: failed to record event");
    }

    auto* completion =
        new HipCompletionEvent{event, device_id, &event_pool_, {posted.size()}};
    for (Prepared* p : posted) {
        p->slice->status = Slice::POSTED;
        __atomic_store_n(&p->slice->local.hip_event, completion,
                         __ATOMIC_RELEASE);
    }
    return status;
}

int HipTransport::sourceDevice(const void* source, uint64_t length,
                               PrepareCache& cache) {
    const uint64_t begin = (uint64_t)source;
    if (begin >= cache.src_begin && begin + length <= cache.src_end)
        return cache.src_device;
    {
        RWSpinlock::ReadGuard guard(local_regions_lock_);
        auto it = local_regions_.upper_bound(begin);
        if (it != local_regions_.begin()) {
            --it;
            if (begin + length <= it->second.first) {
                cache.src_begin = it->first;
                cache.src_end = it->second.first;
                cache.src_device = it->second.second;
                return cache.src_device;
            }
        }
    }
    return pointerDevice(source);
}

Status HipTransport::prepareRequest(const TransferRequest& request,
                                    Prepared& prepared, PrepareCache& cache) {
    int device_id = sourceDevice(request.source, request.length, cache);
    const bool src_on_device = device_id >= 0;
    if (!src_on_device && hipGetDevice(&device_id) != hipSuccess) {
        device_id = 0;
    }
    // Switch to the device that will run the copy (the local buffer's)
    // before the first relocation of a target opens its IPC handle, which
    // hipIpcOpenMemHandle maps for the current device.
    if (device_id != cache.current_device) {
        if (!checkHip(hipSetDevice(device_id),
                      "HipTransport: failed to set device context")) {
            return Status::InvalidArgument("failed to set device context");
        }
        cache.current_device = device_id;
        // A fabric mapping is accessible only from the devices granted it.
        cache.target_id = UINT64_MAX;
    }

    uint64_t dest_addr = request.target_offset;
    bool dst_on_device = true;
    if (request.target_id != LOCAL_SEGMENT_ID) {
        auto& target = cache.target;
        const bool hit =
            cache.target_id == request.target_id && dest_addr >= target.addr &&
            dest_addr + request.length <= target.addr + target.length;
        if (hit) {
            dest_addr = dest_addr - target.addr + target.mapped;
        } else {
            cache.target_id = UINT64_MAX;
            if (relocateSharedMemoryAddress(dest_addr, request.length,
                                            request.target_id, &target)) {
                return Status::Memory("device memory not registered");
            }
            cache.target_id = request.target_id;
        }
    } else {
        dst_on_device = pointerDevice((void*)dest_addr) >= 0;
    }

    prepared.device_id = device_id;
    if (request.opcode == TransferRequest::READ) {
        prepared.dst = request.source;
        prepared.src = (const void*)dest_addr;
    } else {
        prepared.dst = (void*)dest_addr;
        prepared.src = request.source;
    }
    prepared.device_to_device = src_on_device && dst_on_device;
    return Status::OK();
}

Status HipTransport::submitTasks(
    const std::vector<std::pair<TransferTask*, const TransferRequest*>>&
        tasks) {
    // Resolve every request first, so a bad one fails the whole submission
    // instead of leaving earlier copies in flight behind an error.
    HipDeviceGuard device_guard;
    std::vector<Prepared> prepared(tasks.size());
    PrepareCache cache;
    Status status = Status::OK();
    for (size_t i = 0; i < tasks.size() && status.ok(); ++i) {
        status = prepareRequest(*tasks[i].second, prepared[i], cache);
    }

    std::map<int, std::vector<Prepared*>> device_items;
    for (size_t i = 0; i < tasks.size(); ++i) {
        TransferTask& task = *tasks[i].first;
        const TransferRequest& request = *tasks[i].second;
        Prepared& p = prepared[i];
        task.total_bytes = request.length;

        Slice* slice = getSliceCache().allocate();
        slice->source_addr = (char*)request.source;
        slice->local.dest_addr =
            (char*)(request.opcode == TransferRequest::READ ? p.src : p.dst);
        slice->local.hip_event = nullptr;
        slice->length = request.length;
        slice->opcode = request.opcode;
        slice->task = &task;
        slice->target_id = request.target_id;
        slice->status = Slice::PENDING;
        slice->ts = getCurrentTimeInNano();
        slice->cleanup_callback = releaseSliceEvent;
        task.slice_list.push_back(slice);
        __sync_fetch_and_add(&task.slice_count, 1);
        p.slice = slice;

        if (!status.ok()) {
            // Every task gets a failed slice so none reads as COMPLETED.
            slice->markFailed();
            continue;
        }
        device_items[p.device_id].push_back(&p);
    }

    // A failure on one device fails only its slices: copies already enqueued
    // on other devices stay tracked by their events, and the first error is
    // returned.
    for (auto& [device_id, items] : device_items) {
        Status device_status = Status::OK();
        if (!checkHip(hipSetDevice(device_id),
                      "HipTransport: failed to set device context")) {
            for (Prepared* p : items) p->slice->markFailed();
            device_status =
                Status::InvalidArgument("failed to set device context");
        } else {
            device_status = submitDeviceCopies(device_id, items);
        }
        if (status.ok()) status = device_status;
    }

#ifdef USE_EVENT_DRIVEN_COMPLETION
    // Event-driven waiters (e.g. Mooncake Store) block on the batch's
    // condition variable and never call getTransferStatus, which is what
    // finishes a slice here. Finish the copies before returning instead, as
    // before submission became asynchronous.
    for (auto& [device_id, items] : device_items) {
        for (Prepared* p : items) finishSlice(p->slice, true);
    }
#endif
    return status;
}

Status HipTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR) << "HipTransport: Exceed the limitation of current batch's "
                      "capacity";
        return Status::InvalidArgument(
            "HipTransport: Exceed the limitation of capacity, batch id: " +
            std::to_string(batch_id));
    }

    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());

    std::vector<std::pair<TransferTask*, const TransferRequest*>> tasks;
    for (auto& request : entries) {
        tasks.emplace_back(&batch_desc.task_list[task_id++], &request);
    }
    return submitTasks(tasks);
}

Status HipTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                       TransferStatus& status) {
    auto& batch_desc = *((BatchDesc*)(batch_id));
    const size_t task_count = batch_desc.task_list.size();

    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "HipTransport::getTransferStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }

    // Get task and status info
    auto& task = batch_desc.task_list[task_id];
    for (Slice* slice : task.slice_list) finishSlice(slice, false);
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Completion counters publish the preceding byte updates.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);

    // Determine completion status
    if (success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count) {
            status.s = TransferStatusEnum::FAILED;
        } else {
            status.s = TransferStatusEnum::COMPLETED;
        }
        task.is_finished = true;
    } else {
        status.s = TransferStatusEnum::WAITING;
    }

    return Status::OK();
}

Status HipTransport::submitTransferTask(
    const std::vector<TransferTask*>& task_list) {
    std::vector<std::pair<TransferTask*, const TransferRequest*>> tasks;
    for (auto* task_ptr : task_list) {
        assert(task_ptr && task_ptr->request);
        tasks.emplace_back(task_ptr, task_ptr->request);
    }
    return submitTasks(tasks);
}

namespace {

// Matches the descs this transport published into the shared local buffer
// list. Under multi-protocol the protocol field is authoritative; without it,
// the serialized IPC/fabric handle is the discriminator (only GPU-IPC
// transports fill shm_name, and they never coexist with HIP in one build).
bool isOwnDesc(const TransferMetadata::BufferDesc& desc) {
#ifdef ENABLE_MULTI_PROTOCOL
    return desc.protocol == "hip";
#else
    return !desc.shm_name.empty();
#endif
}

}  // namespace

int HipTransport::registerLocalMemory(void* addr, size_t length,
                                      const std::string& location,
                                      bool remote_accessible,
                                      bool update_metadata) {
    std::lock_guard<std::mutex> lock(register_mutex_);
    int rc = registerLocked(addr, length, location, remote_accessible);
    if (rc == 0 && registered_addr_to_base_.count((uint64_t)addr)) {
        const int device = pointerDevice(addr);
        if (device >= 0) {
            RWSpinlock::WriteGuard guard(local_regions_lock_);
            local_regions_[(uint64_t)addr] = {(uint64_t)addr + length, device};
        }
    }
    return rc;
}

int HipTransport::registerLocked(void* addr, size_t length,
                                 const std::string& location,
                                 bool remote_accessible) {
    if (globalConfig().trace) {
        LOG(INFO) << "register memory: addr " << addr << ", length " << length;
    }

    int fabric_rc = registerFabric(addr, length, location);
    if (fabric_rc != 1) return fabric_rc;

    // IPC-based memory registration
    if (!use_posix_fd_) {
        // Only device memory can be exported via HIP IPC. Callers that register
        // a batch across all transports (e.g. SGLang's PD metadata/aux buffers,
        // which live in host memory) also hand those host buffers to this
        // transport. Skip non-device memory gracefully and let RDMA/TCP
        // register it; returning an error would roll back the entire
        // multi-protocol batch and tear down every session.
        hipPointerAttribute_t attr;
        hipError_t attr_err = hipPointerGetAttributes(&attr, addr);
        if (attr_err != hipSuccess || attr.type != hipMemoryTypeDevice) {
            // Clear any sticky error the failed query latched so it does not
            // poison subsequent HIP calls made by the caller.
            (void)hipGetLastError();
            if (globalConfig().trace) {
                LOG(INFO) << "HipTransport: skipping non-device memory " << addr
                          << ", leaving it to other transports";
            }
            skipped_addrs_.insert((uint64_t)addr);
            return 0;
        }

        // Resolve the true hipMalloc base address. Framework caching
        // allocators (PyTorch, etc.) sub-allocate tensors within larger
        // hipMalloc segments. hipIpcGetMemHandle always returns a handle for
        // the entire segment, so we must register at segment granularity or
        // relocateSharedMemoryAddress() maps every sub-range back onto the
        // segment base and the peer silently reads the wrong bytes.
        void* base_ptr = nullptr;
        size_t alloc_size = 0;
        if (!checkHip(hipMemGetAddressRange((hipDeviceptr_t*)&base_ptr,
                                            &alloc_size, (hipDeviceptr_t)addr),
                      "HipTransport: hipMemGetAddressRange failed")) {
            return -1;
        }

        // Re-registering the same address is idempotent; a new sub-range of
        // an already exported allocation just takes another reference.
        uint64_t base = (uint64_t)base_ptr;
        if (!registered_addr_to_base_.emplace((uint64_t)addr, base).second) {
            return 0;
        }
        auto it = registered_base_refs_.find(base);
        if (it != registered_base_refs_.end()) {
            it->second.refs++;
            return 0;
        }

        // Get IPC handle. Zeroed first: the runtime leaves its reserved tail
        // unwritten, and the published bytes identify local exports.
        hipIpcMemHandle_t handle{};
        if (!checkHip(hipIpcGetMemHandle(&handle, base_ptr),
                      "HipTransport: hipIpcGetMemHandle failed")) {
            registered_addr_to_base_.erase((uint64_t)addr);
            return -1;
        }

        // Register buffer with metadata
        (void)remote_accessible;
        BufferDesc desc;
        desc.addr = (uint64_t)base_ptr;
        desc.length = alloc_size;
        desc.name = location;
        desc.shm_name = serializeBinaryData(&handle, sizeof(hipIpcMemHandle_t));
#ifdef ENABLE_MULTI_PROTOCOL
        desc.protocol = "hip";
#endif
        // Record the export before publishing it, so a same-process engine
        // that already sees the buffer also finds it here.
        addLocalIpcExport(base, desc.shm_name);
        int rc = metadata_->addLocalMemoryBuffer(desc, true);
        if (rc == 0) {
            registered_base_refs_[base] = {1, desc.shm_name};
        } else {
            removeLocalIpcExport(base, desc.shm_name);
            // addLocalMemoryBuffer appends the desc before publishing it;
            // drop the leftover so a failed registration leaves nothing
            // behind for a later rollback or unregister to miss.
            metadata_->removeLocalMemoryBuffer((void*)base, isOwnDesc, false);
            registered_addr_to_base_.erase((uint64_t)addr);
        }
        return rc;
    }

    // Fabric memory registration
    else {
        // Retain allocation handle
        hipMemGenericAllocationHandle_t handle;
        hipError_t result = hipMemRetainAllocationHandle(&handle, addr);
        if (result != hipSuccess) {
            LOG(WARNING) << "Memory region " << addr
                         << " is not allocated by hipMemCreate, "
                         << "but it can be used as local buffer";
            skipped_addrs_.insert((uint64_t)addr);
            return 0;
        }

        // Find whole physical page for memory registration
        void* real_addr;
        size_t real_size;
        result = hipMemGetAddressRange((hipDeviceptr_t*)&real_addr, &real_size,
                                       (hipDeviceptr_t)addr);
        if (result != hipSuccess) {
            LOG(WARNING) << "HipTransport: hipMemGetAddressRange failed: "
                         << result;
            const uint64_t granularity = 2ULL * 1024 * 1024;
            real_addr = addr;
            real_size = (length + granularity - 1) & ~(granularity - 1);
        }

        // Sub-ranges of one allocation share its page-granular registration.
        // Track aliases and reference-count them like the IPC path so an
        // unregister cannot consume another alias's registration. The
        // shareable handle for the page is exported only once, so drop the
        // retained allocation handle on these fast paths.
        uint64_t page = (uint64_t)real_addr;
        if (!registered_addr_to_base_.emplace((uint64_t)addr, page).second) {
            (void)hipMemRelease(handle);
            return 0;
        }
        auto refs_it = registered_base_refs_.find(page);
        if (refs_it != registered_base_refs_.end()) {
            refs_it->second.refs++;
            (void)hipMemRelease(handle);
            return 0;
        }

        // Export shareable handle
        hipxFabricHandle export_handle_raw = {};
        if (!checkHip(
                hipMemExportToShareableHandle(&export_handle_raw, handle,
                                              HIPX_MEM_HANDLE_TYPE_POSIX_FD, 0),
                "HipTransport: hipMemExportToShareableHandle failed")) {
            registered_addr_to_base_.erase((uint64_t)addr);
            (void)hipMemRelease(handle);
            return -1;
        }
        export_handle_raw.pid = getpid();
        // The shareable handle keeps the allocation alive on its own; drop
        // the reference taken above so registrations do not accumulate
        // retains over the process lifetime.
        (void)hipMemRelease(handle);

        (void)remote_accessible;
        BufferDesc desc;
        desc.addr = (uint64_t)real_addr;
        desc.length = real_size;
        desc.name = location;
        desc.shm_name = serializeBinaryData((const void*)&export_handle_raw,
                                            sizeof(hipxFabricHandle));
#ifdef ENABLE_MULTI_PROTOCOL
        desc.protocol = "hip";
#endif
        int rc = metadata_->addLocalMemoryBuffer(desc, true);
        if (rc == 0) {
            registered_base_refs_[page] = {1, {}, export_handle_raw.fd};
        } else {
            // addLocalMemoryBuffer appends the desc before publishing it;
            // drop the leftover so a failed registration leaves nothing
            // behind for a later rollback or unregister to miss.
            metadata_->removeLocalMemoryBuffer(real_addr, isOwnDesc, false);
            registered_addr_to_base_.erase((uint64_t)addr);
            close(export_handle_raw.fd);
        }
        return rc;
    }
}

int HipTransport::registerFabric(void* addr, size_t length,
                                 const std::string& location) {
    const int device = pointerDevice(addr);
    if (device < 0 || !deviceSupportsFabric(device) ||
        !isFabricAllocation(addr)) {
        return 1;
    }

    // Re-registering the same address is idempotent; a sub-range of an
    // already published buffer just takes another reference.
    if (registered_addr_to_base_.count((uint64_t)addr)) return 0;
    void* alloc_base = nullptr;
    size_t alloc_size = 0;
    if (!checkHip(hipMemGetAddressRange((hipDeviceptr_t*)&alloc_base,
                                        &alloc_size, (hipDeviceptr_t)addr),
                  "HipTransport: hipMemGetAddressRange failed")) {
        return -1;
    }
    const uint64_t base = (uint64_t)alloc_base;
    auto it = registered_base_refs_.find(base);
    if (it != registered_base_refs_.end()) {
        // Published through IPC or a POSIX fd.
        if (it->second.fabric_length == 0) return 1;
        if ((uint64_t)addr + length > base + it->second.fabric_length) {
            // Publishing a wider buffer would leave peers with the narrower
            // mapping of the old one.
            LOG(ERROR) << "HipTransport: " << addr << " +" << length
                       << " runs past the fabric buffer published at "
                       << alloc_base << " +" << it->second.fabric_length
                       << "; register the enclosing range first";
            return ERR_INVALID_ARGUMENT;
        }
        it->second.refs++;
        registered_addr_to_base_[(uint64_t)addr] = base;
        return 0;
    }

    BufferDesc desc;
    if (exportFabric(addr, length, device, desc)) {
        LOG(WARNING) << "HipTransport: " << addr
                     << " is not fabric-exportable, falling back to "
                     << (use_posix_fd_ ? "POSIX fd" : "IPC");
        return 1;
    }
    desc.name = location;
#ifdef ENABLE_MULTI_PROTOCOL
    desc.protocol = "hip";
#endif
    int rc = metadata_->addLocalMemoryBuffer(desc, true);
    if (rc) {
        // addLocalMemoryBuffer appends the desc before publishing it; drop
        // the leftover so a failed registration leaves nothing behind for a
        // later rollback or unregister to miss.
        metadata_->removeLocalMemoryBuffer((void*)base, isOwnDesc, false);
        return rc;
    }
    registered_addr_to_base_[(uint64_t)addr] = base;
    registered_base_refs_[base] = {1, {}, -1, desc.length};
    return 0;
}

int HipTransport::unregisterLocalMemory(void* addr, bool update_metadata) {
    // Hold register_mutex_ through the metadata removal, mirroring the
    // register path, so a concurrent register of another sub-range cannot
    // republish the buffer in between.
    std::lock_guard<std::mutex> lock(register_mutex_);
    auto alias_it = registered_addr_to_base_.find((uint64_t)addr);
    if (alias_it == registered_addr_to_base_.end()) {
        // The address is not one we registered. If it equals a live base or
        // page, slab-level cleanup must not drop the shared registration
        // while its aliases are still alive.
        if (registered_base_refs_.count((uint64_t)addr)) {
            return ERR_ADDRESS_NOT_REGISTERED;
        }
        // Skipped registrations belong to another transport; addresses we
        // never saw are invalid or repeated unregisters.
        if (skipped_addrs_.erase((uint64_t)addr) > 0) {
            return 0;
        }
        return ERR_ADDRESS_NOT_REGISTERED;
    }
    uint64_t base = alias_it->second;
    registered_addr_to_base_.erase(alias_it);
    skipped_addrs_.erase((uint64_t)addr);
    {
        RWSpinlock::WriteGuard guard(local_regions_lock_);
        local_regions_.erase((uint64_t)addr);
    }
    // Both maps are updated in pairs under this mutex, so the base always
    // has a refcount entry here. Only the last alias removes the shared
    // registration, whether it is keyed by IPC allocation base or fabric
    // physical page.
    auto reg_it = registered_base_refs_.find(base);
    if (--reg_it->second.refs > 0) return 0;
    if (!use_posix_fd_) removeLocalIpcExport(base, reg_it->second.shm_name);
    if (reg_it->second.export_fd >= 0) close(reg_it->second.export_fd);
    registered_base_refs_.erase(reg_it);
    return metadata_->removeLocalMemoryBuffer((void*)base, isOwnDesc,
                                              update_metadata);
}

int HipTransport::relocateSharedMemoryAddress(uint64_t& dest_addr,
                                              uint64_t length,
                                              uint64_t target_id,
                                              RelocatedBuffer* buffer) {
    auto desc = metadata_->getSegmentDescByID(target_id);
    if (!desc) {
        LOG(ERROR) << "HipTransport: unknown segment " << target_id;
        return ERR_INVALID_ARGUMENT;
    }

    // Search for matching buffer entry
    for (auto& entry : desc->buffers) {
        if (!entry.shm_name.empty() && entry.addr <= dest_addr &&
            dest_addr + length <= entry.addr + entry.length) {
            auto found = [&](uint64_t mapped) {
                dest_addr = dest_addr - entry.addr + mapped;
                if (buffer) *buffer = {entry.addr, entry.length, mapped};
                return 0;
            };
            // Fabric mappings are granted to the device running the copy.
            int device = -1;
            auto accessible = [&](const OpenedShmEntry& opened) {
                if (opened.kind != hip_share::Kind::kFabric) return true;
                if (device < 0 && hipGetDevice(&device) != hipSuccess) {
                    device = 0;
                }
                return device < 64 && (opened.access_mask >> device) & 1;
            };
            // Check if already remapped (shared lock)
            remap_lock_.lockShared();
            auto it =
                remap_entries_.find(std::make_pair(target_id, entry.addr));
            if (it != remap_entries_.end() && accessible(it->second)) {
                auto shm_addr = it->second.shm_addr;
                remap_lock_.unlockShared();
                return found((uint64_t)shm_addr);
            }
            remap_lock_.unlockShared();

            // Exported by this process: copy to it directly. Never cached, so
            // once its owner unregisters it or is destroyed, the next transfer
            // misses here and fails on the IPC path below.
            if (!use_posix_fd_ &&
                isLocalIpcExport(entry.addr, entry.shm_name)) {
                return found(entry.addr);
            }

            RWSpinlock::WriteGuard lock_guard(remap_lock_);
            if (!remap_entries_.count(std::make_pair(target_id, entry.addr))) {
                hip_share::Descriptor share;
                if (!hip_share::decodeFromShmName(entry.shm_name, share) ||
                    share.chunks.empty()) {
                    LOG(ERROR) << "HipTransport: unrecognized share handle "
                                  "for buffer "
                               << (void*)entry.addr;
                    return -1;
                }
                const std::vector<unsigned char> raw(
                    share.chunks[0].handle.begin(),
                    share.chunks[0].handle.end());

                void* shm_addr = nullptr;
                int rc = -1;
                switch (share.kind) {
                    case hip_share::Kind::kIpc:
                        rc = openIPCHandle(raw, &shm_addr);
                        break;
                    case hip_share::Kind::kPosixFd:
                        rc = openShareableHandle(raw, entry.length, &shm_addr);
                        break;
                    case hip_share::Kind::kFabric:
                        rc = importFabric(share, entry.length, &shm_addr);
                        break;
                    default:
                        LOG(ERROR)
                            << "HipTransport: cannot open a "
                            << hip_share::kindName(share.kind)
                            << " share handle for buffer " << (void*)entry.addr;
                        break;
                }
                if (rc != 0) {
                    return -1;
                }

                OpenedShmEntry shm_entry;
                shm_entry.shm_addr = shm_addr;
                shm_entry.length = entry.length;
                shm_entry.kind = share.kind;
                remap_entries_[std::make_pair(target_id, entry.addr)] =
                    shm_entry;
            }

            auto& opened =
                remap_entries_[std::make_pair(target_id, entry.addr)];
            if (!accessible(opened) && grantAccess(opened, device)) {
                return -1;
            }
            return found((uint64_t)opened.shm_addr);
        }
    }
    LOG(ERROR) << "Requested address " << (void*)dest_addr << " to "
               << (void*)(dest_addr + length) << " not found!";
    return ERR_INVALID_ARGUMENT;
}

int HipTransport::grantAccess(OpenedShmEntry& entry, int device) {
    hipMemAccessDesc access = {};
    access.location.type = hipMemLocationTypeDevice;
    access.location.id = device;
    access.flags = hipMemAccessFlagsProtReadWrite;
    if (!checkHip(hipMemSetAccess((hipDeviceptr_t)entry.shm_addr, entry.length,
                                  &access, 1),
                  "HipTransport: hipMemSetAccess on imported buffer failed")) {
        return ERR_MEMORY;
    }
    if (device >= 0 && device < 64) entry.access_mask |= 1ull << device;
    return 0;
}

bool HipTransport::isFabricReachable(const std::string& shm_name) {
    if (ualink::fabricDisabledByEnv()) return false;
    static std::mutex mutex;
    static std::unordered_map<std::string, bool> cache;
    {
        std::lock_guard<std::mutex> lock(mutex);
        auto it = cache.find(shm_name);
        if (it != cache.end()) return it->second;
    }
    hip_share::Descriptor share;
    bool reachable = hip_share::decodeFromShmName(shm_name, share) &&
                     share.kind == hip_share::Kind::kFabric;
    if (reachable) {
        reachable = false;
        for (const auto& vpod : localVpods()) {
            if (ualink::sameVpod(vpod, share.ppod_id, share.vpod_id)) {
                reachable = true;
                break;
            }
        }
    }
    std::lock_guard<std::mutex> lock(mutex);
    if (cache.size() >= 4096) cache.clear();
    cache[shm_name] = reachable;
    return reachable;
}

int HipTransport::registerLocalMemoryBatch(
    const std::vector<Transport::BufferEntry>& buffer_list,
    const std::string& location) {
    for (auto& buffer : buffer_list) {
        int rc = registerLocalMemory(buffer.addr, buffer.length, location, true,
                                     false);
        if (rc) return rc;
    }
    return metadata_->updateLocalSegmentDesc();
}

int HipTransport::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    int first_error = 0;
    for (auto& addr : addr_list) {
        int rc = unregisterLocalMemory(addr, false);
        if (rc && !first_error) first_error = rc;
    }
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    return first_error ? first_error : metadata_ret;
}

void* HipTransport::allocatePinnedLocalMemory(size_t size) {
    int hipDev;
    if (!checkHip(hipGetDevice(&hipDev), "HipTransport: hipGetDevice failed")) {
        return nullptr;
    }
    const bool fabric = deviceSupportsFabric(hipDev);
    if (!fabric && !posixFdMode()) {
        void* ptr = nullptr;
        if (!checkHip(hipMalloc(&ptr, size),
                      "HipTransport: hipMalloc failed")) {
            return nullptr;
        }
        return ptr;
    }

    size_t granularity = 0;
    hipDevice_t currentDev;
    hipMemAllocationProp prop = {};
    hipMemGenericAllocationHandle_t handle;
    void* ptr = nullptr;
    int flag = 0;

    if (!checkHip(hipDeviceGet(&currentDev, hipDev),
                  "HipTransport: hipDeviceGet failed")) {
        return nullptr;
    }

    prop.type = hipMemAllocationTypePinned;
    prop.location.type = hipMemLocationTypeDevice;
#ifdef MC_HIP_HAS_FABRIC_HANDLE
    prop.requestedHandleType =
        fabric ? hipMemHandleTypeFabric : HIPX_MEM_HANDLE_TYPE_POSIX_FD;
#else
    prop.requestedHandleType = HIPX_MEM_HANDLE_TYPE_POSIX_FD;
#endif
    prop.location.id = currentDev;

    hipError_t result = hipDeviceGetAttribute(
        &flag, hipDeviceAttributeVirtualMemoryManagementSupported, currentDev);
    if (!checkHip(result, "HipTransport: hipDeviceGetAttribute failed")) {
        return nullptr;
    }

    if (flag) prop.allocFlags.gpuDirectRDMACapable = 1;

    result = hipMemGetAllocationGranularity(&granularity, &prop,
                                            hipMemAllocationGranularityMinimum);
    if (!checkHip(result,
                  "HipTransport: hipMemGetAllocationGranularity failed")) {
        return nullptr;
    }

    size = (size + granularity - 1) & ~(granularity - 1);
    if (size == 0) size = granularity;

    result = hipMemCreate(&handle, size, &prop, 0);
    if (!checkHip(result, "HipTransport: hipMemCreate failed")) {
        return nullptr;
    }

    result = hipMemAddressReserve((hipDeviceptr_t*)&ptr, size, granularity,
                                  nullptr, 0);
    if (!checkHip(result, "HipTransport: hipMemAddressReserve failed")) {
        (void)hipMemRelease(handle);
        return nullptr;
    }

    result = hipMemMap((hipDeviceptr_t)ptr, size, 0, handle, 0);
    if (!checkHip(result, "HipTransport: hipMemMap failed")) {
        (void)hipMemAddressFree((hipDeviceptr_t)ptr, size);
        (void)hipMemRelease(handle);
        return nullptr;
    }

    int device_count = 0;
    (void)hipGetDeviceCount(&device_count);
    std::vector<hipMemAccessDesc> accessDesc(device_count);
    for (int idx = 0; idx < device_count; ++idx) {
        accessDesc[idx].location.type = hipMemLocationTypeDevice;
        accessDesc[idx].location.id = idx;
        accessDesc[idx].flags = hipMemAccessFlagsProtReadWrite;
    }

    result = hipMemSetAccess((hipDeviceptr_t)ptr, size, accessDesc.data(),
                             device_count);
    if (!checkHip(result, "HipTransport: hipMemSetAccess failed")) {
        (void)hipMemUnmap((hipDeviceptr_t)ptr, size);
        (void)hipMemAddressFree((hipDeviceptr_t)ptr, size);
        (void)hipMemRelease(handle);
        return nullptr;
    }

    return ptr;
}

void HipTransport::freePinnedLocalMemory(void* ptr) {
    if (!ptr) return;
    // Decided per pointer rather than by MC_USE_HIP_IPC, which may have
    // changed since the allocation.
    hipMemGenericAllocationHandle_t handle;
    if (hipMemRetainAllocationHandle(&handle, ptr) != hipSuccess) {
        (void)hipGetLastError();
        (void)hipFree(ptr);
        return;
    }

    hipDeviceptr_t base = nullptr;
    size_t size = 0;
    hipError_t result =
        hipMemGetAddressRange(&base, &size, (hipDeviceptr_t)ptr);
    if (checkHip(result, "HipTransport: hipMemGetAddressRange")) {
        (void)hipMemUnmap(base, size);
        (void)hipMemAddressFree(base, size);
    }

    // One reference from the retain above, one from hipMemCreate.
    (void)hipMemRelease(handle);
    (void)hipMemRelease(handle);
}
}  // namespace mooncake
