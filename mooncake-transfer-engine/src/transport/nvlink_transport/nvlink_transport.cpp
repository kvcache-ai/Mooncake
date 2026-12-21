// Copyright 2024 KVCache.AI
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

#include "transport/nvlink_transport/nvlink_transport.h"

#include <bits/stdint-uintn.h>
#include "cuda_alike.h"
#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <limits>
#include <map>
#include <memory>
#include <unordered_set>
#include <vector>

#include "common.h"
#include "cuda_memcpy_batch_compat.h"
#include "transport/cuda_copy_completion.h"
#include "common/serialization.h"
#include "config.h"
#include "transfer_engine.h"
#include "transfer_metadata.h"
#include "transport/transport.h"

static bool checkCudaErrorReturn(cudaError_t result, const char *message) {
    if (result != cudaSuccess) {
        LOG(ERROR) << message << " (Error code: " << result << " - "
                   << cudaGetErrorString(result) << ")" << std::endl;
        return false;
    }
    return true;
}

namespace mooncake {

namespace {

/// Per-device CUDA stream pool (thread-local).
/// Each thread maintains a map of device_id → stream.
/// The source buffer's device is queried via cudaPointerGetAttributes,
/// and the stream for THAT device is used for DMA copy submission.
struct CudaStreamEntry {
    cudaStream_t stream;
    int device_id;
};

class PerDeviceStreamPool {
   public:
    CudaStreamEntry getOrCreate(int device_id) {
        auto it = pool_.find(device_id);
        if (it != pool_.end()) return it->second;

        int saved_device = 0;
        cudaGetDevice(&saved_device);
        if (cudaSetDevice(device_id) != cudaSuccess) {
            LOG(ERROR) << "NvlinkTransport: cudaSetDevice(" << device_id
                       << ") failed when creating stream";
            return {nullptr, -1};
        }
        CudaStreamEntry entry;
        entry.device_id = device_id;
        cudaError_t err =
            cudaStreamCreateWithFlags(&entry.stream, cudaStreamNonBlocking);
        if (err != cudaSuccess)
            LOG(FATAL) << "Failed to create NVLink CUDA stream on device "
                       << device_id << ": " << cudaGetErrorString(err);
        cudaSetDevice(saved_device);

        cudaDeviceProp prop;
        std::string pci = "unknown";
        if (cudaGetDeviceProperties(&prop, device_id) == cudaSuccess) {
            pci = std::string(prop.name) + " PCI " +
                  std::to_string(prop.pciBusID) + ":" +
                  std::to_string(prop.pciDeviceID);
        }
        const char *visible =
#ifdef USE_MUSA
            getenv("MUSA_VISIBLE_DEVICES");
        constexpr const char *visible_name = "MUSA_VISIBLE_DEVICES";
#else
            getenv("CUDA_VISIBLE_DEVICES");
        constexpr const char *visible_name = "CUDA_VISIBLE_DEVICES";
#endif
        LOG(INFO) << "NvlinkTransport: NVLink CUDA stream created on device "
                  << device_id << " [physical: " << pci << "] " << visible_name
                  << "=" << (visible ? visible : "(not set)")
                  << " pid=" << getpid();
        pool_[device_id] = entry;
        return entry;
    }
    ~PerDeviceStreamPool() {
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        for (auto &kv : pool_) {
            cudaSetDevice(kv.first);
            if (kv.second.stream) cudaStreamDestroy(kv.second.stream);
        }
        cudaSetDevice(saved_device);
    }

   private:
    std::unordered_map<int, CudaStreamEntry> pool_;
};

static thread_local PerDeviceStreamPool tl_device_stream_pool;

/// Per-device event pool (thread-local). Caches one event per device to
/// avoid repeated create/destroy on device switches, and ensures proper
/// cleanup when the thread exits.
class PerDeviceEventPool {
   public:
    cudaEvent_t getOrCreate(int device_id) {
        auto it = pool_.find(device_id);
        if (it != pool_.end()) return it->second;
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        if (cudaSetDevice(device_id) != cudaSuccess) {
            LOG(ERROR) << "NvlinkTransport: cudaSetDevice(" << device_id
                       << ") failed when creating event";
            return nullptr;
        }
        cudaEvent_t event = nullptr;
        cudaError_t err =
            cudaEventCreateWithFlags(&event, cudaEventDisableTiming);
        if (err != cudaSuccess)
            LOG(FATAL) << "Failed to create NVLink sync event on device "
                       << device_id << ": " << cudaGetErrorString(err);
        cudaSetDevice(saved_device);
        pool_[device_id] = event;
        return event;
    }
    ~PerDeviceEventPool() {
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        for (auto &kv : pool_) {
            cudaSetDevice(kv.first);
            if (kv.second) cudaEventDestroy(kv.second);
        }
        cudaSetDevice(saved_device);
    }

   private:
    std::unordered_map<int, cudaEvent_t> pool_;
};

static thread_local PerDeviceEventPool tl_device_event_pool;

static cudaEvent_t getCallerSyncEvent() {
    int current_device = 0;
    cudaGetDevice(&current_device);
    return tl_device_event_pool.getOrCreate(current_device);
}

// cudaMemcpyAsync is issued against the current device context on MUSA.  Keep
// the caller's device intact while submitting work to a per-device stream.
class ScopedCudaDevice {
   public:
    explicit ScopedCudaDevice(int device) {
        status_ = cudaGetDevice(&saved_device_);
        if (status_ != cudaSuccess) return;
        if (saved_device_ != device) {
            status_ = cudaSetDevice(device);
            changed_ = status_ == cudaSuccess;
        }
    }

    ~ScopedCudaDevice() {
        if (changed_) {
            cudaError_t err = cudaSetDevice(saved_device_);
            if (err != cudaSuccess) {
                LOG(ERROR) << "NvlinkTransport: failed to restore device "
                           << saved_device_ << ": " << cudaGetErrorString(err);
            }
        }
    }

    bool ok() const { return status_ == cudaSuccess; }

   private:
    int saved_device_{-1};
    cudaError_t status_{cudaSuccess};
    bool changed_{false};
};

static int getDeviceForPointer(const void *ptr) {
    cudaPointerAttributes attr;
    if (cudaPointerGetAttributes(&attr, ptr) != cudaSuccess) {
        cudaGetLastError();
        return -1;
    }
    return (attr.type == cudaMemoryTypeDevice) ? attr.device : -1;
}

class DefaultNvlinkTransportPolicy final : public GpuIpcTransportPolicy {
   public:
    const char *protocol() const override { return "nvlink"; }
    const char *displayName() const override { return "NvlinkTransport"; }

    int selectStreamDevice(const void *local_buffer, const void * /*source*/,
                           const void * /*destination*/) const override {
        int device_id = getDeviceForPointer(local_buffer);
        if (device_id < 0) cudaGetDevice(&device_id);
        return device_id < 0 ? 0 : device_id;
    }

    cudaError_t openIpcMemHandle(void **address, cudaIpcMemHandle_t handle,
                                 const std::string & /*location*/,
                                 int &opened_device) const override {
        // Keep the legacy CUDA path byte-for-byte in terms of context
        // ownership.  The recorded device is only needed by policies (MUSA)
        // whose IPC close operation is context-sensitive.
        opened_device = -1;
        return cudaIpcOpenMemHandle(address, handle,
                                    cudaIpcMemLazyEnablePeerAccess);
    }

    cudaError_t closeIpcMemHandle(void *address,
                                  int /*opened_device*/) const override {
        return cudaIpcCloseMemHandle(address);
    }
};

static std::shared_ptr<GpuIpcTransportPolicy> makeDefaultNvlinkPolicy() {
    static std::shared_ptr<GpuIpcTransportPolicy> policy =
        std::make_shared<DefaultNvlinkTransportPolicy>();
    return policy;
}

}  // anonymous namespace

using Slice = Transport::Slice;

/// Submit batched memcpy operations using cudaMemcpyBatchAsync when available
/// (CUDA 12.8+), falling back to per-slice cudaMemcpyAsync otherwise.
/// Uses cudaMemcpySrcAccessOrderStream to ensure source data visibility for
/// P2P copies. This attribute is REQUIRED — without it, the GPU does not
/// insert the necessary memory barriers for P2P access, causing segfaults.
/// The caller must also establish GPU-level stream synchronization
/// (via cudaEventRecord + cudaStreamWaitEvent) before calling this function.
/// Individual slice errors are tracked so that slices whose memcpy failed
/// are marked as FAILED while successfully submitted ones are POSTED.
static void submitBatchMemcpy(const std::vector<Slice *> &slices,
                              const std::vector<void *> &srcs,
                              const std::vector<void *> &dsts,
                              const std::vector<size_t> &sizes,
                              const GpuIpcTransportPolicy *policy,
                              cudaStream_t stream, int stream_device) {
    if (slices.empty()) return;

    const size_t count = slices.size();

    // A vendor policy may provide a lower-CPU batch primitive.  MUSA uses
    // muMemoryTransferBatchAsync here; CUDA keeps the existing runtime paths
    // below.  A handled failure is terminal for this group: retrying with
    // per-slice copies could duplicate operations already accepted by the
    // driver.
    if (policy) {
        size_t fail_index = std::numeric_limits<size_t>::max();
        if (policy->submitBatchCopies(srcs, dsts, sizes, stream, fail_index)) {
            if (fail_index == count) {
                for (size_t i = 0; i < count; ++i) {
                    slices[i]->status = Slice::POSTED;
                    slices[i]->local.cuda_stream = (void *)stream;
                    slices[i]->local.cuda_device = stream_device;
                }
            } else {
                const size_t posted = fail_index < count ? fail_index : 0;
                for (size_t i = 0; i < posted; ++i) {
                    slices[i]->status = Slice::POSTED;
                    slices[i]->local.cuda_stream = (void *)stream;
                    slices[i]->local.cuda_device = stream_device;
                }
                for (size_t i = posted; i < count; ++i) {
                    if (slices[i]->status == Slice::PENDING) {
                        slices[i]->markFailed();
                    }
                }
            }
            return;
        }
    }

    // Log the active memcpy path once per process lifetime
    static const bool logged_once = [] {
#if CUDART_VERSION >= 13000
        LOG(INFO) << "NvlinkTransport: using cudaMemcpyBatchAsync "
                  << "(CUDA >= 13.0 path)";
#elif CUDART_VERSION >= 12080
        if (loadCudaMemcpyBatchAsync()) {
            LOG(INFO) << "NvlinkTransport: using cudaMemcpyBatchAsync "
                      << "(CUDA >= 12.8 path)";
        } else {
            LOG(INFO) << "NvlinkTransport: using per-slice cudaMemcpyAsync "
                      << "(libcudart.so.12 older than 12.8)";
        }
#else
        LOG(INFO) << "NvlinkTransport: using per-slice cudaMemcpyAsync "
                  << "(CUDA < 12.8 fallback path)";
#endif
        return true;
    }();
    (void)logged_once;

#if CUDART_VERSION >= 12080
    cudaError_t err = cudaSuccess;
    // srcAccessOrderStream is REQUIRED for P2P copies — without it, the GPU
    // does not insert necessary memory barriers for cross-device access,
    // resulting in segmentation faults. The caller also establishes a
    // GPU-level dependency via cudaEventRecord(cudaStreamPerThread) +
    // cudaStreamWaitEvent(nvlink_stream) to ensure source data is coherent
    // before the memcpy starts; these two mechanisms are complementary.
    cudaMemcpyAttributes attr{};
    attr.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t attrs_idx = 0;
    // cudaMemcpyBatchAsync in CUDA 12.8 takes non-const size_t* for sizes
    std::vector<size_t> mutable_sizes(sizes);
    size_t fail_idx = count;
#endif

#if CUDART_VERSION >= 13000
    err = cudaMemcpyBatchAsync(const_cast<const void **>(dsts.data()),
                               const_cast<const void **>(srcs.data()),
                               mutable_sizes.data(), static_cast<size_t>(count),
                               &attr, &attrs_idx, 1, stream);
    if (err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaMemcpyBatchAsync "
                   << "failed: " << cudaGetErrorString(err);
        // CUDA >= 13.0 does not return fail_idx; conservatively mark all
        // as FAILED since we cannot determine which copies succeeded.
        for (size_t i = 0; i < count; ++i) {
            if (slices[i]->status == Slice::PENDING) {
                slices[i]->markFailed();
            }
        }
    } else {
        for (size_t i = 0; i < count; ++i) {
            slices[i]->status = Slice::POSTED;
            slices[i]->local.cuda_stream = (void *)stream;
            slices[i]->local.cuda_device = stream_device;
        }
    }
#elif CUDART_VERSION >= 12080
    err = cudaMemcpyBatchAsyncCompat(
        const_cast<void **>(dsts.data()), const_cast<void **>(srcs.data()),
        mutable_sizes.data(), static_cast<size_t>(count), &attr, &attrs_idx, 1,
        &fail_idx, stream);
    if (err != cudaSuccess) {
        if (fail_idx < count) {
            LOG(ERROR) << "NvlinkTransport: cudaMemcpyBatchAsync "
                       << "failed at index " << fail_idx
                       << " (src=" << srcs[fail_idx]
                       << ", dst=" << dsts[fail_idx]
                       << ", size=" << sizes[fail_idx]
                       << "): " << cudaGetErrorString(err);
        } else {
            LOG(ERROR) << "NvlinkTransport: cudaMemcpyBatchAsync "
                       << "failed: " << cudaGetErrorString(err);
        }
        // Copies [0, fail_idx) were submitted successfully → POSTED.  The
        // runtime does not guarantee a useful index on every error; an
        // out-of-range value therefore means that no slice is safe to mark
        // POSTED.
        // Copy [fail_idx] failed → FAILED.
        // Copies (fail_idx, count) were never submitted → FAILED.
        const size_t posted = fail_idx < count ? fail_idx : 0;
        for (size_t i = 0; i < posted; ++i) {
            slices[i]->status = Slice::POSTED;
            slices[i]->local.cuda_stream = (void *)stream;
            slices[i]->local.cuda_device = stream_device;
        }
        for (size_t i = posted; i < count; ++i) {
            if (slices[i]->status == Slice::PENDING) {
                slices[i]->markFailed();
            }
        }
    } else {
        for (size_t i = 0; i < count; ++i) {
            slices[i]->status = Slice::POSTED;
            slices[i]->local.cuda_stream = (void *)stream;
            slices[i]->local.cuda_device = stream_device;
        }
    }
#else
    // Fallback for CUDA < 12.8: submit each memcpy individually
    for (size_t i = 0; i < count; ++i) {
        auto single_err = cudaMemcpyAsync(dsts[i], srcs[i], sizes[i],
                                          cudaMemcpyDefault, stream);
        if (single_err != cudaSuccess) {
            LOG(ERROR) << "NvlinkTransport: cudaMemcpyAsync failed at "
                       << "index " << i << ": "
                       << cudaGetErrorString(single_err);
            slices[i]->markFailed();
            continue;
        }
        slices[i]->status = Slice::POSTED;
        slices[i]->local.cuda_stream = (void *)stream;
        slices[i]->local.cuda_device = stream_device;
    }
    return;  // Slice states already set above
#endif
}

struct CopyGroup {
    std::vector<Slice *> slices;
    std::vector<void *> srcs;
    std::vector<void *> dsts;
    std::vector<size_t> sizes;
    cudaStream_t stream{nullptr};
};

// A single Mooncake batch may contain requests targeting different GPU
// ordinals.  MUSA groups by its policy-selected destination device so every
// copy uses the matching stream/context.  NVIDIA intentionally keeps its
// legacy behavior: one stream selected from the first request-local buffer.
static bool submitBatchMemcpyByDevice(
    const std::shared_ptr<GpuIpcTransportPolicy> &policy,
    const std::vector<Slice *> &slices, const std::vector<void *> &srcs,
    const std::vector<void *> &dsts, const std::vector<size_t> &sizes,
    std::string &error) {
    if (slices.empty()) return true;
    if (srcs.size() != slices.size() || dsts.size() != slices.size() ||
        sizes.size() != slices.size()) {
        error =
            std::string(policy->displayName()) + ": invalid copy vector sizes";
        return false;
    }

    auto fail_pending = [](const std::vector<Slice *> &failed_slices) {
        for (Slice *slice : failed_slices) {
            if (slice && slice->status == Slice::PENDING) slice->markFailed();
        }
    };

    auto prepare_stream = [&](int device, cudaStream_t &stream) {
        CudaStreamEntry stream_entry =
            tl_device_stream_pool.getOrCreate(device);
        if (!stream_entry.stream) {
            error = std::string(policy->displayName()) +
                    ": failed to create transfer stream on device " +
                    std::to_string(device);
            return false;
        }
        if (policy->requiresStreamDeviceGuard()) {
            ScopedCudaDevice guard(device);
            if (!guard.ok()) {
                error = std::string(policy->displayName()) +
                        ": failed to select transfer device " +
                        std::to_string(device);
                return false;
            }
        }
        stream = stream_entry.stream;
        return true;
    };

    auto submit_group =
        [&](int device, const std::vector<Slice *> &group_slices,
            const std::vector<void *> &group_srcs,
            const std::vector<void *> &group_dsts,
            const std::vector<size_t> &group_sizes, cudaStream_t stream) {
            if (policy->requiresStreamDeviceGuard()) {
                ScopedCudaDevice guard(device);
                if (!guard.ok()) {
                    error = std::string(policy->displayName()) +
                            ": failed to select transfer device " +
                            std::to_string(device);
                    return false;
                }
                submitBatchMemcpy(group_slices, group_srcs, group_dsts,
                                  group_sizes, policy.get(), stream, device);
#ifdef USE_CUDA
                cuda_completion::record(group_slices, stream, device);
#endif
                return true;
            }
            submitBatchMemcpy(group_slices, group_srcs, group_dsts, group_sizes,
                              policy.get(), stream, device);
#ifdef USE_CUDA
            cuda_completion::record(group_slices, stream, device);
#endif
            return true;
        };

    // Preserve the NVLink hot path and avoid allocation/copy overhead for the
    // common MUSA case where every entry selects the same destination device.
    int first_device = policy->selectStreamDevice(slices.front()->source_addr,
                                                  srcs.front(), dsts.front());
    if (first_device < 0) {
        error = std::string(policy->displayName()) +
                ": policy returned an invalid stream device";
        fail_pending(slices);
        return false;
    }

    bool homogeneous = true;
    std::vector<int> devices;
    if (policy->groupTransfersByDevice()) {
        devices.reserve(slices.size());
        devices.push_back(first_device);
        for (size_t i = 1; i < slices.size(); ++i) {
            int device = policy->selectStreamDevice(slices[i]->source_addr,
                                                    srcs[i], dsts[i]);
            if (device < 0) {
                error = std::string(policy->displayName()) +
                        ": policy returned an invalid stream device";
                fail_pending(slices);
                return false;
            }
            devices.push_back(device);
            homogeneous = homogeneous && device == first_device;
        }
    }

    if (!policy->groupTransfersByDevice() || homogeneous) {
        cudaStream_t stream = nullptr;
        if (!prepare_stream(first_device, stream) ||
            !submit_group(first_device, slices, srcs, dsts, sizes, stream)) {
            fail_pending(slices);
            return false;
        }
        return true;
    }

    std::map<int, CopyGroup> groups;
    auto append_to_group = [&](size_t i, int device) {
        auto &group = groups[device];
        group.slices.push_back(slices[i]);
        group.srcs.push_back(srcs[i]);
        group.dsts.push_back(dsts[i]);
        group.sizes.push_back(sizes[i]);
    };
    for (size_t i = 0; i < slices.size(); ++i) append_to_group(i, devices[i]);

    // Preflight every stream/context before submitting any group, so a setup
    // failure cannot leave a mixed-device task half POSTED and half PENDING.
    for (auto &[device, group] : groups) {
        if (!prepare_stream(device, group.stream)) {
            fail_pending(slices);
            return false;
        }
    }

    for (auto &[device, group] : groups) {
        if (!submit_group(device, group.slices, group.srcs, group.dsts,
                          group.sizes, group.stream)) {
            fail_pending(slices);
            return false;
        }
    }
    return true;
}

static int getNumDevices() {
    static int cached_num_devices = -1;
    if (cached_num_devices == -1) {
        if (!checkCudaErrorReturn(
                cudaGetDeviceCount(&cached_num_devices),
                "NvlinkTransport: cudaGetDeviceCount failed")) {
            return 0;
        }
    }
    return cached_num_devices;
}

static bool supportFabricMem() {
    // MC_USE_NVLINK_IPC=0 selects fabric memory and any other value selects
    // IPC, as in the Device API P2P transport, PG and the HIP transport.
    // Unset keeps this transport's default: fabric memory when supported.
    const char *nvlink_ipc = getenv("MC_USE_NVLINK_IPC");
    if (nvlink_ipc && strcmp(nvlink_ipc, "0") != 0) return false;

    int num_devices = 0;
    cudaError_t err = cudaGetDeviceCount(&num_devices);
    if (err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaGetDeviceCount failed: "
                   << cudaGetErrorString(err);
        return false;
    }
    if (num_devices == 0) {
        LOG(ERROR) << "NvlinkTransport: no device found";
        return false;
    }

#ifdef USE_CUDA
    for (int device_id = 0; device_id < num_devices; ++device_id) {
        int device_support_fabric_mem = 0;
        MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
            &device_support_fabric_mem,
            CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED, device_id);
        if (!device_support_fabric_mem) {
            return false;
        }
    }
#endif
    return true;
}

static bool enableP2PAccess(int src_device_id, int dst_device_id) {
    int canAccessPeer = 0;
    if (!checkCudaErrorReturn(cudaDeviceCanAccessPeer(
                                  &canAccessPeer, src_device_id, dst_device_id),
                              "NvlinkTransport: failed to query peer access")) {
        return false;
    }

    if (!canAccessPeer) {
        LOG(ERROR) << "NvlinkTransport: device " << src_device_id
                   << " cannot p2p access device " << dst_device_id;
        return false;
    }

    // enable src->dst p2p access
    if (!checkCudaErrorReturn(cudaSetDevice(src_device_id),
                              "NvlinkTransport: failed to set device")) {
        return false;
    }
    cudaError_t result = cudaDeviceEnablePeerAccess(dst_device_id, 0);

    if (result != cudaSuccess && result != cudaErrorPeerAccessAlreadyEnabled) {
        LOG(ERROR)
            << "NvlinkTransport: failed to enable p2p access (Error code: "
            << result << " - " << cudaGetErrorString(result) << ")"
            << std::endl;

        return false;
    }

    // enable dst->src p2p access
    if (!checkCudaErrorReturn(cudaSetDevice(dst_device_id),
                              "NvlinkTransport: failed to set device")) {
        return false;
    }
    result = cudaDeviceEnablePeerAccess(src_device_id, 0);

    if (result != cudaSuccess && result != cudaErrorPeerAccessAlreadyEnabled) {
        LOG(ERROR)
            << "NvlinkTransport: failed to enable p2p access (Error code: "
            << result << " - " << cudaGetErrorString(result) << ")"
            << std::endl;

        return false;
    }

    return true;
}

NvlinkTransport::NvlinkTransport()
    : NvlinkTransport(makeDefaultNvlinkPolicy(), supportFabricMem()) {}

// Seconds a peer mapping may stay unused before it is unmapped; 0 disables
// reclaim. Invalid values fall back to the default.
static uint64_t remapIdleSeconds() {
    constexpr uint64_t kDefaultSec = 60;
    constexpr uint64_t kMaxSec = 24 * 3600;
    const char *value = getenv("MC_NVLINK_REMAP_IDLE_SEC");
    if (!value) return kDefaultSec;
    errno = 0;
    char *end = nullptr;
    const unsigned long long sec = std::strtoull(value, &end, 10);
    // strtoull accepts a sign and leading spaces, and wraps "-1".
    if (!isdigit(static_cast<unsigned char>(value[0])) || *end != '\0' ||
        errno == ERANGE) {
        LOG(WARNING) << "NvlinkTransport: invalid MC_NVLINK_REMAP_IDLE_SEC="
                     << value << ", using " << kDefaultSec;
        return kDefaultSec;
    }
    if (sec > kMaxSec) {
        LOG(WARNING) << "NvlinkTransport: MC_NVLINK_REMAP_IDLE_SEC=" << value
                     << " capped at " << kMaxSec;
        return kMaxSec;
    }
    return sec;
}

NvlinkTransport::NvlinkTransport(std::shared_ptr<GpuIpcTransportPolicy> policy,
                                 bool use_fabric_mem)
    : use_fabric_mem_(use_fabric_mem), policy_(std::move(policy)) {
    if (!policy_) LOG(FATAL) << "NvlinkTransport requires a runtime policy";
    remap_idle_ns_ = remapIdleSeconds() * 1000000000ull;
    if (remap_idle_ns_ == 0) return;
    // Scan four times per window, so an idle mapping outlives it by <= 25%.
    const auto period = std::chrono::nanoseconds(remap_idle_ns_ / 4);
    reclaim_thread_ = std::thread([this, period] {
        std::unique_lock<std::mutex> lock(reclaim_mutex_);
        while (!reclaim_cv_.wait_for(lock, period,
                                     [this] { return reclaim_stop_; })) {
            lock.unlock();
            reclaimIdleMappings(remap_idle_ns_);
            lock.lock();
        }
    });
}

static uint64_t steadyNowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

NvlinkTransport::OpenedShmEntry *NvlinkTransport::pinMapping(
    const RemapKey &key, const std::string &shm_name, uint64_t length,
    int mapping_device) {
    // Pin under remap_lock_, so reclaim cannot take the entry between the
    // lookup and the pin.
    RWSpinlock::ReadGuard guard(remap_lock_);
    auto mapping_it = remap_entries_.find(key);
    if (mapping_it == remap_entries_.end() ||
        mapping_it->second.shm_name != shm_name ||
        mapping_it->second.length != length)
        return nullptr;
    auto device_it = mapping_it->second.by_device.find(mapping_device);
    if (device_it == mapping_it->second.by_device.end()) return nullptr;
    device_it->second->pin_count.fetch_add(1, std::memory_order_relaxed);
    return device_it->second.get();
}

void NvlinkTransport::unpinMapping(OpenedShmEntry *mapping) {
    if (!mapping) return;
    // Idle time counts from the end of the last copy, not its start.
    mapping->last_used_ns.store(steadyNowNs(), std::memory_order_relaxed);
    mapping->pin_count.fetch_sub(1, std::memory_order_release);
}

void NvlinkTransport::unpinSliceMapping(Slice *slice) {
    // Completion polling and batch cleanup may both get here.
    unpinMapping(static_cast<OpenedShmEntry *>(
        __atomic_exchange_n(&slice->local.mapping, nullptr, __ATOMIC_ACQ_REL)));
}

void NvlinkTransport::attachMapping(Slice *slice, OpenedShmEntry *mapping) {
    slice->local.mapping = mapping;
#ifdef USE_CUDA
    slice->cleanup_callback = [](Slice *slice) {
        auto *mapping = static_cast<OpenedShmEntry *>(__atomic_exchange_n(
            &slice->local.mapping, nullptr, __ATOMIC_ACQ_REL));
        if (!mapping) return cuda_completion::cleanup(slice);
        if (auto *completion = cuda_completion::take(slice)) {
            cuda_completion::DeviceGuard guard(completion->device);
            if (!guard.ok() ||
                cudaEventSynchronize(completion->event) != cudaSuccess) {
                // Transfer the pin and event reference, never the dying slice.
                auto *owner = mapping->owner;
                std::lock_guard<std::mutex> lock(owner->drain_mutex_);
                owner->pending_drains_.emplace_back(mapping, completion);
                return;
            }
            cuda_completion::release(completion);
        }
        unpinMapping(mapping);
    };
#else
    if (mapping) slice->cleanup_callback = unpinSliceMapping;
#endif
}

bool NvlinkTransport::unmapPeerBuffer(const OpenedShmEntry &entry) {
#ifdef USE_CUDA
    if (entry.pin_count.load(std::memory_order_acquire) != 0) return false;
#endif
    if (!use_fabric_mem_) {
        cudaError_t err =
            policy_->closeIpcMemHandle(entry.shm_addr, entry.device_id);
        if (err != cudaSuccess) {
            LOG(ERROR) << policy_->displayName()
                       << ": cudaIpcCloseMemHandle failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        return true;
    }
    CUresult result = MOONCAKE_CUDA_SYMBOL(cuMemUnmap)(
        (CUdeviceptr)entry.shm_addr, entry.length);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemUnmap failed: " << result;
        return false;
    }
    // The peer allocation is released once unmapped; a failed free only
    // leaks address space.
    result = MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)entry.shm_addr,
                                                    entry.length);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemAddressFree failed: " << result;
    }
    return true;
}

#ifdef USE_CUDA
void NvlinkTransport::retryPendingDrains(bool shutdown) {
    decltype(pending_drains_) pending;
    {
        std::lock_guard<std::mutex> lock(drain_mutex_);
        pending.swap(pending_drains_);
    }
    // Never block normal reclaim on a copy or hold a lock across CUDA calls.
    for (auto [mapping, completion] : pending) {
        auto result = shutdown ? cudaEventSynchronize(completion->event)
                               : cudaEventQuery(completion->event);
        if (result == cudaSuccess) {
            unpinMapping(mapping);
        } else if (!shutdown) {
            std::lock_guard<std::mutex> lock(drain_mutex_);
            pending_drains_.emplace_back(mapping, completion);
            continue;
        } else {
            LOG(ERROR)
                << "NVLink drain failed at shutdown; keeping mapping pinned";
        }
        cuda_completion::release(completion);
    }
}
#endif

void NvlinkTransport::reclaimIdleMappings(uint64_t idle_ns) {
    reclaimMappings(idle_ns, std::nullopt);
}

int NvlinkTransport::resetPeerMappingsQuiescent(uint64_t peer_id) {
    return reclaimMappings(0, peer_id) ? 0 : -1;
}

bool NvlinkTransport::reclaimMappings(uint64_t idle_ns,
                                      std::optional<uint64_t> peer_id) {
#ifdef USE_CUDA
    retryPendingDrains(false);
#endif
    struct IdleMapping {
        RemapKey key;
        std::string shm_name;
        uint64_t length;
        int mapping_device;
        std::unique_ptr<OpenedShmEntry> mapping;
    };
    std::lock_guard<std::mutex> import_guard(import_mutex_);
    bool pinned_peer = false;
    std::vector<IdleMapping> idle;
    std::vector<RetiredShmEntry> retired;
    {
        RWSpinlock::WriteGuard guard(remap_lock_);
        // Pins are taken under remap_lock_, so an entry seen unpinned here
        // cannot gain a user before it leaves the map.
        const uint64_t now = steadyNowNs();
        for (auto it = remap_entries_.begin(); it != remap_entries_.end();) {
            if (peer_id && it->first.first != *peer_id) {
                ++it;
                continue;
            }
            auto &peer = it->second;
            for (auto device_it = peer.by_device.begin();
                 device_it != peer.by_device.end();) {
                auto &mapping = *device_it->second;
                // Read the pin count first: its release publishes
                // last_used_ns.
                const bool pinned =
                    mapping.pin_count.load(std::memory_order_acquire) != 0;
                const uint64_t last =
                    mapping.last_used_ns.load(std::memory_order_relaxed);
                if (peer_id && pinned) pinned_peer = true;
                if (pinned ||
                    (!peer_id && (now < last || now - last < idle_ns))) {
                    ++device_it;
                    continue;
                }
                idle.push_back({it->first, peer.shm_name, peer.length,
                                device_it->first,
                                std::move(device_it->second)});
                device_it = peer.by_device.erase(device_it);
            }
            it = peer.by_device.empty() ? remap_entries_.erase(it)
                                        : std::next(it);
        }
        // Replaced mappings are never looked up again, so they go as soon
        // as their last copy completes.
        for (auto it = retired_remap_entries_.begin();
             it != retired_remap_entries_.end();) {
            if (peer_id && it->target_id != *peer_id) {
                ++it;
                continue;
            }
            if (it->mapping->pin_count.load(std::memory_order_acquire) != 0) {
                if (peer_id) pinned_peer = true;
                ++it;
                continue;
            }
            retired.push_back(std::move(*it));
            it = retired_remap_entries_.erase(it);
        }
    }
    auto unmap = [this, peer_id](const OpenedShmEntry &mapping) {
        if (mapping.context_device < 0) return unmapPeerBuffer(mapping);
        if (peer_id) {
            // Explicit reset runs on the caller's thread. Preserve its device.
            ScopedCudaDevice guard(mapping.context_device);
            return guard.ok() && unmapPeerBuffer(mapping);
        }
        // The reclaim thread owns its device. Avoid creating a context on 0.
        cudaSetDevice(mapping.context_device);
        return unmapPeerBuffer(mapping);
    };
    size_t released = 0;
    for (auto &entry : idle) {
        if (unmap(*entry.mapping)) {
            ++released;
            continue;
        }
        // Still mapped, so still usable: keep it and retry on a later pass.
        // import_mutex_ is held, so the identity cannot have changed.
        RWSpinlock::WriteGuard guard(remap_lock_);
        auto &peer = remap_entries_[entry.key];
        peer.shm_name = entry.shm_name;
        peer.length = entry.length;
        peer.by_device.emplace(entry.mapping_device, std::move(entry.mapping));
    }
    for (auto &entry : retired) {
        if (unmap(*entry.mapping)) {
            ++released;
            continue;
        }
        RWSpinlock::WriteGuard guard(remap_lock_);
        retired_remap_entries_.push_back(std::move(entry));
    }
    if (released) {
        LOG(INFO) << "NvlinkTransport: unmapped " << released
                  << " peer buffer(s)";
    }
    return !pinned_peer && released == idle.size() + retired.size();
}
//     int num_devices = getNumDevices();
//     if (globalConfig().trace) {
//         LOG(INFO) << "NvlinkTransport: use_fabric_mem_:" << use_fabric_mem_
//                   << ", num_devices: " << num_devices;
//     }

//     for (int src_device_id = 0; src_device_id < num_devices; ++src_device_id)
//     {
//         for (int dst_device_id = src_device_id + 1; dst_device_id <
//         num_devices;
//              ++dst_device_id) {
//             if (enableP2PAccess(src_device_id, dst_device_id)) {
//                 if (globalConfig().trace) {
//                     LOG(INFO)
//                         << "NvlinkTransport: enabled p2p access between
//                         device "
//                         << src_device_id << " and " << dst_device_id;
//                 }
//             } else {
//                 LOG(ERROR) << "NvlinkTransport: failed to enable p2p access "
//                               "between device "
//                            << src_device_id << " and " << dst_device_id;
//             }
//         }
//     }
// }

NvlinkTransport::~NvlinkTransport() {
    if (reclaim_thread_.joinable()) {
        {
            std::lock_guard<std::mutex> lock(reclaim_mutex_);
            reclaim_stop_ = true;
        }
        reclaim_cv_.notify_all();
        reclaim_thread_.join();
    }
#ifdef USE_CUDA
    retryPendingDrains(true);
#endif
    for (auto &[key, mapping] : remap_entries_) {
        for (auto &[device, entry] : mapping.by_device) unmapPeerBuffer(*entry);
    }
    for (auto &entry : retired_remap_entries_) unmapPeerBuffer(*entry.mapping);
    remap_entries_.clear();
    retired_remap_entries_.clear();
#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED
    std::lock_guard<std::mutex> lock(register_mutex_);
    for (auto it = host_numa_registration_handles_.begin();
         it != host_numa_registration_handles_.end();) {
        void *address = (it++)->first;
        const int rc = unregisterHostNumaMemoryLocked(
            address, true,
            [this](void *base, bool update) {
                return metadata_
                           ? metadata_->removeLocalMemoryBuffer(base, update)
                           : ERR_METADATA;
            },
            [this]() {
                return metadata_ ? metadata_->updateLocalSegmentDesc()
                                 : ERR_METADATA;
            });
        if (rc != 0) {
            // Destruction cannot offer a retry. Keep the registry pin so the
            // allocation cannot unmap a range whose cleanup is incomplete.
            LOG(ERROR) << "NvlinkTransport: HOST_NUMA cleanup incomplete for "
                       << address << ": " << rc
                       << "; unregister before destroying the transport";
        }
    }
#endif
}

int NvlinkTransport::install(std::string &local_server_name,
                             std::shared_ptr<TransferMetadata> metadata,
                             std::shared_ptr<Topology> topology) {
    metadata_ = metadata;
    local_server_name_ = local_server_name;

    auto desc = std::make_shared<SegmentDesc>();
    if (!desc) return ERR_MEMORY;
    desc->name = local_server_name_;
#ifdef ENABLE_MULTI_PROTOCOL
    if (policy_->preserveExistingMetadata()) {
        auto old_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
        if (old_desc) *desc = *old_desc;
        desc->name = local_server_name_;
        if (desc->protocol.empty()) {
            desc->protocol = policy_->protocol();
        } else if (desc->protocol.find(policy_->protocol()) ==
                   std::string::npos) {
            desc->protocol += ",";
            desc->protocol += policy_->protocol();
        }
    } else {
        desc->protocol = policy_->protocol();
    }
#else
    desc->protocol = policy_->protocol();
#endif
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

Status NvlinkTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest> &entries) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR)
            << "NvlinkTransport: Exceed the limitation of current batch's "
               "capacity";
        return Status::InvalidArgument(
            "NvlinkTransport: Exceed the limitation of capacity, batch id: " +
            std::to_string(batch_id));
    }

    // Synchronize with the caller's GPU work (e.g., PyTorch gather operations)
    // that produced the source data. We use cudaEventSynchronize (CPU-blocking)
    // instead of cudaStreamWaitEvent to avoid expensive cross-device event
    // operations on non-NVIDIA GPUs. The CPU blocking is acceptable because
    // the transfer depends on the caller's work anyway — they cannot overlap.
    cudaEvent_t sync_event = getCallerSyncEvent();
    cudaError_t sync_err = cudaEventRecord(sync_event, cudaStreamPerThread);
    if (sync_err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaEventRecord failed: "
                   << cudaGetErrorString(sync_err);
        return Status::Context("cudaEventRecord failed: " +
                               std::string(cudaGetErrorString(sync_err)));
    }
    sync_err = cudaEventSynchronize(sync_event);
    if (sync_err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaEventSynchronize failed: "
                   << cudaGetErrorString(sync_err);
        return Status::Context("cudaEventSynchronize failed: " +
                               std::string(cudaGetErrorString(sync_err)));
    }

    // Resolve every destination before adding any task or slice. Otherwise a
    // later relocation failure leaves earlier slices pending forever and
    // freeBatchID keeps deferring the batch; a rejected group also leaves the
    // batch's capacity untouched.
    std::vector<uint64_t> resolved_targets;
    resolved_targets.reserve(entries.size());
    std::vector<OpenedShmEntry *> mappings(entries.size(), nullptr);
    for (size_t index = 0; index < entries.size(); ++index) {
        const auto &request = entries[index];
        uint64_t dest_addr = request.target_offset;
        if (request.target_id != LOCAL_SEGMENT_ID) {
            int src_device = getDeviceForPointer(request.source);
            if (src_device < 0) cudaGetDevice(&src_device);
            int rc = relocateSharedMemoryAddress(dest_addr, request.length,
                                                 request.target_id, src_device,
                                                 &mappings[index]);
            if (rc) {
                for (auto *mapping : mappings) unpinMapping(mapping);
                return Status::Memory("device memory not registered");
            }
        }
        resolved_targets.push_back(dest_addr);
    }

    size_t task_id = batch_desc.task_list.size();
    batch_desc.task_list.resize(task_id + entries.size());

    // Phase 1: Prepare slices and collect memcpy parameters
    std::vector<void *> dsts, srcs;
    std::vector<size_t> sizes;
    std::vector<Slice *> slices;

    for (size_t index = 0; index < entries.size(); ++index) {
        const auto &request = entries[index];
        TransferTask &task = batch_desc.task_list[task_id];
        ++task_id;
        uint64_t dest_addr = resolved_targets[index];
        task.total_bytes = request.length;
        Slice *slice = getSliceCache().allocate();
#ifdef USE_CUDA
        cuda_completion::init(slice);
#endif
        attachMapping(slice, mappings[index]);
        slice->source_addr = (char *)request.source;
        slice->local.dest_addr = (char *)dest_addr;
        slice->length = request.length;
        slice->opcode = request.opcode;
        slice->task = &task;
        slice->target_id = request.target_id;
        slice->status = Slice::PENDING;
        slice->ts = getCurrentTimeInNano();
        task.slice_list.push_back(slice);
        __sync_fetch_and_add(&task.slice_count, 1);

        void *src = (request.opcode == TransferRequest::READ)
                        ? (void *)slice->local.dest_addr
                        : (void *)slice->source_addr;
        void *dst = (request.opcode == TransferRequest::READ)
                        ? slice->source_addr
                        : (void *)slice->local.dest_addr;
        srcs.push_back(src);
        dsts.push_back(dst);
        sizes.push_back(slice->length);
        slices.push_back(slice);
    }

    // Phase 2: Let the backend choose the submission device after IPC address
    // relocation, grouping a mixed-target batch by the selected device.
    std::string submit_error;
    if (!submitBatchMemcpyByDevice(policy_, slices, srcs, dsts, sizes,
                                   submit_error)) {
        return Status::Context(submit_error);
    }

    return Status::OK();
}

Status NvlinkTransport::getTransferStatus(BatchID batch_id, size_t task_id,
                                          TransferStatus &status) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "NvlinkTransport::getTransportStatus invalid argument, batch id: " +
            std::to_string(batch_id));
    }
    auto &task = batch_desc.task_list[task_id];
#ifdef USE_CUDA
    for (auto *slice : task.slice_list) {
        if (slice && slice->status == Slice::POSTED)
            cuda_completion::poll(slice, unpinSliceMapping);
    }
#else
    // Poll POSTED slices for async completion via cudaStreamQuery.  MUSA's
    // destination-owned stream may differ from the caller's current device;
    // its policy switches context for the query while CUDA keeps the legacy
    // direct-query behavior.
    std::map<int, std::unordered_map<cudaStream_t, cudaError_t>>
        stream_status_cache;
    for (auto *slice : task.slice_list) {
        if (slice && slice->status == Slice::POSTED) {
            cudaStream_t stream = (cudaStream_t)slice->local.cuda_stream;
            const int stream_device = slice->local.cuda_device;
            auto &device_cache = stream_status_cache[stream_device];
            auto it = device_cache.find(stream);
            cudaError_t cuda_err;
            if (it == device_cache.end()) {
                if (policy_->requiresStreamDeviceGuard()) {
                    ScopedCudaDevice guard(stream_device);
                    if (!guard.ok()) {
                        slice->markFailed();
                        continue;
                    }
                    cuda_err = cudaStreamQuery(stream);
                } else {
                    cuda_err = cudaStreamQuery(stream);
                }
                device_cache[stream] = cuda_err;
            } else {
                cuda_err = it->second;
            }
            if (cuda_err == cudaSuccess) {
                // Unpin first: once marked, the slice may be freed.
                unpinSliceMapping(slice);
                slice->markSuccess();
            } else if (cuda_err != cudaErrorNotReady) {
                slice->markFailed();
            }
        }
    }
#endif
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Completion counters publish the preceding byte updates.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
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

Status NvlinkTransport::submitTransferTask(
    const std::vector<TransferTask *> &task_list) {
    // MultiTransport already published these tasks to the caller. If the
    // group is rejected (caller sync or relocation failure), give each one a
    // failed slice so polling reports FAILED, not an empty task that reads as
    // COMPLETED with zero bytes.
    auto fail_rejected_tasks = [&task_list]() {
        for (auto *task : task_list) {
            assert(task);
            Slice *slice = getSliceCache().allocate();
#ifdef USE_CUDA
            cuda_completion::init(slice);
#endif
            slice->source_addr = nullptr;
            slice->length = 0;
            slice->task = task;
            slice->status = Slice::PENDING;
            task->slice_list.push_back(slice);
            __sync_fetch_and_add(&task->slice_count, 1);
            slice->markFailed();
        }
    };

    // Synchronize with caller's GPU work via cudaEventSynchronize.
    cudaEvent_t sync_event = getCallerSyncEvent();
    cudaError_t sync_err = cudaEventRecord(sync_event, cudaStreamPerThread);
    if (sync_err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaEventRecord failed: "
                   << cudaGetErrorString(sync_err);
        fail_rejected_tasks();
        return Status::Context("cudaEventRecord failed: " +
                               std::string(cudaGetErrorString(sync_err)));
    }
    sync_err = cudaEventSynchronize(sync_event);
    if (sync_err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaEventSynchronize failed: "
                   << cudaGetErrorString(sync_err);
        fail_rejected_tasks();
        return Status::Context("cudaEventSynchronize failed: " +
                               std::string(cudaGetErrorString(sync_err)));
    }

    // Keep submission atomic on relocation failures, as in submitTransfer():
    // no task may keep a pending slice when another request cannot be mapped.
    std::vector<uint64_t> resolved_targets;
    resolved_targets.reserve(task_list.size());
    std::vector<OpenedShmEntry *> mappings(task_list.size(), nullptr);
    for (size_t index = 0; index < task_list.size(); ++index) {
        assert(task_list[index]);
        assert(task_list[index]->request);
        const auto &request = *task_list[index]->request;
        uint64_t dest_addr = request.target_offset;
        if (request.target_id != LOCAL_SEGMENT_ID) {
            int src_device = getDeviceForPointer(request.source);
            if (src_device < 0) cudaGetDevice(&src_device);
            int rc = relocateSharedMemoryAddress(dest_addr, request.length,
                                                 request.target_id, src_device,
                                                 &mappings[index]);
            if (rc) {
                for (auto *mapping : mappings) unpinMapping(mapping);
                fail_rejected_tasks();
                return Status::Memory("device memory not registered");
            }
        }
        resolved_targets.push_back(dest_addr);
    }

    // Phase 1: Prepare slices and collect memcpy parameters
    std::vector<void *> dsts, srcs;
    std::vector<size_t> sizes;
    std::vector<Slice *> slices;

    for (size_t index = 0; index < task_list.size(); ++index) {
        auto &task = *task_list[index];
        auto &request = *task.request;
        uint64_t dest_addr = resolved_targets[index];
        task.total_bytes = request.length;
        Slice *slice = getSliceCache().allocate();
#ifdef USE_CUDA
        cuda_completion::init(slice);
#endif
        attachMapping(slice, mappings[index]);
        slice->source_addr = (char *)request.source;
        slice->local.dest_addr = (char *)dest_addr;
        slice->length = request.length;
        slice->opcode = request.opcode;
        slice->task = &task;
        slice->target_id = request.target_id;
        slice->status = Slice::PENDING;
        slice->ts = getCurrentTimeInNano();
        task.slice_list.push_back(slice);
        __sync_fetch_and_add(&task.slice_count, 1);

        void *src = (request.opcode == TransferRequest::READ)
                        ? (void *)slice->local.dest_addr
                        : (void *)slice->source_addr;
        void *dst = (request.opcode == TransferRequest::READ)
                        ? slice->source_addr
                        : (void *)slice->local.dest_addr;
        srcs.push_back(src);
        dsts.push_back(dst);
        sizes.push_back(slice->length);
        slices.push_back(slice);
    }

    // Phase 2: See submitTransfer() for backend-specific stream grouping.
    std::string submit_error;
    if (!submitBatchMemcpyByDevice(policy_, slices, srcs, dsts, sizes,
                                   submit_error)) {
        return Status::Context(submit_error);
    }

    return Status::OK();
}

int NvlinkTransport::registerLocalMemory(void *addr, size_t length,
                                         const std::string &location,
                                         bool remote_accessible,
                                         bool update_metadata) {
    std::lock_guard<std::mutex> lock(register_mutex_);
    if (globalConfig().trace) {
        LOG(INFO) << "register memory: addr " << addr << ", length " << length;
    }
    if (!use_fabric_mem_) {
        cudaPointerAttributes attr;
        cudaError_t err = cudaPointerGetAttributes(&attr, addr);
        if (err != cudaSuccess) {
            LOG(ERROR) << "NvlinkTransport: cudaPointerGetAttributes failed";
            return -1;
        }

        if (attr.type != cudaMemoryTypeDevice) {
            LOG(ERROR) << "Unsupported memory type, " << addr << " "
                       << attr.type;
            return -1;
        }

        cudaIpcMemHandle_t handle;
        err = cudaIpcGetMemHandle(&handle, addr);
        if (err != cudaSuccess) {
            LOG(ERROR) << "NvlinkTransport: cudaIpcGetMemHandle failed";
            return -1;
        }

        (void)remote_accessible;
        BufferDesc desc;
        desc.addr = (uint64_t)addr;
        desc.length = length;
        desc.name = policy_->normalizeMemoryLocation(addr, location);
        desc.shm_name =
            serializeBinaryData(&handle, sizeof(cudaIpcMemHandle_t));
#ifdef ENABLE_MULTI_PROTOCOL
        if (policy_->preserveExistingMetadata())
            desc.protocol = policy_->protocol();
#endif
        return metadata_->addLocalMemoryBuffer(desc, true);
    } else {
#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED
        const auto host_numa_result = registerHostNumaMemoryLocked(
            addr, length, location, update_metadata,
            [this](const BufferDesc &desc, bool update) {
                return metadata_->addLocalMemoryBuffer(desc, update);
            },
            [this](void *base, bool update) {
                return metadata_->removeLocalMemoryBuffer(base, update);
            },
            [this]() { return metadata_->updateLocalSegmentDesc(); });
        if (host_numa_result) return *host_numa_result;
#endif

        CUmemGenericAllocationHandle handle;
        auto result =
            MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(&handle, addr);
        if (result != CUDA_SUCCESS) {
            LOG(WARNING) << "Memory region " << addr
                         << " is not allocated by cuMemCreate, "
                         << "but it can be used as local buffer";
            return 0;
        }

        // Find whole physical page for memory registration
        void *real_addr;
        size_t real_size;
        result = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(
            (CUdeviceptr *)&real_addr, &real_size, (CUdeviceptr)addr);
        if (result != CUDA_SUCCESS) {
            LOG(WARNING) << "NvlinkTransport: cuMemGetAddressRange failed: "
                         << result;
            const uint64_t granularity = 2 * 1024 * 1024;
            real_addr = addr;
            real_size = (length + granularity - 1) & ~(granularity - 1);
        }

        CUmemFabricHandle export_handle;
        result = MOONCAKE_CUDA_SYMBOL(cuMemExportToShareableHandle)(
            &export_handle, handle, CU_MEM_HANDLE_TYPE_FABRIC, 0);
        // Drop the reference retained above, or the owner's free never
        // releases the allocation.
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR)
                << "NvlinkTransport: cuMemExportToShareableHandle failed: "
                << result;
            return -1;
        }

        (void)remote_accessible;
        BufferDesc desc;
        desc.addr = (uint64_t)real_addr;  // (uint64_t)addr;
        desc.length = real_size;          // length;
        desc.name = policy_->normalizeMemoryLocation(addr, location);
        desc.shm_name =
            serializeBinaryData(&export_handle, sizeof(CUmemFabricHandle));
#ifdef ENABLE_MULTI_PROTOCOL
        if (policy_->preserveExistingMetadata())
            desc.protocol = policy_->protocol();
#endif
        return metadata_->addLocalMemoryBuffer(desc, true);
    }
}

#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED
std::optional<int> NvlinkTransport::registerHostNumaMemoryLocked(
    void *addr, size_t length, const std::string &location,
    bool update_metadata, const AddLocalMemoryBufferOp &add_buffer,
    const RemoveLocalMemoryBufferOp &remove_buffer,
    const UpdateLocalSegmentDescOp &update_segment) {
    auto previous = host_numa_registration_handles_.find(addr);
    if (previous != host_numa_registration_handles_.end()) {
        if (previous->second.registration_succeeded ||
            previous->second.length != length)
            return ERR_ADDRESS_OVERLAPPED;
    }

    NvlinkHostNumaAllocation::DriverApi driver_api;
    using OwnedRangeResult = NvlinkHostNumaAllocation::OwnedRangeResult;
    const auto range =
        NvlinkHostNumaAllocation::AcquireOwnedRange(addr, length, &driver_api);
    if (range == OwnedRangeResult::kNotOwned) {
        if (previous != host_numa_registration_handles_.end())
            return ERR_INVALID_ARGUMENT;
        return std::nullopt;
    }
    if (range == OwnedRangeResult::kError) return ERR_MEMORY;
    if (range != OwnedRangeResult::kPinned) return ERR_INVALID_ARGUMENT;

    if (previous != host_numa_registration_handles_.end()) {
        // Keep the new pin across old cleanup, so Release cannot recycle the
        // VA between attempts. Deferred publication cannot waive old cleanup.
        const int rc = unregisterHostNumaMemoryLocked(addr, true, remove_buffer,
                                                      update_segment);
        if (rc != 0) {
            NvlinkHostNumaAllocation::ReleaseOwnedRange(addr, length);
            return rc;
        }
    }

    try {
        HostNumaRegistration pending;
        pending.api = std::move(driver_api);
        pending.length = length;
        const bool inserted =
            host_numa_registration_handles_.emplace(addr, std::move(pending))
                .second;
        if (!inserted) {
            NvlinkHostNumaAllocation::ReleaseOwnedRange(addr, length);
            return ERR_ADDRESS_OVERLAPPED;
        }
    } catch (...) {
        NvlinkHostNumaAllocation::ReleaseOwnedRange(addr, length);
        return ERR_MEMORY;
    }

    auto registration = host_numa_registration_handles_.find(addr);
    CUmemGenericAllocationHandle handle;
    const auto &api = registration->second.api;
    CUresult result = api.mem_retain_allocation_handle(&handle, addr);
    if (result != CUDA_SUCCESS) {
        LOG(WARNING) << "NvlinkTransport: failed to retain the exact HOST_NUMA "
                        "allocation handle for "
                     << addr << ": " << result;
        const int cleanup_rc = unregisterHostNumaMemoryLocked(
            addr, false, remove_buffer, update_segment);
        if (cleanup_rc != 0)
            LOG(ERROR) << "NvlinkTransport: HOST_NUMA pin cleanup failed: "
                       << cleanup_rc;
        return ERR_MEMORY;
    }
    registration->second.handle = handle;
    registration->second.handle_owned = true;

    CUmemFabricHandle export_handle;
    result = api.mem_export_to_shareable_handle(&export_handle, handle,
                                                CU_MEM_HANDLE_TYPE_FABRIC, 0);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: failed to export the exact HOST_NUMA "
                      "allocation handle for "
                   << addr << ": " << result;
        const int cleanup_rc = unregisterHostNumaMemoryLocked(
            addr, false, remove_buffer, update_segment);
        if (cleanup_rc != 0) {
            LOG(ERROR) << "NvlinkTransport: failed to release retained "
                          "HOST_NUMA handle after export failure for "
                       << addr << ": " << cleanup_rc;
        }
        return ERR_MEMORY;
    }

    BufferDesc desc;
    desc.addr = reinterpret_cast<uint64_t>(addr);
    desc.length = length;
    desc.name = location;
    desc.shm_name =
        serializeBinaryData(&export_handle, sizeof(CUmemFabricHandle));
    registration->second.metadata_removed_locally = false;
    registration->second.metadata_cleanup_complete = false;

    const int publication_rc = add_buffer(desc, update_metadata);
    if (publication_rc == 0) {
        registration->second.registration_succeeded = true;
        return 0;
    }

    const int rollback_rc = unregisterHostNumaMemoryLocked(
        addr, update_metadata, remove_buffer, update_segment);
    if (rollback_rc != 0) {
        LOG(ERROR) << "NvlinkTransport: failed to roll back exact HOST_NUMA "
                      "registration for "
                   << addr << ": " << rollback_rc;
    }
    return publication_rc;
}

int NvlinkTransport::unregisterHostNumaMemoryLocked(
    void *addr, bool update_metadata,
    const RemoveLocalMemoryBufferOp &remove_buffer,
    const UpdateLocalSegmentDescOp &update_segment) {
    auto registration = host_numa_registration_handles_.find(addr);
    if (registration == host_numa_registration_handles_.end())
        return ERR_ADDRESS_NOT_REGISTERED;

    if (!registration->second.metadata_removed_locally) {
        const int rc = remove_buffer(addr, update_metadata);
        if (rc == ERR_ADDRESS_NOT_REGISTERED) {
            registration->second.metadata_removed_locally = true;
            if (update_metadata) {
                const int update_rc = update_segment();
                if (update_rc != 0) return update_rc;
            }
            registration->second.metadata_cleanup_complete = update_metadata;
        } else if (rc != 0) {
            // removeLocalMemoryBuffer updates the local descriptor before it
            // attempts external publication.
            registration->second.metadata_removed_locally = true;
            return rc;
        } else {
            registration->second.metadata_removed_locally = true;
            registration->second.metadata_cleanup_complete = update_metadata;
        }
    } else if (!registration->second.metadata_cleanup_complete) {
        if (!update_metadata) return 0;
        const int rc = update_segment();
        if (rc != 0) return rc;
        registration->second.metadata_cleanup_complete = true;
    }

    // Deferred deletion is not permission to unmap the allocation. The batch
    // publisher (or a later unregister with update_metadata=true) completes it.
    if (!registration->second.metadata_cleanup_complete) return 0;

    // Project policy treats a non-success result as retaining this reference,
    // so the registration record remains available for a later retry.
    if (registration->second.handle_owned) {
        CUresult result =
            registration->second.api.mem_release(registration->second.handle);
        if (result != CUDA_SUCCESS) {
            LOG(ERROR)
                << "NvlinkTransport: failed to release retained HOST_NUMA "
                   "registration handle for "
                << addr << ": " << result;
            return ERR_MEMORY;
        }
        registration->second.handle_owned = false;
    }
    if (!NvlinkHostNumaAllocation::ReleaseOwnedRange(
            addr, registration->second.length))
        return ERR_MEMORY;
    host_numa_registration_handles_.erase(registration);
    return 0;
}

int NvlinkTransport::unregisterHostNumaMemoryBatchLocked(
    const std::vector<void *> &addr_list,
    const RemoveLocalMemoryBufferOp &remove_buffer,
    const UpdateLocalSegmentDescOp &update_segment) {
    int first_error = 0;
    bool needs_publication = false;
    for (void *addr : addr_list) {
        auto registration = host_numa_registration_handles_.find(addr);
        int rc = 0;
        if (registration != host_numa_registration_handles_.end()) {
            // Completed publication need not be repeated after a release
            // failure. Other records wait for the single batch publication.
            if (!registration->second.metadata_cleanup_complete) {
                rc = unregisterHostNumaMemoryLocked(addr, false, remove_buffer,
                                                    update_segment);
                needs_publication = true;
            }
        } else if (!NvlinkHostNumaAllocation::IsOwnedRangeBase(addr)) {
            // Keep legacy address/error semantics. Owned addresses without a
            // record are already done, including on a partial-batch retry.
            rc = remove_buffer(addr, false);
            needs_publication = true;
        }
        if (rc != 0 && first_error == 0) first_error = rc;
    }

    if (needs_publication) {
        const int rc = update_segment();
        if (rc != 0) return first_error ? first_error : rc;
        for (void *addr : addr_list) {
            auto registration = host_numa_registration_handles_.find(addr);
            if (registration != host_numa_registration_handles_.end() &&
                registration->second.metadata_removed_locally)
                registration->second.metadata_cleanup_complete = true;
        }
    }

    std::unordered_set<void *> finalized;
    for (void *addr : addr_list) {
        if (!finalized.insert(addr).second) continue;
        if (host_numa_registration_handles_.count(addr) == 0) continue;
        const int rc = unregisterHostNumaMemoryLocked(
            addr, false, remove_buffer, update_segment);
        if (rc != 0 && first_error == 0) first_error = rc;
    }
    return first_error;
}
#endif

int NvlinkTransport::unregisterLocalMemory(void *addr, bool update_metadata) {
#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED
    std::unique_lock<std::mutex> lock(register_mutex_);
    if (host_numa_registration_handles_.count(addr) == 0) {
        lock.unlock();
        return metadata_->removeLocalMemoryBuffer(addr, update_metadata);
    }
    return unregisterHostNumaMemoryLocked(
        addr, update_metadata,
        [this](void *base, bool update) {
            return metadata_->removeLocalMemoryBuffer(base, update);
        },
        [this]() { return metadata_->updateLocalSegmentDesc(); });
#else
    return metadata_->removeLocalMemoryBuffer(addr, update_metadata);
#endif
}

int NvlinkTransport::relocateSharedMemoryAddress(uint64_t &dest_addr,
                                                 uint64_t length,
                                                 uint64_t target_id,
                                                 int src_device,
                                                 OpenedShmEntry **mapping) {
    auto desc = metadata_->getSegmentDescByID(target_id);
    if (!desc) {
        LOG(ERROR) << "NvlinkTransport: unknown target segment " << target_id;
        return ERR_INVALID_ARGUMENT;
    }
    const bool source_device_mapping =
        !use_fabric_mem_ && policy_->useSourceDeviceForIpcOpen();
    if (source_device_mapping && src_device < 0 &&
        cudaGetDevice(&src_device) != cudaSuccess)
        return ERR_DEVICE_NOT_FOUND;
    const int mapping_device = source_device_mapping ? src_device : -1;
    int index = 0;
    for (auto &entry : desc->buffers) {
        if (!entry.shm_name.empty() && entry.addr <= dest_addr &&
            dest_addr + length <= entry.addr + entry.length) {
            const RemapKey key(target_id, entry.addr);
            OpenedShmEntry *opened =
                pinMapping(key, entry.shm_name, entry.length, mapping_device);
            std::unique_lock<std::mutex> import_guard(import_mutex_,
                                                      std::defer_lock);
            if (!opened) {
                // Another thread may have imported it while this one waited.
                import_guard.lock();
                opened = pinMapping(key, entry.shm_name, entry.length,
                                    mapping_device);
            }
            if (!opened) {
                void *shm_addr = nullptr;
                int ipc_device = -1;
                std::vector<unsigned char> output_buffer;
                deserializeBinaryData(entry.shm_name, output_buffer);
                if (output_buffer.size() == sizeof(cudaIpcMemHandle_t) &&
                    !use_fabric_mem_) {
                    cudaIpcMemHandle_t handle;
                    memcpy(&handle, output_buffer.data(), sizeof(handle));
                    auto open = [&]() {
                        return policy_->openIpcMemHandle(
                            &shm_addr, handle, entry.name, ipc_device);
                    };
                    cudaError_t err;
                    if (policy_->useSourceDeviceForIpcOpen()) {
                        ScopedCudaDevice device_guard(src_device);
                        if (!device_guard.ok()) return ERR_DEVICE_NOT_FOUND;
                        err = open();
                    } else {
                        err = open();
                    }
                    if (err != cudaSuccess) {
                        LOG(ERROR) << policy_->displayName()
                                   << ": cudaIpcOpenMemHandle failed: "
                                   << cudaGetErrorString(err);
                        return -1;
                    }
                } else if (output_buffer.size() == sizeof(CUmemFabricHandle) &&
                           use_fabric_mem_) {
                    CUmemFabricHandle export_handle;
                    memcpy(&export_handle, output_buffer.data(),
                           sizeof(export_handle));
                    CUmemGenericAllocationHandle handle;
                    auto result =
                        MOONCAKE_CUDA_SYMBOL(cuMemImportFromShareableHandle)(
                            &handle, &export_handle, CU_MEM_HANDLE_TYPE_FABRIC);
                    if (result != CUDA_SUCCESS) {
                        LOG(ERROR) << "NvlinkTransport: "
                                      "cuMemImportFromShareableHandle failed: "
                                   << result;
                        return -1;
                    }
                    result = MOONCAKE_CUDA_SYMBOL(cuMemAddressReserve)(
                        (CUdeviceptr *)&shm_addr, entry.length, 0, 0, 0);
                    if (result != CUDA_SUCCESS) {
                        LOG(ERROR)
                            << "NvlinkTransport: cuMemAddressReserve failed: "
                            << result;
                        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
                        return -1;
                    }
                    result = MOONCAKE_CUDA_SYMBOL(cuMemMap)(
                        (CUdeviceptr)shm_addr, entry.length, 0, handle, 0);
                    // A mapping holds its own reference to the allocation, so
                    // unmapping alone releases the peer's memory.
                    MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
                    if (result != CUDA_SUCCESS) {
                        LOG(ERROR)
                            << "NvlinkTransport: cuMemMap failed: " << result;
                        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)(
                            (CUdeviceptr)shm_addr, entry.length);
                        return -1;
                    }

                    int device_count;
                    cudaGetDeviceCount(&device_count);
                    CUmemAccessDesc accessDesc[device_count];
                    for (int device_id = 0; device_id < device_count;
                         ++device_id) {
                        accessDesc[device_id].location.type =
                            CU_MEM_LOCATION_TYPE_DEVICE;
                        accessDesc[device_id].location.id = device_id;
                        accessDesc[device_id].flags =
                            CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
                    }
                    result = MOONCAKE_CUDA_SYMBOL(cuMemSetAccess)(
                        (CUdeviceptr)shm_addr, entry.length, accessDesc,
                        device_count);
                    if (result != CUDA_SUCCESS) {
                        LOG(ERROR) << "NvlinkTransport: cuMemSetAccess failed: "
                                   << result;
                        MOONCAKE_CUDA_SYMBOL(cuMemUnmap)((CUdeviceptr)shm_addr,
                                                         entry.length);
                        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)(
                            (CUdeviceptr)shm_addr, entry.length);
                        return -1;
                    }
                } else {
                    LOG(ERROR) << "Mismatched NVLink data transfer method";
                    return -1;
                }
                auto imported = std::make_unique<OpenedShmEntry>();
#ifdef USE_CUDA
                imported->owner = this;
#endif
                imported->shm_addr = shm_addr;
                imported->length = entry.length;
                imported->device_id = ipc_device;
                imported->context_device = mapping_device;
                if (imported->context_device < 0)
                    cudaGetDevice(&imported->context_device);
                imported->pin_count.store(1, std::memory_order_relaxed);
                opened = imported.get();
                RWSpinlock::WriteGuard guard(remap_lock_);
                auto &peer = remap_entries_[key];
                if (peer.shm_name != entry.shm_name ||
                    peer.length != entry.length) {
                    // A new allocation or extent now occupies this published
                    // base. Retire the old mappings; reclaim unmaps each one
                    // once no in-flight copy pins it.
                    for (auto &[device, old] : peer.by_device) {
                        retired_remap_entries_.push_back(
                            {target_id, std::move(old)});
                    }
                    peer.by_device.clear();
                    peer.shm_name = entry.shm_name;
                    peer.length = entry.length;
                }
                peer.by_device.emplace(mapping_device, std::move(imported));
            }
            *mapping = opened;
            dest_addr = dest_addr - entry.addr + (uint64_t)opened->shm_addr;
            return 0;
        }
        index++;
    }
    LOG(ERROR) << "Requested address " << (void *)dest_addr << " to "
               << (void *)(dest_addr + length) << " not found!";
    return ERR_INVALID_ARGUMENT;
}

int NvlinkTransport::registerLocalMemoryBatch(
    const std::vector<Transport::BufferEntry> &buffer_list,
    const std::string &location) {
    for (auto &buffer : buffer_list) {
        int ret = registerLocalMemory(buffer.addr, buffer.length, location,
                                      true, false);
        if (ret) return ret;
    }
    return metadata_->updateLocalSegmentDesc();
}

int NvlinkTransport::unregisterLocalMemoryBatch(
    const std::vector<void *> &addr_list) {
#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED
    std::lock_guard<std::mutex> lock(register_mutex_);
    return unregisterHostNumaMemoryBatchLocked(
        addr_list,
        [this](void *base, bool update) {
            return metadata_->removeLocalMemoryBuffer(base, update);
        },
        [this]() { return metadata_->updateLocalSegmentDesc(); });
#else
    int first_error = 0;
    for (auto &addr : addr_list) {
        int ret = unregisterLocalMemory(addr, false);
        if (ret && !first_error) first_error = ret;
    }
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    return first_error ? first_error : metadata_ret;
#endif
}

void *NvlinkTransport::allocatePinnedLocalMemory(size_t size) {
    if (!supportFabricMem()) {
        void *ptr = nullptr;
        cudaMalloc(&ptr, size);
        return ptr;
    }
    size_t granularity = 0;
    CUdevice currentDev;
    CUmemAllocationProp prop = {};
    CUmemGenericAllocationHandle handle;
    void *ptr = nullptr;
    int cudaDev;
    int flag = 0;
    cudaError_t err = cudaGetDevice(&cudaDev);
    if (err != cudaSuccess) {
        LOG(ERROR) << "NvlinkTransport: cudaGetDevice failed: "
                   << cudaGetErrorString(err);
        return nullptr;
    }
    CUresult result = MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&currentDev, cudaDev);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuDeviceGet failed: " << result;
        return nullptr;
    }
    prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    prop.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    prop.requestedHandleTypes = CU_MEM_HANDLE_TYPE_FABRIC;
    prop.location.id = currentDev;
    result = MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
        &flag, CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_WITH_CUDA_VMM_SUPPORTED,
        currentDev);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuDeviceGetAttribute failed: "
                   << result;
        return nullptr;
    }
    if (flag) prop.allocFlags.gpuDirectRDMACapable = 1;
    result = MOONCAKE_CUDA_SYMBOL(cuMemGetAllocationGranularity)(
        &granularity, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemGetAllocationGranularity failed: "
                   << result;
        return nullptr;
    }
    // fix size
    size = (size + granularity - 1) & ~(granularity - 1);
    if (size == 0) size = granularity;
    result = MOONCAKE_CUDA_SYMBOL(cuMemCreate)(&handle, size, &prop, 0);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemCreate failed: " << result;
        return nullptr;
    }
    result = MOONCAKE_CUDA_SYMBOL(cuMemAddressReserve)((CUdeviceptr *)&ptr,
                                                       size, granularity, 0, 0);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemAddressReserve failed: " << result;
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return nullptr;
    }
    result =
        MOONCAKE_CUDA_SYMBOL(cuMemMap)((CUdeviceptr)ptr, size, 0, handle, 0);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemMap failed: " << result;
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return nullptr;
    }
    int device_count;
    cudaGetDeviceCount(&device_count);
    CUmemAccessDesc accessDesc[device_count];
    for (int idx = 0; idx < device_count; ++idx) {
        accessDesc[idx].location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        accessDesc[idx].location.id = idx;
        accessDesc[idx].flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
    }
    result = MOONCAKE_CUDA_SYMBOL(cuMemSetAccess)((CUdeviceptr)ptr, size,
                                                  accessDesc, device_count);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemSetAccess failed: " << result;
        MOONCAKE_CUDA_SYMBOL(cuMemUnmap)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        return nullptr;
    }
    // The mapping keeps the allocation alive until freePinnedLocalMemory().
    MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
    return ptr;
}

void NvlinkTransport::freePinnedLocalMemory(void *ptr) {
    if (!supportFabricMem()) {
        cudaFree(ptr);
        return;
    }
    CUmemGenericAllocationHandle handle;
    size_t size = 0;
    auto result =
        MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(&handle, ptr);
    if (result != CUDA_SUCCESS) {
        LOG(ERROR) << "NvlinkTransport: cuMemRetainAllocationHandle failed: "
                   << result;
        return;
    }
    result = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(NULL, &size,
                                                        (CUdeviceptr)ptr);
    if (result == CUDA_SUCCESS) {
        MOONCAKE_CUDA_SYMBOL(cuMemUnmap)((CUdeviceptr)ptr, size);
        MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)((CUdeviceptr)ptr, size);
    }
    MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
}
}  // namespace mooncake
