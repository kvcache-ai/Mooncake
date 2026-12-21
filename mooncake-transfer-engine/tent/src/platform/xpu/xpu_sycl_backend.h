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

// Real oneAPI SYCL backend for the Intel XPU platform.
//
// USE_XPU is a direct-link (native) build: XpuPlatform calls this backend
// directly and libsycl is linked into the binary -- there is no dlopen shim and
// no C ABI boundary. Because this header includes <sycl/sycl.hpp>, every
// translation unit that pulls it in MUST be compiled by the Intel DPC++
// compiler (icpx / clang with -fsycl); plain g++ cannot parse the SYCL headers.
// It is therefore a private header of platform_xpu (kept under src/, not the
// public include tree) and is included only by xpu_platform.cpp.
//
// Device selection prefers Intel GPUs but falls back to any available SYCL
// device (e.g. the OpenCL CPU runtime shipped in the oneAPI images), so the USM
// alloc/copy path is exercisable even on a host with no Intel GPU.

#ifndef TENT_SRC_PLATFORM_XPU_SYCL_BACKEND_H_
#define TENT_SRC_PLATFORM_XPU_SYCL_BACKEND_H_

#include <sycl/sycl.hpp>
// Level Zero interop: sycl::get_native<ext_oneapi_level_zero> hands back the
// ze_context_handle_t behind a SYCL context, which is what the dma-buf export
// below needs. <level_zero/ze_api.h> supplies the types (it ships with the
// oneAPI toolchain / level-zero-dev); the functions themselves are resolved
// from libze_loader at runtime (see ZeLoader), so platform_xpu adds no
// link-time dependency beyond libsycl.
#include <level_zero/ze_api.h>
#include <sycl/ext/oneapi/backend/level_zero.hpp>

#include <dlfcn.h>
#include <fcntl.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <vector>

#include "xpu_dmabuf_utils.h"

namespace mooncake {
namespace tent {

// The Level Zero entry points the dma-buf and IPC paths need, resolved lazily
// from the loader the SYCL runtime already has open (libze_loader.so.1). The
// SYCL Level Zero adapter has called zeInit by the time a SYCL context exists,
// so no separate initialisation is performed here.
class ZeLoader {
   public:
    static ZeLoader &instance() {
        static ZeLoader g;
        return g;
    }

    // Export (zeMemGetAllocProperties + zeMemGetAddressRange) is available.
    bool available() const { return get_alloc_properties_ && get_range_; }
    // Exportable allocation (zeMemAllocDevice + zeMemFree) is available.
    bool canAllocate() const { return alloc_device_ && mem_free_; }

    ze_result_t memAllocDevice(ze_context_handle_t ctx,
                               const ze_device_mem_alloc_desc_t *desc,
                               size_t size, size_t alignment,
                               ze_device_handle_t device, void **pptr) const {
        return alloc_device_(ctx, desc, size, alignment, device, pptr);
    }

    ze_result_t memFree(ze_context_handle_t ctx, void *ptr) const {
        return mem_free_(ctx, ptr);
    }

    // Cross-process sharing (zeMemGetIpcHandle on the exporter,
    // zeMemOpenIpcHandle + zeMemCloseIpcHandle on the importer) is available.
    bool canShare() const { return get_ipc_ && open_ipc_ && close_ipc_; }

    ze_result_t memGetIpcHandle(ze_context_handle_t ctx, const void *ptr,
                                ze_ipc_mem_handle_t *handle) const {
        return get_ipc_(ctx, ptr, handle);
    }

    ze_result_t memOpenIpcHandle(ze_context_handle_t ctx,
                                 ze_device_handle_t device,
                                 ze_ipc_mem_handle_t handle,
                                 ze_ipc_memory_flags_t flags,
                                 void **pptr) const {
        return open_ipc_(ctx, device, handle, flags, pptr);
    }

    ze_result_t memCloseIpcHandle(ze_context_handle_t ctx,
                                  const void *ptr) const {
        return close_ipc_(ctx, ptr);
    }

    ze_result_t memGetAllocProperties(ze_context_handle_t ctx, const void *ptr,
                                      ze_memory_allocation_properties_t *props,
                                      ze_device_handle_t *device) const {
        return get_alloc_properties_(ctx, ptr, props, device);
    }

    ze_result_t memGetAddressRange(ze_context_handle_t ctx, const void *ptr,
                                   void **base, size_t *size) const {
        return get_range_(ctx, ptr, base, size);
    }

   private:
    ZeLoader() {
        handle_ = dlopen("libze_loader.so.1", RTLD_NOW | RTLD_LOCAL);
        if (!handle_) return;
        get_alloc_properties_ = reinterpret_cast<GetAllocProperties>(
            dlsym(handle_, "zeMemGetAllocProperties"));
        get_range_ = reinterpret_cast<GetAddressRange>(
            dlsym(handle_, "zeMemGetAddressRange"));
        alloc_device_ =
            reinterpret_cast<AllocDevice>(dlsym(handle_, "zeMemAllocDevice"));
        mem_free_ = reinterpret_cast<MemFree>(dlsym(handle_, "zeMemFree"));
        get_ipc_ =
            reinterpret_cast<GetIpc>(dlsym(handle_, "zeMemGetIpcHandle"));
        open_ipc_ =
            reinterpret_cast<OpenIpc>(dlsym(handle_, "zeMemOpenIpcHandle"));
        close_ipc_ =
            reinterpret_cast<CloseIpc>(dlsym(handle_, "zeMemCloseIpcHandle"));
    }
    ~ZeLoader() = default;  // Keep the loader mapped for the process lifetime.

    using GetAllocProperties = ze_result_t (*)(
        ze_context_handle_t, const void *, ze_memory_allocation_properties_t *,
        ze_device_handle_t *);
    using GetAddressRange = ze_result_t (*)(ze_context_handle_t, const void *,
                                            void **, size_t *);
    using AllocDevice = ze_result_t (*)(ze_context_handle_t,
                                        const ze_device_mem_alloc_desc_t *,
                                        size_t, size_t, ze_device_handle_t,
                                        void **);
    using MemFree = ze_result_t (*)(ze_context_handle_t, void *);
    using GetIpc = ze_result_t (*)(ze_context_handle_t, const void *,
                                   ze_ipc_mem_handle_t *);
    using OpenIpc = ze_result_t (*)(ze_context_handle_t, ze_device_handle_t,
                                    ze_ipc_mem_handle_t, ze_ipc_memory_flags_t,
                                    void **);
    using CloseIpc = ze_result_t (*)(ze_context_handle_t, const void *);

    void *handle_ = nullptr;
    GetAllocProperties get_alloc_properties_ = nullptr;
    GetAddressRange get_range_ = nullptr;
    AllocDevice alloc_device_ = nullptr;
    MemFree mem_free_ = nullptr;
    GetIpc get_ipc_ = nullptr;
    OpenIpc open_ipc_ = nullptr;
    CloseIpc close_ipc_ = nullptr;
};

class XpuSyclBackendTestPeer;

// Minimal USM-device backend with an interior-pointer registry.
//
// Two classification paths are combined:
//  1. Allocations made through this backend, and peer allocations imported
//    with importIpc, are tracked in a [base, base+size) interval registry,
//    so interior addresses (staging hands the backend base + chunk_offset)
//    resolve without touching the SYCL runtime.
//  2. Anything else is classified with sycl::get_pointer_type against the
//    platform default context. That is the context PyTorch's XPU allocator
//    uses (device.get_platform().ext_oneapi_get_default_context()), so a
//    PyTorch XPU tensor handed to registerLocalMemory is recognised as device
//    memory and can be copied. Queues are created on that same default
//    context so queue::memcpy on foreign USM is legal. Only usm::alloc::device
//    is reported as device memory; host/shared USM is host-accessible and is
//    treated as ordinary host memory.
//
// Every method returns 0 on success and non-zero on failure (classification
// helpers return bool / an ordinal); XpuPlatform maps these to Status.
class XpuSyclBackend {
   private:
    friend class XpuSyclBackendTestPeer;

    // An in-order SYCL queue paired with its own asynchronous-error counter.
    // Checked out exclusively by one in-flight copy(), copyD2D(), or
    // submitCopies() CopyFence at a time and returned to idle_copy_queues_
    // only when no error occurred, isolating concurrent sub-batches on the
    // same device from each other's queue state and asynchronous errors.
    struct CopyQueue {
        sycl::queue queue;
        std::shared_ptr<std::atomic<uint64_t>> errors;
    };

    void releaseCopyQueue(int device_index, CopyQueue &&cq) noexcept {
        try {
            std::lock_guard<std::mutex> pool_lock(pool_mu_);
            if (device_index >= 0 &&
                static_cast<size_t>(device_index) < idle_copy_queues_.size()) {
                idle_copy_queues_[device_index].push_back(std::move(cq));
            }
        } catch (...) {
            // Destroy the queue if the idle list cannot grow; a later copy
            // creates a fresh one.
        }
    }

   public:
    static XpuSyclBackend &instance() {
        // Intentionally leaked: SYCL queues/contexts must not be destroyed
        // during static teardown, after the SYCL runtime may already be gone.
        static XpuSyclBackend *g = new XpuSyclBackend();
        return *g;
    }

    // Enumerate devices and build one in-order queue per device on the
    // platform default context. Idempotent.
    int init() {
        if (initialized_.load(std::memory_order_acquire)) return 0;
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (initialized_.load(std::memory_order_relaxed)) return 0;
        try {
            // Only keep devices that support USM device allocations; a device
            // that lacks this aspect would make probe() advertise an XPU memory
            // node whose every subsequent allocation then fails.
            auto usable = [](const sycl::device &d) {
                return d.has(sycl::aspect::usm_device_allocations);
            };
            std::vector<sycl::device> devices;
            for (const auto &d : sycl::device::get_devices()) {
                if (d.is_gpu() && usable(d)) devices.push_back(d);
            }
            // The oneAPI runtime exposes each Intel GPU twice, once through
            // Level Zero and once through the OpenCL adapter. Keep only the
            // Level Zero view when it is present: it is the one that supports
            // dma-buf export and peer access, and advertising the OpenCL
            // duplicates would turn a 2-GPU node into four "xpu:N" nodes.
            const bool has_level_zero = std::any_of(
                devices.begin(), devices.end(), [](const sycl::device &d) {
                    return d.get_backend() ==
                           sycl::backend::ext_oneapi_level_zero;
                });
            if (has_level_zero) {
                devices.erase(
                    std::remove_if(
                        devices.begin(), devices.end(),
                        [](const sycl::device &d) {
                            return d.get_backend() !=
                                   sycl::backend::ext_oneapi_level_zero;
                        }),
                    devices.end());
            }
            if (devices.empty()) {
                // No usable Intel GPU visible -- fall back to any device that
                // still supports USM device allocations (e.g. the OpenCL CPU
                // runtime shipped in the oneAPI images) so the USM path stays
                // exercisable.
                for (const auto &d : sycl::device::get_devices()) {
                    if (usable(d)) devices.push_back(d);
                }
            }
            if (devices.empty()) return 1;
            for (auto &d : devices) {
                sycl::context ctx =
                    d.get_platform().ext_oneapi_get_default_context();
                bool known = false;
                for (const auto &c : contexts_) {
                    if (c == ctx) {
                        known = true;
                        break;
                    }
                }
                if (!known) contexts_.push_back(ctx);
                queue_errors_.push_back(
                    std::make_shared<std::atomic<uint64_t>>(0));
                queues_.push_back(makeQueue(ctx, d, queue_errors_.back()));
                std::optional<DeviceUuid> uuid;
                if (d.has(sycl::aspect::ext_intel_device_info_uuid)) {
                    const auto raw =
                        d.get_info<sycl::ext::intel::info::device::uuid>();
                    static_assert(sizeof(raw) == sizeof(DeviceUuid));
                    uuid.emplace();
                    std::memcpy(uuid->data(), raw.data(), uuid->size());
                }
                uuids_.push_back(uuid);
            }
            {
                std::lock_guard<std::mutex> pool_lock(pool_mu_);
                idle_copy_queues_.assign(queues_.size(), {});
            }
            enablePeerAccessLocked();
            initialized_.store(true, std::memory_order_release);
            return 0;
        } catch (const sycl::exception &) {
            // Leave no partially-built state: a later init() retry must start
            // from an empty queue list, not resume with duplicate ordinals.
            queues_.clear();
            queue_errors_.clear();
            {
                std::lock_guard<std::mutex> pool_lock(pool_mu_);
                idle_copy_queues_.clear();
            }
            contexts_.clear();
            uuids_.clear();
            peer_.clear();
            return 1;
        }
    }

    // Allocate USM device memory on `device_index`.
    //
    // On the Level Zero backend the allocation is made directly through
    // zeMemAllocDevice with a ze_external_memory_export_desc_t(DMA_BUF) so
    // that it is exportable as its own dma-buf. This matters because the
    // Intel compute runtime pools small device allocations (below a few MB)
    // into shared 2 MB / 16 MB buffers: a pooled allocation exports the
    // *pool's* dma-buf, and there is no public API to learn the allocation's
    // offset inside it, so it cannot be registered for direct RDMA (see
    // exportDmabuf). Requesting export at allocation time makes the runtime
    // skip the pool. The pointer is ordinary USM in the queue's context, so
    // every other operation (queue::memcpy, get_pointer_type) works as
    // usual; it must simply be released with zeMemFree, which freeDevice
    // does. Everything else falls back to sycl::malloc_device.
    int allocDevice(void **pptr, size_t size, int device_index) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (!initialized_.load(std::memory_order_relaxed) || device_index < 0 ||
            device_index >= static_cast<int>(queues_.size()) || !pptr)
            return 1;
        sycl::queue &q = queues_[device_index];
        void *p = nullptr;
        bool ze_owned = false;
        try {
            auto &ze = ZeLoader::instance();
            if (ze.canAllocate() && q.get_context().get_backend() ==
                                        sycl::backend::ext_oneapi_level_zero) {
                auto ze_ctx =
                    sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                        q.get_context());
                auto ze_dev =
                    sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                        q.get_device());
                ze_external_memory_export_desc_t export_desc{};
                export_desc.stype =
                    ZE_STRUCTURE_TYPE_EXTERNAL_MEMORY_EXPORT_DESC;
                export_desc.flags = ZE_EXTERNAL_MEMORY_TYPE_FLAG_DMA_BUF;
                ze_device_mem_alloc_desc_t desc{};
                desc.stype = ZE_STRUCTURE_TYPE_DEVICE_MEM_ALLOC_DESC;
                desc.pNext = &export_desc;
                if (ze.memAllocDevice(ze_ctx, &desc, size, /*alignment=*/0,
                                      ze_dev, &p) == ZE_RESULT_SUCCESS &&
                    p) {
                    ze_owned = true;
                } else {
                    p = nullptr;
                }
            }
            if (!p) p = sycl::malloc_device(size, q);
            if (!p) return 1;
            allocs_.push_back(Alloc{reinterpret_cast<uintptr_t>(p), size,
                                    device_index, ze_owned});
            *pptr = p;
            return 0;
        } catch (const sycl::exception &) {
            return 1;
        }
    }

    int freeDevice(void *ptr) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (!ptr) return 1;
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        for (size_t i = 0; i < allocs_.size(); ++i) {
            if (allocs_[i].base != addr) continue;
            sycl::queue &q = queues_[allocs_[i].device];
            try {
                if (allocs_[i].ze_owned) {
                    auto ze_ctx =
                        sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                            q.get_context());
                    if (ZeLoader::instance().memFree(ze_ctx, ptr) !=
                        ZE_RESULT_SUCCESS)
                        return 1;
                } else {
                    sycl::free(ptr, q);
                }
            } catch (const sycl::exception &) {
                return 1;
            }
            allocs_.erase(allocs_.begin() + i);
            return 0;
        }
        return 1;  // not a base pointer we handed out
    }

    // Page-aligned pinned host memory: ordinary pages, imported into the
    // devices' context with prepare_for_device_copy so device copies run at
    // pinned speed. Not sycl::aligned_alloc_host: O_DIRECT I/O must take
    // page references on the buffer (get_user_pages), which the GPU
    // driver's USM host mapping refuses, so it fails with EFAULT.
    // The import is per context, so this fails unless every device shares
    // one context (one Level Zero platform, the normal case).
    int allocHost(void **pptr, size_t size) {
#ifdef SYCL_EXT_ONEAPI_COPY_OPTIMIZE
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (!initialized_.load(std::memory_order_relaxed) || !pptr ||
            size == 0 || contexts_.size() != 1)
            return 1;
        void *ptr = nullptr;
        if (posix_memalign(&ptr, 4096, size) != 0) return 1;
        try {
            pinned_allocs_.reserve(pinned_allocs_.size() + 1);
            sycl::ext::oneapi::experimental::prepare_for_device_copy(
                ptr, size, contexts_[0]);
            pinned_allocs_.push_back(
                PinnedAlloc{reinterpret_cast<uintptr_t>(ptr), size});
        } catch (const std::exception &) {
            std::free(ptr);
            return 1;
        }
        *pptr = ptr;
        return 0;
#else
        (void)pptr;
        (void)size;
        return 1;
#endif
    }

    int freeHost(void *ptr) {
#ifdef SYCL_EXT_ONEAPI_COPY_OPTIMIZE
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (!initialized_.load(std::memory_order_relaxed) || !ptr ||
            contexts_.size() != 1)
            return 1;
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        int rc = 0;
        try {
            sycl::ext::oneapi::experimental::release_from_device_copy(
                ptr, contexts_[0]);
        } catch (const sycl::exception &) {
            rc = 1;
        }
        for (size_t i = 0; i < pinned_allocs_.size(); ++i) {
            if (pinned_allocs_[i].base == addr) {
                pinned_allocs_.erase(pinned_allocs_.begin() + i);
                break;
            }
        }
        std::free(ptr);
        return rc;
#else
        (void)ptr;
        return 1;
#endif
    }

    enum HostPrepareResult {
        kHostPrepareOk = 0,
        // Not a single-context Level Zero setup (e.g. OpenCL CPU fallback) or
        // `ptr` is already USM memory in the shared context.
        kHostPrepareSkipped = 1,
        kHostPrepareFailed = 2,
    };

    // Import an existing host memory range (such as TENT's NUMA-allocated
    // ProxyManager staging pool, or a caller-registered DRAM buffer when
    // `transports/xpu/host_register` is enabled) into the shared Level Zero
    // SYCL context via prepare_for_device_copy so VRAM<->DRAM copies run by
    // DMA instead of driver staging buffers, while leaving the pages ordinary
    // anonymous memory compatible with ibv_reg_mr. Identical ranges are
    // reference-counted; non-identical overlapping imports are undefined
    // behavior in sycl_ext_oneapi_copy_optimize and are rejected up front.
    int prepareHost(void *ptr, size_t size) {
        if (!ptr || size == 0) return kHostPrepareFailed;
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        if (size > UINTPTR_MAX - addr) return kHostPrepareFailed;
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (!initialized_.load(std::memory_order_relaxed))
            return kHostPrepareSkipped;
        const uintptr_t end = addr + size;
        if (classifyLocked(ptr) >= 0) return kHostPrepareFailed;
        for (const auto &al : allocs_) {
            if (addr < al.base + al.size && al.base < end)
                return kHostPrepareFailed;
        }
        for (const auto &im : imports_) {
            if (addr < im.base + im.size && im.base < end)
                return kHostPrepareFailed;
        }
#ifdef SYCL_EXT_ONEAPI_COPY_OPTIMIZE
        if (contexts_.size() != 1) return kHostPrepareSkipped;
        try {
            if (contexts_[0].get_backend() !=
                sycl::backend::ext_oneapi_level_zero)
                return kHostPrepareSkipped;
            if (sycl::get_pointer_type(ptr, contexts_[0]) !=
                sycl::usm::alloc::unknown)
                return kHostPrepareSkipped;
            for (const auto &pinned : pinned_allocs_) {
                if (addr < pinned.base + pinned.size && pinned.base < end) {
                    return kHostPrepareFailed;
                }
            }
            for (auto &entry : prepared_host_) {
                if (entry.base == addr && entry.size == size) {
                    ++entry.refs;
                    return kHostPrepareOk;
                }
                if (addr < entry.base + entry.size && entry.base < end) {
                    return kHostPrepareFailed;
                }
            }
            prepared_host_.reserve(prepared_host_.size() + 1);
            sycl::ext::oneapi::experimental::prepare_for_device_copy(
                ptr, size, contexts_[0]);
            prepared_host_.push_back(PreparedHost{addr, size, 1});
            return kHostPrepareOk;
        } catch (const std::exception &) {
            return kHostPrepareFailed;
        }
#else
        return kHostPrepareSkipped;
#endif
    }

    // Release a host range imported by prepareHost. If release_from_device_copy
    // fails, the range stays tracked in prepared_host_ so XpuPlatform::free
    // refuses to unmap backing pages the GPU driver may still reference.
    int releaseHost(void *ptr, size_t size) {
        if (!ptr || size == 0) return 1;
#ifdef SYCL_EXT_ONEAPI_COPY_OPTIMIZE
        std::unique_lock<std::shared_mutex> lock(mu_);
        if (!initialized_.load(std::memory_order_relaxed) ||
            contexts_.size() != 1)
            return 1;
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        for (size_t i = 0; i < prepared_host_.size(); ++i) {
            auto &entry = prepared_host_[i];
            if (entry.base != addr || entry.size != size) continue;
            if (entry.refs > 1) {
                --entry.refs;
                return 0;
            }
            if (fail_next_host_release_.exchange(false,
                                                 std::memory_order_acq_rel)) {
                return 1;
            }
            try {
                sycl::ext::oneapi::experimental::release_from_device_copy(
                    ptr, contexts_[0]);
            } catch (const sycl::exception &) {
                return 1;
            }
            prepared_host_.erase(prepared_host_.begin() + i);
            return 0;
        }
        return 1;
#else
        (void)size;
        return 1;
#endif
    }

    bool hasPreparedHostOverlap(const void *ptr, size_t size) {
        if (!ptr) return false;
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        const uintptr_t end =
            size == 0 ? (addr == UINTPTR_MAX ? UINTPTR_MAX : addr + 1)
                      : (size > UINTPTR_MAX - addr ? UINTPTR_MAX : addr + size);
        std::shared_lock<std::shared_mutex> lock(mu_);
        for (const auto &entry : prepared_host_) {
            if (addr < entry.base + entry.size && entry.base < end) return true;
        }
        return false;
    }

    bool isDevicePtr(const void *addr) {
        std::shared_lock<std::shared_mutex> lock(mu_);
        return classifyLocked(addr) >= 0;
    }

    int deviceIndex(const void *addr) {
        std::shared_lock<std::shared_mutex> lock(mu_);
        return classifyLocked(addr);
    }

    int copyD2H(void *host_dst, const void *device_src, size_t len) {
        return copy(host_dst, device_src, len, /*to_host=*/true);
    }

    int copyH2D(void *device_dst, const void *host_src, size_t len) {
        return copy(device_dst, host_src, len, /*to_host=*/false);
    }

    // Device-to-device copy. Same device: a plain memcpy on its queue. Two
    // devices with peer access (see enablePeerAccessLocked): one memcpy on the
    // source device's queue, which pushes the bytes to the destination over
    // PCIe (or Xe Link) without touching host memory; if only the reverse
    // direction is enabled, the destination's queue pulls instead. Devices
    // that cannot reach each other fall back to a chunked bounce through a
    // host buffer, so the copy is always correct and callers never need to
    // stage device<->device traffic themselves.
    int copyD2D(void *dst, const void *src, size_t len) {
        int direct_dev = -1, src_dev = -1, dst_dev = -1;
        std::optional<sycl::queue> direct_proto, src_proto, dst_proto;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            src_dev = resolveLocked(src, len);
            dst_dev = resolveLocked(dst, len);
            if (src_dev < 0 || dst_dev < 0) return 1;
            if (src_dev == dst_dev || peerLocked(src_dev, dst_dev)) {
                direct_dev = src_dev;
                direct_proto = queues_[src_dev];
            } else if (peerLocked(dst_dev, src_dev)) {
                direct_dev = dst_dev;
                direct_proto = queues_[dst_dev];
            } else {
                src_proto = queues_[src_dev];
                dst_proto = queues_[dst_dev];
            }
        }
        if (direct_proto) {
            auto cq = acquireCopyQueue(direct_dev, *direct_proto);
            if (!cq) return 1;
            const uint64_t before = cq->errors->load(std::memory_order_acquire);
            try {
                cq->queue.memcpy(dst, src, len).wait_and_throw();
            } catch (...) {
                return 1;
            }
            if (cq->errors->load(std::memory_order_acquire) != before) return 1;
            releaseCopyQueue(direct_dev, std::move(*cq));
            return 0;
        }
        auto src_cq = acquireCopyQueue(src_dev, *src_proto);
        auto dst_cq = acquireCopyQueue(dst_dev, *dst_proto);
        if (!src_cq || !dst_cq) {
            if (src_cq) releaseCopyQueue(src_dev, std::move(*src_cq));
            if (dst_cq) releaseCopyQueue(dst_dev, std::move(*dst_cq));
            return 1;
        }
        const uint64_t src_before =
            src_cq->errors->load(std::memory_order_acquire);
        const uint64_t dst_before =
            dst_cq->errors->load(std::memory_order_acquire);
        try {
            bounce(src_cq->queue, dst_cq->queue, dst, src, len);
        } catch (...) {
            return 1;
        }
        const bool src_ok =
            src_cq->errors->load(std::memory_order_acquire) == src_before;
        const bool dst_ok =
            dst_cq->errors->load(std::memory_order_acquire) == dst_before;
        if (src_ok) releaseCopyQueue(src_dev, std::move(*src_cq));
        if (dst_ok) releaseCopyQueue(dst_dev, std::move(*dst_cq));
        return (src_ok && dst_ok) ? 0 : 1;
    }

    // One copy of a submitCopies() batch.
    struct CopyOp {
        void *dst;
        const void *src;
        size_t len;
    };
    enum CopyOpResult {
        kCopySubmitted = 0,
        // Neither side is USM device memory; nothing was enqueued.
        kCopyNotDevice = 1,
        // A range runs past the end of its allocation, or the runtime
        // refused the copy.
        kCopyFailed = 2,
    };

    // Completion of a submitCopies() batch: the last event of every dedicated
    // CopyQueue it enqueued on. Each in-flight batch checks out its own
    // in-order CopyQueue (and error counter) per touched device and retains it
    // until completion, so concurrent sub-batches never share an error counter.
    // Destroying a fence waits for its copies before returning healthy queues
    // to idle_copy_queues_. The runtime delivers async errors to the queue's
    // async_handler only from wait_and_throw(), so completion always goes
    // through waitLocked().
    class CopyFence {
       public:
        ~CopyFence() { wait(); }

        bool done() {
            if (done_.load(std::memory_order_acquire)) return true;
            std::lock_guard<std::mutex> lock(wait_mu_);
            if (done_.load(std::memory_order_relaxed)) return true;
            try {
                for (auto &pending : pending_) {
                    if (pending.event.get_info<
                            sycl::info::event::command_execution_status>() !=
                        sycl::info::event_command_status::complete)
                        return false;
                }
            } catch (const sycl::exception &) {
                // Cannot query the status; the copies still end.
            }
            waitLocked();
            return true;
        }

        // Meaningful once done().
        bool failed() const { return failed_.load(std::memory_order_acquire); }

        void wait() noexcept {
            if (done_.load(std::memory_order_acquire)) return;
            std::lock_guard<std::mutex> lock(wait_mu_);
            waitLocked();
        }

       private:
        friend class XpuSyclBackend;
        friend class XpuSyclBackendTestPeer;
        struct Pending {
            XpuSyclBackend *backend = nullptr;
            int device = -1;
            CopyQueue cq;
            sycl::event event;
            uint64_t errors_before = 0;
            bool drop_queue = false;
        };

        void waitLocked() noexcept {
            if (done_.load(std::memory_order_relaxed)) return;
            for (auto &pending : pending_) {
                bool async_failed = false;
                try {
                    pending.event.wait_and_throw();
                } catch (const sycl::exception &) {
                    async_failed = true;
                }
                if (pending.cq.errors->load(std::memory_order_acquire) !=
                    pending.errors_before) {
                    async_failed = true;
                }
                if (async_failed) {
                    failed_.store(true, std::memory_order_release);
                } else if (!pending.drop_queue && pending.backend) {
                    pending.backend->releaseCopyQueue(pending.device,
                                                      std::move(pending.cq));
                }
            }
            pending_.clear();
            done_.store(true, std::memory_order_release);
        }

        std::mutex wait_mu_;
        std::vector<Pending> pending_;
        std::atomic<bool> done_{false};
        std::atomic<bool> failed_{false};
    };

    // Enqueue the `n` copies of `ops` without waiting for them. Both sides of
    // every copy are classified under one shared lock acquisition, and this
    // submission checks out its own pooled CopyQueue per touched device: the
    // device side's for VRAM<->host, the source device's (or, with only the
    // reverse peer access, the destination's) for VRAM<->VRAM. Pairs of devices
    // without peer access are bounced through host memory before this returns,
    // as in copyD2D. results[i] receives the CopyOpResult of copy i. Returns
    // the fence owning the active CopyQueues, or null when none is pending.
    std::shared_ptr<CopyFence> submitCopies(const CopyOp *ops, size_t n,
                                            int *results) {
        struct Plan {
            int queue = -1;                  // direct copy on this device
            int src_dev = -1, dst_dev = -1;  // host bounce otherwise
        };
        std::vector<Plan> plans(n);
        size_t num_devices = 0;
        std::vector<bool> need_device;
        std::vector<std::optional<sycl::queue>> protos;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            if (!initialized_.load(std::memory_order_relaxed)) {
                std::fill(results, results + n, kCopyFailed);
                return nullptr;
            }
            num_devices = queues_.size();
            need_device.assign(num_devices, false);
            for (size_t i = 0; i < n; ++i) {
                const int src = resolveLocked(ops[i].src, ops[i].len);
                const int dst = resolveLocked(ops[i].dst, ops[i].len);
                auto &plan = plans[i];
                results[i] = kCopySubmitted;
                if (src == kPastEnd || dst == kPastEnd) {
                    results[i] = kCopyFailed;
                } else if (src < 0 && dst < 0) {
                    results[i] = kCopyNotDevice;
                } else if (src < 0) {
                    plan.queue = dst;
                    need_device[dst] = true;
                } else if (dst < 0 || src == dst || peerLocked(src, dst)) {
                    plan.queue = src;
                    need_device[src] = true;
                } else if (peerLocked(dst, src)) {
                    plan.queue = dst;
                    need_device[dst] = true;
                } else {
                    plan.src_dev = src;
                    plan.dst_dev = dst;
                    need_device[src] = true;
                    need_device[dst] = true;
                }
            }
            protos.resize(num_devices);
            for (size_t d = 0; d < num_devices; ++d) {
                if (need_device[d]) protos[d] = queues_[d];
            }
        }
        std::vector<std::optional<CopyQueue>> sub_queues(num_devices);
        std::vector<uint64_t> errors_before(num_devices, 0);
        std::vector<bool> drop_queue(num_devices, false);
        for (size_t d = 0; d < num_devices; ++d) {
            if (!need_device[d]) continue;
            sub_queues[d] = acquireCopyQueue(static_cast<int>(d), *protos[d]);
            if (sub_queues[d]) {
                errors_before[d] =
                    sub_queues[d]->errors->load(std::memory_order_acquire);
            }
        }
        std::vector<std::optional<sycl::event>> last(num_devices);
        for (size_t i = 0; i < n; ++i) {
            if (results[i] != kCopySubmitted) continue;
            const auto &plan = plans[i];
            try {
                if (plan.queue >= 0) {
                    if (!sub_queues[plan.queue]) {
                        results[i] = kCopyFailed;
                        continue;
                    }
                    last[plan.queue] = sub_queues[plan.queue]->queue.memcpy(
                        ops[i].dst, ops[i].src, ops[i].len);
                } else {
                    if (!sub_queues[plan.src_dev] ||
                        !sub_queues[plan.dst_dev]) {
                        results[i] = kCopyFailed;
                        continue;
                    }
                    bounce(sub_queues[plan.src_dev]->queue,
                           sub_queues[plan.dst_dev]->queue, ops[i].dst,
                           ops[i].src, ops[i].len);
                    if (sub_queues[plan.src_dev]->errors->load(
                            std::memory_order_acquire) !=
                            errors_before[plan.src_dev] ||
                        sub_queues[plan.dst_dev]->errors->load(
                            std::memory_order_acquire) !=
                            errors_before[plan.dst_dev]) {
                        drop_queue[plan.src_dev] = true;
                        drop_queue[plan.dst_dev] = true;
                        results[i] = kCopyFailed;
                    }
                }
            } catch (const sycl::exception &) {
                if (plan.queue >= 0) {
                    drop_queue[plan.queue] = true;
                } else {
                    drop_queue[plan.src_dev] = true;
                    drop_queue[plan.dst_dev] = true;
                }
                results[i] = kCopyFailed;
            }
        }
        auto fence = std::make_shared<CopyFence>();
        for (size_t d = 0; d < num_devices; ++d) {
            if (!sub_queues[d]) continue;
            if (last[d]) {
                fence->pending_.push_back(CopyFence::Pending{
                    this, static_cast<int>(d), std::move(*sub_queues[d]),
                    std::move(*last[d]), errors_before[d], drop_queue[d]});
            } else if (!drop_queue[d] &&
                       sub_queues[d]->errors->load(std::memory_order_acquire) ==
                           errors_before[d]) {
                releaseCopyQueue(static_cast<int>(d),
                                 std::move(*sub_queues[d]));
            }
        }
        if (fence->pending_.empty()) return nullptr;
        return fence;
    }

    // True when device `from` may directly access USM device memory that
    // lives on device `to` (always true for from == to).
    bool canAccessPeer(int from, int to) {
        std::shared_lock<std::shared_mutex> lock(mu_);
        return peerLocked(from, to);
    }

    // Hardware UUID of a device, identical in every process on the host
    // whatever its device ordering or affinity mask.
    using DeviceUuid = std::array<uint8_t, 16>;

    // Local ordinal of the device with hardware UUID `uuid`, or -1 when this
    // process does not see it.
    int deviceByUuid(const DeviceUuid &uuid) {
        std::shared_lock<std::shared_mutex> lock(mu_);
        for (size_t i = 0; i < uuids_.size(); ++i) {
            if (uuids_[i] && *uuids_[i] == uuid) return static_cast<int>(i);
        }
        return -1;
    }

    enum ExportResult {
        kExportOk = 0,
        // Not device memory, not Level Zero, or the driver refused.
        kExportUnavailable = 1,
        // The allocation may share a runtime-managed pool's dma-buf; its
        // offset inside that backing buffer cannot be established safely.
        kExportPooled = 2,
    };

    // Export the USM device allocation containing `addr` as a dma-buf fd.
    // This is the Level Zero external-memory export used by libfabric's ZE
    // HMEM support: zeMemGetAllocProperties with a
    // ze_external_memory_export_fd_t(DMA_BUF) extension returns an fd for the
    // allocation, and zeMemGetAddressRange gives its base so the caller can
    // compute the offset of `addr` inside it. Works for allocations made here
    // and for foreign USM (e.g. PyTorch XPU tensors) alike, since the export
    // is a property of the allocation, not of how it was created.
    //
    // One caveat for foreign memory: the compute runtime pools small device
    // allocations into shared buffers, and for those the exported fd is the
    // pool's dma-buf while zeMemGetAddressRange still describes the
    // sub-allocation. The pool offset is not exposed through any public API,
    // so such an allocation cannot be registered correctly -- registering it
    // at offset 0 would silently alias whatever sits at the pool's start.
    // Foreign/fallback USM is exported only if its allocation size exactly
    // matches the dma-buf size. A larger backing buffer could be a pool even
    // when it equals the allocation rounded to the runtime's page size.
    // Allocations tracked as ze_owned requested export up front, so their
    // dedicated backing may safely include padding. Disabling pooling with
    // NEOReadDebugKeys=1 EnableDeviceUsmAllocationPool=0 helps foreign memory,
    // but padded foreign allocations still conservatively use host staging.
    //
    // Returns kExportOk and fills fd/offset (and the allocation's size, so
    // the caller can check that its range stays inside) on success. The fd is
    // owned by the Level Zero runtime, which caches it per allocation and
    // returns the same descriptor on every export; callers must not close it.
    // Any other result means callers fall back to host staging.
    int exportDmabuf(const void *addr, int *fd, uint64_t *offset,
                     uint64_t *alloc_size) {
        if (!fd || !offset || !alloc_size) return kExportUnavailable;
        std::optional<sycl::context> ctx;
        bool explicitly_exported = false;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            int device_index = classifyLocked(addr);
            if (device_index < 0) return 1;
            ctx = queues_[device_index].get_context();
            // findLocked also includes IPC imports and does not retain
            // allocation provenance. Only our own export allocations qualify.
            const uintptr_t start = reinterpret_cast<uintptr_t>(addr);
            for (const auto &allocation : allocs_) {
                if (start >= allocation.base &&
                    start - allocation.base < allocation.size) {
                    explicitly_exported = allocation.ze_owned;
                    break;
                }
            }
        }
        auto &ze = ZeLoader::instance();
        if (!ze.available()) return kExportUnavailable;
        ze_context_handle_t ze_ctx = nullptr;
        try {
            if (ctx->get_backend() != sycl::backend::ext_oneapi_level_zero)
                return kExportUnavailable;
            ze_ctx =
                sycl::get_native<sycl::backend::ext_oneapi_level_zero>(*ctx);
        } catch (const sycl::exception &) {
            return kExportUnavailable;
        }
        void *base = nullptr;
        size_t size = 0;
        if (ze.memGetAddressRange(ze_ctx, addr, &base, &size) !=
                ZE_RESULT_SUCCESS ||
            !base)
            return kExportUnavailable;
        ze_external_memory_export_fd_t export_fd{};
        export_fd.stype = ZE_STRUCTURE_TYPE_EXTERNAL_MEMORY_EXPORT_FD;
        export_fd.flags = ZE_EXTERNAL_MEMORY_TYPE_FLAG_DMA_BUF;
        export_fd.fd = -1;
        ze_memory_allocation_properties_t props{};
        props.stype = ZE_STRUCTURE_TYPE_MEMORY_ALLOCATION_PROPERTIES;
        props.pNext = &export_fd;
        ze_device_handle_t device = nullptr;
        if (ze.memGetAllocProperties(ze_ctx, addr, &props, &device) !=
                ZE_RESULT_SUCCESS ||
            props.type != ZE_MEMORY_TYPE_DEVICE || export_fd.fd < 0)
            return kExportUnavailable;
        // Linux dma_buf_llseek uses SEEK_END only to report the size; unlike
        // a regular file seek it does not update f_pos on this borrowed fd.
        const off_t dmabuf_size = lseek(export_fd.fd, 0, SEEK_END);
        if (dmabuf_size < 0) return kExportUnavailable;
        if (!xpu_detail::hasDedicatedDmabuf(size, dmabuf_size,
                                            explicitly_exported))
            return kExportPooled;
        *fd = export_fd.fd;
        *offset = reinterpret_cast<uintptr_t>(addr) -
                  reinterpret_cast<uintptr_t>(base);
        *alloc_size = size;
        return kExportOk;
    }

    static constexpr size_t kIpcHandleSize = ZE_MAX_IPC_HANDLE_SIZE;
    using IpcHandleBytes = std::array<uint8_t, kIpcHandleSize>;

    // Describe the USM device allocation containing `addr` for another
    // process: its base and size (zeMemGetAddressRange) and the Level Zero
    // IPC handle of the allocation (zeMemGetIpcHandle). The handle is an
    // opaque ZE_MAX_IPC_HANDLE_SIZE-byte blob whose first field is the
    // allocation's dma-buf fd in this process; pooled allocations carry their
    // pool offset inside it, so unlike exportDmabuf this works for small
    // foreign allocations too. The fd behind the handle stays open for the
    // allocation's lifetime (the runtime caches one per allocation and closes
    // it on free); zeMemPutIpcHandle is deliberately not used since the same
    // descriptor doubles as exportDmabuf's for direct RDMA. `owner` receives
    // the UUID of the device holding the allocation, so an importer can tell
    // which of its own devices that is. Returns 0 on success; non-zero when
    // `addr` is not device memory this backend can resolve, the device has
    // no UUID, or the driver cannot produce a handle.
    int exportIpc(const void *addr, uint64_t *base, uint64_t *size,
                  IpcHandleBytes *handle, DeviceUuid *owner) {
        if (!base || !size || !handle || !owner) return 1;
        std::optional<sycl::context> ctx;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            int device_index = classifyLocked(addr);
            if (device_index < 0 ||
                device_index >= static_cast<int>(uuids_.size()) ||
                !uuids_[device_index])
                return 1;
            ctx = queues_[device_index].get_context();
            *owner = *uuids_[device_index];
        }
        auto &ze = ZeLoader::instance();
        if (!ze.available() || !ze.canShare()) return 1;
        ze_context_handle_t ze_ctx = nullptr;
        try {
            if (ctx->get_backend() != sycl::backend::ext_oneapi_level_zero)
                return 1;
            ze_ctx =
                sycl::get_native<sycl::backend::ext_oneapi_level_zero>(*ctx);
        } catch (const sycl::exception &) {
            return 1;
        }
        void *range_base = nullptr;
        size_t range_size = 0;
        if (ze.memGetAddressRange(ze_ctx, addr, &range_base, &range_size) !=
                ZE_RESULT_SUCCESS ||
            !range_base || !range_size)
            return 1;
        ze_ipc_mem_handle_t ipc{};
        if (ze.memGetIpcHandle(ze_ctx, range_base, &ipc) != ZE_RESULT_SUCCESS)
            return 1;
        static_assert(sizeof(ipc.data) == kIpcHandleSize);
        std::memcpy(handle->data(), ipc.data, kIpcHandleSize);
        *base = reinterpret_cast<uintptr_t>(range_base);
        *size = range_size;
        return 0;
    }

    // Map an allocation described by exportIpc in process `exporter_pid`
    // (possibly this one) into this process as USM device memory that device
    // `device_index` can address, so a queue on that device reads or writes
    // the peer's VRAM over PCIe P2P (or Xe Link) without a host bounce.
    //
    // The handle names the exporter's dma-buf by *its* fd number, which is
    // meaningless here. The compute runtime can translate it itself ("opaque"
    // handles, 2024+ runtimes: pidfd_getfd on the exporter with a socket
    // fallback), but that path caches the fetched descriptor per (exporter
    // pid, exporter fd) and never drops the entry when the mapping is closed,
    // so once the exporter frees the allocation and a new one lands on the
    // same fd number, importers silently map the *old* buffer (observed with
    // compute-runtime 1.17). The translation is therefore always done here --
    // dup() within one process, pidfd_getfd() otherwise, which needs ptrace
    // permission over the exporter -- and the handle is rewritten so that the
    // runtime takes its uncached legacy route: the fd field gets the local
    // descriptor and the opaque mirror field a value that can never equal it.
    // Legacy runtimes ignore the mirror and read the same fd/poolOffset/type
    // fields, so one encoding serves both generations.
    //
    // The fetched descriptor is closed as soon as the handle is opened: the
    // runtime imports it into a GEM handle that holds its own reference on
    // the dma-buf, so an importer holds no descriptor per mapping. The mapped
    // range is checked to cover `size` bytes, so a handle that resolves to a
    // smaller buffer is rejected rather than read past. The mapping is then
    // recorded in the registry with `size` so classification, bounds checks
    // and copyD2D treat it as ordinary device memory on `device_index`. The
    // syscalls and the driver call run outside the backend lock. Returns 0
    // and fills *pptr on success; non-zero when the runtime lacks IPC, the
    // device cannot map the peer, the handle is stale, or pidfd_getfd is
    // refused -- errno is left describing that last case (EPERM: no ptrace
    // permission over the exporter; EMFILE: out of descriptors).
    int importIpc(const IpcHandleBytes &handle, pid_t exporter_pid, size_t size,
                  int device_index, void **pptr) {
        if (!size || !pptr || exporter_pid <= 0) return 1;
        auto &ze = ZeLoader::instance();
        if (!ze.canShare() || !ze.available()) return 1;
        ze_context_handle_t ze_ctx = nullptr;
        ze_device_handle_t ze_dev = nullptr;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            if (!initialized_.load(std::memory_order_relaxed) ||
                device_index < 0 ||
                device_index >= static_cast<int>(queues_.size()))
                return 1;
            sycl::queue &q = queues_[device_index];
            try {
                if (q.get_context().get_backend() !=
                    sycl::backend::ext_oneapi_level_zero)
                    return 1;
                ze_ctx = sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                    q.get_context());
                ze_dev = sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                    q.get_device());
            } catch (const sycl::exception &) {
                return 1;
            }
        }
        int64_t exporter_fd = 0;
        std::memcpy(&exporter_fd, handle.data(), sizeof(exporter_fd));
        if (exporter_fd < 0 || exporter_fd > INT32_MAX) return 1;
        const int fd = fetchFd(exporter_pid, static_cast<int>(exporter_fd));
        if (fd < 0) return 1;
        ze_ipc_mem_handle_t ipc{};
        std::memcpy(ipc.data, handle.data(), kIpcHandleSize);
        const uint64_t local = static_cast<uint64_t>(fd);
        std::memcpy(ipc.data + kIpcHandleFdOffset, &local, sizeof(local));
        const uint64_t mirror = ~uint64_t{0};
        std::memcpy(ipc.data + kIpcHandleMirrorOffset, &mirror, sizeof(mirror));
        void *p = nullptr;
        const bool opened =
            ze.memOpenIpcHandle(ze_ctx, ze_dev, ipc, /*flags=*/0, &p) ==
                ZE_RESULT_SUCCESS &&
            p;
        close(fd);
        if (!opened) return 1;
        void *range_base = nullptr;
        size_t range_size = 0;
        const uintptr_t start = reinterpret_cast<uintptr_t>(p);
        if (ze.memGetAddressRange(ze_ctx, p, &range_base, &range_size) !=
                ZE_RESULT_SUCCESS ||
            start < reinterpret_cast<uintptr_t>(range_base) ||
            !xpu_detail::validateDmabufRange(
                 start - reinterpret_cast<uintptr_t>(range_base), size,
                 range_size)
                 .ok()) {
            ze.memCloseIpcHandle(ze_ctx, p);
            return 1;
        }
        {
            std::unique_lock<std::shared_mutex> lock(mu_);
            imports_.push_back(
                Import{reinterpret_cast<uintptr_t>(p), size, device_index});
        }
        *pptr = p;
        return 0;
    }

    // Unmap a range returned by importIpc.
    int closeImport(void *ptr) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        const uintptr_t addr = reinterpret_cast<uintptr_t>(ptr);
        for (size_t i = 0; i < imports_.size(); ++i) {
            if (imports_[i].base != addr) continue;
            int rc = 0;
            try {
                auto ze_ctx =
                    sycl::get_native<sycl::backend::ext_oneapi_level_zero>(
                        queues_[imports_[i].device].get_context());
                if (ZeLoader::instance().memCloseIpcHandle(ze_ctx, ptr) !=
                    ZE_RESULT_SUCCESS)
                    rc = 1;
            } catch (const sycl::exception &) {
                rc = 1;
            }
            imports_.erase(imports_.begin() + i);
            return rc;
        }
        return 1;
    }

    int deviceCount() {
        std::shared_lock<std::shared_mutex> lock(mu_);
        return static_cast<int>(queues_.size());
    }

    // NUMA affinity of the device's PCIe root. Returning -1 means "unknown",
    // which the topology layer treats as "not cross-NUMA" (isCrossNuma), so
    // staging still works -- just without NUMA-local placement of the host
    // bounce buffer. A real value would come from the device's PCI address
    // (Intel's pci_address device-info extension) resolved against
    // /sys/bus/pci/devices/<bdf>/numa_node; that lookup is deferred.
    int deviceNumaNode(int /*index*/) { return -1; }

   private:
    struct Alloc {
        uintptr_t base;
        size_t size;
        int device;
        bool ze_owned;  // allocated with zeMemAllocDevice, freed with zeMemFree
    };
    // A peer allocation mapped by importIpc: `device` is the local device it
    // was opened on (not where the bytes live).
    struct Import {
        uintptr_t base;
        size_t size;
        int device;
    };
    struct PreparedHost {
        uintptr_t base;
        size_t size;
        size_t refs;
    };
    struct PinnedAlloc {
        uintptr_t base;
        size_t size;
    };

    // Layout of the Intel compute runtime's IPC memory handle, from
    // level_zero/core/source/context/context.h (#pragma pack(1)). Legacy
    // IpcMemoryData: handle (8) | poolOffset (8) | type (1). Opaque
    // IpcOpaqueMemoryData: handle (8) | poolOffset (8) | processId (4) |
    // type (1) | memoryType (1) | opaqueHandle (8) | reservedHandleData (32)
    // | compressedMemory (1). Both keep the fd in the first 8 bytes; the
    // opaque runtime treats a handle whose opaqueHandle differs from handle
    // as user-modified and imports the fd directly.
    static constexpr size_t kIpcHandleFdOffset = 0;
    static constexpr size_t kIpcHandleMirrorOffset = 22;

    // Duplicate descriptor `fd` of process `pid` into this process (a
    // close-on-exec dup within the process, pidfd_open + pidfd_getfd
    // otherwise, which needs ptrace permission over `pid` and always returns
    // a close-on-exec descriptor). Returns -1 with errno set on failure.
    static int fetchFd(pid_t pid, int fd) {
        if (pid == getpid()) return fcntl(fd, F_DUPFD_CLOEXEC, 0);
#if defined(SYS_pidfd_open) && defined(SYS_pidfd_getfd)
        const int pidfd = static_cast<int>(syscall(SYS_pidfd_open, pid, 0));
        if (pidfd < 0) return -1;
        const int local =
            static_cast<int>(syscall(SYS_pidfd_getfd, pidfd, fd, 0));
        const int saved = errno;
        close(pidfd);
        errno = saved;
        return local;
#else
        errno = ENOSYS;
        return -1;
#endif
    }

    struct Range {
        uintptr_t base;
        size_t size;
        int device;
    };

    // Resolve an address (base or interior) to its owning allocation or
    // imported mapping.
    std::optional<Range> findLocked(const void *addr) const {
        const uintptr_t a = reinterpret_cast<uintptr_t>(addr);
        for (const auto &al : allocs_) {
            if (a >= al.base && a - al.base < al.size)
                return Range{al.base, al.size, al.device};
        }
        for (const auto &im : imports_) {
            if (a >= im.base && a - im.base < im.size)
                return Range{im.base, im.size, im.device};
        }
        return std::nullopt;
    }

    // Device ordinal owning `addr`, or -1 when it is not USM device memory.
    // Own allocations resolve through the registry; anything else is asked of
    // the SYCL runtime against every default context we hold.
    int classifyLocked(const void *addr) const {
        if (auto a = findLocked(addr)) return a->device;
        for (const auto &ctx : contexts_) {
            try {
                if (sycl::get_pointer_type(addr, ctx) !=
                    sycl::usm::alloc::device)
                    continue;
                sycl::device owner = sycl::get_pointer_device(addr, ctx);
                for (size_t i = 0; i < queues_.size(); ++i) {
                    if (queues_[i].get_device() == owner)
                        return static_cast<int>(i);
                }
                // Device memory on a GPU we did not enumerate: still device
                // memory; the context is shared, so device 0's queue can copy.
                return 0;
            } catch (const sycl::exception &) {
                // Not a pointer this context knows about.
            }
        }
        return -1;
    }

    // Device ordinal owning the device range [dev, dev+len); -1 when it is
    // not device memory, kPastEnd when (for our own allocations and imports)
    // it runs past the end of its allocation.
    static constexpr int kPastEnd = -2;
    int resolveLocked(const void *dev, size_t len) const {
        if (auto a = findLocked(dev)) {
            const uintptr_t start = reinterpret_cast<uintptr_t>(dev);
            if (!xpu_detail::validateDmabufRange(start - a->base, len, a->size)
                     .ok())
                return kPastEnd;
            return a->device;
        }
        return classifyLocked(dev);
    }

    // Copy between two devices without peer access, in kBounceChunk pieces
    // through a host buffer. Throws sycl::exception on failure.
    static void bounce(sycl::queue &src_q, sycl::queue &dst_q, void *dst,
                       const void *src, size_t len) {
        std::vector<uint8_t> buffer(std::min(len, kBounceChunk));
        for (size_t off = 0; off < len; off += buffer.size()) {
            const size_t n = std::min(buffer.size(), len - off);
            src_q
                .memcpy(buffer.data(), static_cast<const uint8_t *>(src) + off,
                        n)
                .wait_and_throw();
            dst_q.memcpy(static_cast<uint8_t *>(dst) + off, buffer.data(), n)
                .wait_and_throw();
        }
    }

    bool peerLocked(int from, int to) const {
        const int n = static_cast<int>(queues_.size());
        if (from < 0 || to < 0 || from >= n || to >= n) return false;
        if (from == to) return true;
        return peer_[from * n + to];
    }

    // Probe every ordered Level Zero device pair with
    // sycl_ext_oneapi_peer_access and enable access where the driver allows
    // it, so a later copyD2D between the pair runs as one direct copy. Peer
    // access needs both devices in the same SYCL context; pairs that fail the
    // query, or whose enable call fails, are simply left disabled and copyD2D
    // bounces through the host for them. Called from init() under mu_.
    //
    // Only Level Zero is probed: it is the sole Intel backend implementing the
    // extension, and the OpenCL adapter aborts the process (ur_die) instead of
    // throwing when asked. Not guarded by SYCL_EXT_ONEAPI_PEER_ACCESS either:
    // USE_XPU builds require the Intel DPC++ compiler, whose headers ship
    // device::ext_oneapi_*_peer_access but (as of oneAPI 2026.1) do not define
    // the feature-test macro, so the guard would compile the probe out.
    void enablePeerAccessLocked() {
        const size_t n = queues_.size();
        peer_.assign(n * n, false);
        for (size_t i = 0; i < n; ++i) {
            if (queues_[i].get_backend() !=
                sycl::backend::ext_oneapi_level_zero)
                continue;
            for (size_t j = 0; j < n; ++j) {
                if (i == j) continue;
                if (queues_[i].get_context() != queues_[j].get_context())
                    continue;
                sycl::device from = queues_[i].get_device();
                sycl::device to = queues_[j].get_device();
                try {
                    if (!from.ext_oneapi_can_access_peer(
                            to,
                            sycl::ext::oneapi::peer_access::access_supported))
                        continue;
                    from.ext_oneapi_enable_peer_access(to);
                    peer_[i * n + j] = true;
                } catch (const sycl::exception &e) {
                    // errc::invalid means access is already enabled (by
                    // another component sharing the runtime); the query
                    // above said it is possible, so keep it.
                    if (e.code() == sycl::errc::invalid)
                        peer_[i * n + j] = true;
                }
            }
        }
    }

    // Builds every queue the backend uses, so the per-copy queues get the
    // same properties as queues_. Asynchronous errors (copies that fail on
    // the device after being enqueued) are counted in `errors` instead of
    // reaching the default handler, which terminates the process; CopyFence
    // reads the count to report them.
    static sycl::queue makeQueue(
        const sycl::context &ctx, const sycl::device &dev,
        const std::shared_ptr<std::atomic<uint64_t>> &errors) {
        return sycl::queue(
            ctx, dev,
            [errors](sycl::exception_list exceptions) {
                for (const auto &exception : exceptions) {
                    try {
                        std::rethrow_exception(exception);
                    } catch (const std::exception &e) {
                        LOG(ERROR) << "XPU queue reported an asynchronous "
                                      "error: "
                                   << e.what();
                    } catch (...) {
                        LOG(ERROR) << "XPU queue reported an asynchronous "
                                      "error";
                    }
                }
                errors->fetch_add(exceptions.size(), std::memory_order_acq_rel);
            },
            sycl::property::queue::in_order());
    }

    std::optional<CopyQueue> acquireCopyQueue(int device_index,
                                              const sycl::queue &proto) {
        {
            std::lock_guard<std::mutex> pool_lock(pool_mu_);
            if (device_index >= 0 &&
                static_cast<size_t>(device_index) < idle_copy_queues_.size()) {
                auto &idle = idle_copy_queues_[device_index];
                if (!idle.empty()) {
                    CopyQueue cq = std::move(idle.back());
                    idle.pop_back();
                    return cq;
                }
            }
        }
        try {
            auto errors = std::make_shared<std::atomic<uint64_t>>(0);
            sycl::queue q =
                makeQueue(proto.get_context(), proto.get_device(), errors);
            return CopyQueue{std::move(q), std::move(errors)};
        } catch (...) {
            return std::nullopt;
        }
    }

    int copy(void *dst, const void *src, size_t len, bool to_host) {
        // Each copy checks out a CopyQueue of its own from the device's idle
        // list (or creates one) and runs memcpy().wait_and_throw() outside
        // mu_. Concurrent copies to or from one device neither queue behind
        // each other on a shared in-order queue nor share an error counter.
        std::optional<sycl::queue> proto;
        int device_index = -1;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            device_index = resolveLocked(to_host ? src : dst, len);
            if (device_index < 0) return 1;  // not device memory / past end
            proto = queues_[device_index];
        }
        auto cq = acquireCopyQueue(device_index, *proto);
        if (!cq) return 1;
        const uint64_t errors_before =
            cq->errors->load(std::memory_order_acquire);
        try {
            cq->queue.memcpy(dst, src, len).wait_and_throw();
        } catch (...) {
            // Callers expect a status, not an exception. A queue that saw an
            // error does not go back to the idle list.
            return 1;
        }
        if (cq->errors->load(std::memory_order_acquire) != errors_before)
            return 1;
        releaseCopyQueue(device_index, std::move(*cq));
        return 0;
    }

    // Host bounce granularity for device pairs without peer access.
    static constexpr size_t kBounceChunk = size_t{8} << 20;

    std::shared_mutex mu_;
    std::atomic<bool> initialized_{false};
    std::vector<sycl::context> contexts_;
    // Prototype queues used for device/context queries and USM alloc/free.
    // Data copies check out isolated CopyQueues from idle_copy_queues_.
    std::vector<sycl::queue> queues_;
    std::vector<std::shared_ptr<std::atomic<uint64_t>>> queue_errors_;
    std::mutex pool_mu_;
    std::vector<std::vector<CopyQueue>> idle_copy_queues_;
    // Hardware UUID per queues_ entry, when the device reports one.
    std::vector<std::optional<DeviceUuid>> uuids_;
    // Row-major queues_.size() x queues_.size(): peer_[i*n+j] is true when
    // device i has peer access to device j's memory.
    std::vector<bool> peer_;
    std::vector<Alloc> allocs_;
    std::vector<Import> imports_;
    std::vector<PreparedHost> prepared_host_;
    std::vector<PinnedAlloc> pinned_allocs_;
    std::atomic<bool> fail_next_host_release_{false};
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_SRC_PLATFORM_XPU_SYCL_BACKEND_H_
