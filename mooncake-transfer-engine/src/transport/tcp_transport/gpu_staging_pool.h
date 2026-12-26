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

#pragma once

// Pinned-memory staging pool for GPU buffers transferred over TCP.
//
// The legacy GPU path stages every 64KB slice through a host buffer with a
// synchronous cudaMemcpy, serializing GPU copies with socket IO. This pool
// replaces that with persistent pinned slots: a whole transfer is staged
// with one asynchronous copy, then the socket layer streams from (or into)
// the slot directly. Slots bind lazily to the device of the buffer being
// transferred.
//
// Environment variables:
//   MC_TCP_GPU_STAGING            "0"/"false"/"no" disables the pool
//   MC_TCP_GPU_STAGING_SLOT_MB    initial slot capacity in MiB (default 16);
//                                 free slots grow on demand, up to 16 GiB
//   MC_TCP_GPU_STAGING_SLOTS      number of slots (default 8)
//   MC_TCP_GPU_STAGING_USE_PINNED "0" uses pageable host slots (ablation)
//
// acquire() returns nullptr when the pool is disabled, the request exceeds
// the hard limit, no slot is free, or device setup fails; callers must then
// fall back to the legacy path.

#include <glog/logging.h>

#include <cstdlib>
#include <mutex>
#include <string>
#include <vector>

// HIP, MLU and SUPA use the stub: their compatibility headers do not provide
// every runtime API required by this pool. Other supported vendors provide
// the cuda* aliases through cuda_alike.h.
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA) || \
    defined(USE_HYGON) || defined(USE_COREX)
#include "cuda_alike.h"

class ScopedCudaDevice {
   public:
    explicit ScopedCudaDevice(int device) : device_(device) {
        if (cudaGetDevice(&saved_device_) != cudaSuccess) return;
        valid_ = true;
        if (saved_device_ != device_) {
            valid_ = cudaSetDevice(device_) == cudaSuccess;
            restore_ = valid_;
        }
    }

    ~ScopedCudaDevice() {
        if (restore_) cudaSetDevice(saved_device_);
    }

    bool ok() const { return valid_; }

   private:
    int device_ = -1;
    int saved_device_ = -1;
    bool valid_ = false;
    bool restore_ = false;
};

class GpuStagingPool {
   public:
    struct Slot {
        char* buffer = nullptr;
        size_t capacity = 0;
        int device = -1;
        cudaStream_t stream = nullptr;
        cudaEvent_t event = nullptr;
        bool in_use = false;
    };

    // Intentionally leaked: CUDA teardown order at process exit is
    // undefined, so the pool (and its pinned memory) is never freed.
    static GpuStagingPool* instance() {
        static GpuStagingPool* pool = new GpuStagingPool();
        return pool;
    }

    bool enabled() const { return enabled_; }

    Slot* acquire(size_t size, int device) {
        constexpr size_t kMaxSlotBytes = 16ULL * 1024 * 1024 * 1024;
        if (!enabled_ || device < 0 || size > kMaxSlotBytes) return nullptr;
        if (size > slot_bytes_) {
            static std::once_flag once;
            std::call_once(once, [&] {
                LOG(WARNING)
                    << "GpuStagingPool: request size " << size
                    << " bytes exceeds the default slot capacity "
                    << slot_bytes_ << " bytes; growing a free slot on demand";
            });
        }
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& slot : slots_) {
            if (!slot.in_use && growSlotCapacity(slot, size) &&
                bindSlotToDevice(slot, device)) {
                slot.in_use = true;
                return &slot;
            }
        }
        static std::once_flag exhausted_once;
        std::call_once(exhausted_once, [&] {
            LOG(WARNING) << "GpuStagingPool: all slots busy; falling back to "
                            "legacy per-chunk staging (consider more slots).";
        });
        return nullptr;
    }

    void release(Slot* slot) {
        if (!slot) return;
        std::lock_guard<std::mutex> lock(mutex_);
        slot->in_use = false;
    }

    // Stages the whole request with one asynchronous D2H copy on the slot
    // stream, ordered after prior work on blocking streams (e.g. producer
    // kernels) via the legacy stream. Completion is observed through the
    // slot event (copyStatus / stageDeviceToHost).
    bool stageDeviceToHostAsync(Slot* slot, const void* src, size_t size) {
        ScopedCudaDevice device_guard(slot->device);
        if (!device_guard.ok()) {
            LOG(ERROR) << "GpuStagingPool: cudaSetDevice failed";
            return false;
        }
        cudaError_t err = cudaEventRecord(slot->event, cudaStreamLegacy);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: legacy-stream event record failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        err = cudaStreamWaitEvent(slot->stream, slot->event, 0);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: stream wait failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        err = cudaMemcpyAsync(slot->buffer, src, size, cudaMemcpyDefault,
                              slot->stream);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: D2H cudaMemcpyAsync failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        err = cudaEventRecord(slot->event, slot->stream);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: D2H event record failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        return true;
    }

    bool stageDeviceToHost(Slot* slot, const void* src, size_t size) {
        if (!stageDeviceToHostAsync(slot, src, size)) return false;
        cudaError_t err = cudaEventSynchronize(slot->event);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: D2H event sync failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        return true;
    }

    // Tri-state completion of a staged copy, polled from the Asio loop so
    // the I/O thread never blocks on cudaEventSynchronize.
    enum class CopyStatus { kComplete, kPending, kFailed };

    static CopyStatus copyStatus(Slot* slot) {
        cudaError_t err = cudaEventQuery(slot->event);
        if (err == cudaSuccess) return CopyStatus::kComplete;
        if (err == cudaErrorNotReady) return CopyStatus::kPending;
        LOG(ERROR) << "GpuStagingPool: copy event query failed: "
                   << cudaGetErrorString(err);
        return CopyStatus::kFailed;
    }

    bool stageHostToDeviceAsync(Slot* slot, void* dst, size_t size) {
        ScopedCudaDevice device_guard(slot->device);
        if (!device_guard.ok()) {
            LOG(ERROR) << "GpuStagingPool: cudaSetDevice failed";
            return false;
        }
        cudaError_t err = cudaMemcpyAsync(dst, slot->buffer, size,
                                          cudaMemcpyDefault, slot->stream);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: H2D cudaMemcpyAsync failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        err = cudaEventRecord(slot->event, slot->stream);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: H2D event record failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        return true;
    }

    // Callers report completion only after this returns, preserving the
    // "payload applied at the destination" semantics of the v2 protocol.
    bool stageHostToDevice(Slot* slot, void* dst, size_t size) {
        if (!stageHostToDeviceAsync(slot, dst, size)) return false;
        cudaError_t err = cudaEventSynchronize(slot->event);
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: H2D event sync failed: "
                       << cudaGetErrorString(err);
            return false;
        }
        return true;
    }

   private:
    GpuStagingPool() {
        const char* enable_env = getenv("MC_TCP_GPU_STAGING");
        if (enable_env && (std::string(enable_env) == "0" ||
                           std::string(enable_env) == "false" ||
                           std::string(enable_env) == "no")) {
            LOG(INFO) << "GpuStagingPool: disabled by MC_TCP_GPU_STAGING";
            return;
        }

        const char* pinned_env = getenv("MC_TCP_GPU_STAGING_USE_PINNED");
        use_pinned_ = !(pinned_env && std::string(pinned_env) == "0");
        slot_bytes_ = parseEnvBytes("MC_TCP_GPU_STAGING_SLOT_MB", 16, 1, 16384);
        size_t num_slots = parseEnvSize("MC_TCP_GPU_STAGING_SLOTS", 8, 1, 64);
        slots_.resize(num_slots);
        for (auto& slot : slots_) slot.capacity = slot_bytes_;
        enabled_ = true;
        LOG(INFO) << "GpuStagingPool: " << num_slots << " x " << slot_bytes_
                  << " bytes host slots configured (pinned=" << use_pinned_
                  << ")";
    }

    void freeBuffer(Slot& slot) {
        if (!slot.buffer) return;
        if (use_pinned_) {
            cudaFreeHost(slot.buffer);
        } else {
            free(slot.buffer);
        }
        slot.buffer = nullptr;
    }

    bool growSlotCapacity(Slot& slot, size_t size) {
        if (slot.capacity >= size) return true;
        if (slot.device >= 0) {
            ScopedCudaDevice old_device(slot.device);
            if (!old_device.ok()) return false;
            if (slot.event) cudaEventDestroy(slot.event);
            if (slot.stream) cudaStreamDestroy(slot.stream);
            if (slot.buffer) freeBuffer(slot);
            slot.event = nullptr;
            slot.stream = nullptr;
            slot.buffer = nullptr;
            slot.device = -1;
        } else if (slot.buffer) {
            freeBuffer(slot);
        }
        slot.capacity = size;
        return true;
    }

    bool bindSlotToDevice(Slot& slot, int device) {
        if (slot.device == device && slot.buffer && slot.stream && slot.event) {
            return true;
        }
        if (slot.device >= 0) {
            ScopedCudaDevice old_device(slot.device);
            if (!old_device.ok()) return false;
            if (slot.event) cudaEventDestroy(slot.event);
            if (slot.stream) cudaStreamDestroy(slot.stream);
            slot.event = nullptr;
            slot.stream = nullptr;
            slot.device = -1;
        }

        ScopedCudaDevice new_device(device);
        if (!new_device.ok()) return false;
        cudaError_t err = cudaSuccess;
        if (!slot.buffer) {
            if (use_pinned_) {
                err = cudaHostAlloc(reinterpret_cast<void**>(&slot.buffer),
                                    slot.capacity, cudaHostAllocDefault);
            } else {
                slot.buffer = static_cast<char*>(malloc(slot.capacity));
                if (!slot.buffer) err = cudaErrorMemoryAllocation;
            }
        }
        if (err == cudaSuccess) {
            err =
                cudaStreamCreateWithFlags(&slot.stream, cudaStreamNonBlocking);
        }
        if (err == cudaSuccess) {
            err = cudaEventCreateWithFlags(&slot.event, cudaEventDisableTiming);
        }
        if (err != cudaSuccess) {
            LOG(ERROR) << "GpuStagingPool: failed to initialize device "
                       << device << ": " << cudaGetErrorString(err);
            if (slot.event) cudaEventDestroy(slot.event);
            if (slot.stream) cudaStreamDestroy(slot.stream);
            if (slot.buffer) freeBuffer(slot);
            slot.buffer = nullptr;
            slot.event = nullptr;
            slot.stream = nullptr;
            return false;
        }
        slot.device = device;
        return true;
    }

    ~GpuStagingPool() { destroySlots(); }

    void destroySlots() {
        for (auto& slot : slots_) {
            if (slot.device >= 0) {
                ScopedCudaDevice device_guard(slot.device);
                if (slot.event) cudaEventDestroy(slot.event);
                if (slot.stream) cudaStreamDestroy(slot.stream);
            }
            if (slot.buffer) freeBuffer(slot);
            slot = Slot{};
        }
        slots_.clear();
        enabled_ = false;
    }

    static size_t parseEnvSize(const char* name, size_t default_val,
                               size_t min_val, size_t max_val) {
        const char* env = getenv(name);
        if (!env) return default_val;
        try {
            size_t val = std::stoull(env);
            if (val < min_val || val > max_val) {
                LOG(WARNING)
                    << name << "=" << env << " out of range [" << min_val
                    << ", " << max_val << "], using default " << default_val;
                return default_val;
            }
            return val;
        } catch (const std::exception&) {
            LOG(WARNING) << name << "=" << env << " invalid, using default "
                         << default_val;
            return default_val;
        }
    }

    static size_t parseEnvBytes(const char* name, size_t default_mib,
                                size_t min_mib, size_t max_mib) {
        return parseEnvSize(name, default_mib, min_mib, max_mib) * 1024 * 1024;
    }

    bool enabled_ = false;
    bool use_pinned_ = true;
    size_t slot_bytes_ = 0;
    std::vector<Slot> slots_;
    std::mutex mutex_;
};

#else

// Stub for builds without GPU support: acquire() always fails and every
// transfer uses the legacy per-chunk staging path. Slot keeps a `buffer`
// member because session code references slot->buffer on paths that are
// unreachable once acquire() returns nullptr, but still have to compile.
class GpuStagingPool {
   public:
    struct Slot {
        char* buffer = nullptr;
    };

    static GpuStagingPool* instance() {
        static GpuStagingPool pool;
        return &pool;
    }

    bool enabled() const { return false; }
    Slot* acquire(size_t, int) { return nullptr; }
    void release(Slot*) {}
    bool stageDeviceToHost(Slot*, const void*, size_t) { return false; }
    bool stageDeviceToHostAsync(Slot*, const void*, size_t) { return false; }
    bool stageHostToDevice(Slot*, void*, size_t) { return false; }
    bool stageHostToDeviceAsync(Slot*, void*, size_t) { return false; }
    enum class CopyStatus { kComplete, kPending, kFailed };
    static CopyStatus copyStatus(Slot*) { return CopyStatus::kFailed; }
};

#endif
