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

#ifdef USE_CUDA
#include <cuda_runtime.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "transport/transport.h"

namespace mooncake::cuda_completion {

class DeviceGuard {
   public:
    explicit DeviceGuard(int device)
        : ok_(cudaGetDevice(&previous_) == cudaSuccess &&
              (previous_ == device || cudaSetDevice(device) == cudaSuccess)),
          changed_(previous_ != device) {}
    ~DeviceGuard() {
        if (ok_ && changed_) cudaSetDevice(previous_);
    }
    bool ok() const { return ok_; }

   private:
    int previous_ = 0;
    bool ok_;
    bool changed_;
};

// Each submitting thread has a bounded pool per device. Completion references
// keep the pool alive if polling and retirement outlive the submitting thread.
class EventPool {
   public:
    explicit EventPool(int device) : device_(device) {}
    ~EventPool() {
        if (idle_.empty()) return;
        DeviceGuard guard(device_);
        for (auto event : idle_) cudaEventDestroy(event);
    }

    cudaEvent_t take() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!idle_.empty()) {
            auto event = idle_.back();
            idle_.pop_back();
            return event;
        }
        cudaEvent_t event = nullptr;
        if (cudaEventCreateWithFlags(&event, cudaEventDisableTiming) !=
            cudaSuccess)
            return nullptr;
        return event;
    }

    void put(cudaEvent_t event) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (idle_.size() < kMaxIdleEvents)
            idle_.push_back(event);
        else {
            DeviceGuard guard(device_);
            cudaEventDestroy(event);
        }
    }

   private:
    static constexpr size_t kMaxIdleEvents = 64;
    int device_;
    std::mutex mutex_;
    std::vector<cudaEvent_t> idle_;
};

struct Completion {
    cudaEvent_t event;
    int device;
    std::shared_ptr<EventPool> pool;
    std::atomic<size_t> refs;
    std::atomic<cudaError_t> result{cudaErrorNotReady};
};

inline void release(Completion* completion) {
    if (completion->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        if (completion->result.load(std::memory_order_acquire) == cudaSuccess) {
            completion->pool->put(completion->event);
        } else {
            // Destruction is asynchronous, not evidence that a copy drained.
            // Still attempt it if selecting the original device fails.
            DeviceGuard guard(completion->device);
            cudaEventDestroy(completion->event);
        }
        delete completion;
    }
}

inline Completion* take(Transport::Slice* slice) {
    return static_cast<Completion*>(__atomic_exchange_n(
        &slice->local.cuda_event, nullptr, __ATOMIC_ACQ_REL));
}

inline void cleanup(Transport::Slice* slice) {
    if (auto* completion = take(slice)) {
        // Defensive teardown: do not recycle an event or its referenced
        // buffers while accepted copies can still be executing.
        // CUDA permits synchronizing an event from another current device.
        cudaEventSynchronize(completion->event);
        release(completion);
    }
}

inline void init(Transport::Slice* slice) {
    slice->local.cuda_event = nullptr;
    slice->cleanup_callback = cleanup;
}

// Called once after a submission's accepted copies, not once per request.
// All its slices share the boundary; later submissions cannot extend it.
inline void record(const std::vector<Transport::Slice*>& slices,
                   cudaStream_t stream, int device) {
    size_t posted = 0;
    for (auto* slice : slices)
        if (slice->status == Transport::Slice::POSTED) ++posted;
    if (!posted) return;

    DeviceGuard guard(device);
    static thread_local std::unordered_map<int, std::shared_ptr<EventPool>>
        pools;
    auto& pool = pools[device];
    if (!pool) pool = std::make_shared<EventPool>(device);
    cudaEvent_t event = guard.ok() ? pool->take() : nullptr;
    if (!event || cudaEventRecord(event, stream) != cudaSuccess) {
        // Submission already accepted these copies. A failed completion
        // marker must not let their caller reclaim the buffers prematurely.
        cudaStreamSynchronize(stream);
        if (event) cudaEventDestroy(event);
        for (auto* slice : slices)
            if (slice->status == Transport::Slice::POSTED) slice->markFailed();
        return;
    }
    auto* completion = new Completion{event, device, pool, {posted}};
    for (auto* slice : slices)
        if (slice->status == Transport::Slice::POSTED)
            __atomic_store_n(&slice->local.cuda_event, completion,
                             __ATOMIC_RELEASE);
}

inline void poll(Transport::Slice* slice,
                 void (*on_success)(Transport::Slice*) = nullptr) {
    auto* completion = take(slice);
    if (!completion) return;
    auto result = completion->result.load(std::memory_order_acquire);
    if (result == cudaErrorNotReady) {
        DeviceGuard guard(completion->device);
        // A failed device switch tells us nothing about the pending copy.
        if (guard.ok()) {
            result = cudaEventQuery(completion->event);
            if (result != cudaErrorNotReady)
                completion->result.store(result, std::memory_order_release);
        }
    }
    if (result == cudaErrorNotReady) {
        __atomic_store_n(&slice->local.cuda_event, completion,
                         __ATOMIC_RELEASE);
        return;
    }
    // A waiter may destroy the slice once the counter is published.
    // Keep only the separately owned completion after marking it terminal.
    if (result == cudaSuccess) {
        if (on_success) on_success(slice);
        slice->markSuccess();
    } else {
        slice->markFailed();
    }
    release(completion);
}
}  // namespace mooncake::cuda_completion
#endif  // USE_CUDA
