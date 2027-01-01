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
#include <glog/logging.h>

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
    // A CUDA error may come from an earlier asynchronous operation. Keep
    // polling the boundary, but never turn a reported error into success.
    enum class State { Pending, Draining, Succeeded, Failed };
    cudaEvent_t event;
    int device;
    std::shared_ptr<EventPool> pool;
    std::atomic<size_t> refs;
    std::atomic<State> state{State::Pending};
    // Only owned when recording the event AND draining the stream failed.
    cudaStream_t retired_stream = nullptr;

    State check(bool wait) {
        auto current = state.load(std::memory_order_acquire);
        if (current == State::Succeeded || current == State::Failed)
            return current;
        DeviceGuard guard(device);
        if (!guard.ok()) return current;
        auto result =
            event ? (wait ? cudaEventSynchronize(event) : cudaEventQuery(event))
                  : (wait ? cudaStreamSynchronize(retired_stream)
                          : cudaStreamQuery(retired_stream));
        if (result == cudaErrorNotReady) return current;
        // Slices can poll the same boundary concurrently. A late error
        // cannot undo settlement, and a successful drain preserves failure.
        while (current == State::Pending || current == State::Draining) {
            auto next = State::Draining;
            if (result == cudaSuccess)
                next = current == State::Pending ? State::Succeeded
                                                 : State::Failed;
            if (current == next) return current;
            if (state.compare_exchange_strong(current, next)) {
                if (next == State::Draining)
                    LOG(ERROR)
                        << "CUDA completion error " << result << " on device "
                        << device << ", deferring retirement until drained";
                return next;
            }
        }
        return current;
    }

    bool settled(bool wait) {
        auto s = check(wait);
        return s == State::Succeeded || s == State::Failed;
    }
};

inline void release(Completion* completion) {
    if (completion->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        if (completion->retired_stream) {
            DeviceGuard guard(completion->device);
            cudaStreamDestroy(completion->retired_stream);
        } else if (completion->state.load() == Completion::State::Succeeded) {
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
        if (!completion->settled(true))
            LOG(ERROR) << "CUDA copy still unsettled during slice cleanup";
        release(completion);
    }
}

inline void init(Transport::Slice* slice) {
    slice->local.cuda_event = nullptr;
    slice->cleanup_callback = cleanup;
}

// Called once after a submission's accepted copies, not once per request.
// All its slices share the boundary; later submissions cannot extend it.
template <typename StreamPool>
inline void record(const std::vector<Transport::Slice*>& slices,
                   cudaStream_t stream, int device, StreamPool& streams) {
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
    Completion* completion;
    if (!event || cudaEventRecord(event, stream) != cudaSuccess) {
        // Submission already accepted these copies. A failed completion
        // marker must not let their caller reclaim the buffers prematurely.
        if (event) cudaEventDestroy(event);
        if (guard.ok() && cudaStreamSynchronize(stream) == cudaSuccess) {
            for (auto* slice : slices)
                if (slice->status == Transport::Slice::POSTED)
                    slice->markFailed();
            return;
        }
        // No usable marker. Detach this stream so later submissions cannot
        // extend the drain and thread exit cannot invalidate the handle.
        LOG(ERROR) << "Cannot confirm CUDA stream drain on device " << device
                   << ", retaining stream for retry";
        completion = new Completion{nullptr, device, nullptr, {posted}};
        completion->retired_stream = streams.detach(device);
        completion->state.store(Completion::State::Draining);
    } else {
        completion = new Completion{event, device, pool, {posted}};
    }
    for (auto* slice : slices)
        if (slice->status == Transport::Slice::POSTED)
            __atomic_store_n(&slice->local.cuda_event, completion,
                             __ATOMIC_RELEASE);
}

inline void poll(Transport::Slice* slice,
                 void (*on_success)(Transport::Slice*) = nullptr) {
    auto* completion = take(slice);
    if (!completion) return;
    auto state = completion->check(false);
    if (state == Completion::State::Pending ||
        state == Completion::State::Draining) {
        __atomic_store_n(&slice->local.cuda_event, completion,
                         __ATOMIC_RELEASE);
        return;
    }
    // A waiter may destroy the slice once the counter is published.
    // Keep only the separately owned completion after marking it terminal.
    if (state == Completion::State::Succeeded) {
        if (on_success) on_success(slice);
        slice->markSuccess();
    } else {
        // The boundary has drained. Mapping cleanup must not wait for later
        // submissions or touch a stream owned by a thread that already exited.
        slice->local.cuda_stream = nullptr;
        slice->markFailed();
    }
    release(completion);
}
}  // namespace mooncake::cuda_completion
#endif  // USE_CUDA
