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

#include <atomic>
#include <functional>
#include <memory>
#include <utility>

#include "tent/common/types.h"

namespace mooncake::tent::barex {

// SDK callbacks own their results but the progress notifier refers to the
// engine. Disarm it before shutdown, including when an SDK drain fails.
class ProgressGate {
   public:
    void close() {
        auto n = state_.fetch_or(kClosed, std::memory_order_acq_rel) | kClosed;
        while (n != kClosed) {
            state_.wait(n, std::memory_order_acquire);
            n = state_.load(std::memory_order_acquire);
        }
    }

    void notify(const std::function<void(BatchID)>& fn, BatchID id) {
        const auto prev = state_.fetch_add(1, std::memory_order_acq_rel);
        if (!(prev & kClosed)) fn(id);
        if (state_.fetch_sub(1, std::memory_order_release) == kClosed + 1)
            state_.notify_all();
    }

   private:
    static constexpr uint64_t kClosed = uint64_t{1} << 63;
    std::atomic<uint64_t> state_{0};
};

// The SDK can complete inline or after the sub-batch has been released.
// Keep only the progress token and callback, never a pointer to the batch.
class Task {
   public:
    enum class Outcome { Pending, Completed, Failed, UncertainWrite };

    Task(const Request& request, BatchID id,
         std::function<void(BatchID)> notify,
         std::shared_ptr<ProgressGate> gate)
        : length_(request.length),
          write_(request.opcode == Request::WRITE),
          batch_(id),
          notify_(std::move(notify)),
          gate_(std::move(gate)) {}

    // Rejected posts never reach the peer. Once accepted, a failed WRITE
    // completion cannot tell us whether the peer's memory was modified.
    void finish(bool success, bool accepted) {
        auto result = success              ? Outcome::Completed
                      : accepted && write_ ? Outcome::UncertainWrite
                                           : Outcome::Failed;
        outcome_.store(result, std::memory_order_release);
        if (notify_) gate_->notify(notify_, batch_);
    }

    Outcome poll(TransferStatus& status) const {
        auto result = outcome_.load(std::memory_order_acquire);
        if (result == Outcome::Pending)
            status = {PENDING, 0};
        else if (result == Outcome::Completed)
            status = {COMPLETED, length_};
        else
            status = {FAILED, 0};
        return result;
    }

   private:
    const size_t length_;
    const bool write_;
    const BatchID batch_;
    const std::function<void(BatchID)> notify_;
    const std::shared_ptr<ProgressGate> gate_;
    std::atomic<Outcome> outcome_{Outcome::Pending};
};

}  // namespace mooncake::tent::barex
