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

#include <algorithm>
#include <atomic>
#include <functional>
#include <memory>
#include <span>
#include <utility>

#include "tent/common/types.h"
#include "tent/transport/barex/barex_attrs.h"

namespace mooncake::tent::barex {

// One SDK completion covers a whole WR chain. Stay within the first
// request's pinned registrations and keep destinations disjoint: the SDK
// may move large entries to the end of its vector when splitting them.
inline size_t batchPrefix(std::span<const Request> requests, uint64_t local,
                          uint64_t local_size, uint64_t remote,
                          uint64_t remote_size) {
    // Bound head-of-line blocking and the scope of an uncertain WRITE.
    constexpr size_t kMaxRequests = 64;
    const auto& first = requests.front();
    size_t count = 0;
    uint64_t end = 0;
    for (const auto& req : requests) {
        const auto addr = reinterpret_cast<uint64_t>(req.source);
        const auto dst =
            req.opcode == Request::WRITE ? req.target_offset : addr;
        if (count == kMaxRequests || req.opcode != first.opcode ||
            req.target_id != first.target_id || req.producer_event ||
            req.priority != first.priority ||
            req.deadline_ns != first.deadline_ns || dst < end ||
            !contains(local, local_size, addr, req.length) ||
            !contains(remote, remote_size, req.target_offset, req.length))
            break;
        end = dst + req.length;
        ++count;
    }
    return count;
}

// Called only for a complete compatible group. Amortize the second SDK
// submission over two equally sized chains of at least 256 KiB each.
inline bool useChannelPair(std::span<const Request> requests) {
    if (requests.empty() || requests.size() % 2 != 0) return false;
    const auto bytes = requests.front().length;
    return bytes >= (512u * 1024 + requests.size() - 1) / requests.size() &&
           std::all_of(requests.begin(), requests.end(),
                       [bytes](const Request& r) { return r.length == bytes; });
}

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

    Task(Request::OpCode opcode, BatchID id,
         std::function<void(BatchID)> notify,
         std::shared_ptr<ProgressGate> gate)
        : write_(opcode == Request::WRITE),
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

    Outcome poll(size_t length, TransferStatus& status) const {
        auto result = outcome_.load(std::memory_order_acquire);
        if (result == Outcome::Pending)
            status = {PENDING, 0};
        else if (result == Outcome::Completed)
            status = {COMPLETED, length};
        else
            status = {FAILED, 0};
        return result;
    }

   private:
    const bool write_;
    const BatchID batch_;
    const std::function<void(BatchID)> notify_;
    const std::shared_ptr<ProgressGate> gate_;
    std::atomic<Outcome> outcome_{Outcome::Pending};
};

}  // namespace mooncake::tent::barex
