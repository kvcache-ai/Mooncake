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

#ifndef SEGMENT_TRACKER_H
#define SEGMENT_TRACKER_H

#include <glog/logging.h>
#include <netdb.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <variant>
#include <vector>

#include "tent/runtime/segment.h"
#include "tent/runtime/segment_manager.h"

namespace mooncake {
namespace tent {
// Maintains the buffer list of the local SegmentDesc (ref-counted
// registration / deregistration). All mutations are applied through
// SegmentManager::updateLocal(), so concurrent readers of getLocal() always
// observe consistent snapshots. Registration callbacks are serialized so a
// failed removal can restore its entry without racing a new registration.
class SegmentTracker {
   public:
    explicit SegmentTracker(SegmentManager& manager) : manager_(manager) {}

    ~SegmentTracker() {}

    SegmentTracker(const SegmentTracker&) = delete;
    SegmentTracker& operator==(const SegmentTracker&) = delete;

   public:
    // on_removed runs after rollback publication under the tracker mutex,
    // outside SegmentManager's snapshot writer lock.
    // validate runs under the same mutex, before any reference is acquired.
    // Its second argument is the exact existing range, or nullptr.
    using Validator =
        std::function<Status(const BufferDesc&, const BufferDesc*)>;
    Status addInBatch(std::vector<BufferDesc>& desc_list,
                      std::function<Status(std::vector<BufferDesc>&)> callback,
                      std::function<Status(BufferDesc&)> on_removed = {},
                      Validator validate = {});

    Status add(uint64_t base, size_t length,
               std::function<Status(BufferDesc&)> callback);

    // on_missing handles unpublished registrations under the same lock.
    // Dropping a reference to a live range invokes neither callback.
    Status remove(uint64_t base, size_t length,
                  std::function<Status(BufferDesc&)> callback,
                  std::function<Status(uint64_t, size_t)> on_missing = {});

    bool hasPendingCleanup() const { return pending_ranges_.load() != 0; }

    // A snapshot alone cannot guard an allocation against free. An add
    // registers before publication and a remove withdraws before teardown.
    [[nodiscard]] std::unique_lock<std::recursive_mutex> lockRegistrations() {
        return std::unique_lock(mutex_);
    }

    // Iterates over the current snapshot; entries are immutable. Callers
    // needing a mutable copy (e.g. transports scrubbing keys during
    // deregistration) must copy explicitly.
    Status forEach(std::function<Status(const BufferDesc&)> callback);

   private:
    // One count per logical range, not per alias. Only remove updates it,
    // under mutex_. Readers outside the lock use it to skip a clean snapshot.
    std::atomic<size_t> pending_ranges_{0};
    std::recursive_mutex mutex_;
    SegmentManager& manager_;
};
}  // namespace tent
}  // namespace mooncake

#endif  // SEGMENT_TRACKER_H
