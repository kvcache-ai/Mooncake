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
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "tent/runtime/segment.h"
#include "tent/runtime/segment_manager.h"

namespace mooncake {
namespace tent {
struct BufferRemovalResult {
    BufferRemovalResult(Status status, bool keep_unpublished = false)
        : status(std::move(status)), keep_unpublished(keep_unpublished) {}

    Status status;
    bool keep_unpublished;
};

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
    Status addInBatch(std::vector<BufferDesc>& desc_list,
                      std::function<Status(std::vector<BufferDesc>&)> callback,
                      std::function<Status(BufferDesc&)> on_removed = {});

    Status add(uint64_t base, size_t length,
               std::function<Status(BufferDesc&)> callback);

    Status checkPendingRemovals(const std::vector<BufferDesc>& descs);

    Status remove(uint64_t base, size_t length,
                  std::function<BufferRemovalResult(BufferDesc&)> callback);

    void retainFailedRegistration(BufferDesc desc,
                                  std::function<Status(BufferDesc&)> cleanup);

    // At shutdown, retry each unpublished range once and log any failures.
    std::vector<std::pair<uint64_t, size_t>> retryPendingRemovals(
        std::function<BufferRemovalResult(BufferDesc&)> callback);

    // Pending removals and live RDMA registrations always block release.
    // GVA allocations also require other live registrations to be removed.
    bool hasRegisteredOverlap(uint64_t base, size_t length,
                              bool check_all_transports);

    // Iterates over the current snapshot; entries are immutable. Callers
    // needing a mutable copy (e.g. transports scrubbing keys during
    // deregistration) must copy explicitly.
    Status forEach(std::function<Status(const BufferDesc&)> callback);

   private:
    std::recursive_mutex mutex_;
    SegmentManager& manager_;
    struct PendingRemoval {
        BufferDesc desc;
        // Failed registrations never published metadata or recorded metrics.
        std::function<Status(BufferDesc&)> rollback_cleanup;

        Status retry(
            const std::function<BufferRemovalResult(BufferDesc&)>& callback) {
            return rollback_cleanup ? rollback_cleanup(desc)
                                    : callback(desc).status;
        }
    };
    std::map<std::pair<uint64_t, size_t>, PendingRemoval> pending_removals_;
};
}  // namespace tent
}  // namespace mooncake

#endif  // SEGMENT_TRACKER_H
