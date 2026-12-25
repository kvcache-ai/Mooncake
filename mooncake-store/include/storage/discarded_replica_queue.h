#pragma once

#include <chrono>
#include <cstdint>
#include <list>
#include <mutex>
#include <utility>
#include <vector>

#include "master_metric_manager.h"
#include "mutex.h"
#include "replica.h"

namespace mooncake {

// Keeps detached replicas alive while a reader or writer can still use its
// descriptors. Each producer supplies its own absolute release deadline.
class DiscardedReplicaQueue {
   public:
    using TimePoint = std::chrono::system_clock::time_point;

   private:
    struct Entry {
        Entry(std::vector<Replica>&& detached, TimePoint deadline)
            : replicas(std::move(detached)), release_at(deadline) {
            for (const auto& replica : replicas) {
                if (replica.is_memory_replica()) {
                    memory_bytes += replica.get_memory_buffer_size();
                }
            }
            MasterMetricManager::instance().inc_put_start_discard_cnt(
                1, memory_bytes);
        }

        ~Entry() {
            MasterMetricManager::instance().inc_put_start_release_cnt(
                1, memory_bytes);
        }

        Entry(const Entry&) = delete;
        Entry& operator=(const Entry&) = delete;

        std::vector<Replica> replicas;
        TimePoint release_at;
        uint64_t memory_bytes{0};
    };

   public:
    // A namespace sweep can build a batch locally and publish it in one splice.
    using Batch = std::list<Entry>;

    void Push(std::vector<Replica>&& replicas, TimePoint release_at) {
        if (replicas.empty()) return;
        Batch batch;
        batch.emplace_back(std::move(replicas), release_at);
        Push(std::move(batch));
    }

    void Push(Batch&& batch) {
        if (batch.empty()) return;
        std::lock_guard lock(mutex_);
        pending_.splice(pending_.end(), batch);
    }

    // Eviction measures progress in groups containing memory, even when a
    // group contains multiple replicas or other media. Deadlines can arrive
    // out of order. Move the owners out before running allocator destructors.
    uint64_t ReleaseDue(TimePoint now) {
        Batch due;
        uint64_t released = 0;
        {
            std::lock_guard lock(mutex_);
            for (auto it = pending_.begin(); it != pending_.end();) {
                const auto item = it++;
                if (item->release_at > now) continue;
                if (item->memory_bytes > 0) ++released;
                due.splice(due.end(), pending_, item);
            }
        }
        return released;
    }

    // The owner stops all producers before the shutdown drain.
    void DrainAll() {
        Batch remaining;
        {
            std::lock_guard lock(mutex_);
            remaining.splice(remaining.end(), pending_);
        }
    }

   private:
    std::mutex mutex_;
    Batch pending_ GUARDED_BY(mutex_);
};

}  // namespace mooncake
