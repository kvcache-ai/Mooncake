#pragma once

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "storage/discarded_replica_queue.h"

namespace mooncake {

class DfsManager;
class LocalSsdManager;

struct ReleaseTarget {
    DfsManager* dfs = nullptr;
    LocalSsdManager* local = nullptr;
};

// Declare before the write guards. All groups share the same managers and
// destination queue/batch, which must outlive the collector. Only in-memory
// reservation accounting (DFS and local SSD usage) runs under the key lock.
class DeferredRelease {
   public:
    DeferredRelease() = default;
    DeferredRelease(DeferredRelease&& other) noexcept;
    DeferredRelease(const DeferredRelease&) = delete;
    DeferredRelease& operator=(const DeferredRelease&) = delete;
    ~DeferredRelease() {
        if (!expired_shards_.empty() || !delayed_.empty()) {
            Flush();
        }
    }

    void Add(ReleaseTarget target, const std::string& key,
             std::vector<Replica> replicas);

    // A replacement can immediately allocate this key again. Retire its
    // old DFS and local SSD reservations before that allocation, even with a
    // grace period.
    void Delay(ReleaseTarget target, const std::string& key,
               std::vector<Replica> replicas, DiscardedReplicaQueue& queue,
               DiscardedReplicaQueue::TimePoint deadline,
               DiscardedReplicaQueue::Batch* batch = nullptr);

    // Expiry may defer a shard extent across unlock. A bucket must always
    // tombstone the key before publication of its absence.
    void DelayExpired(ReleaseTarget target, const std::string& key,
                      std::vector<Replica> replicas,
                      DiscardedReplicaQueue& queue,
                      DiscardedReplicaQueue::TimePoint deadline,
                      DiscardedReplicaQueue::Batch* batch = nullptr);

    // Retain a source even if the last tracked offload ends during detach.
    void KeepSource(std::shared_ptr<std::vector<Replica>> source) {
        source_ = std::move(source);
    }

   private:
    void Bind(ReleaseTarget target);
    void Stage(std::vector<Replica> replicas, DiscardedReplicaQueue& queue,
               DiscardedReplicaQueue::TimePoint deadline,
               DiscardedReplicaQueue::Batch* batch);
    void ReleaseLocal(const std::vector<Replica>& replicas) const;
    void Flush();

    ReleaseTarget target_;
    // Each shard free needs the key that owns the exact extent. Splicing
    // delayed_ on a collector move preserves the group iterators.
    struct ExpiredShard {
        std::string key;
        DiscardedReplicaQueue::Batch::iterator group;
    };
    std::vector<ExpiredShard> expired_shards_;
    std::vector<Replica> immediate_;
    std::shared_ptr<std::vector<Replica>> source_;
    DiscardedReplicaQueue::Batch delayed_;
    DiscardedReplicaQueue* queue_ = nullptr;
    DiscardedReplicaQueue::Batch* batch_ = nullptr;
};

}  // namespace mooncake
