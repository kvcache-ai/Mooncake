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

// One key per collector. Declare it before the write guard. Managers and
// any destination batch must outlive the collector. Only in-memory DFS
// bookkeeping that serializes same-key reuse may run under the key lock.
class DeferredRelease {
   public:
    DeferredRelease() = default;
    DeferredRelease(DeferredRelease&& other) noexcept;
    DeferredRelease(const DeferredRelease&) = delete;
    DeferredRelease& operator=(const DeferredRelease&) = delete;
    ~DeferredRelease();

    void Add(ReleaseTarget target, const std::string& key,
             std::vector<Replica> replicas);

    // A replacement can immediately allocate this key again. Retire its
    // old DFS reservation before that allocation, even with a grace period.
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
    void Stage(DiscardedReplicaQueue::Batch& groups,
               std::vector<Replica> replicas, DiscardedReplicaQueue& queue,
               DiscardedReplicaQueue::TimePoint deadline,
               DiscardedReplicaQueue::Batch* batch);
    void ReleaseLocal(const std::vector<Replica>& replicas) const;

    ReleaseTarget target_;
    // Shards await one exact free. Other entries already gave back their
    // reservation.
    std::string dfs_key_;
    DiscardedReplicaQueue::Batch expired_shards_;
    std::vector<Replica> immediate_;
    std::shared_ptr<std::vector<Replica>> source_;
    DiscardedReplicaQueue::Batch delayed_;
    DiscardedReplicaQueue* queue_ = nullptr;
    DiscardedReplicaQueue::Batch* batch_ = nullptr;
};

}  // namespace mooncake
