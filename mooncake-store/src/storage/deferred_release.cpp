#include "storage/deferred_release.h"

#include <algorithm>
#include <cstdint>
#include <glog/logging.h>
#include <iterator>
#include <unordered_map>

#include "local_ssd/manager.h"
#include "storage/dfs_manager.h"

namespace mooncake {

DeferredRelease::DeferredRelease(DeferredRelease&& other) noexcept
    : target_(std::exchange(other.target_, {})),
      expired_shards_(std::exchange(other.expired_shards_, {})),
      immediate_(std::exchange(other.immediate_, {})),
      source_(std::move(other.source_)),
      queue_(std::exchange(other.queue_, nullptr)),
      batch_(std::exchange(other.batch_, nullptr)) {
    delayed_.splice(delayed_.end(), other.delayed_);
}

void DeferredRelease::Bind(ReleaseTarget target) {
    if (target.dfs) {
        DCHECK(!target_.dfs || target_.dfs == target.dfs);
        target_.dfs = target.dfs;
    }
    if (target.local) {
        DCHECK(!target_.local || target_.local == target.local);
        target_.local = target.local;
    }
}

void DeferredRelease::Add(ReleaseTarget target, const std::string& key,
                          std::vector<Replica> replicas) {
    if (replicas.empty()) return;
    Bind(target);
    if (target_.dfs) target_.dfs->FreeReplicas(key, replicas);
    ReleaseLocal(replicas);
    if (immediate_.empty()) {
        immediate_ = std::move(replicas);
    } else {
        std::move(replicas.begin(), replicas.end(),
                  std::back_inserter(immediate_));
    }
}

void DeferredRelease::Delay(ReleaseTarget target, const std::string& key,
                            std::vector<Replica> replicas,
                            DiscardedReplicaQueue& queue,
                            DiscardedReplicaQueue::TimePoint deadline,
                            DiscardedReplicaQueue::Batch* batch) {
    if (replicas.empty()) return;
    Bind(target);
    if (target_.dfs) target_.dfs->FreeReplicas(key, replicas);
    Stage(std::move(replicas), queue, deadline, batch);
}

void DeferredRelease::DelayExpired(ReleaseTarget target, const std::string& key,
                                   std::vector<Replica> replicas,
                                   DiscardedReplicaQueue& queue,
                                   DiscardedReplicaQueue::TimePoint deadline,
                                   DiscardedReplicaQueue::Batch* batch) {
    if (replicas.empty()) return;
    Bind(target);
    Stage(std::move(replicas), queue, deadline, batch);
    const auto group = std::prev(delayed_.end());
    if (target_.dfs && target_.dfs->UsesImmutableBuckets()) {
        // Bucket Free only tombstones the exact descriptor in key_index_.
        // Bucket file deletion is independent and never runs on this path.
        target_.dfs->FreeReplicas(key, group->replicas);
    } else if (target_.dfs &&
               std::any_of(group->replicas.begin(), group->replicas.end(),
                           &Replica::fn_is_dfs_replica)) {
        expired_shards_.push_back({key, group});
    }
}

void DeferredRelease::Stage(std::vector<Replica> replicas,
                            DiscardedReplicaQueue& queue,
                            DiscardedReplicaQueue::TimePoint deadline,
                            DiscardedReplicaQueue::Batch* batch) {
    DCHECK(!queue_ || queue_ == &queue);
    queue_ = &queue;
    if (batch) {
        DCHECK(!batch_ || batch_ == batch);
        batch_ = batch;
    }
    delayed_.emplace_back(std::move(replicas), deadline);
    ReleaseLocal(delayed_.back().replicas);
}

void DeferredRelease::ReleaseLocal(const std::vector<Replica>& replicas) const {
    if (!target_.local) return;
    UUID single_client{};
    int64_t single_bytes = 0;
    std::unordered_map<UUID, int64_t, boost::hash<UUID>> extra_by_client;
    for (const auto& replica : replicas) {
        if (!replica.is_local_disk_replica()) continue;
        const auto descriptor =
            replica.get_descriptor().get_local_disk_descriptor();
        if (descriptor.object_size <= 0) continue;
        if (single_bytes == 0 || single_client == descriptor.client_id) {
            single_client = descriptor.client_id;
            single_bytes += descriptor.object_size;
        } else {
            extra_by_client[descriptor.client_id] += descriptor.object_size;
        }
    }
    if (single_bytes > 0) {
        target_.local->AdjustUsedBytes(single_client, -single_bytes);
    }
    for (const auto& [client_id, bytes] : extra_by_client) {
        target_.local->AdjustUsedBytes(client_id, -bytes);
    }
}

void DeferredRelease::Flush() {
    for (const auto& [key, group] : expired_shards_) {
        target_.dfs->FreeReplicas(key, group->replicas);
    }
    if (delayed_.empty()) return;
    if (batch_) {
        batch_->splice(batch_->end(), delayed_);
    } else {
        queue_->Push(std::move(delayed_));
    }
}

}  // namespace mooncake
