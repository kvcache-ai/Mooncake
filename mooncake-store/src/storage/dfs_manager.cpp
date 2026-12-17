#include "storage/dfs_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <set>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "config/distributed_storage_config.h"
#include "metadata/namespace_table.h"
#include "metadata/object_view.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/shard_allocator.h"

namespace mooncake {
namespace {

bool MatchesCandidate(
    const Replica& replica,
    const DfsAllocatorInterface::EvictionCandidate& candidate) {
    if (!replica.is_dfs_replica()) {
        return false;
    }
    const auto& descriptor = replica.get_dfs_descriptor();
    return descriptor.shard_idx == candidate.descriptor.shard_idx &&
           descriptor.offset == candidate.descriptor.offset &&
           descriptor.object_size == candidate.descriptor.object_size &&
           descriptor.aligned_size == candidate.descriptor.aligned_size &&
           descriptor.file_path == candidate.descriptor.file_path;
}

bool MatchesShardCandidate(const Replica& replica, int shard_idx,
                           uint64_t offset) {
    return replica.is_dfs_replica() &&
           replica.get_dfs_descriptor().shard_idx == shard_idx &&
           replica.get_dfs_descriptor().offset == offset;
}

struct ScopedWaiter {
    std::atomic<size_t>& waiters;
    explicit ScopedWaiter(std::atomic<size_t>& w) : waiters(w) {
        waiters.fetch_add(1, std::memory_order_relaxed);
    }
    ~ScopedWaiter() { waiters.fetch_sub(1, std::memory_order_relaxed); }
};

}  // namespace

DfsManager::DfsManager() = default;

DfsManager::~DfsManager() { Stop(); }

void DfsManager::Reset() noexcept {
    Stop();
    host_ = {};
    shard_allocator_ = nullptr;
    bucket_allocator_ = nullptr;
    allocator_.reset();
    reclaim_epoch_.store(0, std::memory_order_relaxed);
}

tl::expected<void, ErrorCode> DfsManager::Init(
    const DistributedStorageConfig& config, StorageEvictionHost host) {
    Reset();
    if (config.UsesKvcs() || !host.Valid() || !host.decide_dfs ||
        !host.tear_down) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (config.allocator_type == "bucket") {
        auto allocator = std::make_unique<ImmutableBucketAllocator>();
        bucket_allocator_ = allocator.get();
        allocator_ = std::move(allocator);
    } else {
        auto allocator = std::make_unique<ShardAllocator>();
        shard_allocator_ = allocator.get();
        allocator_ = std::move(allocator);
    }

    auto init_result = allocator_->Init(config);
    if (!init_result) {
        LOG(ERROR) << "Failed to initialize DFS allocator, error="
                   << init_result.error() << ", config={" << config.FormatStr()
                   << "}";
        Reset();
        return tl::make_unexpected(init_result.error());
    }

    host_ = std::move(host);
    LOG(INFO) << "DFS allocator initialized, type="
              << ToString(allocator_->Type()) << ", config={"
              << config.FormatStr() << "}"
              << (shard_allocator_ != nullptr
                      ? ", ready_shard_count=" +
                            std::to_string(shard_allocator_->GetShardCount())
                      : "");
    return {};
}

void DfsManager::Start() {
    if (!allocator_ || !allocator_->IsEvictionEnabled()) {
        return;
    }
    std::lock_guard<std::mutex> lock(thread_mutex_);
    if (running_) {
        return;
    }
    running_ = true;
    maintenance_thread_ = std::thread(&DfsManager::ThreadFunc, this);
    VLOG(1) << "action=start_dfs_maintenance_thread";
}

void DfsManager::RequestStop() {
    {
        std::lock_guard<std::mutex> lock(thread_mutex_);
        if (!running_ && !maintenance_thread_.joinable()) {
            return;
        }
        running_ = false;
    }
    thread_cv_.notify_all();
}

void DfsManager::Stop() {
    RequestStop();
    if (maintenance_thread_.joinable()) {
        maintenance_thread_.join();
        VLOG(1) << "action=stop_dfs_maintenance_thread";
    }
}

tl::expected<DistributedFSDescriptor, DfsManager::AllocateError>
DfsManager::Allocate(const std::string& key, uint64_t size) {
    if (!allocator_ || !allocator_->IsInitialized()) {
        LOG(ERROR) << "Failed to allocate DFS replica for key=" << key
                   << ", error=dfs_allocator_not_initialized";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    // Snapshot the reclaim epoch before Allocate() so any concurrent bucket
    // eviction that finishes during the call invalidates the observed epoch.
    const std::optional<uint64_t> epoch_before =
        bucket_allocator_ != nullptr
            ? std::optional<uint64_t>(
                  reclaim_epoch_.load(std::memory_order_acquire))
            : std::nullopt;

    auto alloc = allocator_->Allocate(key, size);
    if (!alloc) {
        if (alloc.error() == ErrorCode::NO_AVAILABLE_HANDLE) {
            VLOG(1) << "Failed to allocate DFS replica for key=" << key
                    << ", error=" << alloc.error();
            return tl::make_unexpected(
                AllocateError{alloc.error(), epoch_before});
        }
        LOG(ERROR) << "Failed to allocate DFS replica for key=" << key
                   << ", error=" << alloc.error();
        return tl::make_unexpected(alloc.error());
    }
    return std::move(*alloc);
}

tl::expected<void, ErrorCode> DfsManager::CommitPendingReplicas(
    const std::string& key, std::span<const Replica> replicas) {
    if (bucket_allocator_ == nullptr) {
        return {};
    }
    for (const auto& replica : replicas) {
        if (!replica.is_dfs_replica() || !replica.is_processing()) {
            continue;
        }
        const auto& descriptor = replica.get_dfs_descriptor();
        if (!bucket_allocator_->MarkCommitted(key, descriptor)) {
            LOG(ERROR) << "key=" << key
                       << ", error=dfs_runtime_commit_failed, bucket_id="
                       << descriptor.shard_idx;
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
    }
    return {};
}

void DfsManager::FreeReplicas(const std::string& key,
                              std::span<const Replica> replicas) {
    if (!allocator_) {
        return;
    }
    for (const auto& replica : replicas) {
        if (!replica.is_dfs_replica()) {
            continue;
        }
        allocator_->Free(key, replica.get_dfs_descriptor());
    }
}

void DfsManager::TouchReplicas(const std::string& key,
                               std::span<const Replica::Descriptor> replicas) {
    if (!allocator_) {
        return;
    }
    for (const auto& replica : replicas) {
        if (replica.is_dfs_replica()) {
            allocator_->UpdateAccess(key, replica.get_dfs_descriptor());
        }
    }
}

void DfsManager::Touch(const std::string& key,
                       const DistributedFSDescriptor& desc) {
    if (allocator_) {
        allocator_->UpdateAccess(key, desc);
    }
}

DfsUsageSnapshot DfsManager::Usage() const {
    if (!allocator_ || !allocator_->IsInitialized()) {
        return {};
    }
    return {
        .enabled = true,
        .used_bytes = allocator_->GetUsedBytes(),
        .capacity_bytes = allocator_->GetTotalCapacity(),
        .file_count = allocator_->GetFileCount(),
    };
}

bool DfsManager::TryReclaimOnExhaustion(uint64_t observed_epoch) {
    if (bucket_allocator_ == nullptr || !allocator_->IsEvictionEnabled()) {
        return false;
    }
    ScopedWaiter waiter(bucket_recovery_waiters_);
    return ReclaimBuckets(observed_epoch);
}

bool DfsManager::ReclaimBuckets(std::optional<uint64_t> observed_epoch) {
    {
        std::unique_lock lock(recovery_mutex_);
        if (!observed_epoch && recovering_) return false;
        recovery_done_.wait(lock, [this] { return !recovering_; });
        if (observed_epoch &&
            reclaim_epoch_.load(std::memory_order_acquire) != *observed_epoch)
            return true;
        recovering_ = true;
    }

    // No recovery lock spans metadata callbacks, retry or physical unlink.
    struct Finish {
        DfsManager& manager;
        ~Finish() {
            {
                std::lock_guard lock(manager.recovery_mutex_);
                manager.recovering_ = false;
            }
            manager.recovery_done_.notify_all();
        }
    } finish{*this};
    if (!RunBucketEvictionInternal(observed_epoch.has_value())) return false;
    reclaim_epoch_.fetch_add(1, std::memory_order_release);
    return true;
}

tl::expected<int, ErrorCode> DfsManager::ShardView::GetShardCount() const {
    auto* allocator = manager_.shard_allocator_;
    if (!allocator || !allocator->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return allocator->GetShardCount();
}

tl::expected<int, ErrorCode> DfsManager::ShardView::ExpandShards(
    int target_count) {
    auto* allocator = manager_.shard_allocator_;
    if (!allocator || !allocator->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return allocator->ExpandShards(target_count);
}

void DfsManager::RunEviction() {
    if (!allocator_ || !host_.Valid() || !host_.decide_dfs ||
        !host_.tear_down) {
        return;
    }
    if (bucket_allocator_ != nullptr) {
        (void)ReclaimBuckets(std::nullopt);
        return;
    }
    RunShardEviction();
}

void DfsManager::RunShardEviction() {
    if (!shard_allocator_ || !host_.Valid()) {
        return;
    }

    const TenantId tenant_id = TenantId::Default();
    using CandidateIdentity = std::tuple<std::string, int, uint64_t>;
    std::set<CandidateIdentity> attempted;
    bool fallback = false;
    bool saw_deferred = false;

    while (true) {
        auto pending = shard_allocator_->PrepareEviction();
        if (pending.Empty()) {
            return;
        }

        const auto candidates = pending.Candidates();
        std::vector<bool> accepted(candidates.size(), false);
        std::vector<bool> considered(candidates.size(), false);
        bool saw_repeated_candidate = false;

        std::vector<size_t> candidate_indexes;
        candidate_indexes.reserve(candidates.size());
        for (size_t i = 0; i < candidates.size(); ++i) {
            const auto& candidate = candidates[i];
            if (!attempted
                     .emplace(candidate.key, candidate.shard_idx,
                              candidate.offset)
                     .second) {
                saw_repeated_candidate = true;
                continue;
            }
            considered[i] = true;
            candidate_indexes.push_back(i);
        }

        auto now = std::chrono::system_clock::now();
        // Allocator lock is already released before acquiring host read lock.
        const bool admitted = host_.with_state_read_lock([&] {
            metadata::Namespace* ns = host_.namespaces->Lookup(tenant_id);
            if (!ns) {
                for (const size_t i : candidate_indexes) {
                    accepted[i] = true;
                }
                return;
            }

            for (const size_t i : candidate_indexes) {
                const auto& candidate = candidates[i];
                auto guard = ns->objects.Write(candidate.key);
                if (!guard) {
                    accepted[i] = true;
                    continue;
                }

                auto& metadata = guard->metadata();
                const bool has_candidate =
                    metadata.HasReplica([&](const Replica& replica) {
                        return MatchesShardCandidate(
                            replica, candidate.shard_idx, candidate.offset);
                    });
                if (!has_candidate) {
                    accepted[i] = true;
                    continue;
                }

                const bool candidate_is_processing =
                    metadata.HasReplica([&](const Replica& replica) {
                        return MatchesShardCandidate(replica,
                                                     candidate.shard_idx,
                                                     candidate.offset) &&
                               replica.is_processing();
                    });
                if (candidate_is_processing || guard->state().is_processing ||
                    metadata.IsHardPinned() || !metadata.IsLeaseExpired(now)) {
                    accepted[i] = false;
                    continue;
                }

                const auto decision =
                    host_.decide_dfs(ns->View(*guard), now, fallback);
                if (decision != DfsEvictionDecision::kAccept) {
                    if (decision == DfsEvictionDecision::kDefer) {
                        saw_deferred = true;
                    }
                    accepted[i] = false;
                    continue;
                }

                accepted[i] = true;
                const size_t erased =
                    metadata.EraseReplicas([&](const Replica& replica) {
                        return MatchesShardCandidate(replica,
                                                     candidate.shard_idx,
                                                     candidate.offset) &&
                               !replica.is_processing();
                    });
                if (erased > 0 && !metadata.IsValid()) {
                    host_.tear_down(*ns, *guard);
                }
            }
        });

        shard_allocator_->ResolvePreparedEviction(std::move(pending), accepted);
        if (!admitted) {
            return;
        }

        // Protected allocations stay live; move them to MRU so colder
        // candidates behind them can be inspected on subsequent passes.
        for (size_t i = 0; i < candidates.size(); ++i) {
            if (considered[i] && !accepted[i]) {
                shard_allocator_->UpdateAccess(candidates[i].key,
                                               candidates[i].shard_idx,
                                               candidates[i].offset);
            }
        }

        if (saw_repeated_candidate) {
            if (fallback || !saw_deferred) {
                return;
            }
            fallback = true;
            attempted.clear();
        }
    }
}

bool DfsManager::RunBucketEvictionInternal(bool force_one) {
    if (bucket_allocator_ == nullptr || !host_.Valid()) {
        return false;
    }

    const size_t retried = bucket_allocator_->RetryFailedEvictions();
    bool evicted = retried > 0;
    if (force_one && retried > 0) {
        return evicted;
    }

    const TenantId tenant_id = TenantId::Default();
    std::unordered_set<int64_t> excluded;
    std::vector<int64_t> deferred_buckets;
    bool fallback = false;
    while (true) {
        auto pending = bucket_allocator_->PrepareEviction(force_one, excluded);
        if (pending.Empty()) {
            if (evicted || deferred_buckets.empty()) {
                return evicted;
            }
            for (const auto id : deferred_buckets) {
                excluded.erase(id);
            }
            deferred_buckets.clear();
            fallback = true;
            continue;
        }

        const auto& candidates = pending.Candidates();
        bool all_accepted = true;
        bool deferred = false;
        ImmutableBucketAllocator::EvictedBucket evicted_bucket;
        bool logical_committed = false;
        std::chrono::system_clock::time_point keep_until{};

        // Validate every member and commit logically under the host's state
        // read lock; physical unlink I/O runs strictly outside the lock below.
        const bool admitted = host_.with_state_read_lock([&] {
            metadata::Namespace* ns = host_.namespaces->Lookup(tenant_id);
            auto now = std::chrono::system_clock::now();
            if (ns != nullptr) {
                for (const auto& candidate : candidates) {
                    auto guard = ns->objects.Read(candidate.key);
                    if (!guard) {
                        continue;
                    }
                    const auto& metadata = guard->metadata();
                    if (!metadata.HasReplica([&](const Replica& replica) {
                            return MatchesCandidate(replica, candidate);
                        })) {
                        continue;
                    }

                    const bool processing =
                        metadata.HasReplica([&](const Replica& replica) {
                            return MatchesCandidate(replica, candidate) &&
                                   replica.is_processing();
                        });
                    if (processing || guard->state().is_processing ||
                        metadata.IsHardPinned() ||
                        !metadata.IsLeaseExpired(now)) {
                        all_accepted = false;
                        break;
                    }

                    const auto decision =
                        host_.decide_dfs(ns->View(*guard), now, fallback);
                    if (decision == DfsEvictionDecision::kDefer) {
                        deferred = true;
                        continue;
                    }
                    if (decision == DfsEvictionDecision::kReject) {
                        all_accepted = false;
                        break;
                    }
                }
            }

            if (all_accepted && !deferred) {
                auto logical = bucket_allocator_->CommitEvictionLogical(
                    std::move(pending));
                if (logical) {
                    evicted_bucket = std::move(*logical);
                    logical_committed = true;
                } else {
                    LOG(ERROR) << "DFS bucket eviction logical commit failed, "
                                  "error="
                               << logical.error();
                }
            }

            if (logical_committed && ns != nullptr) {
                for (const auto& candidate : candidates) {
                    auto guard = ns->objects.Write(candidate.key);
                    if (!guard) {
                        continue;
                    }
                    auto& metadata = guard->metadata();
                    const auto lease_deadline = metadata.EvictionDeadline();
                    const size_t erased =
                        metadata.EraseReplicas([&](const Replica& replica) {
                            return MatchesCandidate(replica, candidate);
                        });
                    if (erased > 0) {
                        keep_until = std::max(keep_until, lease_deadline);
                        if (!metadata.IsValid()) {
                            host_.tear_down(*ns, *guard);
                        }
                    }
                }
            }
        });

        if (!admitted) {
            bucket_allocator_->AbortEviction(std::move(pending));
            return evicted;
        }

        if (!logical_committed) {
            excluded.insert(pending.bucket_id());
            if (!fallback && all_accepted && deferred) {
                deferred_buckets.push_back(pending.bucket_id());
            }
            bucket_allocator_->AbortEviction(std::move(pending));
            continue;
        }

        if (keep_until > std::chrono::system_clock::now()) {
            VLOG(1) << "DFS bucket eviction deferred until a member's lease "
                       "runs out, bucket_id="
                    << evicted_bucket.bucket_id();
            bucket_allocator_->DeferDeletion(std::move(evicted_bucket),
                                             keep_until);
            continue;
        }

        auto deleted =
            bucket_allocator_->DeleteEvictedBucket(std::move(evicted_bucket));
        if (!deleted) {
            LOG(ERROR) << "DFS bucket data deletion failed; capacity remains "
                          "reserved for runtime retry, error="
                       << deleted.error();
            return evicted;
        }
        evicted = true;
        if (force_one) {
            return true;
        }
    }
}

void DfsManager::ThreadFunc() {
    while (true) {
        const auto interval = allocator_->GetEvictionCheckInterval();
        {
            std::unique_lock<std::mutex> lock(thread_mutex_);
            thread_cv_.wait_for(lock, interval, [this] { return !running_; });
            if (!running_) {
                return;
            }
        }
        RunEviction();
    }
}

void DfsManager::RunEvictionForTesting() { RunEviction(); }

}  // namespace mooncake
