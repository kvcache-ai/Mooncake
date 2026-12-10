#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <unordered_set>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "replica.h"
#include "segment/usage.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "storage/distributed/immutable_bucket_allocator.h"
#include "storage/distributed/shard_allocator.h"
#include "types.h"

namespace mooncake {

struct DistributedStorageConfig;
class KvcsCapacityProvider;

enum class DfsBackendMode {
    kDisabled = 0,
    kKvcs,
    kShard,
    kBucket,
};

struct DfsPressure {
    bool over_high_watermark{false};
    uint64_t target_eviction_bytes{0};
    DfsUsageSnapshot usage;
};

struct DfsInitFailure {
    ErrorCode error{ErrorCode::INVALID_PARAMS};
    std::string message;
    bool fatal_in_recovery{false};
};

// Tier 5 storage component owning distributed filesystem allocators (shard /
// immutable-bucket) and KVCS object-storage capacity state. Holds zero
// background threads and never calls back into MasterService or ObjectStore.
class DfsTier final {
   public:
    DfsTier();
    ~DfsTier();

    DfsTier(const DfsTier&) = delete;
    DfsTier& operator=(const DfsTier&) = delete;

    std::optional<DfsInitFailure> Init(const DistributedStorageConfig& config,
                                       bool dfs_enabled, bool recovery_enabled);

    DfsBackendMode Mode() const noexcept { return mode_; }
    bool IsEnabled() const noexcept {
        return mode_ != DfsBackendMode::kDisabled;
    }
    bool IsKvcs() const noexcept { return mode_ == DfsBackendMode::kKvcs; }
    bool IsFilesystemDfs() const noexcept {
        return mode_ == DfsBackendMode::kShard ||
               mode_ == DfsBackendMode::kBucket;
    }
    bool IsShardMode() const noexcept {
        return mode_ == DfsBackendMode::kShard && shard_allocator_ != nullptr;
    }
    bool IsBucketMode() const noexcept {
        return mode_ == DfsBackendMode::kBucket && bucket_allocator_ != nullptr;
    }
    bool IsAllocatable() const;
    bool HasKvcsCapacityProvider() const noexcept {
        return kvcs_capacity_provider_ != nullptr;
    }

    // Space allocation, commit, release, and recency updates.
    tl::expected<DistributedFSDescriptor, ErrorCode> Allocate(
        const std::string& key, uint64_t size);
    bool MarkCommitted(const std::string& key,
                       const DistributedFSDescriptor& descriptor);
    void Free(const std::string& key,
              const DistributedFSDescriptor& descriptor);
    void FreeReplicas(const std::string& key,
                      std::span<const Replica> replicas);
    void Touch(const std::string& key,
               const DistributedFSDescriptor& descriptor);
    void TouchShard(const std::string& key, int shard_idx, uint64_t offset);
    tl::expected<void, ErrorCode> DeleteKvcsObject(const std::string& key);

    // Capacity snapshot & watermark pressure signals.
    DfsUsageSnapshot Usage() const;
    // Executes provider I/O outside kvcs_usage_mutex_; on failure resets the
    // cached snapshot so stale usage cannot drive a watermark decision.
    std::optional<DfsUsageSnapshot> RefreshKvcsUsage();
    DfsPressure ComputeKvcsPressure(const DfsUsageSnapshot& usage) const;
    DfsPressure Pressure() const;

    bool IsEvictionEnabled() const;
    bool ShouldRunMaintenance() const;
    std::chrono::seconds MaintenanceInterval() const;

    // Filesystem shard primitives.
    tl::expected<int, ErrorCode> GetShardCount() const;
    tl::expected<int, ErrorCode> ExpandShards(int target_count);
    ShardAllocator::PendingEviction PrepareShardEviction();
    void ResolveShardEviction(ShardAllocator::PendingEviction&& pending,
                              const std::vector<bool>& accepted);

    // Filesystem immutable-bucket primitives.
    size_t RetryFailedBucketEvictions();
    ImmutableBucketAllocator::PendingEviction PrepareBucketEviction(
        bool force_one, const std::unordered_set<int64_t>& excluded);
    tl::expected<ImmutableBucketAllocator::EvictedBucket, ErrorCode>
    CommitBucketEvictionLogical(
        ImmutableBucketAllocator::PendingEviction&& pending);
    void AbortBucketEviction(
        ImmutableBucketAllocator::PendingEviction&& pending);
    void DeferBucketDeletion(ImmutableBucketAllocator::EvictedBucket&& bucket,
                             std::chrono::system_clock::time_point not_before);
    tl::expected<void, ErrorCode> DeleteEvictedBucket(
        ImmutableBucketAllocator::EvictedBucket&& bucket);

    // Test-only helpers.
    void ConfigureKvcsForTesting(
        std::unique_ptr<KvcsCapacityProvider> provider, bool eviction_enabled,
        double high_watermark, double low_watermark,
        std::chrono::seconds check_interval = std::chrono::seconds(5));
    void EnableFilesystemModeForTesting();
    const DfsAllocatorInterface* AllocatorForTesting() const noexcept {
        return allocator_.get();
    }

   private:
    void Reset() noexcept;

    DfsBackendMode mode_{DfsBackendMode::kDisabled};
    std::unique_ptr<KvcsCapacityProvider> kvcs_capacity_provider_;
    std::chrono::seconds kvcs_capacity_check_interval_{5};
    bool kvcs_eviction_enabled_{false};
    double kvcs_eviction_high_watermark_{0.9};
    double kvcs_eviction_low_watermark_{0.7};
    // Tier 5 leaf lock protecting kvcs_usage_ only; never held across I/O.
    mutable std::mutex kvcs_usage_mutex_;
    DfsUsageSnapshot kvcs_usage_;
    std::unique_ptr<DfsAllocatorInterface> allocator_;
    ShardAllocator* shard_allocator_{nullptr};
    ImmutableBucketAllocator* bucket_allocator_{nullptr};
};

}  // namespace mooncake
