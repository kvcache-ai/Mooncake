#include "storage/dfs_tier.h"

#include <glog/logging.h>

#include <utility>

#include "config/distributed_storage_config.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"

namespace mooncake {

DfsTier::DfsTier() = default;
DfsTier::~DfsTier() = default;

void DfsTier::Reset() noexcept {
    mode_ = DfsBackendMode::kDisabled;
    kvcs_capacity_provider_.reset();
    kvcs_capacity_check_interval_ = std::chrono::seconds(5);
    kvcs_eviction_enabled_ = false;
    kvcs_eviction_high_watermark_ = 0.9;
    kvcs_eviction_low_watermark_ = 0.7;
    {
        std::lock_guard<std::mutex> lock(kvcs_usage_mutex_);
        kvcs_usage_ = {};
    }
    shard_allocator_ = nullptr;
    bucket_allocator_ = nullptr;
    allocator_.reset();
}

std::optional<DfsInitFailure> DfsTier::Init(
    const DistributedStorageConfig& config, bool dfs_enabled,
    bool recovery_enabled) {
    Reset();
    // KVCS is an object-storage backend and does not use the filesystem DFS
    // allocator, but it still enables the distributed-storage path.
    if (!dfs_enabled && !config.UsesKvcs()) {
        return std::nullopt;
    }

    if (!config.Validate()) {
        LOG(ERROR) << "Invalid distributed storage config: {"
                   << config.FormatStr() << "}";
        return DfsInitFailure{
            ErrorCode::INVALID_PARAMS,
            "Invalid distributed storage config in recovery mode",
            recovery_enabled};
    }
    if (!config.single_tenant) {
        LOG(ERROR) << "Currently, DFS backend is not supported in "
                      "multi-tenant mode";
        return DfsInitFailure{
            ErrorCode::INVALID_PARAMS,
            "Distributed storage recovery requires single-tenant mode",
            recovery_enabled};
    }

    if (config.UsesKvcs()) {
        mode_ = DfsBackendMode::kKvcs;
        auto target = LoadKvcsEfcTarget(config.object_storage_config_path);
        if (!target) {
            LOG(ERROR) << "Failed to load KVCS target capacity source";
            Reset();
            return DfsInitFailure{target.error(),
                                  "Failed to load KVCS target capacity source",
                                  false};
        }
        auto provider = CreateKvcsCapacityProvider(*target);
        if (!provider) {
            if (provider.error() == ErrorCode::NOT_SUPPORTED) {
                LOG(WARNING) << "KVCS SDK is unavailable; capacity refresh "
                                "is disabled";
                LOG(INFO) << "KVCS distributed object storage initialized "
                             "without DFS extent allocator, config={"
                          << config.FormatStr() << "}";
                return std::nullopt;
            }
            LOG(ERROR) << "Failed to create KVCS capacity provider: "
                       << toString(provider.error());
            Reset();
            return DfsInitFailure{provider.error(),
                                  "Failed to create KVCS capacity provider",
                                  false};
        }
        kvcs_capacity_provider_ = std::move(*provider);
        kvcs_capacity_check_interval_ = config.eviction_check_interval;
        kvcs_eviction_enabled_ = config.eviction_enabled;
        kvcs_eviction_high_watermark_ = config.eviction_high_watermark;
        kvcs_eviction_low_watermark_ = config.eviction_low_watermark;
        LOG(INFO) << "KVCS distributed object storage initialized without "
                     "DFS extent allocator, config={"
                  << config.FormatStr() << "}";
        return std::nullopt;
    }

    if (recovery_enabled) {
        LOG(ERROR) << "Filesystem DFS cannot be enabled with snapshot or oplog "
                      "recovery until allocator state restoration is supported";
        return DfsInitFailure{
            ErrorCode::DFS_SERVICE_UNAVAILABLE,
            "Filesystem DFS is incompatible with snapshot/oplog recovery",
            true};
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
        return DfsInitFailure{init_result.error(),
                              "Failed to initialize DFS allocator", false};
    }

    mode_ = (bucket_allocator_ != nullptr) ? DfsBackendMode::kBucket
                                           : DfsBackendMode::kShard;
    LOG(INFO) << "DFS allocator initialized, type="
              << ToString(allocator_->Type()) << ", config={"
              << config.FormatStr() << "}"
              << (shard_allocator_ != nullptr
                      ? ", ready_shard_count=" +
                            std::to_string(shard_allocator_->GetShardCount())
                      : "");
    return std::nullopt;
}

bool DfsTier::IsAllocatable() const {
    if (mode_ == DfsBackendMode::kKvcs) {
        return true;
    }
    return IsFilesystemDfs() && allocator_ && allocator_->IsInitialized();
}

tl::expected<DistributedFSDescriptor, ErrorCode> DfsTier::Allocate(
    const std::string& key, uint64_t size) {
    if (mode_ == DfsBackendMode::kKvcs) {
        DistributedFSDescriptor descriptor;
        descriptor.object_size = size;
        descriptor.aligned_size = size;
        descriptor.shard_idx = -1;
        return descriptor;
    }
    if (!IsFilesystemDfs() || !allocator_ || !allocator_->IsInitialized()) {
        LOG(ERROR) << "Failed to allocate DFS replica for key=" << key
                   << ", error=dfs_allocator_not_initialized";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return allocator_->Allocate(key, size);
}

bool DfsTier::MarkCommitted(const std::string& key,
                            const DistributedFSDescriptor& descriptor) {
    if (bucket_allocator_ == nullptr) {
        return true;
    }
    return bucket_allocator_->MarkCommitted(key, descriptor);
}

void DfsTier::Free(const std::string& key,
                   const DistributedFSDescriptor& descriptor) {
    if (allocator_) {
        allocator_->Free(key, descriptor);
    }
}

void DfsTier::FreeReplicas(const std::string& key,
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

void DfsTier::Touch(const std::string& key,
                    const DistributedFSDescriptor& descriptor) {
    if (allocator_) {
        allocator_->UpdateAccess(key, descriptor);
    }
}

void DfsTier::TouchShard(const std::string& key, int shard_idx,
                         uint64_t offset) {
    if (shard_allocator_) {
        shard_allocator_->UpdateAccess(key, shard_idx, offset);
    }
}

tl::expected<void, ErrorCode> DfsTier::DeleteKvcsObject(
    const std::string& key) {
    if (!kvcs_capacity_provider_) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return kvcs_capacity_provider_->DeleteObject(key);
}

DfsUsageSnapshot DfsTier::Usage() const {
    if (IsFilesystemDfs() && allocator_ && allocator_->IsInitialized()) {
        return {
            .enabled = true,
            .used_bytes = allocator_->GetUsedBytes(),
            .capacity_bytes = allocator_->GetTotalCapacity(),
            .file_count = allocator_->GetFileCount(),
        };
    }
    if (mode_ == DfsBackendMode::kKvcs && kvcs_capacity_provider_) {
        std::lock_guard<std::mutex> lock(kvcs_usage_mutex_);
        return kvcs_usage_;
    }
    return {};
}

std::optional<DfsUsageSnapshot> DfsTier::RefreshKvcsUsage() {
    if (!kvcs_capacity_provider_) {
        return std::nullopt;
    }
    // Never hold kvcs_usage_mutex_ across provider I/O.
    auto capacity = kvcs_capacity_provider_->GetCapacity();
    if (capacity) {
        {
            std::lock_guard<std::mutex> lock(kvcs_usage_mutex_);
            kvcs_usage_ = *capacity;
        }
        return *capacity;
    }
    {
        // Do not let a stale success drive a later watermark decision.
        std::lock_guard<std::mutex> lock(kvcs_usage_mutex_);
        kvcs_usage_ = {};
    }
    VLOG(1) << "KVCS DFS capacity is unknown: " << toString(capacity.error());
    return std::nullopt;
}

DfsPressure DfsTier::ComputeKvcsPressure(const DfsUsageSnapshot& usage) const {
    if (mode_ != DfsBackendMode::kKvcs || !kvcs_capacity_provider_ ||
        !kvcs_eviction_enabled_ || !usage.enabled ||
        usage.capacity_bytes == 0) {
        return {.over_high_watermark = false,
                .target_eviction_bytes = 0,
                .usage = usage};
    }
    const long double high_bytes =
        static_cast<long double>(usage.capacity_bytes) *
        kvcs_eviction_high_watermark_;
    if (static_cast<long double>(usage.used_bytes) <= high_bytes) {
        return {.over_high_watermark = false,
                .target_eviction_bytes = 0,
                .usage = usage};
    }
    const uint64_t low_bytes =
        static_cast<uint64_t>(static_cast<long double>(usage.capacity_bytes) *
                              kvcs_eviction_low_watermark_);
    const uint64_t target_bytes =
        usage.used_bytes > low_bytes ? usage.used_bytes - low_bytes : 0;
    return {.over_high_watermark = target_bytes > 0,
            .target_eviction_bytes = target_bytes,
            .usage = usage};
}

DfsPressure DfsTier::Pressure() const { return ComputeKvcsPressure(Usage()); }

bool DfsTier::IsEvictionEnabled() const {
    if (mode_ == DfsBackendMode::kKvcs && kvcs_capacity_provider_) {
        return kvcs_eviction_enabled_;
    }
    return allocator_ && allocator_->IsEvictionEnabled();
}

bool DfsTier::ShouldRunMaintenance() const {
    return (allocator_ && allocator_->IsEvictionEnabled()) ||
           kvcs_capacity_provider_ != nullptr;
}

std::chrono::seconds DfsTier::MaintenanceInterval() const {
    if (kvcs_capacity_provider_) {
        return kvcs_capacity_check_interval_;
    }
    if (allocator_) {
        return allocator_->GetEvictionCheckInterval();
    }
    return kvcs_capacity_check_interval_;
}

tl::expected<int, ErrorCode> DfsTier::GetShardCount() const {
    if (!shard_allocator_ || !shard_allocator_->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return shard_allocator_->GetShardCount();
}

tl::expected<int, ErrorCode> DfsTier::ExpandShards(int target_count) {
    if (!shard_allocator_ || !shard_allocator_->IsInitialized()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return shard_allocator_->ExpandShards(target_count);
}

ShardAllocator::PendingEviction DfsTier::PrepareShardEviction() {
    if (!shard_allocator_) {
        return ShardAllocator::PendingEviction();
    }
    return shard_allocator_->PrepareEviction();
}

void DfsTier::ResolveShardEviction(ShardAllocator::PendingEviction&& pending,
                                   const std::vector<bool>& accepted) {
    if (shard_allocator_) {
        shard_allocator_->ResolvePreparedEviction(std::move(pending), accepted);
    }
}

size_t DfsTier::RetryFailedBucketEvictions() {
    if (!bucket_allocator_) {
        return 0;
    }
    return bucket_allocator_->RetryFailedEvictions();
}

ImmutableBucketAllocator::PendingEviction DfsTier::PrepareBucketEviction(
    bool force_one, const std::unordered_set<int64_t>& excluded) {
    if (!bucket_allocator_) {
        return ImmutableBucketAllocator::PendingEviction();
    }
    return bucket_allocator_->PrepareEviction(force_one, excluded);
}

tl::expected<ImmutableBucketAllocator::EvictedBucket, ErrorCode>
DfsTier::CommitBucketEvictionLogical(
    ImmutableBucketAllocator::PendingEviction&& pending) {
    if (!bucket_allocator_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return bucket_allocator_->CommitEvictionLogical(std::move(pending));
}

void DfsTier::AbortBucketEviction(
    ImmutableBucketAllocator::PendingEviction&& pending) {
    if (bucket_allocator_) {
        bucket_allocator_->AbortEviction(std::move(pending));
    }
}

void DfsTier::DeferBucketDeletion(
    ImmutableBucketAllocator::EvictedBucket&& bucket,
    std::chrono::system_clock::time_point not_before) {
    if (bucket_allocator_) {
        bucket_allocator_->DeferDeletion(std::move(bucket), not_before);
    }
}

tl::expected<void, ErrorCode> DfsTier::DeleteEvictedBucket(
    ImmutableBucketAllocator::EvictedBucket&& bucket) {
    if (!bucket_allocator_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return bucket_allocator_->DeleteEvictedBucket(std::move(bucket));
}

void DfsTier::ConfigureKvcsForTesting(
    std::unique_ptr<KvcsCapacityProvider> provider, bool eviction_enabled,
    double high_watermark, double low_watermark,
    std::chrono::seconds check_interval) {
    Reset();
    mode_ = DfsBackendMode::kKvcs;
    kvcs_capacity_provider_ = std::move(provider);
    kvcs_eviction_enabled_ = eviction_enabled;
    kvcs_eviction_high_watermark_ = high_watermark;
    kvcs_eviction_low_watermark_ = low_watermark;
    kvcs_capacity_check_interval_ = check_interval;
}

void DfsTier::EnableFilesystemModeForTesting() {
    Reset();
    mode_ = DfsBackendMode::kShard;
}

}  // namespace mooncake
