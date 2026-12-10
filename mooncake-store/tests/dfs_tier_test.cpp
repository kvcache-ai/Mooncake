#include "storage/dfs_tier.h"

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "config/distributed_storage_config.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_driver.h"

namespace mooncake::test {
namespace {

struct ScopedTempDirectory {
    explicit ScopedTempDirectory(std::string prefix) {
        const auto stamp =
            std::chrono::steady_clock::now().time_since_epoch().count();
        path = std::filesystem::temp_directory_path() /
               (std::move(prefix) + "_" + std::to_string(stamp));
        std::filesystem::create_directories(path);
    }

    ~ScopedTempDirectory() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }

    std::filesystem::path path;
};

class FakeKvcsDriver final : public KvcsDriver {
   public:
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 1ULL << 20; }

    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        std::optional<std::promise<void>> entered_hook;
        std::optional<std::shared_future<void>> unblock_hook;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            entered_hook = std::move(on_stat_entered_);
            unblock_hook = unblock_stat_;
        }
        if (entered_hook.has_value()) {
            entered_hook->set_value();
        }
        if (unblock_hook.has_value()) {
            unblock_hook->wait();
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (next_stat_error_ != ErrorCode::OK) {
            return tl::make_unexpected(next_stat_error_);
        }
        return std::vector<KvcsMountpointStat>{{
            .index = 1,
            .id = "mp-1",
            .total_bytes = total_bytes_,
            .used_bytes = used_bytes_,
        }};
    }

    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        return KvcsIoResults(requests.size());
    }

    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        return KvcsIoResults(requests.size());
    }

    KvcsIoResults BatchDelete(
        std::span<const ObjectKey> logical_keys) override {
        std::lock_guard<std::mutex> lock(mutex_);
        deleted_keys_.insert(deleted_keys_.end(), logical_keys.begin(),
                             logical_keys.end());
        return KvcsIoResults(logical_keys.size());
    }

    void SetStats(uint64_t total_bytes, uint64_t used_bytes,
                  ErrorCode error = ErrorCode::OK) {
        std::lock_guard<std::mutex> lock(mutex_);
        total_bytes_ = total_bytes;
        used_bytes_ = used_bytes;
        next_stat_error_ = error;
    }

    void BlockNextStat(std::promise<void> entered,
                       std::shared_future<void> unblock) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_stat_entered_.emplace(std::move(entered));
        unblock_stat_.emplace(std::move(unblock));
    }

    std::vector<std::string> DeletedKeys() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return deleted_keys_;
    }

   private:
    mutable std::mutex mutex_;
    uint64_t total_bytes_{1000};
    uint64_t used_bytes_{0};
    ErrorCode next_stat_error_{ErrorCode::OK};
    std::optional<std::promise<void>> on_stat_entered_;
    std::optional<std::shared_future<void>> unblock_stat_;
    std::vector<std::string> deleted_keys_;
};

DistributedStorageConfig MakePosixConfig(const std::filesystem::path& root,
                                         std::string allocator_type) {
    DistributedStorageConfig config;
    config.fsdir = root.string();
    config.fs_adapter_type = "posix";
    config.allocator_type = std::move(allocator_type);
    config.shard_count = 2;
    config.shard_capacity = 1024 * 1024;
    config.bucket_capacity = 256 * 1024;
    config.max_bucket_count = 4;
    config.alignment = 4096;
    config.single_tenant = true;
    config.eviction_enabled = true;
    config.deferred_free_duration = std::chrono::seconds(0);
    return config;
}

TEST(DfsTierTest, DisabledDefaults) {
    DfsTier tier;
    EXPECT_EQ(tier.Mode(), DfsBackendMode::kDisabled);
    EXPECT_FALSE(tier.IsEnabled());
    EXPECT_FALSE(tier.IsKvcs());
    EXPECT_FALSE(tier.IsFilesystemDfs());
    EXPECT_FALSE(tier.IsAllocatable());
    EXPECT_FALSE(tier.ShouldRunMaintenance());

    auto alloc = tier.Allocate("k", 4096);
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);

    const auto usage = tier.Usage();
    EXPECT_FALSE(usage.enabled);
    EXPECT_EQ(usage.used_bytes, 0U);
    EXPECT_EQ(usage.capacity_bytes, 0U);
    EXPECT_EQ(usage.file_count, 0U);

    const auto pressure = tier.Pressure();
    EXPECT_FALSE(pressure.over_high_watermark);
    EXPECT_EQ(pressure.target_eviction_bytes, 0U);

    EXPECT_FALSE(tier.RefreshKvcsUsage().has_value());
    EXPECT_EQ(tier.GetShardCount().error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_EQ(tier.ExpandShards(4).error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_EQ(tier.DeleteKvcsObject("k").error(),
              ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST(DfsTierTest, InitValidationAndRecoveryFlags) {
    ScopedTempDirectory dir("dfs_tier_init_validation");

    DfsTier tier;
    // Disabled when neither dfs_enabled nor KVCS is requested.
    EXPECT_FALSE(
        tier.Init(MakePosixConfig(dir.path, "shard"), false, true).has_value());
    EXPECT_FALSE(tier.IsEnabled());

    // Invalid alignment triggers fatal_in_recovery when recovery is enabled.
    auto bad_cfg = MakePosixConfig(dir.path, "shard");
    bad_cfg.alignment = 0;
    auto bad_failure = tier.Init(bad_cfg, true, true);
    ASSERT_TRUE(bad_failure.has_value());
    EXPECT_TRUE(bad_failure->fatal_in_recovery);
    EXPECT_FALSE(tier.IsEnabled());

    // Multi-tenant is rejected.
    auto multi_tenant_cfg = MakePosixConfig(dir.path, "shard");
    multi_tenant_cfg.single_tenant = false;
    auto mt_failure = tier.Init(multi_tenant_cfg, true, true);
    ASSERT_TRUE(mt_failure.has_value());
    EXPECT_TRUE(mt_failure->fatal_in_recovery);
    EXPECT_FALSE(tier.IsEnabled());

    // Filesystem DFS cannot initialize in recovery mode.
    auto recovery_failure =
        tier.Init(MakePosixConfig(dir.path, "shard"), true, true);
    ASSERT_TRUE(recovery_failure.has_value());
    EXPECT_EQ(recovery_failure->error, ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(recovery_failure->fatal_in_recovery);
    EXPECT_FALSE(tier.IsEnabled());
}

TEST(DfsTierTest, KvcsAllocationPressureRefreshFailureAndDelete) {
    DfsTier tier;
    auto driver_owner = std::make_unique<FakeKvcsDriver>();
    auto* driver = driver_owner.get();
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/500);

    tier.ConfigureKvcsForTesting(
        std::make_unique<KvcsCapacityProvider>(1, "mp-1",
                                               std::move(driver_owner)),
        /*eviction_enabled=*/true, /*high_watermark=*/0.8,
        /*low_watermark=*/0.5, std::chrono::seconds(3));

    EXPECT_EQ(tier.Mode(), DfsBackendMode::kKvcs);
    EXPECT_TRUE(tier.IsEnabled());
    EXPECT_TRUE(tier.IsKvcs());
    EXPECT_FALSE(tier.IsFilesystemDfs());
    EXPECT_TRUE(tier.IsAllocatable());
    EXPECT_TRUE(tier.ShouldRunMaintenance());
    EXPECT_EQ(tier.MaintenanceInterval(), std::chrono::seconds(3));

    auto desc = tier.Allocate("kvcs-key", 1234);
    ASSERT_TRUE(desc.has_value());
    EXPECT_EQ(desc->object_size, 1234U);
    EXPECT_EQ(desc->aligned_size, 1234U);
    EXPECT_EQ(desc->shard_idx, -1);

    auto refreshed = tier.RefreshKvcsUsage();
    ASSERT_TRUE(refreshed.has_value());
    EXPECT_EQ(refreshed->used_bytes, 500U);
    EXPECT_FALSE(tier.Pressure().over_high_watermark);

    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/900);
    refreshed = tier.RefreshKvcsUsage();
    ASSERT_TRUE(refreshed.has_value());
    const auto pressure = tier.Pressure();
    EXPECT_TRUE(pressure.over_high_watermark);
    EXPECT_EQ(pressure.target_eviction_bytes, 400U);  // 900 - (1000 * 0.5)

    // Failed refresh must clear the cached snapshot so stale usage does not
    // drive watermark decisions.
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/900,
                     ErrorCode::INTERNAL_ERROR);
    EXPECT_FALSE(tier.RefreshKvcsUsage().has_value());
    const auto cleared_usage = tier.Usage();
    EXPECT_FALSE(cleared_usage.enabled);
    EXPECT_EQ(cleared_usage.used_bytes, 0U);
    EXPECT_FALSE(tier.Pressure().over_high_watermark);

    ASSERT_TRUE(tier.DeleteKvcsObject("kvcs-key").has_value());
    ASSERT_EQ(driver->DeletedKeys().size(), 1U);
    EXPECT_EQ(driver->DeletedKeys()[0], EncodeKvcsKey("kvcs-key"));
}

TEST(DfsTierTest, KvcsProviderIoDoesNotBlockUsageAllocateOrPressure) {
    DfsTier tier;
    auto driver_owner = std::make_unique<FakeKvcsDriver>();
    auto* driver = driver_owner.get();
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/900);

    tier.ConfigureKvcsForTesting(std::make_unique<KvcsCapacityProvider>(
                                     1, "mp-1", std::move(driver_owner)),
                                 /*eviction_enabled=*/true,
                                 /*high_watermark=*/0.8,
                                 /*low_watermark=*/0.5);
    ASSERT_TRUE(tier.RefreshKvcsUsage().has_value());

    std::promise<void> entered_promise;
    auto entered_future = entered_promise.get_future();
    std::promise<void> unblock_promise;
    auto unblock_future = unblock_promise.get_future().share();
    driver->BlockNextStat(std::move(entered_promise), unblock_future);

    auto refresh_future =
        std::async(std::launch::async, [&] { return tier.RefreshKvcsUsage(); });
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    // Usage(), Allocate(), and Pressure() must complete without waiting for the
    // blocked provider call inside RefreshKvcsUsage().
    const auto usage = tier.Usage();
    EXPECT_TRUE(usage.enabled);
    EXPECT_EQ(usage.used_bytes, 900U);
    EXPECT_TRUE(tier.Pressure().over_high_watermark);
    auto alloc = tier.Allocate("concurrent-key", 256);
    ASSERT_TRUE(alloc.has_value());
    EXPECT_EQ(alloc->shard_idx, -1);

    unblock_promise.set_value();
    auto refresh_result = refresh_future.get();
    EXPECT_TRUE(refresh_result.has_value());
}

TEST(DfsTierTest, PosixShardModeAllocateExpandUsageTouchAndEviction) {
    ScopedTempDirectory dir("dfs_tier_posix_shard");
    DfsTier tier;
    ASSERT_FALSE(
        tier.Init(MakePosixConfig(dir.path, "shard"), true, false).has_value());

    EXPECT_EQ(tier.Mode(), DfsBackendMode::kShard);
    EXPECT_TRUE(tier.IsEnabled());
    EXPECT_TRUE(tier.IsFilesystemDfs());
    EXPECT_TRUE(tier.IsShardMode());
    EXPECT_FALSE(tier.IsBucketMode());
    EXPECT_TRUE(tier.IsAllocatable());
    EXPECT_TRUE(tier.ShouldRunMaintenance());

    auto count = tier.GetShardCount();
    ASSERT_TRUE(count.has_value());
    EXPECT_EQ(*count, 2);

    auto expanded = tier.ExpandShards(3);
    ASSERT_TRUE(expanded.has_value());
    EXPECT_EQ(*expanded, 3);

    auto desc = tier.Allocate("shard-key", 4096);
    ASSERT_TRUE(desc.has_value());
    tier.Touch("shard-key", *desc);
    tier.TouchShard("shard-key", desc->shard_idx, desc->offset);

    const auto usage = tier.Usage();
    EXPECT_TRUE(usage.enabled);
    EXPECT_EQ(usage.file_count, 3U);
    EXPECT_GT(usage.capacity_bytes, 0U);
    EXPECT_GE(usage.used_bytes, 4096U);

    auto pending = tier.PrepareShardEviction();
    tier.ResolveShardEviction(
        std::move(pending),
        std::vector<bool>(pending.Candidates().size(), false));

    std::vector<Replica> replicas;
    replicas.emplace_back(*desc, ReplicaStatus::COMPLETE);
    tier.FreeReplicas("shard-key", replicas);
    // ShardAllocator drains expired pending_free entries on the next eviction
    // check or allocation once deferred_free_duration has elapsed.
    auto drained = tier.PrepareShardEviction();
    EXPECT_TRUE(drained.Empty());
    EXPECT_EQ(tier.Usage().used_bytes, 0U);
}

TEST(DfsTierTest, PosixBucketModeAllocateCommitUsageAndEviction) {
    ScopedTempDirectory dir("dfs_tier_posix_bucket");
    auto cfg = MakePosixConfig(dir.path, "bucket");
    cfg.bucket_capacity = 8192;
    DfsTier tier;
    ASSERT_FALSE(tier.Init(cfg, true, false).has_value());

    EXPECT_EQ(tier.Mode(), DfsBackendMode::kBucket);
    EXPECT_TRUE(tier.IsEnabled());
    EXPECT_TRUE(tier.IsFilesystemDfs());
    EXPECT_TRUE(tier.IsBucketMode());
    EXPECT_FALSE(tier.IsShardMode());
    EXPECT_TRUE(tier.IsAllocatable());
    EXPECT_EQ(tier.GetShardCount().error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);

    // Fill bucket 1 (8192 bytes) and spill into bucket 2 so bucket 1 seals.
    auto d1 = tier.Allocate("bucket-key-1", 4096);
    ASSERT_TRUE(d1.has_value());
    EXPECT_TRUE(tier.MarkCommitted("bucket-key-1", *d1));
    tier.Touch("bucket-key-1", *d1);

    auto d2 = tier.Allocate("bucket-key-2", 4096);
    ASSERT_TRUE(d2.has_value());
    EXPECT_TRUE(tier.MarkCommitted("bucket-key-2", *d2));

    auto d3 = tier.Allocate("bucket-key-3", 4096);
    ASSERT_TRUE(d3.has_value());
    EXPECT_TRUE(tier.MarkCommitted("bucket-key-3", *d3));

    const auto usage_before = tier.Usage();
    EXPECT_TRUE(usage_before.enabled);
    EXPECT_EQ(usage_before.file_count, 2U);
    EXPECT_GE(usage_before.used_bytes, 12288U);

    auto pending = tier.PrepareBucketEviction(/*force_one=*/true, {});
    ASSERT_FALSE(pending.Empty());
    tier.AbortBucketEviction(std::move(pending));

    auto evicted_pending = tier.PrepareBucketEviction(/*force_one=*/true, {});
    ASSERT_FALSE(evicted_pending.Empty());
    auto evicted_bucket =
        tier.CommitBucketEvictionLogical(std::move(evicted_pending));
    ASSERT_TRUE(evicted_bucket.has_value());
    ASSERT_TRUE(
        tier.DeleteEvictedBucket(std::move(*evicted_bucket)).has_value());

    const auto usage_after = tier.Usage();
    EXPECT_EQ(usage_after.file_count, 1U);
    EXPECT_LT(usage_after.used_bytes, usage_before.used_bytes);

    tier.Free("bucket-key-3", *d3);
}

}  // namespace
}  // namespace mooncake::test
