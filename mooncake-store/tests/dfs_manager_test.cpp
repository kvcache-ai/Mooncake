#include "storage/dfs_manager.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "config/distributed_storage_config.h"
#include "metadata/namespace_table.h"
#include "metadata/object_view.h"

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

struct LocalEvictionHarness {
    LocalEvictionHarness()
        : namespaces([](const TenantId& id) {
              return std::make_unique<metadata::Namespace>(id);
          }) {}

    StorageEvictionHost Host() {
        return StorageEvictionHost{
            .namespaces = &namespaces,
            .decide_dfs =
                [this](const metadata::ObjectView& object,
                       std::chrono::system_clock::time_point, bool fallback) {
                    const std::string& key = object.key();
                    if (external_evict.contains(key) ||
                        kind_protected.contains(key)) {
                        return DfsEvictionDecision::kReject;
                    }
                    if (deferred.contains(key) &&
                        (ignore_fallback_defer || !fallback)) {
                        return DfsEvictionDecision::kDefer;
                    }
                    return DfsEvictionDecision::kAccept;
                },
            .tear_down =
                [this](metadata::Namespace& ns, const route::WriteGuard& hold) {
                    (void)ns;
                    {
                        std::lock_guard<std::mutex> lock(teardown_mutex);
                        torndown_keys.push_back(hold.key());
                    }
                    hold.TearDown();
                },
            .admits_workers =
                [this] { return admitted.load(std::memory_order_acquire); },
            .with_state_read_lock =
                [this](const std::function<void()>& fn) {
                    std::shared_lock<std::shared_mutex> lock(state_mutex);
                    if (!admitted.load(std::memory_order_acquire)) {
                        return false;
                    }
                    if (on_enter_read_lock) {
                        on_enter_read_lock();
                    }
                    fn();
                    if (on_exit_read_lock) {
                        on_exit_read_lock();
                    }
                    return true;
                },
        };
    }

    metadata::Namespace& DefaultNs() {
        return namespaces.GetOrCreate(TenantId::Default());
    }

    void PublishDfsObject(const std::string& key,
                          const DistributedFSDescriptor& desc,
                          ReplicaStatus status = ReplicaStatus::COMPLETE,
                          bool hard_pin = false) {
        auto& ns = DefaultNs();
        auto guard = ns.objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.emplace_back(desc, status);
        const auto started =
            std::chrono::system_clock::now() - std::chrono::seconds(10);
        (void)guard.Publish(/*part_count=*/1, "", ObjectDataType::UNKNOWN,
                            hard_pin, std::nullopt);
        ASSERT_TRUE(guard.metadata()
                        .BeginWrite(/*index=*/0, desc.object_size,
                                    std::move(replicas), client_id, "", started)
                        .has_value());
    }

    bool Exists(const std::string& key) {
        auto* ns = namespaces.Lookup(TenantId::Default());
        if (!ns) {
            return false;
        }
        return ns->objects.Read(key).has_value();
    }

    std::vector<std::string> TornDownKeys() const {
        std::lock_guard<std::mutex> lock(teardown_mutex);
        return torndown_keys;
    }

    UUID client_id{generate_uuid()};
    metadata::NamespaceTable namespaces;
    std::set<std::string> external_evict;
    std::set<std::string> kind_protected;
    std::set<std::string> deferred;
    bool ignore_fallback_defer{false};
    mutable std::shared_mutex state_mutex;
    std::atomic<bool> admitted{true};
    std::function<void()> on_enter_read_lock;
    std::function<void()> on_exit_read_lock;
    mutable std::mutex teardown_mutex;
    std::vector<std::string> torndown_keys;
};

TEST(DfsManagerTest, DisabledDefaults) {
    DfsManager manager;
    EXPECT_FALSE(manager.IsEnabled());
    EXPECT_FALSE(manager.UsesImmutableBuckets());
    EXPECT_EQ(manager.BucketRecoveryWaitersForTesting(), 0U);

    auto alloc = manager.Allocate("k", 4096);
    ASSERT_FALSE(alloc.has_value());
    EXPECT_EQ(alloc.error().code, ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_FALSE(alloc.error().exhaustion_epoch.has_value());

    const auto usage = manager.Usage();
    EXPECT_FALSE(usage.enabled);
    EXPECT_EQ(usage.used_bytes, 0U);
    EXPECT_EQ(usage.capacity_bytes, 0U);
    EXPECT_EQ(usage.file_count, 0U);

    EXPECT_FALSE(manager.TryReclaimOnExhaustion(0));
    EXPECT_EQ(manager.GetShardCount().error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_EQ(manager.ExpandShards(4).error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_TRUE(manager.CommitPendingReplicas("k", {}).has_value());
    manager.Start();
    manager.Stop();
}

TEST(DfsManagerTest, InitRejectsInvalidHostOrKvcsConfig) {
    ScopedTempDirectory dir("dfs_manager_init_reject");
    DfsManager manager;

    // Missing host hooks must fail cleanly.
    EXPECT_EQ(manager.Init(MakePosixConfig(dir.path, "shard"), {}).error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(manager.IsEnabled());

    LocalEvictionHarness harness;
    auto kvcs_cfg = MakePosixConfig(dir.path, "shard");
    kvcs_cfg.fs_adapter_type = "kvcs-lowlevel";
    EXPECT_EQ(manager.Init(kvcs_cfg, harness.Host()).error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(manager.IsEnabled());
}

TEST(DfsManagerTest,
     PosixShardModeAllocateExpandTouchUsageAndClosedLoopEviction) {
    ScopedTempDirectory dir("dfs_manager_posix_shard");
    LocalEvictionHarness harness;
    DfsManager manager;
    auto cfg = MakePosixConfig(dir.path, "shard");
    cfg.shard_count = 1;
    cfg.shard_capacity = 49152;
    cfg.eviction_high_watermark = 0.6;
    cfg.eviction_low_watermark = 0.4;
    ASSERT_TRUE(manager.Init(cfg, harness.Host()).has_value());

    EXPECT_TRUE(manager.IsEnabled());
    EXPECT_FALSE(manager.UsesImmutableBuckets());
    ASSERT_EQ(manager.GetShardCount().value_or(-1), 1);

    auto d_normal = manager.Allocate("shard-normal", 8192);
    auto d_protected = manager.Allocate("shard-protected", 8192);
    auto d_external = manager.Allocate("shard-external", 8192);
    auto d_deferred = manager.Allocate("shard-deferred", 8192);
    auto d_pinned = manager.Allocate("shard-pinned", 8192);
    ASSERT_TRUE(d_normal && d_protected && d_external && d_deferred &&
                d_pinned);

    harness.PublishDfsObject("shard-normal", *d_normal);
    harness.PublishDfsObject("shard-protected", *d_protected);
    harness.PublishDfsObject("shard-external", *d_external);
    harness.PublishDfsObject("shard-deferred", *d_deferred);
    harness.PublishDfsObject("shard-pinned", *d_pinned, ReplicaStatus::COMPLETE,
                             /*hard_pin=*/true);

    harness.kind_protected.insert("shard-protected");
    harness.external_evict.insert("shard-external");
    harness.deferred.insert("shard-deferred");

    manager.Touch("shard-normal", *d_normal);
    std::vector<Replica::Descriptor> touch_descs;
    touch_descs.push_back(
        Replica(*d_protected, ReplicaStatus::COMPLETE).get_descriptor());
    manager.TouchReplicas("shard-protected", touch_descs);
    manager.Touch("shard-external", *d_external);
    manager.Touch("shard-deferred", *d_deferred);
    manager.Touch("shard-pinned", *d_pinned);

    const auto usage_before = manager.Usage();
    EXPECT_TRUE(usage_before.enabled);
    EXPECT_EQ(usage_before.file_count, 1U);
    EXPECT_GE(usage_before.used_bytes, 5 * 8192U);

    // When admission is closed, eviction must resolve all pending candidates as
    // rejected without erasing any object.
    harness.admitted.store(false, std::memory_order_release);
    manager.RunEvictionForTesting();
    EXPECT_TRUE(harness.Exists("shard-normal"));
    EXPECT_TRUE(harness.Exists("shard-deferred"));

    // Open admission and run closed-loop eviction: normal and fallback-deferred
    // keys go (triggering tear_down), while protected, managed-weight, and
    // hard-pinned objects survive.
    harness.admitted.store(true, std::memory_order_release);
    manager.RunEvictionForTesting();

    EXPECT_FALSE(harness.Exists("shard-normal"));
    EXPECT_FALSE(harness.Exists("shard-deferred"));
    EXPECT_TRUE(harness.Exists("shard-protected"));
    EXPECT_TRUE(harness.Exists("shard-external"));
    EXPECT_TRUE(harness.Exists("shard-pinned"));

    const auto torndown = harness.TornDownKeys();
    EXPECT_NE(std::find(torndown.begin(), torndown.end(), "shard-normal"),
              torndown.end());
    EXPECT_NE(std::find(torndown.begin(), torndown.end(), "shard-deferred"),
              torndown.end());
    EXPECT_EQ(manager.Usage().used_bytes, 3 * 8192U);
    ASSERT_EQ(manager.ExpandShards(2).value_or(-1), 2);
    EXPECT_EQ(manager.Usage().file_count, 2U);

    std::vector<Replica> free_pinned;
    free_pinned.emplace_back(*d_pinned, ReplicaStatus::COMPLETE);
    manager.FreeReplicas("shard-pinned", free_pinned);
}

TEST(DfsManagerTest, PosixBucketModeCommitPolicyAndUnlinkOutsideReadLock) {
    ScopedTempDirectory dir("dfs_manager_posix_bucket");
    LocalEvictionHarness harness;
    auto cfg = MakePosixConfig(dir.path, "bucket");
    cfg.bucket_capacity = 8192;
    cfg.max_bucket_count = 4;
    cfg.eviction_high_watermark = 0.55;
    cfg.eviction_low_watermark = 0.4;

    DfsManager manager;
    ASSERT_TRUE(manager.Init(cfg, harness.Host()).has_value());

    EXPECT_TRUE(manager.IsEnabled());
    EXPECT_TRUE(manager.UsesImmutableBuckets());
    EXPECT_EQ(manager.GetShardCount().error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    EXPECT_EQ(manager.ExpandShards(4).error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);

    // Bucket 1: managed-weight member + normal member -> whole bucket rejected.
    auto b1_a = manager.Allocate("b1-managed", 4096);
    auto b1_b = manager.Allocate("b1-peer", 4096);
    ASSERT_TRUE(b1_a && b1_b);
    std::vector<Replica> b1_a_reps;
    b1_a_reps.emplace_back(*b1_a, ReplicaStatus::PROCESSING);
    std::vector<Replica> b1_b_reps;
    b1_b_reps.emplace_back(*b1_b, ReplicaStatus::PROCESSING);
    ASSERT_TRUE(manager.CommitPendingReplicas("b1-managed", b1_a_reps));
    ASSERT_TRUE(manager.CommitPendingReplicas("b1-peer", b1_b_reps));
    harness.PublishDfsObject("b1-managed", *b1_a);
    harness.PublishDfsObject("b1-peer", *b1_b);
    harness.external_evict.insert("b1-managed");

    // Bucket 2: deferred member + normal member -> accepted on fallback pass.
    auto b2_a = manager.Allocate("b2-deferred", 4096);
    auto b2_b = manager.Allocate("b2-peer", 4096);
    ASSERT_TRUE(b2_a && b2_b);
    std::vector<Replica> b2_a_reps;
    b2_a_reps.emplace_back(*b2_a, ReplicaStatus::PROCESSING);
    std::vector<Replica> b2_b_reps;
    b2_b_reps.emplace_back(*b2_b, ReplicaStatus::PROCESSING);
    ASSERT_TRUE(manager.CommitPendingReplicas("b2-deferred", b2_a_reps));
    ASSERT_TRUE(manager.CommitPendingReplicas("b2-peer", b2_b_reps));
    harness.PublishDfsObject("b2-deferred", *b2_a);
    harness.PublishDfsObject("b2-peer", *b2_b);
    harness.deferred.insert("b2-deferred");

    // Bucket 3 stays active so buckets 1 and 2 are sealed/frozen.
    auto b3_a = manager.Allocate("b3-active", 4096);
    ASSERT_TRUE(b3_a);
    std::vector<Replica> b3_reps;
    b3_reps.emplace_back(*b3_a, ReplicaStatus::PROCESSING);
    ASSERT_TRUE(manager.CommitPendingReplicas("b3-active", b3_reps));
    harness.PublishDfsObject("b3-active", *b3_a);

    const auto usage_before = manager.Usage();
    EXPECT_EQ(usage_before.file_count, 3U);

    // Physical unlink I/O must happen strictly outside with_state_read_lock, so
    // even at exit from fn() (while state_mutex is still held) all 3 bucket
    // files still exist on disk.
    size_t min_files_seen_on_exit = 99;
    bool bucket2_file_present_on_exit = true;
    harness.on_exit_read_lock = [&] {
        min_files_seen_on_exit = std::min<size_t>(min_files_seen_on_exit,
                                                  manager.Usage().file_count);
        bucket2_file_present_on_exit &=
            std::filesystem::exists(b2_a->file_path);
    };

    manager.RunEvictionForTesting();
    harness.on_exit_read_lock = nullptr;

    EXPECT_EQ(min_files_seen_on_exit, 3U);
    EXPECT_TRUE(bucket2_file_present_on_exit);
    EXPECT_TRUE(harness.Exists("b1-managed"));
    EXPECT_TRUE(harness.Exists("b1-peer"));
    EXPECT_FALSE(harness.Exists("b2-deferred"));
    EXPECT_FALSE(harness.Exists("b2-peer"));
    EXPECT_TRUE(harness.Exists("b3-active"));
    EXPECT_EQ(manager.Usage().file_count, 2U);
    EXPECT_FALSE(std::filesystem::exists(b2_a->file_path));
}

TEST(DfsManagerTest,
     BackgroundBucketEvictionAdvancesEpochAndHandlesAlwaysDeferredPolicy) {
    ScopedTempDirectory dir("dfs_manager_bg_epoch");
    LocalEvictionHarness harness;
    auto cfg = MakePosixConfig(dir.path, "bucket");
    cfg.bucket_capacity = 8192;
    cfg.max_bucket_count = 3;
    cfg.eviction_high_watermark = 0.8;
    cfg.eviction_low_watermark = 0.7;

    DfsManager manager;
    ASSERT_TRUE(manager.Init(cfg, harness.Host()).has_value());

    // Fill 3 buckets (1 active, 2 sealed/frozen -> used ratio 100% > 0.6).
    for (const char* key : {"k1", "k2", "k3"}) {
        auto d = manager.Allocate(key, 8192);
        ASSERT_TRUE(d);
        std::vector<Replica> reps;
        reps.emplace_back(*d, ReplicaStatus::PROCESSING);
        ASSERT_TRUE(manager.CommitPendingReplicas(key, reps));
        harness.PublishDfsObject(key, *d);
    }

    // Defer k1 even if fallback=true; background eviction must still terminate
    // cleanly without an infinite loop and reclaim k2 via fallback.
    harness.deferred.insert("k1");
    harness.ignore_fallback_defer = true;

    auto overflow = manager.Allocate("overflow", 4096);
    ASSERT_FALSE(overflow.has_value());
    EXPECT_EQ(overflow.error().code, ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(overflow.error().exhaustion_epoch.has_value());
    const uint64_t exhaustion_epoch = *overflow.error().exhaustion_epoch;

    // Simulate background eviction reclaiming a bucket after writer saw epoch.
    manager.RunEvictionForTesting();
    EXPECT_EQ(manager.Usage().file_count, 2U);
    EXPECT_TRUE(harness.Exists("k1"));
    EXPECT_FALSE(harness.Exists("k2"));
    EXPECT_TRUE(harness.Exists("k3"));

    // Because background eviction incremented reclaim_epoch_, TryReclaim on the
    // stale epoch must return true without force-evicting a second bucket.
    EXPECT_TRUE(manager.TryReclaimOnExhaustion(exhaustion_epoch));
    EXPECT_EQ(manager.Usage().file_count, 2U);
    EXPECT_TRUE(harness.Exists("k1"));
    EXPECT_TRUE(harness.Exists("k3"));
}

TEST(DfsManagerTest, BucketExhaustionEpochSingleflightsReclaimAcrossWriters) {
    ScopedTempDirectory dir("dfs_manager_singleflight");
    LocalEvictionHarness harness;
    auto cfg = MakePosixConfig(dir.path, "bucket");
    cfg.bucket_capacity = 8192;
    cfg.max_bucket_count = 2;

    DfsManager manager;
    ASSERT_TRUE(manager.Init(cfg, harness.Host()).has_value());

    // Fill bucket 1 (2 * 4096) and bucket 2 (1 * 8192) so pool is exhausted.
    auto f1 = manager.Allocate("fill-1", 4096);
    auto f2 = manager.Allocate("fill-2", 4096);
    auto f3 = manager.Allocate("fill-3", 8192);
    ASSERT_TRUE(f1 && f2 && f3);
    for (const auto& [k, d] :
         std::vector<std::pair<std::string, DistributedFSDescriptor>>{
             {"fill-1", *f1}, {"fill-2", *f2}, {"fill-3", *f3}}) {
        std::vector<Replica> reps;
        reps.emplace_back(d, ReplicaStatus::PROCESSING);
        ASSERT_TRUE(manager.CommitPendingReplicas(k, reps));
        harness.PublishDfsObject(k, d);
    }

    auto overflow = manager.Allocate("overflow", 4096);
    ASSERT_FALSE(overflow.has_value());
    EXPECT_EQ(overflow.error().code, ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(overflow.error().exhaustion_epoch.has_value());
    const uint64_t exhaustion_epoch = *overflow.error().exhaustion_epoch;

    // Gate eviction inside the first writer's with_state_read_lock so all 4
    // concurrent writers enter TryReclaimOnExhaustion with the same epoch.
    std::promise<void> first_entered_promise;
    auto first_entered = first_entered_promise.get_future();
    std::promise<void> release_promise;
    auto release_future = release_promise.get_future().share();
    std::atomic<bool> gated{false};
    harness.on_enter_read_lock = [&] {
        bool expected = false;
        if (gated.compare_exchange_strong(expected, true)) {
            first_entered_promise.set_value();
            release_future.wait();
        }
    };

    constexpr size_t kWriters = 4;
    std::barrier barrier(kWriters + 1);
    std::vector<bool> outcomes(kWriters, false);
    std::vector<std::thread> writers;
    writers.reserve(kWriters);
    for (size_t i = 0; i < kWriters; ++i) {
        writers.emplace_back([&, i] {
            barrier.arrive_and_wait();
            outcomes[i] = manager.TryReclaimOnExhaustion(exhaustion_epoch);
        });
    }

    barrier.arrive_and_wait();
    ASSERT_EQ(first_entered.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    // Wait until all 4 threads have entered TryReclaimOnExhaustion().
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (manager.BucketRecoveryWaitersForTesting() < kWriters &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(manager.BucketRecoveryWaitersForTesting(), kWriters);

    release_promise.set_value();
    for (auto& writer : writers) {
        writer.join();
    }
    harness.on_enter_read_lock = nullptr;

    for (bool ok : outcomes) {
        EXPECT_TRUE(ok);
    }
    // Single-flight evicted only bucket 1 (fill-1 & fill-2), leaving bucket 2
    // untouched.
    EXPECT_FALSE(harness.Exists("fill-1"));
    EXPECT_FALSE(harness.Exists("fill-2"));
    EXPECT_TRUE(harness.Exists("fill-3"));
    EXPECT_EQ(manager.Usage().file_count, 1U);

    // Subsequent allocation in the freed bucket succeeds without extra
    // eviction.
    auto retry_alloc = manager.Allocate("after-reclaim", 4096);
    EXPECT_TRUE(retry_alloc.has_value());
}

TEST(DfsManagerTest, StartAndStopMaintenanceThreadWakesPromptly) {
    ScopedTempDirectory dir("dfs_manager_thread");
    LocalEvictionHarness harness;
    auto cfg = MakePosixConfig(dir.path, "shard");
    cfg.eviction_check_interval = std::chrono::seconds(60);

    DfsManager manager;
    ASSERT_TRUE(manager.Init(cfg, harness.Host()).has_value());
    manager.Start();
    // Repeated Start/Stop must be idempotent and wake immediately despite the
    // 60-second check interval.
    manager.Start();
    auto stop_future =
        std::async(std::launch::async, [&manager] { manager.Stop(); });
    ASSERT_EQ(stop_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    manager.Stop();
}

}  // namespace
}  // namespace mooncake::test
