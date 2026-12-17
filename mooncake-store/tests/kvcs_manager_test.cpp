#include "storage/kvcs_manager.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "config/distributed_storage_config.h"
#include "eviction/policy.h"
#include "eviction/reclaimer.h"
#include "metadata/namespace_table.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "test_buffer_allocator.h"

namespace mooncake::test {
namespace {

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
            ++stat_calls_;
            entered_hook = std::move(on_stat_entered_);
            unblock_hook = unblock_stat_;
            unblock_stat_.reset();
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
        if (fail_delete_) {
            KvcsIoResults failed;
            failed.reserve(logical_keys.size());
            for (size_t i = 0; i < logical_keys.size(); ++i) {
                failed.push_back(tl::make_unexpected(ErrorCode::RPC_FAIL));
            }
            return failed;
        }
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

    void SetFailDelete(bool fail) {
        std::lock_guard<std::mutex> lock(mutex_);
        fail_delete_ = fail;
    }

    void BlockNextStat(std::promise<void> entered,
                       std::shared_future<void> unblock) {
        std::lock_guard<std::mutex> lock(mutex_);
        on_stat_entered_.emplace(std::move(entered));
        unblock_stat_.emplace(std::move(unblock));
    }

    size_t StatCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return stat_calls_;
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
    bool fail_delete_{false};
    size_t stat_calls_{0};
    std::optional<std::promise<void>> on_stat_entered_;
    std::optional<std::shared_future<void>> unblock_stat_;
    std::vector<std::string> deleted_keys_;
};

class KvcsDfsOnlyPolicy final : public eviction::EvictionPolicy {
   public:
    tl::expected<eviction::Plan, eviction::SkipReason> Decide(
        const eviction::Candidate& candidate) const override {
        eviction::Plan plan;
        for (const Replica& replica : candidate.metadata().GetAllReplicas()) {
            if (replica.is_dfs_replica() && replica.is_completed()) {
                plan.release.push_back(replica.id());
            }
        }
        if (plan.release.empty()) {
            return tl::make_unexpected(eviction::SkipReason::kNothingToRelease);
        }
        return plan;
    }
};

class LocalImmediateReclaimer final : public eviction::Reclaimer {
   public:
    bool reject_retirement{false};
    bool SupportsParallel() const override { return true; }

    tl::expected<eviction::Effect, ErrorCode> Apply(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const eviction::Plan& plan, const eviction::Report&) override {
        (void)ns;
        if (reject_retirement)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        auto& metadata = hold.metadata();
        eviction::Effect effect;
        effect.detached = metadata.PopReplicas([&plan](const Replica& r) {
            return std::find(plan.release.begin(), plan.release.end(),
                             r.id()) != plan.release.end();
        });
        uint64_t released = 0;
        for (const auto& replica : effect.detached) {
            if (replica.is_dfs_replica()) {
                released += replica.get_dfs_descriptor().object_size;
            }
        }
        effect.released_bytes = released;
        return effect;
    }

    void TearDown(metadata::Namespace& ns,
                  const route::WriteGuard& hold) override {
        (void)ns;
        {
            std::lock_guard<std::mutex> lock(teardown_mutex_);
            torndown_keys_.push_back(hold.key());
        }
        hold.TearDown();
    }

    std::vector<std::string> TornDownKeys() const {
        std::lock_guard<std::mutex> lock(teardown_mutex_);
        return torndown_keys_;
    }

   private:
    mutable std::mutex teardown_mutex_;
    std::vector<std::string> torndown_keys_;
};

struct LocalKvcsHarness {
    LocalKvcsHarness()
        : namespaces([](const TenantId& id) {
              return std::make_unique<metadata::Namespace>(id);
          }),
          mem_allocator(std::make_shared<TestBufferAllocator>(
              "test-seg", "127.0.0.1:12345", 1024 * 1024)) {}

    StorageEvictionHost Host() {
        return StorageEvictionHost{
            .namespaces = &namespaces,
            .policy = &policy,
            .admits_workers =
                [this] { return admitted.load(std::memory_order_acquire); },
            .with_state_read_lock =
                [this](const std::function<void()>& fn) {
                    std::shared_lock<std::shared_mutex> lock(state_mutex);
                    if (!admitted.load(std::memory_order_acquire)) {
                        return false;
                    }
                    fn();
                    return true;
                },
        };
    }

    void PublishKvcsObject(const std::string& key, uint64_t size) {
        auto& ns = namespaces.GetOrCreate(TenantId::Default());
        auto guard = ns.objects.WriteKey(key);
        DistributedFSDescriptor desc;
        desc.object_size = size;
        desc.aligned_size = size;
        desc.shard_idx = -1;
        std::vector<Replica> replicas;
        replicas.emplace_back(mem_allocator->allocate(size),
                              ReplicaStatus::COMPLETE);
        replicas.emplace_back(std::move(desc), ReplicaStatus::COMPLETE);
        const auto past =
            std::chrono::system_clock::now() - std::chrono::seconds(10);
        guard.Publish(client_id, past, size, std::move(replicas));
        guard.metadata().SetLeaseDeadline(past);
    }

    size_t DfsReplicaCount(const std::string& key) {
        auto* ns = namespaces.Lookup(TenantId::Default());
        if (!ns) {
            return 0;
        }
        auto guard = ns->objects.Read(key);
        if (!guard) {
            return 0;
        }
        return guard->metadata().CountReplicas(&Replica::fn_is_dfs_replica);
    }

    UUID client_id{generate_uuid()};
    metadata::NamespaceTable namespaces;
    std::shared_ptr<TestBufferAllocator> mem_allocator;
    KvcsDfsOnlyPolicy policy;
    LocalImmediateReclaimer reclaimer;
    mutable std::shared_mutex state_mutex;
    std::atomic<bool> admitted{true};
};

TEST(KvcsManagerTest, DisabledDefaults) {
    KvcsManager manager;
    EXPECT_FALSE(manager.IsEnabled());

    const auto desc = manager.MakeDescriptor(1234);
    EXPECT_EQ(desc.object_size, 1234U);
    EXPECT_EQ(desc.aligned_size, 1234U);
    EXPECT_EQ(desc.shard_idx, -1);

    const auto usage = manager.Usage();
    EXPECT_FALSE(usage.enabled);
    EXPECT_EQ(usage.used_bytes, 0U);
    EXPECT_EQ(usage.capacity_bytes, 0U);
    EXPECT_EQ(usage.file_count, 0U);

    manager.RefreshAndEvictForTesting();
    manager.Start();
    manager.Stop();
}

TEST(KvcsManagerTest, InitRejectsNonKvcsConfigOrMissingPolicy) {
    LocalKvcsHarness harness;
    KvcsManager manager;

    DistributedStorageConfig posix_cfg;
    posix_cfg.fs_adapter_type = "posix";
    EXPECT_EQ(manager.Init(posix_cfg, harness.Host(), harness.reclaimer, true)
                  .error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(manager.IsEnabled());

    DistributedStorageConfig kvcs_cfg;
    kvcs_cfg.fs_adapter_type = "kvcs-lowlevel";
    auto host_without_policy = harness.Host();
    host_without_policy.policy = nullptr;
    EXPECT_EQ(
        manager.Init(kvcs_cfg, host_without_policy, harness.reclaimer, true)
            .error(),
        ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(manager.IsEnabled());
}

TEST(KvcsManagerTest, RefreshWatermarkEvictionAdmissionGateAndFailureReset) {
    LocalKvcsHarness harness;
    auto driver_owner = std::make_unique<FakeKvcsDriver>();
    auto* driver = driver_owner.get();
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/500);

    KvcsManager manager;
    manager.ConfigureForTesting(std::make_unique<KvcsCapacityProvider>(
                                    1, "mp-1", std::move(driver_owner)),
                                harness.Host(), harness.reclaimer,
                                /*eviction_enabled=*/true,
                                /*high_watermark=*/0.8, /*low_watermark=*/0.5);
    EXPECT_TRUE(manager.IsEnabled());

    harness.PublishKvcsObject("kvcs-obj", 400);

    // Admission closed: must skip provider RPC completely without blocking on
    // state_mutex even while an exclusive lock is held.
    harness.admitted.store(false, std::memory_order_release);
    {
        std::unique_lock<std::shared_mutex> exclusive_lock(harness.state_mutex);
        manager.RefreshAndEvictForTesting();
    }
    EXPECT_EQ(driver->StatCalls(), 0U);
    EXPECT_EQ(harness.DfsReplicaCount("kvcs-obj"), 1U);

    // Below high watermark (500 <= 800): updates Usage(), no deletes.
    harness.admitted.store(true, std::memory_order_release);
    manager.RefreshAndEvictForTesting();
    EXPECT_EQ(driver->StatCalls(), 1U);
    EXPECT_TRUE(manager.Usage().enabled);
    EXPECT_EQ(manager.Usage().used_bytes, 500U);
    EXPECT_TRUE(driver->DeletedKeys().empty());
    EXPECT_EQ(harness.DfsReplicaCount("kvcs-obj"), 1U);

    // Over high watermark (900 > 800): deleted provider error leaves metadata.
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/900);
    driver->SetFailDelete(true);
    manager.RefreshAndEvictForTesting();
    EXPECT_EQ(harness.DfsReplicaCount("kvcs-obj"), 1U);
    EXPECT_TRUE(driver->DeletedKeys().empty());

    // Delete succeeds -> provider delete removes the DFS replica while leaving
    // the memory replica intact (not torn down).
    driver->SetFailDelete(false);
    manager.RefreshAndEvictForTesting();
    EXPECT_EQ(harness.DfsReplicaCount("kvcs-obj"), 0U);
    ASSERT_EQ(driver->DeletedKeys().size(), 1U);
    EXPECT_EQ(driver->DeletedKeys()[0], EncodeKvcsKey("kvcs-obj"));
    EXPECT_TRUE(harness.reclaimer.TornDownKeys().empty());

    // Failed capacity refresh clears cached usage snapshot.
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/900,
                     ErrorCode::INTERNAL_ERROR);
    manager.RefreshAndEvictForTesting();
    const auto cleared = manager.Usage();
    EXPECT_FALSE(cleared.enabled);
    EXPECT_EQ(cleared.used_bytes, 0U);
}

TEST(KvcsManagerTest, RetirementRetryKeepsFenceWithoutRepeatingProviderDelete) {
    LocalKvcsHarness harness;
    auto driver_owner = std::make_unique<FakeKvcsDriver>();
    auto* driver = driver_owner.get();
    driver->SetStats(1000, 900);
    KvcsManager manager;
    manager.ConfigureForTesting(std::make_unique<KvcsCapacityProvider>(
                                    1, "mp-1", std::move(driver_owner)),
                                harness.Host(), harness.reclaimer, true, 0.8,
                                0.5);
    harness.PublishKvcsObject("victim", 400);
    harness.reclaimer.reject_retirement = true;
    manager.RefreshAndEvictForTesting();
    ASSERT_EQ(driver->DeletedKeys().size(), 1u);
    EXPECT_TRUE(manager.IsDeleting("victim"));
    EXPECT_FALSE(manager.IsDeleting("other"));
    EXPECT_EQ(harness.DfsReplicaCount("victim"), 1u);

    // Even below the watermark the next refresh has to finish retirement.
    driver->SetStats(1000, 500);
    harness.reclaimer.reject_retirement = false;
    manager.RefreshAndEvictForTesting();
    EXPECT_EQ(driver->DeletedKeys().size(), 1u);
    EXPECT_FALSE(manager.IsDeleting("victim"));
    EXPECT_EQ(harness.DfsReplicaCount("victim"), 0u);
}

TEST(KvcsManagerTest, ProviderIoDoesNotBlockUsageOrMakeDescriptor) {
    LocalKvcsHarness harness;
    auto driver_owner = std::make_unique<FakeKvcsDriver>();
    auto* driver = driver_owner.get();
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/700);

    KvcsManager manager;
    manager.ConfigureForTesting(std::make_unique<KvcsCapacityProvider>(
                                    1, "mp-1", std::move(driver_owner)),
                                harness.Host(), harness.reclaimer,
                                /*eviction_enabled=*/true,
                                /*high_watermark=*/0.8, /*low_watermark=*/0.5);
    manager.RefreshAndEvictForTesting();
    EXPECT_EQ(manager.Usage().used_bytes, 700U);

    std::promise<void> entered_promise;
    auto entered_future = entered_promise.get_future();
    std::promise<void> unblock_promise;
    auto unblock_future = unblock_promise.get_future().share();
    driver->BlockNextStat(std::move(entered_promise), unblock_future);

    auto refresh_future = std::async(
        std::launch::async, [&] { manager.RefreshAndEvictForTesting(); });
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    // Usage() and MakeDescriptor() must complete while provider I/O is blocked.
    const auto usage = manager.Usage();
    EXPECT_TRUE(usage.enabled);
    EXPECT_EQ(usage.used_bytes, 700U);
    const auto desc = manager.MakeDescriptor(256);
    EXPECT_EQ(desc.shard_idx, -1);

    unblock_promise.set_value();
    refresh_future.get();
}

TEST(KvcsManagerTest, StartAndStopPeriodicRefreshThread) {
    LocalKvcsHarness harness;
    auto driver_owner = std::make_unique<FakeKvcsDriver>();
    auto* driver = driver_owner.get();
    driver->SetStats(/*total_bytes=*/1000, /*used_bytes=*/200);

    std::promise<void> entered_promise;
    auto entered_future = entered_promise.get_future();
    std::promise<void> unblock_promise;
    auto unblock_future = unblock_promise.get_future().share();
    driver->BlockNextStat(std::move(entered_promise), unblock_future);

    KvcsManager manager;
    manager.ConfigureForTesting(std::make_unique<KvcsCapacityProvider>(
                                    1, "mp-1", std::move(driver_owner)),
                                harness.Host(), harness.reclaimer,
                                /*eviction_enabled=*/true,
                                /*high_watermark=*/0.9, /*low_watermark=*/0.7,
                                /*allow_eviction=*/true, std::chrono::hours(1));

    manager.Start();
    ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    unblock_promise.set_value();

    auto stop_future =
        std::async(std::launch::async, [&manager] { manager.Stop(); });
    ASSERT_EQ(stop_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_GE(driver->StatCalls(), 1U);
    manager.Stop();
}

}  // namespace
}  // namespace mooncake::test
