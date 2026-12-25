#include "object/object_reclaim.h"
#include "object/removal_commit.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <future>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "allocator.h"
#include "config/distributed_storage_config.h"
#include "ha/common/in_memory_ha_kv_backend.h"
#include "ha/oplog/ha_journal.h"
#include "local_ssd/manager.h"
#include "storage/dfs_manager.h"
#include "replica.h"

namespace mooncake {
namespace {
using namespace std::chrono_literals;

class ObjectReclaimTest : public ::testing::Test {
   protected:
    metadata::NamespaceTable namespaces{[](const TenantId& tenant) {
        return std::make_unique<metadata::Namespace>(tenant);
    }};
    const TenantId tenant{"tenant"};
    metadata::Namespace& ns = namespaces.GetOrCreate(tenant);
    ObjectReclaim reclaim{namespaces};

    static void Publish(const route::WriteGuard& guard,
                        std::vector<Replica> replicas) {
        guard.Publish(UUID{1, 2}, std::chrono::system_clock::time_point{}, 256,
                      std::move(replicas));
    }
};

TEST_F(ObjectReclaimTest, RejectedAppendPreservesProcessingAndComplete) {
    DeferredRelease release;
    auto hold = ns.objects.WriteKey("key");
    std::vector<Replica> replicas;
    replicas.emplace_back("a", 256, ReplicaStatus::PROCESSING);
    replicas.emplace_back("b", 256, ReplicaStatus::COMPLETE);
    Publish(hold, std::move(replicas));
    auto& metadata = hold.metadata();
    auto all = [](const Replica&) { return true; };
    auto result = MarkAndCommitRemoval(
        metadata, all,
        [&](std::vector<ReplicaID> ids) -> tl::expected<uint64_t, ErrorCode> {
            EXPECT_EQ(ids.size(), 2u);
            EXPECT_EQ(metadata.CountReplicas(&Replica::fn_is_processing), 1u);
            EXPECT_EQ(metadata.CountReplicas(&Replica::fn_is_completed), 1u);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        });
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(metadata.CountReplicas(&Replica::fn_is_processing), 1u);
    EXPECT_EQ(metadata.CountReplicas(&Replica::fn_is_completed), 1u);
    ObjectReclaim::EraseObject(hold, {}, release);
}

TEST_F(ObjectReclaimTest, DelayedCallbacksCannotEraseRecreatedKey) {
    std::vector<ReplicaID> ids;
    route::ObjectRef prior;
    {
        auto hold = ns.objects.WriteKey("key");
        std::vector<Replica> replicas;
        replicas.emplace_back("old", 256, ReplicaStatus::COMPLETE);
        Publish(hold, std::move(replicas));
        prior = hold.ref();
        auto committed =
            MarkAndCommitRemoval(hold.metadata(), &Replica::fn_is_completed,
                                 [&](std::vector<ReplicaID> selected)
                                     -> tl::expected<uint64_t, ErrorCode> {
                                     ids = std::move(selected);
                                     return 1;
                                 });
        ASSERT_TRUE(committed);
        ASSERT_EQ(*committed, 1u);
        EXPECT_EQ(hold.metadata().GetAllReplicas().front().status(),
                  ReplicaStatus::REMOVED);
    }
    auto replacement = std::async(std::launch::async, [&] {
        DeferredRelease release;
        auto hold = ns.objects.WriteKey("key");
        ObjectReclaim::EraseObject(hold, {}, release);
        std::vector<Replica> replicas;
        replicas.emplace_back("new", 256, ReplicaStatus::COMPLETE);
        Publish(hold, std::move(replicas));
        return hold.generation();
    });
    const auto current = replacement.get();
    ASSERT_NE(prior.generation, current);
    EXPECT_FALSE(reclaim.FinalizeErase(tenant, prior));
    DeferredRelease release;
    std::vector<ReplicaID> detached;
    EXPECT_FALSE(
        reclaim.FinalizeRemoved(tenant, "key", ids, {}, release, detached));
    auto read = ns.objects.Read("key");
    ASSERT_TRUE(read);
    EXPECT_EQ(read->generation(), current);
    EXPECT_EQ(read->metadata().CountReplicas(&Replica::fn_is_completed), 1u);
    EXPECT_TRUE(detached.empty());
}

TEST_F(ObjectReclaimTest, OldExpiryCannotConsumeANewerWriteOnTheSameSlot) {
    auto hold = ns.objects.WriteKey("key");
    Publish(hold, {});
    auto& state = hold.state();
    state.is_processing = true;
    state.SetPendingWriteExpiry(0);
    EXPECT_FALSE(state.HasTaskFields());
    state.SetPendingWriteExpiry(5);
    state.SetPendingWriteExpiry(0);
    EXPECT_FALSE(state.HasTaskFields());
    state.SetPendingWriteExpiry(10);
    state.ClearWriteExpiry();
    EXPECT_FALSE(state.HasTaskFields());
    state.SetPendingWriteExpiry(11);
    EXPECT_FALSE(state.ConsumeWriteExpiry(10));
    EXPECT_EQ(state.PendingWriteExpiry(), 11u);
    EXPECT_TRUE(state.ConsumeWriteExpiry(11));
    EXPECT_FALSE(state.ConsumeWriteExpiry(11));
    EXPECT_FALSE(state.HasTaskFields());
}

TEST_F(ObjectReclaimTest, DetachesOnlyMatchingMarkedIdsOnce) {
    std::vector<ReplicaID> ids;
    {
        auto hold = ns.objects.WriteKey("key");
        std::vector<Replica> replicas;
        for (auto key : {"first", "second", "third"}) {
            replicas.emplace_back(key, 256, ReplicaStatus::COMPLETE);
            ids.push_back(replicas.back().id());
        }
        replicas[0].mark_removed();
        replicas[2].mark_removed();
        Publish(hold, std::move(replicas));
    }
    DeferredRelease release;
    std::vector<ReplicaID> detached;
    const auto selected = std::span<const ReplicaID>(ids).first(2);
    {
        auto locked = reclaim.FinalizeRemoved(tenant, "key", selected, {},
                                              release, detached);
        ASSERT_TRUE(locked);
        EXPECT_EQ(detached, std::vector<ReplicaID>{ids[0]});
        EXPECT_EQ(locked->guard.metadata().CountReplicas(), 2u);
    }
    EXPECT_FALSE(reclaim.FinalizeRemoved(tenant, "key", selected, {}, release,
                                         detached));
    EXPECT_TRUE(detached.empty());
    auto hold = ns.objects.Write("key");
    ASSERT_TRUE(hold);
    ObjectReclaim::EraseObject(*hold, {}, release);
}

class BlockingRelease final : public OffsetBufferAllocator {
   public:
    using OffsetBufferAllocator::OffsetBufferAllocator;
    std::promise<void> entered;
    std::promise<void> resume;
    void deallocate(AllocatedBuffer* handle) override {
        entered.set_value();
        EXPECT_EQ(resume.get_future().wait_for(15s), std::future_status::ready);
        OffsetBufferAllocator::deallocate(handle);
    }
};

TEST_F(ObjectReclaimTest, SameKeyWritableWhileBufferIsBeingReleased) {
    auto allocator = std::make_shared<BlockingRelease>(
        "seg", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    auto buffer = allocator->allocate(256);
    ASSERT_NE(buffer, nullptr);
    {
        auto hold = ns.objects.WriteKey("key");
        std::vector<Replica> replicas;
        replicas.emplace_back(std::move(buffer), ReplicaStatus::COMPLETE);
        Publish(hold, std::move(replicas));
    }
    auto entered = allocator->entered.get_future();
    auto erasing = std::async(std::launch::async, [&] {
        DeferredRelease release;
        auto hold = ns.objects.Write("key");
        ASSERT_TRUE(hold);
        ObjectReclaim::EraseObject(*hold, {}, release);
        EXPECT_EQ(allocator->size(), 256u);
    });
    EXPECT_EQ(entered.wait_for(5s), std::future_status::ready);
    bool busy = false;
    auto hold = ns.objects.TryWrite("key", &busy);
    allocator->resume.set_value();
    EXPECT_FALSE(busy);
    EXPECT_FALSE(hold);
    erasing.get();
    EXPECT_EQ(allocator->size(), 0u);
}

TEST_F(ObjectReclaimTest, GracePeriodBeginsWithCallerDeadlineAfterUnlock) {
    DiscardedReplicaQueue queue;
    const DiscardedReplicaQueue::TimePoint deadline{};
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "seg", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    auto buffer = allocator->allocate(256);
    ASSERT_NE(buffer, nullptr);
    {
        DeferredRelease release;
        auto hold = ns.objects.WriteKey("key");
        std::vector<Replica> replicas;
        replicas.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING);
        Publish(hold, std::move(replicas));
        release.DelayExpired({}, hold.key(), hold.metadata().PopReplicas(),
                             queue, deadline);
        ObjectReclaim::EraseObject(hold, {}, release);
        EXPECT_EQ(queue.ReleaseDue(deadline), 0u);
    }
    EXPECT_EQ(queue.ReleaseDue(deadline - 1ms), 0u);
    EXPECT_EQ(allocator->size(), 256u);
    EXPECT_EQ(queue.ReleaseDue(deadline), 1u);
    EXPECT_EQ(allocator->size(), 0u);
}

TEST_F(ObjectReclaimTest, EmptySelectionSkipsSubmission) {
    auto hold = ns.objects.WriteKey("key");
    std::vector<Replica> replicas;
    replicas.emplace_back("a", 256, ReplicaStatus::PROCESSING);
    Publish(hold, std::move(replicas));
    auto result = MarkAndCommitRemoval(
        hold.metadata(), &Replica::fn_is_completed,
        [](std::vector<ReplicaID>) -> tl::expected<uint64_t, ErrorCode> {
            ADD_FAILURE() << "empty removal submitted";
            return 1;
        });
    ASSERT_TRUE(result);
    EXPECT_EQ(*result, 0u);
    EXPECT_EQ(hold.metadata().CountReplicas(&Replica::fn_is_processing), 1u);
}

TEST_F(ObjectReclaimTest, CacheTotalsTrackMediaOncePerObject) {
    auto& metrics = MasterMetricManager::instance();
    const auto memory = metrics.get_mem_cache_nums();
    const auto disk = metrics.get_file_cache_nums();
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "seg", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    DeferredRelease release;
    auto hold = ns.objects.WriteKey("key");
    std::vector<Replica> replicas;
    replicas.emplace_back(allocator->allocate(256), ReplicaStatus::COMPLETE);
    replicas.emplace_back("file1", 256, ReplicaStatus::COMPLETE);
    replicas.emplace_back("file2", 256, ReplicaStatus::COMPLETE);
    Publish(hold, std::move(replicas));
    SyncCacheTotalAccounting(hold.metadata());
    SyncCacheTotalAccounting(hold.metadata());
    EXPECT_EQ(metrics.get_mem_cache_nums(), memory + 1);
    EXPECT_EQ(metrics.get_file_cache_nums(), disk + 1);
    release.Add({}, hold.key(),
                ObjectReclaim::DetachReplicas(hold.metadata(),
                                              &Replica::fn_is_memory_replica));
    EXPECT_EQ(metrics.get_mem_cache_nums(), memory);
    EXPECT_EQ(metrics.get_file_cache_nums(), disk + 1);
    ObjectReclaim::EraseObject(hold, {}, release);
    EXPECT_EQ(metrics.get_mem_cache_nums(), memory);
    EXPECT_EQ(metrics.get_file_cache_nums(), disk);
}

TEST_F(ObjectReclaimTest, MovingCollectorPreservesLedgerAndSweepBatch) {
    LocalSsdManager local;
    const UUID client{11, 22};
    ASSERT_EQ(local.RegisterClient(client, "endpoint"), ErrorCode::OK);
    ASSERT_TRUE(local.ReportCapacity(client, 1024));
    ASSERT_TRUE(local.TryReserveColdWrite(client, 768));
    DiscardedReplicaQueue queue;
    DiscardedReplicaQueue::Batch batch;
    const DiscardedReplicaQueue::TimePoint now{};
    auto make_group = [&] {
        std::vector<Replica> replicas;
        replicas.emplace_back(client, 256, "endpoint", ReplicaStatus::COMPLETE);
        return replicas;
    };
    {
        std::optional<DeferredRelease> moved;
        {
            DeferredRelease first;
            auto hold = ns.objects.WriteKey("key");
            first.DelayExpired({nullptr, &local}, hold.key(), make_group(),
                               queue, now, &batch);
            first.Delay({}, hold.key(), make_group(), queue, now + 1s);
            EXPECT_EQ(local.GetUsage(client)->used_bytes, 256);
            moved.emplace(std::move(first));
        }
        EXPECT_TRUE(batch.empty());
        EXPECT_EQ(local.GetUsage(client)->used_bytes, 256);
        moved->Add({}, "other", make_group());
        EXPECT_EQ(local.GetUsage(client)->used_bytes, 0);
    }
    EXPECT_EQ(local.GetUsage(client)->used_bytes, 0);
    ASSERT_EQ(batch.size(), 2u);
    queue.Push(std::move(batch));
    queue.DrainAll();
    EXPECT_EQ(local.GetUsage(client)->used_bytes, 0);
}

TEST_F(ObjectReclaimTest, LocalReleaseAllowsImmediateReuseWithoutDoubleRefund) {
    LocalSsdManager local;
    const UUID owner{11, 22};
    ASSERT_EQ(local.RegisterClient(owner, "endpoint"), ErrorCode::OK);
    ASSERT_TRUE(local.ReportCapacity(owner, 512));
    ASSERT_TRUE(local.TryReserveColdWrite(owner, 512));
    DiscardedReplicaQueue queue;
    auto group = [&] {
        std::vector<Replica> replicas;
        replicas.emplace_back(owner, 256, "endpoint", ReplicaStatus::COMPLETE);
        return replicas;
    };
    {
        DeferredRelease release;
        release.Add({nullptr, &local}, "key", group());
        ASSERT_EQ(local.GetUsage(owner)->used_bytes, 256);
        ASSERT_TRUE(local.TryReserveColdWrite(owner, 256));
        EXPECT_EQ(local.GetUsage(owner)->used_bytes, 512);
        release.Delay({}, "other", group(), queue,
                      DiscardedReplicaQueue::TimePoint{});
        ASSERT_EQ(local.GetUsage(owner)->used_bytes, 256);
        ASSERT_TRUE(local.TryReserveColdWrite(owner, 256));
        EXPECT_EQ(local.GetUsage(owner)->used_bytes, 512);
    }
    queue.DrainAll();
    EXPECT_EQ(local.GetUsage(owner)->used_bytes, 512);
}

class DfsReleaseTest : public ObjectReclaimTest,
                       public ::testing::WithParamInterface<std::string> {
   protected:
    void SetUp() override {
        root =
            std::filesystem::temp_directory_path() /
            ("reclaim-" + std::to_string(::getpid()) + "-" + GetParam() + "-" +
             std::to_string(
                 std::chrono::steady_clock::now().time_since_epoch().count()));
        ASSERT_TRUE(std::filesystem::create_directories(root));
        DistributedStorageConfig cfg;
        cfg.fsdir = root.string();
        cfg.fs_adapter_type = "posix";
        cfg.allocator_type = GetParam();
        cfg.shard_count = 1;
        cfg.shard_capacity = 32768;
        cfg.bucket_capacity = 131072;
        cfg.max_bucket_count = 4;
        cfg.alignment = 4096;
        cfg.single_tenant = true;
        cfg.eviction_enabled = false;
        cfg.deferred_free_duration = 0s;
        StorageEvictionHost host;
        host.namespaces = &namespaces;
        host.admits_workers = [] { return false; };
        host.with_state_read_lock = [](const auto&) { return false; };
        host.decide_dfs = [](const auto&, auto, bool) {
            return DfsEvictionDecision::kReject;
        };
        host.tear_down = [](metadata::Namespace&, const route::WriteGuard&,
                            DeferredRelease&) {
            ADD_FAILURE() << "unexpected background eviction";
        };
        ASSERT_TRUE(manager.Init(cfg, std::move(host)));
    }

    void TearDown() override {
        manager.Stop();
        std::error_code ec;
        std::filesystem::remove_all(root, ec);
    }

    std::filesystem::path root;
    DfsManager manager;
};

TEST_P(DfsReleaseTest, ExpiryFreesExactExtentOnceAndPreservesDeadline) {
    const DiscardedReplicaQueue::TimePoint deadline{};
    DiscardedReplicaQueue queue;
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "seg", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    const bool bucket = manager.UsesImmutableBuckets();
    constexpr size_t size = 20480;
    std::vector<Replica> replacement;
    {
        std::optional<DeferredRelease> pending;
        {
            DeferredRelease release;
            auto hold = ns.objects.WriteKey("key");
            auto descriptor = manager.Allocate(hold.key(), size);
            ASSERT_TRUE(descriptor);
            std::vector<Replica> replicas;
            replicas.emplace_back(*descriptor, ReplicaStatus::PROCESSING);
            replicas.emplace_back(allocator->allocate(256),
                                  ReplicaStatus::PROCESSING);
            Publish(hold, std::move(replicas));
            release.DelayExpired({&manager, nullptr}, hold.key(),
                                 hold.metadata().PopReplicas(), queue,
                                 deadline);
            ObjectReclaim::EraseObject(hold, {}, release);
            pending.emplace(std::move(release));
        }
        // The guard and moved-from collector are gone. A bucket index must
        // already allow key reuse. A shard still owns its sole extent.
        auto next = manager.Allocate("key", size);
        if (bucket) {
            ASSERT_TRUE(next);
            replacement.emplace_back(*next, ReplicaStatus::PROCESSING);
        } else {
            ASSERT_FALSE(next);
            EXPECT_EQ(next.error().code, ErrorCode::NO_AVAILABLE_HANDLE);
        }
        EXPECT_EQ(queue.ReleaseDue(deadline), 0u);
    }
    if (!bucket) {
        auto next = manager.Allocate("key", size);
        ASSERT_TRUE(next);
        replacement.emplace_back(*next, ReplicaStatus::PROCESSING);
    }
    EXPECT_EQ(queue.ReleaseDue(deadline - 1ms), 0u);
    EXPECT_EQ(allocator->size(), 256u);
    EXPECT_EQ(queue.ReleaseDue(deadline), 1u);
    EXPECT_EQ(allocator->size(), 0u);
    EXPECT_EQ(queue.ReleaseDue(deadline), 0u);
    // A second free at the deadline could remove the replacement at the
    // same shard offset or a new reservation under the same bucket key.
    auto duplicate = manager.Allocate("key", size);
    ASSERT_FALSE(duplicate);
    EXPECT_EQ(duplicate.error().code, bucket ? ErrorCode::OBJECT_ALREADY_EXISTS
                                             : ErrorCode::NO_AVAILABLE_HANDLE);
    manager.FreeReplicas("key", replacement);
}

TEST_P(DfsReleaseTest, MovedCollectorFreesEachExpiredKey) {
    DiscardedReplicaQueue queue;
    constexpr size_t size = 16384;  // Two reservations fill the shard.
    const std::vector<std::string> keys{"first", "second"};
    {
        DeferredRelease release;
        for (const auto& key : keys) {
            auto hold = ns.objects.WriteKey(key);
            auto descriptor = manager.Allocate(key, size);
            ASSERT_TRUE(descriptor);
            std::vector<Replica> replicas;
            replicas.emplace_back(*descriptor, ReplicaStatus::PROCESSING);
            release.DelayExpired({&manager, nullptr}, key, std::move(replicas),
                                 queue, DiscardedReplicaQueue::TimePoint{});
        }
        DeferredRelease moved(std::move(release));
    }
    // Both reservations must be reusable even before the grace queue drains.
    std::vector<std::vector<Replica>> replacements(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto descriptor = manager.Allocate(keys[i], size);
        ASSERT_TRUE(descriptor) << keys[i];
        replacements[i].emplace_back(*descriptor, ReplicaStatus::PROCESSING);
    }
    queue.DrainAll();
    for (const auto& key : keys) {
        EXPECT_FALSE(manager.Allocate(key, size));
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        manager.FreeReplicas(keys[i], replacements[i]);
    }
}

INSTANTIATE_TEST_SUITE_P(Allocators, DfsReleaseTest,
                         ::testing::Values("shard", "bucket"));

TEST(ObjectReclaimJournalTest,
     StopDrainsInFlightReplicaRemovalBeforeOwnerTeardown) {
    metadata::NamespaceTable namespaces([](const TenantId& tenant) {
        return std::make_unique<metadata::Namespace>(tenant);
    });
    auto& ns = namespaces.GetOrCreate(TenantId::Default());
    ObjectReclaim reclaim(namespaces);
    std::vector<ReplicaID> ids;
    {
        auto hold = ns.objects.WriteKey("key");
        std::vector<Replica> replicas;
        replicas.emplace_back("file", 256, ReplicaStatus::COMPLETE);
        replicas.front().mark_removed();
        ids.push_back(replicas.front().id());
        hold.Publish(UUID{1, 2}, std::chrono::system_clock::time_point{}, 256,
                     std::move(replicas));
    }
    std::promise<void> entered;
    std::promise<void> resume;
    std::promise<void> done;
    auto finished = done.get_future();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(std::make_shared<test::InMemoryHaKvBackend>()),
              ErrorCode::OK);
    OpLogEntry remove;
    remove.op_type = OpType::REMOVE;
    remove.tenant_id = "default";
    remove.object_key = "key";
    auto queued =
        journal.Append(std::move(remove), [&](const OpLogEntry& entry) {
            entered.set_value();
            EXPECT_EQ(resume.get_future().wait_for(15s),
                      std::future_status::ready);
            DeferredRelease release;
            std::vector<ReplicaID> detached;
            if (auto held = reclaim.FinalizeRemoved(TenantId(entry.tenant_id),
                                                    entry.object_key, ids, {},
                                                    release, detached)) {
                ObjectReclaim::EraseObject(held->guard, {}, release);
            }
            done.set_value();
        });
    ASSERT_TRUE(queued);
    EXPECT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    journal.RequestStop();
    std::promise<void> stopping;
    auto stopped = std::async(std::launch::async, [&] {
        stopping.set_value();
        journal.Stop();
        return finished.wait_for(0s);
    });
    EXPECT_EQ(stopping.get_future().wait_for(5s), std::future_status::ready);
    EXPECT_EQ(stopped.wait_for(0s), std::future_status::timeout);
    resume.set_value();
    EXPECT_EQ(stopped.get(), std::future_status::ready);
    EXPECT_FALSE(ns.objects.Read("key"));
}

TEST(ReplicaRestoreTest, RestoredIdsAdvanceOnlyForward) {
    Replica first("a", 256, ReplicaStatus::COMPLETE);
    const auto high = first.id() + 10;
    auto restored =
        Replica::FromRestoredDisk(high, "b", 256, ReplicaStatus::COMPLETE);
    EXPECT_EQ(restored.id(), high);
    ASSERT_TRUE(Replica::AdvanceIdPastRestoredMax(high));
    ASSERT_TRUE(Replica::AdvanceIdPastRestoredMax(first.id()));
    EXPECT_FALSE(Replica::AdvanceIdPastRestoredMax(
        std::numeric_limits<ReplicaID>::max()));
    Replica next("c", 256, ReplicaStatus::COMPLETE);
    EXPECT_GT(next.id(), high);
}

}  // namespace
}  // namespace mooncake
