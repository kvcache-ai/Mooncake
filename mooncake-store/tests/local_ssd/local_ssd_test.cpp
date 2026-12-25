#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "local_ssd/manager.h"
#include "local_ssd/mount_lock.h"
#include "local_ssd/task_dispatcher.h"

namespace mooncake {
namespace {

PromotionTaskItem Promotion(std::string tenant, std::string key, int64_t size) {
    return PromotionTaskItem{
        .tenant_id = std::move(tenant), .key = std::move(key), .size = size};
}

TEST(LocalSsdTaskDispatcherTest, PromotionsAreBatchedAndRemoveAllIsConsumed) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client) == ErrorCode::OK);
    EXPECT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("a", "key", 1)) ==
                ErrorCode::OK);
    EXPECT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("b", "key", 2)) ==
                ErrorCode::OK);
    EXPECT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("a", "key", 3)) ==
                ErrorCode::OBJECT_ALREADY_EXISTS);
    auto first = dispatcher.TakePromotions(client, 1);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->size(), 1);
    auto second = dispatcher.TakePromotions(client, 10);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->size(), 1);
    auto empty = dispatcher.TakePromotions(client, 10);
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->empty());

    auto consumed = dispatcher.ConsumeRemoveAll(client);
    ASSERT_TRUE(consumed.has_value());
    EXPECT_FALSE(*consumed);
    dispatcher.RequestRemoveAll();
    consumed = dispatcher.ConsumeRemoveAll(client);
    ASSERT_TRUE(consumed.has_value());
    EXPECT_TRUE(*consumed);
    consumed = dispatcher.ConsumeRemoveAll(client);
    ASSERT_TRUE(consumed.has_value());
    EXPECT_FALSE(*consumed);

    EXPECT_TRUE(dispatcher.UnregisterClient(client));
    EXPECT_FALSE(dispatcher.UnregisterClient(client));
}

TEST(LocalSsdTaskDispatcherTest, PromotionsAreDeliveredByRecency) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("t", "a", 1)) ==
                ErrorCode::OK);
    ASSERT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("t", "b", 2)) ==
                ErrorCode::OK);
    ASSERT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("t", "c", 3)) ==
                ErrorCode::OK);

    // Without any touch, the most recent enqueue is delivered first.
    auto first = dispatcher.TakePromotions(client, 1);
    ASSERT_TRUE(first.has_value());
    ASSERT_EQ(first->size(), 1);
    EXPECT_EQ(first->front(), Promotion("t", "c", 3));

    // A touch re-marks an older entry ahead of newer ones.
    ASSERT_TRUE(dispatcher.TouchPromotion(client, TenantId("t"), "a"));
    auto second = dispatcher.TakePromotions(client, 1);
    ASSERT_TRUE(second.has_value());
    ASSERT_EQ(second->size(), 1);
    EXPECT_EQ(second->front(), Promotion("t", "a", 1));

    // A duplicate enqueue keeps the dedup contract but refreshes recency.
    ASSERT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("t", "b", 2)) ==
                ErrorCode::OBJECT_ALREADY_EXISTS);
    auto third = dispatcher.TakePromotions(client, 1);
    ASSERT_TRUE(third.has_value());
    ASSERT_EQ(third->size(), 1);
    EXPECT_EQ(third->front(), Promotion("t", "b", 2));

    auto empty = dispatcher.TakePromotions(client, 10);
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->empty());
    EXPECT_FALSE(dispatcher.TouchPromotion(client, TenantId("t"), "missing"));
}

TEST(LocalSsdTaskDispatcherTest, TakePromotionsKeepsGlobalRecencyAcrossTicks) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client) == ErrorCode::OK);
    for (const char* key : {"k1", "k2", "k3", "k4", "k5"}) {
        ASSERT_TRUE(dispatcher.EnqueuePromotion(
                        client, Promotion("t", key, 1)) == ErrorCode::OK);
    }
    ASSERT_TRUE(dispatcher.TouchPromotion(client, TenantId("t"), "k2"));

    // k2 (touched) first, then the newest enqueue. The batch limit must not
    // degrade the remainder to hash order on the next tick.
    auto batch = dispatcher.TakePromotions(client, 2);
    ASSERT_TRUE(batch.has_value());
    ASSERT_EQ(batch->size(), 2);
    EXPECT_EQ((*batch)[0], Promotion("t", "k2", 1));
    EXPECT_EQ((*batch)[1], Promotion("t", "k5", 1));

    auto rest = dispatcher.TakePromotions(client, 10);
    ASSERT_TRUE(rest.has_value());
    ASSERT_EQ(rest->size(), 3);
    EXPECT_EQ((*rest)[0], Promotion("t", "k4", 1));
    EXPECT_EQ((*rest)[1], Promotion("t", "k3", 1));
    EXPECT_EQ((*rest)[2], Promotion("t", "k1", 1));
}

TEST(LocalSsdTaskDispatcherTest, TouchPromotionIsClientScoped) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{7, 8};
    UUID other{9, 10};
    ASSERT_TRUE(dispatcher.RegisterClient(client) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(other) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("t", "a", 1)) ==
                ErrorCode::OK);
    ASSERT_TRUE(dispatcher.EnqueuePromotion(client, Promotion("t", "b", 2)) ==
                ErrorCode::OK);

    // Unknown clients and foreign clients cannot touch the entry.
    EXPECT_FALSE(dispatcher.TouchPromotion(UUID{11, 12}, TenantId("t"), "a"));
    EXPECT_FALSE(dispatcher.TouchPromotion(other, TenantId("t"), "a"));

    ASSERT_TRUE(dispatcher.TouchPromotion(client, TenantId("t"), "a"));
    auto taken = dispatcher.TakePromotions(client, 1);
    ASSERT_EQ(taken->size(), 1);
    EXPECT_EQ(taken->front(), Promotion("t", "a", 1));
}

TEST(LocalSsdManagerTest, ManagesRegistrationCapacityUsageAndWriteEndpoints) {
    LocalSsdManager manager;
    UUID client{1, 2};
    UUID no_endpoint_client{3, 4};
    EXPECT_TRUE(manager.RegisterClient(client) == ErrorCode::OK);
    EXPECT_TRUE(manager.HasClient(client));
    EXPECT_FALSE(manager.GetWriteEndpoint(client).has_value());
    EXPECT_TRUE(manager.RegisterClient(client, "ep-1:9000") ==
                ErrorCode::SEGMENT_ALREADY_EXISTS);
    EXPECT_EQ(manager.GetWriteEndpoint(client), "ep-1:9000");
    EXPECT_TRUE(manager.RegisterClient(client) ==
                ErrorCode::SEGMENT_ALREADY_EXISTS);
    EXPECT_EQ(manager.GetWriteEndpoint(client), "ep-1:9000");
    EXPECT_TRUE(manager.RegisterClient(no_endpoint_client) == ErrorCode::OK);

    EXPECT_EQ(manager.GetWriteEndpointClients(), std::vector<UUID>{client});
    ASSERT_TRUE(manager.ReportCapacity(no_endpoint_client, 1024));
    EXPECT_FALSE(manager.TryReserveColdWrite(no_endpoint_client, 1));
    const auto unchanged = manager.GetUsage(no_endpoint_client);
    ASSERT_TRUE(unchanged.has_value());
    EXPECT_EQ(unchanged->used_bytes, 0);

    auto change = manager.ReportCapacity(client, 1024);
    ASSERT_TRUE(change.has_value());
    EXPECT_EQ(change->previous_bytes, 0);
    EXPECT_EQ(change->current_bytes, 1024);
    EXPECT_EQ(manager.TryReserveColdWrite(client, 600), "ep-1:9000");
    EXPECT_FALSE(manager.TryReserveColdWrite(client, 500));
    EXPECT_TRUE(manager.AdjustUsedBytes(client, -300));
    auto usage = manager.GetUsage(client);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->total_capacity_bytes, 1024);
    EXPECT_EQ(usage->used_bytes, 300);

    auto reported_capacity = manager.UnregisterClient(client);
    ASSERT_TRUE(reported_capacity.has_value());
    EXPECT_EQ(*reported_capacity, 1024);
    EXPECT_FALSE(manager.HasClient(client));
    EXPECT_FALSE(manager.GetUsage(client).has_value());
    EXPECT_FALSE(manager.GetWriteEndpoint(client).has_value());
    EXPECT_FALSE(manager.AdjustUsedBytes(client, 1));
    EXPECT_FALSE(manager.TryReserveColdWrite(client, 1));
    EXPECT_TRUE(manager.GetWriteEndpointClients().empty());
}

TEST(LocalSsdManagerTest, UnregisterSerializesWithConcurrentOperations) {
    LocalSsdManager manager;
    UUID client{3, 4};
    ASSERT_TRUE(manager.RegisterClient(client, "ep-2:9000") == ErrorCode::OK);
    std::atomic<bool> stop{false};
    std::thread worker([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            manager.AdjustUsedBytes(client, 1);
            manager.GetUsage(client);
            manager.GetWriteEndpoint(client);
        }
    });
    auto removed = manager.UnregisterClient(client);
    stop.store(true, std::memory_order_relaxed);
    worker.join();
    EXPECT_TRUE(removed.has_value());
    EXPECT_FALSE(manager.GetUsage(client).has_value());
}

TEST(LocalSsdMountLockTest, MovingOverHeldGuardReleasesPreviousClient) {
    LocalSsdMountLock mount_lock;
    auto guard = mount_lock.LockShared({1, 1});
    auto other = mount_lock.LockShared({1, 2});
    guard = std::move(other);
    EXPECT_EQ(mount_lock.EntryCountForTesting(), 1u);
    guard = {};
    EXPECT_EQ(mount_lock.EntryCountForTesting(), 0u);
}

TEST(LocalSsdMountLockTest,
     SharedGuardsRunConcurrentlyAndReclaimOnDestruction) {
    LocalSsdMountLock mount_lock;
    const UUID client_a{100, 101};
    {
        std::barrier both_locked(2);
        auto t1 = std::async(std::launch::async, [&] {
            auto guard = mount_lock.LockShared(client_a);
            both_locked.arrive_and_wait();
        });
        auto t2 = std::async(std::launch::async, [&] {
            auto guard = mount_lock.LockShared(client_a);
            both_locked.arrive_and_wait();
        });
        t1.get();
        t2.get();
    }
    EXPECT_EQ(mount_lock.EntryCountForTesting(), 0u);
}

TEST(LocalSsdMountLockTest,
     ExclusiveGuardBlocksSameClientWithoutBlockingOtherClients) {
    LocalSsdMountLock mount_lock;
    const UUID client_a{102, 103};
    const UUID client_b{104, 105};

    auto excl_a = mount_lock.LockExclusive(client_a);

    // Client B acquires both shared and exclusive without waiting on client A.
    auto shared_b = std::async(std::launch::async, [&] {
        auto guard = mount_lock.LockShared(client_b);
        return mount_lock.EntryCountForTesting();
    });
    ASSERT_EQ(std::future_status::ready,
              shared_b.wait_for(std::chrono::seconds(5)));
    EXPECT_GE(shared_b.get(), 1u);

    auto excl_b = std::async(std::launch::async, [&] {
        auto guard = mount_lock.LockExclusive(client_b);
    });
    ASSERT_EQ(std::future_status::ready,
              excl_b.wait_for(std::chrono::seconds(5)));
    excl_b.get();

    // Shared lock on client A waits until excl_a releases.
    std::promise<void> waiting;
    auto shared_a = std::async(std::launch::async, [&] {
        waiting.set_value();
        auto guard = mount_lock.LockShared(client_a);
    });
    waiting.get_future().wait();
    EXPECT_EQ(std::future_status::timeout,
              shared_a.wait_for(std::chrono::milliseconds(50)));

    {
        auto drop = std::move(excl_a);
    }
    ASSERT_EQ(std::future_status::ready,
              shared_a.wait_for(std::chrono::seconds(5)));
    shared_a.get();
    EXPECT_EQ(mount_lock.EntryCountForTesting(), 0u);
}

}  // namespace
}  // namespace mooncake
