#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "local_ssd/manager.h"
#include "local_ssd/mount_lock.h"
#include "local_ssd/task_dispatcher.h"

namespace mooncake {
namespace {

using Clock = std::chrono::system_clock;
using SteadyClock = std::chrono::steady_clock;

OffloadTaskItem Offload(std::string tenant, std::string key, int64_t size) {
    return OffloadTaskItem{.tenant_id = std::move(tenant),
                           .key = std::move(key),
                           .size = size,
                           .token = {}};
}

// Untracked, as write-through and plain offload-on-evict queue.
OffloadEnqueueOptions Untracked(size_t pending_limit = 10) {
    return {.pending_limit = pending_limit};
}

// Counted, as an async offload-on-evict copy.
OffloadEnqueueOptions Counted(size_t max_inflight,
                              std::chrono::milliseconds stall_window = {},
                              Clock::time_point expires_at = {}) {
    return {.pending_limit = 100,
            .track = true,
            .max_inflight = max_inflight,
            .stall_window = stall_window,
            .expires_at = expires_at};
}

tl::expected<uint64_t, ErrorCode> Enqueue(
    LocalSsdTaskDispatcher& dispatcher, std::vector<UUID> clients,
    OffloadTaskItem task, const OffloadEnqueueOptions& options) {
    return dispatcher.EnqueueOffload(clients, std::move(task), options);
}

// A detached source the dispatcher can hold without a real Replica: it only
// moves and drops references. `watch` expires once the last one goes.
LocalSsdTaskDispatcher::DetachedSource FakeSource(std::weak_ptr<int>& watch) {
    auto owner = std::make_shared<int>(0);
    watch = owner;
    return owner;
}

LocalSsdTaskDispatcher::ClientOffloadState StateOf(
    const LocalSsdTaskDispatcher& dispatcher, const UUID& client,
    const TenantId* tenant_id = nullptr) {
    for (const auto& state : dispatcher.GetOffloadStates(tenant_id)) {
        if (state.client_id == client) {
            return state;
        }
    }
    ADD_FAILURE() << "client not registered";
    return {};
}

std::vector<std::string> KeysOf(
    const std::vector<LocalSsdTaskDispatcher::EndedOffload>& ended) {
    std::vector<std::string> keys;
    for (const auto& offload : ended) {
        keys.push_back(offload.key);
    }
    std::sort(keys.begin(), keys.end());
    return keys;
}

PromotionTaskItem Promotion(std::string tenant, std::string key, int64_t size) {
    return PromotionTaskItem{
        .tenant_id = std::move(tenant), .key = std::move(key), .size = size};
}

TEST(LocalSsdTaskDispatcherTest,
     OffloadsAreTenantScopedDeduplicatedAndLimited) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("tenant-a", "key", 1),
                        Untracked(2))
                    .has_value());
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("tenant-b", "key", 2),
                        Untracked(2))
                    .has_value());
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("tenant-a", "key", 3),
                        Untracked(3))
                    .error() == ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("tenant-c", "key", 3),
                        Untracked(2))
                    .error() == ErrorCode::KEYS_ULTRA_LIMIT);

    EXPECT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("tenant-a"), "key"), 1u);
    EXPECT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("tenant-a"), "key"), 0u);
    auto tasks = dispatcher.SetOffloadingAndTakePending(client, true);
    ASSERT_TRUE(tasks.has_value());
    ASSERT_EQ(tasks->size(), 1);
    EXPECT_EQ(tasks->front(), Offload("tenant-b", "key", 2));
    auto empty = dispatcher.SetOffloadingAndTakePending(client, true);
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->empty());
}

TEST(LocalSsdTaskDispatcherTest, DisabledOffloadingDrainsPendingTasks) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("tenant", "key", 1),
                        Untracked(10))
                    .has_value());
    auto tasks = dispatcher.SetOffloadingAndTakePending(client, false);
    ASSERT_TRUE(tasks.has_value());
    ASSERT_EQ(tasks->size(), 1);
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("tenant", "next", 2),
                        Untracked(10))
                    .error() == ErrorCode::UNABLE_OFFLOADING);
}

TEST(LocalSsdTaskDispatcherTest, PromotionsAreBatchedAndRemoveAllIsConsumed) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, false) == ErrorCode::OK);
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
}

TEST(LocalSsdTaskDispatcherTest, PromotionsAreDeliveredByRecency) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, false) == ErrorCode::OK);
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
    ASSERT_TRUE(dispatcher.RegisterClient(client, false) == ErrorCode::OK);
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

std::vector<std::string> Keys(const std::vector<OffloadTaskItem>& tasks) {
    std::vector<std::string> keys;
    keys.reserve(tasks.size());
    for (const auto& task : tasks) keys.push_back(task.key);
    return keys;
}

// offload_ordered_buckets: offload tasks come out in enqueue order, so the
// keys of one put stay adjacent and the store packs them into one bucket.
TEST(LocalSsdTaskDispatcherTest, OrderedOffloadsAreDeliveredInEnqueueOrder) {
    LocalSsdTaskDispatcher dispatcher(/*ordered_offloads=*/true);
    const UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    // Neither name order nor insertion into a hash map matches this order.
    std::vector<std::string> enqueued;
    for (int i = 0; i < 50; ++i) {
        enqueued.push_back("k" + std::to_string((i * 37) % 50));
        ASSERT_TRUE(Enqueue(dispatcher, {client},
                            Offload("t", enqueued.back(), i), Untracked(1000))
                        .has_value());
    }
    // A removed key is skipped, a key removed and enqueued again goes last,
    // and a duplicate enqueue is still rejected.
    ASSERT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("t"), enqueued[3]), 1u);
    ASSERT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("t"), enqueued[10]), 1u);
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", enqueued[10], 10),
                        Untracked(1000))
                    .has_value());
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", enqueued[5], 5),
                        Untracked(1000))
                    .error() == ErrorCode::OBJECT_ALREADY_EXISTS);

    std::vector<OffloadTaskItem> expected;
    for (int i = 0; i < 50; ++i) {
        if (i == 3 || i == 10) continue;
        expected.push_back(Offload("t", enqueued[i], i));
    }
    expected.push_back(Offload("t", enqueued[10], 10));
    EXPECT_EQ(dispatcher.SetOffloadingAndTakePending(client, true).value(),
              expected);
    EXPECT_TRUE(
        dispatcher.SetOffloadingAndTakePending(client, true).value().empty());

    // The next take starts a fresh order, across tenants too.
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t2", "z", 1), Untracked(1000))
            .has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "a", 2), Untracked(1000))
            .has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t2", "a", 3), Untracked(1000))
            .has_value());
    EXPECT_EQ(dispatcher.SetOffloadingAndTakePending(client, false).value(),
              (std::vector<OffloadTaskItem>{Offload("t2", "z", 1),
                                            Offload("t", "a", 2),
                                            Offload("t2", "a", 3)}));
}

// Enqueue/remove churn between two takes: each queued task comes out once, at
// the place of its latest enqueue, also when that is between other tasks and
// when the same key is enqueued again many times.
TEST(LocalSsdTaskDispatcherTest,
     OrderedOffloadsKeepLatestEnqueueOrderUnderChurn) {
    constexpr size_t kLimit = 8;
    LocalSsdTaskDispatcher dispatcher(/*ordered_offloads=*/true);
    const UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", "first", 0),
                        Untracked(kLimit))
                    .has_value());
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", "moved", 0),
                        Untracked(kLimit))
                    .has_value());
    for (int round = 0; round < 200; ++round) {
        const std::string key = "churn" + std::to_string(round);
        ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", key, 1),
                            Untracked(kLimit))
                        .has_value());
        ASSERT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("t"), key), 1u);
        // "moved" is removed and enqueued again in every round.
        ASSERT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("t"), "moved"), 1u);
        ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", "moved", round),
                            Untracked(kLimit))
                        .has_value());
    }
    for (int i = 0; i < 5; ++i) {
        ASSERT_TRUE(Enqueue(dispatcher, {client},
                            Offload("t", "live" + std::to_string(i), i),
                            Untracked(kLimit))
                        .has_value());
    }
    EXPECT_EQ(dispatcher.SetOffloadingAndTakePending(client, true).value(),
              (std::vector<OffloadTaskItem>{
                  Offload("t", "first", 0), Offload("t", "moved", 199),
                  Offload("t", "live0", 0), Offload("t", "live1", 1),
                  Offload("t", "live2", 2), Offload("t", "live3", 3),
                  Offload("t", "live4", 4)}));
    EXPECT_TRUE(
        dispatcher.SetOffloadingAndTakePending(client, true).value().empty());
}

// Flag off (the default): the same tasks as before, in the map's iteration
// order, as on main; the take does not sort. A hash map with the same scoped
// keys, inserted and erased in the same sequence, iterates in that order.
TEST(LocalSsdTaskDispatcherTest, UnorderedOffloadsDeliverTheSameSet) {
    LocalSsdTaskDispatcher dispatcher;
    const UUID client{1, 1};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    std::unordered_map<std::string, std::string> mirror;
    std::vector<std::string> enqueued;
    for (int i = 0; i < 20; ++i) {
        enqueued.push_back("k" + std::to_string(i));
        ASSERT_TRUE(Enqueue(dispatcher, {client},
                            Offload("t", enqueued.back(), i), Untracked(1000))
                        .has_value());
        mirror.emplace(TenantId("t").MakeScopedKey(enqueued.back()),
                       enqueued.back());
    }
    ASSERT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("t"), "k7"), 1u);
    mirror.erase(TenantId("t").MakeScopedKey("k7"));
    enqueued.erase(enqueued.begin() + 7);
    std::vector<std::string> map_order;
    for (const auto& [scoped_key, key] : mirror) map_order.push_back(key);
    // Not the enqueue order, so a sorted take would fail the check below.
    ASSERT_NE(map_order, enqueued);
    auto keys =
        Keys(dispatcher.SetOffloadingAndTakePending(client, true).value());
    EXPECT_EQ(keys, map_order);
    std::sort(keys.begin(), keys.end());
    std::sort(enqueued.begin(), enqueued.end());
    EXPECT_EQ(keys, enqueued);
    EXPECT_TRUE(
        dispatcher.SetOffloadingAndTakePending(client, true).value().empty());
}

// The dispatcher hands the setting to every client's queue, tracked offloads
// included, and a cancelled mirror leaves no gap in the order.
TEST(LocalSsdTaskDispatcherTest, OrderedOffloadsApplyToEveryClient) {
    LocalSsdTaskDispatcher dispatcher(/*ordered_offloads=*/true);
    EXPECT_TRUE(dispatcher.ordered_offloads());
    EXPECT_FALSE(LocalSsdTaskDispatcher().ordered_offloads());
    const UUID client_a{1, 2};
    const UUID client_b{3, 4};
    ASSERT_TRUE(dispatcher.RegisterClient(client_a, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(client_b, true) == ErrorCode::OK);
    const std::vector<std::string> order{"m", "c", "x", "a", "q", "b"};
    for (size_t i = 0; i < order.size(); ++i) {
        // Mirrored to both clients; every other one tracked and counted, as
        // async offload-on-evict queues it.
        ASSERT_TRUE(Enqueue(dispatcher, {client_a, client_b},
                            Offload("t", order[i], 1),
                            i % 2 == 0 ? Untracked(100) : Counted(100))
                        .has_value());
    }
    ASSERT_TRUE(dispatcher.CancelOffloadsIfAllPending({client_a, client_b},
                                                      TenantId("t"), "x"));
    const std::vector<std::string> expected{"m", "c", "a", "q", "b"};
    for (const auto& client : {client_a, client_b}) {
        auto tasks = dispatcher.SetOffloadingAndTakePending(client, true);
        ASSERT_TRUE(tasks.has_value());
        EXPECT_EQ(Keys(*tasks), expected);
        // The tracked ones ("c", "a", "b") went in flight.
        EXPECT_EQ(StateOf(dispatcher, client).inflight_objects, 3u);
    }
}

TEST(LocalSsdManagerTest, ManagesRegistrationCapacityUsageAndWriteEndpoints) {
    LocalSsdManager manager;
    UUID client{1, 2};
    UUID no_endpoint_client{3, 4};
    EXPECT_FALSE(manager.RegisterClient(client).has_value());
    EXPECT_TRUE(manager.HasClient(client));
    EXPECT_FALSE(manager.GetWriteEndpoint(client).has_value());
    EXPECT_FALSE(manager.RegisterClient(client, "ep-1:9000").has_value());
    EXPECT_EQ(manager.GetWriteEndpoint(client), "ep-1:9000");
    EXPECT_FALSE(manager.RegisterClient(client).has_value());
    EXPECT_EQ(manager.GetWriteEndpoint(client), "ep-1:9000");
    EXPECT_FALSE(manager.RegisterClient(no_endpoint_client).has_value());

    constexpr auto kStrict = LocalDiskCapacityPolicy::kStrictFree;
    constexpr auto kEvict = LocalDiskCapacityPolicy::kAllowEviction;
    constexpr auto kWriter = LocalDiskOwnerScope::kWriterOnly;
    EXPECT_EQ(manager.GetWriteEndpointClients(), std::vector<UUID>{client});
    ASSERT_TRUE(manager.ReportCapacity(no_endpoint_client, 1024));
    EXPECT_FALSE(manager.Reserve(no_endpoint_client, 1, kStrict, kWriter));
    EXPECT_FALSE(manager.Reserve(client, 1, kEvict, kWriter));
    const auto unchanged = manager.GetUsage(no_endpoint_client);
    ASSERT_TRUE(unchanged.has_value());
    EXPECT_EQ(unchanged->used_bytes, 0);

    auto change = manager.ReportCapacity(client, 1024);
    ASSERT_TRUE(change.has_value());
    EXPECT_EQ(change->previous_bytes, 0);
    EXPECT_EQ(change->current_bytes, 1024);
    auto res = manager.Reserve(client, 600, kStrict, kWriter);
    ASSERT_TRUE(res);
    EXPECT_EQ(res->write_endpoint, "ep-1:9000");
    auto held_mount = res->mount;
    res->Disarm();
    EXPECT_FALSE(manager.Reserve(client, 500, kStrict, kWriter));
    EXPECT_TRUE(manager.AdjustUsedBytes(client, -300));
    auto usage = manager.GetUsage(client);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->total_capacity_bytes, 1024);
    EXPECT_EQ(usage->used_bytes, 300);

    auto reported_capacity = manager.UnregisterClient(client);
    ASSERT_TRUE(reported_capacity.has_value());
    EXPECT_EQ(*reported_capacity, 1024);
    EXPECT_FALSE(held_mount->valid.load(std::memory_order_acquire));
    EXPECT_FALSE(manager.HasClient(client));
    EXPECT_FALSE(manager.GetUsage(client).has_value());
    EXPECT_FALSE(manager.GetWriteEndpoint(client).has_value());
    EXPECT_FALSE(manager.AdjustUsedBytes(client, 1));
    EXPECT_FALSE(manager.Reserve(client, 1, kStrict, kWriter));
    EXPECT_TRUE(manager.GetWriteEndpointClients().empty());
}

TEST(LocalSsdManagerTest, ReservePoliciesLivenessAndMountIsolation) {
    constexpr auto kStrict = LocalDiskCapacityPolicy::kStrictFree;
    constexpr auto kEvict = LocalDiskCapacityPolicy::kAllowEviction;
    constexpr auto kWriterOnly = LocalDiskOwnerScope::kWriterOnly;
    constexpr auto kAnyEligible = LocalDiskOwnerScope::kAnyEligible;
    LocalSsdManager manager;
    UUID writer{10, 1};
    UUID peer{10, 2};
    const auto now = ClientLivenessRecord::Clock::now();
    auto writer_session = std::make_shared<ClientLivenessRecord>(writer, now);
    auto peer_session = std::make_shared<ClientLivenessRecord>(peer, now);
    EXPECT_FALSE(manager.RegisterClient(writer, "ep-w:9000", writer_session)
                     .has_value());
    EXPECT_FALSE(
        manager.RegisterClient(peer, "ep-p:9000", peer_session).has_value());
    ASSERT_TRUE(manager.ReportCapacity(writer, 1024));
    ASSERT_TRUE(manager.ReportCapacity(peer, 4096));

    {
        auto transient = manager.Reserve(writer, 800, kStrict, kWriterOnly);
        ASSERT_TRUE(transient);
        EXPECT_EQ(manager.GetUsage(writer)->used_bytes, 800);
    }
    EXPECT_EQ(manager.GetUsage(writer)->used_bytes, 0);

    {
        auto writer_hold = manager.Reserve(writer, 800, kStrict, kWriterOnly);
        ASSERT_TRUE(writer_hold);
        EXPECT_FALSE(manager.Reserve(writer, 500, kStrict, kWriterOnly));
        auto peer_fallback =
            manager.Reserve(writer, 500, kStrict, kAnyEligible);
        ASSERT_TRUE(peer_fallback && peer_fallback->owner == peer);
        auto overcommit = manager.Reserve(writer, 600, kEvict, kWriterOnly);
        ASSERT_TRUE(overcommit && overcommit->owner == writer);
        EXPECT_EQ(manager.GetUsage(writer)->used_bytes, 1400);
        EXPECT_FALSE(manager.Reserve(writer, 1025, kEvict, kWriterOnly));

        ASSERT_EQ(writer_session->Evaluate(now + std::chrono::seconds(10),
                                           std::chrono::seconds(1),
                                           std::chrono::hours(1)),
                  ClientLivenessTransition::BECAME_SUSPECTED);
        EXPECT_TRUE(writer_session->ShouldRetainResources());
        EXPECT_FALSE(manager.GetMountState(writer)->IsServing());
        EXPECT_FALSE(manager.Reserve(writer, 64, kEvict, kWriterOnly));
        auto skip_suspected =
            manager.Reserve(writer, 64, kStrict, kAnyEligible);
        ASSERT_TRUE(skip_suspected && skip_suspected->owner == peer);

        auto replacement_session =
            std::make_shared<ClientLivenessRecord>(writer, now);
        EXPECT_EQ(manager.RegisterClient(writer, "", replacement_session),
                  1024);
        EXPECT_FALSE(manager.GetWriteEndpoint(writer).has_value());
        EXPECT_FALSE(
            manager.RegisterClient(writer, "ep-w:9001", replacement_session)
                .has_value());
        EXPECT_EQ(manager.GetWriteEndpoint(writer), "ep-w:9001");
        EXPECT_EQ(manager.GetUsage(writer)->total_capacity_bytes, 0);
        ASSERT_TRUE(manager.ReportCapacity(writer, 1024));
        EXPECT_EQ(manager.GetUsage(writer)->used_bytes, 0);
    }
    EXPECT_EQ(manager.GetUsage(writer)->used_bytes, 0);
}

TEST(LocalSsdManagerTest, UnregisterSerializesWithConcurrentOperations) {
    LocalSsdManager manager;
    UUID client{3, 4};
    EXPECT_FALSE(manager.RegisterClient(client, "ep-2:9000").has_value());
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

TEST(LocalSsdTaskDispatcherTest, TouchPromotionIsClientScoped) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{7, 8};
    UUID other{9, 10};
    ASSERT_TRUE(dispatcher.RegisterClient(client, false) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(other, false) == ErrorCode::OK);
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

TEST(LocalSsdTaskDispatcherTest, CancelsOffloadMirrorsOnlyWhenAllArePending) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client_a{10, 11};
    UUID client_b{12, 13};
    ASSERT_TRUE(dispatcher.RegisterClient(client_a, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(client_b, true) == ErrorCode::OK);

    const auto enqueue_mirrors = [&] {
        ASSERT_TRUE(Enqueue(dispatcher, {client_a}, Offload("tenant", "key", 1),
                            Untracked())
                        .has_value());
        ASSERT_TRUE(Enqueue(dispatcher, {client_b}, Offload("tenant", "key", 1),
                            Untracked())
                        .has_value());
    };

    enqueue_mirrors();
    auto claimed = dispatcher.SetOffloadingAndTakePending(client_b, true);
    ASSERT_TRUE(claimed.has_value());
    ASSERT_EQ(claimed->size(), 1);
    EXPECT_FALSE(dispatcher.CancelOffloadsIfAllPending(
        {client_a, client_b}, TenantId("tenant"), "key"));
    auto still_pending = dispatcher.SetOffloadingAndTakePending(client_a, true);
    ASSERT_TRUE(still_pending.has_value());
    ASSERT_EQ(still_pending->size(), 1);

    enqueue_mirrors();
    EXPECT_TRUE(dispatcher.CancelOffloadsIfAllPending(
        {client_b, client_a}, TenantId("tenant"), "key"));
    EXPECT_TRUE(
        dispatcher.SetOffloadingAndTakePending(client_a, true)->empty());
    EXPECT_TRUE(
        dispatcher.SetOffloadingAndTakePending(client_b, true)->empty());
}

TEST(LocalSsdTaskDispatcherTest, UntrackedOffloadIsForgottenOnceTaken) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{20, 21};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);

    auto token =
        Enqueue(dispatcher, {client}, Offload("t", "key", 64), Untracked());
    ASSERT_TRUE(token.has_value());
    EXPECT_EQ(*token, 0u);
    // Not counted toward the client's offload state.
    EXPECT_EQ(StateOf(dispatcher, client).objects(), 0u);

    auto taken = dispatcher.SetOffloadingAndTakePending(client, true);
    ASSERT_TRUE(taken.has_value());
    ASSERT_EQ(taken->size(), 1u);
    EXPECT_FALSE(taken->front().token.has_value());
    // Nothing is in flight: the key may be queued again, and a report ends
    // nothing.
    EXPECT_FALSE(dispatcher.CompleteOffload(client, TenantId("t"), "key", 0));
    EXPECT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "key", 64), Untracked())
            .has_value());
}

TEST(LocalSsdTaskDispatcherTest, TrackedOffloadStaysInFlightUntilReported) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{22, 23};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);

    auto token = Enqueue(dispatcher, {client}, Offload("t", "key", 64),
                         Counted(/*max_inflight=*/4));
    ASSERT_TRUE(token.has_value());
    EXPECT_NE(*token, 0u);
    auto state = StateOf(dispatcher, client);
    EXPECT_EQ(state.pending_objects, 1u);
    EXPECT_EQ(state.pending_bytes, 64u);
    EXPECT_EQ(state.inflight_objects, 0u);

    // Pending -> in flight, handed over with its token.
    auto taken = dispatcher.SetOffloadingAndTakePending(client, true);
    ASSERT_TRUE(taken.has_value());
    ASSERT_EQ(taken->size(), 1u);
    EXPECT_EQ(taken->front().token.value_or(0), *token);
    state = StateOf(dispatcher, client);
    EXPECT_EQ(state.pending_objects, 0u);
    EXPECT_EQ(state.inflight_objects, 1u);
    EXPECT_EQ(state.inflight_bytes, 64u);
    EXPECT_TRUE(dispatcher.SetOffloadingAndTakePending(client, true)->empty());

    // The key cannot be queued again while its copy is in flight.
    EXPECT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "key", 64), Untracked())
            .error() == ErrorCode::OBJECT_ALREADY_EXISTS);

    // Only its own token (or none, from an older store) ends it.
    EXPECT_FALSE(
        dispatcher.CompleteOffload(client, TenantId("t"), "key", *token + 1));
    EXPECT_FALSE(
        dispatcher.CompleteOffload(client, TenantId("other"), "key", *token));
    EXPECT_TRUE(
        dispatcher.CompleteOffload(client, TenantId("t"), "key", *token));
    EXPECT_FALSE(
        dispatcher.CompleteOffload(client, TenantId("t"), "key", *token));
    EXPECT_EQ(StateOf(dispatcher, client).objects(), 0u);
}

TEST(LocalSsdTaskDispatcherTest,
     CompleteOffloadWithoutTokenEndsAnyTrackedCopy) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{24, 25};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);

    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "flying", 1), Counted(4))
            .has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 1u);
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "pending", 1), Counted(4))
            .has_value());
    EXPECT_TRUE(dispatcher.CompleteOffload(client, TenantId("t"), "flying", 0));
    // A rescan can report a copy before a heartbeat hands it over.
    EXPECT_TRUE(
        dispatcher.CompleteOffload(client, TenantId("t"), "pending", 0));
    EXPECT_EQ(StateOf(dispatcher, client).objects(), 0u);
    EXPECT_TRUE(dispatcher.SetOffloadingAndTakePending(client, true)->empty());
}

TEST(LocalSsdTaskDispatcherTest, CountedOffloadsAreBoundedPerClient) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{26, 27};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);

    auto first =
        Enqueue(dispatcher, {client}, Offload("t", "k1", 10), Counted(2));
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "k2", 10), Counted(2))
            .has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 2u);
    // Two in flight fill a room of two; pending would count the same.
    EXPECT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "k3", 10), Counted(2))
            .error() == ErrorCode::KEYS_ULTRA_LIMIT);
    // A tracked copy that is not counted (a weight move) is not bounded and
    // does not take room.
    auto move = Enqueue(dispatcher, {client}, Offload("t", "weights", 1000),
                        Counted(/*max_inflight=*/0));
    ASSERT_TRUE(move.has_value());
    EXPECT_NE(*move, 0u);
    EXPECT_EQ(StateOf(dispatcher, client).objects(), 2u);
    EXPECT_EQ(StateOf(dispatcher, client).bytes(), 20u);

    ASSERT_TRUE(
        dispatcher.CompleteOffload(client, TenantId("t"), "k1", *first));
    EXPECT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "k3", 10), Counted(2))
            .has_value());
    // The queue's own limit still applies to every pending entry.
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("t", "k4", 10),
                        Untracked(/*pending_limit=*/2))
                    .error() == ErrorCode::KEYS_ULTRA_LIMIT);
}

TEST(LocalSsdTaskDispatcherTest, StalledClientRefusesCountedOffloads) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{28, 29};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    constexpr auto kLongWindow = std::chrono::hours(1);
    constexpr auto kShortWindow = std::chrono::milliseconds(1);

    const auto before_first = SteadyClock::now();
    auto token = Enqueue(dispatcher, {client}, Offload("t", "k1", 10),
                         Counted(8, kLongWindow));
    ASSERT_TRUE(token.has_value());
    // The first counted offload starts the clock.
    EXPECT_GE(StateOf(dispatcher, client).last_progress, before_first);
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 1u);

    // With nothing reported for longer than the window, the client counts
    // as stalled. Re-offering the queued key leaves the queue unchanged:
    // the stall check comes before the duplicate check.
    const auto deadline = SteadyClock::now() + std::chrono::seconds(10);
    ErrorCode err = ErrorCode::OK;
    do {
        auto again = Enqueue(dispatcher, {client}, Offload("t", "k1", 10),
                             Counted(8, kShortWindow));
        ASSERT_FALSE(again.has_value());
        err = again.error();
    } while (err == ErrorCode::OBJECT_ALREADY_EXISTS &&
             SteadyClock::now() < deadline);
    EXPECT_TRUE(err == ErrorCode::KEYS_ULTRA_LIMIT);
    // The window is the caller's; a longer one still admits.
    EXPECT_TRUE(Enqueue(dispatcher, {client}, Offload("t", "k2", 10),
                        Counted(8, kLongWindow))
                    .has_value());

    // A reported copy is progress.
    const auto before_report = SteadyClock::now();
    ASSERT_TRUE(
        dispatcher.CompleteOffload(client, TenantId("t"), "k1", *token));
    EXPECT_GE(StateOf(dispatcher, client).last_progress, before_report);
}

TEST(LocalSsdTaskDispatcherTest, EnqueueIsAllOrNoneAcrossClients) {
    LocalSsdTaskDispatcher dispatcher;
    UUID a{30, 31};
    UUID b{32, 33};
    UUID disabled{34, 35};
    ASSERT_TRUE(dispatcher.RegisterClient(a, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(b, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(disabled, false) == ErrorCode::OK);

    EXPECT_TRUE(
        Enqueue(dispatcher, {a, disabled}, Offload("t", "key", 1), Counted(1))
            .error() == ErrorCode::UNABLE_OFFLOADING);
    EXPECT_TRUE(Enqueue(dispatcher, {a, UUID{99, 99}}, Offload("t", "key", 1),
                        Counted(1))
                    .error() == ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_TRUE(
        Enqueue(dispatcher, {}, Offload("t", "key", 1), Counted(1)).error() ==
        ErrorCode::INVALID_PARAMS);
    // Fill b's room: a is then refused too.
    ASSERT_TRUE(Enqueue(dispatcher, {b}, Offload("t", "other", 1), Counted(1))
                    .has_value());
    EXPECT_TRUE(Enqueue(dispatcher, {a, b}, Offload("t", "key", 1), Counted(1))
                    .error() == ErrorCode::KEYS_ULTRA_LIMIT);
    EXPECT_EQ(StateOf(dispatcher, a).objects(), 0u);
    EXPECT_TRUE(dispatcher.SetOffloadingAndTakePending(a, true)->empty());

    // Admitted: every client holds the copy under one token.
    auto token =
        Enqueue(dispatcher, {a, b}, Offload("t", "key", 1), Counted(2));
    ASSERT_TRUE(token.has_value());
    auto taken_a = dispatcher.SetOffloadingAndTakePending(a, true);
    auto taken_b = dispatcher.SetOffloadingAndTakePending(b, true);
    ASSERT_EQ(taken_a->size(), 1u);
    ASSERT_EQ(taken_b->size(), 2u);
    EXPECT_EQ(taken_a->front().token.value_or(0), *token);
}

TEST(LocalSsdTaskDispatcherTest, DetachedSourceLivesUntilTheLastCopyEnds) {
    LocalSsdTaskDispatcher dispatcher;
    UUID copying{40, 41};
    UUID queued{42, 43};
    ASSERT_TRUE(dispatcher.RegisterClient(copying, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(queued, true) == ErrorCode::OK);
    auto token = Enqueue(dispatcher, {copying, queued}, Offload("t", "key", 8),
                         Counted(4));
    ASSERT_TRUE(token.has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(copying, true)->size(),
              1u);

    std::weak_ptr<int> watch;
    auto detached = dispatcher.DetachOffloadSource(
        std::vector<UUID>{copying, queued}, TenantId("t"), "key", *token,
        FakeSource(watch), Clock::time_point{});
    EXPECT_EQ(detached.held_by, 1u);
    EXPECT_EQ(detached.dropped, 1u);
    // The copy still reading it keeps it; the pending one is gone.
    EXPECT_FALSE(watch.expired());
    EXPECT_EQ(StateOf(dispatcher, copying).detached_sources, 1u);
    EXPECT_EQ(StateOf(dispatcher, queued).objects(), 0u);
    EXPECT_TRUE(dispatcher.SetOffloadingAndTakePending(queued, true)->empty());

    // Another copy's token does not touch it.
    EXPECT_FALSE(
        dispatcher.CompleteOffload(copying, TenantId("t"), "key", *token + 1));
    EXPECT_FALSE(watch.expired());
    EXPECT_TRUE(
        dispatcher.CompleteOffload(copying, TenantId("t"), "key", *token));
    EXPECT_TRUE(watch.expired());
    EXPECT_EQ(StateOf(dispatcher, copying).detached_sources, 0u);
}

TEST(LocalSsdTaskDispatcherTest,
     DetachWithNoCopyInFlightLeavesTheLastReference) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{44, 45};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    auto token =
        Enqueue(dispatcher, {client}, Offload("t", "key", 8), Counted(4));
    ASSERT_TRUE(token.has_value());

    std::weak_ptr<int> watch;
    auto detached = dispatcher.DetachOffloadSource(
        std::vector<UUID>{client, UUID{98, 98}}, TenantId("t"), "key", *token,
        FakeSource(watch), Clock::time_point{});
    EXPECT_EQ(detached.held_by, 0u);
    EXPECT_EQ(detached.dropped, 1u);
    EXPECT_TRUE(watch.expired());
    EXPECT_EQ(StateOf(dispatcher, client).objects(), 0u);
}

TEST(LocalSsdTaskDispatcherTest, UnregisterClientEndsItsTrackedOffloads) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{50, 51};
    UUID other{52, 53};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(other, true) == ErrorCode::OK);

    auto flying = Enqueue(dispatcher, {client, other},
                          Offload("t", "flying", 8), Counted(4));
    ASSERT_TRUE(flying.has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 1u);
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(other, true)->size(), 1u);
    std::weak_ptr<int> watch;
    ASSERT_EQ(dispatcher
                  .DetachOffloadSource(std::vector<UUID>{client, other},
                                       TenantId("t"), "flying", *flying,
                                       FakeSource(watch), Clock::time_point{})
                  .held_by,
              2u);
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "pending", 8), Counted(4))
            .has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "weights", 8), Counted(0))
            .has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "untracked", 8), Untracked())
            .has_value());

    auto ended_offloads = dispatcher.UnregisterClient(client);
    ASSERT_TRUE(ended_offloads.has_value());
    EXPECT_EQ(KeysOf(*ended_offloads),
              (std::vector<std::string>{"flying", "pending", "weights"}));
    for (const auto& ended : *ended_offloads) {
        EXPECT_EQ(ended.client_id, client);
        EXPECT_EQ(ended.tenant_id.value(), "t");
        EXPECT_NE(ended.token, 0u);
        if (ended.key == "flying") {
            EXPECT_EQ(ended.token, *flying);
        }
    }
    // The other copy still holds the source.
    EXPECT_FALSE(watch.expired());
    ASSERT_TRUE(dispatcher.CompleteOffload(other, TenantId("t"), "flying", 0));
    EXPECT_TRUE(watch.expired());
    EXPECT_FALSE(dispatcher.UnregisterClient(client).has_value());
}

TEST(LocalSsdTaskDispatcherTest, ReapExpiredOffloadsEndsDueEntries) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{60, 61};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    const auto base = Clock::now();

    auto flying = Enqueue(dispatcher, {client}, Offload("t", "flying", 8),
                          Counted(8, {}, base + std::chrono::seconds(30)));
    ASSERT_TRUE(flying.has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 1u);
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("t", "pending", 8),
                        Counted(8, {}, base + std::chrono::seconds(20)))
                    .has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "forever", 8), Counted(8))
            .has_value());
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "untracked", 8), Untracked())
            .has_value());
    // A detached source brings the in-flight deadline forward.
    std::weak_ptr<int> watch;
    ASSERT_EQ(dispatcher
                  .DetachOffloadSource(std::vector<UUID>{client}, TenantId("t"),
                                       "flying", *flying, FakeSource(watch),
                                       base + std::chrono::seconds(10))
                  .held_by,
              1u);

    EXPECT_TRUE(dispatcher.ReapExpiredOffloads(base).empty());
    auto ended =
        dispatcher.ReapExpiredOffloads(base + std::chrono::seconds(10));
    EXPECT_EQ(KeysOf(ended), std::vector<std::string>{"flying"});
    EXPECT_TRUE(watch.expired());
    ended = dispatcher.ReapExpiredOffloads(base + std::chrono::hours(1));
    EXPECT_EQ(KeysOf(ended), std::vector<std::string>{"pending"});

    auto state = StateOf(dispatcher, client);
    EXPECT_EQ(state.pending_objects, 1u);  // forever
    EXPECT_EQ(state.inflight_objects, 0u);
    EXPECT_EQ(state.detached_sources, 0u);
    EXPECT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 2u);
}

TEST(LocalSsdTaskDispatcherTest, OffloadStatesFilterByTenant) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{70, 71};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("a", "k1", 100), Counted(8))
            .has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 1u);
    ASSERT_TRUE(
        Enqueue(dispatcher, {client}, Offload("a", "k2", 10), Counted(8))
            .has_value());
    ASSERT_TRUE(Enqueue(dispatcher, {client}, Offload("b", "k1", 1), Counted(8))
                    .has_value());

    const TenantId tenant_a("a");
    const TenantId tenant_b("b");
    const TenantId tenant_c("c");
    auto all = StateOf(dispatcher, client);
    EXPECT_TRUE(all.offloading_enabled);
    EXPECT_EQ(all.inflight_bytes, 100u);
    EXPECT_EQ(all.pending_bytes, 11u);
    auto a = StateOf(dispatcher, client, &tenant_a);
    EXPECT_EQ(a.inflight_objects, 1u);
    EXPECT_EQ(a.inflight_bytes, 100u);
    EXPECT_EQ(a.pending_objects, 1u);
    EXPECT_EQ(a.pending_bytes, 10u);
    auto b = StateOf(dispatcher, client, &tenant_b);
    EXPECT_EQ(b.inflight_objects, 0u);
    EXPECT_EQ(b.pending_bytes, 1u);
    EXPECT_EQ(StateOf(dispatcher, client, &tenant_c).objects(), 0u);
}

TEST(LocalSsdTaskDispatcherTest, DisabledHeartbeatEndsPendingButKeepsInFlight) {
    LocalSsdTaskDispatcher dispatcher;
    UUID client{80, 81};
    ASSERT_TRUE(dispatcher.RegisterClient(client, true) == ErrorCode::OK);
    auto flying =
        Enqueue(dispatcher, {client}, Offload("t", "flying", 8), Counted(8));
    ASSERT_TRUE(flying.has_value());
    ASSERT_EQ(dispatcher.SetOffloadingAndTakePending(client, true)->size(), 1u);
    auto pending =
        Enqueue(dispatcher, {client}, Offload("t", "pending", 8), Counted(8));
    ASSERT_TRUE(pending.has_value());

    // Handed back with its token, so the master ends it.
    auto ended = dispatcher.SetOffloadingAndTakePending(client, false);
    ASSERT_TRUE(ended.has_value());
    ASSERT_EQ(ended->size(), 1u);
    EXPECT_EQ(ended->front().key, "pending");
    EXPECT_EQ(ended->front().token.value_or(0), *pending);
    auto state = StateOf(dispatcher, client);
    EXPECT_FALSE(state.offloading_enabled);
    EXPECT_EQ(state.pending_objects, 0u);
    EXPECT_EQ(state.inflight_objects, 1u);
    EXPECT_TRUE(
        Enqueue(dispatcher, {client}, Offload("t", "next", 8), Counted(8))
            .error() == ErrorCode::UNABLE_OFFLOADING);
    // The copy already taken may still report.
    EXPECT_TRUE(
        dispatcher.CompleteOffload(client, TenantId("t"), "flying", *flying));
}

TEST(LocalSsdTaskDispatcherTest, ConcurrentLifecycleKeepsCountsConsistent) {
    LocalSsdTaskDispatcher dispatcher;
    UUID a{90, 91};
    UUID b{92, 93};
    ASSERT_TRUE(dispatcher.RegisterClient(a, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(b, true) == ErrorCode::OK);
    constexpr int kKeys = 2000;
    auto options = Counted(/*max_inflight=*/kKeys);
    options.pending_limit = kKeys;
    std::atomic<bool> producing{true};

    std::thread producer([&] {
        for (int i = 0; i < kKeys; ++i) {
            const std::string key = "k" + std::to_string(i);
            std::vector<UUID> owners =
                i % 3 == 0 ? std::vector<UUID>{a, b} : std::vector<UUID>{a};
            ASSERT_TRUE(
                dispatcher.EnqueueOffload(owners, Offload("t", key, 1), options)
                    .has_value());
            if (i % 5 == 0) {
                std::weak_ptr<int> watch;
                dispatcher.DetachOffloadSource(owners, TenantId("t"), key, 0,
                                               FakeSource(watch),
                                               Clock::time_point{});
            }
        }
        producing.store(false, std::memory_order_release);
    });
    auto store = [&](const UUID& client) {
        bool done = false;
        while (!done) {
            done = !producing.load(std::memory_order_acquire);
            auto taken = dispatcher.SetOffloadingAndTakePending(client, true);
            ASSERT_TRUE(taken.has_value());
            for (const auto& task : *taken) {
                dispatcher.CompleteOffload(client, TenantId("t"), task.key,
                                           task.token.value_or(0));
            }
        }
    };
    std::thread store_a(store, a);
    std::thread store_b(store, b);
    producer.join();
    store_a.join();
    store_b.join();

    for (const auto& state : dispatcher.GetOffloadStates()) {
        EXPECT_EQ(state.objects(), 0u);
        EXPECT_EQ(state.bytes(), 0u);
        EXPECT_EQ(state.detached_sources, 0u);
    }
    const auto backlog = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(backlog.queued_objects, 0u);
    EXPECT_EQ(backlog.queued_bytes, 0u);
    EXPECT_FALSE(backlog.oldest_enqueued_at.has_value());
    EXPECT_EQ(backlog.OldestPendingAgeMs(), 0u);
}

TEST(LocalSsdTaskDispatcherTest, OffloadQueueBacklogTracksEnqueueDrainAndAge) {
    LocalSsdTaskDispatcher dispatcher;
    auto empty = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(empty.queued_objects, 0u);
    EXPECT_EQ(empty.queued_bytes, 0u);
    EXPECT_FALSE(empty.oldest_enqueued_at.has_value());
    EXPECT_EQ(empty.OldestPendingAgeMs(), 0u);

    UUID a{110, 1};
    UUID b{110, 2};
    ASSERT_TRUE(dispatcher.RegisterClient(a, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(b, true) == ErrorCode::OK);

    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "k1", 4096), Untracked())
                    .has_value());
    const auto after_k1 = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(after_k1.queued_objects, 1u);
    EXPECT_EQ(after_k1.queued_bytes, 4096u);
    ASSERT_TRUE(after_k1.oldest_enqueued_at.has_value());
    EXPECT_EQ(after_k1.OldestPendingAgeMs(*after_k1.oldest_enqueued_at +
                                          std::chrono::milliseconds(250)),
              250u);
    EXPECT_EQ(after_k1.OldestPendingAgeMs(*after_k1.oldest_enqueued_at -
                                          std::chrono::milliseconds(10)),
              0u);

    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_TRUE(
        Enqueue(dispatcher, {a, b}, Offload("t", "k2", 8192), Counted(10))
            .has_value());
    const auto after_k2 = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(after_k2.queued_objects, 3u);
    EXPECT_EQ(after_k2.queued_bytes, 4096u + 2 * 8192u);
    ASSERT_TRUE(after_k2.oldest_enqueued_at.has_value());
    EXPECT_EQ(*after_k2.oldest_enqueued_at, *after_k1.oldest_enqueued_at);

    // Enqueue that would overflow per-client uint64_t pending_bytes_ is
    // rejected cleanly so per-client byte accounting stays exact.
    {
        LocalSsdTaskDispatcher overflow_dispatcher;
        UUID c{110, 99};
        ASSERT_TRUE(overflow_dispatcher.RegisterClient(c, true) ==
                    ErrorCode::OK);
        const int64_t kHuge = std::numeric_limits<int64_t>::max();
        ASSERT_TRUE(Enqueue(overflow_dispatcher, {c}, Offload("t", "h1", kHuge),
                            Untracked())
                        .has_value());
        ASSERT_TRUE(Enqueue(overflow_dispatcher, {c}, Offload("t", "h2", kHuge),
                            Untracked())
                        .has_value());
        EXPECT_TRUE(Enqueue(overflow_dispatcher, {c}, Offload("t", "h3", 2),
                            Untracked())
                        .error() == ErrorCode::KEYS_ULTRA_LIMIT);
        EXPECT_EQ(overflow_dispatcher.GetOffloadQueueBacklog().queued_objects,
                  2u);
        EXPECT_EQ(overflow_dispatcher.GetOffloadQueueBacklog().queued_bytes,
                  static_cast<uint64_t>(kHuge) * 2u);
        EXPECT_EQ(overflow_dispatcher.RemoveOffloadFromAll(TenantId("t"), "h1"),
                  1u);
        EXPECT_EQ(overflow_dispatcher.GetOffloadQueueBacklog().queued_bytes,
                  static_cast<uint64_t>(kHuge));
    }

    // Failed all-or-none enqueue (duplicate on client a) must not change
    // backlog accounting.
    EXPECT_TRUE(
        Enqueue(dispatcher, {a, b}, Offload("t", "k1", 9999), Untracked())
            .error() == ErrorCode::OBJECT_ALREADY_EXISTS);
    const auto after_rejected = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(after_rejected.queued_objects, 3u);
    EXPECT_EQ(after_rejected.queued_bytes, 4096u + 2 * 8192u);

    // Non-positive sizes count as 0 bytes (aligned with CountLocked / #5076).
    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "zero", 0), Untracked())
                    .has_value());
    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "neg", -128), Untracked())
                    .has_value());
    const auto after_non_pos = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(after_non_pos.queued_objects, 5u);
    EXPECT_EQ(after_non_pos.queued_bytes, 4096u + 2 * 8192u);

    // Draining client a leaves only client b's copy of k2 pending, so the
    // oldest pending timestamp advances past k1.
    auto drained_a = dispatcher.SetOffloadingAndTakePending(a, true);
    ASSERT_TRUE(drained_a.has_value());
    EXPECT_EQ(drained_a->size(), 4u);
    const auto after_drain_a = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(after_drain_a.queued_objects, 1u);
    EXPECT_EQ(after_drain_a.queued_bytes, 8192u);
    ASSERT_TRUE(after_drain_a.oldest_enqueued_at.has_value());
    EXPECT_GT(*after_drain_a.oldest_enqueued_at, *after_k1.oldest_enqueued_at);

    // Draining client b with offloading disabled also returns backlog to zero.
    auto drained_b = dispatcher.SetOffloadingAndTakePending(b, false);
    ASSERT_TRUE(drained_b.has_value());
    EXPECT_EQ(drained_b->size(), 1u);
    const auto after_drain_b = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(after_drain_b.queued_objects, 0u);
    EXPECT_EQ(after_drain_b.queued_bytes, 0u);
    EXPECT_FALSE(after_drain_b.oldest_enqueued_at.has_value());
    EXPECT_EQ(after_drain_b.OldestPendingAgeMs(), 0u);
}

TEST(LocalSsdTaskDispatcherTest,
     OffloadQueueBacklogTracksCancellationCompletionExpiryAndUnmount) {
    LocalSsdTaskDispatcher dispatcher;
    UUID a{111, 1};
    UUID b{111, 2};
    ASSERT_TRUE(dispatcher.RegisterClient(a, true) == ErrorCode::OK);
    ASSERT_TRUE(dispatcher.RegisterClient(b, true) == ErrorCode::OK);

    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "k1", 1000), Untracked())
                    .has_value());
    const auto t1 = *dispatcher.GetOffloadQueueBacklog().oldest_enqueued_at;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_TRUE(
        Enqueue(dispatcher, {a, b}, Offload("t", "k2", 2000), Untracked())
            .has_value());
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "k3", 3000), Untracked())
                    .has_value());

    // Cancelling the newest entry keeps the oldest timestamp unchanged.
    EXPECT_EQ(dispatcher.RemoveOffloadFromAll(TenantId("t"), "k3"), 1u);
    auto backlog = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(backlog.queued_objects, 3u);
    EXPECT_EQ(backlog.queued_bytes, 5000u);
    ASSERT_TRUE(backlog.oldest_enqueued_at.has_value());
    EXPECT_EQ(*backlog.oldest_enqueued_at, t1);

    // Partial-failure atomic cancel must leave backlog unchanged.
    EXPECT_FALSE(
        dispatcher.CancelOffloadsIfAllPending({a, b}, TenantId("t"), "k1"));
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 3u);

    // Cancelling the oldest entry advances oldest_enqueued_at to k2.
    EXPECT_TRUE(
        dispatcher.CancelOffloadsIfAllPending({a}, TenantId("t"), "k1"));
    backlog = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(backlog.queued_objects, 2u);
    EXPECT_EQ(backlog.queued_bytes, 4000u);
    ASSERT_TRUE(backlog.oldest_enqueued_at.has_value());
    EXPECT_GT(*backlog.oldest_enqueued_at, t1);

    // Cancel remaining mirrors of k2 -> backlog returns to zero.
    EXPECT_TRUE(
        dispatcher.CancelOffloadsIfAllPending({a, b}, TenantId("t"), "k2"));
    backlog = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(backlog.queued_objects, 0u);
    EXPECT_EQ(backlog.queued_bytes, 0u);
    EXPECT_FALSE(backlog.oldest_enqueued_at.has_value());

    // DetachOffloadSource drops a still-pending tracked task cleanly.
    auto det_token =
        Enqueue(dispatcher, {a}, Offload("t", "det", 4096), Counted(10));
    ASSERT_TRUE(det_token.has_value());
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 4096u);
    std::weak_ptr<int> watch;
    auto detached = dispatcher.DetachOffloadSource(
        std::span<const UUID>(&a, 1), TenantId("t"), "det", *det_token,
        FakeSource(watch), Clock::time_point{});
    EXPECT_EQ(detached.dropped, 1u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 0u);

    // Repeated completion reports (early pending and post-drain in-flight) are
    // idempotent and never underflow backlog accounting.
    auto early_token =
        Enqueue(dispatcher, {a}, Offload("t", "early", 512), Counted(10));
    ASSERT_TRUE(early_token.has_value());
    EXPECT_TRUE(
        dispatcher.CompleteOffload(a, TenantId("t"), "early", *early_token));
    EXPECT_FALSE(
        dispatcher.CompleteOffload(a, TenantId("t"), "early", *early_token));
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 0u);

    auto flying_token =
        Enqueue(dispatcher, {a}, Offload("t", "fly", 1024), Counted(10));
    ASSERT_TRUE(flying_token.has_value());
    ASSERT_TRUE(dispatcher.SetOffloadingAndTakePending(a, true).has_value());
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 0u);
    EXPECT_TRUE(
        dispatcher.CompleteOffload(a, TenantId("t"), "fly", *flying_token));
    EXPECT_FALSE(
        dispatcher.CompleteOffload(a, TenantId("t"), "fly", *flying_token));
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 0u);

    // Expired pending tracked tasks are reclaimed by ReapExpiredOffloads.
    auto exp_opts = Counted(10, {}, Clock::now() - std::chrono::seconds(1));
    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "exp", 256), exp_opts)
                    .has_value());
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 1u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 256u);
    EXPECT_EQ(dispatcher.ReapExpiredOffloads(Clock::now()).size(), 1u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 0u);

    // Client unmount drops only the unregistered client's pending entries and
    // updates oldest_enqueued_at to the remaining client's oldest task.
    ASSERT_TRUE(Enqueue(dispatcher, {a}, Offload("t", "u1", 1111), Untracked())
                    .has_value());
    const auto t_u1 = *dispatcher.GetOffloadQueueBacklog().oldest_enqueued_at;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    ASSERT_TRUE(Enqueue(dispatcher, {b}, Offload("t", "u2", 2222), Untracked())
                    .has_value());
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_objects, 2u);
    EXPECT_EQ(dispatcher.GetOffloadQueueBacklog().queued_bytes, 3333u);

    ASSERT_TRUE(dispatcher.UnregisterClient(a).has_value());
    backlog = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(backlog.queued_objects, 1u);
    EXPECT_EQ(backlog.queued_bytes, 2222u);
    ASSERT_TRUE(backlog.oldest_enqueued_at.has_value());
    EXPECT_GT(*backlog.oldest_enqueued_at, t_u1);

    ASSERT_TRUE(dispatcher.UnregisterClient(b).has_value());
    backlog = dispatcher.GetOffloadQueueBacklog();
    EXPECT_EQ(backlog.queued_objects, 0u);
    EXPECT_EQ(backlog.queued_bytes, 0u);
    EXPECT_FALSE(backlog.oldest_enqueued_at.has_value());
    EXPECT_EQ(backlog.OldestPendingAgeMs(), 0u);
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
