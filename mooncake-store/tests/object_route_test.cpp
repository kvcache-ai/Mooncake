#include "metadata/namespace.h"
#include "metadata/object_route.h"
#include "object_test_helpers.h"

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

using route::Generation;
using route::ObjectRef;
using route::ObjectRoute;
using test::ObjectRouteTestPeer;
using test::PublishObject;

// The shared group lease the object under `key` holds, or null when the key
// holds no object or is ungrouped.
std::shared_ptr<const Lease> GroupLeaseOf(const ObjectRoute& route,
                                          std::string_view key) {
    auto guard = route.Read(key);
    if (!guard) {
        return nullptr;
    }
    return guard->metadata().GroupLeaseShared();
}

// Tears down whatever `key` holds; false when it holds nothing.
bool TearDownKey(ObjectRoute& route, std::string_view key) {
    auto guard = route.Write(key);
    if (!guard) {
        return false;
    }
    guard->TearDown();
    return true;
}

std::vector<std::string> Sorted(std::vector<std::string> keys) {
    std::sort(keys.begin(), keys.end());
    return keys;
}

std::vector<std::string> SortedMembers(const ObjectRoute& route,
                                       std::string_view group_id) {
    return Sorted(route.GroupMembers(group_id));
}

// --- Publication and generations ---------------------------------------------

TEST(ObjectRouteTest, PublishMakesTheObjectReachableUnderItsKey) {
    ObjectRoute route;
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_FALSE(route.Read("k1").has_value());

    Generation generation = 0;
    {
        auto guard = route.WriteKey("k1");
        EXPECT_EQ(guard.key(), "k1");
        EXPECT_FALSE(guard.has_object());
        generation = test::PublishEnvelope(guard);
        // The guard that published now holds the object it published.
        ASSERT_TRUE(guard.has_object());
        EXPECT_EQ(guard.generation(), generation);
        EXPECT_FALSE(guard.state().HasWorkInFlight());
    }
    EXPECT_NE(generation, 0u);
    EXPECT_EQ(route.ObjectCount(), 1u);

    auto read = route.Read("k1");
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(read->generation(), generation);
    EXPECT_EQ(read->metadata().TotalLength(), 128u);
    const ObjectRef ref = read->ref();
    EXPECT_EQ(ref.key, "k1");
    EXPECT_EQ(ref.generation, generation);
    read.reset();

    auto write = route.Write("k1");
    ASSERT_TRUE(write.has_value());
    EXPECT_EQ(write->generation(), generation);
    write.reset();

    EXPECT_FALSE(route.Read("missing").has_value());
    EXPECT_FALSE(route.Write("missing").has_value());
}

TEST(ObjectRouteTest, ClearingTasksReclaimsOnlyIdleState) {
    route::ObjectState state;
    EXPECT_FALSE(state.HasTaskFields());
    state.ClearOffloadingTask();
    EXPECT_FALSE(state.HasTaskFields());
    state.EmplaceOffloadingTask({});
    state.EmplacePromotionTask({});
    state.ClearOffloadingTask();
    ASSERT_NE(state.promotion_task(), nullptr);
    EXPECT_TRUE(state.HasWorkInFlight());
    state.ClearPromotionTask();
    EXPECT_FALSE(state.HasTaskFields());

    state.EmplaceDynamicReplicaPending({});
    state.SetDynamicReplicationCooldown(
        std::chrono::steady_clock::time_point::max());
    state.ClearDynamicReplicaPending();
    EXPECT_FALSE(state.HasWorkInFlight());
    EXPECT_TRUE(state.HasTaskFields());
    EXPECT_EQ(state.dynamic_replication_cooldown(),
              std::chrono::steady_clock::time_point::max());
    state.SetDynamicReplicationCooldown({});
    EXPECT_FALSE(state.HasTaskFields());
}

TEST(ObjectRouteTest, WriteKeyLocksAnAbsentKeyWithoutPublishing) {
    ObjectRoute route;
    {
        // The writer holds the key although it holds no object, so it can
        // decide whether to publish one; until it does, nothing is counted.
        auto guard = route.WriteKey("k1");
        EXPECT_FALSE(guard.has_object());
        EXPECT_EQ(route.ObjectCount(), 0u);
        EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    }
    // Leaving it empty publishes nothing and leaves no slot behind.
    EXPECT_FALSE(route.Contains("k1"));
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_TRUE(route.Empty());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
}

TEST(ObjectRouteTest, WriteKeyHoldsAnExistingObject) {
    ObjectRoute route;
    const Generation generation = PublishObject(route, "k1");
    ASSERT_NE(generation, 0u);

    // A writer that meets an object already there holds that object, and the
    // helper built on it refuses to publish over it.
    {
        auto guard = route.WriteKey("k1");
        ASSERT_TRUE(guard.has_object());
        EXPECT_EQ(guard.generation(), generation);
    }
    EXPECT_EQ(PublishObject(route, "k1"), 0u);
    EXPECT_EQ(route.ObjectCount(), 1u);
    EXPECT_EQ(route.Read("k1")->generation(), generation);
}

TEST(ObjectRouteTest, GenerationsAreNeverReused) {
    ObjectRoute route;
    const Generation first = PublishObject(route, "k1");
    const Generation other_key = PublishObject(route, "k2");
    EXPECT_NE(first, other_key);

    // A republication of the same key is a new publication with a new name.
    ASSERT_TRUE(TearDownKey(route, "k1"));
    const Generation second = PublishObject(route, "k1");
    EXPECT_NE(second, first);
    EXPECT_NE(second, other_key);
}

TEST(ObjectRouteTest, RefReachesOnlyItsOwnPublication) {
    ObjectRoute route;
    const Generation first = PublishObject(route, "k1");
    const ObjectRef ref{"k1", first};

    EXPECT_TRUE(route.Read(ref).has_value());
    EXPECT_TRUE(route.Write(ref).has_value());
    // A ref to a key that holds nothing, or naming another generation, finds
    // nothing.
    EXPECT_FALSE(route.Read(ObjectRef{"missing", first}).has_value());
    EXPECT_FALSE(route.Read(ObjectRef{"k1", first + 100}).has_value());

    // Torn down: the ref is stale, and so is the key.
    ASSERT_TRUE(TearDownKey(route, "k1"));
    EXPECT_FALSE(route.Read(ref).has_value());
    EXPECT_FALSE(route.Write(ref).has_value());

    // Republished: the key holds an object again, but not the one the ref
    // names, so a caller that judged the first one cannot act on the second.
    const Generation second = PublishObject(route, "k1");
    EXPECT_FALSE(route.Read(ref).has_value());
    EXPECT_FALSE(route.Write(ref).has_value());
    auto current = route.Write(ObjectRef{"k1", second});
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(current->generation(), second);
}

// --- Teardown ----------------------------------------------------------------

TEST(ObjectRouteTest, TearDownRunsOnceAcrossErasers) {
    ObjectRoute route;
    const Generation generation = PublishObject(route, "k1", "g1");
    const ObjectRef ref{"k1", generation};

    // Two erasers judged the same object. The first tears it down; the second
    // comes back with the same ref, or with the bare key, and finds no object.
    {
        auto guard = route.Write(ref);
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        EXPECT_FALSE(guard->has_object());
    }
    EXPECT_FALSE(route.Write(ref).has_value());
    EXPECT_FALSE(route.Write("k1").has_value());

    EXPECT_FALSE(route.Contains("k1"));
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_TRUE(route.GroupMembers("g1").empty());
    EXPECT_TRUE(route.Empty());
}

TEST(ObjectRouteTest, PublishAfterTearDownOnTheSameGuardReplacesTheObject) {
    ObjectRoute route;
    const Generation first = PublishObject(route, "k1", "g1");

    Generation second = 0;
    {
        // A replacement under one guard: no reader can find the key absent
        // in between, and the new publication joins its own group.
        auto guard = route.WriteKey("k1");
        ASSERT_TRUE(guard.has_object());
        guard.TearDown();
        EXPECT_FALSE(guard.has_object());
        EXPECT_EQ(route.ObjectCount(), 0u);
        second = test::PublishEnvelope(guard, "g2");
        ASSERT_TRUE(guard.has_object());
        EXPECT_EQ(guard.generation(), second);
        EXPECT_EQ(guard.metadata().group_id(), "g2");
    }
    EXPECT_NE(second, first);
    EXPECT_EQ(route.ObjectCount(), 1u);
    EXPECT_TRUE(route.GroupMembers("g1").empty());
    EXPECT_EQ(route.GroupMembers("g2"), (std::vector<std::string>{"k1"}));
    EXPECT_FALSE(route.Read(ObjectRef{"k1", first}).has_value());
    EXPECT_TRUE(route.Read(ObjectRef{"k1", second}).has_value());
}

// --- Groups and leases -------------------------------------------------------

TEST(ObjectRouteTest, PublishJoinsTheGroupOnItsSharedLease) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    ASSERT_NE(PublishObject(route, "k2", "g1"), 0u);

    EXPECT_EQ(route.ObjectCount(), 2u);
    EXPECT_EQ(SortedMembers(route, "g1"),
              (std::vector<std::string>{"k1", "k2"}));

    // Both members point at the one shared lease, so the group has a single
    // deadline.
    const auto first_lease = GroupLeaseOf(route, "k1");
    ASSERT_NE(first_lease, nullptr);
    EXPECT_EQ(first_lease.get(), GroupLeaseOf(route, "k2").get());
}

TEST(ObjectRouteTest, PublishLeavesAnUngroupedObjectOnItsOwnLease) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    ASSERT_NE(PublishObject(route, "k2"), 0u);

    // An ungrouped object joins no group and uses its inline lease: no heap
    // group lease allocated, independent per object, and initially expired.
    EXPECT_TRUE(route.GroupMembers("").empty());
    EXPECT_EQ(GroupLeaseOf(route, "k1"), nullptr);
    EXPECT_EQ(GroupLeaseOf(route, "k2"), nullptr);
    const auto now = std::chrono::system_clock::now();
    const auto future = now + std::chrono::seconds(60);
    {
        auto k1 = route.Read("k1");
        auto k2 = route.Read("k2");
        ASSERT_TRUE(k1.has_value());
        ASSERT_TRUE(k2.has_value());
        EXPECT_EQ(k1->metadata().GroupLeaseRaw(), nullptr);
        EXPECT_EQ(k2->metadata().GroupLeaseRaw(), nullptr);
        EXPECT_TRUE(k1->metadata().IsLeaseExpired(now));
        EXPECT_TRUE(k2->metadata().IsLeaseExpired(now));
        k1->metadata().ExtendReadLeaseTo(future);
        EXPECT_FALSE(k1->metadata().IsLeaseExpired(now));
        EXPECT_TRUE(k2->metadata().IsLeaseExpired(now));
    }
}

TEST(ObjectRouteTest, SetGroupLeaseTransitionsUnionCleanly) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "gkey", "g_union"), 0u);

    const auto at = [](int seconds) {
        return std::chrono::system_clock::time_point(
            std::chrono::seconds(seconds));
    };

    auto lease1 = std::make_shared<Lease>();
    lease1->SetDeadline(at(100));
    auto lease2 = std::make_shared<Lease>();
    lease2->SetDeadline(at(200));
    auto lease3 = std::make_shared<Lease>();
    lease3->SetDeadline(at(300));

    {
        auto guard = route.Write("gkey");
        ASSERT_TRUE(guard.has_value());
        auto& meta = guard->metadata();
        EXPECT_NE(meta.GroupLeaseRaw(), nullptr);

        // group -> different group
        meta.SetGroupLease(lease1);
        EXPECT_EQ(meta.GroupLeaseRaw(), lease1.get());
        EXPECT_EQ(meta.EvictionDeadline(), at(100));
        EXPECT_EQ(lease1.use_count(), 2);

        meta.SetGroupLease(lease2);
        EXPECT_EQ(meta.GroupLeaseRaw(), lease2.get());
        EXPECT_EQ(meta.EvictionDeadline(), at(200));
        EXPECT_EQ(lease1.use_count(), 1);
        EXPECT_EQ(lease2.use_count(), 2);

        // group -> inline, then idempotent inline -> inline
        meta.SetGroupLease(nullptr);
        EXPECT_EQ(meta.GroupLeaseRaw(), nullptr);
        EXPECT_EQ(meta.GroupLeaseShared(), nullptr);
        EXPECT_EQ(lease2.use_count(), 1);
        meta.SetLeaseDeadline(at(150));
        meta.SetGroupLease(nullptr);
        EXPECT_EQ(meta.EvictionDeadline(), at(150));

        // inline -> group, then destroyed via TearDown
        meta.SetGroupLease(lease3);
        EXPECT_EQ(meta.GroupLeaseRaw(), lease3.get());
        EXPECT_EQ(meta.EvictionDeadline(), at(300));
        EXPECT_EQ(lease3.use_count(), 2);
    }

    ASSERT_TRUE(TearDownKey(route, "gkey"));
    EXPECT_EQ(lease3.use_count(), 1);
}

TEST(ObjectRouteTest, UngroupedInlineLeaseConcurrentUpdatesKeepMaxDeadline) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "solo"), 0u);

    const auto base = std::chrono::system_clock::now();
    const auto target_a = base + std::chrono::seconds(30);
    const auto target_b = base + std::chrono::seconds(60);

    constexpr int kThreads = 8;
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            for (int i = 0; i < 200; ++i) {
                auto guard = route.Read("solo");
                if (!guard.has_value()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                const auto& meta = guard->metadata();
                if ((t + i) % 3 == 0) {
                    meta.GrantReadLease(std::chrono::milliseconds(500));
                } else if ((t + i) % 3 == 1) {
                    meta.ExtendReadLeaseTo(target_a);
                } else {
                    meta.ExtendReadLeaseTo(target_b);
                }
                (void)meta.IsLeaseExpired(base);
                (void)meta.EvictionDeadline();
                std::this_thread::yield();
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    EXPECT_EQ(failures.load(), 0);
    auto guard = route.Read("solo");
    ASSERT_TRUE(guard.has_value());
    EXPECT_EQ(guard->metadata().GroupLeaseRaw(), nullptr);
    EXPECT_EQ(guard->metadata().GroupLeaseShared(), nullptr);
    EXPECT_GE(guard->metadata().EvictionDeadline(), target_b);
    EXPECT_FALSE(guard->metadata().IsLeaseExpired(base));
    EXPECT_TRUE(
        guard->metadata().IsLeaseExpired(target_b + std::chrono::seconds(10)));
}

TEST(ObjectRouteTest, GroupedLeaseConcurrentUpdatesWithSiblingChurn) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "anchor", "g_concurrent"), 0u);
    ASSERT_NE(PublishObject(route, "churn", "g_concurrent"), 0u);

    const auto base = std::chrono::system_clock::now();
    const auto target = base + std::chrono::seconds(45);
    std::atomic<bool> stop{false};
    std::atomic<int> failures{0};

    std::thread churner([&] {
        for (int i = 0; i < 200; ++i) {
            (void)TearDownKey(route, "churn");
            if (PublishObject(route, "churn", "g_concurrent") == 0u) {
                failures.fetch_add(1, std::memory_order_relaxed);
            }
        }
        stop.store(true, std::memory_order_release);
    });

    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&, t] {
            for (int i = 0; !stop.load(std::memory_order_acquire) || i < 50;
                 ++i) {
                auto guard = route.Read(t % 2 == 0 ? "anchor" : "churn");
                if (!guard.has_value()) {
                    continue;
                }
                const auto& meta = guard->metadata();
                if (meta.GroupLeaseRaw() == nullptr) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
                if ((t + i) % 2 == 0) {
                    meta.GrantReadLease(std::chrono::milliseconds(500));
                } else {
                    meta.ExtendReadLeaseTo(target);
                }
                (void)meta.IsLeaseExpired(base);
                (void)meta.EvictionDeadline();
                std::this_thread::yield();
            }
        });
    }

    churner.join();
    for (auto& r : readers) {
        r.join();
    }

    EXPECT_EQ(failures.load(), 0);
    auto anchor = route.Read("anchor");
    auto churn = route.Read("churn");
    ASSERT_TRUE(anchor.has_value());
    ASSERT_TRUE(churn.has_value());
    EXPECT_NE(anchor->metadata().GroupLeaseRaw(), nullptr);
    EXPECT_EQ(anchor->metadata().GroupLeaseRaw(),
              churn->metadata().GroupLeaseRaw());
    EXPECT_GE(anchor->metadata().EvictionDeadline(), target);
    EXPECT_GE(churn->metadata().EvictionDeadline(), target);
}

TEST(ObjectRouteTest, TearDownDropsOnlyItsOwnMembership) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    ASSERT_NE(PublishObject(route, "k2", "g1"), 0u);
    const auto group_lease = GroupLeaseOf(route, "k1");

    // The group keeps its other member and the one lease both of them held.
    ASSERT_TRUE(TearDownKey(route, "k1"));
    EXPECT_EQ(route.GroupMembers("g1"), (std::vector<std::string>{"k2"}));
    EXPECT_EQ(GroupLeaseOf(route, "k2").get(), group_lease.get());
    EXPECT_FALSE(route.Empty());

    ASSERT_TRUE(TearDownKey(route, "k2"));
    EXPECT_TRUE(route.GroupMembers("g1").empty());
    EXPECT_TRUE(route.Empty());
}

TEST(ObjectRouteTest, AGroupKeepsOneLeaseAcrossReplacementOfItsKeys) {
    // A member's lease is decided by the group it belongs to, and the group is
    // replaced only when its last member leaves.
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    ASSERT_NE(PublishObject(route, "k2", "g1"), 0u);
    const auto group_lease = GroupLeaseOf(route, "k1");
    ASSERT_NE(group_lease, nullptr);

    // Replacing one key of the group re-registers that member and keeps both
    // on the group's one lease.
    ASSERT_TRUE(TearDownKey(route, "k1"));
    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    ASSERT_EQ(route.GroupMembers("g1").size(), 2u);
    EXPECT_EQ(GroupLeaseOf(route, "k1").get(), group_lease.get());
    EXPECT_EQ(GroupLeaseOf(route, "k2").get(), group_lease.get());

    // The group, and its lease, go with the last member; a later publication
    // gets the fresh lease of a new group.
    ASSERT_TRUE(TearDownKey(route, "k1"));
    ASSERT_TRUE(TearDownKey(route, "k2"));
    ASSERT_TRUE(route.GroupMembers("g1").empty());

    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    const auto late_lease = GroupLeaseOf(route, "k1");
    ASSERT_NE(late_lease, nullptr);
    EXPECT_NE(late_lease.get(), group_lease.get());
}

TEST(ObjectRouteTest, RebuildGroupStateRegroupsMembersOnTheLatestDeadline) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    ASSERT_NE(PublishObject(route, "k2", "g1"), 0u);
    ASSERT_NE(PublishObject(route, "k3", "g2"), 0u);
    ASSERT_NE(PublishObject(route, "solo"), 0u);

    // A restored route starts with objects that each carry the deadline they
    // were saved with, on their inline lease, and no group membership.
    ObjectRouteTestPeer::DropGroupMemberships(route);
    ASSERT_TRUE(route.GroupMembers("g1").empty());
    ASSERT_TRUE(route.GroupMembers("g2").empty());
    const auto at = [](int seconds) {
        return std::chrono::system_clock::time_point(
            std::chrono::seconds(seconds));
    };
    const auto restore_lease = [&](std::string_view key, int seconds) {
        auto guard = route.Write(key);
        ASSERT_TRUE(guard.has_value());
        if (guard->metadata().IsGrouped()) {
            guard->metadata().SetGroupLease(nullptr);
        }
        guard->metadata().SetLeaseDeadline(at(seconds));
    };
    restore_lease("k1", 100);
    restore_lease("k2", 300);
    restore_lease("k3", 200);
    restore_lease("solo", 50);

    route.RebuildGroupState();

    // Membership is back, the members of a group share one lease again, and
    // that lease keeps the latest deadline any member was restored with.
    EXPECT_EQ(SortedMembers(route, "g1"),
              (std::vector<std::string>{"k1", "k2"}));
    EXPECT_EQ(route.GroupMembers("g2"), (std::vector<std::string>{"k3"}));
    const auto g1_lease = GroupLeaseOf(route, "k1");
    ASSERT_NE(g1_lease, nullptr);
    EXPECT_EQ(GroupLeaseOf(route, "k2").get(), g1_lease.get());
    EXPECT_EQ(g1_lease->ExpiresAt(), at(300));
    const auto g2_lease = GroupLeaseOf(route, "k3");
    ASSERT_NE(g2_lease, nullptr);
    EXPECT_NE(g2_lease.get(), g1_lease.get());
    EXPECT_EQ(g2_lease->ExpiresAt(), at(200));
    // An ungrouped object keeps its own inline lease.
    EXPECT_EQ(GroupLeaseOf(route, "solo"), nullptr);
    auto solo_guard = route.Read("solo");
    ASSERT_TRUE(solo_guard.has_value());
    EXPECT_EQ(solo_guard->metadata().GroupLeaseRaw(), nullptr);
    EXPECT_EQ(solo_guard->metadata().EvictionDeadline(), at(50));
    EXPECT_EQ(route.ObjectCount(), 4u);
}

// --- Counting ----------------------------------------------------------------

TEST(ObjectRouteTest, ObjectCountAndEmptyTrackPublications) {
    ObjectRoute route;
    EXPECT_TRUE(route.Empty());

    ASSERT_NE(PublishObject(route, "k1", "g1"), 0u);
    ASSERT_NE(PublishObject(route, "k2"), 0u);
    EXPECT_EQ(route.ObjectCount(), 2u);
    EXPECT_FALSE(route.Empty());

    // A failed publication counts nothing.
    EXPECT_EQ(PublishObject(route, "k1", "g1"), 0u);
    EXPECT_EQ(route.ObjectCount(), 2u);

    ASSERT_TRUE(TearDownKey(route, "k1"));
    EXPECT_EQ(route.ObjectCount(), 1u);
    EXPECT_FALSE(route.Empty());
    ASSERT_TRUE(TearDownKey(route, "k2"));
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_TRUE(route.Empty());
}

TEST(ObjectRouteTest, ContainsSeesOnlyKeysThatHoldAnObject) {
    ObjectRoute route;
    EXPECT_FALSE(route.Contains("k1"));
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    EXPECT_TRUE(route.Contains("k1"));
    EXPECT_FALSE(route.Contains("k2"));

    // A slot kept alive without an object does not count as one.
    const auto kept = ObjectRouteTestPeer::SlotRef(route, "k1");
    ASSERT_TRUE(TearDownKey(route, "k1"));
    ASSERT_EQ(ObjectRouteTestPeer::SlotRef(route, "k1").get(), kept.get());
    EXPECT_FALSE(route.Contains("k1"));
}

// --- Slot lifetime -----------------------------------------------------------

TEST(ObjectRouteTest, EmptySlotGoesWithItsLastWriter) {
    ObjectRoute route;

    // A writer that publishes nothing leaves no slot.
    {
        auto guard = route.WriteKey("k1");
    }
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);

    // A slot with an object stays; the writer that tears the object down
    // takes the slot with it.
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    ASSERT_NE(PublishObject(route, "k2"), 0u);
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 2u);
    ASSERT_TRUE(TearDownKey(route, "k1"));
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    EXPECT_EQ(ObjectRouteTestPeer::SlotRef(route, "k1").get(), nullptr);
    EXPECT_NE(ObjectRouteTestPeer::SlotRef(route, "k2").get(), nullptr);

    // A replacement under one guard keeps its slot.
    {
        auto guard = route.WriteKey("k2");
        guard.TearDown();
        (void)test::PublishEnvelope(guard);
    }
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    // So does a read or write of a key that holds an object.
    EXPECT_TRUE(route.Read("k2").has_value());
    EXPECT_TRUE(route.Write("k2").has_value());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
}

TEST(ObjectRouteTest, WriterWaitingOnAnEmptySlotTakesItOver) {
    ObjectRoute route;
    std::promise<void> held;
    std::promise<void> release;
    std::thread holder([&] {
        auto guard = route.WriteKey("k1");
        held.set_value();
        release.get_future().wait();
    });
    held.get_future().wait();

    // A second writer queues on the slot while the first holds it empty. The
    // first leaves it empty, but the slot is still referenced then, so it
    // stays for the second, which publishes into it.
    std::thread publisher([&] { EXPECT_NE(PublishObject(route, "k1"), 0u); });
    // Give the publisher time to find the slot and wait on its lock; if it
    // has not yet, it finds or creates the slot afterwards, with the same
    // outcome.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    release.set_value();
    holder.join();
    publisher.join();

    EXPECT_TRUE(route.Contains("k1"));
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
}

TEST(ObjectRouteTest, ReferencedEmptySlotGoesWithItsLastHandle) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    ASSERT_NE(PublishObject(route, "k2"), 0u);

    // Someone else still holds k1's slot when its last writer leaves it
    // empty, so the slot stays for that holder.
    auto kept = ObjectRouteTestPeer::SlotRef(route, "k1");
    ASSERT_NE(kept.get(), nullptr);
    ASSERT_TRUE(TearDownKey(route, "k1"));
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 2u);
    EXPECT_EQ(ObjectRouteTestPeer::SlotRef(route, "k1").get(), kept.get());

    // Letting go of the last handle takes the slot, and only it.
    kept.reset();
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    EXPECT_TRUE(route.Contains("k2"));
}

// The last handle on an empty slot drops it only if it is still the last once
// it holds the stripe: a holder that joined while it waited keeps the slot,
// and that holder's release drops it in turn.
TEST(ObjectRouteTest, LastReleaseKeepsASlotSomeoneJoinedMeanwhile) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    auto kept = ObjectRouteTestPeer::SlotRef(route, "k1");
    ASSERT_TRUE(TearDownKey(route, "k1"));

    auto stripe = ObjectRouteTestPeer::LockStripe(route, "k1");
    std::thread releaser([&] { kept.reset(); });
    // Give the release time to find itself last and wait on the stripe; if it
    // has not yet, it sees the second holder and only counts down.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    auto joined = ObjectRouteTestPeer::SlotRefLocked(route, "k1");
    ASSERT_NE(joined.get(), nullptr);
    stripe.unlock();
    releaser.join();
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);

    joined.reset();
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
}

// Many holders letting go of one empty slot at once drop it exactly once.
TEST(ObjectRouteTest, ConcurrentReleasesDropAnEmptySlotOnce) {
    ObjectRoute route;
    constexpr int kRounds = 200;
    constexpr int kReaders = 8;
    for (int round = 0; round < kRounds; ++round) {
        std::promise<void> held;
        std::promise<void> release;
        std::thread writer([&] {
            auto guard = route.WriteKey("k1");
            held.set_value();
            release.get_future().wait();
        });
        held.get_future().wait();
        // Each reader holds the slot while it waits for the writer, which
        // leaves it empty; whichever release comes last drops it.
        std::vector<std::thread> readers;
        for (int r = 0; r < kReaders; ++r) {
            readers.emplace_back(
                [&] { EXPECT_FALSE(route.Read("k1").has_value()); });
        }
        release.set_value();
        writer.join();
        for (auto& reader : readers) {
            reader.join();
        }
        ASSERT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
    }
}

TEST(ObjectRouteTest, KeptSlotIsReusedByTheNextPublication) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    auto kept = ObjectRouteTestPeer::SlotRef(route, "k1");
    ASSERT_TRUE(TearDownKey(route, "k1"));

    // While a slot exists it is the only one for its key, so the next
    // publication lands in it rather than in a second one.
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    EXPECT_EQ(ObjectRouteTestPeer::SlotRef(route, "k1").get(), kept.get());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    kept.reset();
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    EXPECT_TRUE(route.Contains("k1"));
}

TEST(ObjectRouteTest, AStripeGivesItsBucketsBackAsItsSlotsGo) {
    ObjectRoute route;
    // Keys that all land in one stripe, enough to grow its map past the shrink
    // floor.
    const size_t stripe = ObjectRouteTestPeer::StripeIndex("shrink_0");
    constexpr size_t kHighWaterKeys = 2048;
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < kHighWaterKeys; ++i) {
        std::string key = "shrink_" + std::to_string(i);
        if (ObjectRouteTestPeer::StripeIndex(key) == stripe) {
            keys.push_back(std::move(key));
        }
    }
    for (const auto& key : keys) {
        ASSERT_NE(PublishObject(route, key), 0u);
    }
    const size_t high_water =
        ObjectRouteTestPeer::StripeBucketCount(route, stripe);
    ASSERT_GT(high_water, route::SlotMap::kDefaultMinShrinkBuckets * 2);

    // Tearing the objects down is all it takes, whichever path does it: no
    // caller has to ask for the shrink.
    for (size_t i = 1; i < keys.size(); ++i) {
        ASSERT_TRUE(TearDownKey(route, keys[i]));
    }
    EXPECT_LT(ObjectRouteTestPeer::StripeBucketCount(route, stripe),
              high_water / 2);
    EXPECT_TRUE(route.Contains(keys.front()));
}

// --- Cursors -----------------------------------------------------------------

TEST(ObjectRouteTest, ReadCursorVisitsEveryObjectOnce) {
    ObjectRoute route;
    std::vector<ObjectRef> published;
    for (int i = 0; i < 200; ++i) {
        const std::string key = "k" + std::to_string(i);
        published.push_back({key, PublishObject(route, key, i % 3 ? "" : "g")});
    }
    // A slot that holds no object is passed over.
    auto kept = ObjectRouteTestPeer::SlotRef(route, "k0");
    ASSERT_TRUE(TearDownKey(route, "k0"));
    published.erase(published.begin());

    std::vector<std::string> keys;
    std::vector<std::string> expected;
    for (auto object : route.ReadCursor()) {
        // The cursor names the publication it stands on.
        EXPECT_EQ(object.ref().key, object.key());
        EXPECT_EQ(object.ref().generation, object.generation());
        keys.push_back(object.key());
    }
    for (const auto& ref : published) {
        expected.push_back(ref.key);
    }
    EXPECT_EQ(Sorted(keys), Sorted(expected));

    // Named, since a temporary route would go before the loop body runs.
    const ObjectRoute empty;
    size_t count = 0;
    for (auto object : empty.ReadCursor()) {
        (void)object;
        ++count;
    }
    EXPECT_EQ(count, 0u);
}

TEST(ObjectRouteTest, WriteCursorChangesMetadataAndState) {
    ObjectRoute route;
    for (const char* key : {"k1", "k2"}) {
        auto guard = route.WriteKey(key);
        test::PublishEnvelope(guard);
        guard.state().EmplaceOffloadingTask({});
    }

    // A write cursor may change a task, but not whether the object has work
    // in flight: it does not run the observer.
    for (auto object : route.WriteCursor()) {
        object.metadata().SetObjectChecksum(42);
        object.state().offloading_task()->mirror_clients.push_back(UUID{3, 4});
    }
    for (const char* key : {"k1", "k2"}) {
        auto guard = route.Read(key);
        ASSERT_TRUE(guard.has_value());
        ASSERT_TRUE(guard->metadata().object_checksum().has_value());
        EXPECT_EQ(*guard->metadata().object_checksum(), 42u);
        ASSERT_TRUE(guard->state().offloading_task());
        EXPECT_EQ(guard->state().offloading_task()->mirror_clients.size(), 1u);
    }
}

// Leaving the loop early releases the stripe and the slot it stood on, so
// every key is writable again.
TEST(ObjectRouteTest, BreakingOutOfACursorReleasesItsLocks) {
    ObjectRoute route;
    for (int i = 0; i < 8; ++i) {
        ASSERT_NE(PublishObject(route, "k" + std::to_string(i)), 0u);
    }
    for (auto object : route.WriteCursor()) {
        (void)object;
        break;
    }
    for (int i = 0; i < 8; ++i) {
        EXPECT_TRUE(TearDownKey(route, "k" + std::to_string(i)));
    }
    EXPECT_TRUE(route.Empty());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
}

// A key locked elsewhere is not waited for under the stripe lock: the cursor
// visits everything else first, then waits for it.
TEST(ObjectRouteTest, CursorVisitsABusyKeyAfterTheOthers) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "busy"), 0u);
    for (int i = 0; i < 8; ++i) {
        ASSERT_NE(PublishObject(route, "k" + std::to_string(i)), 0u);
    }

    std::promise<void> held;
    std::promise<void> release;
    std::thread holder([&] {
        auto guard = route.Write("busy");
        ASSERT_TRUE(guard.has_value());
        held.set_value();
        release.get_future().wait();
    });
    held.get_future().wait();

    std::vector<std::string> keys;
    for (auto object : route.ReadCursor()) {
        keys.push_back(object.key());
        if (keys.size() == 8) {
            release.set_value();
        }
    }
    holder.join();
    ASSERT_EQ(keys.size(), 9u);
    EXPECT_EQ(keys.back(), "busy");
}

// A busy key is visited only while it still holds an object: one torn down
// before the cursor gets its lock is skipped. Whether the cursor had already
// set the key aside when it was torn down depends on the stripe order, so
// only its absence from the visit is checked, and that nothing is left behind
// once the cursor is done.
TEST(ObjectRouteTest, CursorSkipsABusyKeyTornDownMeanwhile) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "busy"), 0u);
    ASSERT_NE(PublishObject(route, "other"), 0u);

    std::promise<void> held;
    std::promise<void> tear_down;
    std::thread holder([&] {
        auto guard = route.Write("busy");
        ASSERT_TRUE(guard.has_value());
        held.set_value();
        tear_down.get_future().wait();
        guard->TearDown();
    });
    held.get_future().wait();

    std::vector<std::string> keys;
    for (auto object : route.ReadCursor()) {
        keys.push_back(object.key());
        if (object.key() == "other") {
            tear_down.set_value();
        }
    }
    holder.join();
    EXPECT_EQ(keys, (std::vector<std::string>{"other"}));
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
    EXPECT_EQ(route.ObjectCount(), 1u);
}

// A key the cursor set aside, then found empty, leaves the map once the cursor
// lets go of it: by then the cursor is its last holder.
TEST(ObjectRouteTest, CursorLeavesNoEmptySlotItSetAside) {
    ObjectRoute route;
    // "busy" must sit in an earlier stripe than the key whose visit tears it
    // down, so the cursor has set it aside by then.
    const std::string busy = "busy";
    std::string later;
    for (int i = 0; later.empty(); ++i) {
        const std::string candidate = "later" + std::to_string(i);
        if (ObjectRouteTestPeer::StripeIndex(candidate) >
            ObjectRouteTestPeer::StripeIndex(busy)) {
            later = candidate;
        }
    }
    ASSERT_NE(PublishObject(route, busy), 0u);
    ASSERT_NE(PublishObject(route, later), 0u);

    std::promise<void> held;
    std::promise<void> tear_down;
    std::thread holder([&] {
        auto guard = route.Write(busy);
        ASSERT_TRUE(guard.has_value());
        held.set_value();
        tear_down.get_future().wait();
        guard->TearDown();
    });
    held.get_future().wait();

    std::vector<std::string> keys;
    for (auto object : route.ReadCursor()) {
        keys.push_back(object.key());
        // The holder's release cannot drop the slot, since the cursor still
        // holds it. It touches only busy's stripe, which the cursor no
        // longer holds, so waiting for it here cannot deadlock.
        tear_down.set_value();
        holder.join();
    }
    EXPECT_EQ(keys, (std::vector<std::string>{later}));

    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 1u);
}

// Misuse that would corrupt the route aborts in release builds too.
TEST(ObjectRouteDeathTest, PublishOverAnObjectAborts) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    EXPECT_DEATH(
        {
            auto guard = route.WriteKey("k1");
            (void)test::PublishEnvelope(guard);
        },
        "already holds an object");
}

TEST(ObjectRouteDeathTest, TearDownOfAnEmptyKeyAborts) {
    ObjectRoute route;
    EXPECT_DEATH(route.WriteKey("k1").TearDown(), "holds no object");
}

#ifndef NDEBUG
TEST(ObjectRouteDeathTest, DestroyingARouteUnderAGuardAborts) {
    EXPECT_DEATH(
        {
            auto route = std::make_unique<ObjectRoute>();
            auto guard = route->WriteKey("k1");
            route.reset();
        },
        "is still held");
}

TEST(ObjectRouteDeathTest, DestroyingARouteUnderACursorAborts) {
    EXPECT_DEATH(
        {
            auto route = std::make_unique<ObjectRoute>();
            (void)PublishObject(*route, "k1");
            for (auto object : route->ReadCursor()) {
                (void)object;
                route.reset();
            }
        },
        "under an open cursor");
}

TEST(ObjectRouteDeathTest, RouteAccessFromACursorAsserts) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    EXPECT_DEATH(
        {
            for (auto object : route.ReadCursor()) {
                (void)route.Contains(object.key());
            }
        },
        "route access from inside an object cursor");
}

// The check runs whether the cursor moves on or the loop is left on the
// object that was changed.
TEST(ObjectRouteDeathTest, WriteCursorChangingInFlightWorkAsserts) {
    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    EXPECT_DEATH(
        {
            for (auto object : route.WriteCursor()) {
                object.state().is_processing = true;
            }
        },
        "changed in-flight work");
    EXPECT_DEATH(
        {
            for (auto object : route.WriteCursor()) {
                object.state().is_processing = true;
                break;
            }
        },
        "changed in-flight work");
}
#endif

// --- Observer ----------------------------------------------------------------

// Records what every released write guard held, as the owner sees it.
class RecordingObserver final : public route::RouteObserver {
   public:
    struct Release {
        std::string key;
        bool has_object;
        bool processing;
    };

    void OnBeforeTearDown(const route::WriteGuard& guard) override {
        ASSERT_TRUE(guard.has_object());
        torn_down.push_back({guard.key(), guard.state().announced_kv_media});
    }

    void OnWriteRelease(const route::WriteGuard& guard) override {
        releases.push_back({guard.key(), guard.has_object(),
                            guard.has_object() && guard.state().is_processing});
    }

    std::vector<std::pair<std::string, uint8_t>> torn_down;
    std::vector<Release> releases;
};

TEST(ObjectRouteTest, ObserverSeesEveryWriteGuardAsItIsReleased) {
    RecordingObserver observer;
    ObjectRoute route(&observer);

    // A writer that leaves the key empty is reported too.
    {
        auto guard = route.WriteKey("k1");
    }
    ASSERT_EQ(observer.releases.size(), 1u);
    EXPECT_EQ(observer.releases[0].key, "k1");
    EXPECT_FALSE(observer.releases[0].has_object);

    // The observer sees the key as the writer left it, not as it was taken,
    // and only once: the guard's moves are not releases.
    {
        auto guard = route.WriteKey("k1");
        (void)test::PublishEnvelope(guard);
        guard.state().is_processing = true;
        EXPECT_EQ(observer.releases.size(), 1u);
    }
    ASSERT_EQ(observer.releases.size(), 2u);
    EXPECT_TRUE(observer.releases[1].has_object);
    EXPECT_TRUE(observer.releases[1].processing);

    {
        auto guard = route.Write("k1");
        ASSERT_TRUE(guard.has_value());
        guard->state().is_processing = false;
    }
    ASSERT_EQ(observer.releases.size(), 3u);
    EXPECT_TRUE(observer.releases[2].has_object);
    EXPECT_FALSE(observer.releases[2].processing);

    {
        auto guard = route.Write("k1");
        ASSERT_TRUE(guard.has_value());
        guard->state().announced_kv_media = 0x3;
        guard->TearDown();
    }
    ASSERT_EQ(observer.torn_down.size(), 1u);
    EXPECT_EQ(observer.torn_down[0],
              (std::pair<std::string, uint8_t>{"k1", 3}));
    ASSERT_EQ(observer.releases.size(), 4u);
    EXPECT_FALSE(observer.releases[3].has_object);
}

TEST(ObjectRouteTest, ObserverIsNotCalledForReadsOrCursors) {
    RecordingObserver observer;
    ObjectRoute route(&observer);
    ASSERT_NE(PublishObject(route, "k1"), 0u);
    observer.releases.clear();

    EXPECT_TRUE(route.Read("k1").has_value());
    EXPECT_TRUE(route.Contains("k1"));
    // A key with no slot makes no guard at all.
    EXPECT_FALSE(route.Write("missing").has_value());
    for (auto object : route.ReadCursor()) {
        (void)object;
    }
    // A write cursor does not run the observer, which is why it must not
    // start or finish in-flight work.
    for (auto object : route.WriteCursor()) {
        object.metadata().SetObjectChecksum(7);
    }
    EXPECT_TRUE(observer.releases.empty());
}

// --- Concurrency -------------------------------------------------------------

TEST(ObjectRouteTest, ChurnKeepsTheRouteAndTheGroupConsistent) {
    // Two keys of one group are published and torn down over and over, while
    // other threads tear down whatever publication they resolved earlier,
    // mutate the current one, watch both keys at once and walk the route with
    // a cursor.
    ObjectRoute route;
    const std::vector<std::string> keys = {"k1", "k2"};
    constexpr int kWriters = 4;
    constexpr int kWriterRounds = 20000;
    // The other threads yield between rounds: std::shared_mutex prefers
    // readers on glibc, and readers that never pause starve the writers on a
    // machine with few cores. The cap only guards against a hang.
    constexpr uint64_t kOtherRounds = 200000;

    std::atomic<bool> writers_done{false};
    std::atomic<int> violations{0};
    std::atomic<uint64_t> published{0};
    std::atomic<uint64_t> torn_down_by_others{0};
    std::atomic<uint64_t> mutations{0};
    std::atomic<uint64_t> pairs_observed{0};
    std::atomic<uint64_t> cursor_passes{0};
    std::vector<std::vector<Generation>> generations(kWriters);
    const auto violation = [&] {
        violations.fetch_add(1, std::memory_order_relaxed);
    };
    const auto is_member = [&](const std::string& key) {
        const auto members = route.GroupMembers("g1");
        return std::find(members.begin(), members.end(), key) != members.end();
    };
    const auto others_running = [&](uint64_t i) {
        return i < kOtherRounds &&
               !writers_done.load(std::memory_order_relaxed);
    };

    std::vector<std::thread> threads;
    // Writers publish into a key that holds nothing and tear their own
    // publication down, unless another thread got to it first. A publication
    // is a member from the moment it is published until it is torn down.
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w] {
            for (int round = 0; round < kWriterRounds; ++round) {
                const std::string& key = keys[(round + w) % 2];
                ObjectRef ref;
                {
                    auto guard = route.WriteKey(key);
                    if (guard.has_object()) {
                        continue;
                    }
                    (void)test::PublishEnvelope(guard, "g1");
                    ref = guard.ref();
                    if (!is_member(key)) {
                        violation();
                    }
                }
                generations[w].push_back(ref.generation);
                published.fetch_add(1, std::memory_order_relaxed);
                // Leave the object published for a moment, so the other
                // threads meet it.
                std::this_thread::yield();
                if (auto guard = route.Write(ref)) {
                    guard->TearDown();
                    if (is_member(key)) {
                        violation();
                    }
                }
            }
        });
    }
    // Stale removers judge a publication under a read guard, let go, and come
    // back by ref: by then it may have been torn down or replaced, and only
    // the publication they judged may be torn down.
    for (int r = 0; r < 2; ++r) {
        threads.emplace_back([&, r] {
            for (uint64_t i = r; others_running(i); ++i) {
                std::this_thread::yield();
                std::optional<ObjectRef> ref;
                if (auto guard = route.Read(keys[i % 2])) {
                    ref = guard->ref();
                }
                if (!ref) {
                    continue;
                }
                std::this_thread::yield();
                if (auto guard = route.Write(*ref)) {
                    if (guard->generation() != ref->generation) {
                        violation();
                    }
                    guard->TearDown();
                    torn_down_by_others.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    // Mutators only ever run on a published object, and that object is a
    // member of its group for as long as they hold its key.
    for (int m = 0; m < 2; ++m) {
        threads.emplace_back([&, m] {
            for (uint64_t i = m; others_running(i); ++i) {
                std::this_thread::yield();
                const std::string& key = keys[i % 2];
                if (auto guard = route.Write(key)) {
                    mutations.fetch_add(1, std::memory_order_relaxed);
                    if (!is_member(key)) {
                        violation();
                    }
                    guard->state().is_processing =
                        !guard->state().is_processing;
                }
            }
        });
    }
    // An observer holds both keys at once. That breaks the one-slot-per-thread
    // rule only in a way that cannot deadlock here: it takes them shared and
    // always k1 before k2, and no other thread holds two slots. Two live
    // members of one group joined the same group instance, so they carry one
    // lease; a publication observed half-wired would carry the lease its
    // envelope was constructed with instead.
    threads.emplace_back([&] {
        for (uint64_t i = 0; others_running(i); ++i) {
            std::this_thread::yield();
            const auto first = route.Read("k1");
            if (!first) {
                continue;
            }
            const auto second = route.Read("k2");
            if (!second) {
                continue;
            }
            pairs_observed.fetch_add(1, std::memory_order_relaxed);
            if (first->metadata().GroupLeaseRaw() == nullptr ||
                first->metadata().GroupLeaseRaw() !=
                    second->metadata().GroupLeaseRaw() ||
                !is_member("k1") || !is_member("k2")) {
                violation();
            }
        }
    });
    // A cursor visits each key at most once per pass, whatever is published
    // or torn down meanwhile.
    threads.emplace_back([&] {
        for (uint64_t i = 0; others_running(i); ++i) {
            std::this_thread::yield();
            std::vector<std::string> visited;
            for (auto object : route.ReadCursor()) {
                if (object.generation() == 0) {
                    violation();
                }
                visited.push_back(object.key());
            }
            std::sort(visited.begin(), visited.end());
            if (std::adjacent_find(visited.begin(), visited.end()) !=
                visited.end()) {
                violation();
            }
            cursor_passes.fetch_add(1, std::memory_order_relaxed);
        }
    });
    for (int w = 0; w < kWriters; ++w) {
        threads[w].join();
    }
    writers_done.store(true, std::memory_order_relaxed);
    for (size_t t = kWriters; t < threads.size(); ++t) {
        threads[t].join();
    }

    EXPECT_EQ(violations.load(), 0);
    // Every racing path actually ran, so the run was not trivially quiet.
    EXPECT_GT(published.load(), 0u);
    EXPECT_GT(torn_down_by_others.load(), 0u);
    EXPECT_GT(mutations.load(), 0u);
    EXPECT_GT(pairs_observed.load(), 0u);
    EXPECT_GT(cursor_passes.load(), 0u);

    // No two publications got the same generation.
    std::vector<Generation> all;
    for (const auto& per_writer : generations) {
        all.insert(all.end(), per_writer.begin(), per_writer.end());
    }
    std::sort(all.begin(), all.end());
    EXPECT_EQ(std::adjacent_find(all.begin(), all.end()), all.end());

    // At rest, the group lists exactly the keys that hold an object, the count
    // agrees, and every slot left holds an object.
    std::vector<std::string> routed;
    for (auto object : route.ReadCursor()) {
        routed.push_back(object.key());
    }
    EXPECT_EQ(SortedMembers(route, "g1"), Sorted(routed));
    EXPECT_EQ(route.ObjectCount(), routed.size());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), routed.size());

    for (const auto& key : routed) {
        EXPECT_TRUE(TearDownKey(route, key));
    }
    EXPECT_TRUE(route.Empty());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
}

TEST(ObjectRouteTest, PublishClassifiesKeyGroupFromSlotKey) {
    auto& metrics = MasterMetricManager::instance();
    metrics.configure_key_groups("kv:suffix:_k,state:prefix:st_");
    struct ResetKeyGroups {
        MasterMetricManager& m;
        ~ResetKeyGroups() { m.configure_key_groups(""); }
    } reset{metrics};

    ObjectRoute route;
    ASSERT_NE(PublishObject(route, "blk_k"), 0u);
    ASSERT_NE(PublishObject(route, "st_one"), 0u);
    ASSERT_NE(PublishObject(route, "plain"), 0u);

    {
        auto kv_guard = route.Read("blk_k");
        ASSERT_TRUE(kv_guard.has_value());
        EXPECT_EQ(kv_guard->metadata().key_group,
                  metrics.classify_key_group("blk_k"));

        auto st_guard = route.Read("st_one");
        ASSERT_TRUE(st_guard.has_value());
        EXPECT_EQ(st_guard->metadata().key_group,
                  metrics.classify_key_group("st_one"));
        EXPECT_NE(kv_guard->metadata().key_group,
                  st_guard->metadata().key_group);
    }

    const std::string before = metrics.serialize_metrics();
    EXPECT_NE(before.find("master_key_count_by_group{group=\"kv\"} 1"),
              std::string::npos);
    EXPECT_NE(before.find("master_value_bytes_by_group{group=\"kv\"} 128"),
              std::string::npos);
    EXPECT_NE(before.find("master_key_count_by_group{group=\"state\"} 1"),
              std::string::npos);
    EXPECT_NE(before.find("master_key_count_by_group{group=\"other\"} 1"),
              std::string::npos);

    EXPECT_TRUE(TearDownKey(route, "blk_k"));
    EXPECT_TRUE(TearDownKey(route, "st_one"));
    EXPECT_TRUE(TearDownKey(route, "plain"));

    const std::string after = metrics.serialize_metrics();
    EXPECT_NE(after.find("master_key_count_by_group{group=\"kv\"} 0"),
              std::string::npos);
    EXPECT_NE(after.find("master_value_bytes_by_group{group=\"kv\"} 0"),
              std::string::npos);
    EXPECT_NE(after.find("master_key_count_by_group{group=\"state\"} 0"),
              std::string::npos);
    EXPECT_NE(after.find("master_key_count_by_group{group=\"other\"} 0"),
              std::string::npos);
}

template <typename T>
concept SupportsOperatorNew = requires(std::size_t n) { T::operator new(n); };

template <typename T>
concept SupportsArrayOperatorNew =
    requires(std::size_t n) { T::operator new[](n); };

template <typename Ns, typename Arg>
concept SupportsNamespaceView = requires(Ns&& n, Arg&& a) {
    std::forward<Ns>(n).View(std::forward<Arg>(a));
};

TEST(ObjectRouteTest, NamespaceViewBindsAuthoritativeIdentity) {
    static_assert(!std::is_copy_constructible_v<metadata::ObjectView>);
    static_assert(!std::is_copy_assignable_v<metadata::ObjectView>);
    static_assert(!std::is_move_constructible_v<metadata::ObjectView>);
    static_assert(!std::is_move_assignable_v<metadata::ObjectView>);
    static_assert(!SupportsOperatorNew<metadata::ObjectView>);
    static_assert(!SupportsArrayOperatorNew<metadata::ObjectView>);
    static_assert(SupportsNamespaceView<const metadata::Namespace&,
                                        const route::WriteGuard&>);
    static_assert(!SupportsNamespaceView<const metadata::Namespace&,
                                         route::WriteGuard&&>);
    static_assert(!SupportsNamespaceView<metadata::Namespace&&,
                                         const route::WriteGuard&>);
    static_assert(
        !SupportsNamespaceView<metadata::Namespace&&, route::WriteGuard&&>);
    static_assert(SupportsNamespaceView<const metadata::Namespace&,
                                        const route::ReadGuard&>);
    static_assert(
        !SupportsNamespaceView<const metadata::Namespace&, route::ReadGuard&&>);
    static_assert(
        !SupportsNamespaceView<metadata::Namespace&&, const route::ReadGuard&>);
    static_assert(
        !SupportsNamespaceView<metadata::Namespace&&, route::ReadGuard&&>);
    static_assert(SupportsNamespaceView<
                  const metadata::Namespace&,
                  const route::ObjectRoute::Cursor<LockMode::kRead>::Object&>);
    static_assert(SupportsNamespaceView<
                  const metadata::Namespace&,
                  route::ObjectRoute::Cursor<LockMode::kRead>::Object&&>);
    static_assert(!SupportsNamespaceView<
                  metadata::Namespace&&,
                  const route::ObjectRoute::Cursor<LockMode::kRead>::Object&>);
    static_assert(SupportsNamespaceView<
                  const metadata::Namespace&,
                  const route::ObjectRoute::Cursor<LockMode::kWrite>::Object&>);
    static_assert(!SupportsNamespaceView<
                  metadata::Namespace&&,
                  const route::ObjectRoute::Cursor<LockMode::kWrite>::Object&>);

    const TenantId tenant("tenant-view");
    metadata::Namespace ns(tenant);
    metadata::Namespace other_ns(TenantId("other-tenant"));
    {
        auto guard = ns.objects.WriteKey("k1");
        ASSERT_NE(test::PublishEnvelope(guard), 0u);
        EXPECT_TRUE(guard.BelongsTo(ns.objects));
        EXPECT_FALSE(guard.BelongsTo(other_ns.objects));
        const metadata::ObjectView view = ns.View(guard);
        EXPECT_EQ(view.tenant_id(), tenant);
        EXPECT_EQ(view.key(), "k1");
        EXPECT_EQ(&view.metadata(), &guard.metadata());
    }
    {
        auto guard = ns.objects.Read("k1");
        ASSERT_TRUE(guard.has_value());
        EXPECT_TRUE(guard->BelongsTo(ns.objects));
        EXPECT_FALSE(guard->BelongsTo(other_ns.objects));
        const metadata::ObjectView view = ns.View(*guard);
        EXPECT_EQ(view.tenant_id(), tenant);
        EXPECT_EQ(view.key(), "k1");
        EXPECT_EQ(&view.metadata(), &guard->metadata());
    }
    for (auto object : ns.objects.WriteCursor()) {
        EXPECT_TRUE(object.BelongsTo(ns.objects));
        EXPECT_FALSE(object.BelongsTo(other_ns.objects));
        const metadata::ObjectView view = ns.View(object);
        EXPECT_EQ(view.tenant_id(), tenant);
        EXPECT_EQ(view.key(), "k1");
        EXPECT_EQ(&view.metadata(), &object.metadata());
    }
    for (auto object : ns.objects.ReadCursor()) {
        EXPECT_TRUE(object.BelongsTo(ns.objects));
        EXPECT_FALSE(object.BelongsTo(other_ns.objects));
        const metadata::ObjectView view = ns.View(object);
        EXPECT_EQ(view.tenant_id(), tenant);
        EXPECT_EQ(view.key(), "k1");
        EXPECT_EQ(&view.metadata(), &object.metadata());
    }
}

TEST(ObjectRouteTest, BatchReadMatchesPointReadsAcrossSmallAndLargeBatches) {
    ObjectRoute route;
    constexpr int kObjectCount = 600;
    std::unordered_map<std::string, const ObjectMetadata*> expected_metadata;
    expected_metadata.reserve(kObjectCount);
    for (int i = 0; i < kObjectCount; ++i) {
        const std::string key = "k" + std::to_string(i);
        ASSERT_NE(PublishObject(route, key), 0u);
        auto guard = route.Read(key);
        ASSERT_TRUE(guard.has_value());
        expected_metadata.emplace(key, &guard->metadata());
    }

    auto verify = [&](const std::vector<std::string>& keys) {
        std::vector<int> hits(keys.size(), 0);
        route.BatchRead(keys, [&](size_t i, const ObjectMetadata& metadata) {
            const auto it = expected_metadata.find(keys[i]);
            ASSERT_NE(it, expected_metadata.end());
            EXPECT_EQ(&metadata, it->second);
            hits[i] = 1;
        });
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_EQ(hits[i], route.Contains(keys[i]) ? 1 : 0)
                << "mismatch at i=" << i << " key=" << keys[i];
        }
    };

    // Empty and small (< stripe grouping threshold) batches.
    verify({});
    verify({"k0", "missing", "k7", "k0", "k599"});

    // Large (>= stripe grouping threshold) batch with duplicates and misses.
    std::vector<std::string> large;
    large.reserve(3000);
    for (int i = 0; i < 3000; ++i) {
        if (i % 3 == 0) {
            large.push_back("k" + std::to_string(i % kObjectCount));
        } else {
            large.push_back("missing_" + std::to_string(i));
        }
    }
    verify(large);
}

TEST(ObjectRouteTest, BatchReadDefersContendedSlotsAndPreservesLockOrder) {
    ObjectRoute route;
    constexpr int kObjectCount = 400;
    for (int i = 0; i < kObjectCount; ++i) {
        ASSERT_NE(PublishObject(route, "k" + std::to_string(i)), 0u);
    }
    size_t expected_slots = kObjectCount;

    auto publish_same_stripe_witness = [&](std::string_view locked_key) {
        const size_t target_stripe =
            ObjectRouteTestPeer::StripeIndex(locked_key);
        for (size_t suffix = 0;; ++suffix) {
            std::string candidate = "witness_" + std::to_string(suffix);
            if (ObjectRouteTestPeer::StripeIndex(candidate) == target_stripe &&
                !route.Contains(candidate)) {
                EXPECT_NE(PublishObject(route, candidate), 0u);
                ++expected_slots;
                return candidate;
            }
        }
    };

    auto run_while_write_locked = [&](std::string_view locked_key, bool grouped,
                                      bool tear_down) {
        const std::string witness_key = publish_same_stripe_witness(locked_key);

        // Place `witness_key` (same stripe) after every occurrence of
        // `locked_key`. Both BatchReadDirect (index order) and BatchReadGrouped
        // (in-stripe scatter preserves input index order) probe `locked_key`
        // before reaching `witness_key`, so observing `witness_key` in `on_hit`
        // while the write lock is still held proves `locked_key` failed
        // try_to_lock and entered `deferred`.
        std::vector<std::string> batch;
        if (grouped) {
            batch.reserve(513);
            for (int i = 0; i < 512; ++i) {
                batch.push_back("k" + std::to_string(i % kObjectCount));
            }
            batch.push_back(witness_key);
        } else {
            batch = {std::string(locked_key), "k0", std::string(locked_key),
                     witness_key};
        }
        const size_t witness_index = batch.size() - 1;
        const size_t locked_occurrences = static_cast<size_t>(
            std::count(batch.begin(), batch.end(), locked_key));
        ASSERT_GT(locked_occurrences, 0u);

        auto write_guard = route.Write(locked_key);
        ASSERT_TRUE(write_guard.has_value());

        std::mutex cv_mutex;
        std::condition_variable cv;
        bool witness_seen = false;

        std::vector<int> results(batch.size(), 0);
        size_t locked_hits_before_witness = 0;
        size_t locked_hits_after_witness = 0;
        std::thread reader([&] {
            bool local_witness_seen = false;
            route.BatchRead(batch, [&](size_t i, const ObjectMetadata&) {
                results[i] = 1;
                if (i == witness_index) {
                    local_witness_seen = true;
                    {
                        std::lock_guard<std::mutex> lock(cv_mutex);
                        witness_seen = true;
                    }
                    cv.notify_one();
                } else if (batch[i] == locked_key) {
                    if (local_witness_seen) {
                        ++locked_hits_after_witness;
                    } else {
                        ++locked_hits_before_witness;
                    }
                }
            });
        });

        bool witness_notified = false;
        {
            std::unique_lock<std::mutex> lock(cv_mutex);
            witness_notified = cv.wait_for(lock, std::chrono::seconds(5),
                                           [&] { return witness_seen; });
        }
        if (tear_down) {
            write_guard->TearDown();
            --expected_slots;
        }
        write_guard.reset();
        reader.join();

        ASSERT_TRUE(witness_notified);
        EXPECT_EQ(results[witness_index], 1);
        EXPECT_EQ(locked_hits_before_witness, 0u);
        EXPECT_EQ(locked_hits_after_witness,
                  tear_down ? 0u : locked_occurrences);
        EXPECT_EQ(route.Contains(locked_key), !tear_down);
        for (size_t i = 0; i < batch.size(); ++i) {
            const int expected = route.Contains(batch[i]) ? 1 : 0;
            EXPECT_EQ(results[i], expected) << "key=" << batch[i];
        }
    };

    run_while_write_locked("k5", /*grouped=*/true, /*tear_down=*/false);
    run_while_write_locked("k7", /*grouped=*/true, /*tear_down=*/true);
    run_while_write_locked("k9", /*grouped=*/false, /*tear_down=*/false);
    run_while_write_locked("k11", /*grouped=*/false, /*tear_down=*/true);
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), expected_slots);
}

TEST(ObjectRouteTest, BatchReadNotifiesObserverWhenReportReadsEnabled) {
    struct CountingObserver final : route::RouteObserver {
        void OnWriteRelease(const route::WriteGuard&) override {}
        void OnReadRelease(const route::ReadGuard&) override {
            ++read_releases;
        }
        std::atomic<int> read_releases{0};
    } observer;

    ObjectRoute route(&observer, /*report_reads=*/true);
    ASSERT_NE(PublishObject(route, "a"), 0u);
    ASSERT_NE(PublishObject(route, "b"), 0u);

    std::vector<std::string> keys{"a", "missing", "b", "a"};
    int hits = 0;
    route.BatchRead(keys, [&](size_t, const ObjectMetadata&) { ++hits; });
    EXPECT_EQ(hits, 3);
    EXPECT_EQ(observer.read_releases.load(), 3);
}

#if defined(__GLIBCXX__) && defined(__x86_64__)
static_assert(sizeof(route::KeySlot) <= 328,
              "KeySlot grew past 328 B; keep SlotMap nodes in 384 B jemalloc "
              "bin");
static_assert(sizeof(std::pair<const std::string, route::KeySlot>) + 16 <= 384,
              "SlotMap node (+16 B header/hash for #6498/#6502) exceeds 384 B "
              "jemalloc bin");
#endif

TEST(ObjectRouteTest, ConcurrentSharedLockSoftPinLazyExpiryIsSafe) {
    ObjectRoute route;
    const auto expired =
        std::chrono::system_clock::now() - std::chrono::seconds(1);
    const auto now = expired + std::chrono::seconds(2);
    {
        auto guard = route.WriteKey("soft-pin-key");
        guard.Publish(UUID{1, 2}, now, 1024, std::vector<Replica>{}, expired);
        EXPECT_TRUE(guard.metadata().HasColdMetadata());
    }

    constexpr int kReaders = 8;
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<int> metric_delta_sum{0};
    std::atomic<int> removed_deadline_count{0};
    std::vector<std::thread> readers;
    readers.reserve(kReaders);
    for (int i = 0; i < kReaders; ++i) {
        readers.emplace_back([&]() {
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
            }
            auto guard = route.Read("soft-pin-key");
            ASSERT_TRUE(guard.has_value());
            const auto eval = guard->metadata().EvaluateSoftPin(now);
            EXPECT_FALSE(eval.active);
            EXPECT_TRUE(guard->metadata().HasColdMetadata());
            metric_delta_sum.fetch_add(eval.metric_delta,
                                       std::memory_order_relaxed);
            if (eval.removed_deadline.has_value()) {
                removed_deadline_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    while (ready.load(std::memory_order_acquire) < kReaders) {
    }
    go.store(true, std::memory_order_release);
    for (auto& t : readers) {
        t.join();
    }

    EXPECT_EQ(metric_delta_sum.load(), -1);
    EXPECT_EQ(removed_deadline_count.load(), 1);

    // Exclusive-lock path reclaims the now-idle ColdMetadata.
    {
        auto guard = route.Write("soft-pin-key");
        ASSERT_TRUE(guard.has_value());
        EXPECT_TRUE(guard->metadata().HasColdMetadata());
        (void)guard->metadata().ApplySoftPin({SoftPinAction::PRESERVE, {}},
                                             now);
        EXPECT_FALSE(guard->metadata().HasColdMetadata());
    }
}

std::vector<std::string> CollectKeysInStripe(size_t stripe,
                                             std::string_view prefix,
                                             size_t count) {
    std::vector<std::string> keys;
    keys.reserve(count);
    for (size_t i = 0; keys.size() < count; ++i) {
        std::string key = std::string(prefix) + std::to_string(i);
        if (ObjectRouteTestPeer::StripeIndex(key) == stripe) {
            keys.push_back(std::move(key));
        }
    }
    return keys;
}

TEST(ObjectRouteTest,
     IncrementalLinearHashingPreservesSlotAddressesAndReclaimsBuckets) {
    ObjectRoute route;
    const size_t stripe = ObjectRouteTestPeer::StripeIndex("linear_0");
    constexpr size_t kKeys = 3200;
    const auto keys = CollectKeysInStripe(stripe, "linear_", kKeys);

    std::unordered_map<std::string,
                       std::pair<const route::KeySlot*, const std::string*>>
        recorded_addrs;
    for (const auto& k : keys) {
        ASSERT_NE(PublishObject(route, k), 0u);
        auto guard = route.Read(k);
        ASSERT_TRUE(guard.has_value());
        recorded_addrs.emplace(k,
                               std::make_pair(&guard->slot(), &guard->key()));
    }
    EXPECT_GE(ObjectRouteTestPeer::StripeBucketCount(route, stripe), 4096u);

    // Every published slot must retain its exact KeySlot* and key* addresses
    // across incremental splits and backing bucket-array swaps.
    for (const auto& k : keys) {
        auto guard = route.Read(k);
        ASSERT_TRUE(guard.has_value());
        EXPECT_EQ(&guard->slot(), recorded_addrs.at(k).first);
        EXPECT_EQ(&guard->key(), recorded_addrs.at(k).second);
    }

    // Draining all keys reclaims the stripe's backing buckets back to 0.
    for (const auto& k : keys) {
        ASSERT_TRUE(TearDownKey(route, k));
    }
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
    EXPECT_EQ(ObjectRouteTestPeer::StripeBucketCount(route, stripe), 0u);
}

TEST(ObjectRouteTest,
     ConcurrentGrowShrinkReadsAndCursorsAcrossIncrementalLinearHashing) {
    ObjectRoute route;
    const size_t target_stripe = ObjectRouteTestPeer::StripeIndex("conc_lin_0");
    constexpr size_t kKeys = 2800;
    const auto keys = CollectKeysInStripe(target_stripe, "conc_lin_", kKeys);

    // Publish an anchor key and record its stable slot/key addresses.
    ASSERT_NE(PublishObject(route, keys[0]), 0u);
    const route::KeySlot* anchor_slot = nullptr;
    const std::string* anchor_key_ptr = nullptr;
    {
        auto g = route.Read(keys[0]);
        ASSERT_TRUE(g.has_value());
        anchor_slot = &g->slot();
        anchor_key_ptr = &g->key();
    }

    std::vector<std::string> direct_keys(keys.begin(), keys.begin() + 8);
    std::atomic<bool> stop{false};
    std::atomic<size_t> reader_passes{0};
    std::atomic<size_t> scanner_passes{0};
    std::latch bg_ready(2);

    std::thread reader([&]() {
        bg_ready.count_down();
        size_t iter = 0;
        do {
            const auto& batch = (iter++ & 1u) == 0 ? keys : direct_keys;
            size_t hits = 0;
            bool saw_anchor = false;
            route.BatchRead(batch, [&](size_t idx, const ObjectMetadata&) {
                ++hits;
                if (idx == 0) {
                    saw_anchor = true;
                }
            });
            EXPECT_TRUE(saw_anchor);
            EXPECT_LE(hits, batch.size());
            reader_passes.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::yield();
        } while (!stop.load(std::memory_order_acquire));
    });

    std::thread scanner([&]() {
        bg_ready.count_down();
        size_t iter = 0;
        do {
            std::unordered_set<std::string> seen;
            if ((iter++ & 1u) == 0) {
                for (auto object : route.ReadCursor()) {
                    EXPECT_TRUE(seen.insert(object.key()).second)
                        << "duplicate key visited by ReadCursor: "
                        << object.key();
                }
            } else {
                for (auto object : route.WriteCursor()) {
                    EXPECT_TRUE(seen.insert(object.key()).second)
                        << "duplicate key visited by WriteCursor: "
                        << object.key();
                }
            }
            EXPECT_TRUE(seen.contains(keys[0]));
            scanner_passes.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::yield();
        } while (!stop.load(std::memory_order_acquire));
    });

    bg_ready.wait();
    std::barrier phase(2);
    size_t concurrent_shrink_rounds = 0;
    std::vector<std::thread> workers;
    for (int c = 0; c < 2; ++c) {
        workers.emplace_back([&, c]() {
            for (int round = 0; round < 3; ++round) {
                for (size_t i = 1 + static_cast<size_t>(c); i < keys.size();
                     i += 2) {
                    (void)PublishObject(route, keys[i]);
                }
                phase.arrive_and_wait();
                size_t peak_buckets = 0;
                if (c == 0) {
                    peak_buckets = ObjectRouteTestPeer::StripeBucketCount(
                        route, target_stripe);
                    EXPECT_GE(peak_buckets, 2048u);
                }
                phase.arrive_and_wait();

                for (size_t i = 1 + static_cast<size_t>(c); i < keys.size();
                     i += 2) {
                    (void)TearDownKey(route, keys[i]);
                }
                phase.arrive_and_wait();
                if (c == 0) {
                    const size_t low_buckets =
                        ObjectRouteTestPeer::StripeBucketCount(route,
                                                               target_stripe);
                    EXPECT_LT(low_buckets, peak_buckets / 2);
                    if (low_buckets < peak_buckets / 2) {
                        ++concurrent_shrink_rounds;
                    }
                }
                phase.arrive_and_wait();
            }
        });
    }

    for (auto& t : workers) {
        t.join();
    }
    stop.store(true, std::memory_order_release);
    reader.join();
    scanner.join();

    EXPECT_EQ(concurrent_shrink_rounds, 3u);
    EXPECT_GT(reader_passes.load(std::memory_order_relaxed), 0u);
    EXPECT_GT(scanner_passes.load(std::memory_order_relaxed), 0u);

    {
        auto g = route.Read(keys[0]);
        ASSERT_TRUE(g.has_value());
        EXPECT_EQ(&g->slot(), anchor_slot);
        EXPECT_EQ(&g->key(), anchor_key_ptr);
    }

    for (const auto& k : keys) {
        (void)PublishObject(route, k);
    }
    EXPECT_EQ(route.ObjectCount(), keys.size());
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), keys.size());
    for (const auto& k : keys) {
        ASSERT_TRUE(TearDownKey(route, k));
    }
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_EQ(ObjectRouteTestPeer::SlotCount(route), 0u);
    EXPECT_EQ(ObjectRouteTestPeer::StripeBucketCount(route, target_stripe), 0u);
}

TEST(ObjectRouteTest,
     ShardedCountersProduceUniqueNonZeroGenerationsAndExactCounts) {
    ObjectRoute route;
    constexpr size_t kKeys = 512;
    std::vector<std::string> keys;
    keys.reserve(kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("sharded_k_" + std::to_string(i));
    }

    // Empty-route BatchRead works on both direct (<256) and grouped (>=256)
    // paths.
    size_t empty_hits = 0;
    route.BatchRead(std::span<const std::string>(keys.data(), 16),
                    [&](size_t, const ObjectMetadata&) { ++empty_hits; });
    route.BatchRead(keys, [&](size_t, const ObjectMetadata&) { ++empty_hits; });
    EXPECT_EQ(empty_hits, 0u);

    std::unordered_set<Generation> seen_generations;
    std::vector<Generation> first_generations(kKeys, 0);
    for (size_t i = 0; i < kKeys; ++i) {
        const Generation g = PublishObject(route, keys[i]);
        EXPECT_NE(g, 0u);
        EXPECT_EQ(g & (uint64_t{1} << 63), 0u);
        EXPECT_TRUE(seen_generations.insert(g).second);
        first_generations[i] = g;
    }
    EXPECT_EQ(route.ObjectCount(), kKeys);

    // Tear down every even key and republish; generations for the same key must
    // strictly increase and remain globally unique across stripes.
    for (size_t i = 0; i < kKeys; i += 2) {
        ASSERT_TRUE(TearDownKey(route, keys[i]));
    }
    EXPECT_EQ(route.ObjectCount(), kKeys / 2);

    for (size_t i = 0; i < kKeys; i += 2) {
        const Generation g = PublishObject(route, keys[i]);
        EXPECT_GT(g, first_generations[i]);
        EXPECT_EQ(g & (uint64_t{1} << 63), 0u);
        EXPECT_TRUE(seen_generations.insert(g).second);
    }
    EXPECT_EQ(route.ObjectCount(), kKeys);

    for (const auto& k : keys) {
        ASSERT_TRUE(TearDownKey(route, k));
    }
    EXPECT_EQ(route.ObjectCount(), 0u);
    EXPECT_TRUE(route.Empty());
}

}  // namespace
}  // namespace mooncake
