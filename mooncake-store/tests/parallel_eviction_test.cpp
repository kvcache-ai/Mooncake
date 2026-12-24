#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "allocator.h"
#include "eviction/evictor.h"
#include "eviction/range_executor.h"
#include "metadata/lease_eviction_index.h"
#include "metadata/namespace.h"

namespace mooncake {
namespace {

using Clock = metadata::EvictionIndex::Clock;

class ShardedLeaseIndexTest : public ::testing::Test {
   protected:
    std::shared_ptr<OffsetBufferAllocator> allocator_ =
        std::make_shared<OffsetBufferAllocator>("sharded-test", 0x100000000ULL,
                                                64 * 1024 * 1024,
                                                "sharded-test", "tcp");
    // Soft pins stay, as when soft-pinned objects may not be evicted: a
    // writer that sets or drops one moves its key between buckets.
    metadata::Namespace ns_{TenantId(), nullptr, nullptr,
                            std::make_unique<metadata::LeaseEvictionIndex>(
                                metadata::LeaseEvictionIndex::Options{
                                    .defer_until_soft_pin_expiry = true})};
    const Clock::time_point now_{std::chrono::seconds(1000)};

    void Publish(const std::string& key, const std::string& group = "",
                 bool hard_pin = false) {
        PublishAt(key, now_ - std::chrono::seconds(10), group, hard_pin);
    }

    void PublishAt(const std::string& key, Clock::time_point deadline,
                   const std::string& group = "", bool hard_pin = false) {
        auto guard = ns_.objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, hard_pin,
                            ObjectDataType::UNKNOWN, group);
        guard.metadata().SetLeaseDeadline(deadline);
    }

    // Under `key`'s write lock: soft pins it until `deadline`, or, without
    // one, drops its soft pin.
    void SoftPin(const std::string& key,
                 std::optional<Clock::time_point> deadline) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard);
        constexpr auto kTtl = std::chrono::hours(1);
        (void)guard->metadata().ApplySoftPin(
            ResolvedSoftPinRequest{.action = deadline ? SoftPinAction::ENABLE
                                                      : SoftPinAction::DISABLE,
                                   .ttl = kTtl},
            deadline ? *deadline - kTtl : now_);
    }
};

TEST_F(ShardedLeaseIndexTest,
       StandaloneIdentitySurvivesDeletionAndRejectsRepublication) {
    Publish("a");
    auto cursor = ns_.eviction_index().Scan(now_);
    auto entry = cursor->Next();
    ASSERT_TRUE(entry);
    {
        auto guard = ns_.objects.Write("a");
        ASSERT_TRUE(guard);
        guard->TearDown();
    }
    Publish("a");
    auto guard = ns_.objects.Write("a");
    ASSERT_TRUE(guard);
    EXPECT_FALSE(cursor->StillAt(*guard, *entry));
    EXPECT_EQ(entry->keys.front(), "a");
}

TEST_F(ShardedLeaseIndexTest,
       InPlaceStandaloneRepublicationRejectsOldEntryIdentity) {
    Publish("a");
    auto cursor = ns_.eviction_index().Scan(now_);
    auto entry = cursor->Next();
    ASSERT_TRUE(entry);
    {
        auto guard = ns_.objects.Write("a");
        ASSERT_TRUE(guard);
        guard->TearDown();
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)guard->Publish(UUID{1, 2}, Clock::time_point{}, 128,
                             std::move(replicas), std::nullopt, false,
                             ObjectDataType::UNKNOWN, "");
        guard->metadata().SetLeaseDeadline(now_ - std::chrono::seconds(10));
    }
    auto guard = ns_.objects.Write("a");
    ASSERT_TRUE(guard);
    EXPECT_FALSE(cursor->StillAt(*guard, *entry));
}

TEST_F(ShardedLeaseIndexTest, CursorExcludesPublicationsAddedAfterScanBegan) {
    Publish("first");
    auto cursor = ns_.eviction_index().ScanRanges(now_, 1);
    ASSERT_TRUE(cursor);
    Publish("later_same_bucket");
    PublishAt("later_older_bucket", now_ - std::chrono::seconds(20));
    const auto entry = cursor->Next();
    ASSERT_TRUE(entry);
    EXPECT_EQ(entry->keys.front(), "first");
    EXPECT_FALSE(cursor->Next());
}

TEST_F(ShardedLeaseIndexTest, BusyKeyIsNotWaitedOnByTryWrite) {
    Publish("a");
    auto hold = ns_.objects.Read("a");
    auto attempt = std::async(std::launch::async, [&] {
        return ns_.objects.TryWrite("a").has_value();
    });
    const auto ready = attempt.wait_for(std::chrono::seconds(1));
    EXPECT_EQ(ready, std::future_status::ready);
    hold.reset();
    EXPECT_FALSE(attempt.get());
    EXPECT_TRUE(ns_.objects.TryWrite("a"));
}

TEST_F(ShardedLeaseIndexTest, LiveLeaseIsRevalidatedAndRefiled) {
    Publish("a");
    auto cursor = ns_.eviction_index().Scan(now_);
    auto entry = cursor->Next();
    ASSERT_TRUE(entry);
    {
        auto guard = ns_.objects.Read("a");
        guard->metadata().ExtendReadLeaseTo(now_ + std::chrono::seconds(20));
    }
    {
        auto guard = ns_.objects.Write("a");
        EXPECT_FALSE(cursor->StillAt(*guard, *entry));
    }
    EXPECT_FALSE(ns_.eviction_index().Scan(now_)->Next());
    EXPECT_TRUE(
        ns_.eviction_index().Scan(now_ + std::chrono::seconds(30))->Next());
}

TEST_F(ShardedLeaseIndexTest,
       ExpiredReadRenewalRefilesIntoDueBucketAndWidenReclaimsItOnce) {
    for (const bool serial : {false, true}) {
        const std::string key = serial ? "serial" : "range";
        Publish(key);
        {
            auto guard = ns_.objects.Read(key);
            guard->metadata().ExtendReadLeaseTo(now_ - std::chrono::seconds(1));
        }
        auto cursor = ns_.eviction_index().ScanRanges(now_, 1);
        size_t visits = 0;
        auto check = [&](const auto& entry) {
            if (entry.keys.front() != key) {
                return true;
            }
            auto guard = ns_.objects.Write(key);
            // Refiled in-shard at its stale bucket, then admitted at its real
            // due bucket once widened.
            EXPECT_TRUE(cursor->StillAt(*guard, entry));
            ++visits;
            return true;
        };
        if (serial) {
            while (auto entry = cursor->Next()) {
                check(*entry);
            }
        } else {
            do {
                cursor->VisitRange(0, cursor->Limit(), check);
            } while (cursor->Widen());
        }
        EXPECT_EQ(cursor->Refiled(), 1u);
        EXPECT_EQ(visits, 1u);
        auto guard = ns_.objects.Write(key);
        guard->TearDown();
    }
}

// A serial walk reads each bucket as it reaches it, oldest first across the
// shards, refiling read-renewed entries in-shard so a renewed key is met once
// at its real due rank before newer buckets in other shards.
TEST_F(ShardedLeaseIndexTest, ASerialWalkMeetsARefiledKeyInItsTurn) {
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    PublishAt("renewed", now_ - 10 * w);
    PublishAt("older", now_ - 8 * w);
    PublishAt("newer", now_ - 4 * w);
    {
        auto guard = ns_.objects.Read("renewed");
        guard->metadata().ExtendReadLeaseTo(now_ - 6 * w);
    }
    // Keys written from other threads land in other shards.
    for (int t = 0; t < 4; ++t) {
        std::thread([&, t] {
            PublishAt("other" + std::to_string(t), now_ - (9 - 2 * t) * w);
        }).join();
    }

    auto cursor = ns_.eviction_index().Scan(now_);
    std::vector<std::string> walk;
    std::vector<int64_t> ranks;
    while (auto entry = cursor->Next()) {
        const std::string key(entry->keys.front());
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard);
        EXPECT_TRUE(cursor->StillAt(*guard, *entry)) << key;
        walk.push_back(key);
        ranks.push_back(entry->rank);
    }
    EXPECT_EQ(cursor->Refiled(), 1u);
    EXPECT_EQ(walk,
              (std::vector<std::string>{"other0", "older", "other1", "renewed",
                                        "other2", "newer", "other3"}));
    EXPECT_TRUE(std::is_sorted(ranks.begin(), ranks.end()));
}

// The other side of moving only forward: a key refiled behind where its
// shard's walk stands waits for the next walk. A key whose soft pin a writer
// drops is filed by its lease, behind the walk, and is not met twice.
TEST_F(ShardedLeaseIndexTest, ASerialWalkDoesNotMeetAKeyRefiledBehindItTwice) {
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    PublishAt("pinned", now_ - 6 * w);
    SoftPin("pinned", now_ - 4 * w);
    PublishAt("next", now_ - 2 * w);
    auto cursor = ns_.eviction_index().Scan(now_);
    std::vector<std::string> walk;
    while (auto entry = cursor->Next()) {
        const std::string key(entry->keys.front());
        walk.push_back(key);
        ASSERT_LT(walk.size(), 10u);
        if (key == "pinned") {
            // Filed by its lease, behind the walk.
            SoftPin(key, std::nullopt);
        }
    }
    EXPECT_EQ(walk, (std::vector<std::string>{"pinned", "next"}));
    // The next walk meets it.
    auto next_walk = ns_.eviction_index().Scan(now_);
    const auto next = next_walk->Next();
    ASSERT_TRUE(next);
    EXPECT_EQ(next->keys.front(), "pinned");
}

// On the range cursor, keys refiled into buckets a wave already read are
// revisited by one more wave at most once every due rank is scheduled, so a
// writer that keeps refiling a key into its due bucket cannot keep the walk
// going: here, each time the walk meets the key, a writer soft pins it and
// drops the soft pin again, which files it at its soft pin and back at its
// lease.
TEST_F(ShardedLeaseIndexTest, RangeWalkRevisitsRefiledKeysInOneWaveAtMost) {
    for (const bool serial : {false, true}) {
        const std::string key = serial ? "serial" : "range";
        Publish(key);
        auto cursor = ns_.eviction_index().ScanRanges(now_, 0);
        size_t visits = 0;
        auto visit = [&](const auto& entry) {
            if (entry.keys.front() != key) {
                return true;
            }
            ++visits;
            {
                auto guard = ns_.objects.Write(key);
                EXPECT_TRUE(cursor->StillAt(*guard, entry));
            }
            SoftPin(key, now_ + std::chrono::hours(1));
            SoftPin(key, std::nullopt);
            return true;
        };
        size_t waves = 0;
        if (serial) {
            while (auto entry = cursor->Next()) {
                visit(*entry);
                ASSERT_LT(visits, 10u);
            }
        } else {
            do {
                ++waves;
                cursor->VisitRange(0, cursor->Limit(), visit);
            } while (waves < 10 && cursor->Widen());
            EXPECT_EQ(waves, 2u);
        }
        EXPECT_EQ(visits, 2u) << key;
        auto guard = ns_.objects.Write(key);
        guard->TearDown();
    }
}

TEST_F(ShardedLeaseIndexTest,
       NegativeEpochCutoffRoundsTowardEarlierBucketAndExcludesFutureRanks) {
    const Clock::time_point before_epoch{std::chrono::milliseconds(-250)};
    const Clock::time_point cutoff{std::chrono::milliseconds(-210)};
    const Clock::time_point later{std::chrono::milliseconds(-150)};
    PublishAt("early", before_epoch);
    PublishAt("later", later);

    auto cursor = ns_.eviction_index().Scan(cutoff);
    auto first = cursor->Next();
    ASSERT_TRUE(first);
    EXPECT_EQ(first->keys.front(), "early");
    EXPECT_EQ(first->rank, -3);
    EXPECT_FALSE(cursor->Next());
}

TEST_F(ShardedLeaseIndexTest, GroupIsOneEntryAndRecreationGetsANewIdentity) {
    Publish("a", "g");
    Publish("b", "g");
    Publish("pinned", "", true);
    auto cursor = ns_.eviction_index().Scan(now_);
    EXPECT_EQ(cursor->Total(), 2u);
    auto entry = cursor->Next();
    ASSERT_TRUE(entry);
    EXPECT_EQ(
        (std::set<std::string_view>(entry->keys.begin(), entry->keys.end())),
        (std::set<std::string_view>{"a", "b"}));
    {
        auto guard = ns_.objects.Write("a");
        guard->TearDown();
    }
    {
        auto guard = ns_.objects.Write("b");
        guard->TearDown();
    }
    Publish("a", "g");
    {
        auto guard = ns_.objects.Write("a");
        EXPECT_FALSE(cursor->StillAt(*guard, *entry));
    }
    auto next = ns_.eviction_index().Scan(now_);
    EXPECT_EQ(next->Total(), 1u);
    EXPECT_TRUE(next->Next());
    EXPECT_FALSE(next->Next());
}

TEST_F(ShardedLeaseIndexTest,
       GroupMemberJoiningDuringScanHonorsSharedLeaseAndWholeGroupSemantics) {
    // Expired group: a member joining after Scan() starts is yielded together
    // with the existing group rather than stranded behind.
    Publish("a", "g_expired");
    auto expired_scan = ns_.eviction_index().Scan(now_);
    Publish("b", "g_expired");
    auto entry = expired_scan->Next();
    ASSERT_TRUE(entry);
    EXPECT_EQ(
        (std::set<std::string_view>(entry->keys.begin(), entry->keys.end())),
        (std::set<std::string_view>{"a", "b"}));
    for (const std::string_view key : entry->keys) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard);
        EXPECT_TRUE(expired_scan->StillAt(*guard, *entry));
        guard->TearDown();
    }

    // Live extension on join: moves the group out of due buckets if not yet
    // copied, and rejects already-copied entries via StillAt.
    Publish("c", "g_extended");
    auto scan_before_copy = ns_.eviction_index().Scan(now_);
    auto scan_after_copy = ns_.eviction_index().Scan(now_);
    auto copied = scan_after_copy->Next();
    ASSERT_TRUE(copied);
    PublishAt("d", now_ + std::chrono::seconds(20), "g_extended");
    EXPECT_FALSE(scan_before_copy->Next());
    {
        auto guard = ns_.objects.Write("c");
        ASSERT_TRUE(guard);
        EXPECT_FALSE(scan_after_copy->StillAt(*guard, *copied));
    }
}

TEST_F(ShardedLeaseIndexTest, DisjointWorkersSeeEachKeyOnceAcrossShards) {
    constexpr int kCount = 4000;
    for (int i = 0; i < kCount; ++i) {
        PublishAt("k" + std::to_string(i),
                  now_ - std::chrono::milliseconds(100 * (1 + (i % 16))));
    }
    auto cursor = ns_.eviction_index().ScanRanges(now_, 0);
    EXPECT_GT(cursor->Limit(), 1u);
    std::mutex mutex;
    std::set<std::string> seen;
    ThreadPool pool(4);
    const auto result = eviction::RunRanges(
        *cursor, pool, kCount,
        [&](uint32_t, const auto& entry, eviction::RangeStop&) {
            auto guard = ns_.objects.Write(entry.keys.front());
            EXPECT_TRUE(cursor->StillAt(*guard, entry));
            std::lock_guard lock(mutex);
            EXPECT_TRUE(seen.emplace(entry.keys.front()).second);
            return uint64_t{1};
        },
        cursor->GrainSize());
    EXPECT_EQ(result.progress, static_cast<uint64_t>(kCount));
    EXPECT_EQ(seen.size(), static_cast<size_t>(kCount));
    EXPECT_EQ(cursor->Examined(), static_cast<uint64_t>(kCount));
}

TEST_F(ShardedLeaseIndexTest,
       ConcurrentMultiThreadedWritesAndScansHaveNoRacesOrDanglingSlots) {
    for (int i = 0; i < 64; ++i) {
        Publish("k" + std::to_string(i));
    }
    std::atomic<bool> done{false};
    std::thread scanner([&] {
        while (!done.load(std::memory_order_relaxed)) {
            auto cursor = ns_.eviction_index().ScanRanges(now_, 0);
            cursor->VisitRange(0, cursor->Limit(), [&](const auto& entry) {
                auto guard = ns_.objects.TryWrite(entry.keys.front());
                if (guard) {
                    (void)cursor->StillAt(*guard, entry);
                }
                return true;
            });
        }
    });
    std::thread serial_scanner([&] {
        while (!done.load(std::memory_order_relaxed)) {
            auto cursor = ns_.eviction_index().Scan(now_);
            while (auto entry = cursor->Next()) {
                auto guard = ns_.objects.Write(entry->keys.front());
                if (guard) {
                    (void)cursor->StillAt(*guard, *entry);
                }
            }
        }
    });

    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            for (int i = 0; i < 200; ++i) {
                const auto key = "k" + std::to_string(t * 16 + (i % 16));
                {
                    auto guard = ns_.objects.Write(key);
                    if (guard) {
                        guard->TearDown();
                    }
                }
                PublishAt(
                    key, now_ - std::chrono::milliseconds(100 * (1 + (i % 8))));
            }
        });
    }
    for (auto& w : writers) {
        w.join();
    }
    done.store(true, std::memory_order_relaxed);
    scanner.join();
    serial_scanner.join();
    EXPECT_EQ(ns_.objects.ObjectCount(), 64u);
}

TEST_F(ShardedLeaseIndexTest, GroupReadRenewalRefilesInShardAndCountsMembers) {
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    PublishAt("g1", now_ - 10 * w, "grp");
    PublishAt("g2", now_ - 10 * w, "grp");
    {
        auto guard = ns_.objects.Read("g1");
        ASSERT_TRUE(guard);
        guard->metadata().ExtendReadLeaseTo(now_ - 2 * w);
    }

    auto cursor = ns_.eviction_index().ScanRanges(now_, 0);
    size_t visits = 0;
    do {
        cursor->VisitRange(0, cursor->Limit(), [&](const auto& entry) {
            EXPECT_EQ(entry.keys.size(), 2u);
            auto guard = ns_.objects.Write(entry.keys.front());
            EXPECT_TRUE(guard);
            if (guard) {
                EXPECT_TRUE(cursor->StillAt(*guard, entry));
            }
            ++visits;
            return true;
        });
    } while (cursor->Widen());
    EXPECT_EQ(cursor->Refiled(), 2u);
    EXPECT_EQ(visits, 1u);

    // Extending past `now_` refiles the whole group out of due buckets with
    // zero entries yielded.
    {
        auto guard = ns_.objects.Read("g2");
        ASSERT_TRUE(guard);
        guard->metadata().ExtendReadLeaseTo(now_ + std::chrono::seconds(30));
    }
    auto live_scan = ns_.eviction_index().Scan(now_);
    EXPECT_FALSE(live_scan->Next());
    EXPECT_EQ(live_scan->Refiled(), 2u);
}

TEST_F(ShardedLeaseIndexTest,
       ConcurrentInShardRefileTearDownAndLeaseRenewalsAreRaceFree) {
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    for (int i = 0; i < 48; ++i) {
        PublishAt("s" + std::to_string(i), now_ - 20 * w);
    }
    for (int g = 0; g < 8; ++g) {
        PublishAt("g" + std::to_string(g) + "_a", now_ - 20 * w,
                  "grp" + std::to_string(g));
        PublishAt("g" + std::to_string(g) + "_b", now_ - 20 * w,
                  "grp" + std::to_string(g));
    }

    std::atomic<bool> done{false};
    std::vector<std::thread> scanners;
    for (int t = 0; t < 2; ++t) {
        scanners.emplace_back([&] {
            while (!done.load(std::memory_order_relaxed)) {
                auto cursor = ns_.eviction_index().ScanRanges(now_, 0);
                do {
                    cursor->VisitRange(
                        0, cursor->Limit(), [&](const auto& entry) {
                            auto guard =
                                ns_.objects.TryWrite(entry.keys.front());
                            if (guard) {
                                (void)cursor->StillAt(*guard, entry);
                            }
                            return true;
                        });
                } while (cursor->Widen());
            }
        });
    }
    std::thread serial_scanner([&] {
        while (!done.load(std::memory_order_relaxed)) {
            auto cursor = ns_.eviction_index().Scan(now_);
            while (auto entry = cursor->Next()) {
                auto guard = ns_.objects.TryWrite(entry->keys.front());
                if (guard) {
                    (void)cursor->StillAt(*guard, *entry);
                }
            }
        }
    });

    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&, t] {
            for (int i = 0; i < 400; ++i) {
                const auto deadline = now_ - (15 - (i % 15)) * w;
                const std::string skey =
                    "s" + std::to_string((t * 12 + i) % 48);
                if (auto guard = ns_.objects.Read(skey)) {
                    guard->metadata().ExtendReadLeaseTo(deadline);
                }
                const std::string gkey =
                    "g" + std::to_string((t * 2 + i) % 8) + "_a";
                if (auto guard = ns_.objects.Read(gkey)) {
                    guard->metadata().ExtendReadLeaseTo(deadline);
                }
            }
        });
    }

    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t] {
            for (int i = 0; i < 200; ++i) {
                const std::string key = "s" + std::to_string(t * 12 + (i % 12));
                if (i % 3 == 0) {
                    // Tear down and republish in place under one write guard.
                    auto guard = ns_.objects.Write(key);
                    if (guard) {
                        guard->TearDown();
                        std::vector<Replica> replicas;
                        replicas.emplace_back(allocator_->allocate(128),
                                              ReplicaStatus::COMPLETE);
                        (void)guard->Publish(UUID{1, 2}, Clock::time_point{},
                                             128, std::move(replicas),
                                             std::nullopt, false,
                                             ObjectDataType::UNKNOWN, "");
                        guard->metadata().SetLeaseDeadline(now_ - 20 * w);
                    }
                } else if (i % 3 == 1) {
                    // Tear down and republish across separate guards.
                    {
                        auto guard = ns_.objects.Write(key);
                        if (guard) {
                            guard->TearDown();
                        }
                    }
                    PublishAt(key, now_ - 20 * w);
                } else {
                    // Update rank directly under write lock (races with
                    // in-shard refile updating atomic SlotEvictionState::rank).
                    auto guard = ns_.objects.Write(key);
                    if (guard) {
                        guard->metadata().SetLeaseDeadline(now_ -
                                                           (18 - (i % 10)) * w);
                    }
                }
            }
        });
    }

    for (auto& r : readers) {
        r.join();
    }
    for (auto& w_thread : writers) {
        w_thread.join();
    }
    done.store(true, std::memory_order_relaxed);
    for (auto& s : scanners) {
        s.join();
    }
    serial_scanner.join();
    EXPECT_EQ(ns_.objects.ObjectCount(), 64u);
}

// Once the heap first runs dry, a serial walk looks once more for buckets
// filed ahead of where each shard's walk stands, and no more: a writer that
// keeps filing a key ahead of the walk, into due buckets, cannot hold it.
TEST_F(ShardedLeaseIndexTest, ASerialWalkLooksAheadOnceMoreAtMost) {
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    PublishAt("moving", now_ - 20 * w);
    auto cursor = ns_.eviction_index().Scan(now_);
    int visits = 0;
    while (auto entry = cursor->Next()) {
        ASSERT_EQ(entry->keys.front(), "moving");
        ++visits;
        ASSERT_LT(visits, 10);
        // Filed ahead of the walk: two buckets later, still due.
        auto guard = ns_.objects.Write("moving");
        ASSERT_TRUE(guard);
        guard->metadata().SetLeaseDeadline(now_ - (20 - 2 * visits) * w);
    }
    EXPECT_EQ(visits, 2);
}

// A bucket a serial walk queued that is gone when the walk gets to it is
// passed over: a key filed into it again once the walk is past is behind the
// walk, and waits for the next one.
TEST_F(ShardedLeaseIndexTest, ASerialWalkMovesPastABucketThatWent) {
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    PublishAt("first", now_ - 10 * w);
    PublishAt("last", now_ - 4 * w);
    // Written from another thread, so filed in another shard.
    std::thread([&] { PublishAt("moved", now_ - 8 * w); }).join();
    const auto file_moved_at = [&](Clock::time_point deadline) {
        auto guard = ns_.objects.Write("moved");
        ASSERT_TRUE(guard);
        guard->metadata().SetLeaseDeadline(deadline);
    };
    const auto walk = [&](const auto& after_each) {
        std::vector<std::string> keys;
        auto cursor = ns_.eviction_index().Scan(now_);
        while (auto entry = cursor->Next()) {
            keys.emplace_back(entry->keys.front());
            after_each(keys.back());
            if (keys.size() >= 10) {
                break;
            }
        }
        return keys;
    };
    EXPECT_EQ(walk([&](const std::string& key) {
                  if (key == "first") {
                      // Its bucket goes before the walk gets to it, ...
                      file_moved_at(now_ + std::chrono::seconds(10));
                  } else if (key == "last") {
                      // ... and comes back once the walk is past it.
                      file_moved_at(now_ - 8 * w);
                  }
              }),
              (std::vector<std::string>{"first", "last"}));
    EXPECT_EQ(walk([](const std::string&) {}),
              (std::vector<std::string>{"first", "moved", "last"}));
}

// Writers that keep moving keys between due buckets and later ones, and that
// tear keys down and publish them again, make buckets go and come back as a
// serial walk reaches them. Every walk still ends, and meets each key once at
// most: a key published again after the walk began is left out.
TEST_F(ShardedLeaseIndexTest, ASerialWalkEndsWhileWritersMoveItsBuckets) {
    constexpr int kKeys = 256;
    constexpr int kWriters = 4;
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    const auto due_at = [&](int i) { return now_ - (1 + i % 32) * w; };
    for (int i = 0; i < kKeys; ++i) {
        PublishAt("k" + std::to_string(i), due_at(i));
    }
    std::atomic<bool> done{false};
    std::vector<std::thread> writers;
    for (int t = 0; t < kWriters; ++t) {
        writers.emplace_back([&, t] {
            // Each writer owns the keys k(t), k(t + kWriters), ...
            for (uint64_t n = 0; !done.load(std::memory_order_relaxed); ++n) {
                const int i = static_cast<int>((n * kWriters + t) % kKeys);
                const std::string key = "k" + std::to_string(i);
                if (n % 8 == 0) {
                    {
                        auto guard = ns_.objects.Write(key);
                        ASSERT_TRUE(guard);
                        guard->TearDown();
                    }
                    PublishAt(key, due_at(i));
                    continue;
                }
                auto guard = ns_.objects.Write(key);
                ASSERT_TRUE(guard);
                guard->metadata().SetLeaseDeadline(
                    n % 2 == 0 ? due_at(i) : now_ + std::chrono::seconds(10));
            }
        });
    }
    for (int walk = 0; walk < 200; ++walk) {
        std::set<std::string> met;
        auto cursor = ns_.eviction_index().Scan(now_);
        while (auto entry = cursor->Next()) {
            EXPECT_TRUE(met.emplace(entry->keys.front()).second)
                << entry->keys.front();
        }
    }
    done.store(true, std::memory_order_relaxed);
    for (auto& writer : writers) {
        writer.join();
    }
    EXPECT_EQ(ns_.objects.ObjectCount(), static_cast<size_t>(kKeys));
}

// A mock live range cursor: first wave exposes only 20 slots; after widening
// the remaining slots are reachable. Successful slots cannot be taken twice.
struct TwoWaves {
    unsigned wave = 0;
    std::array<std::atomic<bool>, 80> alive{};
    TwoWaves() {
        for (auto& item : alive) {
            item.store(true);
        }
    }
    uint64_t Limit() const { return alive.size(); }
    bool Widen() { return wave++ == 0; }
    template <typename Visit>
    void VisitRange(uint64_t begin, uint64_t end, Visit&& visit) {
        for (auto i = begin; i < end; ++i) {
            if ((wave == 0 && i >= 20) || !alive[i].load()) {
                continue;
            }
            if (!visit(i)) {
                return;
            }
        }
    }
};

TEST(RangeExecutorTest, RemainingGoalIsNotResetOnWiden) {
    TwoWaves cursor;
    ThreadPool pool(1);
    const auto result = eviction::RunRanges(
        cursor, pool, 60,
        [&](uint32_t, uint64_t i, eviction::RangeStop&) {
            return uint64_t(cursor.alive[i].exchange(false));
        },
        1);
    EXPECT_EQ(result.waves, 2u);
    EXPECT_EQ(result.progress, 60u);
    EXPECT_EQ(std::count_if(cursor.alive.begin(), cursor.alive.end(),
                            [](const auto& item) { return !item.load(); }),
              60);
}

TEST(RangeExecutorTest,
     ConcurrentOvershootIsOnlyInFlightEntriesNotAnExtraGoal) {
    TwoWaves cursor;
    ThreadPool pool(4);
    const auto result = eviction::RunRanges(
        cursor, pool, 60,
        [&](uint32_t, uint64_t i, eviction::RangeStop&) {
            return uint64_t(cursor.alive[i].exchange(false));
        },
        1);
    EXPECT_GE(result.progress, 60u);
    EXPECT_LE(result.progress, 63u);
}

TEST(RangeExecutorTest, VisitorStopEndsTheRunBeforeTheGoal) {
    TwoWaves cursor;
    ThreadPool pool(1);
    size_t visits = 0;
    const auto result = eviction::RunRanges(
        cursor, pool, 60,
        [&](uint32_t, uint64_t i, eviction::RangeStop& stop) {
            if (++visits == 5) {
                stop.Stop();
            }
            return uint64_t(cursor.alive[i].exchange(false));
        },
        1);
    EXPECT_EQ(result.waves, 1u);
    EXPECT_EQ(result.progress, 5u);
    EXPECT_EQ(visits, 5u);
}

TEST(RangeExecutorTest, AdmissionFailureDoesNotWaitOnAnUnadmittedFuture) {
    TwoWaves cursor;
    ThreadPool pool(2);
    pool.stop();
    EXPECT_THROW(
        eviction::RunRanges(cursor, pool, 60,
                            [](uint32_t, uint64_t, eviction::RangeStop&) {
                                return uint64_t{1};
                            }),
        std::runtime_error);
}

TEST(RangeExecutorTest, SerialExceptionPropagatesWithoutAnotherWave) {
    TwoWaves cursor;
    ThreadPool pool(1);
    size_t visits = 0;
    EXPECT_THROW(eviction::RunRanges(
                     cursor, pool, 60,
                     [&](uint32_t, uint64_t, eviction::RangeStop&) -> uint64_t {
                         ++visits;
                         throw std::runtime_error("injected");
                     },
                     1),
                 std::runtime_error);
    EXPECT_EQ(visits, 1u);
}

TEST(RangeExecutorTest, ExceptionJoinsWorkersBeforeReturning) {
    TwoWaves cursor;
    ThreadPool pool(4);
    std::atomic<int> active{0};
    EXPECT_THROW(
        eviction::RunRanges(
            cursor, pool, 60,
            [&](uint32_t, uint64_t i, eviction::RangeStop&) -> uint64_t {
                struct Scope {
                    std::atomic<int>& n;
                    explicit Scope(std::atomic<int>& n) : n(n) { ++n; }
                    ~Scope() { --n; }
                } scope(active);
                if (i == 3) {
                    throw std::runtime_error("injected");
                }
                return uint64_t(cursor.alive[i].exchange(false));
            },
            1),
        std::runtime_error);
    EXPECT_EQ(active.load(), 0);
}

class ParallelPolicy final : public eviction::EvictionPolicy {
   public:
    bool parallel_safe = true;

    bool SupportsParallel() const override { return parallel_safe; }

    tl::expected<eviction::Plan, eviction::SkipReason> Decide(
        const eviction::Candidate& c) const override {
        if (c.key().starts_with("soft") && !c.fallback) {
            return tl::make_unexpected(eviction::SkipReason::kDeferred);
        }
        // Left to their own manager, as a managed weight's members are:
        // skipped, and still filed where they are.
        if (c.key().starts_with("skip")) {
            return tl::make_unexpected(eviction::SkipReason::kExternalEvict);
        }
        eviction::Plan plan;
        for (const auto& replica : c.metadata().GetAllReplicas()) {
            plan.release.push_back(replica.id());
        }
        return plan;
    }
};

class ParallelReclaimer final : public eviction::Reclaimer {
   public:
    bool fail = false;
    bool parallel_safe = true;

    bool SupportsParallel() const override { return parallel_safe; }

    tl::expected<eviction::Effect, ErrorCode> Apply(
        metadata::Namespace&, const route::WriteGuard& hold,
        const eviction::Plan&, const eviction::Report&) override {
        if (fail) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        eviction::Effect effect;
        effect.detached =
            hold.metadata().PopReplicas([](const Replica&) { return true; });
        effect.released_bytes =
            effect.detached.size() * hold.metadata().TotalLength();
        effect.needs_teardown = true;
        effect.outcome = eviction::Outcome::kDropped;
        return effect;
    }

    void TearDown(metadata::Namespace&,
                  const route::WriteGuard& hold) override {
        hold.TearDown();
    }
};

// Queues every object for offload and releases nothing, as the
// OffloadingReclaimer does with an object's one memory replica, but on the
// range walk; with `keep`, it keeps every object instead (Outcome::kKept). From
// the `exhaust_at`-th Apply on, counting from one, it says nothing more can be
// taken (Effect::exhausted), as a full set of destinations does until a copy
// lands.
class QueueingReclaimer final : public eviction::Reclaimer {
   public:
    bool SupportsParallel() const override { return true; }

    tl::expected<eviction::Effect, ErrorCode> Apply(
        metadata::Namespace&, const route::WriteGuard& hold,
        const eviction::Plan&, const eviction::Report&) override {
        const uint64_t n = applies.fetch_add(1, std::memory_order_relaxed) + 1;
        eviction::Effect effect;
        effect.exhausted = exhaust_at != 0 && n >= exhaust_at;
        if (keep) {
            effect.outcome = eviction::Outcome::kKept;
            return effect;
        }
        effect.outcome = eviction::Outcome::kOffloadQueued;
        effect.offload_bytes = hold.metadata().TotalLength();
        return effect;
    }

    void TearDown(metadata::Namespace&, const route::WriteGuard&) override {}

    uint64_t exhaust_at = 0;
    bool keep = false;
    std::atomic<uint64_t> applies{0};
};

class ParallelEvictorNativeTest : public ::testing::Test {
   protected:
    std::shared_ptr<OffsetBufferAllocator> allocator_ =
        std::make_shared<OffsetBufferAllocator>(
            "parallel", 0x100000000ULL, 64 * 1024 * 1024, "parallel", "tcp");
    metadata::NamespaceTable namespaces_{[](const TenantId& id) {
        return std::make_unique<metadata::Namespace>(id);
    }};
    ParallelPolicy policy_;
    ParallelReclaimer reclaimer_;

    void Publish(const std::string& key, const std::string& group = "",
                 bool live = false) {
        auto& ns = namespaces_.GetOrCreate(TenantId{});
        auto guard = ns.objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, false,
                            ObjectDataType::UNKNOWN, group);
        guard.metadata().SetLeaseDeadline(
            live ? Clock::now() + std::chrono::hours(1) : Clock::time_point{});
    }

    // How many (rank, shard) work units the first wave of a range walk now
    // has, for a run whose namespace goal is `target` keys.
    uint64_t FirstWaveUnits(size_t target) {
        return namespaces_.GetOrCreate(TenantId{})
            .eviction_index()
            .ScanRanges(Clock::now(), target)
            ->Limit();
    }
};

TEST_F(ParallelEvictorNativeTest, AutomaticWorkersGrowAndShrinkWithFiledKeys) {
    class PopulationIndex final : public metadata::EvictionIndex {
        class EmptyCursor final : public RangeCursor {
           public:
            explicit EmptyCursor(size_t total) : total_(total) {}
            std::optional<Entry> Next() override { return std::nullopt; }
            bool StillAt(const route::WriteGuard&,
                         const Entry&) const override {
                return false;
            }
            size_t Total() const override { return total_; }
            uint64_t Limit() const override { return 0; }
            void VisitRange(uint64_t, uint64_t, const Visitor&) const override {
            }
            bool Widen() override { return false; }
            uint64_t Examined() const override { return 0; }

           private:
            size_t total_;
        };

       public:
        explicit PopulationIndex(const size_t& population)
            : EvictionIndex(false), population_(population) {}
        void OnRead(const route::ReadGuard&) override {}
        void OnWrite(const route::WriteGuard&) override {}
        std::unique_ptr<Cursor> Scan(Clock::time_point now) const override {
            return EvictionIndex::ScanRanges(now, 0);
        }
        std::unique_ptr<RangeCursor> ScanRanges(
            Clock::time_point, const TargetForTotal&) const override {
            return std::make_unique<EmptyCursor>(population_);
        }

       private:
        const size_t& population_;
    };

    size_t population = 0;
    metadata::NamespaceTable namespaces([&](const TenantId& id) {
        return std::make_unique<metadata::Namespace>(
            id, nullptr, nullptr,
            std::make_unique<PopulationIndex>(population));
    });
    (void)namespaces.GetOrCreate(TenantId{});
    eviction::Evictor evictor(namespaces, policy_, reclaimer_, {});
    const std::pair<size_t, uint32_t> cases[] = {
        {0, 1},
        {16000000, 1},
        {16000001, 2},
        {200000000, 13},
        {500000000, 32},
        {1024000001, 64},
        {std::numeric_limits<size_t>::max(), 64},
        {200000000, 13},
        {0, 1}};
    for (const auto& [filed, workers] : cases) {
        population = filed;
        const auto report =
            evictor.Run(TenantId{}, eviction::ByteGoal{.target_bytes = 1});
        EXPECT_EQ(report.workers, workers) << filed;
    }
    population = 500000000;
    eviction::Evictor fixed(namespaces, policy_, reclaimer_, {}, 4);
    EXPECT_EQ(
        fixed.Run(TenantId{}, eviction::ByteGoal{.target_bytes = 1}).workers,
        4u);
    reclaimer_.parallel_safe = false;
    eviction::Evictor serial(namespaces, policy_, reclaimer_, {});
    EXPECT_EQ(
        serial.Run(TenantId{}, eviction::ByteGoal{.target_bytes = 1}).workers,
        1u);
}

TEST_F(ParallelEvictorNativeTest, ConcurrentRoundHonorsGoalAndKeepsLiveLeases) {
    for (int i = 0; i < 33000; ++i) {
        Publish(std::to_string(i), "", i < 1000);
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_GE(report.evicted_objects, 3300u);
    EXPECT_LE(report.evicted_objects, 3303u);
    EXPECT_EQ(report.released_bytes, report.evicted_objects * 128);
    EXPECT_GT(report.scanned_slots, 0u);
    auto& ns = namespaces_.GetOrCreate(TenantId{});
    for (int i = 0; i < 1000; ++i) {
        EXPECT_TRUE(ns.objects.Read(std::to_string(i)));
    }
}

TEST_F(ParallelEvictorNativeTest, GroupIsNotSplitByGoal) {
    for (int i = 0; i < 10; ++i) {
        Publish("g" + std::to_string(i), "g");
    }
    for (int i = 0; i < 90; ++i) {
        auto& ns = namespaces_.GetOrCreate(TenantId{});
        auto guard = ns.objects.WriteKey("k" + std::to_string(i));
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, false,
                            ObjectDataType::UNKNOWN, "");
        guard.metadata().SetLeaseDeadline(
            Clock::time_point{metadata::LeaseEvictionIndex::kBucketWidth});
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(eviction::Scope::All(), {.target_ratio = .01});
    EXPECT_EQ(report.evicted_objects, 10u);
    EXPECT_EQ(report.Count(eviction::Outcome::kDropped), 10u);
    auto& ns = namespaces_.GetOrCreate(TenantId{});
    for (int i = 0; i < 90; ++i) {
        EXPECT_TRUE(ns.objects.Read("k" + std::to_string(i)));
    }
}

TEST_F(ParallelEvictorNativeTest,
       OlderRankSkippedWidensIntoNextRankWithoutSkippingIntermediateRank) {
    auto& ns = namespaces_.GetOrCreate(TenantId{});
    auto publish_at = [&](const std::string& key, Clock::time_point deadline) {
        auto guard = ns.objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, false,
                            ObjectDataType::UNKNOWN, "");
        guard.metadata().SetLeaseDeadline(deadline);
    };
    const auto w = metadata::LeaseEvictionIndex::kBucketWidth;
    for (int i = 0; i < 5; ++i) {
        publish_at("r0_" + std::to_string(i), Clock::time_point{});
        auto read = ns.objects.Read("r0_" + std::to_string(i));
        read->metadata().ExtendReadLeaseTo(Clock::now() +
                                           std::chrono::hours(1));
    }
    for (int i = 0; i < 5; ++i) {
        publish_at("r1_" + std::to_string(i), Clock::time_point{w});
    }
    for (int i = 0; i < 10; ++i) {
        publish_at("r2_" + std::to_string(i), Clock::time_point{2 * w});
    }

    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_EQ(report.evicted_objects, 2u);
    EXPECT_EQ(report.scan_waves, 2u);
    for (int i = 0; i < 10; ++i) {
        EXPECT_TRUE(ns.objects.Read("r2_" + std::to_string(i)));
    }
}

TEST_F(ParallelEvictorNativeTest,
       DeferredGroupIsVisitedOnceAndFallbackWaitsForWorkers) {
    for (int i = 0; i < 10; ++i) {
        Publish("soft" + std::to_string(i), "soft-group");
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report = evictor.Run(eviction::Scope::All(),
                                    {.target_ratio = .5, .min_ratio = .1});
    EXPECT_EQ(report.evicted_objects, 10u);
    EXPECT_EQ(report.visited, 20u);
}

TEST_F(ParallelEvictorNativeTest, ByteGoalCountsFreedBytes) {
    for (int i = 0; i < 2000; ++i) {
        Publish(std::to_string(i));
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(TenantId{}, eviction::ByteGoal{.target_bytes = 128000});
    EXPECT_GE(report.released_bytes, 128000u);
    EXPECT_LE(report.released_bytes, 128000u + 3 * 128);
    EXPECT_EQ(report.released_bytes, report.evicted_objects * 128);
}

TEST_F(ParallelEvictorNativeTest, ByteGoalReclaimsExpiredReadRenewalsInOneRun) {
    for (const uint32_t workers : {1u, 4u}) {
        for (const bool parallel_safe : {false, true}) {
            const std::string suffix = std::to_string(workers) +
                                       (parallel_safe ? "parallel" : "serial");
            const std::string expired = "expired-" + suffix;
            const std::string live = "live-" + suffix;
            Publish(expired);
            Publish(live);
            auto& ns = namespaces_.GetOrCreate(TenantId{});
            {
                auto guard = ns.objects.Read(expired);
                guard->metadata().ExtendReadLeaseTo(Clock::now() -
                                                    std::chrono::seconds(1));
            }
            {
                auto guard = ns.objects.Read(live);
                guard->metadata().ExtendReadLeaseTo(Clock::now() +
                                                    std::chrono::hours(1));
            }
            reclaimer_.parallel_safe = parallel_safe;
            eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {},
                                      workers);
            const auto report = evictor.Run(
                TenantId{}, eviction::ByteGoal{.target_bytes = 128});
            EXPECT_EQ(report.evicted_objects, 1u);
            EXPECT_EQ(report.released_bytes, 128u);
            EXPECT_FALSE(ns.objects.Read(expired));
            EXPECT_TRUE(ns.objects.Read(live));
            if (auto guard = ns.objects.Write(expired)) {
                guard->TearDown();
            }
            if (auto guard = ns.objects.Write(live)) {
                guard->TearDown();
            }
        }
    }
}

TEST_F(ParallelEvictorNativeTest,
       RenewedKeysAreRefiledOnceAndNoProgressTerminates) {
    for (int i = 0; i < 50; ++i) {
        Publish(std::to_string(i));
    }
    auto& ns = namespaces_.GetOrCreate(TenantId{});
    for (int i = 0; i < 50; ++i) {
        auto guard = ns.objects.Read(std::to_string(i));
        guard->metadata().ExtendReadLeaseTo(Clock::now() +
                                            std::chrono::hours(1));
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    auto report = evictor.Run(eviction::Scope::All(), {.target_ratio = .5});
    EXPECT_EQ(report.visited, 0u);
    EXPECT_EQ(report.evicted_objects, 0u);
    EXPECT_EQ(report.moved, 50u);
    EXPECT_EQ(report.scan_waves, 1u);
    report = evictor.Run(eviction::Scope::All(), {.target_ratio = .5});
    EXPECT_EQ(report.visited, 0u);
    EXPECT_EQ(report.evicted_objects, 0u);
    EXPECT_LE(report.scan_waves, 1u);
}

// On the range walk too, a key whose memory is held, and a soft-pinned key
// when soft pins stay (an index that defers them), are left out: the workers
// neither lock nor judge them. The soft-pinned keys stay counted among the
// filed keys, the held ones do not; letting go of one and unpinning another,
// each under its write lock, hands both to the next run.
TEST_F(ParallelEvictorNativeTest, HeldAndSoftPinnedKeysAreLeftOutOfTheRange) {
    metadata::NamespaceTable namespaces{[](const TenantId& id) {
        return std::make_unique<metadata::Namespace>(
            id, nullptr, nullptr,
            std::make_unique<metadata::LeaseEvictionIndex>(
                metadata::LeaseEvictionIndex::Options{
                    .defer_until_soft_pin_expiry = true}));
    }};
    auto& ns = namespaces.GetOrCreate(TenantId{});
    constexpr size_t kPlain = 2000;
    constexpr size_t kEach = 100;
    const auto soft_pin = [&](const std::string& key, SoftPinAction action) {
        auto guard = ns.objects.Write(key);
        ASSERT_TRUE(guard);
        (void)guard->metadata().ApplySoftPin(
            ResolvedSoftPinRequest{.action = action,
                                   .ttl = std::chrono::hours(1)},
            Clock::now());
    };
    std::map<std::string, ReplicaPin> pins;
    const auto refcount = [&](const std::string& key, bool hold) {
        auto guard = ns.objects.Write(key);
        ASSERT_TRUE(guard);
        Replica* replica = guard->metadata().GetReplicaByID(
            guard->metadata().GetAllReplicas()[0].id());
        if (hold) {
            pins[key] = replica->Pin();
        } else {
            pins.erase(key);  // under the guard, whose release refiles the key
        }
    };
    const auto publish = [&](const std::string& key) {
        auto guard = ns.objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, false,
                            ObjectDataType::UNKNOWN, "");
        guard.metadata().SetLeaseDeadline(Clock::time_point{});
    };
    for (size_t i = 0; i < kPlain; ++i) {
        publish(std::to_string(i));
    }
    for (size_t i = 0; i < kEach; ++i) {
        publish("pinned" + std::to_string(i));
        soft_pin("pinned" + std::to_string(i), SoftPinAction::ENABLE);
        publish("held" + std::to_string(i));
        refcount("held" + std::to_string(i), /*hold=*/true);
    }
    eviction::Evictor evictor(namespaces, policy_, reclaimer_, {}, 4);
    const eviction::ObjectGoal all{.target_ratio = 1.0, .min_ratio = 1.0};

    auto report = evictor.Run(eviction::Scope::All(), all);
    EXPECT_EQ(report.workers, 4u);
    EXPECT_EQ(report.filed, kPlain + kEach);
    EXPECT_EQ(report.visited, kPlain);
    EXPECT_EQ(report.evicted_objects, kPlain);

    soft_pin("pinned0", SoftPinAction::DISABLE);
    refcount("held0", /*hold=*/false);
    report = evictor.Run(eviction::Scope::All(), all);
    EXPECT_EQ(report.filed, kEach + 1);
    EXPECT_EQ(report.visited, 2u);
    EXPECT_EQ(report.evicted_objects, 2u);
    EXPECT_FALSE(ns.objects.Read("pinned0").has_value());
    EXPECT_FALSE(ns.objects.Read("held0").has_value());
    for (size_t i = 1; i < kEach; ++i) {
        EXPECT_TRUE(ns.objects.Read("pinned" + std::to_string(i)).has_value());
        EXPECT_TRUE(ns.objects.Read("held" + std::to_string(i)).has_value());
    }
}

// With count_queued, a queued offload counts toward the goal on the range walk
// as Met() counts it on the serial walk, so the workers stop at the share
// instead of queueing every key they meet.
TEST_F(ParallelEvictorNativeTest,
       QueuedOffloadsCountTowardTheGoalOnTheRangeWalk) {
    // One thread files a run of keys in one shard before it moves to the
    // next: enough keys to spread over more shards than there are workers.
    for (int i = 0; i < 4000; ++i) {
        Publish(std::to_string(i));
    }
    QueueingReclaimer queueing;
    eviction::Evictor evictor(namespaces_, policy_, queueing, {}, 4);
    constexpr auto kQueued = eviction::Outcome::kOffloadQueued;
    // Enough work units for every worker to take part.
    EXPECT_GE(FirstWaveUnits(400), 4u);

    auto report = evictor.Run(eviction::Scope::All(),
                              {.target_ratio = .1, .count_queued = true});
    EXPECT_EQ(report.workers, 4u);
    EXPECT_GE(report.scan_waves, 1u);
    // At most one entry in flight per other worker past the goal.
    EXPECT_GE(report.Count(kQueued), 400u);
    EXPECT_LE(report.Count(kQueued), 403u);
    EXPECT_EQ(report.evicted_objects, 0u);
    EXPECT_EQ(report.offload_bytes, report.Count(kQueued) * 128);

    // Not counted, the walk goes on through every key.
    report = evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_EQ(report.Count(kQueued), 4000u);

    // A byte goal counts the bytes pinned for offload.
    report = evictor.Run(
        TenantId{},
        eviction::ByteGoal{.target_bytes = 50 * 128, .count_queued = true});
    EXPECT_GE(report.offload_bytes, 50u * 128);
    EXPECT_LE(report.offload_bytes, 53u * 128);
    EXPECT_EQ(report.released_bytes, 0u);
}

// A reclaimer that can take nothing more ends the range walk, as it ends the
// serial one: each other worker applies at most once more, and that Apply
// tells it too, and no worker reads further buckets. So does an object it
// keeps, which makes no progress (an object kept because every destination
// is full).
TEST_F(ParallelEvictorNativeTest, AnExhaustedReclaimerEndsTheRangeWalk) {
    for (int i = 0; i < 4000; ++i) {
        Publish(std::to_string(i));
    }
    EXPECT_GE(FirstWaveUnits(4000), 4u);
    for (const bool keep : {false, true}) {
        SCOPED_TRACE(keep ? "kept" : "queued");
        QueueingReclaimer queueing;
        queueing.exhaust_at = 10;
        queueing.keep = keep;
        eviction::Evictor evictor(namespaces_, policy_, queueing, {}, 4);

        const auto report =
            evictor.Run(eviction::Scope::All(),
                        {.target_ratio = 1.0, .count_queued = true});

        EXPECT_EQ(report.workers, 4u);
        EXPECT_TRUE(report.exhausted);
        EXPECT_LE(queueing.applies.load(), 10u + 3u);
        // The bucket each worker had in hand when it stopped, not the rest.
        EXPECT_LT(report.scanned_slots, 4000u);
        EXPECT_EQ(report.Count(keep ? eviction::Outcome::kKept
                                    : eviction::Outcome::kOffloadQueued),
                  queueing.applies.load());
    }
}

// An exhausted range walk leaves the namespaces after its own to the next run,
// which starts one namespace further on, as a serial walk does: the workers
// of the next namespace start with reports of their own.
TEST_F(ParallelEvictorNativeTest,
       AnExhaustedRangeWalkLeavesTheRestToTheNextRun) {
    struct AppliedIn final : eviction::EvictionObserver {
        bool SupportsParallel() const override { return true; }
        void OnApplied(const eviction::ObjectView& view,
                       const eviction::Effect&) override {
            std::lock_guard lock(mutex);
            tenants.insert(view.tenant_id().value());
        }
        std::set<std::string> Take() {
            std::lock_guard lock(mutex);
            return std::exchange(tenants, {});
        }
        std::mutex mutex;
        std::set<std::string> tenants;
    } applied_in;
    for (const std::string tenant : {"a", "b"}) {
        auto& ns = namespaces_.GetOrCreate(TenantId(tenant));
        for (int i = 0; i < 2000; ++i) {
            const std::string key = tenant + std::to_string(i);
            auto guard = ns.objects.WriteKey(key);
            std::vector<Replica> replicas;
            replicas.emplace_back(allocator_->allocate(128),
                                  ReplicaStatus::COMPLETE);
            (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                                std::move(replicas), std::nullopt, false,
                                ObjectDataType::UNKNOWN, "");
            guard.metadata().SetLeaseDeadline(Clock::time_point{});
        }
    }
    // Every Apply says nothing more can be taken.
    QueueingReclaimer queueing;
    queueing.exhaust_at = 1;
    eviction::Evictor evictor(namespaces_, policy_, queueing, {&applied_in}, 4);
    const eviction::ObjectGoal all{.target_ratio = 1.0, .count_queued = true};

    auto report = evictor.Run(eviction::Scope::All(), all);
    EXPECT_EQ(report.workers, 4u);
    EXPECT_TRUE(report.exhausted);
    EXPECT_LE(queueing.applies.load(), 4u);
    const auto first = applied_in.Take();
    ASSERT_EQ(first.size(), 1u);

    report = evictor.Run(eviction::Scope::All(), all);
    EXPECT_TRUE(report.exhausted);
    const auto second = applied_in.Take();
    ASSERT_EQ(second.size(), 1u);
    EXPECT_NE(*second.begin(), *first.begin());
}

// What a worker's pass queued without releasing memory is not in its report;
// the pass the fallback runs in takes it over (TakeFrom), so a minimum the
// workers' queued offloads met takes no deferred key.
TEST_F(ParallelEvictorNativeTest, TheFallbackCountsWhatTheWorkersQueued) {
    struct DeferredApplies final : eviction::EvictionObserver {
        bool SupportsParallel() const override { return true; }
        void OnApplied(const eviction::ObjectView& view,
                       const eviction::Effect&) override {
            if (view.key().starts_with("soft")) {
                n.fetch_add(1, std::memory_order_relaxed);
            }
        }
        std::atomic<uint64_t> n{0};
    } deferred;
    // The walk meets the deferred keys first, then those it queues.
    for (int i = 0; i < 100; ++i) {
        Publish("soft" + std::to_string(i));
    }
    for (int i = 0; i < 100; ++i) {
        Publish(std::to_string(i));
    }
    QueueingReclaimer queueing;
    eviction::Evictor evictor(namespaces_, policy_, queueing, {&deferred}, 4);

    // Target and minimum are both half of the 200 keys: the 100 the workers
    // queue meet the minimum.
    const auto report = evictor.Run(
        eviction::Scope::All(),
        {.target_ratio = .5, .min_ratio = .5, .count_queued = true});
    EXPECT_EQ(report.workers, 4u);
    EXPECT_EQ(deferred.n.load(), 0u);
    EXPECT_EQ(report.Count(eviction::Outcome::kOffloadQueued), 100u);
}

// A writer that keeps refiling keys into the due buckets a walk has read: it
// soft pins each key the policy skips and drops the soft pin again, which
// files the key back at its lease. A walk still ends. On the range cursor,
// whose first wave takes every due rank for a tenant's byte goal, a walk
// revisits refiled keys in one more wave at most, on one worker or several.
// A serial walk (a reclaimer that cannot run concurrently) reads the index as
// it goes, only moves forward and meets each key once at most.
TEST_F(ParallelEvictorNativeTest, WritesThatRefileDueKeysDoNotHoldTheWalk) {
    constexpr int kSkipped = 2000;
    struct Case {
        const char* name;
        bool parallel_safe;
        // 0 sizes the run by its filed keys: one worker here.
        uint32_t workers;
    };
    // Soft pins stay, so setting or dropping one moves its key.
    metadata::NamespaceTable namespaces{[](const TenantId& id) {
        return std::make_unique<metadata::Namespace>(
            id, nullptr, nullptr,
            std::make_unique<metadata::LeaseEvictionIndex>(
                metadata::LeaseEvictionIndex::Options{
                    .defer_until_soft_pin_expiry = true}));
    }};
    for (const Case& c :
         {Case{"serial", false, 4}, Case{"serial, automatic workers", false, 0},
          Case{"one worker", true, 1}, Case{"automatic workers", true, 0},
          Case{"four workers", true, 4}}) {
        SCOPED_TRACE(c.name);
        const TenantId tenant(std::string("t-") + c.name);
        auto& ns = namespaces.GetOrCreate(tenant);
        for (int i = 0; i < kSkipped; ++i) {
            auto guard = ns.objects.WriteKey("skip" + std::to_string(i));
            std::vector<Replica> replicas;
            replicas.emplace_back(allocator_->allocate(128),
                                  ReplicaStatus::COMPLETE);
            (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                                std::move(replicas), std::nullopt, false,
                                ObjectDataType::UNKNOWN, "");
            guard.metadata().SetLeaseDeadline(
                Clock::now() - std::chrono::milliseconds(100 * (i % 50)));
        }
        reclaimer_.parallel_safe = c.parallel_safe;
        eviction::Evictor evictor(namespaces, policy_, reclaimer_, {},
                                  c.workers);

        std::atomic<bool> done{false};
        std::thread writer([&] {
            const auto soft_pin = [&](const std::string& key,
                                      SoftPinAction action) {
                auto guard = ns.objects.Write(key);
                ASSERT_TRUE(guard);
                (void)guard->metadata().ApplySoftPin(
                    ResolvedSoftPinRequest{.action = action,
                                           .ttl = std::chrono::hours(1)},
                    Clock::now());
            };
            // Bounded, so a walk that keeps meeting the keys ends too.
            const auto until =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            for (int i = 0; !done.load(std::memory_order_relaxed) &&
                            std::chrono::steady_clock::now() < until;
                 i = (i + 1) % kSkipped) {
                const std::string key = "skip" + std::to_string(i);
                soft_pin(key, SoftPinAction::ENABLE);
                soft_pin(key, SoftPinAction::DISABLE);
            }
        });
        // More than the keys hold: the walk goes through them all.
        const auto report = evictor.Run(
            tenant, eviction::ByteGoal{.target_bytes = 2 * kSkipped * 128});
        done = true;
        writer.join();

        EXPECT_EQ(report.evicted_objects, 0u);
        EXPECT_GT(report.visited, 0u);
        if (!c.parallel_safe) {
            // The serial cursor, with key locks that wait for the writer. A
            // key soft pinned as the walk passes its bucket is not met.
            EXPECT_EQ(report.workers, 1u);
            EXPECT_EQ(report.scan_waves, 0u);
            EXPECT_EQ(report.busy, 0u);
            EXPECT_LE(report.visited, static_cast<uint64_t>(kSkipped));
            continue;
        }
        // The first wave, and one that revisits what was refiled.
        EXPECT_EQ(report.workers, std::max(c.workers, 1u));
        EXPECT_GE(report.scan_waves, 1u);
        EXPECT_LE(report.scan_waves, 2u);
        // A worker's key lock does not wait: a key the writer holds is busy
        // instead of visited. A key is filed in one due bucket, so each wave
        // meets it once at most.
        EXPECT_LE(report.visited + report.busy, 2u * kSkipped);
    }
}

TEST_F(ParallelEvictorNativeTest, ReclaimFailureCancelsWorkers) {
    for (int i = 0; i < 50; ++i) {
        Publish(std::to_string(i));
    }
    reclaimer_.fail = true;
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(eviction::Scope::All(), {.target_ratio = .5});
    EXPECT_TRUE(report.stopped);
    EXPECT_EQ(report.evicted_objects, 0u);
    EXPECT_LT(report.visited, 50u);
}

TEST_F(ParallelEvictorNativeTest,
       APolicyWithoutParallelCapabilityKeepsSerialExecution) {
    policy_.parallel_safe = false;
    for (int i = 0; i < 50; ++i) {
        Publish(std::to_string(i));
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_EQ(report.evicted_objects, 5u);
    EXPECT_EQ(report.workers, 1u);
    EXPECT_EQ(report.scan_waves, 0u);
}

TEST_F(ParallelEvictorNativeTest,
       AReclaimerWithoutParallelCapabilityKeepsSerialExecution) {
    reclaimer_.parallel_safe = false;
    for (int i = 0; i < 50; ++i) {
        Publish(std::to_string(i));
    }
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {}, 4);
    const auto report =
        evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_EQ(report.evicted_objects, 5u);
    EXPECT_EQ(report.workers, 1u);
    EXPECT_EQ(report.scan_waves, 0u);
}

TEST_F(ParallelEvictorNativeTest,
       AnObserverWithoutParallelCapabilityKeepsSerialExecution) {
    struct DefaultSerialObserver : eviction::EvictionObserver {
        uint64_t n = 0;
        void OnApplied(const eviction::ObjectView&,
                       const eviction::Effect&) override {
            ++n;
        }
    } serial_observer;
    for (int i = 0; i < 50; ++i) {
        Publish(std::to_string(i));
    }
    eviction::Evictor serial_evictor(namespaces_, policy_, reclaimer_,
                                     {&serial_observer}, 4);
    const auto serial_report =
        serial_evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_EQ(serial_report.evicted_objects, 5u);
    EXPECT_EQ(serial_observer.n, 5u);
    EXPECT_EQ(serial_report.scan_waves, 0u);

    struct ParallelObserver : eviction::EvictionObserver {
        std::atomic<uint64_t> n{0};
        bool SupportsParallel() const override { return true; }
        void OnApplied(const eviction::ObjectView&,
                       const eviction::Effect&) override {
            n.fetch_add(1, std::memory_order_relaxed);
        }
    } parallel_observer;
    eviction::Evictor parallel_evictor(namespaces_, policy_, reclaimer_,
                                       {&parallel_observer}, 4);
    const auto parallel_report =
        parallel_evictor.Run(eviction::Scope::All(), {.target_ratio = .1});
    EXPECT_GE(parallel_report.evicted_objects, 5u);
    EXPECT_EQ(parallel_observer.n.load(), parallel_report.evicted_objects);
    EXPECT_GE(parallel_report.scan_waves, 1u);
}

}  // namespace
}  // namespace mooncake
