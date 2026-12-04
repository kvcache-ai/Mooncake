#include "metadata/lease_eviction_index.h"

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "allocator.h"
#include "metadata/namespace.h"
#include "object_test_helpers.h"

namespace mooncake {
namespace {

using Clock = std::chrono::system_clock;
using metadata::EvictionIndex;
using metadata::LeaseEvictionIndex;
using std::chrono::milliseconds;
using std::chrono::seconds;

// A namespace whose writes the lease eviction index follows, and an allocator
// that hands out the memory replicas its objects hold.
class LeaseEvictionIndexTest : public ::testing::Test {
   protected:
    LeaseEvictionIndexTest() : LeaseEvictionIndexTest(/*defer=*/false) {}
    explicit LeaseEvictionIndexTest(bool defer_until_soft_pin_expiry)
        : ns_(TenantId(), nullptr, nullptr,
              std::make_unique<LeaseEvictionIndex>(LeaseEvictionIndex::Options{
                  .defer_until_soft_pin_expiry =
                      defer_until_soft_pin_expiry})) {}

    // Publishes `key` holding `replicas` memory replicas in `status`, with its
    // lease ending at `deadline`.
    void Publish(const std::string& key, Clock::time_point deadline,
                 ReplicaStatus status = ReplicaStatus::COMPLETE,
                 bool hard_pinned = false, int replicas = 1) {
        auto guard = ns_.objects.WriteKey(key);
        PublishIn(guard, key, std::string(), status, hard_pinned, replicas);
        SetDeadline(guard.metadata(), deadline);
    }

    // Publishes `key` in `group_id`, setting the lease its members share.
    void PublishInGroup(const std::string& key, const std::string& group_id,
                        Clock::time_point deadline) {
        auto guard = ns_.objects.WriteKey(key);
        PublishIn(guard, key, group_id);
        SetDeadline(guard.metadata(), deadline);
    }

    // Publishes under `guard`, which holds `key` and no object.
    void PublishIn(const route::WriteGuard& guard, const std::string& key,
                   const std::string& group_id,
                   ReplicaStatus status = ReplicaStatus::COMPLETE,
                   bool hard_pinned = false, int count = 1) {
        std::vector<Replica> replicas;
        for (int i = 0; i < count; ++i) {
            replicas.emplace_back(allocator_->allocate(128), status);
        }
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, hard_pinned,
                            ObjectDataType::UNKNOWN, group_id);
    }

    void PublishWithReplicas(metadata::Namespace& ns, const std::string& key,
                             size_t replica_count, Clock::time_point deadline,
                             const std::string& group_id = {}) {
        auto guard = ns.objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.reserve(replica_count);
        for (size_t i = 0; i < replica_count; ++i) {
            replicas.emplace_back(allocator_->allocate(128),
                                  ReplicaStatus::COMPLETE);
        }
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, false,
                            ObjectDataType::UNKNOWN, group_id);
        SetDeadline(guard.metadata(), deadline);
    }

    ReplicaBusyGuard AcquireBusyOn(metadata::Namespace& ns,
                                   const std::string& key,
                                   size_t replica_index = 0) {
        auto guard = ns.objects.Write(key);
        EXPECT_TRUE(guard.has_value());
        ReplicaBusyGuard busy;
        size_t idx = 0;
        guard->metadata().VisitReplicas(
            [](const Replica& r) {
                return r.is_memory_replica() && r.is_completed();
            },
            [&](Replica& r) {
                if (idx++ == replica_index) busy = r.AcquireBusy();
            });
        EXPECT_TRUE(busy.Active());
        return busy;
    }

    static std::vector<std::set<std::string>> DueEntriesIn(
        const metadata::Namespace& ns, Clock::time_point now) {
        auto cursor = ns.eviction_index().Scan(now);
        std::vector<std::set<std::string>> out;
        while (auto entry = cursor->Next()) {
            out.emplace_back(entry->keys.begin(), entry->keys.end());
        }
        return out;
    }

    static void SetDeadline(const ObjectMetadata& metadata,
                            Clock::time_point deadline) {
        SpinLocker locker(&metadata.lock);
        metadata.lease_->SetDeadline(deadline);
    }

    // Under `key`'s write lock at t0_, as BatchUpdateSoftPin does: pins it
    // until `ttl` after t0_ (ENABLE), or unpins it (DISABLE).
    void SoftPin(const std::string& key, SoftPinAction action,
                 milliseconds ttl = milliseconds::zero()) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        (void)guard->metadata().ApplySoftPin(
            ResolvedSoftPinRequest{.action = action, .ttl = ttl}, t0_);
    }

    // Under `key`'s write lock, as a task that copies the replica does: marks
    // the `index`-th replica busy (Replica::AcquireBusy), or drops the last
    // busy guard taken on it.
    void Hold(const std::string& key, size_t index = 0) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        ObjectMetadata& metadata = guard->metadata();
        ASSERT_LT(index, metadata.GetAllReplicas().size());
        Replica* replica =
            metadata.GetReplicaByID(metadata.GetAllReplicas()[index].id());
        ASSERT_NE(replica, nullptr);
        busy_guards_[{key, index}].push_back(replica->AcquireBusy());
    }
    void LetGo(const std::string& key, size_t index = 0) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        auto& guards = busy_guards_[{key, index}];
        ASSERT_FALSE(guards.empty());
        guards.pop_back();  // releases busy guard before the write guard goes
    }

    // An entry a walk handed out, with its keys copied off the cursor.
    struct WalkedEntry {
        std::vector<std::string> keys;
        EvictionIndex::Rank rank;
    };

    // Every entry a walk at `now` hands out, in order.
    std::vector<WalkedEntry> Walk(Clock::time_point now) const {
        auto cursor = ns_.eviction_index().Scan(now);
        std::vector<WalkedEntry> entries;
        while (auto entry = cursor->Next()) {
            entries.push_back(WalkedEntry{
                {entry->keys.begin(), entry->keys.end()}, entry->rank});
        }
        return entries;
    }

    // The keys a walk at `now` hands out, in order, one entry's together.
    std::vector<std::string> DueKeys(Clock::time_point now) const {
        std::vector<std::string> keys;
        for (const auto& entry : Walk(now)) {
            keys.insert(keys.end(), entry.keys.begin(), entry.keys.end());
        }
        return keys;
    }

    // The entries a walk at `now` hands out, each as the set of its keys.
    std::vector<std::set<std::string>> DueEntries(Clock::time_point now) const {
        std::vector<std::set<std::string>> entries;
        for (const auto& entry : Walk(now)) {
            entries.emplace_back(entry.keys.begin(), entry.keys.end());
        }
        return entries;
    }

    size_t Filed() const { return ns_.eviction_index().Scan(t0_)->Total(); }

    const Clock::time_point t0_{seconds(1000)};
    // Declared before the namespace, so it outlives the replicas it gave out.
    std::shared_ptr<OffsetBufferAllocator> allocator_ =
        std::make_shared<OffsetBufferAllocator>(
            "segment", 0x100000000ULL, 64 * 1024 * 1024, "segment", "tcp");
    metadata::Namespace ns_;
    // The busy guards Hold took, by key and replica index.
    std::map<std::pair<std::string, size_t>, std::vector<ReplicaBusyGuard>>
        busy_guards_;
};

TEST_F(LeaseEvictionIndexTest, FilesOnlyObjectsEvictionCanTakeMemoryFrom) {
    Publish("complete", t0_);
    Publish("processing", t0_, ReplicaStatus::PROCESSING);
    Publish("hard_pinned", t0_, ReplicaStatus::COMPLETE, /*hard_pinned=*/true);
    {
        // No replica at all.
        auto guard = ns_.objects.WriteKey("empty");
        (void)test::PublishEnvelope(guard);
    }

    EXPECT_EQ(Filed(), 1u);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"complete"});
}

TEST_F(LeaseEvictionIndexTest, WalksKeysOldestLeaseFirstUpToNow) {
    Publish("late", t0_ + seconds(5));
    Publish("middle", t0_ + seconds(1));
    Publish("early", t0_);

    // A bucket is due once it has begun, so "late" is not yet.
    EXPECT_EQ(DueKeys(t0_ + seconds(2)),
              (std::vector<std::string>{"early", "middle"}));
    EXPECT_EQ(DueKeys(t0_ + seconds(6)),
              (std::vector<std::string>{"early", "middle", "late"}));
}

TEST_F(LeaseEvictionIndexTest, KeysInOneBucketShareARank) {
    Publish("a", t0_);
    Publish("b", t0_);
    Publish("c", t0_ + seconds(1));

    const auto entries = Walk(t0_ + seconds(5));
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0].rank, entries[1].rank);
    EXPECT_EQ(entries[2].keys, std::vector<std::string>{"c"});
    EXPECT_LT(entries[1].rank, entries[2].rank);
}

TEST_F(LeaseEvictionIndexTest, AReadLeavesTheKeyAndStillAtCatchesIt) {
    Publish("k", t0_);
    Publish("unmoved", t0_);

    // A read extends the lease without a write lock, so the key stays filed
    // at its old deadline.
    {
        auto guard = ns_.objects.Read("k");
        ASSERT_TRUE(guard.has_value());
        SetDeadline(guard->metadata(), t0_ + seconds(10));
    }
    // Under the write lock the cursor sees "k" moved on; releasing that lock
    // files it at its real deadline.
    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(1));
    size_t entries = 0;
    while (auto entry = cursor->Next()) {
        ++entries;
        ASSERT_EQ(entry->keys.size(), 1u);
        const std::string key(entry->keys.front());
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        EXPECT_EQ(cursor->StillAt(*guard, *entry), key == "unmoved");
    }
    EXPECT_EQ(entries, 2u);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"unmoved"});
    EXPECT_EQ(DueKeys(t0_ + seconds(11)),
              (std::vector<std::string>{"unmoved", "k"}));
}

TEST_F(LeaseEvictionIndexTest, KeyLeavesTheIndexWithItsObjectOrItsLastMemory) {
    Publish("torn_down", t0_);
    Publish("evicted", t0_);
    ASSERT_EQ(Filed(), 2u);

    {
        auto guard = ns_.objects.Write("torn_down");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    {
        auto guard = ns_.objects.Write("evicted");
        ASSERT_TRUE(guard.has_value());
        (void)guard->metadata().PopReplicas();
    }

    EXPECT_EQ(Filed(), 0u);
    EXPECT_TRUE(DueKeys(t0_ + seconds(1)).empty());
}

// A group's members come in one entry, filed at the lease they share.
TEST_F(LeaseEvictionIndexTest, AGroupIsOneEntryAtItsSharedLease) {
    PublishInGroup("g1", "g", t0_);
    Publish("k", t0_ + seconds(1));
    // Sets the shared lease later, which moves g1 with it.
    PublishInGroup("g2", "g", t0_ + seconds(2));

    EXPECT_EQ(Filed(), 3u);
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"k"}}));
    EXPECT_EQ(DueEntries(t0_ + seconds(3)),
              (std::vector<std::set<std::string>>{{"k"}, {"g1", "g2"}}));
}

// A member leaves the group's entry with its object or its last memory, and
// the entry goes with the last member.
TEST_F(LeaseEvictionIndexTest, AGroupEntryGoesWithItsLastMember) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);
    {
        auto guard = ns_.objects.Write("g1");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    EXPECT_EQ(Filed(), 1u);
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g2"}}));

    {
        auto guard = ns_.objects.Write("g2");
        ASSERT_TRUE(guard.has_value());
        (void)guard->metadata().PopReplicas();
    }
    EXPECT_EQ(Filed(), 0u);
    EXPECT_TRUE(Walk(t0_ + seconds(1)).empty());

    // A member published afterwards starts a new entry.
    PublishInGroup("g3", "g", t0_);
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g3"}}));
}

// A key published again in another group, or in none, under one write lock
// moves to where its new object is filed.
TEST_F(LeaseEvictionIndexTest, AKeyPublishedAgainMovesToItsNewGroup) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);
    PublishInGroup("h1", "h", t0_ + seconds(1));
    {
        auto guard = ns_.objects.Write("g1");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        PublishIn(*guard, "g1", "h");
    }
    {
        auto guard = ns_.objects.Write("g2");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        PublishIn(*guard, "g2", std::string());
        SetDeadline(guard->metadata(), t0_ + seconds(2));
    }

    EXPECT_EQ(Filed(), 3u);
    EXPECT_EQ(DueEntries(t0_ + seconds(3)),
              (std::vector<std::set<std::string>>{{"g1", "h1"}, {"g2"}}));
}

// A key published in another group, or into a group, after the walk copied
// its entry no longer stands there, even at the same rank.
TEST_F(LeaseEvictionIndexTest, AKeyMovedToAnotherGroupIsNoLongerAtItsEntry) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);
    Publish("k", t0_);
    // The walk copies the bucket as it starts.
    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(1));
    std::optional<EvictionIndex::Entry> entry = cursor->Next();
    ASSERT_TRUE(entry.has_value());

    for (const std::string key : {"g2", "k"}) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        PublishIn(*guard, key, "h");
        SetDeadline(guard->metadata(), t0_);
    }
    size_t entries = 0;
    for (; entry.has_value(); entry = cursor->Next()) {
        ++entries;
        for (const std::string_view key : entry->keys) {
            auto guard = ns_.objects.Write(key);
            ASSERT_TRUE(guard.has_value());
            EXPECT_EQ(cursor->StillAt(*guard, *entry), key == "g1") << key;
        }
    }
    EXPECT_EQ(entries, 2u);
}

// A group whose members were all torn down after the walk copied its entry
// is gone; a key published again under the same id joins a new incarnation,
// which the old entry does not stand for.
TEST_F(LeaseEvictionIndexTest, AKeyInARecreatedGroupIsNoLongerAtItsEntry) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);
    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(1));
    std::optional<EvictionIndex::Entry> entry = cursor->Next();
    ASSERT_TRUE(entry.has_value());

    for (const std::string key : {"g1", "g2"}) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
    }
    PublishInGroup("g1", "g", t0_);

    auto guard = ns_.objects.Write("g1");
    ASSERT_TRUE(guard.has_value());
    EXPECT_FALSE(cursor->StillAt(*guard, *entry));
}

// A group's last member torn down and published again under the same id
// within one write lock starts a new group with a new lease, which an entry
// copied before does not stand for.
TEST_F(LeaseEvictionIndexTest, AGroupRecreatedInPlaceIsANewIncarnation) {
    PublishInGroup("g1", "g", t0_);
    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(1));
    std::optional<EvictionIndex::Entry> entry = cursor->Next();
    ASSERT_TRUE(entry.has_value());
    {
        auto guard = ns_.objects.Write("g1");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        PublishIn(*guard, "g1", "g");
        SetDeadline(guard->metadata(), t0_);
    }

    auto guard = ns_.objects.Write("g1");
    ASSERT_TRUE(guard.has_value());
    EXPECT_FALSE(cursor->StillAt(*guard, *entry));
}

// A member replaced in place while others keep the group stays in it.
TEST_F(LeaseEvictionIndexTest, AMemberReplacedInPlaceStaysInItsGroup) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);
    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(1));
    std::optional<EvictionIndex::Entry> entry = cursor->Next();
    ASSERT_TRUE(entry.has_value());
    {
        auto guard = ns_.objects.Write("g1");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        PublishIn(*guard, "g1", "g");
    }

    {
        auto guard = ns_.objects.Write("g1");
        ASSERT_TRUE(guard.has_value());
        EXPECT_TRUE(cursor->StillAt(*guard, *entry));
    }
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g1", "g2"}}));
}

// --- Memory a task holds -----------------------------------------------------

// A task that copies a replica (an offload, a replication, a move) marks it
// busy (ReplicaBusyGuard) under the key's write lock and drops it under
// another, the task itself living in the key's state. The key is parked out of
// active walks while it has no memory left that nothing holds, and returns at
// its lease once some is let go. A write that changes nothing in between
// keeps it parked.
TEST_F(LeaseEvictionIndexTest, AKeyWhoseMemoryIsHeldLeavesTheIndexUntilLetGo) {
    Publish("held", t0_);
    Publish("free", t0_);

    Hold("held");
    EXPECT_EQ(Filed(), 1u);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"free"});
    ASSERT_TRUE(ns_.objects.Write("held").has_value());
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"free"});

    // Two tasks hold it: it comes back only once both let go.
    Hold("held");
    LetGo("held");
    EXPECT_EQ(Filed(), 1u);
    LetGo("held");
    EXPECT_EQ(Filed(), 2u);
    const std::vector<std::string> due = DueKeys(t0_ + seconds(1));
    EXPECT_EQ(std::set<std::string>(due.begin(), due.end()),
              (std::set<std::string>{"held", "free"}));
}

// A key with several memory replicas stays filed while any of them is free.
TEST_F(LeaseEvictionIndexTest, AKeyStaysFiledWhileAnyOfItsMemoryIsFree) {
    Publish("k", t0_, ReplicaStatus::COMPLETE, /*hard_pinned=*/false,
            /*replicas=*/2);

    Hold("k", 0);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"k"});
    Hold("k", 1);
    EXPECT_EQ(Filed(), 0u);
    LetGo("k", 0);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"k"});
}

// A group member whose memory is held leaves the group's entry; the others
// stay in it at the shared lease, and the member joins it again once let go.
TEST_F(LeaseEvictionIndexTest, AHeldGroupMemberLeavesItsGroupsEntry) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);

    Hold("g1");
    EXPECT_EQ(Filed(), 1u);
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g2"}}));
    LetGo("g1");
    EXPECT_EQ(Filed(), 2u);
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g1", "g2"}}));

    // With every member held, the entry goes; the first let go starts it
    // again.
    Hold("g1");
    Hold("g2");
    EXPECT_EQ(Filed(), 0u);
    LetGo("g2");
    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g2"}}));
}

// --- Soft pins ---------------------------------------------------------------

// Without deferral (soft-pinned objects may be evicted), a soft pin moves
// nothing: the key is filed by its lease.
TEST_F(LeaseEvictionIndexTest, ASoftPinMovesNothingWithoutDeferral) {
    Publish("pinned", t0_);
    SoftPin("pinned", SoftPinAction::ENABLE, milliseconds(seconds(10)));
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"pinned"});
}

// An index for an evictor that may not evict soft-pinned objects.
class SoftPinDeferringIndexTest : public LeaseEvictionIndexTest {
   protected:
    SoftPinDeferringIndexTest()
        : LeaseEvictionIndexTest(/*defer_until_soft_pin_expiry=*/true) {}
};

// A key on its own is filed when the later of its lease and its soft pin runs
// out. It stays filed meanwhile, so the walk's count of filed keys keeps it.
TEST_F(SoftPinDeferringIndexTest, ASoftPinnedKeyIsDueOnceItsSoftPinRunsOut) {
    Publish("plain", t0_);
    Publish("pinned", t0_);
    SoftPin("pinned", SoftPinAction::ENABLE, milliseconds(seconds(10)));
    // Its lease outlasts its soft pin.
    Publish("leased", t0_ + seconds(20));
    SoftPin("leased", SoftPinAction::ENABLE, milliseconds(seconds(10)));

    EXPECT_EQ(Filed(), 3u);
    EXPECT_EQ(DueKeys(t0_ + seconds(9)), std::vector<std::string>{"plain"});
    EXPECT_EQ(DueKeys(t0_ + seconds(11)),
              (std::vector<std::string>{"plain", "pinned"}));
    EXPECT_EQ(DueKeys(t0_ + seconds(21)),
              (std::vector<std::string>{"plain", "pinned", "leased"}));
}

// Enabling, changing and dropping a soft pin all happen under the key's write
// lock, whose release files the key again.
TEST_F(SoftPinDeferringIndexTest, ChangingASoftPinRefilesTheKey) {
    Publish("k", t0_);
    SoftPin("k", SoftPinAction::ENABLE, milliseconds(seconds(10)));
    EXPECT_TRUE(DueKeys(t0_ + seconds(9)).empty());

    SoftPin("k", SoftPinAction::ENABLE, milliseconds(seconds(30)));
    EXPECT_TRUE(DueKeys(t0_ + seconds(29)).empty());
    EXPECT_EQ(DueKeys(t0_ + seconds(31)), std::vector<std::string>{"k"});

    SoftPin("k", SoftPinAction::ENABLE, milliseconds(seconds(5)));
    EXPECT_EQ(DueKeys(t0_ + seconds(6)), std::vector<std::string>{"k"});

    SoftPin("k", SoftPinAction::DISABLE);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"k"});
}

// A soft pin that ran out is cleared lazily, under whatever lock its reader
// holds, so the index does not hear of it. The key is due by then all the
// same, and a walk that meets it finds it still where it was filed, unless a
// read extended its lease past the soft pin since, which the release of the
// walk's lock files it at.
TEST_F(SoftPinDeferringIndexTest, ASoftPinThatRanOutLeavesTheKeyDue) {
    Publish("cleared", t0_);
    Publish("read", t0_);
    for (const std::string key : {"cleared", "read"}) {
        SoftPin(key, SoftPinAction::ENABLE, milliseconds(seconds(10)));
    }
    const Clock::time_point later = t0_ + seconds(11);
    for (const std::string key : {"cleared", "read"}) {
        auto guard = ns_.objects.Read(key);
        ASSERT_TRUE(guard.has_value());
        EXPECT_FALSE(guard->metadata().EvaluateSoftPin(later).active);
        EXPECT_FALSE(guard->metadata().GetCommittedSoftPinTimeout());
        if (key == "read") {
            SetDeadline(guard->metadata(), t0_ + seconds(15));
        }
    }

    auto cursor = ns_.eviction_index().Scan(later);
    std::set<std::string> walked;
    while (auto entry = cursor->Next()) {
        ASSERT_EQ(entry->keys.size(), 1u);
        const std::string key(entry->keys.front());
        walked.insert(key);
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        EXPECT_EQ(cursor->StillAt(*guard, *entry), key == "cleared") << key;
    }
    EXPECT_EQ(walked, (std::set<std::string>{"cleared", "read"}));
    EXPECT_EQ(DueKeys(later), std::vector<std::string>{"cleared"});
    EXPECT_EQ(DueKeys(t0_ + seconds(16)),
              (std::vector<std::string>{"cleared", "read"}));
}

// A group goes by the lease its members share: one member's soft pin does not
// hide the others.
TEST_F(SoftPinDeferringIndexTest, AGroupGoesByItsSharedLeaseAlone) {
    PublishInGroup("g1", "g", t0_);
    PublishInGroup("g2", "g", t0_);
    SoftPin("g1", SoftPinAction::ENABLE, milliseconds(seconds(10)));

    EXPECT_EQ(DueEntries(t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g1", "g2"}}));
}

// A soft pin whose TTL reaches past the clock's end runs out at its maximum,
// which the index files the key at without overflowing; dropping the soft pin
// files it by its lease again.
TEST_F(SoftPinDeferringIndexTest, ASoftPinUpToTheClocksEndFilesTheKeyThere) {
    Publish("k", t0_);
    SoftPin("k", SoftPinAction::ENABLE, milliseconds::max());
    {
        auto guard = ns_.objects.Read("k");
        ASSERT_TRUE(guard.has_value());
        ASSERT_EQ(guard->metadata().GetCommittedSoftPinTimeout(),
                  Clock::time_point::max());
    }

    EXPECT_EQ(Filed(), 1u);
    EXPECT_TRUE(DueKeys(t0_ + std::chrono::hours(24 * 365 * 100)).empty());
    const auto entries = Walk(Clock::time_point::max());
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].keys, std::vector<std::string>{"k"});
    EXPECT_EQ(entries[0].rank,
              Clock::duration::max() / LeaseEvictionIndex::kBucketWidth);

    SoftPin("k", SoftPinAction::DISABLE);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"k"});
}

// --- Lock-free busy watch parking & unpark recovery -------------------------

TEST_F(LeaseEvictionIndexTest,
       BusyReplicaParksAndUnparksOnExternalReleaseAndThrottle) {
    Publish("k", t0_);
    ReplicaBusyGuard busy = AcquireBusyOn(ns_, "k");
    EXPECT_TRUE(metadata::LeaseEvictionIndex::Qualifies(
        ns_.objects.Read("k")->metadata()));
    EXPECT_EQ(Filed(), 0u);
    EXPECT_TRUE(DueKeys(t0_ + seconds(1)).empty());
    EXPECT_FALSE(ns_.eviction_index()
                     .ScanRanges(t0_ + seconds(1), /*target=*/1)
                     ->Next()
                     .has_value());

    // Lock-free release outside any WriteGuard: Scan (SerialCursor) unparks `k`
    // before recording born_cutoff_, counts it in Total(), and StillAt holds.
    busy.Reset();
    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(1));
    EXPECT_EQ(cursor->Total(), 1u);
    auto entry = cursor->Next();
    ASSERT_TRUE(entry.has_value());
    EXPECT_EQ(entry->keys.front(), "k");
    EXPECT_TRUE(cursor->StillAt(*ns_.objects.Write("k"), *entry));

    // ScanRanges (ShardedCursor) also unparks an externally released key, and
    // StillAt rejects a key that becomes parked mid-scan.
    busy = AcquireBusyOn(ns_, "k");
    busy.Reset();
    auto range_cursor =
        ns_.eviction_index().ScanRanges(t0_ + seconds(1), /*target=*/1);
    EXPECT_EQ(range_cursor->Total(), 1u);
    auto range_entry = range_cursor->Next();
    ASSERT_TRUE(range_entry.has_value());
    EXPECT_EQ(range_entry->keys.front(), "k");
    EXPECT_TRUE(range_cursor->StillAt(*ns_.objects.Write("k"), *range_entry));
    busy = AcquireBusyOn(ns_, "k");
    EXPECT_FALSE(range_cursor->StillAt(*ns_.objects.Write("k"), *range_entry));
    busy.Reset();

    // Teardown and last-memory removal while parked unfile cleanly.
    Publish("k_nomem", t0_);
    busy = AcquireBusyOn(ns_, "k");
    ReplicaBusyGuard busy2 = AcquireBusyOn(ns_, "k_nomem");
    ns_.objects.Write("k")->TearDown();
    (void)ns_.objects.Write("k_nomem")->metadata().PopReplicas();
    EXPECT_EQ(Filed(), 0u);
    busy.Reset();
    busy2.Reset();

    // Leading-edge throttle defers repeated sweeps while due active buckets
    // remain, WriteGuard releases unpark immediately regardless of throttle,
    // and non-due future-lease keys do not block immediate unpark recovery.
    metadata::Namespace throttled_ns(
        TenantId(), nullptr, nullptr,
        std::make_unique<metadata::LeaseEvictionIndex>(
            LeaseEvictionIndex::Options{.unpark_sweep_interval =
                                            std::chrono::hours(1)}));
    PublishWithReplicas(throttled_ns, "active", 1, t0_);
    PublishWithReplicas(throttled_ns, "future", 1, t0_ + seconds(60));
    PublishWithReplicas(throttled_ns, "busy1", 1, t0_);
    PublishWithReplicas(throttled_ns, "busy2", 1, t0_);
    ReplicaBusyGuard tb1 = AcquireBusyOn(throttled_ns, "busy1");
    ReplicaBusyGuard tb2 = AcquireBusyOn(throttled_ns, "busy2");
    EXPECT_EQ(DueEntriesIn(throttled_ns, t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"active"}}));
    // First external release triggers the leading-edge sweep and unparks busy1.
    tb1.Reset();
    EXPECT_EQ(DueEntriesIn(throttled_ns, t0_ + seconds(1)).size(), 2u);
    // Second external release within the interval is throttled while "active"
    // is still due.
    tb2.Reset();
    EXPECT_EQ(DueEntriesIn(throttled_ns, t0_ + seconds(1)).size(), 2u);
    // Hot path: WriteGuard unparks immediately without waiting for sweep.
    {
        auto wg = throttled_ns.objects.Write("busy2");
        ASSERT_TRUE(wg.has_value());
    }
    EXPECT_EQ(DueEntriesIn(throttled_ns, t0_ + seconds(1)).size(), 3u);

    // Re-park busy2 and tear down all due active keys, leaving only "future"
    // (non-due). External release must flush immediately despite non-empty
    // buckets and active 1h throttle window.
    tb2 = AcquireBusyOn(throttled_ns, "busy2");
    throttled_ns.objects.Write("active")->TearDown();
    throttled_ns.objects.Write("busy1")->TearDown();
    EXPECT_TRUE(DueEntriesIn(throttled_ns, t0_ + seconds(1)).empty());
    tb2.Reset();
    EXPECT_EQ(DueEntriesIn(throttled_ns, t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"busy2"}}));
}

TEST_F(LeaseEvictionIndexTest, MultiReplicaBusyParkingAndWatchRefresh) {
    PublishWithReplicas(ns_, "multi", 2, t0_);
    ReplicaBusyGuard g0 = AcquireBusyOn(ns_, "multi", 0);
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"multi"});

    ReplicaBusyGuard g1 = AcquireBusyOn(ns_, "multi", 1);
    EXPECT_TRUE(DueKeys(t0_ + seconds(1)).empty());

    // Releasing either guard externally unparks on Scan.
    g0.Reset();
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"multi"});

    // Adding an idle replica under WriteGuard unparks immediately.
    g0 = AcquireBusyOn(ns_, "multi", 0);
    ASSERT_TRUE(DueKeys(t0_ + seconds(1)).empty());
    {
        auto wg = ns_.objects.Write("multi");
        std::vector<Replica> extra;
        extra.emplace_back(allocator_->allocate(128), ReplicaStatus::COMPLETE);
        wg->metadata().AddReplicas(std::move(extra));
    }
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"multi"});

    // Dropping a removed busy replica refreshes watches so releasing the old
    // guard does not unpark while live replicas stay busy.
    ReplicaBusyGuard g2 = AcquireBusyOn(ns_, "multi", 2);
    ASSERT_TRUE(DueKeys(t0_ + seconds(1)).empty());
    const ReplicaID dropped_id = g0.replica_id();
    (void)ns_.objects.Write("multi")->metadata().PopReplicas(
        [dropped_id](const Replica& r) { return r.id() == dropped_id; });
    g0.Reset();
    EXPECT_TRUE(DueKeys(t0_ + seconds(1)).empty());
    g1.Reset();
    EXPECT_EQ(DueKeys(t0_ + seconds(1)), std::vector<std::string>{"multi"});
    g2.Reset();
}

TEST_F(LeaseEvictionIndexTest, GroupMembersParkAndUnparkIndependently) {
    metadata::Namespace ns(
        TenantId(), nullptr, nullptr,
        std::make_unique<metadata::LeaseEvictionIndex>(
            LeaseEvictionIndex::Options{.unpark_sweep_interval =
                                            std::chrono::milliseconds(0)}));
    PublishWithReplicas(ns, "g1", 1, t0_, "g");
    PublishWithReplicas(ns, "g2", 1, t0_, "g");

    ReplicaBusyGuard b1 = AcquireBusyOn(ns, "g1");
    EXPECT_EQ(DueEntriesIn(ns, t0_ + seconds(1)),
              (std::vector<std::set<std::string>>{{"g2"}}));

    ReplicaBusyGuard b2 = AcquireBusyOn(ns, "g2");
    EXPECT_TRUE(DueEntriesIn(ns, t0_ + seconds(1)).empty());
    SetDeadline(ns.objects.Write("g2")->metadata(), t0_ + seconds(5));

    // External releases unpark at the group's updated rank and reunite entries.
    b1.Reset();
    EXPECT_TRUE(DueEntriesIn(ns, t0_ + seconds(1)).empty());
    EXPECT_EQ(DueEntriesIn(ns, t0_ + seconds(6)),
              (std::vector<std::set<std::string>>{{"g1"}}));
    b2.Reset();
    EXPECT_EQ(DueEntriesIn(ns, t0_ + seconds(6)),
              (std::vector<std::set<std::string>>{{"g1", "g2"}}));

    // Teardown of parked members erases the group cleanly.
    b1 = AcquireBusyOn(ns, "g1");
    b2 = AcquireBusyOn(ns, "g2");
    ns.objects.Write("g1")->TearDown();
    ns.objects.Write("g2")->TearDown();
    EXPECT_EQ(ns.eviction_index().Scan(t0_)->Total(), 0u);
    b1.Reset();
    b2.Reset();
}

TEST_F(LeaseEvictionIndexTest, ConcurrentBusyParkingExternalReleaseAndScan) {
    metadata::Namespace ns(
        TenantId(), nullptr, nullptr,
        std::make_unique<metadata::LeaseEvictionIndex>(
            LeaseEvictionIndex::Options{.unpark_sweep_interval =
                                            std::chrono::milliseconds(0)}));
    std::vector<std::string> keys;
    for (int i = 0; i < 24; ++i) {
        keys.push_back("s_" + std::to_string(i));
        PublishWithReplicas(ns, keys.back(), (i % 3 == 0) ? 2 : 1, t0_);
    }
    for (int g = 0; g < 6; ++g) {
        for (int m = 0; m < 3; ++m) {
            keys.push_back("g" + std::to_string(g) + "_" + std::to_string(m));
            PublishWithReplicas(ns, keys.back(), 1, t0_,
                                "g" + std::to_string(g));
        }
    }

    std::mutex q_mu;
    std::vector<ReplicaBusyGuard> release_q;
    std::atomic<bool> go{false};
    std::atomic<int> writers_done{0};
    std::vector<std::thread> threads;

    for (int w = 0; w < 4; ++w) {
        threads.emplace_back([&, w]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            for (int i = 0; i < 250; ++i) {
                const std::string& k = keys[(i * 11 + w * 7) % keys.size()];
                std::vector<ReplicaBusyGuard> guards;
                {
                    auto wg = ns.objects.Write(k);
                    ASSERT_TRUE(wg.has_value());
                    wg->metadata().VisitReplicas(
                        [](const Replica& r) {
                            return r.is_memory_replica() && r.is_completed();
                        },
                        [&](Replica& r) { guards.push_back(r.AcquireBusy()); });
                    if (i % 5 == 0) {
                        SetDeadline(
                            wg->metadata(),
                            t0_ + std::chrono::milliseconds((i % 3) * 100));
                    }
                }
                if (i % 2 == 0) {
                    std::lock_guard lock(q_mu);
                    for (auto& g : guards) release_q.push_back(std::move(g));
                }
            }
            writers_done.fetch_add(1, std::memory_order_release);
        });
    }
    for (int r = 0; r < 2; ++r) {
        threads.emplace_back([&]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            while (true) {
                std::vector<ReplicaBusyGuard> batch;
                {
                    std::lock_guard lock(q_mu);
                    batch.swap(release_q);
                    if (batch.empty() &&
                        writers_done.load(std::memory_order_acquire) == 4) {
                        break;
                    }
                }
            }
        });
    }
    for (int s = 0; s < 2; ++s) {
        threads.emplace_back([&, s]() {
            while (!go.load(std::memory_order_acquire)) {
            }
            auto check = [&](const auto& c, const EvictionIndex::Entry& e) {
                for (std::string_view k : e.keys) {
                    if (auto wg = ns.objects.TryWrite(k))
                        (void)c->StillAt(*wg, e);
                }
            };
            while (writers_done.load(std::memory_order_acquire) < 4) {
                if (s == 0) {
                    auto c = ns.eviction_index().Scan(t0_ + seconds(5));
                    while (auto e = c->Next()) check(c, *e);
                } else {
                    auto c =
                        ns.eviction_index().ScanRanges(t0_ + seconds(5), 0);
                    c->VisitRange(0, c->Limit(), [&](const auto& e) {
                        check(c, e);
                        return true;
                    });
                }
            }
        });
    }

    go.store(true, std::memory_order_release);
    for (auto& t : threads) t.join();

    std::set<std::string> recovered;
    auto cursor = ns.eviction_index().Scan(t0_ + seconds(5));
    EXPECT_EQ(cursor->Total(), keys.size());
    while (auto e = cursor->Next()) {
        for (std::string_view k : e->keys)
            EXPECT_TRUE(recovered.emplace(k).second);
    }
    EXPECT_EQ(recovered, std::set<std::string>(keys.begin(), keys.end()));
}

// An index that counts what the namespace tells it.
class CountingIndex final : public EvictionIndex {
   public:
    CountingIndex(bool observes_reads, int* reads, int* writes)
        : EvictionIndex(observes_reads), reads_(reads), writes_(writes) {}

    void OnRead(const route::ReadGuard&) override { ++*reads_; }
    void OnWrite(const route::WriteGuard&) override { ++*writes_; }
    std::unique_ptr<Cursor> Scan(Clock::time_point) const override {
        return nullptr;
    }

   private:
    int* reads_;
    int* writes_;
};

TEST(EvictionIndexWiringTest, ReadsReachOnlyAnIndexThatObservesThem) {
    for (const bool observes_reads : {true, false}) {
        int reads = 0;
        int writes = 0;
        metadata::Namespace ns(
            TenantId(), nullptr, nullptr,
            std::make_unique<CountingIndex>(observes_reads, &reads, &writes));
        ASSERT_NE(test::PublishObject(ns.objects, "k"), 0u);
        EXPECT_EQ(writes, 1);

        ASSERT_TRUE(ns.objects.Read("k").has_value());
        EXPECT_EQ(reads, observes_reads ? 1 : 0);
        ASSERT_TRUE(ns.objects.Write("k").has_value());
        EXPECT_EQ(writes, 2);
    }
}

}  // namespace
}  // namespace mooncake
