#include "metadata/lease_eviction_index.h"

#include <chrono>
#include <map>
#include <memory>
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
                  .defer_until_soft_pin_expiry = defer_until_soft_pin_expiry,
                  .now = [] { return t0_; }})) {}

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
        (void)guard.Publish(/*part_count=*/1, group_id, ObjectDataType::UNKNOWN,
                            hard_pinned, std::nullopt);
        // The part keeps the status the caller asked for.
        auto begin_write = guard.metadata().BeginWrite(
            /*index=*/0, /*length=*/128, std::move(replicas), UUID{1, 2},
            /*session_id=*/"", Clock::time_point{});
        ASSERT_TRUE(begin_write.has_value());
    }

    static void SetDeadline(const ObjectMetadata& metadata,
                            Clock::time_point deadline) {
        metadata.SetLeaseDeadline(deadline);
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

    // Under `key`'s write lock, as a put that reports the key's prefix
    // position does: ranks it `age` older than its lease.
    void SetEvictionAge(const std::string& key, milliseconds age) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        guard->owner_state().eviction_age_ms =
            static_cast<uint32_t>(age.count());
    }

    // Under `key`'s write lock, as a task that copies the replica does: pins
    // the `index`-th replica (Replica::Pin), or drops the last pin taken on it.
    void Hold(const std::string& key, size_t index = 0) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        ObjectMetadata& metadata = guard->metadata();
        ASSERT_LT(index, metadata.GetPart(0)->replicas().size());
        Replica* replica = metadata.GetReplicaByID(
            metadata.GetPart(0)->replicas()[index].id());
        ASSERT_NE(replica, nullptr);
        pins_[{key, index}].push_back(replica->Pin());
    }
    void LetGo(const std::string& key, size_t index = 0) {
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        auto& pins = pins_[{key, index}];
        ASSERT_FALSE(pins.empty());
        pins.pop_back();  // unpins before the guard goes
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

    static constexpr Clock::time_point t0_{seconds(1000)};
    // Declared before the namespace, so it outlives the replicas it gave out.
    std::shared_ptr<OffsetBufferAllocator> allocator_ =
        std::make_shared<OffsetBufferAllocator>(
            "segment", 0x100000000ULL, 64 * 1024 * 1024, "segment", "tcp");
    metadata::Namespace ns_;
    // The pins Hold took, by key and replica index.
    std::map<std::pair<std::string, size_t>, std::vector<ReplicaPin>> pins_;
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

TEST_F(LeaseEvictionIndexTest,
       PrefixAgeOrdersExpiredKeysWithoutShorteningLeases) {
    Publish("shallow", t0_ + seconds(10));
    Publish("deep", t0_ + seconds(10));
    SetEvictionAge("deep", milliseconds(seconds(8)));

    EXPECT_TRUE(DueKeys(t0_ + seconds(3)).empty());
    EXPECT_EQ(DueKeys(t0_ + seconds(11)),
              (std::vector<std::string>{"deep", "shallow"}));
}

TEST_F(LeaseEvictionIndexTest, PrefixAgeDoesNotFillTheFirstWaveWithLiveKeys) {
    Publish("live", t0_ + seconds(10));
    SetEvictionAge("live", seconds(30));
    Publish("expired", t0_);

    EXPECT_EQ(DueKeys(t0_), std::vector<std::string>{"expired"});
    auto cursor = ns_.eviction_index().ScanRanges(t0_, 1);
    ASSERT_NE(cursor, nullptr);
    std::vector<std::string> keys;
    cursor->VisitRange(0, cursor->Limit(), [&](const auto& entry) {
        keys.emplace_back(entry.keys.front());
        return true;
    });
    EXPECT_EQ(keys, std::vector<std::string>{"expired"});
    EXPECT_EQ(cursor->Examined(), 1u);
    EXPECT_FALSE(cursor->Widen());
}

TEST_F(LeaseEvictionIndexTest, MixedLeaseBucketUsesTheActualLeaseOfEachKey) {
    Publish("expired", t0_);
    Publish("live", t0_ + seconds(10));
    SetEvictionAge("live", seconds(10));
    Publish("later", t0_ + seconds(1));

    EXPECT_EQ(DueKeys(t0_ + seconds(2)),
              (std::vector<std::string>{"expired", "later"}));
    auto cursor = ns_.eviction_index().ScanRanges(t0_ + seconds(2), 2);
    ASSERT_NE(cursor, nullptr);
    std::vector<std::string> keys;
    cursor->VisitRange(0, cursor->Limit(), [&](const auto& entry) {
        keys.emplace_back(entry.keys.front());
        return true;
    });
    EXPECT_EQ(keys, (std::vector<std::string>{"expired", "later"}));
    EXPECT_EQ(DueKeys(t0_ + seconds(11)).size(), 3u);
}

TEST_F(LeaseEvictionIndexTest, ANewLeaseCanKeepTheSameAdjustedRank) {
    Publish("k", t0_);
    auto cursor = ns_.eviction_index().ScanRanges(t0_, 1);
    ASSERT_NE(cursor, nullptr);
    ASSERT_TRUE(cursor->Next());
    {
        auto guard = ns_.objects.Write("k");
        ASSERT_TRUE(guard);
        SetDeadline(guard->metadata(), t0_ + seconds(10));
        guard->owner_state().eviction_age_ms = 10'000;
    }
    EXPECT_FALSE(cursor->Widen());
    EXPECT_TRUE(DueKeys(t0_).empty());
    EXPECT_EQ(DueKeys(t0_ + seconds(10)), std::vector<std::string>{"k"});
}

TEST_F(LeaseEvictionIndexTest, LiveRefileDoesNotRevisitAMixedBucket) {
    Publish("due", t0_ + seconds(1));
    SetEvictionAge("due", seconds(1));
    Publish("renewed", t0_);
    const auto cutoff = t0_ + seconds(1);
    auto cursor = ns_.eviction_index().ScanRanges(cutoff, 2);
    ASSERT_TRUE(cursor);
    size_t visited = 0;
    cursor->VisitRange(0, cursor->Limit(), [&](const auto& entry) {
        visited += entry.keys.size();
        return true;
    });
    ASSERT_EQ(visited, 2u);

    // The adjusted rank is unchanged. The only refile is still leased, so
    // the other key at that rank should not cause another wave.
    {
        auto guard = ns_.objects.Write("renewed");
        ASSERT_TRUE(guard);
        SetDeadline(guard->metadata(), t0_ + seconds(5));
        guard->owner_state().eviction_age_ms = 5000;
    }
    EXPECT_FALSE(cursor->Widen());
    EXPECT_EQ(DueKeys(cutoff), std::vector<std::string>{"due"});
    EXPECT_EQ(DueKeys(t0_ + seconds(5)).size(), 2u);
    Hold("due");
    EXPECT_TRUE(DueKeys(cutoff).empty());
    EXPECT_EQ(DueKeys(t0_ + seconds(5)), std::vector<std::string>{"renewed"});
    LetGo("due");
}

TEST_F(LeaseEvictionIndexTest, OneLeaseBucketDrainsIntoDistinctPrefixRanks) {
    const auto deadline = t0_ + seconds(5);
    Publish("shallow", deadline);
    SetEvictionAge("shallow", seconds(2));
    Publish("deep", deadline);
    SetEvictionAge("deep", seconds(8));
    Publish("held", deadline);
    SetEvictionAge("held", seconds(6));
    Hold("held");

    auto early = ns_.eviction_index().ScanRanges(t0_, 1);
    ASSERT_TRUE(early);
    EXPECT_EQ(early->Total(), 2u);
    EXPECT_EQ(early->Limit(), 0u);

    auto due = ns_.eviction_index().ScanRanges(deadline, 1);
    ASSERT_TRUE(due);
    auto first = due->Next();
    ASSERT_TRUE(first);
    EXPECT_EQ(first->keys.front(), "deep");
    LetGo("held");
    auto second = due->Next();
    ASSERT_TRUE(second);
    EXPECT_EQ(second->keys.front(), "shallow");
    EXPECT_FALSE(due->Next());
    EXPECT_EQ(DueKeys(deadline),
              (std::vector<std::string>{"deep", "held", "shallow"}));
}

TEST_F(LeaseEvictionIndexTest, OverlappingScansRespectTheirOwnLeaseCutoffs) {
    Publish("expired", t0_);
    Publish("live", t0_ + seconds(5));
    SetEvictionAge("live", seconds(5));
    auto older = ns_.eviction_index().ScanRanges(t0_, 1);
    ASSERT_TRUE(older);
    EXPECT_EQ(DueKeys(t0_ + seconds(5)).size(), 2u);

    // The two keys now occupy the same rank, but only one was due.
    auto entry = older->Next();
    ASSERT_TRUE(entry);
    EXPECT_EQ(entry->keys.front(), "expired");
    EXPECT_FALSE(older->Next());
    EXPECT_EQ(older->Examined(), 1u);
}

TEST_F(LeaseEvictionIndexTest, PrefixAgeNeverSplitsAGroup) {
    PublishInGroup("head", "g", t0_ + seconds(5));
    PublishInGroup("tail", "g", t0_ + seconds(5));
    SetEvictionAge("tail", seconds(10));
    EXPECT_TRUE(DueKeys(t0_).empty());

    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(6));
    const auto entry = cursor->Next();
    ASSERT_TRUE(entry);
    ASSERT_EQ(entry->keys.size(), 2u);
    for (const auto key : entry->keys) {
        auto guard = ns_.objects.Write(std::string(key));
        ASSERT_TRUE(guard);
        EXPECT_TRUE(cursor->StillAt(*guard, *entry)) << key;
    }
    EXPECT_FALSE(cursor->Next());
}

TEST_F(LeaseEvictionIndexTest, PrefixAgeBelongsToOnePublication) {
    Publish("k", t0_);
    SetEvictionAge("k", seconds(10));
    Hold("k");
    LetGo("k");
    Publish("other", t0_ - seconds(5));
    EXPECT_EQ(DueKeys(t0_), (std::vector<std::string>{"k", "other"}));
    {
        auto guard = ns_.objects.Write("k");
        ASSERT_TRUE(guard);
        guard->TearDown();
        PublishIn(*guard, "k", "");
        SetDeadline(guard->metadata(), t0_);
    }
    EXPECT_EQ(DueKeys(t0_), (std::vector<std::string>{"other", "k"}));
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

class ReadRefiledCrossShardTest : public LeaseEvictionIndexTest,
                                  public ::testing::WithParamInterface<bool> {};

TEST_P(ReadRefiledCrossShardTest, VisitsBeforeNewerShardAndBoundsLookahead) {
    const bool with_trailing_bucket = GetParam();
    Publish("refiled", t0_);
    if (with_trailing_bucket) {
        Publish("trailing", t0_ + seconds(4));
    }
    {
        auto guard = ns_.objects.Read("refiled");
        ASSERT_TRUE(guard.has_value());
        SetDeadline(guard->metadata(), t0_ + seconds(1));
    }
    std::thread([&] { Publish("newer_other", t0_ + seconds(2)); }).join();

    auto cursor = ns_.eviction_index().Scan(t0_ + seconds(5));
    std::vector<std::string> eligible;
    int refiled_visits = 0;
    while (auto entry = cursor->Next()) {
        const std::string key(entry->keys.front());
        auto guard = ns_.objects.Write(key);
        ASSERT_TRUE(guard.has_value());
        if (key == "refiled" && ++refiled_visits == 2 &&
            !with_trailing_bucket) {
            if (cursor->StillAt(*guard, *entry)) {
                eligible.push_back(key);
            }
            SetDeadline(guard->metadata(), t0_ + seconds(3));
            continue;
        }
        if (cursor->StillAt(*guard, *entry)) {
            eligible.push_back(key);
        }
    }
    EXPECT_EQ(refiled_visits, 2);
    std::vector<std::string> expected{"refiled", "newer_other"};
    if (with_trailing_bucket) {
        expected.push_back("trailing");
    }
    EXPECT_EQ(eligible, expected);
}

INSTANTIATE_TEST_SUITE_P(WithAndWithoutTrailingBucket,
                         ReadRefiledCrossShardTest, ::testing::Bool());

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

// A task that copies a replica (an offload, a replication, a move) pins it
// (ReplicaPin) under the key's write lock and drops the pin under another,
// the task itself living in the key's state. The key leaves
// the index while it has no memory left that nothing holds, and is filed by
// its lease again once some is let go. A write that changes nothing in
// between leaves it out.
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

// An eviction age moves only the lease, so a soft pin still holds the key
// until it runs out.
TEST_F(SoftPinDeferringIndexTest, AnEvictionAgeDoesNotShortenASoftPin) {
    Publish("deep", t0_);
    SoftPin("deep", SoftPinAction::ENABLE, milliseconds(seconds(10)));
    SetEvictionAge("deep", milliseconds(seconds(30)));

    EXPECT_TRUE(DueKeys(t0_ + seconds(9)).empty());
    EXPECT_EQ(DueKeys(t0_ + seconds(11)), std::vector<std::string>{"deep"});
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

TEST_F(LeaseEvictionIndexTest,
       GroupedRestoreAndRebuildRefilesFromStandaloneToGroup) {
    PublishInGroup("k1", "g1", t0_ + seconds(1));
    PublishInGroup("k2", "g1", t0_ + seconds(1));
    ASSERT_EQ(Walk(t0_ + seconds(5)).size(), 1u);

    // Simulate snapshot restore before RebuildGroupState: group memberships
    // and shared leases are absent, and each member carries its own restored
    // deadline on `inline_lease_`.
    test::ObjectRouteTestPeer::DropGroupMemberships(ns_.objects);
    {
        auto g1 = ns_.objects.Write("k1");
        ASSERT_TRUE(g1.has_value());
        g1->metadata().SetGroupLease(nullptr);
        g1->metadata().SetLeaseDeadline(t0_ + seconds(1));
    }
    {
        auto g2 = ns_.objects.Write("k2");
        ASSERT_TRUE(g2.has_value());
        g2->metadata().SetGroupLease(nullptr);
        g2->metadata().SetLeaseDeadline(t0_ + seconds(3));
    }
    // Unattached grouped members file safely as standalone entries.
    EXPECT_EQ(Filed(), 2u);
    EXPECT_EQ(Walk(t0_ + seconds(5)).size(), 2u);

    // RebuildGroupState attaches the shared group lease (max deadline = +3s)
    // via WriteCursor (which does not run the observer); the next Write on each
    // key notifies the eviction index to unfile the standalone entry and refile
    // both keys into one group entry.
    ns_.objects.RebuildGroupState();
    ASSERT_TRUE(ns_.objects.Write("k1").has_value());
    ASSERT_TRUE(ns_.objects.Write("k2").has_value());
    EXPECT_EQ(Filed(), 2u);
    EXPECT_TRUE(DueKeys(t0_ + seconds(2)).empty());
    const auto rebuilt = Walk(t0_ + seconds(5));
    ASSERT_EQ(rebuilt.size(), 1u);
    EXPECT_EQ(rebuilt[0].keys.size(), 2u);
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
