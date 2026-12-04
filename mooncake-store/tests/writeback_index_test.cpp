#include "metadata/writeback_index.h"

#include <chrono>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "allocator.h"
#include "metadata/lease_eviction_index.h"
#include "metadata/namespace.h"
#include "mutex.h"

namespace mooncake {
namespace {

using Clock = metadata::WritebackIndex::Clock;
using Slot = metadata::WritebackIndex::Slot;

// The age threshold every filing here uses: a slot is one second wide.
constexpr uint64_t kThresholdMs = 1000;

class WritebackIndexTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // The namespace's own write-release hook files keys in the writeback
        // index at the wall clock; act on the index directly to control time.
        ns_ = std::make_unique<metadata::Namespace>(
            TenantId{}, nullptr, nullptr,
            std::make_unique<metadata::LeaseEvictionIndex>(), &null_observer_,
            kThresholdMs);
    }

    // The namespace's write-release hook files every key at the wall clock;
    // the threshold the namespace was built with is what puts it in a slot.
    struct NullObserver : metadata::NamespaceObserver {
        void OnWriteRelease(const TenantId&,
                            const route::WriteGuard&) override {}
    };
    NullObserver null_observer_;

    std::shared_ptr<OffsetBufferAllocator> allocator_ =
        std::make_shared<OffsetBufferAllocator>("writeback-test",
                                                0x100000000ULL,
                                                64 * 1024 * 1024,
                                                "writeback-test", "tcp");
    std::unique_ptr<metadata::Namespace> ns_;
    // The wall clock the namespace hooks file at: keep the controlled
    // times close to it so an automatic filing and a test filing agree.
    const Clock::time_point now_{Clock::now()};

    static Slot SlotAt(Clock::time_point time) {
        return metadata::WritebackIndex::SlotOf(time, kThresholdMs);
    }

    // The slot the namespace hook filed the keys in: it files on release at
    // the wall clock, so every key lands in the slot of its release. A test
    // that runs in well under one slot sees them all in one.
    Slot HookSlot() const { return SlotAt(Clock::now()); }

    // Publishes `key` with one completed 128 B memory replica (plus
    // `extra_disk` completed LOCAL_DISK replicas). The namespace's write
    // hook files it at the wall clock on release, which is what the
    // assertions see.
    void PublishAt(const std::string& key, Clock::time_point written,
                   int extra_disk = 0) {
        auto guard = ns_->objects.WriteKey(key);
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        for (int i = 0; i < extra_disk; ++i) {
            replicas.emplace_back(UUID{3, 4}, 128, "endpoint",
                                  ReplicaStatus::COMPLETE);
        }
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, false,
                            ObjectDataType::UNKNOWN, "", TenantId{}, key);
        ns_->writeback_index().OnWrite(guard, written, kThresholdMs);
    }

    // A write through the route refiles the key at the wall clock.
    void Rewrite(const std::string& key) {
        auto guard = ns_->objects.Write(key);
        ASSERT_TRUE(guard.has_value());
    }

    // The keys one run takes from `slot`, in the order they were filed.
    std::multiset<std::string> Take(Slot slot) {
        std::multiset<std::string> keys;
        auto cursor = ns_->writeback_index().TakeSlot(slot);
        std::optional<metadata::WritebackIndex::Entry> entry;
        while ((entry = cursor->Next()).has_value()) {
            for (const std::string_view key : entry->keys) {
                keys.insert(std::string(key));
            }
        }
        return keys;
    }
};

TEST_F(WritebackIndexTest, TheWriteHookFilesEveryMemoryObject) {
    PublishAt("a", now_);
    PublishAt("b", now_);

    EXPECT_EQ(ns_->writeback_index().Size(), 2u);
    EXPECT_EQ(Take(HookSlot()),
              (std::multiset<std::string>{"a", "b"}));
    // The slot is gone once taken; a key the hook refiles on a later write
    // lands in its new slot.
    Rewrite("a");
    EXPECT_EQ(ns_->writeback_index().Size(), 1u);
    EXPECT_EQ(Take(HookSlot()), (std::multiset<std::string>{"a"}));
}

TEST_F(WritebackIndexTest, AWriteLandsInTheSlotOfItsWriteTime) {
    // A slot is the quotient of a write time over the threshold: writes a
    // whole threshold apart land in slots one apart.
    const Clock::time_point earlier = now_ - std::chrono::milliseconds(2000);
    EXPECT_EQ(SlotAt(now_) - SlotAt(earlier), 2);
    EXPECT_EQ(SlotAt(now_) - SlotAt(now_ - std::chrono::milliseconds(999)),
              1);
}

TEST_F(WritebackIndexTest, AnObjectOnLocalDiskIsNotFiled) {
    PublishAt("disk", now_, /*extra_disk=*/1);

    EXPECT_EQ(ns_->writeback_index().Size(), 0u);
    EXPECT_FALSE(ns_->writeback_index().OldestSlot().has_value());
}

TEST_F(WritebackIndexTest, ALandingDiskCopyDropsTheKey) {
    PublishAt("a", now_);
    {
        auto guard = ns_->objects.Write("a");
        ASSERT_TRUE(guard.has_value());
        std::vector<Replica> disk;
        disk.emplace_back(UUID{3, 4}, 128, "endpoint", ReplicaStatus::COMPLETE);
        guard->metadata().AddReplicas(std::move(disk));
        ns_->writeback_index().OnWrite(*guard, now_, kThresholdMs);
    }
    EXPECT_EQ(ns_->writeback_index().Size(), 0u);
}

TEST_F(WritebackIndexTest, ATornDownKeyLeavesTheIndex) {
    PublishAt("a", now_);
    {
        auto guard = ns_->objects.Write("a");
        ASSERT_TRUE(guard.has_value());
        guard->TearDown();
        ns_->writeback_index().OnWrite(*guard, now_, kThresholdMs);
    }
    EXPECT_EQ(ns_->writeback_index().Size(), 0u);
}

// A run takes the oldest slot first: what the sweep owes first is the slot
// holding the longest-resident writes.
TEST_F(WritebackIndexTest, OldestSlotHoldsTheOldestWrites) {
    PublishAt("a", now_);
    PublishAt("b", now_);

    ASSERT_TRUE(ns_->writeback_index().OldestSlot().has_value());
    EXPECT_EQ(*ns_->writeback_index().OldestSlot(), HookSlot());
}

// Taking a slot hands its keys out once and drops it.
TEST_F(WritebackIndexTest, TakingASlotDropsIt) {
    PublishAt("a", now_);
    EXPECT_EQ(ns_->writeback_index().Size(), 1u);

    // Taking the slot hands the key out once and drops the slot: a second
    // take comes up empty and the key is gone from the index.
    EXPECT_EQ(Take(HookSlot()), (std::multiset<std::string>{"a"}));
    EXPECT_EQ(ns_->writeback_index().Size(), 0u);
    EXPECT_EQ(Take(HookSlot()), (std::multiset<std::string>{}));
    Rewrite("a");
}

// A run takes the slot wholesale: the keys it hands out leave the index even
// when the caller never acts on them.
TEST_F(WritebackIndexTest, TakingASlotRemovesEveryKeyInIt) {
    PublishAt("a", now_);
    PublishAt("b", now_);
    PublishAt("c", now_);

    EXPECT_EQ(ns_->writeback_index().Size(), 3u);
    (void)Take(HookSlot());
    EXPECT_EQ(ns_->writeback_index().Size(), 0u);
    EXPECT_FALSE(ns_->writeback_index().OldestSlot().has_value());
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
