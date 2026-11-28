#include "gds_storage.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <string>
#include <thread>

namespace mooncake {

// The lifecycle below only needs a real offset allocator. Opening a Tent file
// and submitting DMA belong to the hardware integration tests.
class GdsStorageTest : public ::testing::Test {
   protected:
    static constexpr uint64_t kPage = GdsStorageManager::kAlignment;

    void SetUp() override {
        storage_.capacity_ = 16 * kPage;
        storage_.allocator_ = offset_allocator::OffsetAllocator::create(
            0, storage_.capacity_, 64, 64);
        storage_.stats_.pending_limit_bytes = 2 * kPage;
        storage_.storage_id_ = "test-file";
        storage_.generation_ = 7;
        storage_.SetWriteEpoch(UUID{3, 4});
    }

    TransferEngine engine_;
    GdsStorageManager storage_{engine_, UUID{1, 2}};
};

TEST_F(GdsStorageTest, UnsentReservationsReturnCreditAndExposedOnesSurvive) {
    {
        auto unsent = storage_.Reserve("key", 1);
        ASSERT_TRUE(unsent);
        EXPECT_EQ(storage_.GetStats().charged_bytes, kPage);
        auto duplicate = storage_.Reserve("key", 1);
        ASSERT_FALSE(duplicate);
        EXPECT_EQ(duplicate.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    EXPECT_EQ(storage_.GetStats().charged_bytes, 0u);
    GdsDescriptor exposed;
    {
        auto sent = storage_.Reserve("key", 1);
        ASSERT_TRUE(sent);
        storage_.Expose(*sent);
        exposed = sent->descriptor();
    }
    auto pending = storage_.SnapshotPending(1);
    ASSERT_EQ(pending.size(), 1u);
    EXPECT_EQ(pending.front().descriptor, exposed);
    EXPECT_FALSE(pending.front().data_ready);
    EXPECT_FALSE(storage_.AcquireRead("key", exposed));
    EXPECT_FALSE(storage_.ResolvePending("key", exposed, true));
    EXPECT_TRUE(storage_.ResolvePending("key", exposed, false));
    EXPECT_FALSE(storage_.ResolvePending("key", exposed, false));
    auto stats = storage_.GetStats();
    EXPECT_EQ(stats.reconciled_released, 1u);
    EXPECT_EQ(stats.pending_count, 0u);
    EXPECT_EQ(stats.pending_bytes, 0u);
    EXPECT_EQ(stats.charged_bytes, 0u);
}

TEST_F(GdsStorageTest, CommittedLocalDataStaysReadableAcrossMissingEndReply) {
    auto write = storage_.Reserve("key", kPage + 1);
    ASSERT_TRUE(write);
    const auto descriptor = write->descriptor();
    storage_.Expose(*write);
    ASSERT_TRUE(storage_.Commit(*write));
    ASSERT_TRUE(storage_.AcquireRead("key", descriptor));
    storage_.Preserve(*write);
    auto pending = storage_.SnapshotPending(1);
    ASSERT_EQ(pending.size(), 1u);
    EXPECT_TRUE(pending.front().data_ready);
    EXPECT_TRUE(storage_.AcquireRead("key", descriptor));
    auto retry = storage_.Reserve("key", kPage);
    ASSERT_FALSE(retry);
    EXPECT_EQ(retry.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(storage_.GetStats().pending_bytes, 2 * kPage);

    ASSERT_TRUE(storage_.ResolvePending("key", descriptor, true));
    retry = storage_.Reserve("key", kPage);
    ASSERT_FALSE(retry);
    EXPECT_EQ(retry.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_FALSE(storage_.ResolvePending("key", descriptor, false));
    EXPECT_TRUE(storage_.AcquireRead("key", descriptor));
    auto stats = storage_.GetStats();
    EXPECT_EQ(stats.reconciled_committed, 1u);
    EXPECT_EQ(stats.charged_bytes, 0u);
}

TEST_F(GdsStorageTest,
       RetiredReadLeasePinsSpaceAndTokenPreventsOffsetReuseABA) {
    auto first = storage_.Reserve("key", 2 * kPage);
    ASSERT_TRUE(first);
    storage_.Expose(*first);
    ASSERT_TRUE(storage_.Commit(*first));
    const auto original = first->descriptor();
    storage_.Preserve(*first);
    {
        auto reader = storage_.AcquireRead("key", original);
        ASSERT_TRUE(reader);
        ASSERT_TRUE(storage_.ResolvePending("key", original, false));
        EXPECT_FALSE(storage_.AcquireRead("key", original));
        EXPECT_EQ(storage_.GetStats().charged_bytes, 2 * kPage);
        // Even with other physical pages free the credit is still pinned.
        EXPECT_FALSE(storage_.Reserve("other", 1));
    }
    EXPECT_EQ(storage_.GetStats().charged_bytes, 0u);
    auto second = storage_.Reserve("key", 2 * kPage);
    ASSERT_TRUE(second);
    EXPECT_EQ(second->descriptor().value_offset, original.value_offset);
    EXPECT_NE(second->descriptor(), original);
    storage_.Expose(*second);
    ASSERT_TRUE(storage_.Commit(*second));
    storage_.Preserve(*second);
    EXPECT_FALSE(storage_.ResolvePending("key", original, false));
    EXPECT_FALSE(storage_.AcquireRead("key", original));
    EXPECT_TRUE(storage_.AcquireRead("key", second->descriptor()));
}

TEST_F(GdsStorageTest, QuotaAccountsForConcurrentReservationsBeforeExposure) {
    auto first = storage_.Reserve("a", kPage - 1);
    auto second = storage_.Reserve("b", 1);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    auto denied = storage_.Reserve("c", 1);
    ASSERT_FALSE(denied);
    EXPECT_EQ(denied.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    storage_.Expose(*first);
    ASSERT_TRUE(storage_.Commit(*first));
    storage_.Confirm(*first);
    auto third = storage_.Reserve("c", kPage);
    ASSERT_TRUE(third);
    storage_.Expose(*second);
    storage_.Release(*second);
    EXPECT_EQ(storage_.GetStats().charged_bytes, kPage);
    auto oversized = storage_.Reserve("too-large", 32 * kPage);
    ASSERT_FALSE(oversized);
    EXPECT_EQ(oversized.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    auto stats = storage_.GetStats();
    EXPECT_EQ(stats.quota_rejections, 1u);
    EXPECT_EQ(stats.allocation_failures, 1u);
}

TEST_F(GdsStorageTest, LegacyExtentsStayQuarantinedAndScanYieldsNewerTokens) {
    storage_.SetWriteEpoch(std::nullopt);
    auto legacy = storage_.Reserve("legacy", 1);
    ASSERT_TRUE(legacy);
    const auto legacy_descriptor = legacy->descriptor();
    EXPECT_FALSE(legacy_descriptor.write_token);
    storage_.Expose(*legacy);
    storage_.Preserve(*legacy);
    EXPECT_FALSE(storage_.ResolvePending("legacy", legacy_descriptor, false));

    storage_.SetWriteEpoch(UUID{9, 10});
    auto current = storage_.Reserve("current", 1);
    ASSERT_TRUE(current);
    ASSERT_TRUE(current->descriptor().write_token);
    storage_.Expose(*current);
    storage_.Preserve(*current);
    EXPECT_TRUE(storage_.SnapshotPending(0).empty());
    EXPECT_TRUE(storage_.SnapshotPending(1).empty());
    auto next = storage_.SnapshotPending(1);
    ASSERT_EQ(next.size(), 1u);
    EXPECT_EQ(next.front().key, "current");
    EXPECT_TRUE(
        storage_.ResolvePending("current", next.front().descriptor, false));
    auto stats = storage_.GetStats();
    EXPECT_EQ(stats.pending_count, 1u);
    EXPECT_EQ(stats.pending_bytes, kPage);
    EXPECT_EQ(stats.charged_bytes, kPage);
}

TEST_F(GdsStorageTest, FloorProtectsAnEarlierReservedOrExposedStart) {
    auto first = storage_.Reserve("first", kPage);
    auto second = storage_.Reserve("second", kPage);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    const auto first_token = *first->descriptor().write_token;
    const auto second_token = *second->descriptor().write_token;
    EXPECT_EQ(second_token.start_floor, first_token.allocation_id - 1);
    storage_.Expose(*second);
    ASSERT_TRUE(storage_.Commit(*second));
    storage_.Confirm(*second);
    auto third = storage_.Reserve("third", kPage);
    ASSERT_TRUE(third);
    EXPECT_EQ(third->descriptor().write_token->start_floor,
              first_token.allocation_id - 1);
    storage_.Expose(*first);
    EXPECT_EQ(storage_.GetStartFloor().second, first_token.allocation_id - 1);
    storage_.Preserve(*first);
    EXPECT_EQ(storage_.GetStartFloor().second, second_token.allocation_id);
    // The batch carries the current floor separately from the original token.
    auto pending = storage_.SnapshotPending(1);
    ASSERT_EQ(pending.size(), 1u);
    EXPECT_EQ(*pending.front().descriptor.write_token, first_token);
}

TEST_F(GdsStorageTest, FullQuotaCanAdvanceFloorWithoutAdmittingAnotherWrite) {
    auto write = storage_.Reserve("only", 2 * kPage);
    ASSERT_TRUE(write);
    const auto token = *write->descriptor().write_token;
    storage_.Expose(*write);
    storage_.Preserve(*write);
    EXPECT_FALSE(storage_.Reserve("blocked", kPage));
    auto [epoch, floor] = storage_.GetStartFloor();
    EXPECT_EQ(epoch, token.epoch);
    EXPECT_EQ(floor, token.allocation_id);
    auto pending = storage_.SnapshotPending(1);
    ASSERT_EQ(pending.size(), 1u);
    EXPECT_EQ(pending.front().descriptor.write_token->start_floor, 0u);
    ASSERT_TRUE(
        storage_.ResolvePending("only", pending.front().descriptor, false));
    EXPECT_TRUE(storage_.Reserve("next", kPage));
}

TEST_F(GdsStorageTest, EpochChangesDoNotAdvanceAnotherEpochPastALiveWriter) {
    const UUID old_epoch{3, 4}, new_epoch{8, 9};
    auto first = storage_.Reserve("old", kPage);
    ASSERT_TRUE(first);
    storage_.SetWriteEpoch(new_epoch);
    auto next = storage_.Reserve("new", kPage);
    ASSERT_TRUE(next);
    EXPECT_EQ(next->descriptor().write_token->start_floor,
              first->descriptor().write_token->allocation_id);
    storage_.SetWriteEpoch(old_epoch);
    EXPECT_EQ(storage_.GetStartFloor(), std::make_pair(old_epoch, uint64_t{0}));
    storage_.Release(*next);
    EXPECT_EQ(storage_.GetStartFloor().second, 0u);
    storage_.SetWriteEpoch(new_epoch);
    EXPECT_EQ(storage_.GetStartFloor().second,
              next->descriptor().write_token->allocation_id);
}

TEST_F(GdsStorageTest, WritersRacingForCreditsStayWithinTheLimit) {
    constexpr int writers = 8;
    std::barrier gate(writers + 1);
    std::atomic<int> admitted{0};
    std::vector<std::jthread> threads;
    for (int i = 0; i < writers; ++i) {
        threads.emplace_back([&, i] {
            gate.arrive_and_wait();
            auto write = storage_.Reserve(std::to_string(i), kPage);
            if (write) ++admitted;
            gate.arrive_and_wait();
            gate.arrive_and_wait();
        });
    }
    gate.arrive_and_wait();
    gate.arrive_and_wait();
    EXPECT_EQ(admitted.load(), 2);
    EXPECT_EQ(storage_.GetStats().charged_bytes, 2 * kPage);
    EXPECT_EQ(storage_.GetStats().quota_rejections, writers - 2);
    gate.arrive_and_wait();
    threads.clear();
    EXPECT_EQ(storage_.GetStats().charged_bytes, 0u);
}

}  // namespace mooncake
