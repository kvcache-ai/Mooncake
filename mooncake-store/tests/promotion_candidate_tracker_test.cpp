#include "promotion_candidate_tracker.h"
#include "master_service/master_service_test_peer.h"

#include <chrono>
#include <limits>
#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

using test::MasterServiceTestPeer;
using Clock = std::chrono::steady_clock;
using Key = PromotionCandidateTracker::Key;

const TenantId kTenant = TenantId::Default();

std::vector<Key> AllFiled(const PromotionCandidateTracker& tracker) {
    return tracker.Due(Clock::time_point::max(),
                       std::numeric_limits<size_t>::max());
}

TEST(PromotionCandidateTrackerTest, RecordFilesTheKeyAsDueNow) {
    PromotionCandidateTracker tracker;

    EXPECT_TRUE(tracker.Empty());

    tracker.RecordLocked(kTenant, "k", /*sketch_score=*/3,
                         PromotionCandidateReason::kWatermark, ErrorCode::OK);

    ASSERT_TRUE(MasterServiceTestPeer::Candidate(tracker, kTenant, "k"));
    EXPECT_EQ(
        MasterServiceTestPeer::Candidate(tracker, kTenant, "k")->sketch_score,
        3);
    EXPECT_FALSE(tracker.Empty());
    const auto due = tracker.Due(Clock::now(), 16);
    ASSERT_EQ(due.size(), 1u);
    EXPECT_EQ(due[0], (Key{kTenant, "k"}));
}

TEST(PromotionCandidateTrackerTest, RefreshKeepsFailureHistoryAndOneEntry) {
    PromotionCandidateTracker tracker;

    tracker.RecordLocked(kTenant, "k", 5,
                         PromotionCandidateReason::kExecutionFailed,
                         ErrorCode::OK, /*execution_failures=*/2);
    tracker.BackoffLocked(kTenant, "k",
                          PromotionQueueResult::kQueueCapRejected);
    ASSERT_EQ(
        MasterServiceTestPeer::Candidate(tracker, kTenant, "k")->retry_count,
        1u);

    tracker.RecordLocked(kTenant, "k", 1, PromotionCandidateReason::kWatermark,
                         ErrorCode::OK);

    const auto candidate =
        *MasterServiceTestPeer::Candidate(tracker, kTenant, "k");
    EXPECT_EQ(candidate.retry_count, 0u);
    EXPECT_EQ(candidate.execution_failures, 2u);
    EXPECT_EQ(candidate.sketch_score, 5) << "the score only ever rises";
    EXPECT_EQ(candidate.last_reason, PromotionCandidateReason::kWatermark);
    EXPECT_EQ(AllFiled(tracker).size(), 1u);
    EXPECT_EQ(tracker.Due(Clock::now(), 16).size(), 1u)
        << "new demand makes the candidate due again";
}

TEST(PromotionCandidateTrackerTest, EraseAndConsumeUnfile) {
    PromotionCandidateTracker tracker;

    tracker.RecordLocked(kTenant, "a", 1, PromotionCandidateReason::kQueueCap,
                         ErrorCode::OK);
    tracker.RecordLocked(kTenant, "b", 1,
                         PromotionCandidateReason::kExecutionFailed,
                         ErrorCode::OK, /*execution_failures=*/4);

    tracker.EraseLocked(kTenant, "a");
    EXPECT_FALSE(MasterServiceTestPeer::Candidate(tracker, kTenant, "a"));
    EXPECT_EQ(tracker.ConsumeLocked(kTenant, "b"), 4u);
    EXPECT_FALSE(MasterServiceTestPeer::Candidate(tracker, kTenant, "b"));
    EXPECT_EQ(tracker.ConsumeLocked(kTenant, "b"), 0u)
        << "no candidate is a fresh chain";
    EXPECT_TRUE(tracker.Empty());
    EXPECT_TRUE(AllFiled(tracker).empty());
}

TEST(PromotionCandidateTrackerTest, BackoffRefilesInTheFuture) {
    PromotionCandidateTracker tracker;

    tracker.RecordLocked(kTenant, "k", 1, PromotionCandidateReason::kQueueCap,
                         ErrorCode::OK);

    tracker.BackoffLocked(kTenant, "k", PromotionQueueResult::kPushFailed);

    const auto candidate =
        *MasterServiceTestPeer::Candidate(tracker, kTenant, "k");
    EXPECT_EQ(candidate.retry_count, 1u);
    EXPECT_EQ(candidate.last_reason, PromotionCandidateReason::kPushFailed);
    const auto filed_at = candidate.retry_after;
    EXPECT_TRUE(
        tracker.Due(filed_at - std::chrono::nanoseconds(1), 16).empty());
    EXPECT_EQ(tracker.Due(filed_at, 16).size(), 1u);
    EXPECT_FALSE(tracker.DueLocked(kTenant, "k",
                                   filed_at - std::chrono::nanoseconds(1)));
    EXPECT_TRUE(tracker.DueLocked(kTenant, "k", filed_at));
}

TEST(PromotionCandidateTrackerTest, DueListsTheLongestOverdueFirstUpToLimit) {
    PromotionCandidateTracker tracker;

    tracker.RecordLocked(kTenant, "first", 1,
                         PromotionCandidateReason::kQueueCap, ErrorCode::OK);
    tracker.RecordLocked(kTenant, "second", 1,
                         PromotionCandidateReason::kQueueCap, ErrorCode::OK);
    tracker.RecordLocked(kTenant, "third", 1,
                         PromotionCandidateReason::kQueueCap, ErrorCode::OK);
    // Backing "first" off moves it behind the others.
    tracker.BackoffLocked(kTenant, "first",
                          PromotionQueueResult::kQueueCapRejected);

    const auto due = AllFiled(tracker);
    ASSERT_EQ(due.size(), 3u);
    EXPECT_EQ(due.back(), (Key{kTenant, "first"}));
    EXPECT_EQ(tracker.Due(Clock::time_point::max(), 2).size(), 2u);
}

TEST(PromotionCandidateTrackerTest, StaleCandidateIsDroppedWhenDue) {
    PromotionCandidateTracker tracker;

    tracker.RecordLocked(kTenant, "k", 1, PromotionCandidateReason::kWatermark,
                         ErrorCode::OK);

    // Past the TTL, the candidate is dropped instead of retried.
    EXPECT_FALSE(
        tracker.DueLocked(kTenant, "k", Clock::now() + std::chrono::hours(1)));
    EXPECT_FALSE(MasterServiceTestPeer::Candidate(tracker, kTenant, "k"));
    EXPECT_TRUE(tracker.Empty());
    EXPECT_TRUE(AllFiled(tracker).empty());
}

TEST(PromotionCandidateTrackerTest, RetryBudgetRunsOut) {
    PromotionCandidateTracker tracker;

    tracker.RecordLocked(kTenant, "k", 1, PromotionCandidateReason::kQueueCap,
                         ErrorCode::OK);
    size_t retries = 0;
    while (MasterServiceTestPeer::Candidate(tracker, kTenant, "k") &&
           retries < 1000) {
        tracker.BackoffLocked(kTenant, "k",
                              PromotionQueueResult::kQueueCapRejected);
        ++retries;
    }
    EXPECT_FALSE(MasterServiceTestPeer::Candidate(tracker, kTenant, "k"));
    EXPECT_LT(retries, 1000u);
    EXPECT_TRUE(tracker.Empty());
}

TEST(PromotionCandidateTrackerTest, NewPublicationStartsAFreshRetryChain) {
    PromotionCandidateTracker tracker;
    tracker.RecordLocked(kTenant, "k", 1,
                         PromotionCandidateReason::kExecutionFailed,
                         ErrorCode::OK, 3);
    tracker.EraseLocked(kTenant, "k");
    tracker.RecordLocked(kTenant, "k", 1, PromotionCandidateReason::kQueueCap,
                         ErrorCode::OK);
    EXPECT_EQ(AllFiled(tracker).size(), 1u);
    EXPECT_EQ(tracker.ConsumeLocked(kTenant, "k"), 0u);
    EXPECT_TRUE(tracker.Empty());
}

TEST(PromotionCandidateTrackerTest, KeysOfTenantsAreDistinct) {
    PromotionCandidateTracker tracker;
    const TenantId other("tenant-b");

    tracker.RecordLocked(kTenant, "k", 1, PromotionCandidateReason::kQueueCap,
                         ErrorCode::OK);
    tracker.RecordLocked(other, "k", 1, PromotionCandidateReason::kQueueCap,
                         ErrorCode::OK);
    EXPECT_EQ(AllFiled(tracker).size(), 2u);
    tracker.EraseLocked(other, "k");
    const auto due = AllFiled(tracker);
    ASSERT_EQ(due.size(), 1u);
    EXPECT_EQ(due[0].tenant_id, kTenant);
}

TEST(PromotionCandidateTrackerTest, OnlyGatesThatClearOnTheirOwnAreTransient) {
    EXPECT_TRUE(PromotionCandidateTracker::IsTransient(
        PromotionQueueResult::kWatermarkRejected));
    EXPECT_TRUE(PromotionCandidateTracker::IsTransient(
        PromotionQueueResult::kQueueCapRejected));
    EXPECT_TRUE(PromotionCandidateTracker::IsTransient(
        PromotionQueueResult::kPushFailed));
    EXPECT_FALSE(
        PromotionCandidateTracker::IsTransient(PromotionQueueResult::kQueued));
    EXPECT_FALSE(PromotionCandidateTracker::IsTransient(
        PromotionQueueResult::kNotFound));
    EXPECT_FALSE(PromotionCandidateTracker::IsTransient(
        PromotionQueueResult::kMemoryReplicaPresent));
}

}  // namespace
}  // namespace mooncake
