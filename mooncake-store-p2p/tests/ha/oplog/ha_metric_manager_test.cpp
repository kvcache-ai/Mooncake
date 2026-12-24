#include "ha/ha_metric_manager.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>

namespace mooncake::test {

class HAMetricManagerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("HAMetricManagerTest");
        FLAGS_logtostderr = 1;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    HAMetricManager& metrics_() { return HAMetricManager::Instance(); }
};

// ========== Metric update tests ==========

TEST_F(HAMetricManagerTest, TestSetOpLogLastSequenceId) {
    metrics_().SetOplogLastSequenceId(123);
    EXPECT_EQ(123, metrics_().GetOplogLastSequenceId());
}

TEST_F(HAMetricManagerTest, TestSetOpLogAppliedSequenceId) {
    metrics_().SetOplogAppliedSequenceId(456);
    EXPECT_EQ(456, metrics_().GetOplogAppliedSequenceId());
}

TEST_F(HAMetricManagerTest, TestSetOpLogStandbyLag) {
    metrics_().SetOplogStandbyLag(10);
    EXPECT_EQ(10, metrics_().GetOplogStandbyLag());
}

TEST_F(HAMetricManagerTest, TestSetOpLogPendingEntries) {
    metrics_().SetOplogPendingEntries(7);
    EXPECT_EQ(7, metrics_().GetOplogPendingEntries());
}

TEST_F(HAMetricManagerTest, TestSetOpLogAsyncQueueSize) {
    metrics_().SetOplogAsyncQueueSize(5);
    EXPECT_EQ(5, metrics_().GetOplogAsyncQueueSize());
}

TEST_F(HAMetricManagerTest, TestSetOpLogTrimProgress) {
    metrics_().SetOplogTrimmedSequenceId(123);
    metrics_().SetOplogGcCursorSequenceId(100);
    EXPECT_EQ(123, metrics_().GetOplogTrimmedSequenceId());
    EXPECT_EQ(100, metrics_().GetOplogGcCursorSequenceId());
}

TEST_F(HAMetricManagerTest, TestSetElectionAndOpLogHealthMetrics) {
    metrics_().SetElectionLastSuccessfulRenewTimestampMs(12345);
    metrics_().SetOplogLastSuccessfulWriteTimestampMs(23456);
    metrics_().SetOplogConsecutiveWriteFailures(3);
    metrics_().SetOplogSnapshotReadyStandbyCount(2);

    EXPECT_EQ(12345, metrics_().GetElectionLastSuccessfulRenewTimestampMs());
    EXPECT_EQ(23456, metrics_().GetOplogLastSuccessfulWriteTimestampMs());
    EXPECT_EQ(3, metrics_().GetOplogConsecutiveWriteFailures());
    EXPECT_EQ(2, metrics_().GetOplogSnapshotReadyStandbyCount());
}

TEST_F(HAMetricManagerTest, TestIncOpLogSkippedEntries) {
    auto before = metrics_().GetOplogSkippedEntriesTotal();
    metrics_().IncOplogSkippedEntries();
    EXPECT_EQ(before + 1, metrics_().GetOplogSkippedEntriesTotal());
}

TEST_F(HAMetricManagerTest, TestIncOpLogChecksumFailures) {
    auto before = metrics_().GetOplogChecksumFailuresTotal();
    metrics_().IncOplogChecksumFailures(2);
    EXPECT_EQ(before + 2, metrics_().GetOplogChecksumFailuresTotal());
}

TEST_F(HAMetricManagerTest, TestIncGapResolveCounters) {
    auto before_attempts = metrics_().GetOplogGapResolveAttemptsTotal();
    auto before_success = metrics_().GetOplogGapResolveSuccessTotal();

    metrics_().IncOplogGapResolveAttempts(3);
    metrics_().IncOplogGapResolveSuccess(1);

    EXPECT_EQ(before_attempts + 3,
              metrics_().GetOplogGapResolveAttemptsTotal());
    EXPECT_EQ(before_success + 1, metrics_().GetOplogGapResolveSuccessTotal());
}

TEST_F(HAMetricManagerTest, TestIncOpLogWriteFailuresAndRetries) {
    auto before_failures = metrics_().GetOplogWriteFailuresTotal();
    auto before_retries = metrics_().GetOplogWriteRetriesTotal();
    auto before_renew_failures = metrics_().GetElectionRenewFailuresTotal();

    metrics_().IncOplogWriteFailures(4);
    metrics_().IncOplogWriteRetries(5);
    metrics_().IncElectionRenewFailures(2);

    EXPECT_EQ(before_failures + 4, metrics_().GetOplogWriteFailuresTotal());
    EXPECT_EQ(before_retries + 5, metrics_().GetOplogWriteRetriesTotal());
    EXPECT_EQ(before_renew_failures + 2,
              metrics_().GetElectionRenewFailuresTotal());
}

TEST_F(HAMetricManagerTest, TestIncWatchDisconnectionsAndAppliedEntries) {
    auto before_disc = metrics_().GetOplogWatchDisconnectionsTotal();
    auto before_applied = metrics_().GetOplogAppliedEntriesTotal();

    metrics_().IncOplogWatchDisconnections(2);
    metrics_().IncOplogAppliedEntries(10);

    EXPECT_EQ(before_disc + 2, metrics_().GetOplogWatchDisconnectionsTotal());
    EXPECT_EQ(before_applied + 10, metrics_().GetOplogAppliedEntriesTotal());
}

TEST_F(HAMetricManagerTest, TestRecordOpLogWriteLatency) {
    // Call histogram observe functions, mainly to ensure they do not crash
    metrics_().ObserveOplogWriteLatencyUs(100);
    metrics_().ObserveOplogWriteLatencyUs(5000);
    SUCCEED();
}

TEST_F(HAMetricManagerTest, TestRecordOpLogApplyLatency) {
    metrics_().ObserveOplogApplyLatencyUs(50);
    metrics_().ObserveOplogApplyLatencyUs(1000);
    SUCCEED();
}

// ========== Metric serialization tests ==========

TEST_F(HAMetricManagerTest, TestSerializeMetrics) {
    metrics_().SetOplogLastSequenceId(1);
    metrics_().SetOplogAppliedSequenceId(1);
    metrics_().SetOplogStandbyLag(0);
    metrics_().IncElectionAttempts();
    metrics_().IncOplogBestEffortDropped();
    metrics_().IncPromotionSkippedReplicas();
    metrics_().IncOplogSyncBatchCommits();
    metrics_().ObserveOplogRedisPipelineBatchSize(64);
    metrics_().IncOplogRedisPipelineBatchFailures();
    metrics_().IncOplogRedisPipelineBatchRetries();
    metrics_().SetElectionLastSuccessfulRenewTimestampMs(12345);
    metrics_().SetOplogLastSuccessfulWriteTimestampMs(23456);
    metrics_().SetOplogConsecutiveWriteFailures(3);
    metrics_().SetOplogSnapshotReadyStandbyCount(2);
    metrics_().SetOplogTrimmedSequenceId(80);
    metrics_().SetOplogGcCursorSequenceId(70);
    metrics_().SetElectionLastSuccessfulRenewTimestampMs(12345);
    metrics_().IncElectionRenewFailures();
    metrics_().IncOplogTrimAdvanceSuccess();
    metrics_().IncOplogGcDeletedEntries();
    metrics_().IncOplogTrimFailures();

    std::string text = metrics_().SerializeMetrics();
    EXPECT_FALSE(text.empty());

    // Basic fields should appear in the Prometheus text output
    EXPECT_NE(std::string::npos, text.find("ha_oplog_last_sequence_id"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_applied_sequence_id"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_standby_lag"));
    EXPECT_NE(std::string::npos, text.find("ha_election_attempts_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_best_effort_dropped_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_promotion_skipped_replicas_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_sync_batch_commits_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_redis_pipeline_batch_size_bucket"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_redis_pipeline_batch_failures_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_redis_pipeline_batch_retries_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_election_last_successful_renew_timestamp_ms"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_last_successful_write_timestamp_ms"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_consecutive_write_failures"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_snapshot_ready_standby_count"));
    EXPECT_NE(std::string::npos, text.find("ha_election_renew_failures_total"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_trimmed_sequence_id"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_gc_cursor_sequence_id"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_trim_advance_success_total"));
    EXPECT_NE(std::string::npos,
              text.find("ha_oplog_gc_deleted_entries_total"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_trim_failures_total"));
    EXPECT_EQ(std::string::npos, text.find("ha_oplog_etcd_write"));
}

TEST_F(HAMetricManagerTest, TestHaFailureMetricsAreExported) {
    metrics_().SetElectionIsLeader(true);
    metrics_().SetOplogAsyncWorkersRunning(true);
    metrics_().SetStandbyDegraded(true);
    metrics_().SetPrimaryDegraded(true);
    metrics_().SetOplogLastSuccessfulPollTimestampMs(12345);
    metrics_().SetOplogTrimmedSequenceId(90);
    metrics_().SetOplogGcCursorSequenceId(80);
    metrics_().SetElectionLastSuccessfulRenewTimestampMs(23456);
    metrics_().SetOplogLastSuccessfulWriteTimestampMs(34567);
    metrics_().SetOplogConsecutiveWriteFailures(3);
    metrics_().SetOplogSnapshotReadyStandbyCount(2);
    metrics_().SetP2PSnapshotBootstrapBaselineSequenceId(101);
    metrics_().SetP2PBootstrapCatchupTargetSequenceId(120);
    metrics_().ObserveElectionDurationMs(10);
    metrics_().IncElectionAttempts();
    metrics_().IncElectionFailures();
    metrics_().IncElectionLeadershipLost();
    metrics_().IncElectionRenewFailures();
    metrics_().IncElectionReconnects();
    metrics_().IncElectionWatchFailures();
    metrics_().IncElectionPollingFallbacks();
    metrics_().IncOplogWriteFailures();
    metrics_().IncOplogWriteRetries();
    metrics_().IncOplogQueueRejected();
    metrics_().IncOplogQueueBypassed();
    metrics_().IncOplogSyncWaitTimeouts();
    metrics_().IncOplogReadFailures();
    metrics_().IncOplogReaderReconnectAttempts();
    metrics_().IncOplogReaderReconnectFailures();
    metrics_().IncOplogReaderReconnects();
    metrics_().IncOplogApplyFailures();
    metrics_().IncOplogBestEffortApplySkipped();
    metrics_().IncOplogConfirmedHoles();
    metrics_().IncForcePromotions();
    metrics_().IncPromotionCatchupIncomplete();
    metrics_().IncPromotionRestoreFailures();
    metrics_().IncPromotionSkippedReplicas();
    metrics_().IncPromotionSkippedObjects();
    metrics_().IncP2PSnapshotBootstrapSuccess();
    metrics_().IncP2PSnapshotBootstrapFailures();
    metrics_().IncP2PSnapshotResyncSuccess();
    metrics_().IncP2PSnapshotResyncFailures();

    const std::string text = metrics_().SerializeMetrics();
    for (const char* name : {
             "ha_election_is_leader",
             "ha_oplog_async_workers_running",
             "ha_standby_degraded",
             "ha_primary_degraded",
             "ha_oplog_last_successful_poll_timestamp_ms",
             "ha_oplog_trimmed_sequence_id",
             "ha_oplog_gc_cursor_sequence_id",
             "ha_election_last_successful_renew_timestamp_ms",
             "ha_oplog_last_successful_write_timestamp_ms",
             "ha_oplog_consecutive_write_failures",
             "ha_oplog_snapshot_ready_standby_count",
             "ha_p2p_snapshot_bootstrap_baseline_sequence_id",
             "ha_p2p_bootstrap_catchup_target_sequence_id",
             "ha_election_failures_total",
             "ha_election_leadership_lost_total",
             "ha_election_renew_failures_total",
             "ha_election_reconnects_total",
             "ha_election_watch_failures_total",
             "ha_election_polling_fallbacks_total",
             "ha_oplog_write_failures_total",
             "ha_oplog_write_retries_total",
             "ha_oplog_queue_rejected_total",
             "ha_oplog_queue_bypassed_total",
             "ha_oplog_sync_wait_timeouts_total",
             "ha_oplog_read_failures_total",
             "ha_oplog_reader_reconnect_attempts_total",
             "ha_oplog_reader_reconnect_failures_total",
             "ha_oplog_reader_reconnects_total",
             "ha_oplog_apply_failures_total",
             "ha_oplog_best_effort_apply_skipped_total",
             "ha_oplog_confirmed_holes_total",
             "ha_force_promotions_total",
             "ha_promotion_catchup_incomplete_total",
             "ha_election_duration_ms",
             "ha_promotion_restore_failures_total",
             "ha_promotion_skipped_replicas_total",
             "ha_promotion_skipped_objects_total",
             "ha_p2p_snapshot_bootstrap_success_total",
             "ha_p2p_snapshot_bootstrap_failures_total",
             "ha_p2p_snapshot_resync_success_total",
             "ha_p2p_snapshot_resync_failures_total",
         }) {
        EXPECT_NE(std::string::npos, text.find(name)) << name;
    }
}

TEST_F(HAMetricManagerTest, TestGetSummaryString) {
    metrics_().SetOplogLastSequenceId(100);
    metrics_().SetOplogAppliedSequenceId(95);
    metrics_().SetOplogStandbyLag(5);
    metrics_().SetOplogConsecutiveWriteFailures(3);
    metrics_().SetOplogSnapshotReadyStandbyCount(2);
    metrics_().SetOplogTrimmedSequenceId(90);
    metrics_().SetOplogGcCursorSequenceId(80);

    std::string summary = metrics_().GetSummaryString();
    EXPECT_FALSE(summary.empty());
    // Summary string should contain key fields
    EXPECT_NE(std::string::npos, summary.find("last_seq"));
    EXPECT_NE(std::string::npos, summary.find("applied_seq"));
    EXPECT_NE(std::string::npos, summary.find("consecutive_write_fail=3"));
    EXPECT_NE(std::string::npos, summary.find("snapshot_ready_standby=2"));
    EXPECT_NE(std::string::npos, summary.find("trimmed_seq"));
    EXPECT_NE(std::string::npos, summary.find("gc_cursor"));
    EXPECT_NE(std::string::npos, summary.find("renew_fail"));
}

// ========== Singleton tests ==========

TEST_F(HAMetricManagerTest, TestSingletonInstance) {
    HAMetricManager& a = HAMetricManager::Instance();
    HAMetricManager& b = HAMetricManager::Instance();

    EXPECT_EQ(&a, &b);

    a.SetOplogLastSequenceId(1234);
    EXPECT_EQ(1234, b.GetOplogLastSequenceId());
}

TEST_F(HAMetricManagerTest, TestConcurrentAccess) {
    constexpr int THREADS = 8;
    constexpr int INCREMENTS_PER_THREAD = 1000;

    auto& mgr = HAMetricManager::Instance();
    auto before = mgr.GetOplogAppliedEntriesTotal();

    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    for (int i = 0; i < THREADS; ++i) {
        threads.emplace_back([&mgr]() {
            for (int j = 0; j < INCREMENTS_PER_THREAD; ++j) {
                mgr.IncOplogAppliedEntries();
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    auto after = mgr.GetOplogAppliedEntriesTotal();
    EXPECT_EQ(before + THREADS * INCREMENTS_PER_THREAD, after);
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
