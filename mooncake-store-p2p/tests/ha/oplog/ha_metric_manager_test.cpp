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

    HAMetricManager& metrics_() { return HAMetricManager::instance(); }
};

// ========== Metric update tests ==========

TEST_F(HAMetricManagerTest, TestSetOpLogLastSequenceId) {
    metrics_().set_oplog_last_sequence_id(123);
    EXPECT_EQ(123, metrics_().get_oplog_last_sequence_id());
}

TEST_F(HAMetricManagerTest, TestSetOpLogAppliedSequenceId) {
    metrics_().set_oplog_applied_sequence_id(456);
    EXPECT_EQ(456, metrics_().get_oplog_applied_sequence_id());
}

TEST_F(HAMetricManagerTest, TestSetOpLogStandbyLag) {
    metrics_().set_oplog_standby_lag(10);
    EXPECT_EQ(10, metrics_().get_oplog_standby_lag());
}

TEST_F(HAMetricManagerTest, TestSetOpLogPendingEntries) {
    metrics_().set_oplog_pending_entries(7);
    EXPECT_EQ(7, metrics_().get_oplog_pending_entries());
}

TEST_F(HAMetricManagerTest, TestSetOpLogAsyncQueueSize) {
    metrics_().set_oplog_async_queue_size(5);
    EXPECT_EQ(5, metrics_().get_oplog_async_queue_size());
}

TEST_F(HAMetricManagerTest, TestSetOpLogTrimProgress) {
    metrics_().set_oplog_trimmed_sequence_id(123);
    metrics_().set_oplog_gc_cursor_sequence_id(100);
    EXPECT_EQ(123, metrics_().get_oplog_trimmed_sequence_id());
    EXPECT_EQ(100, metrics_().get_oplog_gc_cursor_sequence_id());
}

TEST_F(HAMetricManagerTest, TestSetElectionAndOpLogHealthMetrics) {
    metrics_().set_election_last_successful_renew_timestamp_ms(12345);
    metrics_().set_oplog_last_successful_write_timestamp_ms(23456);
    metrics_().set_oplog_consecutive_write_failures(3);
    metrics_().set_oplog_snapshot_ready_standby_count(2);

    EXPECT_EQ(12345,
              metrics_().get_election_last_successful_renew_timestamp_ms());
    EXPECT_EQ(23456, metrics_().get_oplog_last_successful_write_timestamp_ms());
    EXPECT_EQ(3, metrics_().get_oplog_consecutive_write_failures());
    EXPECT_EQ(2, metrics_().get_oplog_snapshot_ready_standby_count());
}

TEST_F(HAMetricManagerTest, TestIncOpLogSkippedEntries) {
    auto before = metrics_().get_oplog_skipped_entries_total();
    metrics_().inc_oplog_skipped_entries();
    EXPECT_EQ(before + 1, metrics_().get_oplog_skipped_entries_total());
}

TEST_F(HAMetricManagerTest, TestIncOpLogChecksumFailures) {
    auto before = metrics_().get_oplog_checksum_failures_total();
    metrics_().inc_oplog_checksum_failures(2);
    EXPECT_EQ(before + 2, metrics_().get_oplog_checksum_failures_total());
}

TEST_F(HAMetricManagerTest, TestIncGapResolveCounters) {
    auto before_attempts = metrics_().get_oplog_gap_resolve_attempts_total();
    auto before_success = metrics_().get_oplog_gap_resolve_success_total();

    metrics_().inc_oplog_gap_resolve_attempts(3);
    metrics_().inc_oplog_gap_resolve_success(1);

    EXPECT_EQ(before_attempts + 3,
              metrics_().get_oplog_gap_resolve_attempts_total());
    EXPECT_EQ(before_success + 1,
              metrics_().get_oplog_gap_resolve_success_total());
}

TEST_F(HAMetricManagerTest, TestIncOpLogWriteFailuresAndRetries) {
    auto before_failures = metrics_().get_oplog_write_failures_total();
    auto before_retries = metrics_().get_oplog_write_retries_total();
    auto before_renew_failures = metrics_().get_election_renew_failures_total();

    metrics_().inc_oplog_write_failures(4);
    metrics_().inc_oplog_write_retries(5);
    metrics_().inc_election_renew_failures(2);

    EXPECT_EQ(before_failures + 4, metrics_().get_oplog_write_failures_total());
    EXPECT_EQ(before_retries + 5, metrics_().get_oplog_write_retries_total());
    EXPECT_EQ(before_renew_failures + 2,
              metrics_().get_election_renew_failures_total());
}

TEST_F(HAMetricManagerTest, TestIncWatchDisconnectionsAndAppliedEntries) {
    auto before_disc = metrics_().get_oplog_watch_disconnections_total();
    auto before_applied = metrics_().get_oplog_applied_entries_total();

    metrics_().inc_oplog_watch_disconnections(2);
    metrics_().inc_oplog_applied_entries(10);

    EXPECT_EQ(before_disc + 2,
              metrics_().get_oplog_watch_disconnections_total());
    EXPECT_EQ(before_applied + 10,
              metrics_().get_oplog_applied_entries_total());
}

TEST_F(HAMetricManagerTest, TestRecordOpLogWriteLatency) {
    // Call histogram observe functions, mainly to ensure they do not crash
    metrics_().observe_oplog_write_latency_us(100);
    metrics_().observe_oplog_write_latency_us(5000);
    SUCCEED();
}

TEST_F(HAMetricManagerTest, TestRecordOpLogApplyLatency) {
    metrics_().observe_oplog_apply_latency_us(50);
    metrics_().observe_oplog_apply_latency_us(1000);
    SUCCEED();
}

// ========== Metric serialization tests ==========

TEST_F(HAMetricManagerTest, TestSerializeMetrics) {
    metrics_().set_oplog_last_sequence_id(1);
    metrics_().set_oplog_applied_sequence_id(1);
    metrics_().set_oplog_standby_lag(0);
    metrics_().inc_election_attempts();
    metrics_().inc_oplog_best_effort_dropped();
    metrics_().inc_promotion_skipped_replicas();
    metrics_().inc_oplog_sync_batch_commits();
    metrics_().observe_oplog_redis_pipeline_batch_size(64);
    metrics_().inc_oplog_redis_pipeline_batch_failures();
    metrics_().inc_oplog_redis_pipeline_batch_retries();
    metrics_().set_election_last_successful_renew_timestamp_ms(12345);
    metrics_().set_oplog_last_successful_write_timestamp_ms(23456);
    metrics_().set_oplog_consecutive_write_failures(3);
    metrics_().set_oplog_snapshot_ready_standby_count(2);
    metrics_().set_oplog_trimmed_sequence_id(80);
    metrics_().set_oplog_gc_cursor_sequence_id(70);
    metrics_().set_election_last_successful_renew_timestamp_ms(12345);
    metrics_().inc_election_renew_failures();
    metrics_().inc_oplog_trim_advance_success();
    metrics_().inc_oplog_gc_deleted_entries();
    metrics_().inc_oplog_trim_failures();

    std::string text = metrics_().serialize_metrics();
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
    metrics_().set_election_is_leader(true);
    metrics_().set_oplog_async_workers_running(true);
    metrics_().set_standby_degraded(true);
    metrics_().set_primary_degraded(true);
    metrics_().set_oplog_last_successful_poll_timestamp_ms(12345);
    metrics_().set_oplog_trimmed_sequence_id(90);
    metrics_().set_oplog_gc_cursor_sequence_id(80);
    metrics_().set_election_last_successful_renew_timestamp_ms(23456);
    metrics_().set_oplog_last_successful_write_timestamp_ms(34567);
    metrics_().set_oplog_consecutive_write_failures(3);
    metrics_().set_oplog_snapshot_ready_standby_count(2);
    metrics_().set_p2p_snapshot_bootstrap_baseline_sequence_id(101);
    metrics_().set_p2p_bootstrap_catchup_target_sequence_id(120);
    metrics_().observe_election_duration_ms(10);
    metrics_().inc_election_attempts();
    metrics_().inc_election_failures();
    metrics_().inc_election_leadership_lost();
    metrics_().inc_election_renew_failures();
    metrics_().inc_election_reconnects();
    metrics_().inc_election_watch_failures();
    metrics_().inc_election_polling_fallbacks();
    metrics_().inc_oplog_write_failures();
    metrics_().inc_oplog_write_retries();
    metrics_().inc_oplog_queue_rejected();
    metrics_().inc_oplog_queue_bypassed();
    metrics_().inc_oplog_sync_wait_timeouts();
    metrics_().inc_oplog_read_failures();
    metrics_().inc_oplog_reader_reconnect_attempts();
    metrics_().inc_oplog_reader_reconnect_failures();
    metrics_().inc_oplog_reader_reconnects();
    metrics_().inc_oplog_apply_failures();
    metrics_().inc_oplog_best_effort_apply_skipped();
    metrics_().inc_oplog_confirmed_holes();
    metrics_().inc_force_promotions();
    metrics_().inc_promotion_catchup_incomplete();
    metrics_().inc_promotion_restore_failures();
    metrics_().inc_promotion_skipped_replicas();
    metrics_().inc_promotion_skipped_objects();
    metrics_().inc_p2p_snapshot_bootstrap_success();
    metrics_().inc_p2p_snapshot_bootstrap_failures();
    metrics_().inc_p2p_snapshot_resync_success();
    metrics_().inc_p2p_snapshot_resync_failures();

    const std::string text = metrics_().serialize_metrics();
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
    metrics_().set_oplog_last_sequence_id(100);
    metrics_().set_oplog_applied_sequence_id(95);
    metrics_().set_oplog_standby_lag(5);
    metrics_().set_oplog_consecutive_write_failures(3);
    metrics_().set_oplog_snapshot_ready_standby_count(2);
    metrics_().set_oplog_trimmed_sequence_id(90);
    metrics_().set_oplog_gc_cursor_sequence_id(80);

    std::string summary = metrics_().get_summary_string();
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
    HAMetricManager& a = HAMetricManager::instance();
    HAMetricManager& b = HAMetricManager::instance();

    EXPECT_EQ(&a, &b);

    a.set_oplog_last_sequence_id(1234);
    EXPECT_EQ(1234, b.get_oplog_last_sequence_id());
}

TEST_F(HAMetricManagerTest, TestConcurrentAccess) {
    constexpr int THREADS = 8;
    constexpr int INCREMENTS_PER_THREAD = 1000;

    auto& mgr = HAMetricManager::instance();
    auto before = mgr.get_oplog_applied_entries_total();

    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    for (int i = 0; i < THREADS; ++i) {
        threads.emplace_back([&mgr]() {
            for (int j = 0; j < INCREMENTS_PER_THREAD; ++j) {
                mgr.inc_oplog_applied_entries();
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    auto after = mgr.get_oplog_applied_entries_total();
    EXPECT_EQ(before + THREADS * INCREMENTS_PER_THREAD, after);
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
