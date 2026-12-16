#include "metrics/ha_metrics.h"
#include "metrics/registry.h"
#include "standby_state_machine.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace mooncake::test {

namespace {

std::optional<int64_t> FindSerializedMetricValue(
    const std::string& metrics, const std::string& metric_name) {
    std::istringstream lines(metrics);
    std::string line;
    const std::string prefix = metric_name + " ";
    while (std::getline(lines, line)) {
        if (line.rfind(prefix, 0) != 0) {
            continue;
        }

        std::istringstream value_stream(line.substr(prefix.size()));
        int64_t value = 0;
        if (!(value_stream >> value)) {
            return std::nullopt;
        }
        value_stream >> std::ws;
        return value_stream.eof() ? std::optional<int64_t>(value)
                                  : std::nullopt;
    }
    return std::nullopt;
}

std::string SerializeMetrics() {
    EnsureHaMetricsRegistered();
    return store::metrics::Registry::Default().SerializePrometheusText();
}

}  // namespace

class HAMetricManagerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("HAMetricManagerTest");
        FLAGS_logtostderr = 1;
        EnsureHaMetricsRegistered();
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

TEST_F(HAMetricManagerTest,
       SnapshotActivityFollowsStandbyLifecycleWithoutDroppingCounters) {
    ResetSnapshotRuntime(true);
    using Operation = SnapshotOperation;
    for (const auto state :
         {StandbyState::CONNECTING, StandbyState::WATCHING,
          StandbyState::PROMOTING, StandbyState::PROMOTED, StandbyState::FAILED,
          StandbyState::STOPPED, StandbyState::CONNECTING}) {
        ha_standby_state.Set(static_cast<int64_t>(state));
        const bool active = state == StandbyState::CONNECTING ||
                            state == StandbyState::WATCHING;
        EXPECT_EQ(active ? 1 : 0,
                  FindSerializedMetricValue(SerializeMetrics(),
                                            "ha_snapshot_active"));
        const auto before = GetSnapshotOperation(Operation::Publish).total;
        RecordSnapshotOperation(Operation::Publish, 0,
                                std::chrono::steady_clock::now());
        EXPECT_EQ(before + 1, GetSnapshotOperation(Operation::Publish).total);
    }
    ResetSnapshotRuntime(false);
    EXPECT_EQ(
        0, FindSerializedMetricValue(SerializeMetrics(), "ha_snapshot_active"));
    ha_standby_state.Set(static_cast<int64_t>(StandbyState::STOPPED));
}

TEST_F(HAMetricManagerTest, SnapshotMetricsResetGaugesAndKeepCounters) {
    using Operation = SnapshotOperation;
    using Skip = SnapshotSkipReason;
    ResetSnapshotRuntime(true);
    const auto before = GetSnapshotOperation(Operation::Publish);
    UpdateSnapshotRuntime([](auto& metrics) {
        metrics.latest_created_at_ms = 0;  // Epoch zero is a valid timestamp.
        metrics.fallback_created_at_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count() +
            60000;
        metrics.durable_batch = 7;
        metrics.compaction_floor = 3;
    });
    RecordSnapshotSkip(Skip::LeaseBusy);
    {
        SnapshotOperationTimer timer(Operation::Publish);
        timer.Success(0);
    }
    try {
        SnapshotOperationTimer timer(Operation::Publish);
        throw 1;
    } catch (int) {
    }
    const auto after = GetSnapshotOperation(Operation::Publish);
    EXPECT_EQ(before.total + 2, after.total);
    EXPECT_EQ(before.errors + 1, after.errors);
    const auto upload_before = GetSnapshotOperation(Operation::Upload);
    RecordSnapshotOperation(
        Operation::Upload, 0,
        std::chrono::steady_clock::now() - std::chrono::seconds(2));
    EXPECT_GE(GetSnapshotOperation(Operation::Upload).elapsed_us -
                  upload_before.elapsed_us,
              2000000u);
    auto text = SerializeMetrics();
    EXPECT_EQ(2, FindSerializedMetricValue(text, "ha_snapshot_count"));
    EXPECT_EQ(1, FindSerializedMetricValue(text, "ha_snapshot_latest_present"));
    EXPECT_GT(
        *FindSerializedMetricValue(text, "ha_snapshot_latest_age_seconds"), 0);
    EXPECT_EQ(
        0, FindSerializedMetricValue(text, "ha_snapshot_fallback_age_seconds"));
    EXPECT_EQ(
        4, FindSerializedMetricValue(text, "ha_snapshot_uncompacted_batches"));
    EXPECT_EQ(1, FindSerializedMetricValue(
                     text, "ha_snapshot_skip_reason{reason=\"lease_busy\"}"));
    ResetSnapshotRuntime(false);
    UpdateSnapshotRuntime([](auto& metrics) { metrics.snapshot_bytes = 100; });
    RecordSnapshotOperation(Operation::Publish, 0,
                            std::chrono::steady_clock::now());
    EXPECT_EQ(after.total, GetSnapshotOperation(Operation::Publish).total);
    text = SerializeMetrics();
    EXPECT_EQ(0, FindSerializedMetricValue(text, "ha_snapshot_enabled"));
    EXPECT_EQ(0, FindSerializedMetricValue(text, "ha_snapshot_bytes"));
    EXPECT_EQ(0, FindSerializedMetricValue(text, "ha_snapshot_count"));
    EXPECT_EQ(1, FindSerializedMetricValue(
                     text, "ha_snapshot_skip_reason{reason=\"disabled\"}"));
    ResetSnapshotRuntime(true);
    UpdateSnapshotRuntime(
        [](auto& metrics) { metrics.compaction_floor = 100; });
    EXPECT_EQ(0, FindSerializedMetricValue(SerializeMetrics(),
                                           "ha_snapshot_uncompacted_batches"));
}

// ========== 7.1.1 Metric update tests ==========

TEST_F(HAMetricManagerTest, TestSetOpLogLastSequenceId) {
    ha_oplog_last_sequence_id.Set(123);
    EXPECT_EQ(123, ha_oplog_last_sequence_id.Value());
}

TEST_F(HAMetricManagerTest, TestSetOpLogAppliedSequenceId) {
    ha_oplog_applied_sequence_id.Set(456);
    EXPECT_EQ(456, ha_oplog_applied_sequence_id.Value());
}

TEST_F(HAMetricManagerTest, TestSetOpLogStandbyLag) {
    ha_oplog_standby_lag.Set(10);
    EXPECT_EQ(10, ha_oplog_standby_lag.Value());
}

TEST_F(HAMetricManagerTest, TestSetOpLogPendingEntries) {
    ha_oplog_pending_entries.Set(7);
    EXPECT_EQ(7, ha_oplog_pending_entries.Value());
}

TEST_F(HAMetricManagerTest, TestSetPendingMutationQueueSize) {
    ha_pending_mutation_queue_size.Set(5);
    EXPECT_EQ(5, ha_pending_mutation_queue_size.Value());
}

TEST_F(HAMetricManagerTest, TestIncOpLogSkippedEntries) {
    auto before = ha_oplog_skipped_entries_total.Value();
    ha_oplog_skipped_entries_total.Increment();
    EXPECT_EQ(before + 1, ha_oplog_skipped_entries_total.Value());
}

TEST_F(HAMetricManagerTest, TestIncOpLogChecksumFailures) {
    auto before = ha_oplog_checksum_failures_total.Value();
    ha_oplog_checksum_failures_total.Increment(2);
    EXPECT_EQ(before + 2, ha_oplog_checksum_failures_total.Value());
}

TEST_F(HAMetricManagerTest, TestIncGapResolveCounters) {
    auto before_attempts = ha_oplog_gap_resolve_attempts_total.Value();
    auto before_success = ha_oplog_gap_resolve_success_total.Value();

    ha_oplog_gap_resolve_attempts_total.Increment(3);
    ha_oplog_gap_resolve_success_total.Increment(1);

    EXPECT_EQ(before_attempts + 3, ha_oplog_gap_resolve_attempts_total.Value());
    EXPECT_EQ(before_success + 1, ha_oplog_gap_resolve_success_total.Value());
}

TEST_F(HAMetricManagerTest, TestIncOpLogEtcdWriteFailuresAndRetries) {
    auto before_failures = ha_oplog_etcd_write_failures_total.Value();
    auto before_retries = ha_oplog_etcd_write_retries_total.Value();

    ha_oplog_etcd_write_failures_total.Increment(4);
    ha_oplog_etcd_write_retries_total.Increment(5);

    EXPECT_EQ(before_failures + 4, ha_oplog_etcd_write_failures_total.Value());
    EXPECT_EQ(before_retries + 5, ha_oplog_etcd_write_retries_total.Value());
}

TEST_F(HAMetricManagerTest, TestIncWatchDisconnectionsAndAppliedEntries) {
    auto before_disc = ha_oplog_watch_disconnections_total.Value();
    auto before_applied = ha_oplog_applied_entries_total.Value();

    ha_oplog_watch_disconnections_total.Increment(2);
    ha_oplog_applied_entries_total.Increment(10);

    EXPECT_EQ(before_disc + 2, ha_oplog_watch_disconnections_total.Value());
    EXPECT_EQ(before_applied + 10, ha_oplog_applied_entries_total.Value());
}

TEST_F(HAMetricManagerTest, TestRecordOpLogEtcdWriteLatency) {
    const std::string count_name = "ha_oplog_etcd_write_latency_us_count";
    const std::string sum_name = "ha_oplog_etcd_write_latency_us_sum";
    const std::string before_metrics = SerializeMetrics();
    const int64_t count_before =
        FindSerializedMetricValue(before_metrics, count_name).value_or(0);
    const int64_t sum_before =
        FindSerializedMetricValue(before_metrics, sum_name).value_or(0);

    ha_oplog_etcd_write_latency_us.Observe(100);
    ha_oplog_etcd_write_latency_us.Observe(5000);

    const std::string after_metrics = SerializeMetrics();
    const auto count_after =
        FindSerializedMetricValue(after_metrics, count_name);
    const auto sum_after = FindSerializedMetricValue(after_metrics, sum_name);
    ASSERT_TRUE(count_after.has_value());
    ASSERT_TRUE(sum_after.has_value());
    EXPECT_EQ(count_before + 2, *count_after);
    EXPECT_EQ(sum_before + 5100, *sum_after);
}

TEST_F(HAMetricManagerTest, TestRecordOpLogApplyLatency) {
    const std::string count_name = "ha_oplog_apply_latency_us_count";
    const std::string sum_name = "ha_oplog_apply_latency_us_sum";
    const std::string before_metrics = SerializeMetrics();
    const int64_t count_before =
        FindSerializedMetricValue(before_metrics, count_name).value_or(0);
    const int64_t sum_before =
        FindSerializedMetricValue(before_metrics, sum_name).value_or(0);

    ha_oplog_apply_latency_us.Observe(50);
    ha_oplog_apply_latency_us.Observe(1000);

    const std::string after_metrics = SerializeMetrics();
    const auto count_after =
        FindSerializedMetricValue(after_metrics, count_name);
    const auto sum_after = FindSerializedMetricValue(after_metrics, sum_name);
    ASSERT_TRUE(count_after.has_value());
    ASSERT_TRUE(sum_after.has_value());
    EXPECT_EQ(count_before + 2, *count_after);
    EXPECT_EQ(sum_before + 1050, *sum_after);
}

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
TEST_F(HAMetricManagerTest, TestBatchRecordMetrics) {
    const auto batches_before = ha_batch_record_durable_batches_total.Value();
    const auto entries_before = ha_batch_record_durable_entries_total.Value();
    const auto retries_before = ha_batch_record_retry_total.Value();

    ha_batch_record_durable_batches_total.Increment();
    ha_batch_record_durable_entries_total.Increment(8);
    ha_batch_record_retry_total.Increment();
    ha_batch_record_committed_queue_depth.Set(3);
    ha_batch_record_callback_queue_depth.Set(2);
    ha_batch_record_last_batch_id.Set(9);
    ha_batch_record_durable_sequence.Set(72);
    ha_batch_record_batch_entries.Observe(8);
    ha_batch_record_batch_bytes.Observe(1024);
    ha_batch_record_txn_latency_us.Observe(500);
    ha_batch_record_commit_to_durable_us.Observe(700);
    ha_batch_record_callback_latency_us.Observe(20);

    EXPECT_EQ(batches_before + 1,
              ha_batch_record_durable_batches_total.Value());
    EXPECT_EQ(entries_before + 8,
              ha_batch_record_durable_entries_total.Value());
    EXPECT_EQ(retries_before + 1, ha_batch_record_retry_total.Value());
    EXPECT_EQ(3, ha_batch_record_committed_queue_depth.Value());
    EXPECT_EQ(2, ha_batch_record_callback_queue_depth.Value());
    EXPECT_EQ(9, ha_batch_record_last_batch_id.Value());
    EXPECT_EQ(72, ha_batch_record_durable_sequence.Value());

    const std::string text = SerializeMetrics();
    for (const char* name : {
             "ha_batch_record_durable_batches_total",
             "ha_batch_record_durable_entries_total",
             "ha_batch_record_retry_total",
             "ha_batch_record_committed_queue_depth",
             "ha_batch_record_callback_queue_depth",
             "ha_batch_record_last_batch_id",
             "ha_batch_record_durable_sequence",
             "ha_batch_record_batch_entries",
             "ha_batch_record_batch_bytes",
             "ha_batch_record_txn_latency_us",
             "ha_batch_record_commit_to_durable_us",
             "ha_batch_record_callback_latency_us",
         }) {
        EXPECT_NE(std::string::npos, text.find(name)) << name;
    }
}

TEST_F(HAMetricManagerTest, BatchRecordPhaseLatenciesIncludeZeroSamples) {
    const struct {
        const char* name;
        store::metrics::Histogram* histogram;
    } metrics[] = {
        {"ha_batch_record_encode_latency_us",
         &ha_batch_record_encode_latency_us},
        {"ha_batch_record_decode_latency_us",
         &ha_batch_record_decode_latency_us},
        {"ha_batch_record_backend_txn_latency_us",
         &ha_batch_record_backend_txn_latency_us},
    };
    for (const auto& metric : metrics) {
        SCOPED_TRACE(metric.name);
        const std::string count_name = std::string(metric.name) + "_count";
        const std::string sum_name = std::string(metric.name) + "_sum";
        const auto before = SerializeMetrics();
        const auto count_before =
            FindSerializedMetricValue(before, count_name).value_or(0);
        const auto sum_before =
            FindSerializedMetricValue(before, sum_name).value_or(0);

        metric.histogram->Observe(0);
        const auto after_zero = SerializeMetrics();
        EXPECT_EQ(count_before + 1,
                  FindSerializedMetricValue(after_zero, count_name));
        EXPECT_EQ(sum_before, FindSerializedMetricValue(after_zero, sum_name));

        metric.histogram->Observe(125);

        const auto after = SerializeMetrics();
        EXPECT_EQ(count_before + 2,
                  FindSerializedMetricValue(after, count_name));
        EXPECT_EQ(sum_before + 125, FindSerializedMetricValue(after, sum_name));
    }
}
#else
TEST_F(HAMetricManagerTest, BatchRecordMetricsAreAbsentWhenDisabled) {
    EXPECT_EQ(std::string::npos, SerializeMetrics().find("ha_batch_record_"));
}
#endif

// ========== 7.1.2 Metric serialization tests ==========

TEST_F(HAMetricManagerTest, TestSerializeMetrics) {
    ha_oplog_last_sequence_id.Set(1);
    ha_oplog_applied_sequence_id.Set(1);
    ha_oplog_standby_lag.Set(0);

    std::string text = SerializeMetrics();
    EXPECT_FALSE(text.empty());

    // Basic fields should appear in the Prometheus text output
    EXPECT_NE(std::string::npos, text.find("ha_oplog_last_sequence_id"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_applied_sequence_id"));
    EXPECT_NE(std::string::npos, text.find("ha_oplog_standby_lag"));
}

TEST_F(HAMetricManagerTest, TestGetSummaryString) {
    ha_oplog_last_sequence_id.Set(100);
    ha_oplog_applied_sequence_id.Set(95);
    ha_oplog_standby_lag.Set(5);

    std::string summary = FormatHaMetricsSummary();
    EXPECT_FALSE(summary.empty());
    // Summary string should contain key fields
    EXPECT_NE(std::string::npos, summary.find("last_seq"));
    EXPECT_NE(std::string::npos, summary.find("applied_seq"));
}

// ========== 7.1.3 Singleton tests ==========

TEST_F(HAMetricManagerTest, TestSingletonInstance) {
    store::metrics::Registry& a = store::metrics::Registry::Default();
    store::metrics::Registry& b = store::metrics::Registry::Default();

    EXPECT_EQ(&a, &b);

    ha_oplog_last_sequence_id.Set(1234);
    EXPECT_EQ(1234, ha_oplog_last_sequence_id.Value());
}

TEST_F(HAMetricManagerTest, TestConcurrentAccess) {
    constexpr int kThreads = 8;
    constexpr int kIncrementsPerThread = 1000;

    auto before = ha_oplog_applied_entries_total.Value();

    std::vector<std::thread> threads;
    threads.reserve(kThreads);

    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([]() {
            for (int j = 0; j < kIncrementsPerThread; ++j) {
                ha_oplog_applied_entries_total.Increment();
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    auto after = ha_oplog_applied_entries_total.Value();
    EXPECT_EQ(before + kThreads * kIncrementsPerThread, after);
}

TEST_F(HAMetricManagerTest, WriterOwnershipAndRangeSerialization) {
    const auto before = GetWriterRuntime().retry_count;
    WriterRuntimeSnapshot first;
    first.accepting = true;
    const auto old_owner = ActivateWriterRuntime(first);
    auto serialized = SerializeMetrics();
    EXPECT_EQ(
        FindSerializedMetricValue(serialized, "ha_writer_stuck_first_sequence"),
        0);
    EXPECT_EQ(
        FindSerializedMetricValue(serialized, "ha_writer_stuck_last_sequence"),
        0);

    first.retry_count = 2;
    first.stuck_range = std::make_pair(11, 15);
    UpdateWriterRuntime(old_owner, first);
    serialized = SerializeMetrics();
    EXPECT_EQ(
        FindSerializedMetricValue(serialized, "ha_writer_stuck_first_sequence"),
        11);
    EXPECT_EQ(
        FindSerializedMetricValue(serialized, "ha_writer_stuck_last_sequence"),
        15);
    EXPECT_EQ(GetWriterRuntime().retry_count, before + 2);

    first.stuck_range.reset();
    UpdateWriterRuntime(old_owner, first);
    serialized = SerializeMetrics();
    EXPECT_EQ(
        FindSerializedMetricValue(serialized, "ha_writer_stuck_first_sequence"),
        0);
    EXPECT_EQ(
        FindSerializedMetricValue(serialized, "ha_writer_stuck_last_sequence"),
        0);

    WriterRuntimeSnapshot second;
    second.accepting = true;
    second.durable_sequence = 20;
    const auto new_owner = ActivateWriterRuntime(second);
    first.accepting = false;
    first.terminal_reason = "fenced";
    UpdateWriterRuntime(old_owner, first);
    EXPECT_TRUE(GetWriterRuntime().accepting);
    EXPECT_EQ(GetWriterRuntime().durable_sequence, 20);
    EXPECT_TRUE(GetWriterRuntime().terminal_reason.empty());
    second.retry_count = 1;
    UpdateWriterRuntime(new_owner, second);
    EXPECT_EQ(GetWriterRuntime().retry_count, before + 3);
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
