#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <ctime>
#include <limits>
#include <map>
#include <thread>
#include <vector>

#include "client_metric.h"

namespace mooncake::test {
namespace {

std::chrono::system_clock::time_point MakeLocalTime(int year, int month,
                                                    int day, int hour,
                                                    int minute, int second) {
    std::tm tm_val{};
    tm_val.tm_year = year - 1900;
    tm_val.tm_mon = month - 1;
    tm_val.tm_mday = day;
    tm_val.tm_hour = hour;
    tm_val.tm_min = minute;
    tm_val.tm_sec = second;
    tm_val.tm_isdst = -1;
    return std::chrono::system_clock::from_time_t(std::mktime(&tm_val));
}

bool HasMetricLine(const std::string& serialized, const std::string& line) {
    const std::string needle = "\n" + line + "\n";
    return serialized.find(needle) != std::string::npos ||
           serialized.rfind(line + "\n", 0) == 0;
}

}  // namespace

class SsdMetricsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("SsdMetricsTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }
};

TEST_F(SsdMetricsTest, SerializeTest) {
    SsdMetric metrics;

    // Add some data so serialization produces output
    metrics.ssd_read_ops.inc(5);
    metrics.ssd_read_bytes.inc(1024);
    metrics.ssd_read_latency_us.observe(200);
    metrics.ssd_write_ops.inc(3);
    metrics.ssd_write_bytes.inc(2048);
    metrics.ssd_write_latency_us.observe(1000);
    metrics.ssd_total_ops.inc(8);
    metrics.ssd_total_bytes.inc(3072);
    metrics.ssd_total_latency_us.observe(200);
    metrics.ssd_total_latency_us.observe(1000);
    metrics.ssd_read_latency_summary.observe(200);
    metrics.ssd_write_latency_summary.observe(1000);
    metrics.ssd_total_latency_summary.observe(200);
    metrics.ssd_total_latency_summary.observe(1000);

    std::string serialized;
    metrics.serialize(serialized);

    // Verify all metric names appear in serialized output
    EXPECT_TRUE(serialized.find("mooncake_ssd_read_bytes_total") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_write_bytes_total") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_daily_write_bytes") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_read_ops_total") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_write_ops_total") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_read_latency_us") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_write_latency_us") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_total_bytes_total") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_total_ops_total") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_total_latency_us") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("mooncake_ssd_read_latency_summary_us") !=
                std::string::npos);

    std::cout << "Serialized SSD Metrics:\n" << serialized << std::endl;
}

TEST_F(SsdMetricsTest, SummaryMetricsTest) {
    SsdMetric metrics;

    // Test empty metrics - no throughput shown when bytes=0
    std::string summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("SSD Metrics Summary") != std::string::npos);
    EXPECT_TRUE(summary.find("SSD Read: 0 B") != std::string::npos);
    EXPECT_TRUE(summary.find("SSD Write: 0 B") != std::string::npos);
    EXPECT_TRUE(summary.find("Read: No data") != std::string::npos);
    EXPECT_TRUE(summary.find("Write: No data") != std::string::npos);
    // No throughput/IOPS when no data
    EXPECT_TRUE(summary.find("throughput=") == std::string::npos);
    EXPECT_TRUE(summary.find("IOPS=") == std::string::npos);

    // Add some data
    metrics.ssd_read_bytes.inc(5 * 1024 * 1024);    // 5MB
    metrics.ssd_write_bytes.inc(10 * 1024 * 1024);  // 10MB
    metrics.ssd_read_ops.inc(100);
    metrics.ssd_write_ops.inc(50);

    // Add latency observations (both histogram and summary)
    for (int i = 0; i < 50; ++i) {
        metrics.ssd_read_latency_us.observe(500);
        metrics.ssd_read_latency_summary.observe(500);
    }
    for (int i = 0; i < 40; ++i) {
        metrics.ssd_read_latency_us.observe(2000);
        metrics.ssd_read_latency_summary.observe(2000);
    }
    for (int i = 0; i < 10; ++i) {
        metrics.ssd_read_latency_us.observe(50000);
        metrics.ssd_read_latency_summary.observe(50000);
    }

    summary = metrics.summary_metrics();
    EXPECT_TRUE(summary.find("SSD Read: 5.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("SSD Write: 10.00 MB") != std::string::npos);
    EXPECT_TRUE(summary.find("ops=100") != std::string::npos);
    EXPECT_TRUE(summary.find("ops=50") != std::string::npos);
    // Throughput and IOPS should now appear
    EXPECT_TRUE(summary.find("throughput=") != std::string::npos);
    EXPECT_TRUE(summary.find("/s") != std::string::npos);
    EXPECT_TRUE(summary.find("IOPS=") != std::string::npos);
    // Latency percentiles
    EXPECT_TRUE(summary.find("p50=") != std::string::npos);
    EXPECT_TRUE(summary.find("p90=") != std::string::npos);
    EXPECT_TRUE(summary.find("p99=") != std::string::npos);

    std::cout << "SSD Metrics Summary:\n" << summary << std::endl;
}

TEST_F(SsdMetricsTest, ThroughputCalculationTest) {
    SsdMetric metrics;

    // Record 10MB of reads and 20MB of writes
    int64_t read_bytes = 10 * 1024 * 1024;
    int64_t write_bytes = 20 * 1024 * 1024;
    metrics.ssd_read_bytes.inc(read_bytes);
    metrics.ssd_write_bytes.inc(write_bytes);
    metrics.ssd_read_ops.inc(1000);
    metrics.ssd_write_ops.inc(2000);
    metrics.ssd_read_latency_us.observe(1000);
    metrics.ssd_read_latency_summary.observe(1000);
    metrics.ssd_write_latency_us.observe(2000);
    metrics.ssd_write_latency_summary.observe(2000);
    metrics.ssd_total_bytes.inc(read_bytes + write_bytes);
    metrics.ssd_total_ops.inc(3000);
    metrics.ssd_total_latency_us.observe(1000);
    metrics.ssd_total_latency_us.observe(2000);
    metrics.ssd_total_latency_summary.observe(1000);
    metrics.ssd_total_latency_summary.observe(2000);

    // Wait a small amount to get non-zero elapsed time
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::string summary = metrics.summary_metrics();

    // Verify throughput is displayed for both read and write
    // Read line should have: throughput=<value>/s, IOPS=<value>
    EXPECT_TRUE(summary.find("throughput=") != std::string::npos)
        << "Missing throughput in summary:\n"
        << summary;
    EXPECT_TRUE(summary.find("IOPS=") != std::string::npos)
        << "Missing IOPS in summary:\n"
        << summary;

    // Count occurrences of "throughput=" - should be 3 (read + write + total)
    size_t count = 0;
    size_t pos = 0;
    while ((pos = summary.find("throughput=", pos)) != std::string::npos) {
        ++count;
        pos += 11;
    }
    EXPECT_EQ(count, 3) << "Expected throughput for read, write, and total";

    // Count occurrences of "IOPS=" - should be 3 (read + write + total)
    count = 0;
    pos = 0;
    while ((pos = summary.find("IOPS=", pos)) != std::string::npos) {
        ++count;
        pos += 5;
    }
    EXPECT_EQ(count, 3) << "Expected IOPS for read, write, and total";

    std::cout << "Throughput Test Summary:\n" << summary << std::endl;
}

TEST_F(SsdMetricsTest, IntegrationWithClientMetric) {
    ClientMetric client_metrics;

    // Add SSD data via client_metrics.ssd_metric
    client_metrics.ssd_metric.ssd_read_ops.inc(10);
    client_metrics.ssd_metric.ssd_read_bytes.inc(1024 * 1024);
    client_metrics.ssd_metric.ssd_read_latency_us.observe(1500);

    // Verify it appears in ClientMetric serialize
    std::string serialized;
    client_metrics.serialize(serialized);
    EXPECT_TRUE(serialized.find("mooncake_ssd_read_ops_total") !=
                std::string::npos);

    // Verify it appears in ClientMetric summary
    std::string summary = client_metrics.summary_metrics();
    EXPECT_TRUE(summary.find("SSD Metrics Summary") != std::string::npos);

    std::cout << "Client Metrics with SSD:\n" << summary << std::endl;
}

TEST_F(SsdMetricsTest, SerializeWithDynamicLabels) {
    std::map<std::string, std::string> labels = {{"instance_id", "test123"},
                                                 {"cluster_id", "cluster_abc"}};
    SsdMetric metrics(labels);

    metrics.ssd_read_ops.inc(1);
    metrics.ssd_read_latency_us.observe(100);

    std::string serialized;
    metrics.serialize(serialized);

    EXPECT_TRUE(serialized.find("instance_id=\"test123\"") !=
                std::string::npos);
    EXPECT_TRUE(serialized.find("cluster_id=\"cluster_abc\"") !=
                std::string::npos);

    std::cout << "SSD Metrics with labels:\n" << serialized << std::endl;
}

TEST_F(SsdMetricsTest, LatencyBucketBoundaryTest) {
    SsdMetric metrics;

    // kSsdLatencyBucket = {50, 100, 200, 500, 1000, ... 10000000, 30000000}

    // Value below the smallest bucket (50us)
    metrics.ssd_read_latency_us.observe(25);
    // Value exactly at bucket boundary (50us)
    metrics.ssd_read_latency_us.observe(50);
    // Value at the largest bucket boundary (30s)
    metrics.ssd_read_latency_us.observe(30000000);
    // Value exceeding all buckets -> falls into +Inf
    metrics.ssd_read_latency_us.observe(60000000);

    auto buckets = metrics.ssd_read_latency_us.get_bucket_counts();
    ASSERT_FALSE(buckets.empty());

    // First bucket (le=50): should contain 2 observations (25 and 50)
    EXPECT_EQ(buckets[0]->value(), 2);

    // Last real bucket (le=30000000): should contain 1 observation (30000000)
    // (buckets[0..N-2] are real buckets, buckets[N-1] is +Inf)
    size_t last_real_idx = kSsdLatencyBucket.size() - 1;
    EXPECT_EQ(buckets[last_real_idx]->value(), 1);

    // +Inf bucket: should contain 1 observation (60000000)
    size_t inf_idx = buckets.size() - 1;
    EXPECT_EQ(buckets[inf_idx]->value(), 1);

    // Verify total count via serialization
    std::string serialized;
    metrics.serialize(serialized);
    EXPECT_TRUE(serialized.find("mooncake_ssd_read_latency_us_count 4") !=
                std::string::npos);

    std::cout << "Bucket boundary test serialization:\n"
              << serialized << std::endl;
}

TEST_F(SsdMetricsTest, DailyWriteBytesAccumulatesAndResetsOnNewDay) {
    auto now = MakeLocalTime(2026, 6, 15, 23, 59, 50);
    SsdMetric metrics({}, [&now]() { return now; });

    // A fresh metric emits 0 so scrapers always see the daily gauge.
    std::string serialized;
    metrics.serialize(serialized);
    EXPECT_TRUE(HasMetricLine(serialized, "mooncake_ssd_daily_write_bytes 0"))
        << serialized;
    EXPECT_EQ(metrics.GetDailyWriteBytes(), 0);
    EXPECT_NE(metrics.summary_metrics().find("SSD Daily Write: 0 B"),
              std::string::npos);

    // Multiple writes on the same day accumulate.
    constexpr int64_t kFirstWrite = 100 * 1024 * 1024;  // 100 MB
    constexpr int64_t kSecondWrite = 50 * 1024 * 1024;  // 50 MB
    metrics.ObserveWrite(4, kFirstWrite, 1000);
    now = MakeLocalTime(2026, 6, 15, 23, 59, 59);
    metrics.ObserveWrite(2, kSecondWrite, 2000);

    const int64_t day1_total = kFirstWrite + kSecondWrite;
    EXPECT_EQ(metrics.GetDailyWriteBytes(), day1_total);
    EXPECT_EQ(metrics.ssd_write_bytes.value(), day1_total);

    serialized.clear();
    metrics.serialize(serialized);
    EXPECT_TRUE(HasMetricLine(serialized, "mooncake_ssd_daily_write_bytes " +
                                              std::to_string(day1_total)))
        << serialized;
    EXPECT_NE(metrics.summary_metrics().find("SSD Daily Write: 150.00 MB"),
              std::string::npos);

    // Crossing local midnight resets the daily gauge on scrape even with no new
    // writes, while the cumulative counter keeps all-time bytes.
    now = MakeLocalTime(2026, 6, 16, 0, 0, 0);
    serialized.clear();
    metrics.serialize(serialized);
    EXPECT_TRUE(HasMetricLine(serialized, "mooncake_ssd_daily_write_bytes 0"))
        << serialized;
    EXPECT_EQ(metrics.GetDailyWriteBytes(), 0);
    EXPECT_EQ(metrics.ssd_write_bytes.value(), day1_total);
    EXPECT_NE(metrics.summary_metrics().find("SSD Daily Write: 0 B"),
              std::string::npos);

    // Writes on day 2 only count towards day 2.
    constexpr int64_t kDay2Write = 20 * 1024 * 1024;  // 20 MB
    now = MakeLocalTime(2026, 6, 16, 0, 0, 5);
    metrics.ObserveWrite(1, kDay2Write, 500);
    EXPECT_EQ(metrics.GetDailyWriteBytes(), kDay2Write);
    EXPECT_EQ(metrics.ssd_write_bytes.value(), day1_total + kDay2Write);

    // Skipping multiple days and writing directly resets before adding.
    constexpr int64_t kDay5Write = 10 * 1024 * 1024;  // 10 MB
    now = MakeLocalTime(2026, 6, 19, 12, 0, 0);
    metrics.ObserveWrite(1, kDay5Write, 500);
    EXPECT_EQ(metrics.GetDailyWriteBytes(), kDay5Write);
    EXPECT_EQ(metrics.ssd_write_bytes.value(),
              day1_total + kDay2Write + kDay5Write);
}

TEST_F(SsdMetricsTest, DailyWriteBytesIgnoresNonPositiveAndSaturates) {
    auto now = MakeLocalTime(2026, 6, 15, 10, 0, 0);
    SsdMetric metrics({}, [&now]() { return now; });

    metrics.RecordDailyWriteBytes(4096);
    metrics.RecordDailyWriteBytes(0);
    metrics.RecordDailyWriteBytes(-1024);
    EXPECT_EQ(metrics.GetDailyWriteBytes(), 4096);

    // Non-positive write on a new day still triggers midnight rollover.
    now = MakeLocalTime(2026, 6, 16, 8, 0, 0);
    metrics.RecordDailyWriteBytes(0);
    EXPECT_EQ(metrics.GetDailyWriteBytes(), 0);

    // Saturate at INT64_MAX instead of overflowing.
    metrics.RecordDailyWriteBytes(std::numeric_limits<int64_t>::max() - 10);
    metrics.RecordDailyWriteBytes(100);
    EXPECT_EQ(metrics.GetDailyWriteBytes(),
              std::numeric_limits<int64_t>::max());
}

TEST_F(SsdMetricsTest, DailyWriteBytesWithStaticLabels) {
    auto now = MakeLocalTime(2026, 6, 15, 12, 0, 0);
    std::map<std::string, std::string> labels = {{"instance_id", "node-1"},
                                                 {"cluster_id", "prod"}};
    SsdMetric metrics(labels, [&now]() { return now; });
    metrics.RecordDailyWriteBytes(8192);

    std::string serialized;
    metrics.serialize(serialized);
    EXPECT_TRUE(
        HasMetricLine(serialized,
                      "mooncake_ssd_daily_write_bytes{cluster_id=\"prod\","
                      "instance_id=\"node-1\"} 8192"))
        << serialized;
}

TEST_F(SsdMetricsTest, DailyWriteBytesConcurrentWritesAndScrapes) {
    std::atomic<int64_t> day_index{0};
    const auto base_day = MakeLocalTime(2026, 6, 15, 12, 0, 0);
    SsdMetric metrics({}, [&]() {
        return base_day + std::chrono::hours(
                              24 * day_index.load(std::memory_order_acquire));
    });

    constexpr int kWriterThreads = 4;
    constexpr int kWritesPerThread = 200;
    constexpr int64_t kBytesPerWrite = 1024;

    auto run_day_batch = [&]() {
        std::atomic<bool> stop_scraper{false};
        std::thread scraper([&]() {
            while (!stop_scraper.load(std::memory_order_acquire)) {
                std::string serialized;
                metrics.serialize(serialized);
            }
        });

        std::vector<std::thread> writers;
        writers.reserve(kWriterThreads);
        for (int t = 0; t < kWriterThreads; ++t) {
            writers.emplace_back([&]() {
                for (int i = 0; i < kWritesPerThread; ++i) {
                    metrics.ObserveWrite(1, kBytesPerWrite, 100);
                }
            });
        }
        for (auto& w : writers) {
            w.join();
        }
        stop_scraper.store(true, std::memory_order_release);
        scraper.join();
    };

    run_day_batch();
    const int64_t expected_per_day = static_cast<int64_t>(kWriterThreads) *
                                     kWritesPerThread * kBytesPerWrite;
    EXPECT_EQ(metrics.GetDailyWriteBytes(), expected_per_day);

    day_index.store(1, std::memory_order_release);
    run_day_batch();
    EXPECT_EQ(metrics.GetDailyWriteBytes(), expected_per_day);
    EXPECT_EQ(metrics.ssd_write_bytes.value(), 2 * expected_per_day);
}

}  // namespace mooncake::test
