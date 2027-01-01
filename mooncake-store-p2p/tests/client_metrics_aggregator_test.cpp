// Tests for ClientMetricsAggregator, accessed through
// P2PMasterMetricManager.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client/heartbeat_type.h"
#include "util/metric_util.h"
#include "master/p2p_master_metric_manager.h"

namespace mooncake {
namespace test {
namespace {

ClientMetricSnapshot MakeSnapshot() { return ClientMetricSnapshot{}; }

std::optional<int64_t> ParseMetricValue(const std::string& text,
                                        const std::string& name) {
    std::istringstream iss(text);
    std::string line;
    while (std::getline(iss, line)) {
        if (line.rfind(name + " ", 0) == 0) {
            return std::stoll(line.substr(name.size() + 1));
        }
    }
    return std::nullopt;
}

void ExpectMetricValue(const std::string& text, const std::string& name,
                       int64_t expected) {
    auto value = ParseMetricValue(text, name);
    ASSERT_TRUE(value.has_value()) << "metric not found: " << name;
    EXPECT_EQ(*value, expected);
}

size_t NumRetentionBuckets() {
    return metric_util::LifetimeBuckets().size() + 1;
}

std::vector<int64_t> ZeroRetentionBuckets() {
    return std::vector<int64_t>(NumRetentionBuckets(), 0);
}

std::vector<int64_t> RetentionBucketWith(size_t index, int64_t count) {
    std::vector<int64_t> buckets(NumRetentionBuckets(), 0);
    buckets[index] = count;
    return buckets;
}

ClientMetricSnapshot MakeRetentionSnapshot(
    int64_t live_count, int64_t removed_total,
    std::vector<int64_t> live_age_buckets,
    std::vector<int64_t> removed_buckets) {
    ClientMetricSnapshot snap;
    snap.key_retention.live_count = live_count;
    snap.key_retention.removed_total = removed_total;
    snap.key_retention.live_age_buckets = std::move(live_age_buckets);
    snap.key_retention.removed_buckets = std::move(removed_buckets);
    return snap;
}

}  // namespace

class ClientMetricsAggregatorTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("ClientMetricsAggregatorTest");
        FLAGS_logtostderr = 1;
        P2PMasterMetricManager::instance().reset_all_metrics();
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static std::string serialize_() {
        return P2PMasterMetricManager::instance().serialize_metrics();
    }

    static void update_(const UUID& client_id,
                        const ClientMetricSnapshot& snap) {
        P2PMasterMetricManager::instance().update_client_metrics(client_id,
                                                                 snap);
    }

    static void remove_(const UUID& client_id) {
        P2PMasterMetricManager::instance().on_client_removed(client_id);
    }
};

TEST_F(ClientMetricsAggregatorTest, FirstSnapshotAddsFullValues) {
    ClientMetricSnapshot snap = MakeSnapshot();
    snap.total_request.get_requests = 10;
    snap.total_request.get_hits = 7;
    snap.remote_request.read_retries = 3;
    update_({1, 1}, snap);

    const std::string text = serialize_();
    // First join adds the client's full cumulative values (no baseline).
    ExpectMetricValue(text, "master_cluster_total_get_requests", 10);
    ExpectMetricValue(text, "master_cluster_total_get_hits", 7);
    ExpectMetricValue(text, "master_cluster_remote_read_retries", 3);
}

TEST_F(ClientMetricsAggregatorTest, DeltaAccumulation) {
    UUID client{1, 1};

    ClientMetricSnapshot first = MakeSnapshot();
    first.total_request.get_requests = 10;
    first.total_request.get_bytes = 100;
    update_(client, first);  // first join: added in full

    ClientMetricSnapshot second = MakeSnapshot();
    second.total_request.get_requests = 25;
    second.total_request.get_bytes = 300;
    update_(client, second);

    const std::string text = serialize_();
    ExpectMetricValue(text, "master_cluster_total_get_requests", 25);
    ExpectMetricValue(text, "master_cluster_total_get_bytes", 300);
}

TEST_F(ClientMetricsAggregatorTest, MultipleClientsSum) {
    UUID client_a{1, 1};
    UUID client_b{2, 2};

    ClientMetricSnapshot a1 = MakeSnapshot();
    a1.total_request.get_requests = 10;
    update_(client_a, a1);  // first join
    ClientMetricSnapshot a2 = MakeSnapshot();
    a2.total_request.get_requests = 20;
    update_(client_a, a2);

    ClientMetricSnapshot b1 = MakeSnapshot();
    b1.total_request.get_requests = 5;
    update_(client_b, b1);  // first join
    ClientMetricSnapshot b2 = MakeSnapshot();
    b2.total_request.get_requests = 12;
    update_(client_b, b2);

    ExpectMetricValue(serialize_(), "master_cluster_total_get_requests", 32);
}

TEST_F(ClientMetricsAggregatorTest, OnClientRemovedSubtractsContribution) {
    UUID client{1, 1};

    ClientMetricSnapshot first = MakeSnapshot();
    first.total_request.get_requests = 10;
    update_(client, first);
    ClientMetricSnapshot second = MakeSnapshot();
    second.total_request.get_requests = 20;
    update_(client, second);
    ExpectMetricValue(serialize_(), "master_cluster_total_get_requests", 20);

    remove_(client);
    // Removal subtracts the client's last reported values.
    ExpectMetricValue(serialize_(), "master_cluster_total_get_requests", 0);

    // A later re-registration is a fresh join: full values are added again.
    ClientMetricSnapshot third = MakeSnapshot();
    third.total_request.get_requests = 25;
    update_(client, third);
    ExpectMetricValue(serialize_(), "master_cluster_total_get_requests", 25);
}

TEST_F(ClientMetricsAggregatorTest, DuplicateAndLateRemovalReports) {
    const UUID client{1, 1};
    auto first = MakeSnapshot();
    first.removals.remove = {3, 1};
    first.removals.remove_all = {1, 0};
    first.removals.remove_by_regex = {2, 1};
    update_(client, first);
    update_(client, first);

    auto second = first;
    second.removals.remove = {5, 2};
    second.removals.remove_all = {3, 1};
    second.removals.remove_by_regex = {5, 3};
    update_(client, second);
    update_(client, first);  // A late report cannot lower the baseline.
    update_(client, second);
    update_({2, 2}, first);
    const auto text = serialize_();
    ExpectMetricValue(text, "master_remove_requests_total", 8);
    ExpectMetricValue(text, "master_remove_failures_total", 3);
    ExpectMetricValue(text, "master_remove_all_requests_total", 4);
    ExpectMetricValue(text, "master_remove_all_failures_total", 1);
    ExpectMetricValue(text, "master_remove_by_regex_requests_total", 7);
    ExpectMetricValue(text, "master_remove_by_regex_failures_total", 4);
}

TEST_F(ClientMetricsAggregatorTest, RemovalBaselineIsPerRegistration) {
    const UUID client{1, 1};
    auto& metrics = P2PMasterMetricManager::instance();
    auto snap = MakeSnapshot();
    snap.removals.remove = {100, 2};
    update_(client, snap);
    remove_(client);
    EXPECT_EQ(metrics.get_remove_requests(), 100);
    EXPECT_EQ(metrics.get_remove_failures(), 2);

    // Unregistering drops the baseline but retains the master's counters.
    snap.removals.remove = {105, 3};
    update_(client, snap);
    EXPECT_EQ(metrics.get_remove_requests(), 205);
    EXPECT_EQ(metrics.get_remove_failures(), 5);

    // A fresh master also counts the first report in full.
    metrics.reset_all_metrics();
    update_(client, snap);
    EXPECT_EQ(metrics.get_remove_requests(), 105);
    EXPECT_EQ(metrics.get_remove_failures(), 3);
}

TEST_F(ClientMetricsAggregatorTest, InvalidRemovalsDoNotBlockOtherMetrics) {
    auto snap = MakeSnapshot();
    snap.removals.remove = {2, 1};
    update_({1, 1}, snap);
    snap.removals.remove = {3, 3};  // Two failures for one new request.
    snap.total_request.get_requests = 5;
    update_({1, 1}, snap);
    ExpectMetricValue(serialize_(), "master_cluster_total_get_requests", 5);
    snap.removals.remove = {4, 2};
    snap.removals.remove_all = {1, -1};
    snap.total_request.put_requests = 7;
    update_({1, 1}, snap);
    const auto partial = serialize_();
    ExpectMetricValue(partial, "master_cluster_total_put_requests", 7);
    ExpectMetricValue(partial, "master_remove_requests_total", 2);
    ExpectMetricValue(partial, "master_remove_failures_total", 1);

    snap.removals.remove_all = {1, 0};
    snap.removals.remove_by_regex = {1, 2};
    update_({1, 1}, snap);
    ExpectMetricValue(serialize_(), "master_remove_by_regex_requests_total", 0);

    snap.removals.remove_by_regex = {1, 1};
    update_({1, 1}, snap);
    const auto text = serialize_();
    ExpectMetricValue(text, "master_remove_requests_total", 4);
    ExpectMetricValue(text, "master_remove_failures_total", 2);
    ExpectMetricValue(text, "master_remove_all_requests_total", 1);
    ExpectMetricValue(text, "master_remove_all_failures_total", 0);
    ExpectMetricValue(text, "master_remove_by_regex_requests_total", 1);
    ExpectMetricValue(text, "master_remove_by_regex_failures_total", 1);
}

TEST_F(ClientMetricsAggregatorTest, RetryCountersSupportNegativeDeltas) {
    UUID client{1, 1};

    ClientMetricSnapshot first = MakeSnapshot();
    first.remote_request.read_retries = 10;
    first.remote_request.write_retries = 5;
    update_(client, first);  // first join: full values added

    // Restarted client: retry counters fell back; negative deltas must pull
    // the gauges down to the new cumulative values.
    ClientMetricSnapshot second = MakeSnapshot();
    second.remote_request.read_retries = 4;
    second.remote_request.write_retries = 2;
    update_(client, second);

    const std::string text = serialize_();
    ExpectMetricValue(text, "master_cluster_remote_read_retries", 4);
    ExpectMetricValue(text, "master_cluster_remote_write_retries", 2);

    remove_(client);
    const std::string after_removal = serialize_();
    ExpectMetricValue(after_removal, "master_cluster_remote_read_retries", 0);
    ExpectMetricValue(after_removal, "master_cluster_remote_write_retries", 0);
}

TEST_F(ClientMetricsAggregatorTest, SerializeFormat) {
    UUID client{1, 1};

    ClientMetricSnapshot first = MakeSnapshot();
    first.total_request.get_requests = 1;
    update_(client, first);

    const std::string text = serialize_();
    EXPECT_NE(text.find("# HELP master_cluster_total_get_requests "
                        "Cluster-wide get requests at per-key granularity"),
              std::string::npos);
    EXPECT_NE(text.find("# TYPE master_cluster_total_get_requests gauge"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_total_get_requests 1\n"),
              std::string::npos);
    // No latency histogram series.
    EXPECT_EQ(text.find("master_cluster_get_latency_success"),
              std::string::npos);
}

TEST_F(ClientMetricsAggregatorTest, SummaryContent) {
    UUID client{1, 1};

    ClientMetricSnapshot first = MakeSnapshot();
    first.total_request.get_requests = 100;
    first.total_request.get_hits = 80;
    first.total_request.get_misses = 15;
    first.total_request.get_failures = 5;
    first.total_request.put_requests = 40;
    first.total_request.put_failures = 2;
    first.local_request.get_requests = 60;
    first.remote_request.data.get_requests = 40;
    first.remote_request.read_retries = 3;
    first.remote_request.write_retries = 1;
    update_(client, first);  // first join: added in full

    ClientMetricSnapshot second = first;
    second.total_request.get_requests = 200;
    second.total_request.get_hits = 160;
    second.total_request.get_misses = 30;
    second.total_request.get_failures = 10;
    second.total_request.put_requests = 80;
    second.total_request.put_failures = 4;
    second.local_request.get_requests = 120;
    second.remote_request.data.get_requests = 80;
    second.remote_request.read_retries = 6;
    second.remote_request.write_retries = 2;
    update_(client, second);

    const std::string summary =
        P2PMasterMetricManager::instance().get_summary_string();
    EXPECT_NE(summary.find("Cluster Data Plane: "), std::string::npos);
    // hit_rate = 160 / (160 + 30) = 84.2%.
    EXPECT_NE(summary.find("Get(total): requests=200, hits=160, misses=30, "
                           "failures=10, bytes=0 B (hit_rate=84.2%)"),
              std::string::npos);
    EXPECT_NE(summary.find("Get(local): requests=120"), std::string::npos);
    EXPECT_NE(summary.find("Get(remote): requests=80"), std::string::npos);
    EXPECT_NE(summary.find("Put(total): requests=80, failures=4"),
              std::string::npos);
    EXPECT_NE(summary.find("Put(local): requests=0"), std::string::npos);
    EXPECT_NE(summary.find("Put(remote): requests=0"), std::string::npos);
    EXPECT_NE(summary.find("Retries: read=6, write=2"), std::string::npos);

    // Section order: Get(total/local/remote), Put(total/local/remote),
    // retries.
    const size_t pos_total = summary.find("Get(total):");
    const size_t pos_local = summary.find("Get(local):");
    const size_t pos_remote = summary.find("Get(remote):");
    const size_t pos_put_total = summary.find("Put(total):");
    const size_t pos_put_local = summary.find("Put(local):");
    const size_t pos_put_remote = summary.find("Put(remote):");
    const size_t pos_retries = summary.find("Retries: read=6, write=2");
    EXPECT_LT(pos_total, pos_local);
    EXPECT_LT(pos_local, pos_remote);
    EXPECT_LT(pos_remote, pos_put_total);
    EXPECT_LT(pos_put_total, pos_put_local);
    EXPECT_LT(pos_put_local, pos_put_remote);
    EXPECT_LT(pos_put_remote, pos_retries);
}

TEST_F(ClientMetricsAggregatorTest, SummaryNoData) {
    const std::string summary =
        P2PMasterMetricManager::instance().get_summary_string();
    // hit_rate is omitted when there is no data.
    EXPECT_NE(summary.find("Cluster Data Plane: Get(total): requests=0"),
              std::string::npos);
    EXPECT_EQ(summary.find("hit_rate="), std::string::npos);
    EXPECT_NE(summary.find("Retries: read=0, write=0"), std::string::npos);
}

// Concurrent Update()/on_client_removed()/Serialize(): final gauges must equal
// the sum of the last snapshots of the still-registered clients.
TEST_F(ClientMetricsAggregatorTest, ConcurrentUpdateSerializeAndRemove) {
    constexpr int NUM_WRITERS = 4;
    constexpr int CLIENTS_PER_WRITER = 2;
    constexpr int ITERATIONS = 200;

    std::vector<std::thread> writers;
    writers.reserve(NUM_WRITERS);
    for (int t = 0; t < NUM_WRITERS; ++t) {
        writers.emplace_back([&, t]() {
            for (int c = 0; c < CLIENTS_PER_WRITER; ++c) {
                UUID client_id{static_cast<uint64_t>(t + 1),
                               static_cast<uint64_t>(c + 1)};
                for (int i = 1; i <= ITERATIONS; ++i) {
                    auto snap = MakeRetentionSnapshot(
                        i, i * 2, RetentionBucketWith(0, i),
                        RetentionBucketWith(1, i * 2));
                    snap.total_request.get_requests = i;
                    snap.total_request.get_bytes = i * 10;
                    snap.remote_request.data.get_requests = i;
                    update_(client_id, snap);
                }
            }
        });
    }

    std::atomic<bool> stop{false};
    std::thread reader([&]() {
        while (!stop.load(std::memory_order_relaxed)) {
            (void)serialize_();
            (void)P2PMasterMetricManager::instance().get_summary_string();
            std::this_thread::yield();
        }
    });

    // Churn client: exercises Update()/on_client_removed() concurrently.
    UUID churn_client{9999, 9999};
    std::thread remover([&]() {
        for (int i = 1; i <= ITERATIONS; ++i) {
            auto snap =
                MakeRetentionSnapshot(i, i * 3, RetentionBucketWith(2, i),
                                      RetentionBucketWith(3, i * 3));
            snap.total_request.get_requests = i;
            update_(churn_client, snap);
            remove_(churn_client);
        }
    });

    for (auto& w : writers) w.join();
    remover.join();
    stop.store(true, std::memory_order_relaxed);
    reader.join();

    // Only the writers' clients remain; each last snapshot carries
    // get_requests = ITERATIONS.
    const int64_t expected_requests =
        static_cast<int64_t>(NUM_WRITERS) * CLIENTS_PER_WRITER * ITERATIONS;
    const std::string text = serialize_();
    ExpectMetricValue(text, "master_cluster_total_get_requests",
                      expected_requests);
    ExpectMetricValue(text, "master_cluster_total_get_bytes",
                      expected_requests * 10);
    ExpectMetricValue(text, "master_cluster_remote_get_requests",
                      expected_requests);
    ExpectMetricValue(text, "master_cluster_key_retention_live_count",
                      expected_requests);
    ExpectMetricValue(text, "master_cluster_key_retention_removed_count",
                      expected_requests * 2);
    ExpectMetricValue(text,
                      "master_cluster_key_retention_live_age_seconds_count",
                      expected_requests);
    ExpectMetricValue(text,
                      "master_cluster_key_retention_removed_age_seconds_count",
                      expected_requests * 2);

    // Removing every remaining client zeroes the gauges again.
    for (int t = 0; t < NUM_WRITERS; ++t) {
        for (int c = 0; c < CLIENTS_PER_WRITER; ++c) {
            remove_(UUID{static_cast<uint64_t>(t + 1),
                         static_cast<uint64_t>(c + 1)});
        }
    }
    const std::string empty = serialize_();
    ExpectMetricValue(empty, "master_cluster_total_get_requests", 0);
    ExpectMetricValue(empty, "master_cluster_total_get_bytes", 0);
    ExpectMetricValue(empty, "master_cluster_remote_get_requests", 0);
    ExpectMetricValue(empty, "master_cluster_key_retention_live_count", 0);
    ExpectMetricValue(empty, "master_cluster_key_retention_removed_count", 0);
    EXPECT_EQ(empty.find("master_cluster_key_retention_live_age_seconds"),
              std::string::npos);
    EXPECT_EQ(empty.find("master_cluster_key_retention_removed_age_seconds"),
              std::string::npos);
}

TEST_F(ClientMetricsAggregatorTest, RetentionCountsSumAcrossClients) {
    update_({1, 1}, MakeRetentionSnapshot(3, 2, ZeroRetentionBuckets(),
                                          RetentionBucketWith(2, 2)));
    update_({2, 2}, MakeRetentionSnapshot(5, 7, ZeroRetentionBuckets(),
                                          RetentionBucketWith(4, 7)));

    const std::string text = serialize_();
    ExpectMetricValue(text, "master_cluster_key_retention_live_count", 8);
    ExpectMetricValue(text, "master_cluster_key_retention_removed_count", 9);
}

// The merged histogram preserves the true distribution instead of
// averaging per-client values: 10 short-lived plus 10 long-lived removals
// reach cumulative 10 at le=5 and 20 at le=3600, so any quantile can be
// resolved against the merged distribution at query time.
TEST_F(ClientMetricsAggregatorTest, RetentionHistogramsMergeDistributions) {
    update_({1, 1}, MakeRetentionSnapshot(0, 10, ZeroRetentionBuckets(),
                                          RetentionBucketWith(2, 10)));
    update_({2, 2}, MakeRetentionSnapshot(0, 10, ZeroRetentionBuckets(),
                                          RetentionBucketWith(9, 10)));

    const std::string text = serialize_();
    EXPECT_NE(text.find("master_cluster_key_retention_removed_age_"
                        "seconds_bucket{le=\"5\"} 10"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_key_retention_removed_age_"
                        "seconds_bucket{le=\"3600\"} 20"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_key_retention_removed_age_"
                        "seconds_count 20"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_key_retention_all_lifetime_"
                        "seconds_count 20"),
              std::string::npos);
    // No live keys -> the empty live-age histogram is omitted.
    EXPECT_EQ(text.find("master_cluster_key_retention_live_age_seconds"),
              std::string::npos);
}

TEST_F(ClientMetricsAggregatorTest, RetentionLiveAgeHistogramFromBuckets) {
    // 4 live ages in (0,1] and 6 removed lifetimes in (600,1800]; both
    // distributions are exported as histograms.
    update_({1, 1}, MakeRetentionSnapshot(4, 6, RetentionBucketWith(0, 4),
                                          RetentionBucketWith(8, 6)));

    const std::string text = serialize_();
    EXPECT_NE(text.find("master_cluster_key_retention_live_age_seconds_"
                        "bucket{le=\"1\"} 4"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_key_retention_live_age_seconds_"
                        "count 4"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_key_retention_removed_age_"
                        "seconds_bucket{le=\"1800\"} 6"),
              std::string::npos);
    // Summary quantiles are interpolated from the merged buckets on the fly.
    const std::string summary =
        P2PMasterMetricManager::instance().get_summary_string();
    EXPECT_NE(summary.find("Retention: live=4, removed=6"), std::string::npos);
}

TEST_F(ClientMetricsAggregatorTest, RetentionRecomputesOnUpdateAndRemove) {
    UUID client{1, 1};
    update_(client, MakeRetentionSnapshot(2, 1, RetentionBucketWith(5, 2),
                                          RetentionBucketWith(5, 1)));
    std::string text = serialize_();
    ExpectMetricValue(text, "master_cluster_key_retention_live_count", 2);
    ExpectMetricValue(text, "master_cluster_key_retention_removed_count", 1);
    EXPECT_NE(text.find("master_cluster_key_retention_live_age_seconds_"
                        "bucket{le=\"60\"} 2"),
              std::string::npos);
    EXPECT_NE(text.find("master_cluster_key_retention_removed_age_"
                        "seconds_bucket{le=\"60\"} 1"),
              std::string::npos);

    // Values can decrease on a fresh snapshot.
    update_(client, MakeRetentionSnapshot(1, 0, RetentionBucketWith(5, 1),
                                          ZeroRetentionBuckets()));
    text = serialize_();
    ExpectMetricValue(text, "master_cluster_key_retention_live_count", 1);
    ExpectMetricValue(text, "master_cluster_key_retention_removed_count", 0);
    EXPECT_NE(text.find("master_cluster_key_retention_live_age_seconds_"
                        "bucket{le=\"60\"} 1"),
              std::string::npos);
    // No removed keys -> the empty histogram is omitted.
    EXPECT_EQ(text.find("master_cluster_key_retention_removed_age_"
                        "seconds"),
              std::string::npos);

    remove_(client);
    text = serialize_();
    ExpectMetricValue(text, "master_cluster_key_retention_live_count", 0);
    ExpectMetricValue(text, "master_cluster_key_retention_removed_count", 0);
    EXPECT_EQ(text.find("master_cluster_key_retention_live_age_seconds"),
              std::string::npos);
    EXPECT_EQ(text.find("master_cluster_key_retention_removed_age_"
                        "seconds"),
              std::string::npos);
    EXPECT_EQ(text.find("master_cluster_key_retention_all_lifetime_seconds"),
              std::string::npos);
}

TEST_F(ClientMetricsAggregatorTest, RetentionBucketSizeMismatchIsIgnored) {
    ClientMetricSnapshot snap;
    snap.key_retention.live_count = 3;
    snap.key_retention.removed_total = 1;
    snap.key_retention.live_age_buckets = {1};  // wrong size
    update_({1, 1}, snap);

    const std::string text = serialize_();
    // Counts still aggregate; malformed buckets are skipped, so both
    // merged distributions stay empty and no histogram is emitted.
    ExpectMetricValue(text, "master_cluster_key_retention_live_count", 3);
    ExpectMetricValue(text, "master_cluster_key_retention_removed_count", 1);
    EXPECT_EQ(text.find("master_cluster_key_retention_live_age_seconds"),
              std::string::npos);
    EXPECT_EQ(text.find("master_cluster_key_retention_removed_age_"
                        "seconds"),
              std::string::npos);
    EXPECT_EQ(text.find("master_cluster_key_retention_all_lifetime_seconds"),
              std::string::npos);
}

TEST_F(ClientMetricsAggregatorTest,
       RetentionReplacementHandlesMissingAndMalformedBuckets) {
    const UUID steady_client{1, 1};
    const UUID changing_client{2, 2};
    update_(steady_client,
            MakeRetentionSnapshot(5, 7, RetentionBucketWith(0, 5),
                                  RetentionBucketWith(1, 7)));

    auto expect_retention = [&](int64_t live_count, int64_t removed_count,
                                int64_t live_samples, int64_t removed_samples,
                                int64_t live_le_one, int64_t removed_le_two) {
        const auto text = serialize_();
        const std::string prefix = "master_cluster_key_retention_";
        ExpectMetricValue(text, prefix + "live_count", live_count);
        ExpectMetricValue(text, prefix + "removed_count", removed_count);
        ExpectMetricValue(text, prefix + "live_age_seconds_count",
                          live_samples);
        ExpectMetricValue(text, prefix + "removed_age_seconds_count",
                          removed_samples);
        ExpectMetricValue(text, prefix + "all_lifetime_seconds_count",
                          live_samples + removed_samples);
        ExpectMetricValue(text, prefix + "live_age_seconds_bucket{le=\"1\"}",
                          live_le_one);
        ExpectMetricValue(text, prefix + "removed_age_seconds_bucket{le=\"2\"}",
                          removed_le_two);
    };

    update_(changing_client,
            MakeRetentionSnapshot(2, 3, RetentionBucketWith(0, 2),
                                  RetentionBucketWith(1, 3)));
    expect_retention(7, 10, 7, 10, 7, 10);

    // Missing distributions replace prior buckets while counts still change.
    update_(changing_client, MakeRetentionSnapshot(4, 6, {}, {}));
    expect_retention(9, 13, 5, 7, 5, 7);
    update_(changing_client, MakeRetentionSnapshot(1, 2, {1}, {1, 2}));
    expect_retention(6, 9, 5, 7, 5, 7);

    // Each distribution is validated independently.
    update_(changing_client,
            MakeRetentionSnapshot(3, 4, RetentionBucketWith(2, 3), {99}));
    expect_retention(8, 11, 8, 7, 5, 7);
    update_(changing_client,
            MakeRetentionSnapshot(8, 9, {99}, RetentionBucketWith(3, 9)));
    expect_retention(13, 16, 5, 16, 5, 7);

    const auto restored = MakeRetentionSnapshot(1, 2, RetentionBucketWith(0, 1),
                                                RetentionBucketWith(1, 2));
    update_(changing_client, restored);
    expect_retention(6, 9, 6, 9, 6, 9);
    update_(changing_client, restored);
    expect_retention(6, 9, 6, 9, 6, 9);

    // Removing a malformed replacement must not subtract its invalid buckets.
    update_(changing_client, MakeRetentionSnapshot(1, 2, {99}, {99}));
    remove_(changing_client);
    expect_retention(5, 7, 5, 7, 5, 7);
    remove_(changing_client);
    expect_retention(5, 7, 5, 7, 5, 7);
    update_(changing_client, restored);
    expect_retention(6, 9, 6, 9, 6, 9);
}

TEST_F(ClientMetricsAggregatorTest, RetentionSerializeAndSummary) {
    update_({1, 1}, MakeRetentionSnapshot(2, 2, ZeroRetentionBuckets(),
                                          RetentionBucketWith(6, 2)));

    const std::string text = serialize_();
    EXPECT_NE(text.find("# TYPE master_cluster_key_retention_live_count "
                        "gauge"),
              std::string::npos);
    EXPECT_NE(text.find("# TYPE master_cluster_key_retention_removed_"
                        "age_seconds histogram"),
              std::string::npos);
    // The quantile gauges were replaced by scrape-time histograms.
    EXPECT_EQ(text.find("master_cluster_key_retention_live_age_p"),
              std::string::npos);
    EXPECT_EQ(text.find("master_cluster_key_retention_all_lifetime_p"),
              std::string::npos);
    EXPECT_NE(text.find("# TYPE master_cluster_key_retention_all_lifetime_"
                        "seconds histogram"),
              std::string::npos);

    const std::string summary =
        P2PMasterMetricManager::instance().get_summary_string();
    EXPECT_NE(summary.find("Retention: live=2, removed=2"), std::string::npos);
}

}  // namespace test
}  // namespace mooncake
