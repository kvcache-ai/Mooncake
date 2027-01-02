// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "metrics.h"

#include <atomic>
#include <limits>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake::metrics {
namespace {

TEST(MetricsTest, EscapingAndTextFormat) {
    Registry reg;
    auto counter = reg.AddCounter("mc_escape_total", "Line1\\path\nLine2",
                                  {{"label", "a\"b\\c\nd"}});
    ASSERT_TRUE(counter.has_value());
    counter->Inc(3.0);

    const std::string text = reg.SerializePrometheusText();
    ASSERT_FALSE(text.empty());
    EXPECT_EQ(text.back(), '\n');
    EXPECT_NE(text.find("# HELP mc_escape_total Line1\\\\path\\nLine2\n"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("# TYPE mc_escape_total counter\n"), std::string::npos)
        << text;
    EXPECT_NE(text.find("mc_escape_total{label=\"a\\\"b\\\\c\\nd\"} 3\n"),
              std::string::npos)
        << text;
}

TEST(MetricsTest, HistogramExactCumulativeBuckets) {
    Registry reg;
    auto hist = reg.AddHistogram("mc_latency_seconds", "Request latency",
                                 {1.0, 2.0}, {{"op", "put"}});
    ASSERT_TRUE(hist.has_value());
    hist->Observe(1.0);
    hist->Observe(2.0);
    hist->Observe(3.0);

    const std::string text = reg.SerializePrometheusText();
    EXPECT_NE(text.find("# TYPE mc_latency_seconds histogram\n"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("mc_latency_seconds_bucket{op=\"put\",le=\"1\"} 1\n"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("mc_latency_seconds_bucket{op=\"put\",le=\"2\"} 2\n"),
              std::string::npos)
        << text;
    EXPECT_NE(
        text.find("mc_latency_seconds_bucket{op=\"put\",le=\"+Inf\"} 3\n"),
        std::string::npos)
        << text;
    EXPECT_NE(text.find("mc_latency_seconds_sum{op=\"put\"} 6\n"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("mc_latency_seconds_count{op=\"put\"} 3\n"),
              std::string::npos)
        << text;
}

TEST(MetricsTest, ValidationAndRejection) {
    Registry reg;

    // Empty and syntactically invalid names are rejected.
    EXPECT_FALSE(reg.AddCounter("", "help").has_value());
    EXPECT_FALSE(reg.AddCounter("1bad_name", "help").has_value());
    EXPECT_FALSE(reg.AddGauge("bad-name", "help").has_value());
    EXPECT_FALSE(reg.AddHistogram("", "help", {1.0}).has_value());

    // Invalid labels must be rejected without poisoning the family map.
    EXPECT_FALSE(
        reg.AddCounter("unpoisoned", "h", {{"__reserved", "v"}}).has_value());
    EXPECT_FALSE(
        reg.AddCounter("unpoisoned", "h", {{"bad-key", "v"}}).has_value());
    EXPECT_FALSE(reg.AddHistogram("unpoisoned_h", "h", {1.0}, {{"le", "1"}})
                     .has_value());
    // Family was never created, so registering as a different type succeeds.
    EXPECT_TRUE(reg.AddGauge("unpoisoned", "now a gauge").has_value());
    EXPECT_TRUE(reg.AddCounter("unpoisoned_h", "now a counter").has_value());

    // Type conflict is rejected.
    auto c = reg.AddCounter("foo", "counter help");
    ASSERT_TRUE(c.has_value());
    EXPECT_FALSE(reg.AddGauge("foo", "gauge help").has_value());
    EXPECT_FALSE(reg.AddHistogram("foo", "hist help", {1.0}).has_value());

    // Idempotent re-registration with same type and labels returns same series.
    auto c_again = reg.AddCounter("foo", "counter help");
    ASSERT_TRUE(c_again.has_value());
    c->Inc(2.0);
    c_again->Inc(3.0);

    // Negative and NaN counter increments are ignored.
    c->Inc(-5.0);
    c->Inc(std::numeric_limits<double>::quiet_NaN());

    // Invalid histogram boundaries and mismatched re-registration are rejected.
    EXPECT_FALSE(reg.AddHistogram("bad_unsorted", "h", {2.0, 1.0}).has_value());
    EXPECT_FALSE(reg.AddHistogram("bad_dup", "h", {1.0, 1.0}).has_value());
    EXPECT_FALSE(
        reg.AddHistogram("bad_nan", "h",
                         {1.0, std::numeric_limits<double>::quiet_NaN()})
            .has_value());
    EXPECT_FALSE(
        reg.AddHistogram("bad_inf", "h",
                         {1.0, std::numeric_limits<double>::infinity()})
            .has_value());
    ASSERT_TRUE(reg.AddHistogram("h_bounds", "h", {1.0, 2.0}, {{"k", "v"}})
                    .has_value());
    EXPECT_TRUE(reg.AddHistogram("h_bounds", "h", {1.0, 2.0}, {{"k", "v"}})
                    .has_value());
    EXPECT_FALSE(reg.AddHistogram("h_bounds", "h", {1.0, 5.0}, {{"k", "v"}})
                     .has_value());

    // Histogram _bucket/_sum/_count series name collisions are rejected both
    // ways.
    ASSERT_TRUE(reg.AddHistogram("req_lat", "h", {1.0}).has_value());
    EXPECT_FALSE(reg.AddCounter("req_lat_count", "c").has_value());
    EXPECT_FALSE(reg.AddGauge("req_lat_sum", "g").has_value());
    EXPECT_FALSE(reg.AddCounter("req_lat_bucket", "c").has_value());

    ASSERT_TRUE(reg.AddCounter("pre_existing_sum", "c").has_value());
    EXPECT_FALSE(reg.AddHistogram("pre_existing", "h", {1.0}).has_value());

    // Default-constructed null handles are safe no-ops.
    CounterHandle null_counter;
    GaugeHandle null_gauge;
    HistogramHandle null_hist;
    EXPECT_FALSE(null_counter.valid());
    EXPECT_FALSE(null_gauge.valid());
    EXPECT_FALSE(null_hist.valid());
    null_counter.Inc(1.0);
    null_gauge.Set(1.0);
    null_gauge.Inc(1.0);
    null_gauge.Dec(1.0);
    null_hist.Observe(1.0);

    const std::string text = reg.SerializePrometheusText();
    EXPECT_NE(text.find("foo 5\n"), std::string::npos) << text;
}

TEST(MetricsTest, ConcurrentUpdatesRegistrationAndSerialization) {
    Registry reg;
    auto counter = reg.AddCounter("mc_conc_counter", "concurrent counter");
    auto hist = reg.AddHistogram("mc_conc_hist", "concurrent hist", {5.0});
    ASSERT_TRUE(counter.has_value());
    ASSERT_TRUE(hist.has_value());

    constexpr int kUpdateThreads = 8;
    constexpr int kItersPerThread = 2000;
    std::atomic<bool> done{false};

    std::vector<std::thread> updaters;
    updaters.reserve(kUpdateThreads);
    for (int t = 0; t < kUpdateThreads; ++t) {
        updaters.emplace_back([&, t]() {
            auto per_thread =
                reg.AddCounter("mc_conc_reg_counter", "concurrent reg",
                               {{"tid", std::to_string(t)}});
            EXPECT_TRUE(per_thread.has_value());
            for (int i = 0; i < kItersPerThread; ++i) {
                counter->Inc(1.0);
                hist->Observe(2.0);
                if (per_thread) {
                    per_thread->Inc(1.0);
                }
            }
        });
    }

    std::atomic<int> scrapes{0};
    std::thread scraper([&]() {
        do {
            const std::string snap = reg.SerializePrometheusText();
            EXPECT_FALSE(snap.empty());
            scrapes.fetch_add(1, std::memory_order_relaxed);
        } while (!done.load(std::memory_order_acquire));
    });

    for (auto& th : updaters) {
        th.join();
    }
    done.store(true, std::memory_order_release);
    scraper.join();
    EXPECT_GE(scrapes.load(std::memory_order_relaxed), 1);

    const std::string text = reg.SerializePrometheusText();
    // 8 * 2000 = 16000; sum = 16000 * 2 = 32000.
    EXPECT_NE(text.find("mc_conc_counter 16000\n"), std::string::npos) << text;
    EXPECT_NE(text.find("mc_conc_hist_count 16000\n"), std::string::npos)
        << text;
    EXPECT_NE(text.find("mc_conc_hist_sum 32000\n"), std::string::npos) << text;
}

TEST(MetricsTest, IsolatedRegistryDoesNotBleedIntoProcessRegistry) {
    static std::atomic<int> run_id{0};
    const std::string proc_name =
        "mc_process_only_counter_" +
        std::to_string(run_id.fetch_add(1, std::memory_order_relaxed));
    auto proc_counter =
        Registry::Process().AddCounter(proc_name, "process registry counter");
    ASSERT_TRUE(proc_counter.has_value());
    proc_counter->Inc(7.0);

    Registry isolated;
    auto gauge = isolated.AddGauge("mc_isolated_only_gauge", "isolated");
    ASSERT_TRUE(gauge.has_value());
    gauge->Set(42.0);
    gauge->Inc(8.0);
    gauge->Dec(10.0);

    const std::string isolated_text = isolated.SerializePrometheusText();
    EXPECT_NE(isolated_text.find("mc_isolated_only_gauge 40\n"),
              std::string::npos)
        << isolated_text;
    EXPECT_EQ(isolated_text.find(proc_name), std::string::npos)
        << isolated_text;

    const std::string process_text =
        Registry::Process().SerializePrometheusText();
    EXPECT_NE(process_text.find(proc_name + " 7\n"), std::string::npos)
        << process_text;
    EXPECT_EQ(process_text.find("mc_isolated_only_gauge"), std::string::npos)
        << process_text;
}

}  // namespace
}  // namespace mooncake::metrics
