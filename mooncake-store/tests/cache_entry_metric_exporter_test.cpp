#include "cache_entry_metric_exporter.h"

#include <gtest/gtest.h>

#include <thread>

namespace mooncake {
namespace {
std::string Serialize(CacheEntryMetricExporter& exporter) {
    std::string text;
    exporter.serialize(text);
    return text;
}

void ExpectSample(const std::string& text, const std::string& metric,
                  const std::string& tier, double expected,
                  const std::string& extra_labels = "") {
    const std::string prefix =
        "master_cache_entry_" + metric + "{tier=\"" + tier + "\"" +
        (extra_labels.empty() ? "" : "," + extra_labels) + "} ";
    const auto position = text.find(prefix);
    ASSERT_NE(position, std::string::npos) << prefix;
    EXPECT_DOUBLE_EQ(std::stod(text.substr(position + prefix.size())), expected)
        << prefix;
}

TEST(CacheEntryMetricExporterTest, NoArtificialObservations) {
    CacheEntryMetricExporter exporter;
    EXPECT_TRUE(Serialize(exporter).empty());
}

TEST(CacheEntryMetricExporterTest, StoreOnlyZeroAndSubsecondSamples) {
    CacheEntryMetricExporter exporter;
    exporter.ObserveEviction(0);
    ExpectSample(Serialize(exporter), "eviction_age_seconds_count", "store", 1);
    exporter.ObserveEviction(0.125);
    const auto text = Serialize(exporter);
    ExpectSample(text, "eviction_age_seconds_sum", "store", 0.125);
    ExpectSample(text, "eviction_age_seconds_bucket", "store", 2,
                 "le=\"5.000000\"");
    EXPECT_EQ(text.find("tier=\"memory\""), std::string::npos);
    EXPECT_EQ(text.find("tier=\"ssd\""), std::string::npos);
}

TEST(CacheEntryMetricExporterTest, ConcurrentObserversPreserveCounts) {
    CacheEntryMetricExporter exporter;
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < 100; ++j) exporter.ObserveEviction(1);
        });
    }
    for (auto& worker : workers) worker.join();
    const auto text = Serialize(exporter);
    ExpectSample(text, "eviction_age_seconds_count", "store", 800);
    ExpectSample(text, "eviction_age_seconds_sum", "store", 800);
}
}  // namespace
}  // namespace mooncake
