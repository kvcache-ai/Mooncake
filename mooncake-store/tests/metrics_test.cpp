#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "metrics/object_metrics.h"
#include "metrics/primitives.h"
#include "metrics/registry.h"

namespace mooncake {
// Forward-declared without including any Master/HA metric headers so this test
// binary does not reference global metric symbols directly and truly exercises
// static-archive registration via EnsureMasterMetricsRegistered().
void EnsureMasterMetricsRegistered();
}  // namespace mooncake

namespace mooncake::store::metrics::test {
namespace {

TEST(MetricsCoreTest, CounterMonotonicAndMultiThreaded) {
    Registry registry;
    Counter counter("test_requests_total", "Total test requests", registry);

    EXPECT_EQ(counter.Value(), 0);
    counter.Increment();
    counter.Increment(5);
    counter.Increment(0);
    counter.Increment(-10);
    EXPECT_EQ(counter.Value(), 6);

    constexpr int kThreads = 8;
    constexpr int kPerThread = 25000;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < kPerThread; ++i) {
                counter.Increment(1);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    EXPECT_EQ(counter.Value(), 6 + kThreads * kPerThread);

    const std::string text = registry.SerializePrometheusText();
    EXPECT_NE(text.find("# HELP test_requests_total Total test requests\n"),
              std::string::npos);
    EXPECT_NE(text.find("# TYPE test_requests_total counter\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_requests_total 200006\n"), std::string::npos);
}

TEST(MetricsCoreTest, GaugeFastSetAndStripedIncrementPaths) {
    Registry registry;
    Gauge gauge("test_active_items", "Active items", registry, {},
                /*initial_value=*/42);
    EXPECT_EQ(gauge.Value(), 42);

    // Set-only fast path stays on stripe 0.
    gauge.Set(100);
    EXPECT_EQ(gauge.Value(), 100);
    gauge.Set(-7);
    EXPECT_EQ(gauge.Value(), -7);

    // Concurrent increments activate all stripes.
    gauge.Set(0);
    constexpr int kThreads = 8;
    constexpr int kPerThread = 10000;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                if (t % 2 == 0) {
                    gauge.Increment(3);
                } else {
                    gauge.Decrement(1);
                }
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    // 4 threads * +30000 + 4 threads * -10000 = +80000.
    EXPECT_EQ(gauge.Value(), 80000);

    // Set() after striped activity clears all non-zero stripes cleanly.
    gauge.Set(17);
    EXPECT_EQ(gauge.Value(), 17);
    gauge.Decrement(20);
    EXPECT_EQ(gauge.Value(), -3);
}

TEST(MetricsCoreTest, DoubleGaugeFormattingSpecialValues) {
    Registry registry;
    DoubleGauge gauge("test_ratio", "Test ratio", registry, {}, 1.25);
    EXPECT_DOUBLE_EQ(gauge.Value(), 1.25);
    gauge.Increment(0.5);
    gauge.Decrement(0.25);
    EXPECT_DOUBLE_EQ(gauge.Value(), 1.5);
    EXPECT_NE(registry.SerializePrometheusText().find("test_ratio 1.5\n"),
              std::string::npos);

    gauge.Set(std::numeric_limits<double>::infinity());
    EXPECT_NE(registry.SerializePrometheusText().find("test_ratio +Inf\n"),
              std::string::npos);

    gauge.Set(-std::numeric_limits<double>::infinity());
    EXPECT_NE(registry.SerializePrometheusText().find("test_ratio -Inf\n"),
              std::string::npos);

    gauge.Set(std::numeric_limits<double>::quiet_NaN());
    EXPECT_NE(registry.SerializePrometheusText().find("test_ratio NaN\n"),
              std::string::npos);
}

TEST(MetricsCoreTest, HistogramExplicitLayoutAndSerialization) {
    Registry registry;
    Histogram hist("test_latency_us", "Latency",
                   Histogram::BucketLayout::Explicit({100, 10, 50, 10}),
                   registry);

    ASSERT_EQ(hist.Bounds(), (std::vector<int64_t>{10, 50, 100}));
    hist.Observe(-5);
    hist.Observe(0);
    hist.Observe(10);
    hist.Observe(11);
    hist.Observe(50);
    hist.Observe(100);
    hist.Observe(500);

    const auto snap = hist.GetSnapshot();
    EXPECT_EQ(snap.count, 7);
    EXPECT_EQ(snap.sum, -5 + 0 + 10 + 11 + 50 + 100 + 500);
    EXPECT_EQ(snap.cumulative_counts, (std::vector<int64_t>{3, 5, 6}));
    EXPECT_EQ(hist.Count(), 7);
    EXPECT_EQ(hist.Sum(), 666);

    const std::string text = registry.SerializePrometheusText();
    EXPECT_NE(text.find("# TYPE test_latency_us histogram\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_latency_us_bucket{le=\"10\"} 3\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_latency_us_bucket{le=\"50\"} 5\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_latency_us_bucket{le=\"100\"} 6\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_latency_us_bucket{le=\"+Inf\"} 7\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_latency_us_sum 666\n"), std::string::npos);
    EXPECT_NE(text.find("test_latency_us_count 7\n"), std::string::npos);
}

TEST(MetricsCoreTest, HistogramPow2MatchesExplicitReference) {
    Registry reg_pow2;
    Registry reg_explicit;

    // step_shift = 2: {256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304}
    auto pow2_layout = Histogram::BucketLayout::Pow2(8, 8, 2);
    ASSERT_EQ(pow2_layout.bounds,
              (std::vector<int64_t>{256, 1024, 4096, 16384, 65536, 262144,
                                    1048576, 4194304}));
    Histogram h_pow2("bytes", "Bytes", pow2_layout, reg_pow2);
    Histogram h_exp("bytes", "Bytes",
                    Histogram::BucketLayout::Explicit(pow2_layout.bounds),
                    reg_explicit);

    const std::vector<int64_t> samples = {
        std::numeric_limits<int64_t>::min() / 4,
        -1,
        0,
        1,
        255,
        256,
        257,
        512,
        1023,
        1024,
        1025,
        4096,
        4097,
        4194303,
        4194304,
        4194305,
        1LL << 40,
    };
    for (int64_t v : samples) {
        h_pow2.Observe(v);
        h_exp.Observe(v);
    }
    EXPECT_EQ(h_pow2.GetSnapshot().cumulative_counts,
              h_exp.GetSnapshot().cumulative_counts);
    EXPECT_EQ(h_pow2.Count(), h_exp.Count());
    EXPECT_EQ(h_pow2.Sum(), h_exp.Sum());

    // step_shift = 1, min_shift = 0: {1, 2, 4, 8}
    Histogram h_unit("unit", "Unit", Histogram::BucketLayout::Pow2(0, 4, 1),
                     reg_pow2);
    Histogram h_unit_exp("unit", "Unit",
                         Histogram::BucketLayout::Explicit({1, 2, 4, 8}),
                         reg_explicit);
    for (int64_t v : {-3, 0, 1, 2, 3, 4, 5, 8, 9, 100}) {
        h_unit.Observe(v);
        h_unit_exp.Observe(v);
    }
    EXPECT_EQ(h_unit.GetSnapshot().cumulative_counts,
              h_unit_exp.GetSnapshot().cumulative_counts);
}

TEST(MetricsCoreTest, FamilyPointerStabilityLookupAndEscaping) {
    Registry registry;
    Family<Counter> family("test_events_total", "Line1\\path\nLine2",
                           {"tenant", "reason"}, registry, {{"env", "prod"}});

    // Empty family emits nothing.
    EXPECT_TRUE(registry.SerializePrometheusText().empty());
    EXPECT_EQ(family.TryRead({"t1", "ok"}), std::nullopt);

    Counter& handle_a = family.Add({"tenant\"a\\1", "line\nbreak"});
    Counter& handle_b = family.Add({"tenant_b", "ok"});
    handle_a.Increment(3);
    handle_b.Increment(7);

    // Pointer stability after adding and removing unrelated entries.
    (void)family.Add({"tenant_c", "tmp"});
    EXPECT_TRUE(family.Remove({"tenant_c", "tmp"}));
    EXPECT_FALSE(family.Remove({"tenant_c", "tmp"}));
    handle_a.Increment(2);
    EXPECT_EQ(family.TryRead({"tenant\"a\\1", "line\nbreak"}), 5);
    EXPECT_EQ(family.TryRead({"tenant_b", "ok"}), 7);
    EXPECT_EQ(family.Size(), 2u);

    const std::string text = registry.SerializePrometheusText();
    EXPECT_NE(text.find("# HELP test_events_total Line1\\\\path\\nLine2\n"),
              std::string::npos);
    EXPECT_NE(text.find("# TYPE test_events_total counter\n"),
              std::string::npos);
    EXPECT_NE(
        text.find("test_events_total{env=\"prod\",tenant=\"tenant\\\"a\\\\1\","
                  "reason=\"line\\nbreak\"} 5\n"),
        std::string::npos);
    EXPECT_NE(text.find("test_events_total{env=\"prod\",tenant=\"tenant_b\","
                        "reason=\"ok\"} 7\n"),
              std::string::npos);

    family.Clear();
    EXPECT_EQ(family.Size(), 0u);
    EXPECT_TRUE(registry.SerializePrometheusText().empty());
}

TEST(MetricsCoreTest, ScopedUnregisterAndReverseDestructionSafety) {
    // Normal stack-local RAII unregister.
    Registry registry;
    {
        Gauge temp("temp_gauge", "Temporary", registry, {}, 9);
        EXPECT_NE(registry.SerializePrometheusText().find("temp_gauge 9\n"),
                  std::string::npos);
    }
    EXPECT_TRUE(registry.SerializePrometheusText().empty());

    // CallbackCollectable RAII unregister.
    {
        CallbackCollectable cb(registry, [](MetricCollector& collector) {
            const LabelView labels[] = {{"kind", "dynamic"}};
            collector.EmitGauge("projected_gauge", "Projected", labels, 123);
        });
        EXPECT_NE(registry.SerializePrometheusText().find(
                      "projected_gauge{kind=\"dynamic\"} 123\n"),
                  std::string::npos);
    }
    EXPECT_TRUE(registry.SerializePrometheusText().empty());

    // Metric outliving its Registry must destruct cleanly without UB.
    auto short_lived_registry = std::make_unique<Registry>();
    Counter survivor("survivor_total", "Survives registry",
                     *short_lived_registry);
    survivor.Increment(4);
    short_lived_registry.reset();
    EXPECT_EQ(survivor.Value(), 4);
}

TEST(MetricsCoreTest, KeyGroupFastPathAndValidation) {
    ConfigureKeyGroups("");
    EXPECT_EQ(ClassifyKeyGroupFast("anything"), kUnassignedKeyGroup);

    ConfigureKeyGroups("kv:prefix:kv_,state:suffix:_st,mid:contains:mid");
    const uint8_t kv_group = ClassifyKeyGroupFast("kv_123");
    const uint8_t state_group = ClassifyKeyGroupFast("abc_st");
    const uint8_t mid_group = ClassifyKeyGroupFast("xxmidyy");
    const uint8_t other_group = ClassifyKeyGroupFast("unmatched");
    EXPECT_NE(kv_group, kUnassignedKeyGroup);
    EXPECT_NE(state_group, kv_group);
    EXPECT_NE(mid_group, state_group);
    EXPECT_NE(other_group, mid_group);

    IncKeyGroupFast(kv_group, 1024);
    EXPECT_EQ(master_key_count_by_group.TryRead({"kv"}), 1);
    EXPECT_EQ(master_value_bytes_by_group.TryRead({"kv"}), 1024);
    DecKeyGroupFast(kv_group, 1024);
    EXPECT_EQ(master_key_count_by_group.TryRead({"kv"}), 0);
    EXPECT_EQ(master_value_bytes_by_group.TryRead({"kv"}), 0);

    EXPECT_THROW(ConfigureKeyGroups("badrule"), std::invalid_argument);
    EXPECT_THROW(ConfigureKeyGroups("other:prefix:x"), std::invalid_argument);

    ConfigureKeyGroups("");
    EXPECT_EQ(master_key_count_by_group.Size(), 0u);
    EXPECT_EQ(master_value_bytes_by_group.Size(), 0u);
}

TEST(MetricsCoreTest, FamilyConcurrentMutationsAndRemovalsAreSafe) {
    Registry registry;
    Family<Gauge> family("test_dynamic_segments", "Dynamic segment gauges",
                         {"segment"}, registry);

    constexpr int kWriters = 4;
    constexpr int kRemovers = 2;
    constexpr int kIterations = 5000;
    const std::array<std::string, 8> kSegments = {
        "seg_0", "seg_1", "seg_2", "seg_3", "seg_4", "seg_5", "seg_6", "seg_7"};

    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<bool> done{false};
    constexpr int kTotalThreads = kWriters + kRemovers + 1;

    auto wait_for_start = [&] {
        ready.fetch_add(1, std::memory_order_acq_rel);
        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(kTotalThreads);
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w] {
            wait_for_start();
            for (int i = 0; i < kIterations; ++i) {
                const std::string& seg = kSegments[(i + w) % kSegments.size()];
                if ((i + w) % 3 == 0) {
                    family.Set({seg}, i);
                } else if ((i + w) % 3 == 1) {
                    family.Increment({seg}, 2);
                } else {
                    family.Decrement({seg}, 1);
                }
            }
        });
    }
    for (int r = 0; r < kRemovers; ++r) {
        threads.emplace_back([&, r] {
            wait_for_start();
            for (int i = 0; i < kIterations; ++i) {
                const std::string& seg = kSegments[(i + r) % kSegments.size()];
                family.Remove({seg});
            }
        });
    }
    threads.emplace_back([&] {
        wait_for_start();
        while (!done.load(std::memory_order_acquire)) {
            (void)registry.SerializePrometheusText();
        }
    });

    while (ready.load(std::memory_order_acquire) < kTotalThreads) {
        std::this_thread::yield();
    }
    go.store(true, std::memory_order_release);

    for (size_t i = 0; i < kWriters + kRemovers; ++i) {
        threads[i].join();
    }
    done.store(true, std::memory_order_release);
    threads.back().join();

    family.Clear();
    family.Set({"seg_final"}, 42);
    family.Increment({"seg_final"}, 8);
    family.Decrement({"seg_final"}, 5);
    EXPECT_EQ(family.TryRead({"seg_final"}), 45);

    // Mismatched label arity normalizes consistently across Set/TryRead/Remove.
    Family<Counter> two_label("test_two_label_total", "Two labels", {"a", "b"},
                              registry);
    two_label.Increment({"only_first"}, 3);
    EXPECT_EQ(two_label.TryRead({"only_first"}), 3);
    EXPECT_EQ(two_label.TryRead({"only_first", ""}), 3);
    EXPECT_TRUE(two_label.Remove({"only_first"}));
    EXPECT_EQ(two_label.TryRead({"only_first", ""}), std::nullopt);
}

TEST(MetricsCoreTest, ExtraCollectRunsOutsideRegistryLockAndOmitsEmptyHelp) {
    Registry registry;
    Gauge base("test_base_gauge", "Base gauge", registry, {}, 7);

    const std::string text_a =
        registry.SerializePrometheusText([&](MetricCollector& collector) {
            // Registering and unregistering on the same Registry inside
            // extra_collect would self-deadlock if Registry's lock were held.
            Gauge transient("test_transient", "Transient", registry, {}, 1);
            EXPECT_EQ(transient.Value(), 1);

            const LabelView labels[] = {{"instance", "a"}};
            collector.EmitGauge("test_empty_help_gauge", "", labels, 11);
            collector.EmitGauge("test_instance_gauge", "Per-instance gauge",
                                labels, 100);
        });

    EXPECT_NE(text_a.find("test_base_gauge 7\n"), std::string::npos);
    EXPECT_EQ(text_a.find("# HELP test_empty_help_gauge"), std::string::npos);
    EXPECT_NE(text_a.find("# TYPE test_empty_help_gauge gauge\n"),
              std::string::npos);
    EXPECT_NE(text_a.find("test_empty_help_gauge{instance=\"a\"} 11\n"),
              std::string::npos);
    EXPECT_NE(text_a.find("# HELP test_instance_gauge Per-instance gauge\n"),
              std::string::npos);
    EXPECT_NE(text_a.find("test_instance_gauge{instance=\"a\"} 100\n"),
              std::string::npos);

    // Independent second scrape with different extra_collect sees no leakage.
    const std::string text_b =
        registry.SerializePrometheusText([&](MetricCollector& collector) {
            const LabelView labels[] = {{"instance", "b"}};
            collector.EmitGauge("test_instance_gauge", "Per-instance gauge",
                                labels, 200);
        });
    EXPECT_EQ(text_b.find("instance=\"a\""), std::string::npos);
    EXPECT_NE(text_b.find("test_instance_gauge{instance=\"b\"} 200\n"),
              std::string::npos);
}

TEST(MetricsCoreTest, EmitUint64GaugeFormatsBoundaryValuesWithoutOverflow) {
    Registry registry;
    constexpr uint64_t kInt64Max =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    constexpr uint64_t kTwoPow63 = uint64_t{1} << 63;
    constexpr uint64_t kUint64Max = std::numeric_limits<uint64_t>::max();

    const std::string text =
        registry.SerializePrometheusText([&](MetricCollector& collector) {
            collector.EmitUint64Gauge("test_u64_zero", "Zero", {}, 0);
            collector.EmitUint64Gauge("test_u64_int64_max", "INT64_MAX", {},
                                      kInt64Max);
            collector.EmitUint64Gauge("test_u64_two_pow_63", "2^63", {},
                                      kTwoPow63);
            collector.EmitUint64Gauge("test_u64_max", "UINT64_MAX", {},
                                      kUint64Max);
        });

    EXPECT_NE(text.find("test_u64_zero 0\n"), std::string::npos);
    EXPECT_NE(text.find("test_u64_int64_max 9223372036854775807\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_u64_two_pow_63 9223372036854775808\n"),
              std::string::npos);
    EXPECT_NE(text.find("test_u64_max 18446744073709551615\n"),
              std::string::npos);
    EXPECT_EQ(text.find("-9223372036854775808"), std::string::npos);

    // RegisterAll deduplicates already-registered collectables and ignores
    // nulls.
    Gauge a("test_reg_all_a", "A", registry, {}, 1);
    Gauge b("test_reg_all_b", "B", registry, {}, 2);
    registry.RegisterAll({nullptr, &a, &b, &a});
    const std::string reg_text = registry.SerializePrometheusText();
    const size_t first_a = reg_text.find("test_reg_all_a 1\n");
    ASSERT_NE(first_a, std::string::npos);
    EXPECT_EQ(reg_text.find("test_reg_all_a 1\n", first_a + 1),
              std::string::npos);
}

TEST(MetricsCoreTest, EnsureMasterMetricsRegisteredLinksStaticArchiveTUs) {
    ::mooncake::EnsureMasterMetricsRegistered();
    const std::string text = Registry::Default().SerializePrometheusText();

    // Assert by plain metric name strings (without referencing global metric
    // variables here) so static-archive link failures under -O2/-O3 are caught.
    const char* kExpectedMetrics[] = {
        "mooncake_build_info{",
        "master_key_count ",
        "master_allocated_bytes ",
        "master_active_clients ",
        "master_client_offboarding_queue_depth ",
        "master_put_start_requests_total ",
        "mem_cache_hit_nums_ ",
        "master_evicted_key_count ",
        "master_promotion_candidate_recorded_total ",
        "master_weight_active_leases ",
        "ha_oplog_last_sequence_id ",
        "ha_oplog_applied_entries_total ",
        "ha_redis_replica_acks_bucket{",
        "ha_writer_accepting ",
        "mooncake_ha_batch_oplog_pruner_active ",
        "ha_snapshot_enabled ",
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        "ha_batch_record_durable_batches_total ",
        "ha_batch_record_encode_latency_us_bucket{",
#endif
    };
    for (const char* metric : kExpectedMetrics) {
        EXPECT_NE(text.find(metric), std::string::npos)
            << "Missing statically archived metric: " << metric;
    }
}

}  // namespace
}  // namespace mooncake::store::metrics::test
