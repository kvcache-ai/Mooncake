// Unit and concurrency tests for the cost-based multi-tier KV routing core:
// analytical CostModel, OnlineCalibrator (model/instance scoping, per-component
// CaptureView merge, ClearInstance isolation, time decay, pollution/overflow
// defense, LRU cap, concurrency), and struct_pack wire serialization of
// routing/types.h.

#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>

#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "conductor/routing/cost_model.h"
#include "conductor/routing/online_calibrator.h"

namespace mooncake::conductor::routing {
namespace {

using mooncake::conductor::prefixindex::CacheHitResult;
using mooncake::conductor::prefixindex::RankCacheHitResult;

CacheHitResult MakeSingleRankHit(int64_t device, int64_t cpu_local,
                                 int64_t cpu_share, int64_t disk,
                                 int64_t rank = 0) {
    CacheHitResult hit;
    hit.device = device;
    hit.cpu_local = cpu_local;
    hit.cpu_share = cpu_share;
    hit.disk = disk;
    hit.longest_match_tokens = disk;
    hit.dp[rank] = device;
    hit.rank_matches[rank] = {
        .device = device,
        .cpu_local = cpu_local,
        .cpu_share = cpu_share,
        .disk = disk,
    };
    return hit;
}

// ---------------------------------------------------------------------------
// 1. Tier breakdown & analytical cost model unit tests
// ---------------------------------------------------------------------------

TEST(CostModelTest, TierHitBreakdownInvariantsAndOverflowSafeCeil) {
    RankCacheHitResult cum{
        .device = 32, .cpu_local = 64, .cpu_share = 96, .disk = 128};
    const auto full = ComputeTierHitBreakdown(
        cum, /*total_tokens=*/160, /*block_size=*/16, RoutingStrategy::kDisk);
    EXPECT_EQ(full.device_tokens, 32);
    EXPECT_EQ(full.cpu_local_tokens, 32);
    EXPECT_EQ(full.cpu_share_tokens, 32);
    EXPECT_EQ(full.disk_tokens, 32);
    EXPECT_EQ(full.matched_tokens, 128);
    EXPECT_EQ(full.recompute_tokens, 32);
    EXPECT_EQ(full.device_blocks, 2);
    EXPECT_EQ(full.cpu_local_blocks, 2);
    EXPECT_EQ(full.cpu_share_blocks, 2);
    EXPECT_EQ(full.disk_blocks, 2);
    EXPECT_EQ(full.matched_blocks, 8);
    EXPECT_EQ(full.recompute_blocks, 2);

    const auto dev_only = ComputeTierHitBreakdown(
        cum, /*total_tokens=*/160, /*block_size=*/16, RoutingStrategy::kDevice);
    EXPECT_EQ(dev_only.device_tokens, 32);
    EXPECT_EQ(dev_only.cpu_local_tokens, 0);
    EXPECT_EQ(dev_only.cpu_share_tokens, 0);
    EXPECT_EQ(dev_only.disk_tokens, 0);
    EXPECT_EQ(dev_only.matched_tokens, 32);
    EXPECT_EQ(dev_only.recompute_tokens, 128);
    EXPECT_EQ(dev_only.device_blocks, 2);
    EXPECT_EQ(dev_only.recompute_blocks, 8);

    // Overflow-safe CeilBlocks near INT64_MAX: must not trigger signed UB.
    const int64_t huge = std::numeric_limits<int64_t>::max();
    const auto huge_bd = ComputeTierHitBreakdown(
        {.device = huge, .cpu_local = huge, .cpu_share = huge, .disk = huge},
        huge, /*block_size=*/16, RoutingStrategy::kDevice);
    EXPECT_EQ(huge_bd.device_blocks, huge / 16 + 1);
    EXPECT_EQ(huge_bd.recompute_blocks, 0);
}

TEST(CostModelTest, LocalHbmHitBeatsRecomputeAndIncludesBaseFloor) {
    CostModel model;
    std::map<std::string, CacheHitResult> hits{
        {"worker-hbm", MakeSingleRankHit(1024, 1024, 1024, 1024)},
        {"worker-cold", MakeSingleRankHit(0, 0, 0, 0)},
    };
    const auto out =
        model.SelectBest(hits, /*total_tokens=*/1024, /*block_size=*/16, {});
    ASSERT_TRUE(out.has_candidate);
    EXPECT_EQ(out.best_instance, "worker-hbm");
    EXPECT_EQ(out.strategy, RoutingStrategy::kDevice);
    // 100% cache hit still pays prefill_base_ms (1-token forward/logit floor).
    EXPECT_DOUBLE_EQ(out.t_prefill_ms, model.DefaultConfig().prefill_base_ms);
    EXPECT_DOUBLE_EQ(out.estimated_ttft_ms,
                     model.DefaultConfig().prefill_base_ms);
    EXPECT_EQ(out.tier_hits.device_blocks, 64);
    EXPECT_EQ(out.tier_hits.recompute_blocks, 0);
    ASSERT_EQ(out.candidates.size(), 2u);
    EXPECT_GT(out.candidates[1].estimated_ttft_ms, 40.0);
}

TEST(CostModelTest, IdleRemoteOrDramWorkerBeatsHeavilyQueuedHbmWorker) {
    CostModel model;
    std::map<std::string, CacheHitResult> hits{
        {"worker-hot-busy", MakeSingleRankHit(1024, 1024, 1024, 1024)},
        {"worker-dram-idle", MakeSingleRankHit(0, 0, 1024, 1024)},
    };
    std::vector<WorkerLoadHint> hints{
        {.instance_id = "worker-hot-busy",
         .dp_rank = -1,
         .queued_tokens = 4096,
         .running_tokens = 1024,
         .inflight_requests = 8,
         .kv_cache_usage = 0.95},
        {.instance_id = "worker-dram-idle",
         .dp_rank = -1,
         .queued_tokens = 0,
         .running_tokens = 0,
         .inflight_requests = 0,
         .kv_cache_usage = 0.1},
    };
    const auto out =
        model.SelectBest(hits, /*total_tokens=*/1024, /*block_size=*/16, hints);
    ASSERT_TRUE(out.has_candidate);
    EXPECT_EQ(out.best_instance, "worker-dram-idle");
    EXPECT_EQ(out.strategy, RoutingStrategy::kCpuShare);
    EXPECT_GT(out.t_transfer_ms, 0.0);
    EXPECT_DOUBLE_EQ(out.t_queue_ms, 0.0);
    EXPECT_DOUBLE_EQ(out.t_prefill_ms, model.DefaultConfig().prefill_base_ms);
    ASSERT_EQ(out.candidates.size(), 2u);
    EXPECT_EQ(out.candidates[1].instance_id, "worker-hot-busy");
    EXPECT_GT(out.candidates[1].t_queue_ms, out.estimated_ttft_ms);
}

TEST(CostModelTest, PerDpRankLoadHintsRouteToIdleRank) {
    CostModel model;
    CacheHitResult hit;
    hit.device = 512;
    hit.cpu_local = 512;
    hit.cpu_share = 512;
    hit.disk = 512;
    hit.longest_match_tokens = 512;
    hit.dp = {{0, 512}, {1, 512}};
    hit.rank_matches = {
        {0, {.device = 512, .cpu_local = 512, .cpu_share = 512, .disk = 512}},
        {1, {.device = 512, .cpu_local = 512, .cpu_share = 512, .disk = 512}},
    };

    // Rank 0 is heavily queued; rank 1 is idle.
    std::vector<WorkerLoadHint> hints{
        {.instance_id = "dp-worker", .dp_rank = 0, .queued_tokens = 5000},
        {.instance_id = "dp-worker", .dp_rank = 1, .queued_tokens = 0},
    };
    const auto out =
        model.SelectBest({{"dp-worker", hit}}, /*total_tokens=*/512, 16, hints);
    ASSERT_TRUE(out.has_candidate);
    EXPECT_EQ(out.best_instance, "dp-worker");
    EXPECT_EQ(out.best_dp_rank, 1);
    EXPECT_DOUBLE_EQ(out.t_queue_ms, 0.0);
}

TEST(CostModelTest, RecomputeBeatsCongestedSsdLoadAndPartialHbmKeepsHead) {
    CostModelConfig cfg;
    cfg.disk_bw_gbps = 0.2;
    CostModel model(cfg);

    // Pure congested SSD -> full recompute wins.
    const auto ssd_only = model.SelectBest(
        {{"worker-ssd", MakeSingleRankHit(0, 0, 0, 1024)}}, 1024, 16, {});
    ASSERT_TRUE(ssd_only.has_candidate);
    EXPECT_EQ(ssd_only.strategy, RoutingStrategy::kRecompute);
    EXPECT_EQ(ssd_only.tier_hits.matched_tokens, 0);
    EXPECT_DOUBLE_EQ(ssd_only.t_load_ms, 0.0);

    // 512 HBM head + 512 congested SSD tail -> keep HBM head, skip SSD tail.
    const auto mixed = model.SelectBest(
        {{"worker-mixed", MakeSingleRankHit(512, 512, 512, 1024)}}, 1024, 16,
        {});
    ASSERT_TRUE(mixed.has_candidate);
    EXPECT_EQ(mixed.strategy, RoutingStrategy::kDevice);
    EXPECT_EQ(mixed.tier_hits.device_tokens, 512);
    EXPECT_EQ(mixed.tier_hits.disk_tokens, 0);
    EXPECT_EQ(mixed.tier_hits.recompute_tokens, 512);
    EXPECT_LT(mixed.estimated_ttft_ms, mixed.candidates[0].recompute_ttft_ms);
}

TEST(CostModelTest, QuadraticAttentionAndOverlappedPipelineMode) {
    CostModelConfig cfg;
    cfg.prefill_base_ms = 2.0;
    cfg.prefill_alpha_ms_per_token = 0.04;
    cfg.prefill_beta_ms_per_token_sq = 2.0e-6;
    CostModel model(cfg);

    // 1000 cached + 1000 uncached = 2000 total:
    // T_prefill = 2 + 0.04*1000 + 2e-6*1000*2000 = 46 ms.
    const auto plan = CostModel::EvaluateRank(
        "w0", 0,
        {.device = 1000, .cpu_local = 1000, .cpu_share = 1000, .disk = 1000},
        /*total_tokens=*/2000, /*block_size=*/16, {.instance_id = "w0"}, cfg);
    EXPECT_NEAR(plan.t_prefill_ms, 46.0, 1e-9);

    std::map<std::string, CacheHitResult> hits{
        {"worker-0", MakeSingleRankHit(0, 0, 1024, 1024)},
    };
    const auto additive = model.SelectBest(hits, 2048, 16, {}, nullptr, "",
                                           /*overlap_override=*/false);
    const auto overlapped = model.SelectBest(hits, 2048, 16, {}, nullptr, "",
                                             /*overlap_override=*/true);
    EXPECT_NEAR(additive.estimated_ttft_ms,
                additive.t_queue_ms + additive.t_prefill_ms +
                    additive.t_load_ms + additive.t_transfer_ms,
                1e-9);
    EXPECT_NEAR(overlapped.estimated_ttft_ms,
                overlapped.t_queue_ms +
                    std::max(overlapped.t_prefill_ms,
                             overlapped.t_load_ms + overlapped.t_transfer_ms),
                1e-9);
    EXPECT_LT(overlapped.estimated_ttft_ms, additive.estimated_ttft_ms);
}

TEST(CostModelTest, ThreeSignalTopKPruningRetainsBothHbmAndIdleWorkers) {
    CostModelConfig cfg;
    cfg.top_k = 6;
    cfg.disk_bw_gbps = 0.2;
    CostModel model(cfg);

    // 60 workers have long SSD prefix (1024 tokens) and medium queues;
    // 1 worker has high HBM prefix (896 tokens) and light queue (best overall);
    // 1 worker has 0 cache hit and 0 queue.
    std::map<std::string, CacheHitResult> hits;
    std::vector<WorkerLoadHint> hints;
    for (int i = 0; i < 60; ++i) {
        const std::string id = "ssd-" + std::to_string(i);
        hits[id] = MakeSingleRankHit(0, 0, 0, 1024);
        hints.push_back(
            {.instance_id = id, .dp_rank = -1, .queued_tokens = 2000 + i * 10});
    }
    hits["hbm-gem"] = MakeSingleRankHit(896, 896, 896, 896);
    hints.push_back(
        {.instance_id = "hbm-gem", .dp_rank = -1, .queued_tokens = 100});
    hits["idle-cold"] = MakeSingleRankHit(0, 0, 0, 0);
    hints.push_back(
        {.instance_id = "idle-cold", .dp_rank = -1, .queued_tokens = 0});

    const auto out = model.SelectBest(hits, 1024, 16, hints);
    ASSERT_TRUE(out.has_candidate);
    EXPECT_EQ(out.total_candidates, 62);
    EXPECT_EQ(out.evaluated_candidates, 6);
    EXPECT_EQ(out.best_instance, "hbm-gem");
    EXPECT_EQ(out.strategy, RoutingStrategy::kDevice);
}

TEST(CostModelTest, EdgeCasesEmptyCandidatesAndZeroTokens) {
    CostModel model;
    const auto empty = model.SelectBest({}, 128, 16, {});
    EXPECT_FALSE(empty.has_candidate);
    EXPECT_TRUE(empty.best_instance.empty());

    std::map<std::string, CacheHitResult> hits{
        {"w0", MakeSingleRankHit(0, 0, 0, 0)},
        {"w1", MakeSingleRankHit(0, 0, 0, 0)},
    };
    std::vector<WorkerLoadHint> hints{
        {.instance_id = "w0", .queued_tokens = 500},
        {.instance_id = "w1", .queued_tokens = 10},
    };
    const auto zero_tok = model.SelectBest(hits, /*total_tokens=*/0, 16, hints);
    ASSERT_TRUE(zero_tok.has_candidate);
    EXPECT_EQ(zero_tok.best_instance, "w1");
    EXPECT_DOUBLE_EQ(zero_tok.t_prefill_ms, 0.0);
}

// ---------------------------------------------------------------------------
// 2. Online EWMA calibrator: scoping, decay, pollution defense, concurrency
// ---------------------------------------------------------------------------

TEST(OnlineCalibratorTest, ModelIsolationAndExponentialTimeDecay) {
    double fake_now = 1000.0;
    CostModelConfig cfg;
    cfg.disk_bw_gbps = 8.0;
    cfg.ewma_alpha = 0.5;
    cfg.decay_half_life_sec = 60.0;

    CostModel model(cfg);
    OnlineCalibrator calibrator(cfg, [&]() { return fake_now; });

    std::map<std::string, CacheHitResult> hits{
        {"worker-ssd", MakeSingleRankHit(0, 0, 0, 1024)},
    };

    // Before congestion: SSD wins for both model-a and model-b.
    EXPECT_EQ(
        model.SelectBest(hits, 1024, 16, {}, &calibrator, "model-a").strategy,
        RoutingStrategy::kDisk);
    EXPECT_EQ(
        model.SelectBest(hits, 1024, 16, {}, &calibrator, "model-b").strategy,
        RoutingStrategy::kDisk);

    // Inject SSD congestion scoped to (model-a, worker-ssd).
    CostFeedback fb;
    fb.model = "model-a";
    fb.instance_id = "worker-ssd";
    fb.tier = "disk";
    fb.load_ms = 600.0;
    fb.load_bytes = 1024LL * 131072LL;
    for (int i = 0; i < 6; ++i) {
        EXPECT_EQ(calibrator.RecordFeedback(fb), "");
    }

    // model-a flips to recompute; model-b is completely isolated!
    EXPECT_EQ(
        model.SelectBest(hits, 1024, 16, {}, &calibrator, "model-a").strategy,
        RoutingStrategy::kRecompute);
    EXPECT_EQ(
        model.SelectBest(hits, 1024, 16, {}, &calibrator, "model-b").strategy,
        RoutingStrategy::kDisk);

    // Advance clock by 10 half-lives (600s) with zero sleep: degraded worker
    // decays back toward prior and automatically recovers to disk reuse!
    fake_now += 600.0;
    const auto recovered =
        model.SelectBest(hits, 1024, 16, {}, &calibrator, "model-a");
    EXPECT_EQ(recovered.strategy, RoutingStrategy::kDisk);
}

TEST(OnlineCalibratorTest, PollutionDefenseAndStrictValidation) {
    OnlineCalibrator calibrator;
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();

    // Empty, NaN, Inf, negative, zero, and subnormal tiny latency (< 0.01 ms).
    EXPECT_FALSE(calibrator.RecordFeedback({}).empty());
    EXPECT_FALSE(
        calibrator.RecordFeedback({.prefill_ms = nan, .prefill_tokens = 100})
            .empty());
    EXPECT_FALSE(
        calibrator.RecordFeedback({.prefill_ms = inf, .prefill_tokens = 100})
            .empty());
    EXPECT_FALSE(
        calibrator.RecordFeedback({.prefill_ms = 5e-324, .prefill_tokens = 100})
            .empty());
    EXPECT_FALSE(
        calibrator
            .RecordFeedback(
                {.tier = "disk", .load_ms = 0.005, .load_bytes = 1048576})
            .empty());
    EXPECT_FALSE(
        calibrator
            .RecordFeedback({.transfer_ms = 1e-6, .transfer_bytes = 1048576})
            .empty());
    // Oversized identifiers (> 256 chars) rejected.
    EXPECT_FALSE(calibrator
                     .RecordFeedback({.instance_id = std::string(300, 'a'),
                                      .prefill_ms = 10.0,
                                      .prefill_tokens = 100})
                     .empty());
    EXPECT_FALSE(calibrator
                     .RecordFeedback({.model = std::string(300, 'm'),
                                      .prefill_ms = 10.0,
                                      .prefill_tokens = 100})
                     .empty());
    // Subnormal / tiny queue_ms (< 0.01 ms) and huge kv_bytes_per_token
    // (> 1e12, preventing double * tokens -> Inf/NaN) rejected cleanly.
    EXPECT_FALSE(
        calibrator.RecordFeedback({.queue_ms = 5e-324, .queued_tokens = 100})
            .empty());
    EXPECT_FALSE(
        calibrator.RecordFeedback({.queue_ms = 0.005, .queued_tokens = 100})
            .empty());
    EXPECT_FALSE(calibrator
                     .RecordFeedback({.tier = "disk",
                                      .kv_bytes_per_token = 1e308,
                                      .load_ms = 10.0,
                                      .load_tokens = 1024})
                     .empty());
    EXPECT_EQ(calibrator.Snapshot().total_samples, 0u);
}

TEST(OnlineCalibratorTest, CaptureViewMergesModelAndInstanceRatesPerComponent) {
    CostModelConfig cfg;
    cfg.ewma_alpha = 1.0;
    cfg.disk_bw_gbps = 8.0;
    OnlineCalibrator calibrator(cfg);

    // 1) Model-agnostic hardware observation: worker-4 has slow SSD (~0.27
    // GB/s).
    ASSERT_EQ(calibrator.RecordFeedback({.model = "",
                                         .instance_id = "worker-4",
                                         .tier = "disk",
                                         .load_ms = 500.0,
                                         .load_bytes = 1024LL * 131072LL}),
              "");
    // 2) Model-specific compute observation: model-a prefill on worker-4 only.
    ASSERT_EQ(calibrator.RecordFeedback({.model = "model-a",
                                         .instance_id = "worker-4",
                                         .prefill_ms = 80.0,
                                         .prefill_tokens = 1000}),
              "");

    // CaptureView("model-a") must preserve BOTH the model-agnostic slow disk
    // bandwidth AND the model-specific prefill alpha!
    const auto eff = calibrator.EffectiveConfig(cfg, "model-a", "worker-4");
    EXPECT_LT(eff.disk_bw_gbps, 0.5);
    EXPECT_GT(eff.prefill_alpha_ms_per_token, 0.06);
}

TEST(CostModelTest, OverlapModeGuardsExtremeInputsAgainstNonFiniteCosts) {
    CostModelConfig cfg;
    cfg.overlap_io_and_prefill = true;
    cfg.kv_bytes_per_token = 1e12;
    cfg.disk_bw_gbps = 0.01;
    const auto plan = CostModel::EvaluateRank(
        "w0", 0, {.device = 0, .cpu_local = 0, .cpu_share = 0, .disk = 1000000},
        /*total_tokens=*/2000000, /*block_size=*/16,
        {.instance_id = "w0", .queued_tokens = 1000000000}, cfg);
    EXPECT_TRUE(std::isfinite(plan.estimated_ttft_ms));
    EXPECT_TRUE(std::isfinite(plan.t_load_ms));
    EXPECT_TRUE(std::isfinite(plan.t_prefill_ms));
    EXPECT_TRUE(std::isfinite(plan.t_queue_ms));
}

TEST(OnlineCalibratorTest, KvBytesPerTokenOverrideAndLruBoundedMemory) {
    CostModelConfig cfg;
    cfg.ewma_alpha = 1.0;
    cfg.max_tracked_instances = 4;
    OnlineCalibrator calibrator(cfg);

    // 256 tokens * 262144 bytes/tok = 67,108,864 bytes in 11 ms (base 1 ms ->
    // 10 ms net) => ~6.71 GB/s.
    CostFeedback fb;
    fb.model = "m-big";
    fb.instance_id = "w0";
    fb.kv_bytes_per_token = 262144.0;
    fb.transfer_ms = 11.0;
    fb.transfer_tokens = 256;
    ASSERT_EQ(calibrator.RecordFeedback(fb), "");
    const auto eff = calibrator.EffectiveConfig(cfg, "m-big", "w0");
    EXPECT_NEAR(eff.cpu_share_bw_gbps, 6.7108864, 1e-3);

    // LRU cap enforcement.
    for (int i = 0; i < 10; ++i) {
        CostFeedback item;
        item.model = "m";
        item.instance_id = "inst-" + std::to_string(i);
        item.prefill_ms = 10.0;
        item.prefill_tokens = 256;
        ASSERT_EQ(calibrator.RecordFeedback(item), "");
    }
    EXPECT_EQ(calibrator.Snapshot().scoped_rates.size(), 4u);
}

TEST(OnlineCalibratorTest, ConcurrentReadsAndFeedbackAreThreadSafe) {
    CostModel model;
    OnlineCalibrator calibrator;
    std::map<std::string, CacheHitResult> hits{
        {"w0", MakeSingleRankHit(256, 512, 768, 1024)},
        {"w1", MakeSingleRankHit(0, 0, 512, 1024)},
    };

    std::atomic<bool> failed{false};
    std::vector<std::thread> threads;
    for (int w = 0; w < 4; ++w) {
        threads.emplace_back([&, w] {
            for (int i = 0; i < 200; ++i) {
                CostFeedback fb;
                fb.model = "m0";
                fb.instance_id = (i % 2 == 0) ? "w0" : "w1";
                fb.tier = "disk";
                fb.load_ms = 20.0 + static_cast<double>((w + i) % 50);
                fb.load_tokens = 256;
                fb.transfer_ms = 10.0 + static_cast<double>(i % 10);
                fb.transfer_tokens = 256;
                fb.prefill_ms = 15.0;
                fb.prefill_tokens = 256;
                fb.queue_ms = 5.0;
                fb.queued_tokens = 128;
                if (!calibrator.RecordFeedback(fb).empty()) {
                    failed.store(true);
                }
            }
        });
    }
    for (int r = 0; r < 4; ++r) {
        threads.emplace_back([&] {
            for (int i = 0; i < 200; ++i) {
                const auto res =
                    model.SelectBest(hits, 1024, 16, {}, &calibrator, "m0");
                if (!res.has_candidate ||
                    !std::isfinite(res.estimated_ttft_ms)) {
                    failed.store(true);
                }
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_FALSE(failed.load());
    EXPECT_EQ(calibrator.Snapshot().total_samples, 800u);
}

TEST(OnlineCalibratorTest, ClearInstanceMultiModelIsolation) {
    OnlineCalibrator calibrator;
    ASSERT_EQ(calibrator.RecordFeedback({.model = "",
                                         .instance_id = "multi-worker",
                                         .tier = "disk",
                                         .load_ms = 500.0,
                                         .load_bytes = 67108864}),
              "");
    ASSERT_EQ(calibrator.RecordFeedback({.model = "model-a",
                                         .instance_id = "multi-worker",
                                         .prefill_ms = 30.0,
                                         .prefill_tokens = 512}),
              "");
    ASSERT_EQ(calibrator.RecordFeedback({.model = "model-b",
                                         .instance_id = "multi-worker",
                                         .prefill_ms = 40.0,
                                         .prefill_tokens = 512}),
              "");
    EXPECT_EQ(calibrator.Snapshot().scoped_rates.size(), 3u);

    // Clearing model-a with clear_instance_wide=false removes only
    // ("model-a", "multi-worker"), preserving ("", "multi-worker") and
    // ("model-b", "multi-worker").
    calibrator.ClearInstance("multi-worker", "model-a",
                             /*clear_instance_wide=*/false);
    EXPECT_EQ(calibrator.Snapshot().scoped_rates.size(), 2u);

    // Clearing the final model with clear_instance_wide=true also clears
    // ("", "multi-worker").
    calibrator.ClearInstance("multi-worker", "model-b",
                             /*clear_instance_wide=*/true);
    EXPECT_TRUE(calibrator.Snapshot().scoped_rates.empty());
}

// ---------------------------------------------------------------------------
// 3. Config validation & wire serialization (struct_pack) tests
// ---------------------------------------------------------------------------

TEST(CostModelTest, ConfigAndLoadHintValidation) {
    CostModelConfig valid;
    EXPECT_EQ(ValidateCostModelConfig(valid), "");

    CostModelConfig bad_bw = valid;
    bad_bw.disk_bw_gbps = -1.0;
    EXPECT_FALSE(ValidateCostModelConfig(bad_bw).empty());

    CostModelConfig bad_alpha = valid;
    bad_alpha.ewma_alpha = 0.0;
    EXPECT_FALSE(ValidateCostModelConfig(bad_alpha).empty());

    CostModelConfig bad_kv = valid;
    bad_kv.kv_bytes_per_token = 1e13;
    EXPECT_FALSE(ValidateCostModelConfig(bad_kv).empty());

    EXPECT_EQ(ValidateWorkerLoadHint({.instance_id = "w0", .dp_rank = 0}), "");
    EXPECT_FALSE(ValidateWorkerLoadHint({.instance_id = ""}).empty());
    EXPECT_FALSE(
        ValidateWorkerLoadHint({.instance_id = "w0", .queued_tokens = -1})
            .empty());
    EXPECT_FALSE(
        ValidateWorkerLoadHint({.instance_id = "w0", .kv_cache_usage = 1.5})
            .empty());
}

TEST(CostRoutingWireTest, StructPackRoundtrip) {
    WorkerLoadHint hint{
        .instance_id = "w0",
        .dp_rank = 1,
        .queued_tokens = 128,
        .running_tokens = 64,
        .inflight_requests = 2,
        .kv_cache_usage = 0.5,
        .tier_bandwidth_gbps = TierBandwidthOverride{.cpu_local_gbps = 20.0,
                                                     .cpu_share_gbps = 10.0,
                                                     .disk_gbps = 2.5},
    };
    {
        auto buf = struct_pack::serialize(hint);
        auto decoded = struct_pack::deserialize<WorkerLoadHint>(buf);
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(*decoded, hint);
    }

    CostFeedback fb;
    fb.model = "m1";
    fb.instance_id = "w0";
    fb.tier = "disk";
    fb.kv_bytes_per_token = 65536.0;
    fb.load_ms = 42.5;
    fb.load_bytes = 1048576;
    {
        auto buf = struct_pack::serialize(fb);
        auto decoded = struct_pack::deserialize<CostFeedback>(buf);
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(*decoded, fb);
    }

    OnlineCalibrator calibrator;
    ASSERT_EQ(calibrator.RecordFeedback(fb), "");
    const CostProfileSnapshot snap = calibrator.Snapshot();
    {
        auto buf = struct_pack::serialize(snap);
        auto decoded = struct_pack::deserialize<CostProfileSnapshot>(buf);
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(*decoded, snap);
    }
}

}  // namespace
}  // namespace mooncake::conductor::routing
