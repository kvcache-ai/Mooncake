#include "conductor/routing/cost_model.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "conductor/routing/online_calibrator.h"

namespace mooncake::conductor::routing {

namespace {

constexpr double kMaxFiniteCostMs = 1e12;

double ClampFiniteCost(double value) {
    if (!std::isfinite(value)) {
        return kMaxFiniteCostMs;
    }
    return std::clamp(value, 0.0, kMaxFiniteCostMs);
}

bool IsFiniteNonNeg(double value) {
    return std::isfinite(value) && value >= 0.0;
}

bool IsFinitePos(double value) { return std::isfinite(value) && value > 0.0; }

// Overflow-safe ceiling division for positive block_size.
int64_t CeilBlocks(int64_t tokens, int64_t block_size) {
    if (tokens <= 0 || block_size <= 0) {
        return 0;
    }
    return tokens / block_size + (tokens % block_size != 0 ? 1 : 0);
}

double EstimateQueueMs(const WorkerLoadHint& hint,
                       const CostModelConfig& config) {
    const double queue_tokens_ms =
        config.queue_ms_per_token * static_cast<double>(hint.queued_tokens) +
        config.running_ms_per_token * static_cast<double>(hint.running_tokens) +
        config.inflight_request_ms *
            static_cast<double>(hint.inflight_requests);

    double pressure_ms = 0.0;
    if (hint.kv_cache_usage > config.kv_pressure_threshold) {
        const double denom = 1.0 - config.kv_pressure_threshold;
        if (denom > 0.0) {
            const double normalized = std::clamp(
                (hint.kv_cache_usage - config.kv_pressure_threshold) / denom,
                0.0, 1.0);
            pressure_ms =
                config.kv_pressure_penalty_ms * normalized * normalized;
        }
    }
    return ClampFiniteCost(queue_tokens_ms + pressure_ms);
}

// Prefill compute latency:
//   - empty prompt (total_tokens == 0): 0 ms
//   - 100% cache hit (recompute_tokens == 0, total_tokens > 0): prefill_base_ms
//     (minimum forward-pass / first-token logit floor, never 0 ms)
//   - partial / full miss: base_ms + alpha * U + beta * U * (M + U)
double EstimatePrefillMs(int64_t matched_tokens, int64_t recompute_tokens,
                         int64_t total_tokens, const CostModelConfig& config) {
    if (total_tokens <= 0) {
        return 0.0;
    }
    if (recompute_tokens <= 0) {
        return ClampFiniteCost(config.prefill_base_ms);
    }
    const double u = static_cast<double>(recompute_tokens);
    const double total = static_cast<double>(matched_tokens + recompute_tokens);
    return ClampFiniteCost(config.prefill_base_ms +
                           config.prefill_alpha_ms_per_token * u +
                           config.prefill_beta_ms_per_token_sq * u * total);
}

// Converts token count to data-path transfer/load time in milliseconds.
// bw_gbps is in GB/s (1e9 bytes/s = 1e6 bytes/ms). Uses scaled ordering to
// avoid intermediate double overflow before clamping.
double TierIoMs(int64_t tokens, double bytes_per_token, double bw_gbps,
                double base_ms) {
    if (tokens <= 0) {
        return 0.0;
    }
    const double io_ms =
        (static_cast<double>(tokens) / bw_gbps) * (bytes_per_token / 1e6);
    return ClampFiniteCost(base_ms + io_ms);
}

// Exact strict weak ordering for plans (no epsilon tolerance inside
// std::sort / std::nth_element):
//   1) smaller estimated_ttft_ms
//   2) larger matched_tokens (prefer cache reuse on exact cost tie)
//   3) smaller strategy enum (prefer closer/simpler tier)
//   4) lexicographically smaller instance_id, then smaller dp_rank
bool PlanBetter(const CandidatePlan& a, const CandidatePlan& b) {
    if (a.estimated_ttft_ms != b.estimated_ttft_ms) {
        return a.estimated_ttft_ms < b.estimated_ttft_ms;
    }
    if (a.tier_hits.matched_tokens != b.tier_hits.matched_tokens) {
        return a.tier_hits.matched_tokens > b.tier_hits.matched_tokens;
    }
    if (a.strategy != b.strategy) {
        return static_cast<int32_t>(a.strategy) <
               static_cast<int32_t>(b.strategy);
    }
    if (a.instance_id != b.instance_id) {
        return a.instance_id < b.instance_id;
    }
    return a.dp_rank < b.dp_rank;
}

CostModelConfig ApplyHintOverrides(const CostModelConfig& config,
                                   const WorkerLoadHint& hint) {
    if (!hint.tier_bandwidth_gbps.has_value()) {
        return config;
    }
    CostModelConfig effective = config;
    const auto& bw = *hint.tier_bandwidth_gbps;
    if (bw.cpu_local_gbps.has_value()) {
        effective.cpu_local_bw_gbps = *bw.cpu_local_gbps;
    }
    if (bw.cpu_share_gbps.has_value()) {
        effective.cpu_share_bw_gbps = *bw.cpu_share_gbps;
    }
    if (bw.disk_gbps.has_value()) {
        effective.disk_bw_gbps = *bw.disk_gbps;
    }
    return effective;
}

CandidatePlan EvaluateStrategy(const std::string& instance_id, int64_t dp_rank,
                               const prefixindex::RankCacheHitResult& hits,
                               int64_t total_tokens, int64_t block_size,
                               RoutingStrategy strategy, double t_queue_ms,
                               const CostModelConfig& config) {
    CandidatePlan plan;
    plan.instance_id = instance_id;
    plan.dp_rank = dp_rank;
    plan.strategy = strategy;
    plan.tier_hits =
        ComputeTierHitBreakdown(hits, total_tokens, block_size, strategy);
    plan.t_queue_ms = t_queue_ms;
    plan.t_prefill_ms = EstimatePrefillMs(plan.tier_hits.matched_tokens,
                                          plan.tier_hits.recompute_tokens,
                                          total_tokens, config);
    plan.t_load_ms = ClampFiniteCost(
        TierIoMs(plan.tier_hits.cpu_local_tokens, config.kv_bytes_per_token,
                 config.cpu_local_bw_gbps, config.cpu_local_base_ms) +
        TierIoMs(plan.tier_hits.disk_tokens, config.kv_bytes_per_token,
                 config.disk_bw_gbps, config.disk_base_ms));
    plan.t_transfer_ms =
        TierIoMs(plan.tier_hits.cpu_share_tokens, config.kv_bytes_per_token,
                 config.cpu_share_bw_gbps, config.cpu_share_base_ms);

    const double io_ms = ClampFiniteCost(plan.t_load_ms + plan.t_transfer_ms);
    if (config.overlap_io_and_prefill) {
        plan.estimated_ttft_ms = ClampFiniteCost(
            plan.t_queue_ms + std::max(plan.t_prefill_ms, io_ms));
    } else {
        plan.estimated_ttft_ms =
            ClampFiniteCost(plan.t_queue_ms + plan.t_prefill_ms + io_ms);
    }
    return plan;
}

struct HintKey {
    std::string_view instance_id;
    int32_t dp_rank = -1;
    bool operator==(const HintKey&) const = default;
};

struct HintKeyHash {
    size_t operator()(const HintKey& key) const noexcept {
        const size_t h1 = std::hash<std::string_view>{}(key.instance_id);
        const size_t h2 = std::hash<int32_t>{}(key.dp_rank);
        return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
    }
};

struct PruningEntry {
    const std::string* instance_id = nullptr;
    const prefixindex::CacheHitResult* hit = nullptr;
    CostModelConfig effective_config;
    int64_t device_matched = 0;
    int64_t cpu_local_matched = 0;
    int64_t cpu_share_matched = 0;
    int64_t longest_matched = 0;
    double min_queue_score = 0.0;
};

}  // namespace

std::string ValidateCostModelConfig(const CostModelConfig& config) {
    if (!IsFinitePos(config.kv_bytes_per_token) ||
        config.kv_bytes_per_token > OnlineCalibrator::kMaxKvBytesPerToken) {
        return "kv_bytes_per_token must be finite and in (0, 1e12]";
    }
    if (!IsFiniteNonNeg(config.prefill_base_ms) ||
        !IsFiniteNonNeg(config.prefill_alpha_ms_per_token) ||
        !IsFiniteNonNeg(config.prefill_beta_ms_per_token_sq)) {
        return "prefill cost coefficients must be finite and non-negative";
    }
    if (!IsFinitePos(config.cpu_local_bw_gbps) ||
        !IsFinitePos(config.cpu_share_bw_gbps) ||
        !IsFinitePos(config.disk_bw_gbps)) {
        return "tier bandwidths must be finite and positive";
    }
    if (!IsFiniteNonNeg(config.cpu_local_base_ms) ||
        !IsFiniteNonNeg(config.cpu_share_base_ms) ||
        !IsFiniteNonNeg(config.disk_base_ms)) {
        return "tier base latencies must be finite and non-negative";
    }
    if (!IsFiniteNonNeg(config.queue_ms_per_token) ||
        !IsFiniteNonNeg(config.running_ms_per_token) ||
        !IsFiniteNonNeg(config.inflight_request_ms)) {
        return "queue coefficients must be finite and non-negative";
    }
    if (!std::isfinite(config.kv_pressure_threshold) ||
        config.kv_pressure_threshold < 0.0 ||
        config.kv_pressure_threshold >= 1.0) {
        return "kv_pressure_threshold must be in [0.0, 1.0)";
    }
    if (!IsFiniteNonNeg(config.kv_pressure_penalty_ms)) {
        return "kv_pressure_penalty_ms must be finite and non-negative";
    }
    if (config.top_k < 0) {
        return "top_k must be non-negative";
    }
    if (!std::isfinite(config.ewma_alpha) || config.ewma_alpha <= 0.0 ||
        config.ewma_alpha > 1.0) {
        return "ewma_alpha must be in (0.0, 1.0]";
    }
    if (!IsFiniteNonNeg(config.decay_half_life_sec)) {
        return "decay_half_life_sec must be finite and non-negative";
    }
    if (config.max_tracked_instances <= 0) {
        return "max_tracked_instances must be positive";
    }
    return "";
}

std::string ValidateWorkerLoadHint(const WorkerLoadHint& hint) {
    if (hint.instance_id.empty()) {
        return "load_hint instance_id is required";
    }
    if (hint.instance_id.size() > OnlineCalibrator::kMaxIdentifierLength) {
        return "load_hint instance_id exceeds maximum length";
    }
    if (hint.dp_rank < -1) {
        return "dp_rank must be -1 (instance-wide) or non-negative";
    }
    if (hint.queued_tokens < 0) {
        return "queued_tokens must be non-negative";
    }
    if (hint.running_tokens < 0) {
        return "running_tokens must be non-negative";
    }
    if (hint.inflight_requests < 0) {
        return "inflight_requests must be non-negative";
    }
    if (!std::isfinite(hint.kv_cache_usage) || hint.kv_cache_usage < 0.0 ||
        hint.kv_cache_usage > 1.0) {
        return "kv_cache_usage must be finite and in [0.0, 1.0]";
    }
    if (hint.tier_bandwidth_gbps.has_value()) {
        const auto& bw = *hint.tier_bandwidth_gbps;
        if (bw.cpu_local_gbps.has_value() && !IsFinitePos(*bw.cpu_local_gbps)) {
            return "tier_bandwidth_gbps.cpu_local must be finite and positive";
        }
        if (bw.cpu_share_gbps.has_value() && !IsFinitePos(*bw.cpu_share_gbps)) {
            return "tier_bandwidth_gbps.cpu_share must be finite and positive";
        }
        if (bw.disk_gbps.has_value() && !IsFinitePos(*bw.disk_gbps)) {
            return "tier_bandwidth_gbps.disk must be finite and positive";
        }
    }
    return "";
}

std::string ValidateWorkerLoadHints(const std::vector<WorkerLoadHint>& hints) {
    std::unordered_set<HintKey, HintKeyHash> seen;
    seen.reserve(hints.size());
    for (const auto& hint : hints) {
        if (std::string err = ValidateWorkerLoadHint(hint); !err.empty()) {
            return err;
        }
        HintKey key{.instance_id = hint.instance_id, .dp_rank = hint.dp_rank};
        if (!seen.insert(key).second) {
            return "duplicate load_hint for instance_id=" + hint.instance_id +
                   " dp_rank=" + std::to_string(hint.dp_rank);
        }
    }
    return "";
}

TierHitBreakdown ComputeTierHitBreakdown(
    const prefixindex::RankCacheHitResult& cumulative_hits,
    int64_t total_tokens, int64_t block_size, RoutingStrategy strategy) {
    const int64_t clamped_total = std::max<int64_t>(0, total_tokens);
    const int64_t total_blocks = CeilBlocks(clamped_total, block_size);

    // Enforce monotonic cumulative bounds: 0 <= c_dev <= c_cpu <= c_share <=
    // c_disk <= total_tokens.
    int64_t c_dev =
        std::clamp<int64_t>(cumulative_hits.device, 0, clamped_total);
    int64_t c_cpu =
        std::clamp<int64_t>(cumulative_hits.cpu_local, c_dev, clamped_total);
    int64_t c_share =
        std::clamp<int64_t>(cumulative_hits.cpu_share, c_cpu, clamped_total);
    int64_t c_disk =
        std::clamp<int64_t>(cumulative_hits.disk, c_share, clamped_total);

    switch (strategy) {
        case RoutingStrategy::kRecompute:
            c_dev = c_cpu = c_share = c_disk = 0;
            break;
        case RoutingStrategy::kDevice:
            c_cpu = c_share = c_disk = c_dev;
            break;
        case RoutingStrategy::kCpuLocal:
            c_share = c_disk = c_cpu;
            break;
        case RoutingStrategy::kCpuShare:
            c_disk = c_share;
            break;
        case RoutingStrategy::kDisk:
            break;
    }

    TierHitBreakdown out;
    out.device_tokens = c_dev;
    out.cpu_local_tokens = c_cpu - c_dev;
    out.cpu_share_tokens = c_share - c_cpu;
    out.disk_tokens = c_disk - c_share;
    out.matched_tokens = c_disk;
    out.recompute_tokens = clamped_total - c_disk;

    const int64_t b_dev = CeilBlocks(c_dev, block_size);
    const int64_t b_cpu = CeilBlocks(c_cpu, block_size);
    const int64_t b_share = CeilBlocks(c_share, block_size);
    const int64_t b_disk = CeilBlocks(c_disk, block_size);

    out.device_blocks = b_dev;
    out.cpu_local_blocks = b_cpu - b_dev;
    out.cpu_share_blocks = b_share - b_cpu;
    out.disk_blocks = b_disk - b_share;
    out.matched_blocks = b_disk;
    out.recompute_blocks = std::max<int64_t>(0, total_blocks - b_disk);
    return out;
}

CostModel::CostModel(CostModelConfig default_config)
    : default_config_(std::move(default_config)) {}

CandidatePlan CostModel::EvaluateRank(
    const std::string& instance_id, int64_t dp_rank,
    const prefixindex::RankCacheHitResult& cumulative_hits,
    int64_t total_tokens, int64_t block_size, const WorkerLoadHint& load_hint,
    const CostModelConfig& config) {
    const CostModelConfig effective = ApplyHintOverrides(config, load_hint);
    const double t_queue_ms = EstimateQueueMs(load_hint, effective);
    const int64_t clamped_total = std::max<int64_t>(0, total_tokens);

    const int64_t c_dev =
        std::clamp<int64_t>(cumulative_hits.device, 0, clamped_total);
    const int64_t c_cpu =
        std::clamp<int64_t>(cumulative_hits.cpu_local, c_dev, clamped_total);
    const int64_t c_share =
        std::clamp<int64_t>(cumulative_hits.cpu_share, c_cpu, clamped_total);
    const int64_t c_disk =
        std::clamp<int64_t>(cumulative_hits.disk, c_share, clamped_total);

    // Always evaluate the full-recompute baseline first so we can both
    // compare against slow I/O tiers and expose recompute_ttft_ms.
    CandidatePlan recompute = EvaluateStrategy(
        instance_id, dp_rank, cumulative_hits, clamped_total, block_size,
        RoutingStrategy::kRecompute, t_queue_ms, effective);
    const double recompute_ttft_ms = recompute.estimated_ttft_ms;
    CandidatePlan best = recompute;

    const std::array<std::pair<RoutingStrategy, int64_t>, 4> cutoffs = {{
        {RoutingStrategy::kDevice, c_dev},
        {RoutingStrategy::kCpuLocal, c_cpu},
        {RoutingStrategy::kCpuShare, c_share},
        {RoutingStrategy::kDisk, c_disk},
    }};

    int64_t prev_matched = 0;
    for (const auto& [strategy, matched] : cutoffs) {
        if (matched <= prev_matched) {
            continue;  // Tier adds no new prefix tokens beyond prior cutoff.
        }
        prev_matched = matched;
        CandidatePlan candidate = EvaluateStrategy(
            instance_id, dp_rank, cumulative_hits, clamped_total, block_size,
            strategy, t_queue_ms, effective);
        if (PlanBetter(candidate, best)) {
            best = std::move(candidate);
        }
    }

    best.available_matched_tokens = c_disk;
    best.recompute_ttft_ms = recompute_ttft_ms;
    return best;
}

CostRoutingOutput CostModel::SelectBest(
    const std::map<std::string, prefixindex::CacheHitResult>& query_hits,
    int64_t total_tokens, int64_t block_size,
    const std::vector<WorkerLoadHint>& load_hints,
    const OnlineCalibrator* calibrator, const std::string& model,
    std::optional<bool> overlap_override, std::optional<int32_t> top_k_override,
    std::optional<double> kv_bytes_per_token_override,
    bool include_candidates) const {
    CostModelConfig request_config = default_config_;
    if (overlap_override.has_value()) {
        request_config.overlap_io_and_prefill = *overlap_override;
    }
    if (top_k_override.has_value()) {
        request_config.top_k = *top_k_override;
    }
    if (kv_bytes_per_token_override.has_value()) {
        request_config.kv_bytes_per_token = *kv_bytes_per_token_override;
    }

    CostRoutingOutput output;
    output.overlap_io_and_prefill = request_config.overlap_io_and_prefill;
    output.total_candidates = static_cast<int32_t>(query_hits.size());
    if (query_hits.empty()) {
        return output;
    }

    // Index per-(instance, dp_rank) and instance-wide (dp_rank == -1) hints.
    std::unordered_map<HintKey, const WorkerLoadHint*, HintKeyHash> hint_index;
    hint_index.reserve(load_hints.size());
    for (const auto& hint : load_hints) {
        hint_index.emplace(
            HintKey{.instance_id = hint.instance_id, .dp_rank = hint.dp_rank},
            &hint);
    }

    static const WorkerLoadHint kDefaultHint{};
    auto hint_for = [&](const std::string& instance_id,
                        int64_t dp_rank) -> const WorkerLoadHint& {
        if (dp_rank >= 0 &&
            dp_rank <=
                static_cast<int64_t>(std::numeric_limits<int32_t>::max())) {
            if (auto it =
                    hint_index.find({.instance_id = instance_id,
                                     .dp_rank = static_cast<int32_t>(dp_rank)});
                it != hint_index.end()) {
                return *it->second;
            }
        }
        if (auto it =
                hint_index.find({.instance_id = instance_id, .dp_rank = -1});
            it != hint_index.end()) {
            return *it->second;
        }
        return kDefaultHint;
    };

    // Capture ONE consistent OnlineCalibrator view per /route request so
    // pruning and full evaluation observe identical calibrated parameters.
    std::optional<CalibratorView> calibrator_view;
    if (calibrator != nullptr) {
        calibrator_view = calibrator->CaptureView(model);
    }

    std::vector<PruningEntry> all_entries;
    all_entries.reserve(query_hits.size());
    for (const auto& [instance_id, hit] : query_hits) {
        const CostModelConfig effective_config =
            calibrator_view.has_value()
                ? calibrator_view->EffectiveConfig(request_config, instance_id)
                : request_config;

        // Compute best (minimum) calibrated queue score across this instance's
        // ranks so per-rank load hints inform pruning accurately.
        double min_queue_score = std::numeric_limits<double>::infinity();
        if (hit.rank_matches.empty()) {
            min_queue_score =
                EstimateQueueMs(hint_for(instance_id, 0), effective_config);
        } else {
            for (const auto& [rank, unused_match] : hit.rank_matches) {
                (void)unused_match;
                min_queue_score =
                    std::min(min_queue_score,
                             EstimateQueueMs(hint_for(instance_id, rank),
                                             effective_config));
            }
        }

        all_entries.push_back({
            .instance_id = &instance_id,
            .hit = &hit,
            .effective_config = effective_config,
            .device_matched = hit.device,
            .cpu_local_matched = hit.cpu_local,
            .cpu_share_matched = hit.cpu_share,
            .longest_matched = hit.longest_match_tokens,
            .min_queue_score = min_queue_score,
        });
    }

    // O(N) 3-signal candidate pruning when cluster size exceeds top_k:
    //   1) HBM / local-DRAM locality (never crowded out by slow SSD workers)
    //   2) Longest multi-tier prefix hit
    //   3) Lowest calibrated queue load (retains idle queue-shift / recompute
    //      workers)
    std::vector<size_t> selected_indices;
    const size_t top_k = request_config.top_k > 0
                             ? static_cast<size_t>(request_config.top_k)
                             : all_entries.size();
    if (all_entries.size() <= top_k) {
        selected_indices.resize(all_entries.size());
        for (size_t i = 0; i < all_entries.size(); ++i) {
            selected_indices[i] = i;
        }
    } else {
        const size_t hbm_quota = top_k / 3;
        const size_t hit_quota = top_k / 3;
        const size_t load_quota = top_k - hbm_quota - hit_quota;

        std::vector<size_t> by_hbm(all_entries.size());
        std::vector<size_t> by_hit(all_entries.size());
        std::vector<size_t> by_load(all_entries.size());
        for (size_t i = 0; i < all_entries.size(); ++i) {
            by_hbm[i] = i;
            by_hit[i] = i;
            by_load[i] = i;
        }

        // Exact strict weak orderings (no epsilon tolerance).
        auto hbm_cmp = [&](size_t a, size_t b) {
            const auto& ea = all_entries[a];
            const auto& eb = all_entries[b];
            if (ea.device_matched != eb.device_matched) {
                return ea.device_matched > eb.device_matched;
            }
            if (ea.cpu_local_matched != eb.cpu_local_matched) {
                return ea.cpu_local_matched > eb.cpu_local_matched;
            }
            if (ea.cpu_share_matched != eb.cpu_share_matched) {
                return ea.cpu_share_matched > eb.cpu_share_matched;
            }
            if (ea.min_queue_score != eb.min_queue_score) {
                return ea.min_queue_score < eb.min_queue_score;
            }
            return *ea.instance_id < *eb.instance_id;
        };
        auto hit_cmp = [&](size_t a, size_t b) {
            const auto& ea = all_entries[a];
            const auto& eb = all_entries[b];
            if (ea.longest_matched != eb.longest_matched) {
                return ea.longest_matched > eb.longest_matched;
            }
            if (ea.device_matched != eb.device_matched) {
                return ea.device_matched > eb.device_matched;
            }
            if (ea.min_queue_score != eb.min_queue_score) {
                return ea.min_queue_score < eb.min_queue_score;
            }
            return *ea.instance_id < *eb.instance_id;
        };
        auto load_cmp = [&](size_t a, size_t b) {
            const auto& ea = all_entries[a];
            const auto& eb = all_entries[b];
            if (ea.min_queue_score != eb.min_queue_score) {
                return ea.min_queue_score < eb.min_queue_score;
            }
            if (ea.device_matched != eb.device_matched) {
                return ea.device_matched > eb.device_matched;
            }
            if (ea.longest_matched != eb.longest_matched) {
                return ea.longest_matched > eb.longest_matched;
            }
            return *ea.instance_id < *eb.instance_id;
        };

        std::unordered_set<size_t> chosen;
        chosen.reserve(top_k);
        if (hbm_quota > 0) {
            std::nth_element(by_hbm.begin(), by_hbm.begin() + hbm_quota,
                             by_hbm.end(), hbm_cmp);
            for (size_t i = 0; i < hbm_quota; ++i) {
                chosen.insert(by_hbm[i]);
            }
        }
        if (hit_quota > 0) {
            std::nth_element(by_hit.begin(), by_hit.begin() + hit_quota,
                             by_hit.end(), hit_cmp);
            for (size_t i = 0; i < hit_quota; ++i) {
                chosen.insert(by_hit[i]);
            }
        }
        if (load_quota > 0) {
            std::nth_element(by_load.begin(), by_load.begin() + load_quota,
                             by_load.end(), load_cmp);
            for (size_t i = 0; i < load_quota; ++i) {
                chosen.insert(by_load[i]);
            }
        }
        if (chosen.size() < top_k) {
            std::vector<size_t> remaining;
            remaining.reserve(all_entries.size() - chosen.size());
            for (size_t i = 0; i < all_entries.size(); ++i) {
                if (!chosen.contains(i)) {
                    remaining.push_back(i);
                }
            }
            const size_t need = top_k - chosen.size();
            std::nth_element(remaining.begin(), remaining.begin() + need,
                             remaining.end(), load_cmp);
            for (size_t i = 0; i < need; ++i) {
                chosen.insert(remaining[i]);
            }
        }

        selected_indices.reserve(chosen.size());
        for (size_t idx : chosen) {
            selected_indices.push_back(idx);
        }
    }

    std::vector<CandidatePlan> plans;
    plans.reserve(selected_indices.size());
    for (size_t idx : selected_indices) {
        const auto& entry = all_entries[idx];
        const std::string& instance_id = *entry.instance_id;
        const prefixindex::CacheHitResult& hit = *entry.hit;

        if (hit.rank_matches.empty()) {
            prefixindex::RankCacheHitResult fallback{
                .device = hit.device,
                .cpu_local = hit.cpu_local,
                .cpu_share = hit.cpu_share,
                .disk = hit.disk,
            };
            plans.push_back(EvaluateRank(
                instance_id, /*dp_rank=*/0, fallback, total_tokens, block_size,
                hint_for(instance_id, 0), entry.effective_config));
        } else {
            std::optional<CandidatePlan> best_rank;
            for (const auto& [rank, rank_hit] : hit.rank_matches) {
                CandidatePlan plan = EvaluateRank(
                    instance_id, rank, rank_hit, total_tokens, block_size,
                    hint_for(instance_id, rank), entry.effective_config);
                if (!best_rank.has_value() || PlanBetter(plan, *best_rank)) {
                    best_rank = std::move(plan);
                }
            }
            plans.push_back(std::move(*best_rank));
        }
    }

    std::sort(plans.begin(), plans.end(), PlanBetter);
    output.evaluated_candidates = static_cast<int32_t>(plans.size());
    if (!plans.empty()) {
        const auto& best = plans.front();
        output.has_candidate = true;
        output.best_instance = best.instance_id;
        output.best_dp_rank = best.dp_rank;
        output.strategy = best.strategy;
        output.estimated_ttft_ms = best.estimated_ttft_ms;
        output.t_queue_ms = best.t_queue_ms;
        output.t_load_ms = best.t_load_ms;
        output.t_transfer_ms = best.t_transfer_ms;
        output.t_prefill_ms = best.t_prefill_ms;
        output.tier_hits = best.tier_hits;
    }
    if (include_candidates) {
        output.candidates = std::move(plans);
    }
    return output;
}

}  // namespace mooncake::conductor::routing
