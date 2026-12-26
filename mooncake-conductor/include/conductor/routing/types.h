#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake::conductor::routing {

// Monotonic prefix-reuse strategy evaluated per (instance, dp_rank).
// Each non-recompute tier reuses the continuous prefix up to and including
// that tier, recomputing the remaining suffix tokens.
// Note: strategy is advisory; inference engines/connectors execute the actual
// load tier cutoff.
enum class RoutingStrategy : int32_t {
    kRecompute = 0,  // matched = 0 (skip cache load/transfer, full prefill)
    kDevice = 1,     // reuse device (HBM) prefix only
    kCpuLocal = 2,   // reuse device + local CPU/DRAM prefix
    kCpuShare = 3,   // reuse device + local CPU + shared/remote DRAM prefix
    kDisk = 4,       // reuse device + local CPU + shared DRAM + SSD/disk prefix
};

constexpr std::string_view RoutingStrategyName(RoutingStrategy strategy) {
    switch (strategy) {
        case RoutingStrategy::kRecompute:
            return "recompute";
        case RoutingStrategy::kDevice:
            return "device";
        case RoutingStrategy::kCpuLocal:
            return "cpu_local";
        case RoutingStrategy::kCpuShare:
            return "cpu_share";
        case RoutingStrategy::kDisk:
            return "disk";
    }
    return "unknown";
}

// Non-overlapping per-tier breakdown for a single execution plan.
// Tier names match Mooncake Conductor's index tiers (device, cpu_local,
// cpu_share, disk).
// Invariants (when total_tokens >= 0 and block_size > 0):
//   matched_tokens == device_tokens + cpu_local_tokens + cpu_share_tokens +
//                     disk_tokens
//   matched_tokens + recompute_tokens == total_tokens
//   matched_blocks == device_blocks + cpu_local_blocks + cpu_share_blocks +
//                     disk_blocks
//   matched_blocks + recompute_blocks == ceil(total_tokens / block_size)
struct TierHitBreakdown {
    int64_t device_tokens = 0;
    int64_t cpu_local_tokens = 0;
    int64_t cpu_share_tokens = 0;
    int64_t disk_tokens = 0;
    int64_t matched_tokens = 0;
    int64_t recompute_tokens = 0;

    int64_t device_blocks = 0;
    int64_t cpu_local_blocks = 0;
    int64_t cpu_share_blocks = 0;
    int64_t disk_blocks = 0;
    int64_t matched_blocks = 0;
    int64_t recompute_blocks = 0;

    bool operator==(const TierHitBreakdown&) const = default;
};

// Optional per-worker effective bandwidth overrides in GB/s (1e9 bytes/s).
struct TierBandwidthOverride {
    std::optional<double> cpu_local_gbps;
    std::optional<double> cpu_share_gbps;
    std::optional<double> disk_gbps;

    bool operator==(const TierBandwidthOverride&) const = default;
};

// Live worker telemetry supplied by stateless external routers.
// dp_rank == -1 applies as an instance-wide fallback; dp_rank >= 0 targets a
// specific DP rank within instance_id.
struct WorkerLoadHint {
    std::string instance_id;
    int32_t dp_rank = -1;
    int64_t queued_tokens = 0;
    int64_t running_tokens = 0;
    int64_t inflight_requests = 0;
    double kv_cache_usage = 0.0;  // Fraction in [0.0, 1.0].
    std::optional<TierBandwidthOverride> tier_bandwidth_gbps;

    bool operator==(const WorkerLoadHint&) const = default;
};

// Analytical time-based cost model configuration (RFC #5937 / Mooncake
// FAST'25). All latencies are in milliseconds; bandwidths are in GB/s (1e9
// bytes/s).
struct CostModelConfig {
    // KV cache footprint per token (bytes). Default 128 KiB/token (~8B-14B
    // GQA FP16).
    double kv_bytes_per_token = 131072.0;

    // Prefill compute latency:
    //   total_tokens == 0 -> 0
    //   recompute_tokens == 0 -> prefill_base_ms (1-token forward/logit floor)
    //   recompute_tokens > 0 ->
    //     prefill_base_ms + prefill_alpha_ms_per_token * U
    //                     + prefill_beta_ms_per_token_sq * U * (M + U)
    // where M = matched tokens and U = uncached (recompute) tokens.
    double prefill_base_ms = 2.0;
    double prefill_alpha_ms_per_token = 0.04;
    double prefill_beta_ms_per_token_sq = 2.0e-6;

    // Tier data-path bandwidths (GB/s) and fixed startup latencies (ms).
    double cpu_local_bw_gbps = 25.0;  // Host DRAM -> GPU HBM over PCIe
    double cpu_local_base_ms = 0.5;
    double cpu_share_bw_gbps = 12.5;  // Shared/remote DRAM over RDMA/network
    double cpu_share_base_ms = 1.0;
    double disk_bw_gbps = 3.0;  // Local/shared NVMe SSD
    double disk_base_ms = 2.0;

    // Queueing & memory-pressure model.
    double queue_ms_per_token = 0.04;
    double running_ms_per_token = 0.02;
    double inflight_request_ms = 1.0;
    double kv_pressure_threshold = 0.85;
    double kv_pressure_penalty_ms = 200.0;

    // Pipeline execution mode:
    //   false (additive): T_queue + T_prefill + T_load + T_transfer
    //   true  (overlap):  T_queue + max(T_prefill, T_load + T_transfer)
    bool overlap_io_and_prefill = false;

    // Maximum number of candidates evaluated after O(N) pruning. 0 disables
    // pruning and evaluates every candidate.
    int32_t top_k = 32;

    // Online EWMA calibrator parameters.
    double ewma_alpha = 0.3;
    // Exponential half-life (seconds) for decaying stale calibrated rates back
    // toward prior when feedback stops. 0 disables decay.
    double decay_half_life_sec = 300.0;
    // Maximum number of (model, instance_id) calibration entries kept in LRU.
    int32_t max_tracked_instances = 1024;

    bool operator==(const CostModelConfig&) const = default;
};

// Best execution plan found for one candidate instance.
struct CandidatePlan {
    std::string instance_id;
    int64_t dp_rank = 0;
    RoutingStrategy strategy = RoutingStrategy::kRecompute;
    double estimated_ttft_ms = 0.0;
    double t_queue_ms = 0.0;
    double t_load_ms = 0.0;
    double t_transfer_ms = 0.0;
    double t_prefill_ms = 0.0;
    TierHitBreakdown tier_hits;
    int64_t available_matched_tokens = 0;
    double recompute_ttft_ms = 0.0;

    bool operator==(const CandidatePlan&) const = default;
};

struct CostRoutingOutput {
    bool has_candidate = false;
    std::string best_instance;
    int64_t best_dp_rank = 0;
    RoutingStrategy strategy = RoutingStrategy::kRecompute;
    double estimated_ttft_ms = 0.0;
    double t_queue_ms = 0.0;
    double t_load_ms = 0.0;
    double t_transfer_ms = 0.0;
    double t_prefill_ms = 0.0;
    TierHitBreakdown tier_hits;
    bool overlap_io_and_prefill = false;
    int32_t evaluated_candidates = 0;
    int32_t total_candidates = 0;
    std::vector<CandidatePlan> candidates;

    bool operator==(const CostRoutingOutput&) const = default;
};

// Observed component timings reported by external routers/workers.
struct CostFeedback {
    // Optional model scope. Pairs with instance_id to isolate heterogeneous
    // models' prefill and KV profiles.
    std::string model;

    // Optional instance identifier. When non-empty, updates (model,
    // instance_id); when empty, updates global (or model-global) baseline.
    std::string instance_id;

    // Tier associated with load_ms ("cpu_local" or "disk"). Optional when
    // load_ms is omitted.
    std::string tier;

    // Optional KV bytes per token override matching /route kv_bytes_per_token
    // when load_tokens or transfer_tokens is provided.
    std::optional<double> kv_bytes_per_token;

    // Prefill observation: prefill_ms (>= 0.01) with prefill_tokens (> 0) and
    // optional cached_tokens (>= 0) for quadratic attention attribution.
    std::optional<double> prefill_ms;
    std::optional<int64_t> prefill_tokens;
    std::optional<int64_t> cached_tokens;

    // Local load observation: load_ms (>= 0.01) with load_bytes (> 0) or
    // load_tokens (> 0), paired with tier ("cpu_local" or "disk").
    std::optional<double> load_ms;
    std::optional<int64_t> load_bytes;
    std::optional<int64_t> load_tokens;

    // Remote/shared transfer observation: transfer_ms (>= 0.01) with
    // transfer_bytes (> 0) or transfer_tokens (> 0). Calibrates cpu_share_bw.
    std::optional<double> transfer_ms;
    std::optional<int64_t> transfer_bytes;
    std::optional<int64_t> transfer_tokens;

    // Queueing observation: queue_ms (>= 0) with queued_tokens (> 0).
    std::optional<double> queue_ms;
    std::optional<int64_t> queued_tokens;

    bool operator==(const CostFeedback&) const = default;
};

struct CostFeedbackAck {
    bool applied = false;
    uint64_t total_samples = 0;

    bool operator==(const CostFeedbackAck&) const = default;
};

struct CalibratedRates {
    double prefill_alpha_ms_per_token = 0.0;
    uint64_t prefill_samples = 0;

    double cpu_local_bw_gbps = 0.0;
    uint64_t cpu_local_samples = 0;

    double cpu_share_bw_gbps = 0.0;
    uint64_t cpu_share_samples = 0;

    double disk_bw_gbps = 0.0;
    uint64_t disk_samples = 0;

    double queue_ms_per_token = 0.0;
    uint64_t queue_samples = 0;

    bool operator==(const CalibratedRates&) const = default;
};

struct ScopedCalibratedRates {
    std::string model;
    std::string instance_id;
    CalibratedRates rates;

    bool operator==(const ScopedCalibratedRates&) const = default;
};

struct CostProfileSnapshot {
    CostModelConfig base_config;
    double ewma_alpha = 0.3;
    double decay_half_life_sec = 300.0;
    uint64_t total_samples = 0;
    CalibratedRates global_rates;
    std::vector<ScopedCalibratedRates> scoped_rates;

    bool operator==(const CostProfileSnapshot&) const = default;
};

}  // namespace mooncake::conductor::routing
