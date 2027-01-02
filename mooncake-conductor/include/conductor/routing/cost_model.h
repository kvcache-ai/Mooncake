#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "conductor/prefixindex/prefix_indexer.h"
#include "conductor/routing/types.h"

namespace mooncake::conductor::routing {

// Returns an empty string when valid, otherwise a descriptive error.
std::string ValidateCostModelConfig(const CostModelConfig& config);
std::string ValidateWorkerLoadHint(const WorkerLoadHint& hint);
std::string ValidateWorkerLoadHints(const std::vector<WorkerLoadHint>& hints);

// Computes the non-overlapping per-tier breakdown for cumulative hits clamped
// to total_tokens and truncated to the requested strategy cutoff.
TierHitBreakdown ComputeTierHitBreakdown(
    const prefixindex::RankCacheHitResult& cumulative_hits,
    int64_t total_tokens, int64_t block_size, RoutingStrategy strategy);

class OnlineCalibrator;

class CostModel {
   public:
    explicit CostModel(CostModelConfig default_config = {});

    const CostModelConfig& DefaultConfig() const { return default_config_; }

    // Evaluates a single (instance, dp_rank) across all monotonic tier cutoffs
    // (recompute, device, cpu_local, cpu_share, disk) and returns the minimum
    // TTFT plan.
    static CandidatePlan EvaluateRank(
        const std::string& instance_id, int64_t dp_rank,
        const prefixindex::RankCacheHitResult& cumulative_hits,
        int64_t total_tokens, int64_t block_size,
        const WorkerLoadHint& load_hint, const CostModelConfig& config);

    // Evaluates all candidate instances returned by PrefixCacheTable::Query.
    // Captures a single consistent OnlineCalibrator snapshot for the requested
    // model so pruning and full scoring share identical calibrated parameters.
    CostRoutingOutput SelectBest(
        const std::map<std::string, prefixindex::CacheHitResult>& query_hits,
        int64_t total_tokens, int64_t block_size,
        const std::vector<WorkerLoadHint>& load_hints,
        const OnlineCalibrator* calibrator = nullptr,
        const std::string& model = "",
        std::optional<bool> overlap_override = std::nullopt,
        std::optional<int32_t> top_k_override = std::nullopt,
        std::optional<double> kv_bytes_per_token_override = std::nullopt,
        bool include_candidates = true) const;

   private:
    CostModelConfig default_config_;
};

}  // namespace mooncake::conductor::routing
