#pragma once

#include <string>

#include "metrics/primitives.h"
#include "rpc_types.h"

namespace mooncake {

MC_DECLARE_GAUGE(mooncake_build_info);

// Ensures master-wide singleton metrics (such as mooncake_build_info and the
// AllocatorMetric adapter) are linked and registered in Registry::Default().
void EnsureMasterMetricsRegistered();

// Returns Store-observed cache reuse stats for the CalcCacheStats RPC.
CacheHitStatDict CalculateCacheStats();

// Formats the concise human-readable Master metrics summary for
// `/metrics/summary` and periodic admin logs. When `update_snapshot` is true,
// advances the windowed rate baseline to the current counter values.
std::string FormatMasterMetricsSummary(bool update_snapshot = false);

}  // namespace mooncake
