#pragma once

#include <cstdint>

#include "metrics/primitives.h"

namespace mooncake {

struct WeightMetadataSnapshot;

// Managed weight store metrics (defined in weight_store_manager.cpp).
MC_DECLARE_FAMILY(master_weight_revisions, ::mooncake::store::metrics::Gauge);
MC_DECLARE_FAMILY(master_weight_revision_residency,
                  ::mooncake::store::metrics::Gauge);
MC_DECLARE_GAUGE(master_weight_active_leases);
MC_DECLARE_GAUGE(master_weight_pending_operations);
MC_DECLARE_GAUGE(master_weight_oldest_operation_age_ms);
MC_DECLARE_COUNTER(master_weight_reconciliation_failures_total);

void ProjectWeightMetadata(const WeightMetadataSnapshot& snapshot,
                           uint64_t now_ms);

}  // namespace mooncake
