#include "eviction/report_observers.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <string>

#include "metrics/master_domain_metrics.h"

namespace mooncake {

MC_DEFINE_COUNTER(master_successful_evictions_total,
                  "master_successful_evictions_total",
                  "Total number of successful eviction operations");
MC_DEFINE_COUNTER(master_attempted_evictions_total,
                  "master_attempted_evictions_total",
                  "Total number of attempted eviction operations");
MC_DEFINE_COUNTER(master_evicted_key_count, "master_evicted_key_count",
                  "Total number of keys evicted");
MC_DEFINE_COUNTER(master_evicted_size_bytes, "master_evicted_size_bytes",
                  "Total bytes of evicted objects");

MC_DEFINE_COUNTER(master_successful_evictions_mem,
                  "master_successful_evictions_mem",
                  "Total number of successful eviction operations in mem");
MC_DEFINE_COUNTER(master_attempted_evictions_mem,
                  "master_attempted_evictions_mem",
                  "Total number of attempted eviction operations in mem");
MC_DEFINE_COUNTER(master_evicted_key_count_mem, "master_evicted_key_count_mem",
                  "Total number of keys evicted in mem");
MC_DEFINE_COUNTER(master_evicted_size_bytes_mem,
                  "master_evicted_size_bytes_mem",
                  "Total bytes of evicted objects in mem");

MC_DEFINE_COUNTER(master_successful_evictions_nof,
                  "master_successful_evictions_nof",
                  "Total number of successful eviction operations in nof");
MC_DEFINE_COUNTER(master_attempted_evictions_nof,
                  "master_attempted_evictions_nof",
                  "Total number of attempted eviction operations in nof");
MC_DEFINE_COUNTER(master_evicted_key_count_nof, "master_evicted_key_count_nof",
                  "Total number of keys evicted in nof");
MC_DEFINE_COUNTER(master_evicted_size_bytes_nof,
                  "master_evicted_size_bytes_nof",
                  "Total bytes of evicted objects in nof");

MC_DEFINE_FAMILY(mooncake_tenant_evict_bytes_total,
                 ::mooncake::store::metrics::Counter,
                 "mooncake_tenant_evict_bytes_total",
                 "Total bytes evicted by tenant-scoped quota eviction",
                 "tenant_id");

namespace eviction {
namespace {

int64_t Saturated(uint64_t value) {
    return static_cast<int64_t>(std::min<uint64_t>(
        value, static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
}

}  // namespace

void MetricsObserver::OnRunEnd(const Scope& scope, const Report& report) {
    const TenantId* tenant_id = scope.tenant_id();
    if (tenant_id != nullptr && report.released_bytes > 0) {
        mooncake_tenant_evict_bytes_total.Add({tenant_id->value()})
            .Increment(Saturated(report.released_bytes));
    }
}

void LogObserver::OnRunEnd(const Scope& scope, const Report& report) {
    const uint64_t offloads = report.Count(Outcome::kOffloadQueued);
    const TenantId* tenant_id = scope.tenant_id();
    if (tenant_id == nullptr) {
        if (report.filed == 0) {
            VLOG(1) << "[EVICT-DIAG] eviction_base=0 "
                       "(no evictable memory objects)";
            return;
        }
        const double actual_evict_ratio =
            static_cast<double>(report.evicted_objects) / report.filed;
        VLOG(1) << "action=evict_objects"
                << ", evicted_count=" << report.evicted_objects
                << ", offload_deferred=" << offloads
                << ", offload_cap_forced=" << report.offload_cap_drops
                << ", offload_push_failed_forced="
                << report.offload_rejected_drops
                << ", total_freed_size=" << report.released_bytes
                << ", eviction_base=" << report.filed
                << ", actual_evict_ratio=" << actual_evict_ratio;
        LOG(INFO) << "[EVICT-RESULT] evicted_count=" << report.evicted_objects
                  << ", eviction_base=" << report.filed
                  << ", actual_evict_ratio=" << actual_evict_ratio
                  << ", visited=" << report.visited
                  << ", moved=" << report.moved << ", busy=" << report.busy
                  << ", lease_active=" << report.lease_active
                  << ", scanned_slots=" << report.scanned_slots
                  << ", scan_waves=" << report.scan_waves
                  << ", workers=" << report.workers;
    }

    const std::string prefix =
        tenant_id == nullptr ? "[EVICT] " : "[TENANT-EVICT] ";
    const std::string whose = tenant_id == nullptr
                                  ? std::string()
                                  : " for tenant " + tenant_id->value();
    if (report.released_bytes == 0 && offloads > 0) {
        LOG(WARNING) << prefix << "No memory freed" << whose << "; " << offloads
                     << " object(s) deferred for disk offload. "
                        "Consider lowering eviction_high_watermark_ratio.";
    }
    if (report.offload_cap_drops > 0) {
        LOG(WARNING) << prefix << "Offload cap (" << offload_cap_ << ") reached"
                     << whose << "; force-evicted " << report.offload_cap_drops
                     << " object(s) without disk offload.";
    }
    if (report.offload_rejected_drops > 0) {
        LOG(WARNING) << prefix << "PushOffloadingQueue failed" << whose
                     << " for " << report.offload_rejected_drops
                     << " object(s); force-evicted without disk offload "
                        "(offload_force_evict=true).";
    }
}

}  // namespace eviction
}  // namespace mooncake
