#pragma once

#include <cstdint>

#include "metrics/primitives.h"

namespace mooncake {

// Store-observed cache reuse metrics (defined in master_service.cpp).
MC_DECLARE_COUNTER(mem_cache_hit_nums);
MC_DECLARE_COUNTER(file_cache_hit_nums);
MC_DECLARE_COUNTER(mem_cache_hit_bytes_total);
MC_DECLARE_COUNTER(file_cache_hit_bytes_total);
MC_DECLARE_GAUGE(mem_cache_nums);
MC_DECLARE_GAUGE(file_cache_nums);
MC_DECLARE_COUNTER(valid_get_nums);
MC_DECLARE_COUNTER(total_get_nums);

// PutStart allocation & discard metrics (defined in master_service.cpp).
MC_DECLARE_COUNTER(master_put_start_alloc_failures_total);
MC_DECLARE_COUNTER(master_put_start_partial_allocations_total);
MC_DECLARE_COUNTER(master_put_start_discard_cnt);
MC_DECLARE_COUNTER(master_put_start_release_cnt);
MC_DECLARE_GAUGE(master_put_start_discarded_staging_size);

// Eviction metrics (defined in eviction/report_observers.cpp).
MC_DECLARE_COUNTER(master_successful_evictions_total);
MC_DECLARE_COUNTER(master_attempted_evictions_total);
MC_DECLARE_COUNTER(master_evicted_key_count);
MC_DECLARE_COUNTER(master_evicted_size_bytes);

MC_DECLARE_COUNTER(master_successful_evictions_mem);
MC_DECLARE_COUNTER(master_attempted_evictions_mem);
MC_DECLARE_COUNTER(master_evicted_key_count_mem);
MC_DECLARE_COUNTER(master_evicted_size_bytes_mem);

MC_DECLARE_COUNTER(master_successful_evictions_nof);
MC_DECLARE_COUNTER(master_attempted_evictions_nof);
MC_DECLARE_COUNTER(master_evicted_key_count_nof);
MC_DECLARE_COUNTER(master_evicted_size_bytes_nof);

MC_DECLARE_FAMILY(mooncake_tenant_evict_bytes_total,
                  ::mooncake::store::metrics::Counter);

// Tenant quota admission reject metrics (defined in tenant/quota_policy.cpp).
MC_DECLARE_FAMILY(mooncake_tenant_quota_reject_total,
                  ::mooncake::store::metrics::Counter);

// Promotion-on-hit metrics (defined in master_service.cpp).
MC_DECLARE_GAUGE(master_promotion_in_flight);
MC_DECLARE_COUNTER(master_promotion_admitted_total);
MC_DECLARE_COUNTER(master_promotion_completed_total);
MC_DECLARE_COUNTER(master_promotion_completed_bytes_total);
MC_DECLARE_COUNTER(master_promotion_expired_total);
MC_DECLARE_COUNTER(master_promotion_failed_total);
MC_DECLARE_COUNTER(master_promotion_execution_gave_up_total);
MC_DECLARE_COUNTER(master_promotion_cancelled_total);
MC_DECLARE_COUNTER(master_promotion_rejected_frequency_total);
MC_DECLARE_COUNTER(master_promotion_rejected_watermark_total);
MC_DECLARE_COUNTER(master_promotion_rejected_cap_total);

// Promotion retry candidate metrics (defined in
// promotion_candidate_tracker.cpp).
MC_DECLARE_COUNTER(master_promotion_candidate_recorded_total);
MC_DECLARE_COUNTER(master_promotion_candidate_admitted_total);
MC_DECLARE_COUNTER(master_promotion_candidate_admission_rejected_total);
MC_DECLARE_COUNTER(master_promotion_candidate_expired_evaluated_total);
MC_DECLARE_COUNTER(master_promotion_candidate_expired_unevaluated_total);
MC_DECLARE_COUNTER(master_promotion_candidate_dropped_limit_total);

// Standby restore validation metrics (defined in master_service.cpp).
MC_DECLARE_FAMILY(mooncake_ha_standby_restore_rejected_objects_total,
                  ::mooncake::store::metrics::Counter);

// SSD offload & async offload-on-evict metrics (defined in master_service.cpp).
MC_DECLARE_FAMILY(master_offload_enqueued_total,
                  ::mooncake::store::metrics::Counter);
MC_DECLARE_FAMILY(master_offload_completed_total,
                  ::mooncake::store::metrics::Counter);
MC_DECLARE_FAMILY(master_offload_failed_total,
                  ::mooncake::store::metrics::Counter);
MC_DECLARE_FAMILY(master_offload_cancelled_total,
                  ::mooncake::store::metrics::Counter);
MC_DECLARE_FAMILY(master_offload_enqueue_rejected_total,
                  ::mooncake::store::metrics::Counter);

MC_DECLARE_GAUGE(master_offload_evict_pending_bytes);
MC_DECLARE_GAUGE(master_offload_evict_pending_objects);
MC_DECLARE_GAUGE(master_offload_evict_stalled_bytes);
MC_DECLARE_COUNTER(master_offload_evict_no_room_total);
MC_DECLARE_COUNTER(master_offload_evict_freed_total);
MC_DECLARE_COUNTER(master_offload_evict_freed_bytes_total);
MC_DECLARE_FAMILY(master_offload_evict_kept_total,
                  ::mooncake::store::metrics::Counter);
MC_DECLARE_FAMILY(master_offload_evict_round_skipped_total,
                  ::mooncake::store::metrics::Counter);
MC_DECLARE_COUNTER(master_offload_evict_stale_landings_total);
MC_DECLARE_COUNTER(master_offload_evict_detached_total);
MC_DECLARE_COUNTER(master_offload_evict_waited_for_frees_total);
MC_DECLARE_HISTOGRAM(master_offload_evict_write_latency_ms);
MC_DECLARE_HISTOGRAM(master_offload_evict_free_latency_ms);
MC_DECLARE_COUNTER(master_offload_evict_lease_wait_total);

// NoF heartbeat probe metrics (defined in master_service.cpp).
MC_DECLARE_COUNTER(master_nof_heartbeat_success_total);
MC_DECLARE_COUNTER(master_nof_heartbeat_failure_total);
MC_DECLARE_COUNTER(master_nof_heartbeat_timeout_total);
MC_DECLARE_COUNTER(master_nof_segments_unmounted_by_heartbeat_total);
MC_DECLARE_HISTOGRAM(master_nof_heartbeat_probe_latency_ms);

inline void RecordEvictionSuccess(int64_t key_count, int64_t bytes) noexcept {
    master_evicted_key_count.Increment(key_count);
    master_evicted_size_bytes.Increment(bytes);
    master_successful_evictions_total.Increment(1);
    master_attempted_evictions_total.Increment(1);
}

inline void RecordEvictionFail() noexcept {
    master_attempted_evictions_total.Increment(1);
}

inline void RecordMemEvictionSuccess(int64_t key_count,
                                     int64_t bytes) noexcept {
    master_evicted_key_count_mem.Increment(key_count);
    master_evicted_size_bytes_mem.Increment(bytes);
    master_successful_evictions_mem.Increment(1);
    master_attempted_evictions_mem.Increment(1);
}

inline void RecordMemEvictionFail() noexcept {
    master_attempted_evictions_mem.Increment(1);
}

inline void RecordNofEvictionSuccess(int64_t key_count,
                                     int64_t bytes) noexcept {
    master_evicted_key_count_nof.Increment(key_count);
    master_evicted_size_bytes_nof.Increment(bytes);
    master_successful_evictions_nof.Increment(1);
    master_attempted_evictions_nof.Increment(1);
}

inline void RecordNofEvictionFail() noexcept {
    master_attempted_evictions_nof.Increment(1);
}

inline void RecordPutStartDiscard(int64_t count, int64_t size) noexcept {
    master_put_start_discard_cnt.Increment(count);
    master_put_start_discarded_staging_size.Increment(size);
}

inline void RecordPutStartRelease(int64_t count, int64_t size) noexcept {
    master_put_start_release_cnt.Increment(count);
    master_put_start_discarded_staging_size.Decrement(size);
}

}  // namespace mooncake
