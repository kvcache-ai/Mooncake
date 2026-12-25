#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "allocator_metric.h"
#include "ylt/metric/counter.hpp"
#include "ylt/metric/gauge.hpp"
#include "ylt/metric/histogram.hpp"

#include "client_liveness.h"

namespace mooncake {

struct TieredStorageUsageSnapshot;
struct WeightMetadataSnapshot;

class MasterMetricManager {
   public:
    // --- Singleton Access ---
    static MasterMetricManager& instance();

    MasterMetricManager(const MasterMetricManager&) = delete;
    MasterMetricManager& operator=(const MasterMetricManager&) = delete;
    MasterMetricManager(MasterMetricManager&&) = delete;
    MasterMetricManager& operator=(MasterMetricManager&&) = delete;

    struct StorageRatios {
        double total;
        double ram;
        double cxl;
    };

    // Memory Storage Metrics(global & segment)
    void reset_allocated_mem_size();
    void inc_total_mem_capacity(const std::string& segment, int64_t val = 1);
    void dec_total_mem_capacity(const std::string& segment, int64_t val = 1);
    void reset_total_mem_capacity();
    StorageRatios get_global_used_ratio(void);

    // DRAM Storage Metrics(global & segment)
    void inc_allocated_dram_size(const std::string& segment, int64_t val = 1);
    void dec_allocated_dram_size(const std::string& segment, int64_t val = 1);
    void reset_allocated_dram_size();
    void inc_total_dram_capacity(const std::string& segment, int64_t val = 1);
    void dec_total_dram_capacity(const std::string& segment, int64_t val = 1);
    void reset_total_dram_capacity();

    // CXL Storage Metrics(global & segment)
    void inc_allocated_cxl_size(const std::string& segment, int64_t val = 1);
    void dec_allocated_cxl_size(const std::string& segment, int64_t val = 1);
    void reset_allocated_cxl_size();
    void inc_total_cxl_capacity(const std::string& segment, int64_t val = 1);
    void dec_total_cxl_capacity(const std::string& segment, int64_t val = 1);
    void reset_total_cxl_capacity();

    void inc_mem_cache_hit_nums(int64_t val = 1);
    void inc_file_cache_hit_nums(int64_t val = 1);
    void inc_mem_cache_hit_bytes(int64_t val = 1);
    void inc_file_cache_hit_bytes(int64_t val = 1);
    int64_t get_mem_cache_hit_bytes();
    int64_t get_file_cache_hit_bytes();
    void inc_mem_cache_nums(int64_t val = 1);
    void inc_file_cache_nums(int64_t val = 1);
    int64_t get_mem_cache_nums();
    int64_t get_file_cache_nums();
    void dec_mem_cache_nums(int64_t val = 1);
    void dec_file_cache_nums(int64_t val = 1);
    void reset_cache_total_nums();

    void inc_valid_get_nums(int64_t val = 1);
    void inc_total_get_nums(int64_t val = 1);

    // NoF segment Metrics
    void reset_allocated_nof_size();
    void inc_total_nof_capacity(const std::string& segment, int64_t val = 1);
    void dec_total_nof_capacity(const std::string& segment, int64_t val = 1);
    void reset_total_nof_capacity();

    /**
     * @brief Refresh storage gauges from authoritative allocator snapshots.
     *
     * This is an observability projection. Business code must use the domain
     * snapshots directly and must not read the resulting gauges. Allocation
     * and deallocation no longer write the allocated gauges, so allocated
     * bytes (including standby-restored segments) become visible only after
     * this projection runs.
     */
    void project_storage_usage(const TieredStorageUsageSnapshot& snapshot);

    enum class CacheHitStat {
        MEMORY_HITS,
        SSD_HITS,
        MEMORY_TOTAL,
        SSD_TOTAL,
        MEMORY_HIT_RATE,
        SSD_HIT_RATE,
        OVERALL_HIT_RATE,
        VALID_GET_RATE,
        // Clearer aliases for Store-observed counters. The legacy names above
        // are kept to preserve RPC/API enum values.
        MEMORY_CURRENT_CACHED_OBJECTS = MEMORY_TOTAL,
        SSD_CURRENT_CACHED_OBJECTS = SSD_TOTAL,
        // These values may exceed 1.0 because the numerator is cumulative
        // while the denominator is the current cached object count.
        MEMORY_HITS_PER_CURRENT_CACHED_OBJECT = MEMORY_HIT_RATE,
        SSD_HITS_PER_CURRENT_CACHED_OBJECT = SSD_HIT_RATE,
        OVERALL_HITS_PER_CURRENT_CACHED_OBJECT = OVERALL_HIT_RATE
    };
    using CacheHitStatDict = std::unordered_map<CacheHitStat, double>;
    void add_stat_to_dict(CacheHitStatDict&, CacheHitStat, double);
    CacheHitStatDict calculate_cache_stats();

    // Memory Storage Metrics
    int64_t get_allocated_mem_size();
    int64_t get_total_mem_capacity();
    StorageRatios get_segment_used_ratio(const std::string& segment);
    void reset_segment_allocated_mem_size(const std::string& segment);
    void reset_segment_total_mem_capacity(const std::string& segment);
    int64_t get_segment_allocated_mem_size(const std::string& segment);
    int64_t get_segment_total_mem_capacity(const std::string& segment);

    // DRAM Storage Metrics
    void inc_allocated_dram_size(int64_t val = 1);
    void dec_allocated_dram_size(int64_t val = 1);
    void inc_total_dram_capacity(int64_t val = 1);
    void dec_total_dram_capacity(int64_t val = 1);
    int64_t get_allocated_dram_size();
    int64_t get_total_dram_capacity();
    void reset_segment_allocated_dram_size(const std::string& segment);
    void reset_segment_total_dram_capacity(const std::string& segment);
    int64_t get_segment_allocated_dram_size(const std::string& segment);
    int64_t get_segment_total_dram_capacity(const std::string& segment);

    // CXL Storage Metrics
    void inc_allocated_cxl_size(int64_t val = 1);
    void dec_allocated_cxl_size(int64_t val = 1);
    void inc_total_cxl_capacity(int64_t val = 1);
    void dec_total_cxl_capacity(int64_t val = 1);
    int64_t get_allocated_cxl_size();
    int64_t get_total_cxl_capacity();
    void reset_segment_allocated_cxl_size(const std::string& segment);
    void reset_segment_total_cxl_capacity(const std::string& segment);
    int64_t get_segment_allocated_cxl_size(const std::string& segment);
    int64_t get_segment_total_cxl_capacity(const std::string& segment);

    // Remove per-segment memory labels only when both usage and capacity are
    // zero. Capacity release retries cleanup after the last mounted reference
    // goes away. Allocated bytes are owned by project_storage_usage(), which
    // removes labels for segments absent from the projected snapshot; the
    // allocation path never writes them. The zero check and removal are
    // best-effort and not atomic with concurrent projection.
    void remove_segment_metrics(const std::string& segment);

    // NoF segment Metrics
    int64_t get_allocated_nof_size();
    int64_t get_total_nof_capacity();
    int64_t get_segment_allocated_nof_size(const std::string& segment);
    int64_t get_segment_total_nof_capacity(const std::string& segment);
    // Remove all per-segment NoF metric labels for the given segment.
    void remove_nof_segment_metrics(const std::string& segment);

    // File Storage Metrics
    void inc_allocated_file_size(int64_t val = 1);
    void dec_allocated_file_size(int64_t val = 1);
    void inc_total_file_capacity(int64_t val = 1);
    void dec_total_file_capacity(int64_t val = 1);
    int64_t get_allocated_file_size();
    int64_t get_total_file_capacity();
    double get_global_file_used_ratio(void);
    // When true, get_total_file_capacity() returns INT64_MAX to indicate
    // unlimited DFS capacity instead of relying on the gauge value.
    void set_dfs_capacity_unlimited(bool unlimited);
    bool is_dfs_capacity_unlimited() const;

    // DFS Allocator Metrics (projected from the DFS allocator snapshot). These
    // reflect the shard/bucket DFS allocator, distinct from the 3fs/nfs file
    // storage gauges above.
    int64_t get_dfs_allocated_bytes();
    int64_t get_dfs_total_capacity();
    int64_t get_dfs_file_count();

    // Key/Value Metrics
    void inc_key_count(int64_t val = 1);
    void dec_key_count(int64_t val = 1);
    void inc_soft_pin_key_count(int64_t val = 1);
    void dec_soft_pin_key_count(int64_t val = 1);
    void observe_value_size(int64_t size);
    int64_t get_key_count();
    int64_t get_soft_pin_key_count();

    // Key Group Metrics
    // spec: "group:prefix|suffix|contains:pattern,...", must be set before
    // any object is created.
    void configure_key_groups(const std::string& spec);
    uint8_t classify_key_group(std::string_view key) const;
    void inc_key_group(uint8_t group, int64_t value_bytes);
    void dec_key_group(uint8_t group, int64_t value_bytes);

    // Cluster Metrics
    void inc_active_clients(int64_t val = 1);
    void dec_active_clients(int64_t val = 1);
    int64_t get_active_clients();
    void client_liveness_record_created();
    void client_liveness_became_suspected();
    void client_liveness_recovered();
    void client_liveness_became_offline();
    void on_client_liveness_record_removed(ClientLivenessState state);
    void inc_client_offboarding_queue_depth(int64_t jobs = 1);
    void dec_client_offboarding_queue_depth(int64_t jobs = 1);
    void inc_client_offboarding_retry();
    void inc_client_offboarding_alert();
    void observe_client_offboarding_duration_ms(int64_t duration_ms);

    // Operation Statistics (Counters)
    void inc_put_start_requests(int64_t val = 1);
    void inc_put_start_failures(int64_t val = 1);
    void inc_put_start_object_already_exists(int64_t val = 1);
    void inc_put_start_alloc_failures(int64_t val = 1);
    void inc_put_start_partial_allocations(int64_t val = 1);
    void inc_put_end_requests(int64_t val = 1);
    void inc_put_end_failures(int64_t val = 1);
    void inc_put_revoke_requests(int64_t val = 1);
    void inc_put_revoke_failures(int64_t val = 1);
    void inc_get_replica_list_by_regex_requests(int64_t val = 1);
    void inc_get_replica_list_by_regex_failures(int64_t val = 1);
    void inc_get_replica_list_requests(int64_t val = 1);
    void inc_get_replica_list_failures(int64_t val = 1);
    void inc_exist_key_requests(int64_t val = 1);
    void inc_exist_key_failures(int64_t val = 1);
    void inc_remove_requests(int64_t val = 1);
    void inc_remove_failures(int64_t val = 1);
    void inc_remove_by_prefixes_requests(int64_t val = 1);
    void inc_remove_by_prefixes_failures(int64_t val = 1);
    void inc_remove_by_regex_requests(int64_t val = 1);
    void inc_remove_by_regex_failures(int64_t val = 1);
    void inc_remove_all_requests(int64_t val = 1);
    void inc_remove_all_failures(int64_t val = 1);
    void inc_mount_segment_requests(int64_t val = 1);
    void inc_mount_segment_failures(int64_t val = 1);
    void inc_mount_nof_segment_requests(int64_t val = 1);
    void inc_mount_nof_segment_failures(int64_t val = 1);
    void inc_unmount_segment_requests(int64_t val = 1);
    void inc_unmount_segment_failures(int64_t val = 1);
    void inc_unmount_nof_segment_requests(int64_t val = 1);
    void inc_unmount_nof_segment_failures(int64_t val = 1);
    void inc_remount_segment_requests(int64_t val = 1);
    void inc_remount_segment_failures(int64_t val = 1);
    void inc_remount_nof_segment_requests(int64_t val = 1);
    void inc_remount_nof_segment_failures(int64_t val = 1);
    void inc_ping_requests(int64_t val = 1);
    void inc_ping_failures(int64_t val = 1);
    void inc_nof_heartbeat_success_total(int64_t val = 1);
    void inc_nof_heartbeat_failure_total(int64_t val = 1);
    void inc_nof_heartbeat_timeout_total(int64_t val = 1);
    void inc_nof_segments_unmounted_by_heartbeat_total(int64_t val = 1);
    void observe_nof_heartbeat_probe_latency_ms(int64_t latency_ms);

    void project_weight_metadata(const WeightMetadataSnapshot& snapshot,
                                 uint64_t now_ms);
    void inc_weight_reconciliation_failures(int64_t val = 1);
    int64_t get_weight_revision_count(const std::string& availability);
    int64_t get_weight_residency_count(const std::string& residency);
    int64_t get_weight_active_leases();
    int64_t get_weight_pending_operations();
    int64_t get_weight_oldest_operation_age_ms();
    int64_t get_weight_reconciliation_failures();

    // Batch Operation Statistics (Counters)
    void inc_batch_exist_key_requests(int64_t items);
    void inc_batch_exist_key_failures(int64_t failed_items);
    void inc_batch_exist_key_partial_success(int64_t failed_items);
    void inc_batch_query_ip_requests(int64_t items);
    void inc_batch_query_ip_failures(int64_t failed_items);
    void inc_batch_query_ip_partial_success(int64_t failed_items);
    void inc_batch_replica_clear_requests(int64_t items);
    void inc_batch_replica_clear_failures(int64_t failed_items);
    void inc_batch_replica_clear_partial_success(int64_t failed_items);
    void inc_batch_get_replica_list_requests(int64_t items);
    void inc_batch_get_replica_list_failures(int64_t failed_items);
    void inc_batch_get_replica_list_partial_success(int64_t failed_items);
    void inc_batch_put_start_requests(int64_t items);
    void inc_batch_put_start_failures(int64_t failed_items);
    void inc_batch_put_start_object_already_exists(int64_t items);
    void inc_batch_put_start_partial_success(int64_t failed_items);
    void inc_batch_put_end_requests(int64_t items);
    void inc_batch_put_end_failures(int64_t failed_items);
    void inc_batch_put_end_partial_success(int64_t failed_items);
    void inc_batch_put_revoke_requests(int64_t items);
    void inc_batch_put_revoke_failures(int64_t failed_items);
    void inc_batch_put_revoke_partial_success(int64_t failed_items);

    // Operation Statistics Getters
    int64_t get_put_start_requests();
    int64_t get_put_start_failures();
    int64_t get_put_start_object_already_exists();
    int64_t get_put_start_alloc_failures();
    int64_t get_put_start_partial_allocations();
    int64_t get_put_end_requests();
    int64_t get_put_end_failures();
    int64_t get_put_revoke_requests();
    int64_t get_put_revoke_failures();
    int64_t get_get_replica_list_requests();
    int64_t get_get_replica_list_failures();
    int64_t get_get_replica_list_by_regex_requests();
    int64_t get_get_replica_list_by_regex_failures();
    int64_t get_exist_key_requests();
    int64_t get_exist_key_failures();
    int64_t get_remove_requests();
    int64_t get_remove_failures();
    int64_t get_remove_by_regex_requests();
    int64_t get_remove_by_regex_failures();
    int64_t get_remove_all_requests();
    int64_t get_remove_all_failures();
    int64_t get_mount_segment_requests();
    int64_t get_mount_segment_failures();
    int64_t get_unmount_segment_requests();
    int64_t get_unmount_segment_failures();
    int64_t get_remount_segment_requests();
    int64_t get_remount_segment_failures();
    int64_t get_ping_requests();
    int64_t get_ping_failures();

    // Batch Operation Statistics Getters
    int64_t get_batch_exist_key_requests();
    int64_t get_batch_exist_key_failures();
    int64_t get_batch_exist_key_partial_successes();
    int64_t get_batch_exist_key_items();
    int64_t get_batch_exist_key_failed_items();
    int64_t get_batch_query_ip_requests();
    int64_t get_batch_query_ip_failures();
    int64_t get_batch_query_ip_partial_successes();
    int64_t get_batch_query_ip_items();
    int64_t get_batch_query_ip_failed_items();
    int64_t get_batch_replica_clear_requests();
    int64_t get_batch_replica_clear_failures();
    int64_t get_batch_replica_clear_partial_successes();
    int64_t get_batch_replica_clear_items();
    int64_t get_batch_replica_clear_failed_items();
    int64_t get_batch_get_replica_list_requests();
    int64_t get_batch_get_replica_list_failures();
    int64_t get_batch_get_replica_list_partial_successes();
    int64_t get_batch_get_replica_list_items();
    int64_t get_batch_get_replica_list_failed_items();
    int64_t get_batch_put_start_requests();
    int64_t get_batch_put_start_failures();
    int64_t get_batch_put_start_object_already_exists();
    int64_t get_batch_put_start_partial_successes();
    int64_t get_batch_put_start_items();
    int64_t get_batch_put_start_failed_items();
    int64_t get_batch_put_end_requests();
    int64_t get_batch_put_end_failures();
    int64_t get_batch_put_end_partial_successes();
    int64_t get_batch_put_end_items();
    int64_t get_batch_put_end_failed_items();
    int64_t get_batch_put_revoke_requests();
    int64_t get_batch_put_revoke_failures();
    int64_t get_batch_put_revoke_partial_successes();
    int64_t get_batch_put_revoke_items();
    int64_t get_batch_put_revoke_failed_items();

    // Eviction Metrics
    // total eviction metrics
    void inc_eviction_success(int64_t key_count, int64_t size);
    void inc_eviction_fail();  // not a single object is evicted
    // mem eviction metrics
    void inc_mem_eviction_success(int64_t key_count, int64_t size);
    void inc_mem_eviction_fail();  // not a single object is evicted
    // nof eviction metrics
    void inc_nof_eviction_success(int64_t key_count, int64_t size);
    void inc_nof_eviction_fail();  // not a single object is evicted

    // Eviction Metrics Getters
    // total eviction metrics
    int64_t get_eviction_success();
    int64_t get_eviction_attempts();
    int64_t get_evicted_key_count();
    int64_t get_evicted_size();
    // mem eviction metrics
    int64_t get_mem_eviction_success();
    int64_t get_mem_eviction_attempts();
    int64_t get_mem_evicted_key_count();
    int64_t get_mem_evicted_size();
    // nof eviction metrics
    int64_t get_nof_eviction_success();
    int64_t get_nof_eviction_attempts();
    int64_t get_nof_evicted_key_count();
    int64_t get_nof_evicted_size();

    // PutStart Discard Metrics
    void inc_put_start_discard_cnt(int64_t count, int64_t size);
    void inc_put_start_release_cnt(int64_t count, int64_t size);

    // PutStart Discard Metrics Getters
    int64_t get_put_start_discard_cnt();
    int64_t get_put_start_release_cnt();
    int64_t get_put_start_discarded_staging_size();

    // Promotion-on-hit Metrics
    void inc_promotion_in_flight(int64_t val = 1);
    void dec_promotion_in_flight(int64_t val = 1);
    void inc_promotion_admitted(int64_t val = 1);
    void inc_promotion_completed(int64_t val = 1);
    void inc_promotion_completed_bytes(int64_t bytes);
    void inc_promotion_expired(int64_t val = 1);
    void inc_promotion_failed(int64_t val = 1);
    void inc_promotion_execution_gave_up(int64_t val = 1);
    void inc_promotion_cancelled(int64_t val = 1);
    void inc_promotion_rejected_frequency(int64_t val = 1);
    void inc_promotion_rejected_watermark(int64_t val = 1);
    void inc_promotion_rejected_cap(int64_t val = 1);

    // Tenant quota metrics
    void inc_tenant_quota_reject(const std::string& tenant_id,
                                 const std::string& reason, int64_t val = 1);
    void inc_standby_restore_rejected_objects(const std::string& reason,
                                              int64_t val = 1);
    void inc_tenant_evict_bytes(const std::string& tenant_id, int64_t bytes);

    // Promotion retry candidate metrics
    void inc_promotion_candidate_recorded(int64_t val = 1);
    void inc_promotion_candidate_admitted(int64_t val = 1);
    void inc_promotion_candidate_admission_rejected(int64_t val = 1);
    void inc_promotion_candidate_expired_evaluated(int64_t val = 1);
    void inc_promotion_candidate_expired_unevaluated(int64_t val = 1);
    void inc_promotion_candidate_dropped_limit(int64_t val = 1);

    // SSD Offload Task Metrics (per store worker via client_id label)
    void inc_offload_enqueued(const std::string& client_id, int64_t val = 1);
    void inc_offload_completed(const std::string& client_id, int64_t val = 1);
    void inc_offload_failed(const std::string& client_id, int64_t val = 1);
    void inc_offload_cancelled(const std::string& client_id, int64_t val = 1);
    void inc_offload_enqueue_rejected(const std::string& client_id,
                                      int64_t val = 1);
    // Async offload-on-evict (--offload_on_evict_async); never touched with
    // it off.
    // Memory queued for offload by eviction whose copy has not ended yet.
    void set_offload_evict_pending(int64_t bytes, int64_t objects);
    int64_t get_offload_evict_pending_bytes();
    int64_t get_offload_evict_pending_objects();
    // Of those, the bytes queued to owners that have stalled
    // (--offload_on_evict_stall_ms without reporting a copy).
    void set_offload_evict_stalled_bytes(int64_t bytes);
    int64_t get_offload_evict_stalled_bytes();
    // Eviction pushes refused because an owner had as many offloads in
    // flight as offloading_queue_limit x offload_cap_ratio allows, had
    // stalled, or had its queue full.
    void inc_offload_evict_no_room(int64_t val = 1);
    int64_t get_offload_evict_no_room();
    // Memory freed as an eviction offload landed.
    void inc_offload_evict_freed(int64_t bytes);
    int64_t get_offload_evict_freed();
    int64_t get_offload_evict_freed_bytes();
    // Landed offloads whose memory stayed: read_again (a lease was granted
    // since eviction queued it), pinned or busy (another task holds it).
    void inc_offload_evict_kept(const std::string& reason);
    int64_t get_offload_evict_kept(const std::string& reason);
    // Eviction ticks that held a round back: no_room, wait_for_landings.
    void inc_offload_evict_round_skipped(const std::string& reason);
    int64_t get_offload_evict_round_skipped(const std::string& reason);
    // Copy reports whose token no task carries any more: not registered.
    void inc_offload_evict_stale_landing(int64_t val = 1);
    int64_t get_offload_evict_stale_landing();
    // Sources of copies a store had taken, held by those copies when their
    // object went.
    void inc_offload_evict_detached(int64_t val = 1);
    int64_t get_offload_evict_detached();
    // Ticks that waited for the landings in flight instead of queueing
    // another round (round_skipped{reason="wait_for_landings"}).
    void inc_offload_evict_waited_for_frees(int64_t val = 1);
    int64_t get_offload_evict_waited_for_frees();
    // Eviction queued the offload -> its copy registered, and -> its memory
    // freed as the copy landed, in microseconds (exported in ms); landed
    // copies whose memory stayed because a read lease was live
    // (kept{reason="read_again"}).
    void observe_offload_evict_write_latency(int64_t us);
    void observe_offload_evict_free_latency(int64_t us);
    int64_t get_offload_evict_write_latency_count();
    int64_t get_offload_evict_free_latency_count();
    void inc_offload_evict_lease_wait(int64_t val = 1);
    int64_t get_offload_evict_lease_wait();

    // Promotion-on-hit Metrics Getters
    int64_t get_promotion_in_flight();
    int64_t get_promotion_admitted();
    int64_t get_promotion_completed();
    int64_t get_promotion_completed_bytes();
    int64_t get_promotion_expired();
    int64_t get_promotion_failed();
    int64_t get_promotion_execution_gave_up();
    int64_t get_promotion_cancelled();
    int64_t get_promotion_rejected_frequency();
    int64_t get_promotion_rejected_watermark();
    int64_t get_promotion_rejected_cap();
    int64_t get_promotion_candidate_recorded();
    int64_t get_promotion_candidate_admitted();
    int64_t get_promotion_candidate_admission_rejected();
    int64_t get_promotion_candidate_expired_evaluated();
    int64_t get_promotion_candidate_expired_unevaluated();
    int64_t get_promotion_candidate_dropped_limit();

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    void inc_copy_start_requests(int64_t val = 1);
    void inc_copy_start_failures(int64_t val = 1);
    void inc_copy_end_requests(int64_t val = 1);
    void inc_copy_end_failures(int64_t val = 1);
    void inc_copy_revoke_requests(int64_t val = 1);
    void inc_copy_revoke_failures(int64_t val = 1);
    void inc_move_start_requests(int64_t val = 1);
    void inc_move_start_failures(int64_t val = 1);
    void inc_move_end_requests(int64_t val = 1);
    void inc_move_end_failures(int64_t val = 1);
    void inc_move_revoke_requests(int64_t val = 1);
    void inc_move_revoke_failures(int64_t val = 1);
    void inc_evict_disk_replica_requests(int64_t val = 1);
    void inc_evict_disk_replica_failures(int64_t val = 1);

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    // Getters
    int64_t get_copy_start_requests();
    int64_t get_copy_start_failures();
    int64_t get_copy_end_requests();
    int64_t get_copy_end_failures();
    int64_t get_copy_revoke_requests();
    int64_t get_copy_revoke_failures();
    int64_t get_move_start_requests();
    int64_t get_move_start_failures();
    int64_t get_move_end_requests();
    int64_t get_move_end_failures();
    int64_t get_move_revoke_requests();
    int64_t get_move_revoke_failures();
    int64_t get_evict_disk_replica_requests();
    int64_t get_evict_disk_replica_failures();

    // Copy, Move, QueryTask, FetchTasks, MarkTaskToComplete Metrics
    void inc_create_copy_task_requests(int64_t val = 1);
    void inc_create_copy_task_failures(int64_t val = 1);
    void inc_create_move_task_requests(int64_t val = 1);
    void inc_create_move_task_failures(int64_t val = 1);
    void inc_query_task_requests(int64_t val = 1);
    void inc_query_task_failures(int64_t val = 1);
    void inc_fetch_tasks_requests(int64_t val = 1);
    void inc_fetch_tasks_failures(int64_t val = 1);
    void inc_update_task_requests(int64_t val = 1);
    void inc_update_task_failures(int64_t val = 1);

    // Copy, Move, QueryTask, FetchTasks, MarkTaskToComplete Metrics Getters
    int64_t get_create_copy_task_requests();
    int64_t get_create_copy_task_failures();
    int64_t get_create_move_task_requests();
    int64_t get_create_move_task_failures();
    int64_t get_query_task_requests();
    int64_t get_query_task_failures();
    int64_t get_fetch_tasks_requests();
    int64_t get_fetch_tasks_failures();
    int64_t get_update_task_requests();
    int64_t get_update_task_failures();

    // --- Serialization ---
    /**
     * @brief Serializes all managed metrics into Prometheus text format.
     * @return A string containing the metrics in Prometheus format.
     */
    std::string serialize_metrics();

    /**
     * @brief Generates a concise, human-readable summary of key metrics.
     * @return A string containing the formatted summary.
     */
    std::string get_summary_string();
    std::string get_summary_string_and_update_snapshot();

   private:
    // --- Private Constructor & Destructor ---
    MasterMetricManager();
    ~MasterMetricManager() = default;

    // Update all metrics once to ensure zero values are serialized
    void update_metrics_for_zero_output();
    std::string get_summary_string(bool update_summary_snapshot);

    struct SummaryCounters {
        int64_t exist_keys = 0;
        int64_t exist_key_fails = 0;
        int64_t put_starts = 0;
        int64_t put_start_fails = 0;
        int64_t put_start_alloc_fails = 0;
        int64_t put_start_partial_allocs = 0;
        int64_t put_ends = 0;
        int64_t put_end_fails = 0;
        int64_t put_revoke_requests = 0;
        int64_t put_revoke_fails = 0;
        int64_t get_replicas = 0;
        int64_t get_replica_fails = 0;
        int64_t removes = 0;
        int64_t remove_fails = 0;
        int64_t remove_all = 0;
        int64_t remove_all_fails = 0;
        int64_t create_move_tasks = 0;
        int64_t create_move_task_fails = 0;
        int64_t create_copy_tasks = 0;
        int64_t create_copy_task_fails = 0;
        int64_t query_tasks = 0;
        int64_t query_task_fails = 0;
        int64_t fetch_tasks = 0;
        int64_t fetch_task_fails = 0;
        int64_t copy_starts = 0;
        int64_t copy_start_fails = 0;
        int64_t copy_ends = 0;
        int64_t copy_end_fails = 0;
        int64_t copy_revokes = 0;
        int64_t copy_revoke_fails = 0;
        int64_t move_starts = 0;
        int64_t move_start_fails = 0;
        int64_t move_ends = 0;
        int64_t move_end_fails = 0;
        int64_t move_revokes = 0;
        int64_t move_revoke_fails = 0;
        int64_t evict_disk_replicas = 0;
        int64_t evict_disk_replica_fails = 0;
        int64_t batch_put_start_requests = 0;
        int64_t batch_put_start_fails = 0;
        int64_t batch_put_start_partial_successes = 0;
        int64_t batch_put_start_items = 0;
        int64_t batch_put_start_failed_items = 0;
        int64_t batch_put_end_requests = 0;
        int64_t batch_put_end_fails = 0;
        int64_t batch_put_end_partial_successes = 0;
        int64_t batch_put_end_items = 0;
        int64_t batch_put_end_failed_items = 0;
        int64_t batch_put_revoke_requests = 0;
        int64_t batch_put_revoke_fails = 0;
        int64_t batch_put_revoke_partial_successes = 0;
        int64_t batch_put_revoke_items = 0;
        int64_t batch_put_revoke_failed_items = 0;
        int64_t batch_get_replica_list_requests = 0;
        int64_t batch_get_replica_list_fails = 0;
        int64_t batch_get_replica_list_partial_successes = 0;
        int64_t batch_get_replica_list_items = 0;
        int64_t batch_get_replica_list_failed_items = 0;
        int64_t batch_exist_key_requests = 0;
        int64_t batch_exist_key_fails = 0;
        int64_t batch_exist_key_partial_successes = 0;
        int64_t batch_exist_key_items = 0;
        int64_t batch_exist_key_failed_items = 0;
        int64_t batch_query_ip_requests = 0;
        int64_t batch_query_ip_fails = 0;
        int64_t batch_query_ip_partial_successes = 0;
        int64_t batch_query_ip_items = 0;
        int64_t batch_query_ip_failed_items = 0;
        int64_t batch_replica_clear_requests = 0;
        int64_t batch_replica_clear_fails = 0;
        int64_t batch_replica_clear_partial_successes = 0;
        int64_t batch_replica_clear_items = 0;
        int64_t batch_replica_clear_failed_items = 0;
        int64_t eviction_success = 0;
        int64_t eviction_attempts = 0;
        int64_t evicted_key_count = 0;
        int64_t evicted_size = 0;
        int64_t mem_eviction_success = 0;
        int64_t mem_eviction_attempts = 0;
        int64_t mem_evicted_key_count = 0;
        int64_t mem_evicted_size = 0;
        int64_t nof_eviction_success = 0;
        int64_t nof_eviction_attempts = 0;
        int64_t nof_evicted_key_count = 0;
        int64_t nof_evicted_size = 0;
        int64_t ping = 0;
        int64_t ping_fails = 0;
        int64_t mark_task_to_complete_requests = 0;
        int64_t mark_task_to_complete_fails = 0;
    };

    struct SummarySnapshot {
        bool initialized = false;
        std::chrono::steady_clock::time_point timestamp;
        SummaryCounters counters;
    };

    // --- Metric Members ---
    std::mutex summary_snapshot_mutex_;
    SummarySnapshot summary_snapshot_;

    std::mutex storage_projection_mutex_;
    std::set<std::string> projected_mem_segments_;
    std::set<std::string> projected_nof_segments_;
    std::set<std::string> projected_ram_segments_;
    std::set<std::string> projected_cxl_segments_;

    AllocatorMetric allocator_metric_;

    // Memory Storage Metrics
    ylt::metric::gauge_t
        mem_allocated_size_;  // Overall memory usage update for gauge
    ylt::metric::gauge_t
        mem_total_capacity_;  // Overall memory capacity update for gauge
    ylt::metric::dynamic_gauge_1t
        mem_allocated_size_per_segment_;  // Segment memory usage update for
                                          // gauge
    ylt::metric::dynamic_gauge_1t
        mem_total_capacity_per_segment_;  // Segment memory capacity update for
                                          // gauge

    // NoF Segment Metrics
    ylt::metric::gauge_t
        nof_allocated_size_;  // Overall NoF SSD usage update for gauge
    ylt::metric::gauge_t
        nof_total_capacity_;  // Overall NoF SSD capacity update for gauge
    ylt::metric::dynamic_gauge_1t
        nof_allocated_size_per_segment_;  // NoF segment usage update for
                                          // gauge
    ylt::metric::dynamic_gauge_1t
        nof_total_capacity_per_segment_;  // NoF segment capacity update for
                                          // gauge

    // File Storage Metrics
    ylt::metric::gauge_t file_allocated_size_;
    ylt::metric::gauge_t file_total_capacity_;
    std::atomic<bool> dfs_capacity_unlimited_{false};

    // DRAM Storage Metrics
    ylt::metric::gauge_t dram_allocated_size_;
    ylt::metric::gauge_t dram_total_capacity_;
    ylt::metric::dynamic_gauge_1t dram_allocated_size_per_segment_;
    ylt::metric::dynamic_gauge_1t dram_total_capacity_per_segment_;

    // CXL Storage Metrics
    ylt::metric::gauge_t cxl_allocated_size_;
    ylt::metric::gauge_t cxl_total_capacity_;
    ylt::metric::dynamic_gauge_1t cxl_allocated_size_per_segment_;
    ylt::metric::dynamic_gauge_1t cxl_total_capacity_per_segment_;

    // DFS Allocator Metrics
    ylt::metric::gauge_t dfs_allocated_size_;
    ylt::metric::gauge_t dfs_total_capacity_;
    ylt::metric::gauge_t dfs_file_count_;

    // Key/Value Metrics
    ylt::metric::gauge_t key_count_;
    ylt::metric::gauge_t soft_pin_key_count_;
    ylt::metric::histogram_t value_size_distribution_;

    // Key Group Metrics
    static constexpr size_t kMaxKeyGroups = 32;
    struct KeyGroupRule {
        enum class Match { kPrefix, kSuffix, kContains };
        Match match;
        std::string pattern;
        uint8_t group;
    };
    std::vector<KeyGroupRule> key_group_rules_;
    // The last entry is "other".
    std::vector<std::string> key_group_names_;
    ylt::metric::dynamic_gauge_1t key_count_by_group_;
    ylt::metric::dynamic_gauge_1t value_bytes_by_group_;

    // Cluster Metrics
    ylt::metric::gauge_t active_clients_;
    ylt::metric::gauge_t client_liveness_active_clients_;
    ylt::metric::gauge_t client_liveness_suspected_clients_;
    ylt::metric::gauge_t client_liveness_offline_clients_;
    ylt::metric::counter_t client_liveness_suspected_transitions_;
    ylt::metric::counter_t client_liveness_recoveries_;
    ylt::metric::counter_t client_liveness_offline_transitions_;
    ylt::metric::gauge_t pending_client_offboarding_jobs_metric_;
    ylt::metric::histogram_t client_offboarding_duration_ms_;
    ylt::metric::counter_t client_offboarding_retries_;
    ylt::metric::counter_t client_offboarding_alerts_;

    // Operation Statistics
    ylt::metric::counter_t put_start_requests_;
    ylt::metric::counter_t put_start_failures_;
    ylt::metric::counter_t put_start_object_already_exists_;
    ylt::metric::counter_t put_start_alloc_failures_;
    ylt::metric::counter_t put_start_partial_allocations_;
    ylt::metric::counter_t put_end_requests_;
    ylt::metric::counter_t put_end_failures_;
    ylt::metric::counter_t put_revoke_requests_;
    ylt::metric::counter_t put_revoke_failures_;
    ylt::metric::counter_t get_replica_list_requests_;
    ylt::metric::counter_t get_replica_list_failures_;
    ylt::metric::counter_t get_replica_list_by_regex_requests_;
    ylt::metric::counter_t get_replica_list_by_regex_failures_;
    ylt::metric::counter_t exist_key_requests_;
    ylt::metric::counter_t exist_key_failures_;
    ylt::metric::counter_t remove_requests_;
    ylt::metric::counter_t remove_failures_;
    ylt::metric::counter_t remove_by_prefixes_requests_;
    ylt::metric::counter_t remove_by_prefixes_failures_;
    ylt::metric::counter_t remove_by_regex_requests_;
    ylt::metric::counter_t remove_by_regex_failures_;
    ylt::metric::counter_t remove_all_requests_;
    ylt::metric::counter_t remove_all_failures_;
    ylt::metric::counter_t mount_segment_requests_;
    ylt::metric::counter_t mount_segment_failures_;
    ylt::metric::counter_t unmount_segment_requests_;
    ylt::metric::counter_t unmount_segment_failures_;
    ylt::metric::counter_t remount_segment_requests_;
    ylt::metric::counter_t remount_segment_failures_;
    ylt::metric::counter_t mount_nof_segment_requests_;
    ylt::metric::counter_t mount_nof_segment_failures_;
    ylt::metric::counter_t unmount_nof_segment_requests_;
    ylt::metric::counter_t unmount_nof_segment_failures_;
    ylt::metric::counter_t remount_nof_segment_requests_;
    ylt::metric::counter_t remount_nof_segment_failures_;
    ylt::metric::counter_t ping_requests_;
    ylt::metric::counter_t ping_failures_;
    ylt::metric::counter_t nof_heartbeat_success_total_;
    ylt::metric::counter_t nof_heartbeat_failure_total_;
    ylt::metric::counter_t nof_heartbeat_timeout_total_;
    ylt::metric::counter_t nof_segments_unmounted_by_heartbeat_total_;
    ylt::metric::histogram_t nof_heartbeat_probe_latency_ms_;

    // Batch Operation Statistics
    ylt::metric::counter_t batch_exist_key_requests_;
    ylt::metric::counter_t batch_exist_key_failures_;
    ylt::metric::counter_t batch_exist_key_partial_successes_;
    ylt::metric::counter_t batch_exist_key_items_;
    ylt::metric::counter_t batch_exist_key_failed_items_;
    ylt::metric::counter_t batch_query_ip_requests_;
    ylt::metric::counter_t batch_query_ip_failures_;
    ylt::metric::counter_t batch_query_ip_partial_successes_;
    ylt::metric::counter_t batch_query_ip_items_;
    ylt::metric::counter_t batch_query_ip_failed_items_;
    ylt::metric::counter_t batch_replica_clear_requests_;
    ylt::metric::counter_t batch_replica_clear_failures_;
    ylt::metric::counter_t batch_replica_clear_partial_successes_;
    ylt::metric::counter_t batch_replica_clear_items_;
    ylt::metric::counter_t batch_replica_clear_failed_items_;
    ylt::metric::counter_t batch_get_replica_list_requests_;
    ylt::metric::counter_t batch_get_replica_list_failures_;
    ylt::metric::counter_t batch_get_replica_list_partial_successes_;
    ylt::metric::counter_t batch_get_replica_list_items_;
    ylt::metric::counter_t batch_get_replica_list_failed_items_;
    ylt::metric::counter_t batch_put_start_requests_;
    ylt::metric::counter_t batch_put_start_failures_;
    ylt::metric::counter_t batch_put_start_object_already_exists_;
    ylt::metric::counter_t batch_put_start_partial_successes_;
    ylt::metric::counter_t batch_put_start_items_;
    ylt::metric::counter_t batch_put_start_failed_items_;
    ylt::metric::counter_t batch_put_end_requests_;
    ylt::metric::counter_t batch_put_end_failures_;
    ylt::metric::counter_t batch_put_end_partial_successes_;
    ylt::metric::counter_t batch_put_end_items_;
    ylt::metric::counter_t batch_put_end_failed_items_;
    ylt::metric::counter_t batch_put_revoke_requests_;
    ylt::metric::counter_t batch_put_revoke_failures_;
    ylt::metric::counter_t batch_put_revoke_partial_successes_;
    ylt::metric::counter_t batch_put_revoke_items_;
    ylt::metric::counter_t batch_put_revoke_failed_items_;

    // Store-observed cache reuse statistics. These counters do not represent
    // end-to-end request/token-level cache hit ratio.
    ylt::metric::counter_t mem_cache_hit_nums_;
    ylt::metric::counter_t file_cache_hit_nums_;
    ylt::metric::counter_t mem_cache_hit_bytes_;
    ylt::metric::counter_t file_cache_hit_bytes_;
    ylt::metric::gauge_t mem_cache_nums_;
    ylt::metric::gauge_t file_cache_nums_;

    ylt::metric::counter_t valid_get_nums_;
    ylt::metric::counter_t total_get_nums_;

    static const inline std::unordered_map<CacheHitStat, std::string>
        stat_names_ = {{CacheHitStat::MEMORY_HITS, "memory_hits"},
                       {CacheHitStat::SSD_HITS, "ssd_hits"},
                       {CacheHitStat::MEMORY_TOTAL, "memory_total"},
                       {CacheHitStat::SSD_TOTAL, "ssd_total"},
                       {CacheHitStat::MEMORY_HIT_RATE, "memory_hit_rate"},
                       {CacheHitStat::SSD_HIT_RATE, "ssd_hit_rate"},
                       {CacheHitStat::OVERALL_HIT_RATE, "overall_hit_rate"},
                       {CacheHitStat::VALID_GET_RATE, "valid_get_rate"}};

    // Eviction Metrics
    // total eviction metrics
    ylt::metric::counter_t eviction_success_;
    ylt::metric::counter_t eviction_attempts_;
    ylt::metric::counter_t evicted_key_count_;
    ylt::metric::counter_t evicted_size_;
    // mem eviction metrics
    ylt::metric::counter_t mem_eviction_success_;
    ylt::metric::counter_t mem_eviction_attempts_;
    ylt::metric::counter_t mem_evicted_key_count_;
    ylt::metric::counter_t mem_evicted_size_;
    // nof eviction metrics
    ylt::metric::counter_t nof_eviction_success_;
    ylt::metric::counter_t nof_eviction_attempts_;
    ylt::metric::counter_t nof_evicted_key_count_;
    ylt::metric::counter_t nof_evicted_size_;

    // PutStart Discard Metrics
    ylt::metric::counter_t put_start_discard_cnt_;
    ylt::metric::counter_t put_start_release_cnt_;
    ylt::metric::gauge_t put_start_discarded_staging_size_;

    // Promotion-on-hit Metrics
    ylt::metric::gauge_t promotion_in_flight_metric_;
    ylt::metric::counter_t promotion_admitted_;
    ylt::metric::counter_t promotion_completed_;
    ylt::metric::counter_t promotion_completed_bytes_;
    ylt::metric::counter_t promotion_expired_;
    ylt::metric::counter_t promotion_failed_;
    ylt::metric::counter_t promotion_execution_gave_up_;
    ylt::metric::counter_t promotion_cancelled_;
    ylt::metric::counter_t promotion_rejected_frequency_;
    ylt::metric::counter_t promotion_rejected_watermark_;
    ylt::metric::counter_t promotion_rejected_cap_;
    // Promotion retry candidate metrics
    ylt::metric::counter_t promotion_candidate_recorded_;
    ylt::metric::counter_t promotion_candidate_admitted_;
    ylt::metric::counter_t promotion_candidate_admission_rejected_;
    ylt::metric::counter_t promotion_candidate_expired_evaluated_;
    ylt::metric::counter_t promotion_candidate_expired_unevaluated_;
    ylt::metric::counter_t promotion_candidate_dropped_limit_;

    ylt::metric::dynamic_counter_2t tenant_quota_reject_total_;
    ylt::metric::dynamic_counter_1t tenant_evict_bytes_total_;
    ylt::metric::dynamic_counter_1t standby_restore_rejected_objects_total_;

    // SSD Offload Task Metrics
    ylt::metric::dynamic_counter_1t offload_enqueued_total_;
    ylt::metric::dynamic_counter_1t offload_completed_total_;
    ylt::metric::dynamic_counter_1t offload_failed_total_;
    ylt::metric::dynamic_counter_1t offload_cancelled_total_;
    ylt::metric::dynamic_counter_1t offload_enqueue_rejected_total_;
    ylt::metric::gauge_t offload_evict_pending_bytes_;
    ylt::metric::gauge_t offload_evict_pending_objects_;
    ylt::metric::gauge_t offload_evict_stalled_bytes_;
    ylt::metric::counter_t offload_evict_no_room_total_;
    ylt::metric::counter_t offload_evict_freed_total_;
    ylt::metric::counter_t offload_evict_freed_bytes_total_;
    ylt::metric::dynamic_counter_1t offload_evict_kept_total_;
    ylt::metric::dynamic_counter_1t offload_evict_round_skipped_total_;
    ylt::metric::counter_t offload_evict_stale_landings_total_;
    ylt::metric::counter_t offload_evict_detached_total_;
    ylt::metric::counter_t offload_evict_waited_for_frees_total_;
    ylt::metric::histogram_t offload_evict_write_latency_ms_;
    ylt::metric::histogram_t offload_evict_free_latency_ms_;
    ylt::metric::counter_t offload_evict_lease_wait_total_;

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
    ylt::metric::counter_t copy_start_requests_;
    ylt::metric::counter_t copy_start_failures_;
    ylt::metric::counter_t copy_end_requests_;
    ylt::metric::counter_t copy_end_failures_;
    ylt::metric::counter_t copy_revoke_requests_;
    ylt::metric::counter_t copy_revoke_failures_;
    ylt::metric::counter_t move_start_requests_;
    ylt::metric::counter_t move_start_failures_;
    ylt::metric::counter_t move_end_requests_;
    ylt::metric::counter_t move_end_failures_;
    ylt::metric::counter_t move_revoke_requests_;
    ylt::metric::counter_t move_revoke_failures_;
    ylt::metric::counter_t evict_disk_replica_requests_;
    ylt::metric::counter_t evict_disk_replica_failures_;

    // Copy and Move, FetchTasks, MarkTaskToComplete Metrics
    ylt::metric::counter_t create_copy_task_requests_;
    ylt::metric::counter_t create_copy_task_failures_;
    ylt::metric::counter_t create_move_task_requests_;
    ylt::metric::counter_t create_move_task_failures_;
    ylt::metric::counter_t query_task_requests_;
    ylt::metric::counter_t query_task_failures_;
    ylt::metric::counter_t fetch_tasks_requests_;
    ylt::metric::counter_t fetch_tasks_failures_;
    ylt::metric::counter_t mark_task_to_complete_requests_;
    ylt::metric::counter_t mark_task_to_complete_failures_;

    ylt::metric::dynamic_gauge_1t weight_revisions_by_availability_;
    ylt::metric::dynamic_gauge_1t weight_revisions_by_residency_;
    ylt::metric::gauge_t weight_active_leases_;
    ylt::metric::gauge_t weight_pending_operations_;
    ylt::metric::gauge_t weight_oldest_operation_age_ms_;
    ylt::metric::counter_t weight_reconciliation_failures_;

    // Build Info Metric
    // Prometheus "info" pattern: the value carries no meaning and is always 1,
    // the version strings are exposed as labels so dashboards and alerts can
    // group or filter by the running build. The label values are compile-time
    // constants, so this is a single-series gauge with static labels rather
    // than a dynamic-label metric.
    // Shares the `mooncake_build_info` name with the client-side metric; the
    // two are told apart by the scrape target's job/instance labels.
    ylt::metric::gauge_t build_info_;
};

}  // namespace mooncake
