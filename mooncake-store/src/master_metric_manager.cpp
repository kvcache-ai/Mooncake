#include "master_metric_manager.h"

#include <algorithm>
#include <array>
#include <glog/logging.h>
#include <cstdint>
#include <iomanip>  // For std::fixed, std::setprecision
#include <limits>   // For std::numeric_limits
#include <sstream>  // For string building during serialization
#include <vector>   // Required by histogram serialization
#include <cmath>
#include <stdexcept>

#include "common/byte_size.h"
#include "segment/usage.h"
#include "version.h"
#include "weight_metadata_store.h"

namespace mooncake {

// --- Singleton Instance ---
MasterMetricManager& MasterMetricManager::instance() {
    // Guaranteed to be lazy initialized and thread-safe in C++11+
    static MasterMetricManager static_instance;
    return static_instance;
}

// --- Constructor ---
MasterMetricManager::MasterMetricManager()
    // Initialize Gauges
    : mem_allocated_size_(
          "master_allocated_bytes",
          "Total memory bytes currently allocated across all segments"),
      mem_total_capacity_("master_total_capacity_bytes",
                          "Total memory capacity across all mounted segments"),
      mem_allocated_size_per_segment_(
          "segment_allocated_bytes",
          "Total memory bytes currently allocated of the segment", {"segment"}),
      mem_total_capacity_per_segment_(
          "segment_total_capacity_bytes",
          "Total memory capacity of the mounted segment", {"segment"}),
      nof_allocated_size_(
          "master_nof_allocated_bytes",
          "Total nof ssd bytes currently allocated across all segments"),
      nof_total_capacity_("master_total_nof_capacity_bytes",
                          "Total nof ssd capacity across all mounted segments"),
      nof_allocated_size_per_segment_(
          "nof_segment_allocated_bytes",
          "Total nof ssd bytes currently allocated of the segment",
          {"segment"}),
      nof_total_capacity_per_segment_(
          "nof_segment_total_capacity_bytes",
          "Total nof ssd capacity of the mounted segment", {"segment"}),
      file_allocated_size_(
          "master_allocated_file_size_bytes",
          "Total bytes currently allocated for file storage in 3fs/nfs"),
      file_total_capacity_("master_total_file_capacity_bytes",
                           "Total capacity for file storage in 3fs/nfs"),
      dram_allocated_size_(
          "master_allocated_dram_bytes",
          "Total bytes currently allocated across all dram segments"),
      dram_total_capacity_("master_total_dram_capacity_bytes",
                           "Total dram capacity across all mounted segments"),
      dram_allocated_size_per_segment_(
          "segment_allocated_dram_bytes",
          "Total dram bytes currently allocated of the segment", {"segment"}),
      dram_total_capacity_per_segment_(
          "segment_total_dram_capacity_bytes",
          "Total dram capacity of the mounted segment", {"segment"}),
      cxl_allocated_size_(
          "master_allocated_cxl_bytes",
          "Total bytes currently allocated across all cxl segments"),
      cxl_total_capacity_("master_total_cxl_capacity_bytes",
                          "Total cxl capacity across all mounted segments"),
      cxl_allocated_size_per_segment_(
          "segment_allocated_cxl_bytes",
          "Total cxl bytes currently allocated of the segment", {"segment"}),
      cxl_total_capacity_per_segment_(
          "segment_total_cxl_capacity_bytes",
          "Total cxl capacity of the mounted segment", {"segment"}),
      dfs_allocated_size_("master_dfs_allocated_bytes",
                          "Total bytes currently allocated by the DFS "
                          "allocator (shard/bucket mode)"),
      dfs_total_capacity_("master_dfs_total_capacity_bytes",
                          "Total capacity of the DFS allocator "
                          "(shard/bucket mode)"),
      dfs_file_count_("master_dfs_file_count",
                      "Number of DFS backing files (shard files in shard "
                      "mode, bucket files in bucket mode)"),
      key_count_("master_key_count",
                 "Total number of keys managed by the master"),
      soft_pin_key_count_(
          "master_soft_pin_key_count",
          "Total number of soft-pinned keys managed by the master"),
      // Initialize Histogram (4KB, 64KB, 256KB, 1MB, 4MB, 16MB, 64MB)
      value_size_distribution_(
          "master_value_size_bytes", "Distribution of object value sizes",
          {4096, 65536, 262144, 1048576, 4194304, 16777216, 67108864}),
      key_count_by_group_(
          "master_key_count_by_group",
          "Total number of keys managed by the master, by configured key group",
          {"group"}),
      value_bytes_by_group_(
          "master_value_bytes_by_group",
          "Total logical value bytes of the keys managed by the master, by "
          "configured key group; counted once per key regardless of replicas",
          {"group"}),
      // Initialize cluster metrics
      active_clients_("master_active_clients",
                      "Total number of active clients"),
      client_liveness_active_clients_(
          "master_client_liveness_active_clients",
          "Store Client liveness records currently Active"),
      client_liveness_suspected_clients_(
          "master_client_liveness_suspected_clients",
          "Store Client liveness records currently Suspected"),
      client_liveness_offline_clients_(
          "master_client_liveness_offline_clients",
          "Store Client liveness records currently Offline"),
      client_liveness_suspected_transitions_(
          "master_client_liveness_suspected_transitions_total",
          "Store Client Active to Suspected transitions"),
      client_liveness_recoveries_(
          "master_client_liveness_recoveries_total",
          "Store Client Suspected to Active recoveries"),
      client_liveness_offline_transitions_(
          "master_client_liveness_offline_transitions_total",
          "Store Client Suspected to Offline transitions"),
      pending_client_offboarding_jobs_metric_(
          "master_client_offboarding_queue_depth",
          "Queued or running Store Client offboarding jobs"),
      client_offboarding_duration_ms_(
          "master_client_offboarding_duration_ms",
          "Asynchronous Store Client offboarding duration in milliseconds",
          {1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 30000}),
      client_offboarding_retries_("master_client_offboarding_retries_total",
                                  "Retried Store Client offboarding attempts"),
      client_offboarding_alerts_(
          "master_client_offboarding_alerts_total",
          "Offboarding retries at or above the operator alert threshold"),

      // Initialize Request Counters
      put_start_requests_("master_put_start_requests_total",
                          "Total number of PutStart requests received"),
      put_start_failures_("master_put_start_failures_total",
                          "Total number of failed PutStart requests"),
      put_start_object_already_exists_(
          "master_put_start_object_already_exists_total",
          "Total PutStart requests returning "
          "OBJECT_ALREADY_EXISTS"),
      put_start_alloc_failures_(
          "master_put_start_alloc_failures_total",
          "Total number of PutStart failures caused by replica allocation "
          "failure"),
      put_start_partial_allocations_(
          "master_put_start_partial_allocations_total",
          "Total number of PutStart requests that succeeded with fewer "
          "replicas than requested (best-effort degradation)"),
      put_end_requests_("master_put_end_requests_total",
                        "Total number of PutEnd requests received"),
      put_end_failures_("master_put_end_failures_total",
                        "Total number of failed PutEnd requests"),
      put_revoke_requests_("master_put_revoke_requests_total",
                           "Total number of PutRevoke requests received"),
      put_revoke_failures_("master_put_revoke_failures_total",
                           "Total number of failed PutRevoke requests"),
      get_replica_list_requests_(
          "master_get_replica_list_requests_total",
          "Total number of GetReplicaList requests received"),
      get_replica_list_failures_(
          "master_get_replica_list_failures_total",
          "Total number of failed GetReplicaList requests"),
      get_replica_list_by_regex_requests_(
          "master_get_replica_list_by_regex_requests_total",
          "Total number of GetReplicaListByRegex requests received"),
      get_replica_list_by_regex_failures_(
          "master_get_replica_list_by_regex_failures_total",
          "Total number of failed GetReplicaListByRegex requests"),
      exist_key_requests_("master_exist_key_requests_total",
                          "Total number of ExistKey requests received"),
      exist_key_failures_("master_exist_key_failures_total",
                          "Total number of failed ExistKey requests"),
      remove_requests_("master_remove_requests_total",
                       "Total number of Remove requests received"),
      remove_failures_("master_remove_failures_total",
                       "Total number of failed Remove requests"),
      remove_by_prefixes_requests_(
          "master_remove_by_prefixes_requests_total",
          "Total number of RemoveByPrefixes requests received"),
      remove_by_prefixes_failures_(
          "master_remove_by_prefixes_failures_total",
          "Total number of failed RemoveByPrefixes requests"),
      remove_by_regex_requests_(
          "master_remove_by_regex_requests_total",
          "Total number of RemoveByRegex requests received"),
      remove_by_regex_failures_(
          "master_remove_by_regex_failures_total",
          "Total number of failed RemoveByRegex requests"),
      remove_all_requests_("master_remove_all_requests_total",
                           "Total number of Remove all requests received"),
      remove_all_failures_("master_remove_all_failures_total",
                           "Total number of failed Remove all requests"),

      mount_segment_requests_("master_mount_segment_requests_total",
                              "Total number of MountSegment requests received"),
      mount_segment_failures_("master_mount_segment_failures_total",
                              "Total number of failed MountSegment requests"),
      unmount_segment_requests_(
          "master_unmount_segment_requests_total",
          "Total number of UnmountSegment requests received"),
      unmount_segment_failures_(
          "master_unmount_segment_failures_total",
          "Total number of failed UnmountSegment requests"),
      remount_segment_requests_(
          "master_remount_segment_requests_total",
          "Total number of RemountSegment requests received"),
      remount_segment_failures_(
          "master_remount_segment_failures_total",
          "Total number of failed RemountSegment requests"),
      mount_nof_segment_requests_(
          "master_mount_nof_segment_requests_total",
          "Total number of MountNoFSegment requests received"),
      mount_nof_segment_failures_(
          "master_mount_nof_segment_failures_total",
          "Total number of failed MountNoFSegment requests"),
      unmount_nof_segment_requests_(
          "master_unmount_nof_segment_requests_total",
          "Total number of UnmountNoFSegment requests received"),
      unmount_nof_segment_failures_(
          "master_unmount_nof_segment_failures_total",
          "Total number of failed UnmountNoFSegment requests"),
      remount_nof_segment_requests_(
          "master_remount_nof_segment_requests_total",
          "Total number of RemountNoFSegment requests received"),
      remount_nof_segment_failures_(
          "master_remount_nof_segment_failures_total",
          "Total number of failed RemountNoFSegment requests"),
      ping_requests_("master_ping_requests_total",
                     "Total number of ping requests received"),
      ping_failures_("master_ping_failures_total",
                     "Total number of failed ping requests"),
      nof_heartbeat_success_total_(
          "master_nof_heartbeat_success_total",
          "Total number of successful NoF heartbeat probes"),
      nof_heartbeat_failure_total_(
          "master_nof_heartbeat_failure_total",
          "Total number of failed NoF heartbeat probes"),
      nof_heartbeat_timeout_total_(
          "master_nof_heartbeat_timeout_total",
          "Total number of timed out NoF heartbeat probes"),
      nof_segments_unmounted_by_heartbeat_total_(
          "master_nof_segments_unmounted_by_heartbeat_total",
          "Total number of NoF segments unmounted due to heartbeat failures"),
      nof_heartbeat_probe_latency_ms_(
          "master_nof_heartbeat_probe_latency_ms",
          "Latency distribution of NoF heartbeat probes in milliseconds",
          {1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000}),

      // Initialize Batch Request Counters
      batch_exist_key_requests_(
          "master_batch_exist_key_requests_total",
          "Total number of BatchExistKey requests received"),
      batch_exist_key_failures_(
          "master_batch_exist_key_failures_total",
          "Total number of failed BatchExistKey requests"),
      batch_exist_key_partial_successes_(
          "master_batch_exist_key_partial_successes_total",
          "Total number of partially successful BatchExistKey requests"),
      batch_exist_key_items_(
          "master_batch_exist_key_items_total",
          "Total number of items processed in BatchExistKey requests"),
      batch_exist_key_failed_items_(
          "master_batch_exist_key_failed_items_total",
          "Total number of failed items in BatchExistKey requests"),
      batch_query_ip_requests_(
          "master_batch_query_ip_requests_total",
          "Total number of BatchQueryIp requests received"),
      batch_query_ip_failures_("master_batch_query_ip_failures_total",
                               "Total number of failed BatchQueryIp requests"),
      batch_query_ip_partial_successes_(
          "master_batch_query_ip_partial_successes_total",
          "Total number of partially successful BatchQueryIp requests"),
      batch_query_ip_items_(
          "master_batch_query_ip_items_total",
          "Total number of items processed in BatchQueryIp requests"),
      batch_query_ip_failed_items_(
          "master_batch_query_ip_failed_items_total",
          "Total number of failed items in BatchQueryIp requests"),
      batch_replica_clear_requests_(
          "master_batch_replica_clear_requests_total",
          "Total number of BatchReplicaClear requests received"),
      batch_replica_clear_failures_(
          "master_batch_replica_clear_failures_total",
          "Total number of failed BatchReplicaClear requests"),
      batch_replica_clear_partial_successes_(
          "master_batch_replica_clear_partial_successes_total",
          "Total number of partially successful BatchReplicaClear requests"),
      batch_replica_clear_items_(
          "master_batch_replica_clear_items_total",
          "Total number of items processed in BatchReplicaClear requests"),
      batch_replica_clear_failed_items_(
          "master_batch_replica_clear_failed_items_total",
          "Total number of failed items in BatchReplicaClear requests"),
      batch_get_replica_list_requests_(
          "master_batch_get_replica_list_requests_total",
          "Total number of BatchGetReplicaList requests received"),
      batch_get_replica_list_failures_(
          "master_batch_get_replica_list_failures_total",
          "Total number of failed BatchGetReplicaList requests"),
      batch_get_replica_list_partial_successes_(
          "master_batch_get_replica_list_partial_successes_total",
          "Total number of partially successful BatchGetReplicaList requests"),
      batch_get_replica_list_items_(
          "master_batch_get_replica_list_items_total",
          "Total number of items processed in BatchGetReplicaList requests"),
      batch_get_replica_list_failed_items_(
          "master_batch_get_replica_list_failed_items_total",
          "Total number of failed items in BatchGetReplicaList requests"),
      batch_put_start_requests_(
          "master_batch_put_start_requests_total",
          "Total number of BatchPutStart requests received"),
      batch_put_start_failures_(
          "master_batch_put_start_failures_total",
          "Total number of failed BatchPutStart requests"),
      batch_put_start_object_already_exists_(
          "master_batch_put_start_object_already_exists_total",
          "Total BatchPutStart response items with OBJECT_ALREADY_EXISTS"),
      batch_put_start_partial_successes_(
          "master_batch_put_start_partial_successes_total",
          "Total number of partially successful BatchPutStart requests"),
      batch_put_start_items_(
          "master_batch_put_start_items_total",
          "Total number of items processed in BatchPutStart requests"),
      batch_put_start_failed_items_(
          "master_batch_put_start_failed_items_total",
          "Total number of failed items in BatchPutStart requests"),
      batch_put_end_requests_("master_batch_put_end_requests_total",
                              "Total number of BatchPutEnd requests received"),
      batch_put_end_failures_("master_batch_put_end_failures_total",
                              "Total number of failed BatchPutEnd requests"),
      batch_put_end_partial_successes_(
          "master_batch_put_end_partial_successes_total",
          "Total number of partially successful BatchPutEnd requests"),
      batch_put_end_items_(
          "master_batch_put_end_items_total",
          "Total number of items processed in BatchPutEnd requests"),
      batch_put_end_failed_items_(
          "master_batch_put_end_failed_items_total",
          "Total number of failed items in BatchPutEnd requests"),
      batch_put_revoke_requests_(
          "master_batch_put_revoke_requests_total",
          "Total number of BatchPutRevoke requests received"),
      batch_put_revoke_failures_(
          "master_batch_put_revoke_failures_total",
          "Total number of failed BatchPutRevoke requests"),
      batch_put_revoke_partial_successes_(
          "master_batch_put_revoke_partial_successes_total",
          "Total number of partially successful BatchPutRevoke requests"),
      batch_put_revoke_items_(
          "master_batch_put_revoke_items_total",
          "Total number of items processed in BatchPutRevoke requests"),
      batch_put_revoke_failed_items_(
          "master_batch_put_revoke_failed_items_total",
          "Total number of failed items in BatchPutRevoke requests"),

      // Initialize Store-observed cache reuse metrics. These are not
      // end-to-end request/token-level cache hit ratio metrics.
      mem_cache_hit_nums_("mem_cache_hit_nums_",
                          "Total number of GetReplicaList results served from "
                          "the memory pool"),
      file_cache_hit_nums_("file_cache_hit_nums_",
                           "Total number of GetReplicaList results served from "
                           "the SSD cache"),
      mem_cache_hit_bytes_("mem_cache_hit_bytes_total",
                           "Total bytes of GetReplicaList results served from "
                           "the memory pool"),
      file_cache_hit_bytes_("file_cache_hit_bytes_total",
                            "Total bytes of GetReplicaList results served from "
                            "the SSD cache"),
      mem_cache_nums_("mem_cache_nums_",
                      "Current number of cached values in the memory pool"),
      file_cache_nums_("file_cache_nums_",
                       "Current number of cached values in SSD cache"),
      valid_get_nums_("valid_get_nums_",
                      "Total number of GetReplicaList operations that returned "
                      "at least one completed replica"),
      total_get_nums_("total_get_nums_",
                      "Total number of GetReplicaList operations"),

      // Initialize Eviction Counters
      // total eviction
      eviction_success_("master_successful_evictions_total",
                        "Total number of successful eviction operations"),
      eviction_attempts_("master_attempted_evictions_total",
                         "Total number of attempted eviction operations"),
      evicted_key_count_("master_evicted_key_count",
                         "Total number of keys evicted"),
      evicted_size_("master_evicted_size_bytes",
                    "Total bytes of evicted objects"),
      // mem eviction
      mem_eviction_success_(
          "master_successful_evictions_mem",
          "Total number of successful eviction operations in mem"),
      mem_eviction_attempts_(
          "master_attempted_evictions_mem",
          "Total number of attempted eviction operations in mem"),
      mem_evicted_key_count_("master_evicted_key_count_mem",
                             "Total number of keys evicted in mem"),
      mem_evicted_size_("master_evicted_size_bytes_mem",
                        "Total bytes of evicted objects in mem"),
      // nof eviction
      nof_eviction_success_(
          "master_successful_evictions_nof",
          "Total number of successful eviction operations in nof"),
      nof_eviction_attempts_(
          "master_attempted_evictions_nof",
          "Total number of attempted eviction operations in nof"),
      nof_evicted_key_count_("master_evicted_key_count_nof",
                             "Total number of keys evicted in nof"),
      nof_evicted_size_("master_evicted_size_bytes_nof",
                        "Total bytes of evicted objects in nof"),

      // Initialize Discarded Replicas Counters
      put_start_discard_cnt_("master_put_start_discard_cnt",
                             "Total number of discarded PutStart operations"),
      put_start_release_cnt_("master_put_start_release_cnt",
                             "Total number of released PutStart operations"),
      put_start_discarded_staging_size_(
          "master_put_start_discarded_staging_size",
          "Total size of memory replicas in discarded but not yet released "
          "PutStart operations"),

      // Promotion-on-hit Metrics
      promotion_in_flight_metric_(
          "master_promotion_in_flight",
          "Current number of in-flight L2->L1 promotion tasks"),
      promotion_admitted_(
          "master_promotion_admitted_total",
          "Total promotion tasks admitted past all gates and enqueued"),
      promotion_completed_(
          "master_promotion_completed_total",
          "Total promotion tasks committed via NotifyPromotionSuccess"),
      promotion_completed_bytes_(
          "master_promotion_completed_bytes_total",
          "Total bytes promoted from LOCAL_DISK to MEMORY"),
      promotion_expired_("master_promotion_expired_total",
                         "Total promotion tasks expired via the reaper "
                         "(put_start_release_timeout_sec)"),
      promotion_failed_(
          "master_promotion_failed_total",
          "Total promotion tasks aborted by holder via "
          "NotifyPromotionFailure (holder reported a downstream failure)"),
      promotion_execution_gave_up_(
          "master_promotion_execution_gave_up_total",
          "Total promotion admission chains permanently abandoned after "
          "kMaxPromotionExecutionFailures consecutive execution failures "
          "(self-sustaining cycle stopped; reads can still re-admit)"),
      promotion_cancelled_(
          "master_promotion_cancelled_total",
          "Total promotion tasks removed because the prerequisite went "
          "away: object removal mid-flight (Remove / UpsertStart / etc.), "
          "holder-client expiry (ClearInvalidHandles), or staged replica "
          "lost (NotifyPromotionSuccess committed=false)"),
      promotion_rejected_frequency_(
          "master_promotion_rejected_frequency_total",
          "Promotion attempts rejected because CountMinSketch frequency "
          "was below promotion_admission_threshold"),
      promotion_rejected_watermark_(
          "master_promotion_rejected_watermark_total",
          "Promotion attempts rejected because DRAM was at or above the "
          "eviction high watermark"),
      promotion_rejected_cap_(
          "master_promotion_rejected_cap_total",
          "Promotion attempts rejected because promotion_in_flight was at "
          "promotion_queue_limit"),
      promotion_candidate_recorded_(
          "master_promotion_candidate_recorded_total",
          "New promotion retry candidate entries created"),
      promotion_candidate_admitted_(
          "master_promotion_candidate_admitted_total",
          "Promotion retry candidates successfully queued on background retry"),
      promotion_candidate_admission_rejected_(
          "master_promotion_candidate_admission_rejected_total",
          "Promotion retry candidates that hit a gate again during retry scan"),
      promotion_candidate_expired_evaluated_(
          "master_promotion_candidate_expired_evaluated_total",
          "Promotion retry candidates expired or exhausted during a retry "
          "scan"),
      promotion_candidate_expired_unevaluated_(
          "master_promotion_candidate_expired_unevaluated_total",
          "Promotion retry candidates that aged out before the background "
          "scheduler ever evaluated them (scan budget too small to reach "
          "their shard within the TTL window)"),
      promotion_candidate_dropped_limit_(
          "master_promotion_candidate_dropped_limit_total",
          "Promotion retry candidates dropped at record time because the "
          "global candidate count limit was reached"),
      tenant_quota_reject_total_(
          "mooncake_tenant_quota_reject_total",
          "Total number of tenant quota admission rejects",
          {"tenant_id", "reason"}),
      tenant_evict_bytes_total_(
          "mooncake_tenant_evict_bytes_total",
          "Total bytes evicted by tenant-scoped quota eviction", {"tenant_id"}),
      standby_restore_rejected_objects_total_(
          "mooncake_ha_standby_restore_rejected_objects_total",
          "Standby-restore objects skipped by validation reason", {"reason"}),
      offload_enqueued_total_(
          "master_offload_enqueued_total",
          "SSD offload tasks successfully enqueued (per store worker)",
          {"client_id"}),
      offload_completed_total_(
          "master_offload_completed_total",
          "SSD offload tasks completed (worker reported OK)", {"client_id"}),
      offload_failed_total_("master_offload_failed_total",
                            "SSD offload tasks failed (worker reported NACK)",
                            {"client_id"}),
      offload_cancelled_total_(
          "master_offload_cancelled_total",
          "SSD offload tasks cancelled (preempted before write)",
          {"client_id"}),
      offload_enqueue_rejected_total_(
          "master_offload_enqueue_rejected_total",
          "SSD offload tasks rejected at enqueue (queue full)", {"client_id"}),
      offload_evict_pending_bytes_(
          "master_offload_evict_pending_bytes",
          "Memory queued for SSD offload by eviction whose copy has not "
          "ended yet (--offload_on_evict_async)"),
      offload_evict_pending_objects_(
          "master_offload_evict_pending_objects",
          "Objects queued for SSD offload by eviction whose copy has not "
          "ended yet (--offload_on_evict_async)"),
      offload_evict_stalled_bytes_(
          "master_offload_evict_stalled_bytes",
          "Of master_offload_evict_pending_bytes, the bytes queued to owners "
          "that reported no copy for --offload_on_evict_stall_ms "
          "(--offload_on_evict_async)"),
      offload_evict_no_room_total_(
          "master_offload_evict_no_room_total",
          "Eviction offload pushes refused because an owner had "
          "offloading_queue_limit x offload_cap_ratio offloads in flight, "
          "had stalled, or had its queue full (--offload_on_evict_async)"),
      offload_evict_freed_total_(
          "master_offload_evict_freed_total",
          "Objects whose memory was freed as their eviction offload landed "
          "(--offload_on_evict_async)"),
      offload_evict_freed_bytes_total_(
          "master_offload_evict_freed_bytes_total",
          "Memory freed as eviction offloads landed "
          "(--offload_on_evict_async)"),
      offload_evict_kept_total_(
          "master_offload_evict_kept_total",
          "Landed eviction offloads whose memory stayed, by reason "
          "(--offload_on_evict_async)",
          {"reason"}),
      offload_evict_round_skipped_total_(
          "master_offload_evict_round_skipped_total",
          "Eviction ticks over the watermark that held a round back, by "
          "reason (--offload_on_evict_async)",
          {"reason"}),
      offload_evict_stale_landings_total_(
          "master_offload_evict_stale_landings_total",
          "Copy reports for a copy the master no longer waits for (removed, "
          "replaced, failed or expired); never registered "
          "(--offload_on_evict_async)"),
      offload_evict_detached_total_(
          "master_offload_evict_detached_total",
          "Sources of copies a store had taken, held by those copies until "
          "they end when their object was removed or cleared "
          "(--offload_on_evict_async)"),
      offload_evict_waited_for_frees_total_(
          "master_offload_evict_waited_for_frees_total",
          "Eviction ticks that waited for the offloads in flight to land "
          "instead of queueing another round (--offload_on_evict_async)"),
      offload_evict_write_latency_ms_(
          "master_offload_evict_write_latency_ms",
          "Eviction queued the offload -> SSD copy registered, ms "
          "(--offload_on_evict_async)",
          {1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 20000,
           60000}),
      offload_evict_free_latency_ms_(
          "master_offload_evict_free_latency_ms",
          "Eviction queued the offload -> memory freed as the copy landed, "
          "ms; copies whose memory stayed are not observed "
          "(--offload_on_evict_async)",
          {1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 20000,
           60000}),
      offload_evict_lease_wait_total_(
          "master_offload_evict_lease_wait_total",
          "Landed eviction offloads whose memory stayed because a read lease "
          "was granted while the copy was written; eviction frees it later "
          "(--offload_on_evict_async)"),

      // Initialize CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd,
      // MoveRevoke Counters
      copy_start_requests_("master_copy_start_requests_total",
                           "Total number of CopyStart requests received"),
      copy_start_failures_("master_copy_start_failures_total",
                           "Total number of failed CopyStart requests"),
      copy_end_requests_("master_copy_end_requests_total",
                         "Total number of CopyEnd requests received"),
      copy_end_failures_("master_copy_end_failures_total",
                         "Total number of failed CopyEnd requests"),
      copy_revoke_requests_("master_copy_revoke_requests_total",
                            "Total number of CopyRevoke requests received"),
      copy_revoke_failures_("master_copy_revoke_failures_total",
                            "Total number of failed CopyRevoke requests"),
      move_start_requests_("master_move_start_requests_total",
                           "Total number of MoveStart requests received"),
      move_start_failures_("master_move_start_failures_total",
                           "Total number of failed MoveStart requests"),
      move_end_requests_("master_move_end_requests_total",
                         "Total number of MoveEnd requests received"),
      move_end_failures_("master_move_end_failures_total",
                         "Total number of failed MoveEnd requests"),
      move_revoke_requests_("master_move_revoke_requests_total",
                            "Total number of MoveRevoke requests received"),
      move_revoke_failures_("master_move_revoke_failures_total",
                            "Total number of failed MoveRevoke requests"),
      evict_disk_replica_requests_(
          "master_evict_disk_replica_requests_total",
          "Total number of EvictDiskReplica requests received"),
      evict_disk_replica_failures_(
          "master_evict_disk_replica_failures_total",
          "Total number of failed EvictDiskReplica requests"),

      /*
       * Initialize CreateMoveTask, CreateCopyTask, QueryTask, FetchTasks,
       * MarkTaskToComplete Counters
       */
      create_copy_task_requests_("master_create_copy_task_requests_total",
                                 "Total number of Copy requests received"),
      create_copy_task_failures_("master_create_copy_task_failures_total",
                                 "Total number of failed Copy requests"),
      create_move_task_requests_("master_create_move_task_requests_total",
                                 "Total number of Move requests received"),
      create_move_task_failures_("master_create_move_task_failures_total",
                                 "Total number of failed Move requests"),
      query_task_requests_("master_query_task_requests_total",
                           "Total number of QueryTask requests received"),
      query_task_failures_("master_query_task_failures_total",
                           "Total number of failed QueryTask requests"),
      fetch_tasks_requests_("master_fetch_tasks_requests_total",
                            "Total number of FetchTasks requests received"),
      fetch_tasks_failures_("master_fetch_tasks_failures_total",
                            "Total number of failed FetchTasks requests"),
      mark_task_to_complete_requests_(
          "master_update_task_requests_total",
          "Total number of MarkTaskToComplete requests received"),
      mark_task_to_complete_failures_(
          "master_update_task_failures_total",
          "Total number of failed MarkTaskToComplete requests"),
      weight_revisions_by_availability_(
          "master_weight_revisions",
          "Current managed weight revisions by availability", {"availability"}),
      weight_revisions_by_residency_(
          "master_weight_revision_residency",
          "Current managed weight revisions by residency", {"residency"}),
      weight_active_leases_("master_weight_active_leases",
                            "Current unexpired managed weight revision leases"),
      weight_pending_operations_(
          "master_weight_pending_operations",
          "Current unfinished managed weight residency operations"),
      weight_oldest_operation_age_ms_(
          "master_weight_oldest_operation_age_ms",
          "Age in milliseconds of the oldest unfinished weight operation"),
      weight_reconciliation_failures_(
          "master_weight_reconciliation_failures_total",
          "Total managed weight reconciliation failures"),
      build_info_("mooncake_build_info",
                  "Build version of the running master; the value is always 1 "
                  "and the version strings are carried by the labels",
                  {{"version", GetMooncakeStoreVersion()},
                   {"display_version", MOONCAKE_DISPLAY_VERSION}}) {
    // Update all metrics once to ensure zero values are serialized
    update_metrics_for_zero_output();
    // Info-style metric: emit a single series for the build this binary was
    // compiled from. Set once here because the value never changes at runtime.
    build_info_.update(1);
}

// --- Metric Interface Methods ---

void MasterMetricManager::update_metrics_for_zero_output() {
    // Update Gauges (use update(0) to mark as changed)
    mem_allocated_size_.update(0);
    mem_total_capacity_.update(0);
    file_allocated_size_.update(0);
    file_total_capacity_.update(0);
    dram_allocated_size_.update(0);
    dram_total_capacity_.update(0);
    cxl_allocated_size_.update(0);
    cxl_total_capacity_.update(0);
    dfs_allocated_size_.update(0);
    dfs_total_capacity_.update(0);
    dfs_file_count_.update(0);
    key_count_.update(0);
    soft_pin_key_count_.update(0);
    active_clients_.update(0);
    client_liveness_active_clients_.update(0);
    client_liveness_suspected_clients_.update(0);
    client_liveness_offline_clients_.update(0);
    pending_client_offboarding_jobs_metric_.update(0);
    mem_cache_nums_.update(0);
    file_cache_nums_.update(0);
    put_start_discarded_staging_size_.update(0);
    promotion_in_flight_metric_.update(0);
    weight_active_leases_.update(0);
    weight_pending_operations_.update(0);
    weight_oldest_operation_age_ms_.update(0);
    weight_reconciliation_failures_.inc(0);

    // Update Counters (use inc(0) to mark as changed)
    promotion_admitted_.inc(0);
    client_liveness_suspected_transitions_.inc(0);
    client_liveness_recoveries_.inc(0);
    client_liveness_offline_transitions_.inc(0);
    client_offboarding_retries_.inc(0);
    client_offboarding_alerts_.inc(0);
    promotion_completed_.inc(0);
    promotion_completed_bytes_.inc(0);
    promotion_expired_.inc(0);
    promotion_failed_.inc(0);
    promotion_execution_gave_up_.inc(0);
    promotion_cancelled_.inc(0);
    promotion_rejected_frequency_.inc(0);
    promotion_rejected_watermark_.inc(0);
    promotion_rejected_cap_.inc(0);
    promotion_candidate_recorded_.inc(0);
    promotion_candidate_admitted_.inc(0);
    promotion_candidate_admission_rejected_.inc(0);
    promotion_candidate_expired_evaluated_.inc(0);
    promotion_candidate_expired_unevaluated_.inc(0);
    promotion_candidate_dropped_limit_.inc(0);
    put_start_requests_.inc(0);
    put_start_failures_.inc(0);
    put_start_object_already_exists_.inc(0);
    put_start_alloc_failures_.inc(0);
    put_start_partial_allocations_.inc(0);
    put_end_requests_.inc(0);
    put_end_failures_.inc(0);
    put_revoke_requests_.inc(0);
    put_revoke_failures_.inc(0);
    get_replica_list_requests_.inc(0);
    get_replica_list_failures_.inc(0);
    get_replica_list_by_regex_requests_.inc(0);
    get_replica_list_by_regex_failures_.inc(0);
    exist_key_requests_.inc(0);
    exist_key_failures_.inc(0);
    remove_requests_.inc(0);
    remove_failures_.inc(0);
    remove_by_prefixes_requests_.inc(0);
    remove_by_prefixes_failures_.inc(0);
    remove_by_regex_requests_.inc(0);
    remove_by_regex_failures_.inc(0);
    remove_all_requests_.inc(0);
    remove_all_failures_.inc(0);
    mount_segment_requests_.inc(0);
    mount_segment_failures_.inc(0);
    unmount_segment_requests_.inc(0);
    unmount_segment_failures_.inc(0);
    remount_segment_requests_.inc(0);
    remount_segment_failures_.inc(0);
    ping_requests_.inc(0);
    ping_failures_.inc(0);
    create_copy_task_requests_.inc(0);
    create_copy_task_failures_.inc(0);
    create_move_task_requests_.inc(0);
    create_move_task_failures_.inc(0);
    query_task_requests_.inc(0);
    query_task_failures_.inc(0);
    fetch_tasks_requests_.inc(0);
    fetch_tasks_failures_.inc(0);
    mark_task_to_complete_requests_.inc(0);
    mark_task_to_complete_failures_.inc(0);

    // Update CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke
    // counters
    copy_start_requests_.inc(0);
    copy_start_failures_.inc(0);
    copy_end_requests_.inc(0);
    copy_end_failures_.inc(0);
    copy_revoke_requests_.inc(0);
    copy_revoke_failures_.inc(0);
    move_start_requests_.inc(0);
    move_start_failures_.inc(0);
    move_end_requests_.inc(0);
    move_end_failures_.inc(0);
    move_revoke_requests_.inc(0);
    move_revoke_failures_.inc(0);
    evict_disk_replica_requests_.inc(0);
    evict_disk_replica_failures_.inc(0);

    // Update Batch Request Counters
    batch_exist_key_requests_.inc(0);
    batch_exist_key_failures_.inc(0);
    batch_exist_key_partial_successes_.inc(0);
    batch_exist_key_items_.inc(0);
    batch_exist_key_failed_items_.inc(0);
    batch_query_ip_requests_.inc(0);
    batch_query_ip_failures_.inc(0);
    batch_query_ip_partial_successes_.inc(0);
    batch_query_ip_items_.inc(0);
    batch_query_ip_failed_items_.inc(0);
    batch_replica_clear_requests_.inc(0);
    batch_replica_clear_failures_.inc(0);
    batch_replica_clear_partial_successes_.inc(0);
    batch_replica_clear_items_.inc(0);
    batch_replica_clear_failed_items_.inc(0);
    batch_get_replica_list_requests_.inc(0);
    batch_get_replica_list_failures_.inc(0);
    batch_get_replica_list_partial_successes_.inc(0);
    batch_get_replica_list_items_.inc(0);
    batch_get_replica_list_failed_items_.inc(0);
    batch_put_start_requests_.inc(0);
    batch_put_start_failures_.inc(0);
    batch_put_start_object_already_exists_.inc(0);
    batch_put_start_partial_successes_.inc(0);
    batch_put_start_items_.inc(0);
    batch_put_start_failed_items_.inc(0);
    batch_put_end_requests_.inc(0);
    batch_put_end_failures_.inc(0);
    batch_put_end_partial_successes_.inc(0);
    batch_put_end_items_.inc(0);
    batch_put_end_failed_items_.inc(0);
    batch_put_revoke_requests_.inc(0);
    batch_put_revoke_failures_.inc(0);
    batch_put_revoke_partial_successes_.inc(0);
    batch_put_revoke_items_.inc(0);
    batch_put_revoke_failed_items_.inc(0);

    // Update Store-observed cache reuse metrics
    mem_cache_hit_nums_.inc(0);
    file_cache_hit_nums_.inc(0);
    mem_cache_hit_bytes_.inc(0);
    file_cache_hit_bytes_.inc(0);
    valid_get_nums_.inc(0);
    total_get_nums_.inc(0);

    // Update Eviction Counters
    eviction_success_.inc(0);
    eviction_attempts_.inc(0);
    evicted_key_count_.inc(0);
    evicted_size_.inc(0);

    // Update PutStart Discard Metrics
    put_start_discard_cnt_.inc(0);
    put_start_release_cnt_.inc(0);

    // Update Histogram (use observe(0) to mark as changed)
    value_size_distribution_.observe(0);
    client_offboarding_duration_ms_.observe(0);
    nof_heartbeat_probe_latency_ms_.observe(0);

    // Note: dynamic_gauge_1t (mem_allocated_size_per_segment_ and
    // mem_total_capacity_per_segment_) are not initialized here because they
    // require label values. They will be initialized when first used with
    // actual segment names.
}

// Memory Storage Metrics
void MasterMetricManager::reset_allocated_mem_size() {
    mem_allocated_size_.reset();
}

void MasterMetricManager::inc_total_mem_capacity(const std::string& segment,
                                                 int64_t val) {
    mem_total_capacity_.inc(val);
    if (!segment.empty()) mem_total_capacity_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_total_mem_capacity(const std::string& segment,
                                                 int64_t val) {
    mem_total_capacity_.dec(val);
    if (!segment.empty()) mem_total_capacity_per_segment_.dec({segment}, val);
    remove_segment_metrics(segment);
}

void MasterMetricManager::reset_total_mem_capacity() {
    mem_total_capacity_.reset();
}

int64_t MasterMetricManager::get_allocated_mem_size() {
    return mem_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_mem_capacity() {
    return mem_total_capacity_.value();
}

MasterMetricManager::StorageRatios MasterMetricManager::get_global_used_ratio(
    void) {
    double allocated = mem_allocated_size_.value();
    double capacity = mem_total_capacity_.value();
    double ram_allocated = dram_allocated_size_.value();
    double ram_capacity = dram_total_capacity_.value();
    double cxl_allocated = cxl_allocated_size_.value();
    double cxl_capacity = cxl_total_capacity_.value();

    if (capacity == 0) {
        return {0.0, 0.0, 0.0};
    }
    double ram_ratio = ram_capacity == 0.0 ? 0.0 : ram_allocated / ram_capacity;
    double cxl_ratio = cxl_capacity == 0.0 ? 0.0 : cxl_allocated / cxl_capacity;
    return {allocated / capacity, ram_ratio, cxl_ratio};
}
int64_t MasterMetricManager::get_segment_allocated_mem_size(
    const std::string& segment) {
    return mem_allocated_size_per_segment_.value({segment});
}

void MasterMetricManager::reset_segment_allocated_mem_size(
    const std::string& segment) {
    mem_allocated_size_per_segment_.update({segment}, 0);
}

void MasterMetricManager::reset_segment_total_mem_capacity(
    const std::string& segment) {
    mem_total_capacity_per_segment_.update({segment}, 0);
}

int64_t MasterMetricManager::get_segment_total_mem_capacity(
    const std::string& segment) {
    return mem_total_capacity_per_segment_.value({segment});
}

// DRAM Storage Metrics
void MasterMetricManager::inc_allocated_dram_size(const std::string& segment,
                                                  int64_t val) {
    dram_allocated_size_.inc(val);
    if (!segment.empty()) dram_allocated_size_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_allocated_dram_size(const std::string& segment,
                                                  int64_t val) {
    dram_allocated_size_.dec(val);
    if (!segment.empty()) dram_allocated_size_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_allocated_dram_size() {
    dram_allocated_size_.reset();
}

void MasterMetricManager::inc_total_dram_capacity(const std::string& segment,
                                                  int64_t val) {
    dram_total_capacity_.inc(val);
    if (!segment.empty()) dram_total_capacity_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_total_dram_capacity(const std::string& segment,
                                                  int64_t val) {
    dram_total_capacity_.dec(val);
    if (!segment.empty()) dram_total_capacity_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_total_dram_capacity() {
    dram_total_capacity_.reset();
}

int64_t MasterMetricManager::get_allocated_dram_size() {
    return dram_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_dram_capacity() {
    return dram_total_capacity_.value();
}

void MasterMetricManager::reset_segment_allocated_dram_size(
    const std::string& segment) {
    dram_allocated_size_per_segment_.update({segment}, 0);
}

void MasterMetricManager::reset_segment_total_dram_capacity(
    const std::string& segment) {
    dram_total_capacity_per_segment_.update({segment}, 0);
}

// CXL Storage Metrics
void MasterMetricManager::inc_allocated_cxl_size(const std::string& segment,
                                                 int64_t val) {
    cxl_allocated_size_.inc(val);
    if (!segment.empty()) cxl_allocated_size_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_allocated_cxl_size(const std::string& segment,
                                                 int64_t val) {
    cxl_allocated_size_.dec(val);
    if (!segment.empty()) cxl_allocated_size_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_allocated_cxl_size() {
    cxl_allocated_size_.reset();
}

void MasterMetricManager::inc_total_cxl_capacity(const std::string& segment,
                                                 int64_t val) {
    cxl_total_capacity_.inc(val);
    if (!segment.empty()) cxl_total_capacity_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_total_cxl_capacity(const std::string& segment,
                                                 int64_t val) {
    cxl_total_capacity_.dec(val);
    if (!segment.empty()) cxl_total_capacity_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_total_cxl_capacity() {
    cxl_total_capacity_.reset();
}

int64_t MasterMetricManager::get_allocated_cxl_size() {
    return cxl_allocated_size_.value();
}
int64_t MasterMetricManager::get_total_cxl_capacity() {
    return cxl_total_capacity_.value();
}

void MasterMetricManager::reset_segment_allocated_cxl_size(
    const std::string& segment) {
    cxl_allocated_size_per_segment_.update({segment}, 0);
}

void MasterMetricManager::reset_segment_total_cxl_capacity(
    const std::string& segment) {
    cxl_total_capacity_per_segment_.update({segment}, 0);
}

int64_t MasterMetricManager::get_segment_allocated_dram_size(
    const std::string& segment) {
    return dram_allocated_size_per_segment_.value({segment});
}
int64_t MasterMetricManager::get_segment_total_dram_capacity(
    const std::string& segment) {
    return dram_total_capacity_per_segment_.value({segment});
}
int64_t MasterMetricManager::get_segment_allocated_cxl_size(
    const std::string& segment) {
    return cxl_allocated_size_per_segment_.value({segment});
}
int64_t MasterMetricManager::get_segment_total_cxl_capacity(
    const std::string& segment) {
    return cxl_total_capacity_per_segment_.value({segment});
}

MasterMetricManager::StorageRatios MasterMetricManager::get_segment_used_ratio(
    const std::string& segment) {
    double allocated = get_segment_allocated_mem_size(segment);
    double capacity = get_segment_total_mem_capacity(segment);
    double ram_allocated = get_segment_allocated_dram_size(segment);
    double ram_capacity = get_segment_total_dram_capacity(segment);
    double cxl_allocated = get_segment_allocated_cxl_size(segment);
    double cxl_capacity = get_segment_total_cxl_capacity(segment);
    if (capacity == 0) {
        return {0.0, 0.0, 0.0};
    }
    double ram_ratio = ram_capacity == 0.0 ? 0.0 : ram_allocated / ram_capacity;
    double cxl_ratio = cxl_capacity == 0.0 ? 0.0 : cxl_allocated / cxl_capacity;
    return {allocated / capacity, ram_ratio, cxl_ratio};
}

void MasterMetricManager::remove_segment_metrics(const std::string& segment) {
    if (segment.empty() ||
        mem_allocated_size_per_segment_.value({segment}) != 0 ||
        mem_total_capacity_per_segment_.value({segment}) != 0) {
        return;
    }
    mem_allocated_size_per_segment_.remove_label_value({{"segment", segment}});
    mem_total_capacity_per_segment_.remove_label_value({{"segment", segment}});
    dram_allocated_size_per_segment_.remove_label_value({{"segment", segment}});
    dram_total_capacity_per_segment_.remove_label_value({{"segment", segment}});
    cxl_allocated_size_per_segment_.remove_label_value({{"segment", segment}});
    cxl_total_capacity_per_segment_.remove_label_value({{"segment", segment}});
}

// NoF segment Metrics
void MasterMetricManager::reset_allocated_nof_size() {
    nof_allocated_size_.reset();
}

void MasterMetricManager::inc_total_nof_capacity(const std::string& segment,
                                                 int64_t val) {
    nof_total_capacity_.inc(val);
    if (!segment.empty()) nof_total_capacity_per_segment_.inc({segment}, val);
}

void MasterMetricManager::dec_total_nof_capacity(const std::string& segment,
                                                 int64_t val) {
    nof_total_capacity_.dec(val);
    if (!segment.empty()) nof_total_capacity_per_segment_.dec({segment}, val);
}

void MasterMetricManager::reset_total_nof_capacity() {
    nof_total_capacity_.reset();
}

int64_t MasterMetricManager::get_allocated_nof_size() {
    return nof_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_nof_capacity() {
    return nof_total_capacity_.value();
}

void MasterMetricManager::project_storage_usage(
    const TieredStorageUsageSnapshot& snapshot) {
    std::lock_guard<std::mutex> lock(storage_projection_mutex_);

    auto project_tier = [](const StorageUsageSnapshot& tier,
                           ylt::metric::gauge_t& allocated,
                           ylt::metric::gauge_t& capacity,
                           ylt::metric::dynamic_gauge_1t& allocated_by_segment,
                           ylt::metric::dynamic_gauge_1t& capacity_by_segment,
                           std::set<std::string>& projected_segments) {
        allocated.update(static_cast<int64_t>(tier.used_bytes));
        capacity.update(static_cast<int64_t>(tier.capacity_bytes));

        std::set<std::string> current_segments;
        for (const auto& [segment_name, usage] : tier.segments) {
            current_segments.insert(segment_name);
            allocated_by_segment.update({segment_name},
                                        static_cast<int64_t>(usage.used_bytes));
            capacity_by_segment.update(
                {segment_name}, static_cast<int64_t>(usage.capacity_bytes));
        }
        for (const auto& segment_name : projected_segments) {
            if (!current_segments.contains(segment_name)) {
                allocated_by_segment.remove_label_value(
                    {{"segment", segment_name}});
                capacity_by_segment.remove_label_value(
                    {{"segment", segment_name}});
            }
        }
        projected_segments = std::move(current_segments);
    };

    // Mount accounting can create tier labels before a tier is projected.
    // When aggregate memory drops a segment, also remove those untracked
    // labels unless the current tier snapshot still owns them.
    for (const auto& segment_name : projected_mem_segments_) {
        if (snapshot.memory.segments.contains(segment_name)) {
            continue;
        }
        if (!snapshot.ram.segments.contains(segment_name)) {
            dram_allocated_size_per_segment_.remove_label_value(
                {{"segment", segment_name}});
            dram_total_capacity_per_segment_.remove_label_value(
                {{"segment", segment_name}});
        }
        if (!snapshot.cxl.segments.contains(segment_name)) {
            cxl_allocated_size_per_segment_.remove_label_value(
                {{"segment", segment_name}});
            cxl_total_capacity_per_segment_.remove_label_value(
                {{"segment", segment_name}});
        }
    }

    project_tier(snapshot.memory, mem_allocated_size_, mem_total_capacity_,
                 mem_allocated_size_per_segment_,
                 mem_total_capacity_per_segment_, projected_mem_segments_);
    project_tier(snapshot.nof, nof_allocated_size_, nof_total_capacity_,
                 nof_allocated_size_per_segment_,
                 nof_total_capacity_per_segment_, projected_nof_segments_);
    project_tier(snapshot.ram, dram_allocated_size_, dram_total_capacity_,
                 dram_allocated_size_per_segment_,
                 dram_total_capacity_per_segment_, projected_ram_segments_);
    project_tier(snapshot.cxl, cxl_allocated_size_, cxl_total_capacity_,
                 cxl_allocated_size_per_segment_,
                 cxl_total_capacity_per_segment_, projected_cxl_segments_);

    dfs_allocated_size_.update(static_cast<int64_t>(snapshot.dfs.used_bytes));
    dfs_total_capacity_.update(
        static_cast<int64_t>(snapshot.dfs.capacity_bytes));
    dfs_file_count_.update(static_cast<int64_t>(snapshot.dfs.file_count));
}

int64_t MasterMetricManager::get_segment_allocated_nof_size(
    const std::string& segment) {
    return nof_allocated_size_per_segment_.value({segment});
}

int64_t MasterMetricManager::get_segment_total_nof_capacity(
    const std::string& segment) {
    return nof_total_capacity_per_segment_.value({segment});
}

void MasterMetricManager::remove_nof_segment_metrics(
    const std::string& segment) {
    nof_allocated_size_per_segment_.remove_label_value({{"segment", segment}});
    nof_total_capacity_per_segment_.remove_label_value({{"segment", segment}});
}

// File Storage Metrics
void MasterMetricManager::inc_allocated_file_size(int64_t val) {
    file_allocated_size_.inc(val);
}
void MasterMetricManager::dec_allocated_file_size(int64_t val) {
    file_allocated_size_.dec(val);
}

void MasterMetricManager::inc_total_file_capacity(int64_t val) {
    file_total_capacity_.inc(val);
}
void MasterMetricManager::dec_total_file_capacity(int64_t val) {
    file_total_capacity_.dec(val);
}

void MasterMetricManager::set_dfs_capacity_unlimited(bool unlimited) {
    dfs_capacity_unlimited_ = unlimited;
}

bool MasterMetricManager::is_dfs_capacity_unlimited() const {
    return dfs_capacity_unlimited_;
}

int64_t MasterMetricManager::get_allocated_file_size() {
    return file_allocated_size_.value();
}

int64_t MasterMetricManager::get_total_file_capacity() {
    if (dfs_capacity_unlimited_ && file_total_capacity_.value() == 0) {
        return std::numeric_limits<int64_t>::max();
    }
    return file_total_capacity_.value();
}

double MasterMetricManager::get_global_file_used_ratio(void) {
    if (dfs_capacity_unlimited_ && file_total_capacity_.value() == 0) {
        return 0.0;
    }
    double allocated = file_allocated_size_.value();
    double capacity = file_total_capacity_.value();
    if (capacity == 0) {
        return 0.0;
    }
    return allocated / capacity;
}

int64_t MasterMetricManager::get_dfs_allocated_bytes() {
    return dfs_allocated_size_.value();
}

int64_t MasterMetricManager::get_dfs_total_capacity() {
    return dfs_total_capacity_.value();
}

int64_t MasterMetricManager::get_dfs_file_count() {
    return dfs_file_count_.value();
}

// Key/Value Metrics
void MasterMetricManager::inc_key_count(int64_t val) { key_count_.inc(val); }
void MasterMetricManager::dec_key_count(int64_t val) { key_count_.dec(val); }

void MasterMetricManager::inc_soft_pin_key_count(int64_t val) {
    soft_pin_key_count_.inc(val);
}
void MasterMetricManager::dec_soft_pin_key_count(int64_t val) {
    soft_pin_key_count_.dec(val);
}

void MasterMetricManager::observe_value_size(int64_t size) {
    value_size_distribution_.observe(size);
}

int64_t MasterMetricManager::get_key_count() { return key_count_.value(); }

void MasterMetricManager::configure_key_groups(const std::string& spec) {
    std::vector<KeyGroupRule> rules;
    std::vector<std::string> names;
    std::stringstream ss(spec);
    std::string rule;
    while (std::getline(ss, rule, ',')) {
        const size_t first = rule.find(':');
        const size_t second = rule.find(':', first + 1);
        const std::string group = rule.substr(0, first);
        const std::string match =
            second == std::string::npos
                ? ""
                : rule.substr(first + 1, second - first - 1);
        KeyGroupRule parsed;
        if (match == "prefix") {
            parsed.match = KeyGroupRule::Match::kPrefix;
        } else if (match == "suffix") {
            parsed.match = KeyGroupRule::Match::kSuffix;
        } else if (match == "contains") {
            parsed.match = KeyGroupRule::Match::kContains;
        } else {
            throw std::invalid_argument("invalid metrics_key_groups rule: " +
                                        rule);
        }
        parsed.pattern = rule.substr(second + 1);
        if (group.empty() || group == "other" || parsed.pattern.empty()) {
            throw std::invalid_argument("invalid metrics_key_groups rule: " +
                                        rule);
        }
        auto it = std::find(names.begin(), names.end(), group);
        if (it == names.end()) {
            if (names.size() == kMaxKeyGroups) {
                throw std::invalid_argument("too many metrics_key_groups");
            }
            it = names.insert(names.end(), group);
        }
        parsed.group = static_cast<uint8_t>(it - names.begin());
        rules.push_back(std::move(parsed));
    }
    if (!rules.empty()) {
        names.push_back("other");
    }

    for (const auto& name : key_group_names_) {
        key_count_by_group_.remove_label_value({{"group", name}});
        value_bytes_by_group_.remove_label_value({{"group", name}});
    }
    key_group_rules_ = std::move(rules);
    key_group_names_ = std::move(names);
    for (const auto& name : key_group_names_) {
        key_count_by_group_.update({name}, 0);
        value_bytes_by_group_.update({name}, 0);
    }
}

uint8_t MasterMetricManager::classify_key_group(std::string_view key) const {
    if (key_group_names_.empty()) {
        return 0xFF;
    }
    for (const auto& rule : key_group_rules_) {
        bool matched = false;
        switch (rule.match) {
            case KeyGroupRule::Match::kPrefix:
                matched = key.substr(0, rule.pattern.size()) == rule.pattern;
                break;
            case KeyGroupRule::Match::kSuffix:
                matched = key.size() >= rule.pattern.size() &&
                          key.substr(key.size() - rule.pattern.size()) ==
                              rule.pattern;
                break;
            case KeyGroupRule::Match::kContains:
                matched = key.find(rule.pattern) != std::string_view::npos;
                break;
        }
        if (matched) {
            return rule.group;
        }
    }
    return static_cast<uint8_t>(key_group_names_.size() - 1);
}

void MasterMetricManager::inc_key_group(uint8_t group, int64_t value_bytes) {
    if (group >= key_group_names_.size()) {
        return;
    }
    key_count_by_group_.inc({key_group_names_[group]}, 1);
    value_bytes_by_group_.inc({key_group_names_[group]}, value_bytes);
}

void MasterMetricManager::dec_key_group(uint8_t group, int64_t value_bytes) {
    if (group >= key_group_names_.size()) {
        return;
    }
    key_count_by_group_.dec({key_group_names_[group]}, 1);
    value_bytes_by_group_.dec({key_group_names_[group]}, value_bytes);
}

int64_t MasterMetricManager::get_soft_pin_key_count() {
    return soft_pin_key_count_.value();
}

// Cluster Metrics
void MasterMetricManager::inc_active_clients(int64_t val) {
    active_clients_.inc(val);
}

void MasterMetricManager::dec_active_clients(int64_t val) {
    active_clients_.dec(val);
}

int64_t MasterMetricManager::get_active_clients() {
    return active_clients_.value();
}

void MasterMetricManager::client_liveness_record_created() {
    client_liveness_active_clients_.inc(1);
}

void MasterMetricManager::client_liveness_became_suspected() {
    client_liveness_active_clients_.dec(1);
    client_liveness_suspected_clients_.inc(1);
    client_liveness_suspected_transitions_.inc(1);
}

void MasterMetricManager::client_liveness_recovered() {
    client_liveness_suspected_clients_.dec(1);
    client_liveness_active_clients_.inc(1);
    client_liveness_recoveries_.inc(1);
}

void MasterMetricManager::client_liveness_became_offline() {
    client_liveness_suspected_clients_.dec(1);
    client_liveness_offline_clients_.inc(1);
    client_liveness_offline_transitions_.inc(1);
}

void MasterMetricManager::on_client_liveness_record_removed(
    ClientLivenessState state) {
    switch (state) {
        case ClientLivenessState::ACTIVE:
            client_liveness_active_clients_.dec(1);
            break;
        case ClientLivenessState::SUSPECTED:
            client_liveness_suspected_clients_.dec(1);
            break;
        case ClientLivenessState::OFFLINE:
            client_liveness_offline_clients_.dec(1);
            break;
    }
}

void MasterMetricManager::inc_client_offboarding_queue_depth(int64_t jobs) {
    pending_client_offboarding_jobs_metric_.inc(jobs);
}

void MasterMetricManager::dec_client_offboarding_queue_depth(int64_t jobs) {
    pending_client_offboarding_jobs_metric_.dec(jobs);
}

void MasterMetricManager::inc_client_offboarding_retry() {
    client_offboarding_retries_.inc(1);
}

void MasterMetricManager::inc_client_offboarding_alert() {
    client_offboarding_alerts_.inc(1);
}

void MasterMetricManager::observe_client_offboarding_duration_ms(
    int64_t duration_ms) {
    client_offboarding_duration_ms_.observe(duration_ms);
}

// Store-observed cache reuse metrics
void MasterMetricManager::inc_mem_cache_hit_nums(int64_t val) {
    mem_cache_hit_nums_.inc(val);
}
void MasterMetricManager::inc_file_cache_hit_nums(int64_t val) {
    file_cache_hit_nums_.inc(val);
}
void MasterMetricManager::inc_mem_cache_hit_bytes(int64_t val) {
    mem_cache_hit_bytes_.inc(val);
}
void MasterMetricManager::inc_file_cache_hit_bytes(int64_t val) {
    file_cache_hit_bytes_.inc(val);
}
int64_t MasterMetricManager::get_mem_cache_hit_bytes() {
    return mem_cache_hit_bytes_.value();
}
int64_t MasterMetricManager::get_file_cache_hit_bytes() {
    return file_cache_hit_bytes_.value();
}
void MasterMetricManager::inc_mem_cache_nums(int64_t val) {
    mem_cache_nums_.inc(val);
}
void MasterMetricManager::inc_file_cache_nums(int64_t val) {
    file_cache_nums_.inc(val);
}
int64_t MasterMetricManager::get_mem_cache_nums() {
    return mem_cache_nums_.value();
}
int64_t MasterMetricManager::get_file_cache_nums() {
    return file_cache_nums_.value();
}
void MasterMetricManager::dec_mem_cache_nums(int64_t val) {
    mem_cache_nums_.dec(val);
}
void MasterMetricManager::dec_file_cache_nums(int64_t val) {
    file_cache_nums_.dec(val);
}
void MasterMetricManager::reset_cache_total_nums() {
    mem_cache_nums_.reset();
    file_cache_nums_.reset();
}
void MasterMetricManager::inc_valid_get_nums(int64_t val) {
    valid_get_nums_.inc(val);
}
void MasterMetricManager::inc_total_get_nums(int64_t val) {
    total_get_nums_.inc(val);
}

// Operation Statistics (Counters)
void MasterMetricManager::inc_exist_key_requests(int64_t val) {
    exist_key_requests_.inc(val);
}
void MasterMetricManager::inc_exist_key_failures(int64_t val) {
    exist_key_failures_.inc(val);
}
void MasterMetricManager::inc_put_start_requests(int64_t val) {
    put_start_requests_.inc(val);
}
void MasterMetricManager::inc_put_start_object_already_exists(int64_t val) {
    put_start_object_already_exists_.inc(val);
}
void MasterMetricManager::inc_put_start_failures(int64_t val) {
    put_start_failures_.inc(val);
}
void MasterMetricManager::inc_put_start_alloc_failures(int64_t val) {
    put_start_alloc_failures_.inc(val);
}
void MasterMetricManager::inc_put_start_partial_allocations(int64_t val) {
    put_start_partial_allocations_.inc(val);
}
void MasterMetricManager::inc_put_end_requests(int64_t val) {
    put_end_requests_.inc(val);
}
void MasterMetricManager::inc_put_end_failures(int64_t val) {
    put_end_failures_.inc(val);
}
void MasterMetricManager::inc_put_revoke_requests(int64_t val) {
    put_revoke_requests_.inc(val);
}
void MasterMetricManager::inc_put_revoke_failures(int64_t val) {
    put_revoke_failures_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_requests(int64_t val) {
    get_replica_list_requests_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_failures(int64_t val) {
    get_replica_list_failures_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_by_regex_requests(int64_t val) {
    get_replica_list_by_regex_requests_.inc(val);
}
void MasterMetricManager::inc_get_replica_list_by_regex_failures(int64_t val) {
    get_replica_list_by_regex_failures_.inc(val);
}
void MasterMetricManager::inc_remove_requests(int64_t val) {
    remove_requests_.inc(val);
}
void MasterMetricManager::inc_remove_failures(int64_t val) {
    remove_failures_.inc(val);
}
void MasterMetricManager::inc_remove_by_prefixes_requests(int64_t val) {
    remove_by_prefixes_requests_.inc(val);
}
void MasterMetricManager::inc_remove_by_prefixes_failures(int64_t val) {
    remove_by_prefixes_failures_.inc(val);
}
void MasterMetricManager::inc_remove_by_regex_requests(int64_t val) {
    remove_by_regex_requests_.inc(val);
}
void MasterMetricManager::inc_remove_by_regex_failures(int64_t val) {
    remove_by_regex_failures_.inc(val);
}
void MasterMetricManager::inc_remove_all_requests(int64_t val) {
    remove_all_requests_.inc(val);
}
void MasterMetricManager::inc_remove_all_failures(int64_t val) {
    remove_all_failures_.inc(val);
}
void MasterMetricManager::inc_mount_segment_requests(int64_t val) {
    mount_segment_requests_.inc(val);
}
void MasterMetricManager::inc_mount_segment_failures(int64_t val) {
    mount_segment_failures_.inc(val);
}
void MasterMetricManager::inc_mount_nof_segment_requests(int64_t val) {
    mount_nof_segment_requests_.inc(val);
}
void MasterMetricManager::inc_mount_nof_segment_failures(int64_t val) {
    mount_nof_segment_failures_.inc(val);
}
void MasterMetricManager::inc_unmount_segment_requests(int64_t val) {
    unmount_segment_requests_.inc(val);
}
void MasterMetricManager::inc_unmount_segment_failures(int64_t val) {
    unmount_segment_failures_.inc(val);
}
void MasterMetricManager::inc_unmount_nof_segment_requests(int64_t val) {
    unmount_nof_segment_requests_.inc(val);
}
void MasterMetricManager::inc_unmount_nof_segment_failures(int64_t val) {
    unmount_nof_segment_failures_.inc(val);
}
void MasterMetricManager::inc_remount_segment_requests(int64_t val) {
    remount_segment_requests_.inc(val);
}
void MasterMetricManager::inc_remount_segment_failures(int64_t val) {
    remount_segment_failures_.inc(val);
}
void MasterMetricManager::inc_remount_nof_segment_requests(int64_t val) {
    remount_nof_segment_requests_.inc(val);
}
void MasterMetricManager::inc_remount_nof_segment_failures(int64_t val) {
    remount_nof_segment_failures_.inc(val);
}
void MasterMetricManager::inc_ping_requests(int64_t val) {
    ping_requests_.inc(val);
}
void MasterMetricManager::inc_ping_failures(int64_t val) {
    ping_failures_.inc(val);
}

void MasterMetricManager::inc_nof_heartbeat_success_total(int64_t val) {
    nof_heartbeat_success_total_.inc(val);
}

void MasterMetricManager::inc_nof_heartbeat_failure_total(int64_t val) {
    nof_heartbeat_failure_total_.inc(val);
}

void MasterMetricManager::inc_nof_heartbeat_timeout_total(int64_t val) {
    nof_heartbeat_timeout_total_.inc(val);
}

void MasterMetricManager::inc_nof_segments_unmounted_by_heartbeat_total(
    int64_t val) {
    nof_segments_unmounted_by_heartbeat_total_.inc(val);
}

void MasterMetricManager::observe_nof_heartbeat_probe_latency_ms(
    int64_t latency_ms) {
    nof_heartbeat_probe_latency_ms_.observe(latency_ms);
}

// Batch Operation Statistics (Counters)
void MasterMetricManager::inc_batch_exist_key_requests(int64_t items) {
    batch_exist_key_requests_.inc(1);
    batch_exist_key_items_.inc(items);
}
void MasterMetricManager::inc_batch_exist_key_failures(int64_t failed_items) {
    batch_exist_key_failures_.inc(1);
    batch_exist_key_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_exist_key_partial_success(
    int64_t failed_items) {
    batch_exist_key_partial_successes_.inc(1);
    batch_exist_key_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_query_ip_requests(int64_t items) {
    batch_query_ip_requests_.inc(1);
    batch_query_ip_items_.inc(items);
}
void MasterMetricManager::inc_batch_query_ip_failures(int64_t failed_items) {
    batch_query_ip_failures_.inc(1);
    batch_query_ip_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_query_ip_partial_success(
    int64_t failed_items) {
    batch_query_ip_partial_successes_.inc(1);
    batch_query_ip_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_replica_clear_requests(int64_t items) {
    batch_replica_clear_requests_.inc(1);
    batch_replica_clear_items_.inc(items);
}
void MasterMetricManager::inc_batch_replica_clear_failures(
    int64_t failed_items) {
    batch_replica_clear_failures_.inc(1);
    batch_replica_clear_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_replica_clear_partial_success(
    int64_t failed_items) {
    batch_replica_clear_partial_successes_.inc(1);
    batch_replica_clear_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_get_replica_list_requests(int64_t items) {
    batch_get_replica_list_requests_.inc(1);
    batch_get_replica_list_items_.inc(items);
}
void MasterMetricManager::inc_batch_get_replica_list_failures(
    int64_t failed_items) {
    batch_get_replica_list_failures_.inc(1);
    batch_get_replica_list_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_get_replica_list_partial_success(
    int64_t failed_items) {
    batch_get_replica_list_partial_successes_.inc(1);
    batch_get_replica_list_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_start_requests(int64_t items) {
    batch_put_start_requests_.inc(1);
    batch_put_start_items_.inc(items);
}
void MasterMetricManager::inc_batch_put_start_failures(int64_t failed_items) {
    batch_put_start_failures_.inc(1);
    batch_put_start_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_start_object_already_exists(
    int64_t items) {
    batch_put_start_object_already_exists_.inc(items);
}
void MasterMetricManager::inc_batch_put_start_partial_success(
    int64_t failed_items) {
    batch_put_start_partial_successes_.inc(1);
    batch_put_start_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_end_requests(int64_t items) {
    batch_put_end_requests_.inc(1);
    batch_put_end_items_.inc(items);
}
void MasterMetricManager::inc_batch_put_end_failures(int64_t failed_items) {
    batch_put_end_failures_.inc(1);
    batch_put_end_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_end_partial_success(
    int64_t failed_items) {
    batch_put_end_partial_successes_.inc(1);
    batch_put_end_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_revoke_requests(int64_t items) {
    batch_put_revoke_requests_.inc(1);
    batch_put_revoke_items_.inc(items);
}
void MasterMetricManager::inc_batch_put_revoke_failures(int64_t failed_items) {
    batch_put_revoke_failures_.inc(1);
    batch_put_revoke_failed_items_.inc(failed_items);
}
void MasterMetricManager::inc_batch_put_revoke_partial_success(
    int64_t failed_items) {
    batch_put_revoke_partial_successes_.inc(1);
    batch_put_revoke_failed_items_.inc(failed_items);
}

// PutStart Discard Metrics
void MasterMetricManager::inc_put_start_discard_cnt(int64_t count,
                                                    int64_t size) {
    put_start_discard_cnt_.inc(count);
    put_start_discarded_staging_size_.inc(size);
}

void MasterMetricManager::inc_put_start_release_cnt(int64_t count,
                                                    int64_t size) {
    put_start_release_cnt_.inc(count);
    put_start_discarded_staging_size_.dec(size);
}

// --- Promotion-on-hit Metrics ---
void MasterMetricManager::inc_promotion_in_flight(int64_t val) {
    promotion_in_flight_metric_.inc(val);
}
void MasterMetricManager::dec_promotion_in_flight(int64_t val) {
    promotion_in_flight_metric_.dec(val);
}
void MasterMetricManager::inc_promotion_admitted(int64_t val) {
    promotion_admitted_.inc(val);
}
void MasterMetricManager::inc_promotion_completed(int64_t val) {
    promotion_completed_.inc(val);
}
void MasterMetricManager::inc_promotion_completed_bytes(int64_t bytes) {
    promotion_completed_bytes_.inc(bytes);
}
void MasterMetricManager::inc_promotion_expired(int64_t val) {
    promotion_expired_.inc(val);
}
void MasterMetricManager::inc_promotion_failed(int64_t val) {
    promotion_failed_.inc(val);
}
void MasterMetricManager::inc_promotion_execution_gave_up(int64_t val) {
    promotion_execution_gave_up_.inc(val);
}
void MasterMetricManager::inc_promotion_cancelled(int64_t val) {
    promotion_cancelled_.inc(val);
}
void MasterMetricManager::inc_promotion_rejected_frequency(int64_t val) {
    promotion_rejected_frequency_.inc(val);
}
void MasterMetricManager::inc_promotion_rejected_watermark(int64_t val) {
    promotion_rejected_watermark_.inc(val);
}
void MasterMetricManager::inc_promotion_rejected_cap(int64_t val) {
    promotion_rejected_cap_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_recorded(int64_t val) {
    promotion_candidate_recorded_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_admitted(int64_t val) {
    promotion_candidate_admitted_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_admission_rejected(
    int64_t val) {
    promotion_candidate_admission_rejected_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_expired_evaluated(
    int64_t val) {
    promotion_candidate_expired_evaluated_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_expired_unevaluated(
    int64_t val) {
    promotion_candidate_expired_unevaluated_.inc(val);
}
void MasterMetricManager::inc_promotion_candidate_dropped_limit(int64_t val) {
    promotion_candidate_dropped_limit_.inc(val);
}

void MasterMetricManager::inc_tenant_quota_reject(const std::string& tenant_id,
                                                  const std::string& reason,
                                                  int64_t val) {
    tenant_quota_reject_total_.inc({tenant_id, reason}, val);
}

void MasterMetricManager::inc_standby_restore_rejected_objects(
    const std::string& reason, int64_t val) {
    standby_restore_rejected_objects_total_.inc({reason}, val);
}

void MasterMetricManager::inc_tenant_evict_bytes(const std::string& tenant_id,
                                                 int64_t bytes) {
    tenant_evict_bytes_total_.inc({tenant_id}, bytes);
}

void MasterMetricManager::inc_offload_enqueued(const std::string& client_id,
                                               int64_t val) {
    offload_enqueued_total_.inc({client_id}, val);
}

void MasterMetricManager::inc_offload_completed(const std::string& client_id,
                                                int64_t val) {
    offload_completed_total_.inc({client_id}, val);
}

void MasterMetricManager::inc_offload_failed(const std::string& client_id,
                                             int64_t val) {
    offload_failed_total_.inc({client_id}, val);
}

void MasterMetricManager::inc_offload_cancelled(const std::string& client_id,
                                                int64_t val) {
    offload_cancelled_total_.inc({client_id}, val);
}

void MasterMetricManager::inc_offload_enqueue_rejected(
    const std::string& client_id, int64_t val) {
    offload_enqueue_rejected_total_.inc({client_id}, val);
}

void MasterMetricManager::set_offload_evict_pending(int64_t bytes,
                                                    int64_t objects) {
    offload_evict_pending_bytes_.update(bytes);
    offload_evict_pending_objects_.update(objects);
}

int64_t MasterMetricManager::get_offload_evict_pending_bytes() {
    return offload_evict_pending_bytes_.value();
}

int64_t MasterMetricManager::get_offload_evict_pending_objects() {
    return offload_evict_pending_objects_.value();
}

void MasterMetricManager::set_offload_evict_stalled_bytes(int64_t bytes) {
    offload_evict_stalled_bytes_.update(bytes);
}

int64_t MasterMetricManager::get_offload_evict_stalled_bytes() {
    return offload_evict_stalled_bytes_.value();
}

void MasterMetricManager::inc_offload_evict_no_room(int64_t val) {
    offload_evict_no_room_total_.inc(val);
}

int64_t MasterMetricManager::get_offload_evict_no_room() {
    return offload_evict_no_room_total_.value();
}

void MasterMetricManager::inc_offload_evict_freed(int64_t bytes) {
    offload_evict_freed_total_.inc();
    offload_evict_freed_bytes_total_.inc(bytes);
}

int64_t MasterMetricManager::get_offload_evict_freed() {
    return offload_evict_freed_total_.value();
}

int64_t MasterMetricManager::get_offload_evict_freed_bytes() {
    return offload_evict_freed_bytes_total_.value();
}

void MasterMetricManager::inc_offload_evict_kept(const std::string& reason) {
    offload_evict_kept_total_.inc({reason});
}

int64_t MasterMetricManager::get_offload_evict_kept(const std::string& reason) {
    return offload_evict_kept_total_.value({reason});
}

void MasterMetricManager::inc_offload_evict_round_skipped(
    const std::string& reason) {
    offload_evict_round_skipped_total_.inc({reason});
}

int64_t MasterMetricManager::get_offload_evict_round_skipped(
    const std::string& reason) {
    return offload_evict_round_skipped_total_.value({reason});
}

void MasterMetricManager::inc_offload_evict_stale_landing(int64_t val) {
    offload_evict_stale_landings_total_.inc(val);
}

int64_t MasterMetricManager::get_offload_evict_stale_landing() {
    return offload_evict_stale_landings_total_.value();
}

void MasterMetricManager::inc_offload_evict_detached(int64_t val) {
    offload_evict_detached_total_.inc(val);
}

int64_t MasterMetricManager::get_offload_evict_detached() {
    return offload_evict_detached_total_.value();
}

void MasterMetricManager::inc_offload_evict_waited_for_frees(int64_t val) {
    offload_evict_waited_for_frees_total_.inc(val);
}

int64_t MasterMetricManager::get_offload_evict_waited_for_frees() {
    return offload_evict_waited_for_frees_total_.value();
}

void MasterMetricManager::observe_offload_evict_write_latency(int64_t us) {
    offload_evict_write_latency_ms_.observe(us / 1000);
}

void MasterMetricManager::observe_offload_evict_free_latency(int64_t us) {
    offload_evict_free_latency_ms_.observe(us / 1000);
}

namespace {
int64_t HistogramCount(ylt::metric::histogram_t& histogram) {
    int64_t count = 0;
    for (const auto& bucket : histogram.get_bucket_counts()) {
        count += bucket->value();
    }
    return count;
}
}  // namespace

int64_t MasterMetricManager::get_offload_evict_write_latency_count() {
    return HistogramCount(offload_evict_write_latency_ms_);
}

int64_t MasterMetricManager::get_offload_evict_free_latency_count() {
    return HistogramCount(offload_evict_free_latency_ms_);
}

void MasterMetricManager::inc_offload_evict_lease_wait(int64_t val) {
    offload_evict_lease_wait_total_.inc(val);
}

int64_t MasterMetricManager::get_offload_evict_lease_wait() {
    return offload_evict_lease_wait_total_.value();
}

int64_t MasterMetricManager::get_put_start_requests() {
    return put_start_requests_.value();
}

int64_t MasterMetricManager::get_put_start_object_already_exists() {
    return put_start_object_already_exists_.value();
}
int64_t MasterMetricManager::get_put_start_failures() {
    return put_start_failures_.value();
}

int64_t MasterMetricManager::get_put_start_alloc_failures() {
    return put_start_alloc_failures_.value();
}

int64_t MasterMetricManager::get_put_start_partial_allocations() {
    return put_start_partial_allocations_.value();
}

int64_t MasterMetricManager::get_put_end_requests() {
    return put_end_requests_.value();
}

int64_t MasterMetricManager::get_put_end_failures() {
    return put_end_failures_.value();
}

int64_t MasterMetricManager::get_put_revoke_requests() {
    return put_revoke_requests_.value();
}

int64_t MasterMetricManager::get_put_revoke_failures() {
    return put_revoke_failures_.value();
}

int64_t MasterMetricManager::get_get_replica_list_requests() {
    return get_replica_list_requests_.value();
}

int64_t MasterMetricManager::get_get_replica_list_failures() {
    return get_replica_list_failures_.value();
}

int64_t MasterMetricManager::get_get_replica_list_by_regex_requests() {
    return get_replica_list_by_regex_requests_.value();
}

int64_t MasterMetricManager::get_get_replica_list_by_regex_failures() {
    return get_replica_list_by_regex_failures_.value();
}

int64_t MasterMetricManager::get_exist_key_requests() {
    return exist_key_requests_.value();
}

int64_t MasterMetricManager::get_exist_key_failures() {
    return exist_key_failures_.value();
}

int64_t MasterMetricManager::get_remove_by_regex_requests() {
    return remove_by_regex_requests_.value();
}

int64_t MasterMetricManager::get_remove_by_regex_failures() {
    return remove_by_regex_failures_.value();
}

int64_t MasterMetricManager::get_remove_requests() {
    return remove_requests_.value();
}

int64_t MasterMetricManager::get_remove_failures() {
    return remove_failures_.value();
}

int64_t MasterMetricManager::get_remove_all_requests() {
    return remove_all_requests_.value();
}

int64_t MasterMetricManager::get_remove_all_failures() {
    return remove_all_failures_.value();
}

int64_t MasterMetricManager::get_mount_segment_requests() {
    return mount_segment_requests_.value();
}

int64_t MasterMetricManager::get_mount_segment_failures() {
    return mount_segment_failures_.value();
}

int64_t MasterMetricManager::get_unmount_segment_requests() {
    return unmount_segment_requests_.value();
}

int64_t MasterMetricManager::get_unmount_segment_failures() {
    return unmount_segment_failures_.value();
}

int64_t MasterMetricManager::get_remount_segment_requests() {
    return remount_segment_requests_.value();
}

int64_t MasterMetricManager::get_remount_segment_failures() {
    return remount_segment_failures_.value();
}

int64_t MasterMetricManager::get_ping_requests() {
    return ping_requests_.value();
}

int64_t MasterMetricManager::get_ping_failures() {
    return ping_failures_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_requests() {
    return batch_exist_key_requests_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_failures() {
    return batch_exist_key_failures_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_partial_successes() {
    return batch_exist_key_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_items() {
    return batch_exist_key_items_.value();
}

int64_t MasterMetricManager::get_batch_exist_key_failed_items() {
    return batch_exist_key_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_requests() {
    return batch_query_ip_requests_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_failures() {
    return batch_query_ip_failures_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_partial_successes() {
    return batch_query_ip_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_items() {
    return batch_query_ip_items_.value();
}

int64_t MasterMetricManager::get_batch_query_ip_failed_items() {
    return batch_query_ip_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_requests() {
    return batch_replica_clear_requests_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_failures() {
    return batch_replica_clear_failures_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_partial_successes() {
    return batch_replica_clear_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_items() {
    return batch_replica_clear_items_.value();
}

int64_t MasterMetricManager::get_batch_replica_clear_failed_items() {
    return batch_replica_clear_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_requests() {
    return batch_get_replica_list_requests_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_failures() {
    return batch_get_replica_list_failures_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_partial_successes() {
    return batch_get_replica_list_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_items() {
    return batch_get_replica_list_items_.value();
}

int64_t MasterMetricManager::get_batch_get_replica_list_failed_items() {
    return batch_get_replica_list_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_put_start_requests() {
    return batch_put_start_requests_.value();
}

int64_t MasterMetricManager::get_batch_put_start_failures() {
    return batch_put_start_failures_.value();
}

int64_t MasterMetricManager::get_batch_put_start_object_already_exists() {
    return batch_put_start_object_already_exists_.value();
}

int64_t MasterMetricManager::get_batch_put_start_partial_successes() {
    return batch_put_start_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_put_start_items() {
    return batch_put_start_items_.value();
}

int64_t MasterMetricManager::get_batch_put_start_failed_items() {
    return batch_put_start_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_put_end_requests() {
    return batch_put_end_requests_.value();
}

int64_t MasterMetricManager::get_batch_put_end_failures() {
    return batch_put_end_failures_.value();
}

int64_t MasterMetricManager::get_batch_put_end_partial_successes() {
    return batch_put_end_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_put_end_items() {
    return batch_put_end_items_.value();
}

int64_t MasterMetricManager::get_batch_put_end_failed_items() {
    return batch_put_end_failed_items_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_requests() {
    return batch_put_revoke_requests_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_failures() {
    return batch_put_revoke_failures_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_partial_successes() {
    return batch_put_revoke_partial_successes_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_items() {
    return batch_put_revoke_items_.value();
}

int64_t MasterMetricManager::get_batch_put_revoke_failed_items() {
    return batch_put_revoke_failed_items_.value();
}

// Eviction Metrics
void MasterMetricManager::inc_eviction_success(int64_t key_count,
                                               int64_t size) {
    evicted_key_count_.inc(key_count);
    evicted_size_.inc(size);
    eviction_success_.inc();
    eviction_attempts_.inc();
}

void MasterMetricManager::inc_eviction_fail() { eviction_attempts_.inc(); }

void MasterMetricManager::inc_mem_eviction_success(int64_t key_count,
                                                   int64_t size) {
    mem_evicted_key_count_.inc(key_count);
    mem_evicted_size_.inc(size);
    mem_eviction_success_.inc();
    mem_eviction_attempts_.inc();
}

void MasterMetricManager::inc_mem_eviction_fail() {
    mem_eviction_attempts_.inc();
}

void MasterMetricManager::inc_nof_eviction_success(int64_t key_count,
                                                   int64_t size) {
    nof_evicted_key_count_.inc(key_count);
    nof_evicted_size_.inc(size);
    nof_eviction_success_.inc();
    nof_eviction_attempts_.inc();
}

void MasterMetricManager::inc_nof_eviction_fail() {
    nof_eviction_attempts_.inc();
}

int64_t MasterMetricManager::get_eviction_success() {
    return eviction_success_.value();
}

int64_t MasterMetricManager::get_eviction_attempts() {
    return eviction_attempts_.value();
}

int64_t MasterMetricManager::get_evicted_key_count() {
    return evicted_key_count_.value();
}

int64_t MasterMetricManager::get_evicted_size() {
    return evicted_size_.value();
}

int64_t MasterMetricManager::get_mem_eviction_success() {
    return mem_eviction_success_.value();
}

int64_t MasterMetricManager::get_mem_eviction_attempts() {
    return mem_eviction_attempts_.value();
}

int64_t MasterMetricManager::get_mem_evicted_key_count() {
    return mem_evicted_key_count_.value();
}

int64_t MasterMetricManager::get_mem_evicted_size() {
    return mem_evicted_size_.value();
}

int64_t MasterMetricManager::get_nof_eviction_success() {
    return nof_eviction_success_.value();
}

int64_t MasterMetricManager::get_nof_eviction_attempts() {
    return nof_eviction_attempts_.value();
}

int64_t MasterMetricManager::get_nof_evicted_key_count() {
    return nof_evicted_key_count_.value();
}

int64_t MasterMetricManager::get_nof_evicted_size() {
    return nof_evicted_size_.value();
}

// PutStart Discard Metrics Getters
int64_t MasterMetricManager::get_put_start_discard_cnt() {
    return put_start_discard_cnt_.value();
}

int64_t MasterMetricManager::get_put_start_release_cnt() {
    return put_start_release_cnt_.value();
}

int64_t MasterMetricManager::get_put_start_discarded_staging_size() {
    return put_start_discarded_staging_size_.value();
}

// --- Promotion-on-hit Metrics Getters ---
int64_t MasterMetricManager::get_promotion_in_flight() {
    return promotion_in_flight_metric_.value();
}
int64_t MasterMetricManager::get_promotion_admitted() {
    return promotion_admitted_.value();
}
int64_t MasterMetricManager::get_promotion_completed() {
    return promotion_completed_.value();
}
int64_t MasterMetricManager::get_promotion_completed_bytes() {
    return promotion_completed_bytes_.value();
}
int64_t MasterMetricManager::get_promotion_expired() {
    return promotion_expired_.value();
}
int64_t MasterMetricManager::get_promotion_failed() {
    return promotion_failed_.value();
}
int64_t MasterMetricManager::get_promotion_execution_gave_up() {
    return promotion_execution_gave_up_.value();
}
int64_t MasterMetricManager::get_promotion_cancelled() {
    return promotion_cancelled_.value();
}
int64_t MasterMetricManager::get_promotion_rejected_frequency() {
    return promotion_rejected_frequency_.value();
}
int64_t MasterMetricManager::get_promotion_rejected_watermark() {
    return promotion_rejected_watermark_.value();
}
int64_t MasterMetricManager::get_promotion_rejected_cap() {
    return promotion_rejected_cap_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_recorded() {
    return promotion_candidate_recorded_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_admitted() {
    return promotion_candidate_admitted_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_admission_rejected() {
    return promotion_candidate_admission_rejected_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_expired_evaluated() {
    return promotion_candidate_expired_evaluated_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_expired_unevaluated() {
    return promotion_candidate_expired_unevaluated_.value();
}
int64_t MasterMetricManager::get_promotion_candidate_dropped_limit() {
    return promotion_candidate_dropped_limit_.value();
}

// CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
void MasterMetricManager::inc_copy_start_requests(int64_t val) {
    copy_start_requests_.inc(val);
}
void MasterMetricManager::inc_copy_start_failures(int64_t val) {
    copy_start_failures_.inc(val);
}
void MasterMetricManager::inc_copy_end_requests(int64_t val) {
    copy_end_requests_.inc(val);
}
void MasterMetricManager::inc_copy_end_failures(int64_t val) {
    copy_end_failures_.inc(val);
}
void MasterMetricManager::inc_copy_revoke_requests(int64_t val) {
    copy_revoke_requests_.inc(val);
}
void MasterMetricManager::inc_copy_revoke_failures(int64_t val) {
    copy_revoke_failures_.inc(val);
}
void MasterMetricManager::inc_move_start_requests(int64_t val) {
    move_start_requests_.inc(val);
}
void MasterMetricManager::inc_move_start_failures(int64_t val) {
    move_start_failures_.inc(val);
}
void MasterMetricManager::inc_move_end_requests(int64_t val) {
    move_end_requests_.inc(val);
}
void MasterMetricManager::inc_move_end_failures(int64_t val) {
    move_end_failures_.inc(val);
}
void MasterMetricManager::inc_move_revoke_requests(int64_t val) {
    move_revoke_requests_.inc(val);
}
void MasterMetricManager::inc_move_revoke_failures(int64_t val) {
    move_revoke_failures_.inc(val);
}
void MasterMetricManager::inc_evict_disk_replica_requests(int64_t val) {
    evict_disk_replica_requests_.inc(val);
}
void MasterMetricManager::inc_evict_disk_replica_failures(int64_t val) {
    evict_disk_replica_failures_.inc(val);
}

// CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke Metrics
// Getters
int64_t MasterMetricManager::get_copy_start_requests() {
    return copy_start_requests_.value();
}
int64_t MasterMetricManager::get_copy_start_failures() {
    return copy_start_failures_.value();
}
int64_t MasterMetricManager::get_copy_end_requests() {
    return copy_end_requests_.value();
}
int64_t MasterMetricManager::get_copy_end_failures() {
    return copy_end_failures_.value();
}
int64_t MasterMetricManager::get_copy_revoke_requests() {
    return copy_revoke_requests_.value();
}
int64_t MasterMetricManager::get_copy_revoke_failures() {
    return copy_revoke_failures_.value();
}
int64_t MasterMetricManager::get_move_start_requests() {
    return move_start_requests_.value();
}
int64_t MasterMetricManager::get_move_start_failures() {
    return move_start_failures_.value();
}
int64_t MasterMetricManager::get_move_end_requests() {
    return move_end_requests_.value();
}
int64_t MasterMetricManager::get_move_end_failures() {
    return move_end_failures_.value();
}
int64_t MasterMetricManager::get_move_revoke_requests() {
    return move_revoke_requests_.value();
}
int64_t MasterMetricManager::get_move_revoke_failures() {
    return move_revoke_failures_.value();
}
int64_t MasterMetricManager::get_evict_disk_replica_requests() {
    return evict_disk_replica_requests_.value();
}
int64_t MasterMetricManager::get_evict_disk_replica_failures() {
    return evict_disk_replica_failures_.value();
}

// Task create, query, fetch Metrics
void MasterMetricManager::inc_create_copy_task_requests(int64_t val) {
    create_copy_task_requests_.inc(val);
}
void MasterMetricManager::inc_create_copy_task_failures(int64_t val) {
    create_copy_task_failures_.inc(val);
}
void MasterMetricManager::inc_create_move_task_requests(int64_t val) {
    create_move_task_requests_.inc(val);
}
void MasterMetricManager::inc_create_move_task_failures(int64_t val) {
    create_move_task_failures_.inc(val);
}
void MasterMetricManager::inc_query_task_requests(int64_t val) {
    query_task_requests_.inc(val);
}
void MasterMetricManager::inc_query_task_failures(int64_t val) {
    query_task_failures_.inc(val);
}
void MasterMetricManager::inc_fetch_tasks_requests(int64_t val) {
    fetch_tasks_requests_.inc(val);
}
void MasterMetricManager::inc_fetch_tasks_failures(int64_t val) {
    fetch_tasks_failures_.inc(val);
}
void MasterMetricManager::inc_update_task_requests(int64_t val) {
    mark_task_to_complete_requests_.inc(val);
}
void MasterMetricManager::inc_update_task_failures(int64_t val) {
    mark_task_to_complete_failures_.inc(val);
}

// Task create, query, fetch Metrics Getters
int64_t MasterMetricManager::get_create_copy_task_requests() {
    return create_copy_task_requests_.value();
}
int64_t MasterMetricManager::get_create_copy_task_failures() {
    return create_copy_task_failures_.value();
}
int64_t MasterMetricManager::get_create_move_task_requests() {
    return create_move_task_requests_.value();
}
int64_t MasterMetricManager::get_create_move_task_failures() {
    return create_move_task_failures_.value();
}
int64_t MasterMetricManager::get_query_task_requests() {
    return query_task_requests_.value();
}
int64_t MasterMetricManager::get_query_task_failures() {
    return query_task_failures_.value();
}
int64_t MasterMetricManager::get_fetch_tasks_requests() {
    return fetch_tasks_requests_.value();
}
int64_t MasterMetricManager::get_fetch_tasks_failures() {
    return fetch_tasks_failures_.value();
}
int64_t MasterMetricManager::get_update_task_requests() {
    return mark_task_to_complete_requests_.value();
}
int64_t MasterMetricManager::get_update_task_failures() {
    return mark_task_to_complete_failures_.value();
}

void MasterMetricManager::project_weight_metadata(
    const WeightMetadataSnapshot& snapshot, uint64_t now_ms) {
    static constexpr std::array availability_labels{
        std::pair{WeightAvailabilityState::IMPORTING, "importing"},
        std::pair{WeightAvailabilityState::READY, "ready"},
        std::pair{WeightAvailabilityState::DEGRADED, "degraded"},
        std::pair{WeightAvailabilityState::DELETING, "deleting"},
        std::pair{WeightAvailabilityState::DELETED, "deleted"},
    };
    static constexpr std::array residency_labels{
        std::pair{WeightResidencyState::UNKNOWN, "unknown"},
        std::pair{WeightResidencyState::HOT, "hot"},
        std::pair{WeightResidencyState::COLD, "cold"},
        std::pair{WeightResidencyState::MIXED, "mixed"},
        std::pair{WeightResidencyState::ABSENT, "absent"},
    };

    for (const auto& [state, label] : availability_labels) {
        const auto count =
            std::count_if(snapshot.metadata.begin(), snapshot.metadata.end(),
                          [state](const auto& metadata) {
                              return metadata.availability == state;
                          });
        weight_revisions_by_availability_.update({label},
                                                 static_cast<int64_t>(count));
    }
    for (const auto& [state, label] : residency_labels) {
        const auto count =
            std::count_if(snapshot.metadata.begin(), snapshot.metadata.end(),
                          [state](const auto& metadata) {
                              return metadata.residency == state;
                          });
        weight_revisions_by_residency_.update({label},
                                              static_cast<int64_t>(count));
    }

    const auto active_leases = std::count_if(
        snapshot.leases.begin(), snapshot.leases.end(),
        [now_ms](const auto& lease) { return lease.expires_at_ms > now_ms; });
    weight_active_leases_.update(static_cast<int64_t>(active_leases));

    int64_t pending_operations = 0;
    uint64_t oldest_age_ms = 0;
    for (const auto& operation : snapshot.operations) {
        if (operation.message == "completed") {
            continue;
        }
        ++pending_operations;
        if (now_ms >= operation.started_at_ms) {
            oldest_age_ms =
                std::max(oldest_age_ms, now_ms - operation.started_at_ms);
        }
    }
    weight_pending_operations_.update(pending_operations);
    weight_oldest_operation_age_ms_.update(static_cast<int64_t>(
        std::min(oldest_age_ms,
                 static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))));
}

void MasterMetricManager::inc_weight_reconciliation_failures(int64_t val) {
    weight_reconciliation_failures_.inc(val);
}

int64_t MasterMetricManager::get_weight_revision_count(
    const std::string& availability) {
    return weight_revisions_by_availability_.value({availability});
}

int64_t MasterMetricManager::get_weight_residency_count(
    const std::string& residency) {
    return weight_revisions_by_residency_.value({residency});
}

int64_t MasterMetricManager::get_weight_active_leases() {
    return weight_active_leases_.value();
}

int64_t MasterMetricManager::get_weight_pending_operations() {
    return weight_pending_operations_.value();
}

int64_t MasterMetricManager::get_weight_oldest_operation_age_ms() {
    return weight_oldest_operation_age_ms_.value();
}

int64_t MasterMetricManager::get_weight_reconciliation_failures() {
    return weight_reconciliation_failures_.value();
}

// --- Serialization ---
std::string MasterMetricManager::serialize_metrics() {
    // Note: Following Prometheus style, metrics with value 0 that haven't
    // changed will not be included in the output. If all metrics are 0 and
    // unchanged, this function will return an empty string.
    std::stringstream ss;

    // Helper function to serialize a metric and append it to the stringstream
    auto serialize_metric = [&ss](auto& metric) {
        std::string metric_str;
        metric.serialize(metric_str);
        ss << metric_str;
    };

    // The generic lambda above accepts AllocatorMetric because it matches the
    // serialize(std::string&) shape of every other metric type here.
    allocator_metric_.Refresh();
    serialize_metric(allocator_metric_);

    // Serialize Gauges
    serialize_metric(mem_allocated_size_);
    serialize_metric(mem_total_capacity_);
    serialize_metric(mem_allocated_size_per_segment_);
    serialize_metric(mem_total_capacity_per_segment_);
    serialize_metric(nof_allocated_size_);
    serialize_metric(nof_total_capacity_);
    serialize_metric(nof_allocated_size_per_segment_);
    serialize_metric(nof_total_capacity_per_segment_);
    serialize_metric(file_allocated_size_);
    serialize_metric(file_total_capacity_);
    serialize_metric(dram_allocated_size_);
    serialize_metric(dram_total_capacity_);
    serialize_metric(dram_allocated_size_per_segment_);
    serialize_metric(dram_total_capacity_per_segment_);
    serialize_metric(cxl_allocated_size_);
    serialize_metric(cxl_total_capacity_);
    serialize_metric(cxl_allocated_size_per_segment_);
    serialize_metric(cxl_total_capacity_per_segment_);
    serialize_metric(dfs_allocated_size_);
    serialize_metric(dfs_total_capacity_);
    serialize_metric(dfs_file_count_);
    serialize_metric(key_count_);
    serialize_metric(key_count_by_group_);
    serialize_metric(value_bytes_by_group_);
    serialize_metric(soft_pin_key_count_);
    serialize_metric(active_clients_);
    serialize_metric(client_liveness_active_clients_);
    serialize_metric(client_liveness_suspected_clients_);
    serialize_metric(client_liveness_offline_clients_);
    serialize_metric(pending_client_offboarding_jobs_metric_);

    // Serialize Histogram
    serialize_metric(value_size_distribution_);
    serialize_metric(client_offboarding_duration_ms_);

    serialize_metric(client_liveness_suspected_transitions_);
    serialize_metric(client_liveness_recoveries_);
    serialize_metric(client_liveness_offline_transitions_);
    serialize_metric(client_offboarding_retries_);
    serialize_metric(client_offboarding_alerts_);

    // Serialize Request Counters
    serialize_metric(exist_key_requests_);
    serialize_metric(exist_key_failures_);
    serialize_metric(put_start_requests_);
    serialize_metric(put_start_failures_);
    serialize_metric(put_start_object_already_exists_);
    serialize_metric(put_start_alloc_failures_);
    serialize_metric(put_start_partial_allocations_);
    serialize_metric(put_end_requests_);
    serialize_metric(put_end_failures_);
    serialize_metric(put_revoke_requests_);
    serialize_metric(put_revoke_failures_);
    serialize_metric(get_replica_list_requests_);
    serialize_metric(get_replica_list_failures_);
    serialize_metric(get_replica_list_by_regex_requests_);
    serialize_metric(get_replica_list_by_regex_failures_);
    serialize_metric(remove_requests_);
    serialize_metric(remove_failures_);
    serialize_metric(remove_by_prefixes_requests_);
    serialize_metric(remove_by_prefixes_failures_);
    serialize_metric(remove_by_regex_requests_);
    serialize_metric(remove_by_regex_failures_);
    serialize_metric(remove_all_requests_);
    serialize_metric(remove_all_failures_);
    serialize_metric(mount_segment_requests_);
    serialize_metric(mount_segment_failures_);
    serialize_metric(unmount_segment_requests_);
    serialize_metric(unmount_segment_failures_);
    serialize_metric(remount_segment_requests_);
    serialize_metric(remount_segment_failures_);
    serialize_metric(mount_nof_segment_requests_);
    serialize_metric(mount_nof_segment_failures_);
    serialize_metric(unmount_nof_segment_requests_);
    serialize_metric(unmount_nof_segment_failures_);
    serialize_metric(remount_nof_segment_requests_);
    serialize_metric(remount_nof_segment_failures_);
    serialize_metric(ping_requests_);
    serialize_metric(ping_failures_);
    serialize_metric(nof_heartbeat_success_total_);
    serialize_metric(nof_heartbeat_failure_total_);
    serialize_metric(nof_heartbeat_timeout_total_);
    serialize_metric(nof_segments_unmounted_by_heartbeat_total_);
    serialize_metric(nof_heartbeat_probe_latency_ms_);

    // Serialize CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke
    // Counters
    serialize_metric(copy_start_requests_);
    serialize_metric(copy_start_failures_);
    serialize_metric(copy_end_requests_);
    serialize_metric(copy_end_failures_);
    serialize_metric(copy_revoke_requests_);
    serialize_metric(copy_revoke_failures_);
    serialize_metric(move_start_requests_);
    serialize_metric(move_start_failures_);
    serialize_metric(move_end_requests_);
    serialize_metric(move_end_failures_);
    serialize_metric(move_revoke_requests_);
    serialize_metric(move_revoke_failures_);
    serialize_metric(evict_disk_replica_requests_);
    serialize_metric(evict_disk_replica_failures_);

    // Serialize CreateCopyTask, CreateMoveTask, MarkTaskToComplete, QueryTask,
    // FetchTasks Request Counters
    serialize_metric(create_copy_task_requests_);
    serialize_metric(create_copy_task_failures_);
    serialize_metric(create_move_task_requests_);
    serialize_metric(create_move_task_failures_);
    serialize_metric(mark_task_to_complete_requests_);
    serialize_metric(mark_task_to_complete_failures_);
    serialize_metric(query_task_requests_);
    serialize_metric(query_task_failures_);
    serialize_metric(fetch_tasks_requests_);
    serialize_metric(fetch_tasks_failures_);

    // Serialize Batch Request Counters
    serialize_metric(batch_exist_key_requests_);
    serialize_metric(batch_exist_key_failures_);
    serialize_metric(batch_exist_key_partial_successes_);
    serialize_metric(batch_exist_key_items_);
    serialize_metric(batch_exist_key_failed_items_);
    serialize_metric(batch_query_ip_requests_);
    serialize_metric(batch_query_ip_failures_);
    serialize_metric(batch_query_ip_partial_successes_);
    serialize_metric(batch_query_ip_items_);
    serialize_metric(batch_query_ip_failed_items_);
    serialize_metric(batch_replica_clear_requests_);
    serialize_metric(batch_replica_clear_failures_);
    serialize_metric(batch_replica_clear_partial_successes_);
    serialize_metric(batch_replica_clear_items_);
    serialize_metric(batch_replica_clear_failed_items_);
    serialize_metric(batch_get_replica_list_requests_);
    serialize_metric(batch_get_replica_list_failures_);
    serialize_metric(batch_get_replica_list_partial_successes_);
    serialize_metric(batch_get_replica_list_items_);
    serialize_metric(batch_get_replica_list_failed_items_);
    serialize_metric(batch_put_start_requests_);
    serialize_metric(batch_put_start_failures_);
    serialize_metric(batch_put_start_object_already_exists_);
    serialize_metric(batch_put_start_partial_successes_);
    serialize_metric(batch_put_start_items_);
    serialize_metric(batch_put_start_failed_items_);
    serialize_metric(batch_put_end_requests_);
    serialize_metric(batch_put_end_failures_);
    serialize_metric(batch_put_end_partial_successes_);
    serialize_metric(batch_put_end_items_);
    serialize_metric(batch_put_end_failed_items_);
    serialize_metric(batch_put_revoke_requests_);
    serialize_metric(batch_put_revoke_failures_);
    serialize_metric(batch_put_revoke_partial_successes_);
    serialize_metric(batch_put_revoke_items_);
    serialize_metric(batch_put_revoke_failed_items_);

    // Serialize Store-observed cache reuse metrics
    serialize_metric(mem_cache_hit_nums_);
    serialize_metric(file_cache_hit_nums_);
    serialize_metric(mem_cache_hit_bytes_);
    serialize_metric(file_cache_hit_bytes_);
    serialize_metric(mem_cache_nums_);
    serialize_metric(file_cache_nums_);
    serialize_metric(valid_get_nums_);
    serialize_metric(total_get_nums_);

    // Serialize Eviction Counters
    serialize_metric(eviction_success_);
    serialize_metric(eviction_attempts_);
    serialize_metric(evicted_key_count_);
    serialize_metric(evicted_size_);
    serialize_metric(mem_eviction_success_);
    serialize_metric(mem_eviction_attempts_);
    serialize_metric(mem_evicted_key_count_);
    serialize_metric(mem_evicted_size_);
    serialize_metric(nof_eviction_success_);
    serialize_metric(nof_eviction_attempts_);
    serialize_metric(nof_evicted_key_count_);
    serialize_metric(nof_evicted_size_);

    // Serialize PutStart Discard Metrics
    serialize_metric(put_start_discard_cnt_);
    serialize_metric(put_start_release_cnt_);
    serialize_metric(put_start_discarded_staging_size_);

    // Serialize Promotion-on-hit Metrics
    serialize_metric(promotion_in_flight_metric_);
    serialize_metric(promotion_admitted_);
    serialize_metric(promotion_completed_);
    serialize_metric(promotion_completed_bytes_);
    serialize_metric(promotion_expired_);
    serialize_metric(promotion_failed_);
    serialize_metric(promotion_cancelled_);
    serialize_metric(promotion_rejected_frequency_);
    serialize_metric(promotion_rejected_watermark_);
    serialize_metric(promotion_rejected_cap_);
    serialize_metric(promotion_candidate_recorded_);
    serialize_metric(promotion_candidate_admitted_);
    serialize_metric(promotion_candidate_admission_rejected_);
    serialize_metric(promotion_candidate_expired_evaluated_);
    serialize_metric(promotion_candidate_expired_unevaluated_);
    serialize_metric(promotion_candidate_dropped_limit_);
    serialize_metric(tenant_quota_reject_total_);
    serialize_metric(standby_restore_rejected_objects_total_);
    serialize_metric(tenant_evict_bytes_total_);
    serialize_metric(offload_enqueued_total_);
    serialize_metric(offload_completed_total_);
    serialize_metric(offload_failed_total_);
    serialize_metric(offload_cancelled_total_);
    serialize_metric(offload_enqueue_rejected_total_);
    serialize_metric(offload_evict_pending_bytes_);
    serialize_metric(offload_evict_pending_objects_);
    serialize_metric(offload_evict_stalled_bytes_);
    serialize_metric(offload_evict_no_room_total_);
    serialize_metric(offload_evict_freed_total_);
    serialize_metric(offload_evict_freed_bytes_total_);
    serialize_metric(offload_evict_kept_total_);
    serialize_metric(offload_evict_round_skipped_total_);
    serialize_metric(offload_evict_stale_landings_total_);
    serialize_metric(offload_evict_detached_total_);
    serialize_metric(offload_evict_waited_for_frees_total_);
    serialize_metric(offload_evict_write_latency_ms_);
    serialize_metric(offload_evict_free_latency_ms_);
    serialize_metric(offload_evict_lease_wait_total_);
    serialize_metric(weight_revisions_by_availability_);
    serialize_metric(weight_revisions_by_residency_);
    serialize_metric(weight_active_leases_);
    serialize_metric(weight_pending_operations_);
    serialize_metric(weight_oldest_operation_age_ms_);
    serialize_metric(weight_reconciliation_failures_);
    serialize_metric(build_info_);

    return ss.str();
}

MasterMetricManager::CacheHitStatDict
MasterMetricManager::calculate_cache_stats() {
    MasterMetricManager::CacheHitStatDict stats_dict;
    int64_t mem_cache_hits = mem_cache_hit_nums_.value();
    int64_t ssd_cache_hits = file_cache_hit_nums_.value();
    int64_t mem_total_cache = mem_cache_nums_.value();
    int64_t ssd_total_cache = file_cache_nums_.value();

    int64_t total_hits = mem_cache_hits + ssd_cache_hits;
    int64_t total_cache = mem_total_cache + ssd_total_cache;

    int64_t valid_get_nums = valid_get_nums_.value();
    int64_t total_get_nums = total_get_nums_.value();

    // These values divide cumulative Store-observed hits by the current cached
    // object count. They are not bounded request/token-level hit ratios; that
    // end-to-end metric belongs to Conductor or the inference engine.
    double mem_hits_per_current_cached_object = 0.0;
    if (mem_total_cache > 0) {
        mem_hits_per_current_cached_object =
            static_cast<double>(mem_cache_hits) /
            static_cast<double>(mem_total_cache);
        mem_hits_per_current_cached_object =
            std::round(mem_hits_per_current_cached_object * 100.0) / 100.0;
    }

    double ssd_hits_per_current_cached_object = 0.0;
    if (ssd_total_cache > 0) {
        ssd_hits_per_current_cached_object =
            static_cast<double>(ssd_cache_hits) /
            static_cast<double>(ssd_total_cache);
        ssd_hits_per_current_cached_object =
            std::round(ssd_hits_per_current_cached_object * 100.0) / 100.0;
    }

    double overall_hits_per_current_cached_object = 0.0;
    if (total_cache > 0) {
        overall_hits_per_current_cached_object =
            static_cast<double>(total_hits) / static_cast<double>(total_cache);
        overall_hits_per_current_cached_object =
            std::round(overall_hits_per_current_cached_object * 100.0) / 100.0;
    }

    double valid_get_rate = 0.0;
    if (total_get_nums > 0) {
        valid_get_rate = static_cast<double>(valid_get_nums) /
                         static_cast<double>(total_get_nums);
        valid_get_rate = std::round(valid_get_rate * 100.0) / 100.0;
    }

    add_stat_to_dict(stats_dict, CacheHitStat::MEMORY_HITS, mem_cache_hits);
    add_stat_to_dict(stats_dict, CacheHitStat::SSD_HITS, ssd_cache_hits);
    add_stat_to_dict(stats_dict, CacheHitStat::MEMORY_TOTAL, mem_total_cache);
    add_stat_to_dict(stats_dict, CacheHitStat::SSD_TOTAL, ssd_total_cache);
    add_stat_to_dict(stats_dict, CacheHitStat::MEMORY_HIT_RATE,
                     mem_hits_per_current_cached_object);
    add_stat_to_dict(stats_dict, CacheHitStat::SSD_HIT_RATE,
                     ssd_hits_per_current_cached_object);
    add_stat_to_dict(stats_dict, CacheHitStat::OVERALL_HIT_RATE,
                     overall_hits_per_current_cached_object);
    add_stat_to_dict(stats_dict, CacheHitStat::VALID_GET_RATE, valid_get_rate);
    return stats_dict;
}

void MasterMetricManager::add_stat_to_dict(
    MasterMetricManager::CacheHitStatDict& dict,
    MasterMetricManager::CacheHitStat type, double value) {
    auto it = stat_names_.find(type);
    if (it != stat_names_.end()) {
        dict[it->first] = value;
    }
}

// --- Human-Readable Summary ---
std::string MasterMetricManager::get_summary_string() {
    return get_summary_string(false);
}

std::string MasterMetricManager::get_summary_string_and_update_snapshot() {
    return get_summary_string(true);
}

std::string MasterMetricManager::get_summary_string(
    bool update_summary_snapshot) {
    std::stringstream ss;

    // --- Get current values ---
    int64_t mem_allocated = mem_allocated_size_.value();
    int64_t mem_capacity = mem_total_capacity_.value();
    int64_t ram_allocated = dram_allocated_size_.value();
    int64_t ram_capacity = dram_total_capacity_.value();
    int64_t cxl_allocated = cxl_allocated_size_.value();
    int64_t cxl_capacity = cxl_total_capacity_.value();
    int64_t nof_allocated = nof_allocated_size_.value();
    int64_t nof_capacity = nof_total_capacity_.value();
    int64_t file_allocated = file_allocated_size_.value();
    [[maybe_unused]] int64_t file_capacity = file_total_capacity_.value();
    int64_t dfs_allocated = dfs_allocated_size_.value();
    int64_t dfs_capacity = dfs_total_capacity_.value();
    int64_t dfs_files = dfs_file_count_.value();
    int64_t keys = key_count_.value();
    int64_t soft_pin_keys = soft_pin_key_count_.value();
    int64_t active_clients = active_clients_.value();

    // Request counters
    int64_t exist_keys = exist_key_requests_.value();
    int64_t exist_key_fails = exist_key_failures_.value();
    int64_t put_starts = put_start_requests_.value();
    int64_t put_start_fails = put_start_failures_.value();
    int64_t put_start_alloc_fails = put_start_alloc_failures_.value();
    int64_t put_start_partial_allocs = put_start_partial_allocations_.value();
    int64_t put_ends = put_end_requests_.value();
    int64_t put_end_fails = put_end_failures_.value();
    int64_t put_revoke_requests = put_revoke_requests_.value();
    int64_t put_revoke_fails = put_revoke_failures_.value();
    int64_t get_replicas = get_replica_list_requests_.value();
    int64_t get_replica_fails = get_replica_list_failures_.value();
    int64_t removes = remove_requests_.value();
    int64_t remove_fails = remove_failures_.value();
    int64_t remove_all = remove_all_requests_.value();
    int64_t remove_all_fails = remove_all_failures_.value();
    int64_t create_move_tasks = create_move_task_requests_.value();
    int64_t create_move_task_fails = create_move_task_failures_.value();
    int64_t create_copy_tasks = create_copy_task_requests_.value();
    int64_t create_copy_task_fails = create_copy_task_failures_.value();
    int64_t query_tasks = query_task_requests_.value();
    int64_t query_task_fails = query_task_failures_.value();
    int64_t fetch_tasks = fetch_tasks_requests_.value();
    int64_t fetch_task_fails = fetch_tasks_failures_.value();

    // CopyStart, CopyEnd, CopyRevoke, MoveStart, MoveEnd, MoveRevoke counters
    int64_t copy_starts = copy_start_requests_.value();
    int64_t copy_start_fails = copy_start_failures_.value();
    int64_t copy_ends = copy_end_requests_.value();
    int64_t copy_end_fails = copy_end_failures_.value();
    int64_t copy_revokes = copy_revoke_requests_.value();
    int64_t copy_revoke_fails = copy_revoke_failures_.value();
    int64_t move_starts = move_start_requests_.value();
    int64_t move_start_fails = move_start_failures_.value();
    int64_t move_ends = move_end_requests_.value();
    int64_t move_end_fails = move_end_failures_.value();
    int64_t move_revokes = move_revoke_requests_.value();
    int64_t move_revoke_fails = move_revoke_failures_.value();
    int64_t evict_disk_replicas = evict_disk_replica_requests_.value();
    int64_t evict_disk_replica_fails = evict_disk_replica_failures_.value();

    // Batch request counters
    int64_t batch_put_start_requests = batch_put_start_requests_.value();
    int64_t batch_put_start_fails = batch_put_start_failures_.value();
    int64_t batch_put_start_partial_successes =
        batch_put_start_partial_successes_.value();
    int64_t batch_put_start_items = batch_put_start_items_.value();
    int64_t batch_put_start_failed_items =
        batch_put_start_failed_items_.value();
    int64_t batch_put_end_requests = batch_put_end_requests_.value();
    int64_t batch_put_end_fails = batch_put_end_failures_.value();
    int64_t batch_put_end_partial_successes =
        batch_put_end_partial_successes_.value();
    int64_t batch_put_end_items = batch_put_end_items_.value();
    int64_t batch_put_end_failed_items = batch_put_end_failed_items_.value();
    int64_t batch_put_revoke_requests = batch_put_revoke_requests_.value();
    int64_t batch_put_revoke_fails = batch_put_revoke_failures_.value();
    int64_t batch_put_revoke_partial_successes =
        batch_put_revoke_partial_successes_.value();
    int64_t batch_put_revoke_items = batch_put_revoke_items_.value();
    int64_t batch_put_revoke_failed_items =
        batch_put_revoke_failed_items_.value();
    int64_t batch_get_replica_list_requests =
        batch_get_replica_list_requests_.value();
    int64_t batch_get_replica_list_fails =
        batch_get_replica_list_failures_.value();
    int64_t batch_get_replica_list_partial_successes =
        batch_get_replica_list_partial_successes_.value();
    int64_t batch_get_replica_list_items =
        batch_get_replica_list_items_.value();
    int64_t batch_get_replica_list_failed_items =
        batch_get_replica_list_failed_items_.value();
    int64_t batch_exist_key_requests = batch_exist_key_requests_.value();
    int64_t batch_exist_key_fails = batch_exist_key_failures_.value();
    int64_t batch_exist_key_partial_successes =
        batch_exist_key_partial_successes_.value();
    int64_t batch_exist_key_items = batch_exist_key_items_.value();
    int64_t batch_exist_key_failed_items =
        batch_exist_key_failed_items_.value();
    int64_t batch_query_ip_requests = batch_query_ip_requests_.value();
    int64_t batch_query_ip_fails = batch_query_ip_failures_.value();
    int64_t batch_query_ip_partial_successes =
        batch_query_ip_partial_successes_.value();
    int64_t batch_query_ip_items = batch_query_ip_items_.value();
    int64_t batch_query_ip_failed_items = batch_query_ip_failed_items_.value();
    int64_t batch_replica_clear_requests =
        batch_replica_clear_requests_.value();
    int64_t batch_replica_clear_fails = batch_replica_clear_failures_.value();
    int64_t batch_replica_clear_partial_successes =
        batch_replica_clear_partial_successes_.value();
    int64_t batch_replica_clear_items = batch_replica_clear_items_.value();
    int64_t batch_replica_clear_failed_items =
        batch_replica_clear_failed_items_.value();

    // Eviction counters
    // Total counters
    int64_t eviction_success = eviction_success_.value();
    int64_t eviction_attempts = eviction_attempts_.value();
    int64_t evicted_key_count = evicted_key_count_.value();
    int64_t evicted_size = evicted_size_.value();
    // Mem eviction counters
    int64_t mem_eviction_success = mem_eviction_success_.value();
    int64_t mem_eviction_attempts = mem_eviction_attempts_.value();
    int64_t mem_evicted_key_count = mem_evicted_key_count_.value();
    int64_t mem_evicted_size = mem_evicted_size_.value();
    // NoF eviction counters
    int64_t nof_eviction_success = nof_eviction_success_.value();
    int64_t nof_eviction_attempts = nof_eviction_attempts_.value();
    int64_t nof_evicted_key_count = nof_evicted_key_count_.value();
    int64_t nof_evicted_size = nof_evicted_size_.value();

    // Ping counters
    int64_t ping = ping_requests_.value();
    int64_t ping_fails = ping_failures_.value();

    // Discard counters
    int64_t put_start_discard_cnt = put_start_discard_cnt_.value();
    int64_t put_start_release_cnt = put_start_release_cnt_.value();
    int64_t put_start_discarded_staging_size =
        put_start_discarded_staging_size_.value();

    SummaryCounters current_counters;
    current_counters.exist_keys = exist_keys;
    current_counters.exist_key_fails = exist_key_fails;
    current_counters.put_starts = put_starts;
    current_counters.put_start_fails = put_start_fails;
    current_counters.put_start_alloc_fails = put_start_alloc_fails;
    current_counters.put_start_partial_allocs = put_start_partial_allocs;
    current_counters.put_ends = put_ends;
    current_counters.put_end_fails = put_end_fails;
    current_counters.put_revoke_requests = put_revoke_requests;
    current_counters.put_revoke_fails = put_revoke_fails;
    current_counters.get_replicas = get_replicas;
    current_counters.get_replica_fails = get_replica_fails;
    current_counters.removes = removes;
    current_counters.remove_fails = remove_fails;
    current_counters.remove_all = remove_all;
    current_counters.remove_all_fails = remove_all_fails;
    current_counters.create_move_tasks = create_move_tasks;
    current_counters.create_move_task_fails = create_move_task_fails;
    current_counters.create_copy_tasks = create_copy_tasks;
    current_counters.create_copy_task_fails = create_copy_task_fails;
    current_counters.query_tasks = query_tasks;
    current_counters.query_task_fails = query_task_fails;
    current_counters.fetch_tasks = fetch_tasks;
    current_counters.fetch_task_fails = fetch_task_fails;
    current_counters.copy_starts = copy_starts;
    current_counters.copy_start_fails = copy_start_fails;
    current_counters.copy_ends = copy_ends;
    current_counters.copy_end_fails = copy_end_fails;
    current_counters.copy_revokes = copy_revokes;
    current_counters.copy_revoke_fails = copy_revoke_fails;
    current_counters.move_starts = move_starts;
    current_counters.move_start_fails = move_start_fails;
    current_counters.move_ends = move_ends;
    current_counters.move_end_fails = move_end_fails;
    current_counters.move_revokes = move_revokes;
    current_counters.move_revoke_fails = move_revoke_fails;
    current_counters.evict_disk_replicas = evict_disk_replicas;
    current_counters.evict_disk_replica_fails = evict_disk_replica_fails;
    current_counters.batch_put_start_requests = batch_put_start_requests;
    current_counters.batch_put_start_fails = batch_put_start_fails;
    current_counters.batch_put_start_partial_successes =
        batch_put_start_partial_successes;
    current_counters.batch_put_start_items = batch_put_start_items;
    current_counters.batch_put_start_failed_items =
        batch_put_start_failed_items;
    current_counters.batch_put_end_requests = batch_put_end_requests;
    current_counters.batch_put_end_fails = batch_put_end_fails;
    current_counters.batch_put_end_partial_successes =
        batch_put_end_partial_successes;
    current_counters.batch_put_end_items = batch_put_end_items;
    current_counters.batch_put_end_failed_items = batch_put_end_failed_items;
    current_counters.batch_put_revoke_requests = batch_put_revoke_requests;
    current_counters.batch_put_revoke_fails = batch_put_revoke_fails;
    current_counters.batch_put_revoke_partial_successes =
        batch_put_revoke_partial_successes;
    current_counters.batch_put_revoke_items = batch_put_revoke_items;
    current_counters.batch_put_revoke_failed_items =
        batch_put_revoke_failed_items;
    current_counters.batch_get_replica_list_requests =
        batch_get_replica_list_requests;
    current_counters.batch_get_replica_list_fails =
        batch_get_replica_list_fails;
    current_counters.batch_get_replica_list_partial_successes =
        batch_get_replica_list_partial_successes;
    current_counters.batch_get_replica_list_items =
        batch_get_replica_list_items;
    current_counters.batch_get_replica_list_failed_items =
        batch_get_replica_list_failed_items;
    current_counters.batch_exist_key_requests = batch_exist_key_requests;
    current_counters.batch_exist_key_fails = batch_exist_key_fails;
    current_counters.batch_exist_key_partial_successes =
        batch_exist_key_partial_successes;
    current_counters.batch_exist_key_items = batch_exist_key_items;
    current_counters.batch_exist_key_failed_items =
        batch_exist_key_failed_items;
    current_counters.batch_query_ip_requests = batch_query_ip_requests;
    current_counters.batch_query_ip_fails = batch_query_ip_fails;
    current_counters.batch_query_ip_partial_successes =
        batch_query_ip_partial_successes;
    current_counters.batch_query_ip_items = batch_query_ip_items;
    current_counters.batch_query_ip_failed_items = batch_query_ip_failed_items;
    current_counters.batch_replica_clear_requests =
        batch_replica_clear_requests;
    current_counters.batch_replica_clear_fails = batch_replica_clear_fails;
    current_counters.batch_replica_clear_partial_successes =
        batch_replica_clear_partial_successes;
    current_counters.batch_replica_clear_items = batch_replica_clear_items;
    current_counters.batch_replica_clear_failed_items =
        batch_replica_clear_failed_items;
    current_counters.eviction_success = eviction_success;
    current_counters.eviction_attempts = eviction_attempts;
    current_counters.evicted_key_count = evicted_key_count;
    current_counters.evicted_size = evicted_size;
    current_counters.mem_eviction_success = mem_eviction_success;
    current_counters.mem_eviction_attempts = mem_eviction_attempts;
    current_counters.mem_evicted_key_count = mem_evicted_key_count;
    current_counters.mem_evicted_size = mem_evicted_size;
    current_counters.nof_eviction_success = nof_eviction_success;
    current_counters.nof_eviction_attempts = nof_eviction_attempts;
    current_counters.nof_evicted_key_count = nof_evicted_key_count;
    current_counters.nof_evicted_size = nof_evicted_size;
    current_counters.ping = ping;
    current_counters.ping_fails = ping_fails;
    current_counters.mark_task_to_complete_requests =
        mark_task_to_complete_requests_.value();
    current_counters.mark_task_to_complete_fails =
        mark_task_to_complete_failures_.value();

    SummaryCounters previous_counters = current_counters;
    bool has_previous_summary = false;
    double elapsed_seconds = 0.0;
    const auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lock(summary_snapshot_mutex_);
        has_previous_summary = summary_snapshot_.initialized;
        if (has_previous_summary) {
            previous_counters = summary_snapshot_.counters;
            elapsed_seconds =
                std::chrono::duration<double>(now - summary_snapshot_.timestamp)
                    .count();
        }
        if (update_summary_snapshot) {
            summary_snapshot_.initialized = true;
            summary_snapshot_.timestamp = now;
            summary_snapshot_.counters = current_counters;
        }
    }

    auto delta = [&](int64_t SummaryCounters::* field) {
        if (!has_previous_summary) {
            return int64_t{0};
        }
        int64_t value = current_counters.*field - previous_counters.*field;
        return value > 0 ? value : int64_t{0};
    };
    auto rate = [&](int64_t value) {
        if (elapsed_seconds <= 0.0) {
            return 0.0;
        }
        return static_cast<double>(value) / elapsed_seconds;
    };
    auto format_rate_value = [&](int64_t value) {
        std::ostringstream rate_stream;
        rate_stream << std::fixed << std::setprecision(2) << rate(value);
        return rate_stream.str();
    };
    auto format_rate_pair = [&](int64_t success, int64_t total) {
        return format_rate_value(success) + "/" + format_rate_value(total);
    };
    auto format_rate_triple = [&](int64_t success, int64_t partial_success,
                                  int64_t total) {
        return format_rate_value(success) + "/" +
               format_rate_value(partial_success) + "/" +
               format_rate_value(total);
    };

    // --- Format the summary string ---
    ss << "Mem Storage: " << byte_size_to_string(mem_allocated) << " / "
       << byte_size_to_string(mem_capacity);
    if (mem_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)mem_allocated / (double)mem_capacity * 100.0) << "%)";
    }
    ss << " | DRAM Storage: " << byte_size_to_string(ram_allocated) << " / "
       << byte_size_to_string(ram_capacity);
    if (ram_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)ram_allocated / (double)ram_capacity * 100.0) << "%)";
    }
    ss << " | CXL Storage: " << byte_size_to_string(cxl_allocated) << " / "
       << byte_size_to_string(cxl_capacity);
    if (cxl_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)cxl_allocated / (double)cxl_capacity * 100.0) << "%)";
    }
    int64_t file_display_capacity = get_total_file_capacity();
    ss << " | NVMe-oF SSD: " << byte_size_to_string(nof_allocated) << " / "
       << byte_size_to_string(nof_capacity);
    if (nof_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)nof_allocated / (double)nof_capacity * 100.0) << "%)";
    }
    ss << " | SSD Storage: " << byte_size_to_string(file_allocated) << " / "
       << byte_size_to_string(file_display_capacity);
    if (dfs_capacity > 0 || dfs_allocated > 0 || dfs_files > 0) {
        ss << " | DFS: " << byte_size_to_string(dfs_allocated) << " / "
           << byte_size_to_string(dfs_capacity);
        if (dfs_capacity > 0) {
            ss << " (" << std::fixed << std::setprecision(1)
               << ((double)dfs_allocated / (double)dfs_capacity * 100.0)
               << "%)";
        }
        ss << " files=" << dfs_files;
    }
    ss << " | Keys: " << keys << " (soft-pinned: " << soft_pin_keys << ")";
    ss << " | Clients: " << active_clients;

    // Request summary - rate per second of the last window
    ss << " | Requests (Success/Total per sec): ";
    ss << "PutStart="
       << format_rate_pair(delta(&SummaryCounters::put_starts) -
                               delta(&SummaryCounters::put_start_fails),
                           delta(&SummaryCounters::put_starts))
       << ", ";
    ss << "PutEnd="
       << format_rate_pair(delta(&SummaryCounters::put_ends) -
                               delta(&SummaryCounters::put_end_fails),
                           delta(&SummaryCounters::put_ends))
       << ", ";
    ss << "PutRevoke="
       << format_rate_pair(delta(&SummaryCounters::put_revoke_requests) -
                               delta(&SummaryCounters::put_revoke_fails),
                           delta(&SummaryCounters::put_revoke_requests))
       << ", ";
    ss << "Get="
       << format_rate_pair(delta(&SummaryCounters::get_replicas) -
                               delta(&SummaryCounters::get_replica_fails),
                           delta(&SummaryCounters::get_replicas))
       << ", ";
    ss << "Exist="
       << format_rate_pair(delta(&SummaryCounters::exist_keys) -
                               delta(&SummaryCounters::exist_key_fails),
                           delta(&SummaryCounters::exist_keys))
       << ", ";
    ss << "Del="
       << format_rate_pair(delta(&SummaryCounters::removes) -
                               delta(&SummaryCounters::remove_fails),
                           delta(&SummaryCounters::removes))
       << ", ";
    ss << "DelAll="
       << format_rate_pair(delta(&SummaryCounters::remove_all) -
                               delta(&SummaryCounters::remove_all_fails),
                           delta(&SummaryCounters::remove_all))
       << ", ";
    ss << "Ping="
       << format_rate_pair(delta(&SummaryCounters::ping) -
                               delta(&SummaryCounters::ping_fails),
                           delta(&SummaryCounters::ping))
       << ", ";
    ss << "CopyStart="
       << format_rate_pair(delta(&SummaryCounters::copy_starts) -
                               delta(&SummaryCounters::copy_start_fails),
                           delta(&SummaryCounters::copy_starts))
       << ", ";
    ss << "CopyEnd="
       << format_rate_pair(delta(&SummaryCounters::copy_ends) -
                               delta(&SummaryCounters::copy_end_fails),
                           delta(&SummaryCounters::copy_ends))
       << ", ";
    ss << "CopyRevoke="
       << format_rate_pair(delta(&SummaryCounters::copy_revokes) -
                               delta(&SummaryCounters::copy_revoke_fails),
                           delta(&SummaryCounters::copy_revokes))
       << ", ";
    ss << "MoveStart="
       << format_rate_pair(delta(&SummaryCounters::move_starts) -
                               delta(&SummaryCounters::move_start_fails),
                           delta(&SummaryCounters::move_starts))
       << ", ";
    ss << "MoveEnd="
       << format_rate_pair(delta(&SummaryCounters::move_ends) -
                               delta(&SummaryCounters::move_end_fails),
                           delta(&SummaryCounters::move_ends))
       << ", ";
    ss << "MoveRevoke="
       << format_rate_pair(delta(&SummaryCounters::move_revokes) -
                               delta(&SummaryCounters::move_revoke_fails),
                           delta(&SummaryCounters::move_revokes))
       << ", ";
    ss << "EvictDiskReplica="
       << format_rate_pair(
              delta(&SummaryCounters::evict_disk_replicas) -
                  delta(&SummaryCounters::evict_disk_replica_fails),
              delta(&SummaryCounters::evict_disk_replicas));

    // Batch request summary
    ss << " | Batch Requests "
          "(per sec, Req=Success/PartialSuccess/Total, "
          "Item=Success/Total): ";
    ss << "PutStart:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_put_start_requests) -
                  delta(&SummaryCounters::batch_put_start_fails) -
                  delta(&SummaryCounters::batch_put_start_partial_successes),
              delta(&SummaryCounters::batch_put_start_partial_successes),
              delta(&SummaryCounters::batch_put_start_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_put_start_items) -
                  delta(&SummaryCounters::batch_put_start_failed_items),
              delta(&SummaryCounters::batch_put_start_items))
       << "), ";
    ss << "PutEnd:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_put_end_requests) -
                  delta(&SummaryCounters::batch_put_end_fails) -
                  delta(&SummaryCounters::batch_put_end_partial_successes),
              delta(&SummaryCounters::batch_put_end_partial_successes),
              delta(&SummaryCounters::batch_put_end_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_put_end_items) -
                  delta(&SummaryCounters::batch_put_end_failed_items),
              delta(&SummaryCounters::batch_put_end_items))
       << "), ";
    ss << "PutRevoke:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_put_revoke_requests) -
                  delta(&SummaryCounters::batch_put_revoke_fails) -
                  delta(&SummaryCounters::batch_put_revoke_partial_successes),
              delta(&SummaryCounters::batch_put_revoke_partial_successes),
              delta(&SummaryCounters::batch_put_revoke_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_put_revoke_items) -
                  delta(&SummaryCounters::batch_put_revoke_failed_items),
              delta(&SummaryCounters::batch_put_revoke_items))
       << "), ";
    ss << "Get:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_get_replica_list_requests) -
                  delta(&SummaryCounters::batch_get_replica_list_fails) -
                  delta(&SummaryCounters::
                            batch_get_replica_list_partial_successes),
              delta(&SummaryCounters::batch_get_replica_list_partial_successes),
              delta(&SummaryCounters::batch_get_replica_list_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_get_replica_list_items) -
                  delta(&SummaryCounters::batch_get_replica_list_failed_items),
              delta(&SummaryCounters::batch_get_replica_list_items))
       << "), ";
    ss << "ExistKey:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_exist_key_requests) -
                  delta(&SummaryCounters::batch_exist_key_fails) -
                  delta(&SummaryCounters::batch_exist_key_partial_successes),
              delta(&SummaryCounters::batch_exist_key_partial_successes),
              delta(&SummaryCounters::batch_exist_key_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_exist_key_items) -
                  delta(&SummaryCounters::batch_exist_key_failed_items),
              delta(&SummaryCounters::batch_exist_key_items))
       << "), ";
    ss << "QueryIp:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_query_ip_requests) -
                  delta(&SummaryCounters::batch_query_ip_fails) -
                  delta(&SummaryCounters::batch_query_ip_partial_successes),
              delta(&SummaryCounters::batch_query_ip_partial_successes),
              delta(&SummaryCounters::batch_query_ip_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_query_ip_items) -
                  delta(&SummaryCounters::batch_query_ip_failed_items),
              delta(&SummaryCounters::batch_query_ip_items))
       << "), ";
    ss << "Clear:(Req="
       << format_rate_triple(
              delta(&SummaryCounters::batch_replica_clear_requests) -
                  delta(&SummaryCounters::batch_replica_clear_fails) -
                  delta(
                      &SummaryCounters::batch_replica_clear_partial_successes),
              delta(&SummaryCounters::batch_replica_clear_partial_successes),
              delta(&SummaryCounters::batch_replica_clear_requests))
       << ", Item="
       << format_rate_pair(
              delta(&SummaryCounters::batch_replica_clear_items) -
                  delta(&SummaryCounters::batch_replica_clear_failed_items),
              delta(&SummaryCounters::batch_replica_clear_items))
       << "), ";

    ss << "CreateMoveTask:(Req="
       << format_rate_pair(delta(&SummaryCounters::create_move_tasks) -
                               delta(&SummaryCounters::create_move_task_fails),
                           delta(&SummaryCounters::create_move_tasks))
       << "), ";
    ss << "CreateCopyTask:(Req="
       << format_rate_pair(delta(&SummaryCounters::create_copy_tasks) -
                               delta(&SummaryCounters::create_copy_task_fails),
                           delta(&SummaryCounters::create_copy_tasks))
       << "), ";
    ss << "QueryTask:(Req="
       << format_rate_pair(delta(&SummaryCounters::query_tasks) -
                               delta(&SummaryCounters::query_task_fails),
                           delta(&SummaryCounters::query_tasks))
       << "), ";
    ss << "FetchTasks:(Req="
       << format_rate_pair(delta(&SummaryCounters::fetch_tasks) -
                               delta(&SummaryCounters::fetch_task_fails),
                           delta(&SummaryCounters::fetch_tasks))
       << "), ";
    ss << "MarkTaskToComplete:(Req="
       << format_rate_pair(
              delta(&SummaryCounters::mark_task_to_complete_requests) -
                  delta(&SummaryCounters::mark_task_to_complete_fails),
              delta(&SummaryCounters::mark_task_to_complete_requests))
       << ")";
    // Eviction counters are cumulative. Request counters above are reported as
    // window rates, but eviction totals are used to track long-running pressure
    // and should not reset after each admin metrics snapshot.
    ss << " | Eviction: "
       << "Success/Attempts=" << eviction_success << "/" << eviction_attempts
       << ", "
       << "AllocFail=" << delta(&SummaryCounters::put_start_alloc_fails) << ", "
       << "PartialAlloc=" << delta(&SummaryCounters::put_start_partial_allocs)
       << ", "
       << "keys=" << evicted_key_count << ", "
       << "size=" << byte_size_to_string(evicted_size);
    // mem eviction
    ss << " | Mem Eviction: "
       << "Success/Attempts=" << mem_eviction_success << "/"
       << mem_eviction_attempts << ", "
       << "keys=" << mem_evicted_key_count << ", "
       << "size=" << byte_size_to_string(mem_evicted_size);
    // nof eviction
    ss << " | NoF Eviction: "
       << "Success/Attempts=" << nof_eviction_success << "/"
       << nof_eviction_attempts << ", "
       << "keys=" << nof_evicted_key_count << ", "
       << "size=" << byte_size_to_string(nof_evicted_size);

    // Discard summary
    ss << " | Discard: " << "Released/Total=" << put_start_release_cnt << "/"
       << put_start_discard_cnt << ", StagingSize="
       << byte_size_to_string(put_start_discarded_staging_size);

    // Promotion-on-hit summary (counters are cumulative, not deltas; the
    // gauge is current-state).
    ss << " | Promotion: "
       << "in_flight=" << promotion_in_flight_metric_.value() << ", "
       << "admitted=" << promotion_admitted_.value() << ", "
       << "completed=" << promotion_completed_.value() << ", "
       << "failed=" << promotion_failed_.value() << ", "
       << "cancelled=" << promotion_cancelled_.value() << ", "
       << "expired=" << promotion_expired_.value() << ", "
       << "bytes=" << byte_size_to_string(promotion_completed_bytes_.value())
       << ", "
       << "rejected(freq/wm/cap)=" << promotion_rejected_frequency_.value()
       << "/" << promotion_rejected_watermark_.value() << "/"
       << promotion_rejected_cap_.value();

    return ss.str();
}

}  // namespace mooncake
