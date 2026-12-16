#pragma once

#include <cstdint>

#include "metrics/primitives.h"

namespace mooncake {

// Single-key & control RPC counters (defined in rpc_service.cpp).
MC_DECLARE_COUNTER(master_put_start_requests_total);
MC_DECLARE_COUNTER(master_put_start_failures_total);
MC_DECLARE_COUNTER(master_put_start_object_already_exists_total);
MC_DECLARE_COUNTER(master_put_end_requests_total);
MC_DECLARE_COUNTER(master_put_end_failures_total);
MC_DECLARE_COUNTER(master_put_revoke_requests_total);
MC_DECLARE_COUNTER(master_put_revoke_failures_total);
MC_DECLARE_COUNTER(master_get_replica_list_requests_total);
MC_DECLARE_COUNTER(master_get_replica_list_failures_total);
MC_DECLARE_COUNTER(master_get_replica_list_by_regex_requests_total);
MC_DECLARE_COUNTER(master_get_replica_list_by_regex_failures_total);
MC_DECLARE_COUNTER(master_exist_key_requests_total);
MC_DECLARE_COUNTER(master_exist_key_failures_total);
MC_DECLARE_COUNTER(master_remove_requests_total);
MC_DECLARE_COUNTER(master_remove_failures_total);
MC_DECLARE_COUNTER(master_remove_by_prefixes_requests_total);
MC_DECLARE_COUNTER(master_remove_by_prefixes_failures_total);
MC_DECLARE_COUNTER(master_remove_by_regex_requests_total);
MC_DECLARE_COUNTER(master_remove_by_regex_failures_total);
MC_DECLARE_COUNTER(master_remove_all_requests_total);
MC_DECLARE_COUNTER(master_remove_all_failures_total);

MC_DECLARE_COUNTER(master_mount_segment_requests_total);
MC_DECLARE_COUNTER(master_mount_segment_failures_total);
MC_DECLARE_COUNTER(master_unmount_segment_requests_total);
MC_DECLARE_COUNTER(master_unmount_segment_failures_total);
MC_DECLARE_COUNTER(master_remount_segment_requests_total);
MC_DECLARE_COUNTER(master_remount_segment_failures_total);
MC_DECLARE_COUNTER(master_mount_nof_segment_requests_total);
MC_DECLARE_COUNTER(master_mount_nof_segment_failures_total);
MC_DECLARE_COUNTER(master_unmount_nof_segment_requests_total);
MC_DECLARE_COUNTER(master_unmount_nof_segment_failures_total);
MC_DECLARE_COUNTER(master_remount_nof_segment_requests_total);
MC_DECLARE_COUNTER(master_remount_nof_segment_failures_total);
MC_DECLARE_COUNTER(master_ping_requests_total);
MC_DECLARE_COUNTER(master_ping_failures_total);

// Batch RPC counters (defined in rpc_service.cpp).
MC_DECLARE_COUNTER(master_batch_exist_key_requests_total);
MC_DECLARE_COUNTER(master_batch_exist_key_failures_total);
MC_DECLARE_COUNTER(master_batch_exist_key_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_exist_key_items_total);
MC_DECLARE_COUNTER(master_batch_exist_key_failed_items_total);

MC_DECLARE_COUNTER(master_batch_query_ip_requests_total);
MC_DECLARE_COUNTER(master_batch_query_ip_failures_total);
MC_DECLARE_COUNTER(master_batch_query_ip_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_query_ip_items_total);
MC_DECLARE_COUNTER(master_batch_query_ip_failed_items_total);

MC_DECLARE_COUNTER(master_batch_replica_clear_requests_total);
MC_DECLARE_COUNTER(master_batch_replica_clear_failures_total);
MC_DECLARE_COUNTER(master_batch_replica_clear_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_replica_clear_items_total);
MC_DECLARE_COUNTER(master_batch_replica_clear_failed_items_total);

MC_DECLARE_COUNTER(master_batch_get_replica_list_requests_total);
MC_DECLARE_COUNTER(master_batch_get_replica_list_failures_total);
MC_DECLARE_COUNTER(master_batch_get_replica_list_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_get_replica_list_items_total);
MC_DECLARE_COUNTER(master_batch_get_replica_list_failed_items_total);

MC_DECLARE_COUNTER(master_batch_put_start_requests_total);
MC_DECLARE_COUNTER(master_batch_put_start_failures_total);
MC_DECLARE_COUNTER(master_batch_put_start_object_already_exists_total);
MC_DECLARE_COUNTER(master_batch_put_start_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_put_start_items_total);
MC_DECLARE_COUNTER(master_batch_put_start_failed_items_total);

MC_DECLARE_COUNTER(master_batch_put_end_requests_total);
MC_DECLARE_COUNTER(master_batch_put_end_failures_total);
MC_DECLARE_COUNTER(master_batch_put_end_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_put_end_items_total);
MC_DECLARE_COUNTER(master_batch_put_end_failed_items_total);

MC_DECLARE_COUNTER(master_batch_put_revoke_requests_total);
MC_DECLARE_COUNTER(master_batch_put_revoke_failures_total);
MC_DECLARE_COUNTER(master_batch_put_revoke_partial_successes_total);
MC_DECLARE_COUNTER(master_batch_put_revoke_items_total);
MC_DECLARE_COUNTER(master_batch_put_revoke_failed_items_total);

// Copy/Move/EvictDiskReplica RPC counters (defined in rpc_service.cpp).
MC_DECLARE_COUNTER(master_copy_start_requests_total);
MC_DECLARE_COUNTER(master_copy_start_failures_total);
MC_DECLARE_COUNTER(master_copy_end_requests_total);
MC_DECLARE_COUNTER(master_copy_end_failures_total);
MC_DECLARE_COUNTER(master_copy_revoke_requests_total);
MC_DECLARE_COUNTER(master_copy_revoke_failures_total);
MC_DECLARE_COUNTER(master_move_start_requests_total);
MC_DECLARE_COUNTER(master_move_start_failures_total);
MC_DECLARE_COUNTER(master_move_end_requests_total);
MC_DECLARE_COUNTER(master_move_end_failures_total);
MC_DECLARE_COUNTER(master_move_revoke_requests_total);
MC_DECLARE_COUNTER(master_move_revoke_failures_total);
MC_DECLARE_COUNTER(master_evict_disk_replica_requests_total);
MC_DECLARE_COUNTER(master_evict_disk_replica_failures_total);

// Task RPC counters (defined in rpc_service.cpp).
MC_DECLARE_COUNTER(master_create_copy_task_requests_total);
MC_DECLARE_COUNTER(master_create_copy_task_failures_total);
MC_DECLARE_COUNTER(master_create_move_task_requests_total);
MC_DECLARE_COUNTER(master_create_move_task_failures_total);
MC_DECLARE_COUNTER(master_query_task_requests_total);
MC_DECLARE_COUNTER(master_query_task_failures_total);
MC_DECLARE_COUNTER(master_fetch_tasks_requests_total);
MC_DECLARE_COUNTER(master_fetch_tasks_failures_total);
MC_DECLARE_COUNTER(master_update_task_requests_total);
MC_DECLARE_COUNTER(master_update_task_failures_total);

inline void RecordBatchRequest(store::metrics::Counter& requests,
                               store::metrics::Counter& items,
                               int64_t item_count) noexcept {
    requests.Increment(1);
    items.Increment(item_count);
}

inline void RecordBatchFailure(store::metrics::Counter& failures,
                               store::metrics::Counter& failed_items,
                               int64_t failed_count) noexcept {
    failures.Increment(1);
    failed_items.Increment(failed_count);
}

inline void RecordBatchPartialSuccess(
    store::metrics::Counter& partial_successes,
    store::metrics::Counter& failed_items, int64_t failed_count) noexcept {
    partial_successes.Increment(1);
    failed_items.Increment(failed_count);
}

}  // namespace mooncake
