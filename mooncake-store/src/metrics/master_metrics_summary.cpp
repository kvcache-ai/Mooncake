#include "metrics/master_metrics_summary.h"

#include <chrono>
#include <cmath>
#include <cstdint>
#include <iomanip>
#include <mutex>
#include <sstream>
#include <string>

#include "allocator_metric.h"
#include "common/byte_size.h"
#include "metrics/client_session_metrics.h"
#include "metrics/ha_metrics.h"
#include "metrics/master_domain_metrics.h"
#include "metrics/object_metrics.h"
#include "metrics/rpc_metrics.h"
#include "metrics/storage_metrics.h"
#include "metrics/weight_metrics.h"
#include "version.h"

namespace mooncake {

// Prometheus "info" pattern: the value is always 1 and the version strings are
// carried by constant labels so dashboards and alerts can group by build.
store::metrics::Gauge mooncake_build_info(
    "mooncake_build_info",
    "Build version of the running master; the value is always 1 "
    "and the version strings are carried by the labels",
    store::metrics::Registry::Default(),
    {{"version", GetMooncakeStoreVersion()},
     {"display_version", MOONCAKE_DISPLAY_VERSION}},
    /*initial_value=*/1);

namespace {

// Temporary adapter around AllocatorMetric while Client metrics still use
// ylt::metric. Removed once the follow-up Client PR migrates AllocatorMetric.
AllocatorMetric& MasterAllocatorMetric() {
    static AllocatorMetric instance;
    return instance;
}

store::metrics::CallbackCollectable g_allocator_metric_collectable(
    store::metrics::Registry::Default(),
    [](store::metrics::MetricCollector& collector) {
        auto& metric = MasterAllocatorMetric();
        metric.Refresh();
        std::string raw;
        metric.serialize(raw);
        collector.EmitRawPrometheus(raw);
    });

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

// Protects g_summary_snapshot.
std::mutex g_summary_snapshot_mutex;
SummarySnapshot g_summary_snapshot;

}  // namespace

void EnsureMasterMetricsRegistered() {
    // Pass one Collectable from each Master metric-defining TU into an
    // out-of-line Registry call so -O2/-O3 and LTO cannot drop the symbol
    // relocations and static-archive linking pulls in every TU.
    static std::once_flag once;
    std::call_once(once, [] {
        store::metrics::Registry::Default().RegisterAll({
            &mooncake_build_info,
            &master_key_count,
            &master_allocated_bytes,
            &master_active_clients,
            &master_client_offboarding_queue_depth,
            &master_put_start_requests_total,
            &mem_cache_hit_nums,
            &master_evicted_key_count,
            &mooncake_tenant_quota_reject_total,
            &master_promotion_candidate_recorded_total,
            &master_weight_active_leases,
        });
        EnsureHaMetricsRegistered();
    });
}

CacheHitStatDict CalculateCacheStats() {
    CacheHitStatDict stats_dict;
    const int64_t mem_cache_hits = mem_cache_hit_nums.Value();
    const int64_t ssd_cache_hits = file_cache_hit_nums.Value();
    const int64_t mem_total_cache = mem_cache_nums.Value();
    const int64_t ssd_total_cache = file_cache_nums.Value();

    const int64_t total_hits = mem_cache_hits + ssd_cache_hits;
    const int64_t total_cache = mem_total_cache + ssd_total_cache;

    const int64_t valid_gets = valid_get_nums.Value();
    const int64_t total_gets = total_get_nums.Value();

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
    if (total_gets > 0) {
        valid_get_rate =
            static_cast<double>(valid_gets) / static_cast<double>(total_gets);
        valid_get_rate = std::round(valid_get_rate * 100.0) / 100.0;
    }

    stats_dict[CacheHitStat::MEMORY_HITS] = static_cast<double>(mem_cache_hits);
    stats_dict[CacheHitStat::SSD_HITS] = static_cast<double>(ssd_cache_hits);
    stats_dict[CacheHitStat::MEMORY_TOTAL] =
        static_cast<double>(mem_total_cache);
    stats_dict[CacheHitStat::SSD_TOTAL] = static_cast<double>(ssd_total_cache);
    stats_dict[CacheHitStat::MEMORY_HIT_RATE] =
        mem_hits_per_current_cached_object;
    stats_dict[CacheHitStat::SSD_HIT_RATE] = ssd_hits_per_current_cached_object;
    stats_dict[CacheHitStat::OVERALL_HIT_RATE] =
        overall_hits_per_current_cached_object;
    stats_dict[CacheHitStat::VALID_GET_RATE] = valid_get_rate;
    return stats_dict;
}

std::string FormatMasterMetricsSummary(bool update_summary_snapshot) {
    EnsureMasterMetricsRegistered();
    std::stringstream ss;

    const int64_t mem_allocated = master_allocated_bytes.Value();
    const int64_t mem_capacity = master_total_capacity_bytes.Value();
    const int64_t nof_allocated = master_nof_allocated_bytes.Value();
    const int64_t nof_capacity = master_total_nof_capacity_bytes.Value();
    const int64_t file_allocated = master_allocated_file_size_bytes.Value();
    const int64_t dfs_allocated = master_dfs_allocated_bytes.Value();
    const int64_t dfs_capacity = master_dfs_total_capacity_bytes.Value();
    const int64_t dfs_files = master_dfs_file_count.Value();
    const int64_t keys = master_key_count.Value();
    const int64_t soft_pin_keys = master_soft_pin_key_count.Value();
    const int64_t active_clients = master_active_clients.Value();

    SummaryCounters current_counters;
    current_counters.exist_keys = master_exist_key_requests_total.Value();
    current_counters.exist_key_fails = master_exist_key_failures_total.Value();
    current_counters.put_starts = master_put_start_requests_total.Value();
    current_counters.put_start_fails = master_put_start_failures_total.Value();
    current_counters.put_start_alloc_fails =
        master_put_start_alloc_failures_total.Value();
    current_counters.put_start_partial_allocs =
        master_put_start_partial_allocations_total.Value();
    current_counters.put_ends = master_put_end_requests_total.Value();
    current_counters.put_end_fails = master_put_end_failures_total.Value();
    current_counters.put_revoke_requests =
        master_put_revoke_requests_total.Value();
    current_counters.put_revoke_fails =
        master_put_revoke_failures_total.Value();
    current_counters.get_replicas =
        master_get_replica_list_requests_total.Value();
    current_counters.get_replica_fails =
        master_get_replica_list_failures_total.Value();
    current_counters.removes = master_remove_requests_total.Value();
    current_counters.remove_fails = master_remove_failures_total.Value();
    current_counters.remove_all = master_remove_all_requests_total.Value();
    current_counters.remove_all_fails =
        master_remove_all_failures_total.Value();
    current_counters.create_move_tasks =
        master_create_move_task_requests_total.Value();
    current_counters.create_move_task_fails =
        master_create_move_task_failures_total.Value();
    current_counters.create_copy_tasks =
        master_create_copy_task_requests_total.Value();
    current_counters.create_copy_task_fails =
        master_create_copy_task_failures_total.Value();
    current_counters.query_tasks = master_query_task_requests_total.Value();
    current_counters.query_task_fails =
        master_query_task_failures_total.Value();
    current_counters.fetch_tasks = master_fetch_tasks_requests_total.Value();
    current_counters.fetch_task_fails =
        master_fetch_tasks_failures_total.Value();
    current_counters.copy_starts = master_copy_start_requests_total.Value();
    current_counters.copy_start_fails =
        master_copy_start_failures_total.Value();
    current_counters.copy_ends = master_copy_end_requests_total.Value();
    current_counters.copy_end_fails = master_copy_end_failures_total.Value();
    current_counters.copy_revokes = master_copy_revoke_requests_total.Value();
    current_counters.copy_revoke_fails =
        master_copy_revoke_failures_total.Value();
    current_counters.move_starts = master_move_start_requests_total.Value();
    current_counters.move_start_fails =
        master_move_start_failures_total.Value();
    current_counters.move_ends = master_move_end_requests_total.Value();
    current_counters.move_end_fails = master_move_end_failures_total.Value();
    current_counters.move_revokes = master_move_revoke_requests_total.Value();
    current_counters.move_revoke_fails =
        master_move_revoke_failures_total.Value();
    current_counters.evict_disk_replicas =
        master_evict_disk_replica_requests_total.Value();
    current_counters.evict_disk_replica_fails =
        master_evict_disk_replica_failures_total.Value();
    current_counters.batch_put_start_requests =
        master_batch_put_start_requests_total.Value();
    current_counters.batch_put_start_fails =
        master_batch_put_start_failures_total.Value();
    current_counters.batch_put_start_partial_successes =
        master_batch_put_start_partial_successes_total.Value();
    current_counters.batch_put_start_items =
        master_batch_put_start_items_total.Value();
    current_counters.batch_put_start_failed_items =
        master_batch_put_start_failed_items_total.Value();
    current_counters.batch_put_end_requests =
        master_batch_put_end_requests_total.Value();
    current_counters.batch_put_end_fails =
        master_batch_put_end_failures_total.Value();
    current_counters.batch_put_end_partial_successes =
        master_batch_put_end_partial_successes_total.Value();
    current_counters.batch_put_end_items =
        master_batch_put_end_items_total.Value();
    current_counters.batch_put_end_failed_items =
        master_batch_put_end_failed_items_total.Value();
    current_counters.batch_put_revoke_requests =
        master_batch_put_revoke_requests_total.Value();
    current_counters.batch_put_revoke_fails =
        master_batch_put_revoke_failures_total.Value();
    current_counters.batch_put_revoke_partial_successes =
        master_batch_put_revoke_partial_successes_total.Value();
    current_counters.batch_put_revoke_items =
        master_batch_put_revoke_items_total.Value();
    current_counters.batch_put_revoke_failed_items =
        master_batch_put_revoke_failed_items_total.Value();
    current_counters.batch_get_replica_list_requests =
        master_batch_get_replica_list_requests_total.Value();
    current_counters.batch_get_replica_list_fails =
        master_batch_get_replica_list_failures_total.Value();
    current_counters.batch_get_replica_list_partial_successes =
        master_batch_get_replica_list_partial_successes_total.Value();
    current_counters.batch_get_replica_list_items =
        master_batch_get_replica_list_items_total.Value();
    current_counters.batch_get_replica_list_failed_items =
        master_batch_get_replica_list_failed_items_total.Value();
    current_counters.batch_exist_key_requests =
        master_batch_exist_key_requests_total.Value();
    current_counters.batch_exist_key_fails =
        master_batch_exist_key_failures_total.Value();
    current_counters.batch_exist_key_partial_successes =
        master_batch_exist_key_partial_successes_total.Value();
    current_counters.batch_exist_key_items =
        master_batch_exist_key_items_total.Value();
    current_counters.batch_exist_key_failed_items =
        master_batch_exist_key_failed_items_total.Value();
    current_counters.batch_query_ip_requests =
        master_batch_query_ip_requests_total.Value();
    current_counters.batch_query_ip_fails =
        master_batch_query_ip_failures_total.Value();
    current_counters.batch_query_ip_partial_successes =
        master_batch_query_ip_partial_successes_total.Value();
    current_counters.batch_query_ip_items =
        master_batch_query_ip_items_total.Value();
    current_counters.batch_query_ip_failed_items =
        master_batch_query_ip_failed_items_total.Value();
    current_counters.batch_replica_clear_requests =
        master_batch_replica_clear_requests_total.Value();
    current_counters.batch_replica_clear_fails =
        master_batch_replica_clear_failures_total.Value();
    current_counters.batch_replica_clear_partial_successes =
        master_batch_replica_clear_partial_successes_total.Value();
    current_counters.batch_replica_clear_items =
        master_batch_replica_clear_items_total.Value();
    current_counters.batch_replica_clear_failed_items =
        master_batch_replica_clear_failed_items_total.Value();
    current_counters.eviction_success =
        master_successful_evictions_total.Value();
    current_counters.eviction_attempts =
        master_attempted_evictions_total.Value();
    current_counters.evicted_key_count = master_evicted_key_count.Value();
    current_counters.evicted_size = master_evicted_size_bytes.Value();
    current_counters.mem_eviction_success =
        master_successful_evictions_mem.Value();
    current_counters.mem_eviction_attempts =
        master_attempted_evictions_mem.Value();
    current_counters.mem_evicted_key_count =
        master_evicted_key_count_mem.Value();
    current_counters.mem_evicted_size = master_evicted_size_bytes_mem.Value();
    current_counters.nof_eviction_success =
        master_successful_evictions_nof.Value();
    current_counters.nof_eviction_attempts =
        master_attempted_evictions_nof.Value();
    current_counters.nof_evicted_key_count =
        master_evicted_key_count_nof.Value();
    current_counters.nof_evicted_size = master_evicted_size_bytes_nof.Value();
    current_counters.ping = master_ping_requests_total.Value();
    current_counters.ping_fails = master_ping_failures_total.Value();
    current_counters.mark_task_to_complete_requests =
        master_update_task_requests_total.Value();
    current_counters.mark_task_to_complete_fails =
        master_update_task_failures_total.Value();

    const int64_t put_start_discard_cnt = master_put_start_discard_cnt.Value();
    const int64_t put_start_release_cnt = master_put_start_release_cnt.Value();
    const int64_t put_start_discarded_staging_size =
        master_put_start_discarded_staging_size.Value();

    SummaryCounters previous_counters = current_counters;
    bool has_previous_summary = false;
    double elapsed_seconds = 0.0;
    const auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lock(g_summary_snapshot_mutex);
        has_previous_summary = g_summary_snapshot.initialized;
        if (has_previous_summary) {
            previous_counters = g_summary_snapshot.counters;
            elapsed_seconds = std::chrono::duration<double>(
                                  now - g_summary_snapshot.timestamp)
                                  .count();
        }
        if (update_summary_snapshot) {
            g_summary_snapshot.initialized = true;
            g_summary_snapshot.timestamp = now;
            g_summary_snapshot.counters = current_counters;
        }
    }

    auto delta = [&](int64_t SummaryCounters::* field) {
        if (!has_previous_summary) {
            return int64_t{0};
        }
        const int64_t value =
            current_counters.*field - previous_counters.*field;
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

    ss << "Mem Storage: " << byte_size_to_string(mem_allocated) << " / "
       << byte_size_to_string(mem_capacity);
    if (mem_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << (static_cast<double>(mem_allocated) /
               static_cast<double>(mem_capacity) * 100.0)
           << "%)";
    }
    const int64_t file_display_capacity = GetTotalFileCapacity();
    ss << " | NVMe-oF SSD: " << byte_size_to_string(nof_allocated) << " / "
       << byte_size_to_string(nof_capacity);
    if (nof_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << (static_cast<double>(nof_allocated) /
               static_cast<double>(nof_capacity) * 100.0)
           << "%)";
    }
    ss << " | SSD Storage: " << byte_size_to_string(file_allocated) << " / "
       << byte_size_to_string(file_display_capacity);
    if (dfs_capacity > 0 || dfs_allocated > 0 || dfs_files > 0) {
        ss << " | DFS: " << byte_size_to_string(dfs_allocated) << " / "
           << byte_size_to_string(dfs_capacity);
        if (dfs_capacity > 0) {
            ss << " (" << std::fixed << std::setprecision(1)
               << (static_cast<double>(dfs_allocated) /
                   static_cast<double>(dfs_capacity) * 100.0)
               << "%)";
        }
        ss << " files=" << dfs_files;
    }
    ss << " | Keys: " << keys << " (soft-pinned: " << soft_pin_keys << ")";
    ss << " | Clients: " << active_clients;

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

    ss << " | Eviction: "
       << "Success/Attempts=" << current_counters.eviction_success << "/"
       << current_counters.eviction_attempts << ", "
       << "AllocFail=" << delta(&SummaryCounters::put_start_alloc_fails) << ", "
       << "PartialAlloc=" << delta(&SummaryCounters::put_start_partial_allocs)
       << ", "
       << "keys=" << current_counters.evicted_key_count << ", "
       << "size=" << byte_size_to_string(current_counters.evicted_size);
    ss << " | Mem Eviction: "
       << "Success/Attempts=" << current_counters.mem_eviction_success << "/"
       << current_counters.mem_eviction_attempts << ", "
       << "keys=" << current_counters.mem_evicted_key_count << ", "
       << "size=" << byte_size_to_string(current_counters.mem_evicted_size);
    ss << " | NoF Eviction: "
       << "Success/Attempts=" << current_counters.nof_eviction_success << "/"
       << current_counters.nof_eviction_attempts << ", "
       << "keys=" << current_counters.nof_evicted_key_count << ", "
       << "size=" << byte_size_to_string(current_counters.nof_evicted_size);

    ss << " | Discard: "
       << "Released/Total=" << put_start_release_cnt << "/"
       << put_start_discard_cnt << ", StagingSize="
       << byte_size_to_string(put_start_discarded_staging_size);

    ss << " | Promotion: "
       << "in_flight=" << master_promotion_in_flight.Value() << ", "
       << "admitted=" << master_promotion_admitted_total.Value() << ", "
       << "completed=" << master_promotion_completed_total.Value() << ", "
       << "failed=" << master_promotion_failed_total.Value() << ", "
       << "cancelled=" << master_promotion_cancelled_total.Value() << ", "
       << "expired=" << master_promotion_expired_total.Value() << ", "
       << "bytes="
       << byte_size_to_string(master_promotion_completed_bytes_total.Value())
       << ", "
       << "rejected(freq/wm/cap)="
       << master_promotion_rejected_frequency_total.Value() << "/"
       << master_promotion_rejected_watermark_total.Value() << "/"
       << master_promotion_rejected_cap_total.Value();

    return ss.str();
}

}  // namespace mooncake
