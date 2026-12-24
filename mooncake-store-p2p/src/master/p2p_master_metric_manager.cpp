#include "master/p2p_master_metric_manager.h"

#include <glog/logging.h>
#include <iomanip>  // For std::fixed, std::setprecision
#include <sstream>  // For string building during serialization
#include <vector>   // Required by histogram serialization
#include <new>

#include "common/utils.h"

namespace mooncake {

P2PMasterMetricManager& P2PMasterMetricManager::Instance() {
    static P2PMasterMetricManager static_instance;
    return static_instance;
}

P2PMasterMetricManager::~P2PMasterMetricManager() = default;

void P2PMasterMetricManager::SetComponentInfo(
    const std::string& component_name, const std::string& component_version,
    const std::string& architecture) {
    if (component_info_initialized_) {
        return;
    }
    component_info_.update({component_name, component_version, architecture},
                           1);
    component_info_initialized_ = true;
}

P2PMasterMetricManager::P2PMasterMetricManager()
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
      file_allocated_size_(
          "master_allocated_file_size_bytes",
          "Last reported usage in bytes across mounted SSD (NVMe) segments"),
      file_total_capacity_(
          "master_total_file_capacity_bytes",
          "Total capacity in bytes of mounted SSD (NVMe) segments"),
      key_count_("master_key_count",
                 "Total number of keys managed by the master"),
      // Initialize Histogram (4KB, 64KB, 256KB, 1MB, 4MB, 16MB, 64MB)
      value_size_distribution_(
          "master_value_size_bytes", "Distribution of object value sizes",
          {4096, 65536, 262144, 1048576, 4194304, 16777216, 67108864}),
      // Initialize cluster metrics
      active_clients_("master_active_clients",
                      "Total number of active clients"),
      component_info_("mooncake_component_info",
                      "Mooncake component metadata information",
                      {"component_name", "component_version", "architecture"}),

      // Initialize client RPC counters (requests / failures)
      register_client_requests_("master_register_client_requests",
                                "Total number of RegisterClient requests"),
      register_client_failures_(
          "master_register_client_failures",
          "Total number of failed RegisterClient requests"),
      unregister_client_requests_("master_unregister_client_requests",
                                  "Total number of UnregisterClient requests"),
      unregister_client_failures_(
          "master_unregister_client_failures",
          "Total number of failed UnregisterClient requests"),
      // Initialize client lifecycle counters
      clients_disconnected_total_(
          "master_clients_disconnected_total",
          "Total number of client disconnections detected by heartbeat"),
      clients_recovered_total_(
          "master_clients_recovered_total",
          "Total number of client recoveries detected by heartbeat"),
      clients_crashed_total_(
          "master_clients_crashed_total",
          "Total number of client crashes detected by heartbeat"),

      get_read_route_requests_(
          "master_get_read_route_requests_total",
          "Total number of GetReadRoute requests received"),
      get_read_route_failures_("master_get_read_route_failures_total",
                               "Total number of failed GetReadRoute requests"),
      get_read_route_by_regex_requests_(
          "master_get_read_route_by_regex_requests_total",
          "Total number of GetReadRouteByRegex requests received"),
      get_read_route_by_regex_failures_(
          "master_get_read_route_by_regex_failures_total",
          "Total number of failed GetReadRouteByRegex requests"),
      exist_key_requests_("master_exist_key_requests_total",
                          "Total number of ExistKey requests received"),
      exist_key_failures_("master_exist_key_failures_total",
                          "Total number of failed ExistKey requests"),
      remove_requests_("master_remove_requests_total",
                       "Completed Remove requests reported by clients"),
      remove_failures_("master_remove_failures_total",
                       "Failed Remove requests reported by clients"),
      remove_by_regex_requests_(
          "master_remove_by_regex_requests_total",
          "Completed RemoveByRegex requests reported by clients"),
      remove_by_regex_failures_(
          "master_remove_by_regex_failures_total",
          "Failed RemoveByRegex requests reported by clients"),
      remove_all_requests_("master_remove_all_requests_total",
                           "Completed RemoveAll requests reported by clients"),
      remove_all_failures_("master_remove_all_failures_total",
                           "Failed RemoveAll requests reported by clients"),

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
      heartbeat_requests_("master_heartbeat_requests_total",
                          "Total number of heartbeat requests received"),
      heartbeat_failures_("master_heartbeat_failures_total",
                          "Total number of failed heartbeat requests"),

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
      batch_get_read_route_requests_(
          "master_batch_get_read_route_requests_total",
          "Total number of BatchGetReadRoute requests received"),
      batch_get_read_route_failures_(
          "master_batch_get_read_route_failures_total",
          "Total number of failed BatchGetReadRoute requests"),
      batch_get_read_route_partial_successes_(
          "master_batch_get_read_route_partial_successes_total",
          "Total number of partially successful BatchGetReadRoute requests"),
      batch_get_read_route_items_(
          "master_batch_get_read_route_items_total",
          "Total number of items processed in BatchGetReadRoute requests"),
      batch_get_read_route_failed_items_(
          "master_batch_get_read_route_failed_items_total",
          "Total number of failed items in BatchGetReadRoute requests"),
      get_write_route_requests_("master_get_write_route_requests_total",
                                "Total number of get write route requests"),
      get_write_route_failures_(
          "master_get_write_route_failures_total",
          "Total number of failed get write route requests"),
      publish_route_requests_("master_add_replica_requests_total",
                              "Total number of add replica requests"),
      publish_route_failures_("master_add_replica_failures_total",
                              "Total number of failed add replica requests"),
      withdraw_route_requests_("master_remove_replica_requests_total",
                               "Total number of remove replica requests"),
      withdraw_route_failures_(
          "master_remove_replica_failures_total",
          "Total number of failed remove replica requests"),

      batch_withdraw_route_requests_(
          "master_batch_remove_replica_requests_total",
          "Total number of BatchRemoveReplica requests received"),
      batch_withdraw_route_failures_(
          "master_batch_remove_replica_failures_total",
          "Total number of failed BatchRemoveReplica requests"),
      batch_withdraw_route_partial_successes_(
          "master_batch_remove_replica_partial_successes_total",
          "Total number of partially successful BatchRemoveReplica requests"),
      batch_withdraw_route_items_(
          "master_batch_remove_replica_items_total",
          "Total number of items processed in BatchRemoveReplica requests"),
      batch_withdraw_route_failed_items_(
          "master_batch_remove_replica_failed_items_total",
          "Total number of failed items in BatchRemoveReplica requests"),
      batch_get_write_route_requests_(
          "master_batch_get_write_route_requests_total",
          "Total number of BatchGetWriteRoute requests received"),
      batch_get_write_route_failures_(
          "master_batch_get_write_route_failures_total",
          "Total number of failed BatchGetWriteRoute requests"),
      batch_get_write_route_partial_successes_(
          "master_batch_get_write_route_partial_successes_total",
          "Total number of partially successful BatchGetWriteRoute requests"),
      batch_get_write_route_items_(
          "master_batch_get_write_route_items_total",
          "Total number of items processed in BatchGetWriteRoute requests"),
      batch_get_write_route_failed_items_(
          "master_batch_get_write_route_failed_items_total",
          "Total number of failed items in BatchGetWriteRoute requests") {
    update_metrics_for_zero_output_();
    update_arch_metrics_for_zero_output_();
}

void P2PMasterMetricManager::ResetAllMetrics() {
    this->~P2PMasterMetricManager();
    new (this) P2PMasterMetricManager();
}

void P2PMasterMetricManager::update_metrics_for_zero_output_() {
    // Update Gauges (use update(0) to mark as changed)
    mem_allocated_size_.update(0);
    mem_total_capacity_.update(0);
    file_allocated_size_.update(0);
    file_total_capacity_.update(0);
    key_count_.update(0);
    active_clients_.update(0);

    // Update Counters (use inc(0) to mark as changed)
    register_client_requests_.inc(0);
    register_client_failures_.inc(0);
    unregister_client_requests_.inc(0);
    unregister_client_failures_.inc(0);
    clients_disconnected_total_.inc(0);
    clients_recovered_total_.inc(0);
    clients_crashed_total_.inc(0);
    get_read_route_requests_.inc(0);
    get_read_route_failures_.inc(0);
    get_read_route_by_regex_requests_.inc(0);
    get_read_route_by_regex_failures_.inc(0);
    exist_key_requests_.inc(0);
    exist_key_failures_.inc(0);
    remove_requests_.inc(0);
    remove_failures_.inc(0);
    remove_by_regex_requests_.inc(0);
    remove_by_regex_failures_.inc(0);
    remove_all_requests_.inc(0);
    remove_all_failures_.inc(0);
    mount_segment_requests_.inc(0);
    mount_segment_failures_.inc(0);
    unmount_segment_requests_.inc(0);
    unmount_segment_failures_.inc(0);
    heartbeat_requests_.inc(0);
    heartbeat_failures_.inc(0);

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
    batch_get_read_route_requests_.inc(0);
    batch_get_read_route_failures_.inc(0);
    batch_get_read_route_partial_successes_.inc(0);
    batch_get_read_route_items_.inc(0);
    batch_get_read_route_failed_items_.inc(0);

    // Update Histogram (use observe(0) to mark as changed)
    value_size_distribution_.observe(0);
}

// Memory Storage Metrics
void P2PMasterMetricManager::IncAllocatedMemSize(const std::string& segment,
                                                 int64_t val) {
    mem_allocated_size_.inc(val);
    if (!segment.empty()) mem_allocated_size_per_segment_.inc({segment}, val);
}

void P2PMasterMetricManager::IncAllocatedMemSize(int64_t val) {
    mem_allocated_size_.inc(val);
}

void P2PMasterMetricManager::DecAllocatedMemSize(const std::string& segment,
                                                 int64_t val) {
    mem_allocated_size_.dec(val);
    if (!segment.empty()) mem_allocated_size_per_segment_.dec({segment}, val);
}

void P2PMasterMetricManager::DecAllocatedMemSize(int64_t val) {
    mem_allocated_size_.dec(val);
}

void P2PMasterMetricManager::ResetAllocatedMemSize() {
    mem_allocated_size_.reset();
}

void P2PMasterMetricManager::IncTotalMemCapacity(const std::string& segment,
                                                 int64_t val) {
    mem_total_capacity_.inc(val);
    if (!segment.empty()) mem_total_capacity_per_segment_.inc({segment}, val);
}

void P2PMasterMetricManager::DecTotalMemCapacity(const std::string& segment,
                                                 int64_t val) {
    mem_total_capacity_.dec(val);
    if (!segment.empty()) mem_total_capacity_per_segment_.dec({segment}, val);
}

void P2PMasterMetricManager::ResetTotalMemCapacity() {
    mem_total_capacity_.reset();
}

int64_t P2PMasterMetricManager::GetAllocatedMemSize() {
    return mem_allocated_size_.value();
}

int64_t P2PMasterMetricManager::GetTotalMemCapacity() {
    return mem_total_capacity_.value();
}

double P2PMasterMetricManager::GetGlobalMemUsedRatio(void) {
    double allocated = mem_allocated_size_.value();
    double capacity = mem_total_capacity_.value();
    if (capacity == 0) {
        return 0.0;
    }
    return allocated / capacity;
}

int64_t P2PMasterMetricManager::GetSegmentAllocatedMemSize(
    const std::string& segment) {
    return mem_allocated_size_per_segment_.value({segment});
}

int64_t P2PMasterMetricManager::GetSegmentTotalMemCapacity(
    const std::string& segment) {
    return mem_total_capacity_per_segment_.value({segment});
}

double P2PMasterMetricManager::GetSegmentMemUsedRatio(
    const std::string& segment) {
    double allocated = GetSegmentAllocatedMemSize(segment);
    double capacity = GetSegmentTotalMemCapacity(segment);
    if (capacity == 0) {
        return 0.0;
    }
    return allocated / capacity;
}

// File Storage Metrics
void P2PMasterMetricManager::IncAllocatedFileSize(int64_t val) {
    file_allocated_size_.inc(val);
}
void P2PMasterMetricManager::DecAllocatedFileSize(int64_t val) {
    file_allocated_size_.dec(val);
}

void P2PMasterMetricManager::IncTotalFileCapacity(int64_t val) {
    file_total_capacity_.inc(val);
}
void P2PMasterMetricManager::DecTotalFileCapacity(int64_t val) {
    file_total_capacity_.dec(val);
}

int64_t P2PMasterMetricManager::GetAllocatedFileSize() {
    return file_allocated_size_.value();
}

int64_t P2PMasterMetricManager::GetTotalFileCapacity() {
    return file_total_capacity_.value();
}

double P2PMasterMetricManager::GetGlobalFileUsedRatio(void) {
    double allocated = file_allocated_size_.value();
    double capacity = file_total_capacity_.value();
    if (capacity == 0) {
        return 0.0;
    }
    return allocated / capacity;
}

// Key/Value Metrics
void P2PMasterMetricManager::IncKeyCount(int64_t val) { key_count_.inc(val); }
void P2PMasterMetricManager::DecKeyCount(int64_t val) { key_count_.dec(val); }

void P2PMasterMetricManager::ObserveValueSize(int64_t size) {
    value_size_distribution_.observe(size);
}

int64_t P2PMasterMetricManager::GetKeyCount() { return key_count_.value(); }

// Cluster Metrics
void P2PMasterMetricManager::IncActiveClients(int64_t val) {
    active_clients_.inc(val);
}

void P2PMasterMetricManager::DecActiveClients(int64_t val) {
    active_clients_.dec(val);
}

int64_t P2PMasterMetricManager::GetActiveClients() {
    return active_clients_.value();
}

// Client RPC Metrics (requests / failures)
void P2PMasterMetricManager::IncRegisterClientRequests(int64_t val) {
    register_client_requests_.inc(val);
}
void P2PMasterMetricManager::IncRegisterClientFailures(int64_t val) {
    register_client_failures_.inc(val);
}
void P2PMasterMetricManager::IncUnregisterClientRequests(int64_t val) {
    unregister_client_requests_.inc(val);
}
void P2PMasterMetricManager::IncUnregisterClientFailures(int64_t val) {
    unregister_client_failures_.inc(val);
}

// Client Lifecycle Metrics
void P2PMasterMetricManager::IncClientsDisconnectedTotal(int64_t val) {
    clients_disconnected_total_.inc(val);
}
void P2PMasterMetricManager::IncClientsRecoveredTotal(int64_t val) {
    clients_recovered_total_.inc(val);
}
void P2PMasterMetricManager::IncClientsCrashedTotal(int64_t val) {
    clients_crashed_total_.inc(val);
}
int64_t P2PMasterMetricManager::GetRegisterClientRequests() {
    return register_client_requests_.value();
}
int64_t P2PMasterMetricManager::GetRegisterClientFailures() {
    return register_client_failures_.value();
}
int64_t P2PMasterMetricManager::GetUnregisterClientRequests() {
    return unregister_client_requests_.value();
}
int64_t P2PMasterMetricManager::GetUnregisterClientFailures() {
    return unregister_client_failures_.value();
}
int64_t P2PMasterMetricManager::GetClientsDisconnectedTotal() {
    return clients_disconnected_total_.value();
}
int64_t P2PMasterMetricManager::GetClientsRecoveredTotal() {
    return clients_recovered_total_.value();
}
int64_t P2PMasterMetricManager::GetClientsCrashedTotal() {
    return clients_crashed_total_.value();
}

// Operation Statistics (Counters)
void P2PMasterMetricManager::IncExistKeyRequests(int64_t val) {
    exist_key_requests_.inc(val);
}

void P2PMasterMetricManager::IncExistKeyFailures(int64_t val) {
    exist_key_failures_.inc(val);
}

void P2PMasterMetricManager::IncGetReadRouteRequests(int64_t val) {
    get_read_route_requests_.inc(val);
}

void P2PMasterMetricManager::IncGetReadRouteFailures(int64_t val) {
    get_read_route_failures_.inc(val);
}

void P2PMasterMetricManager::IncGetReadRouteByRegexRequests(int64_t val) {
    get_read_route_by_regex_requests_.inc(val);
}

void P2PMasterMetricManager::IncGetReadRouteByRegexFailures(int64_t val) {
    get_read_route_by_regex_failures_.inc(val);
}

void P2PMasterMetricManager::IncRemoveRequests(int64_t val) {
    remove_requests_.inc(val);
}

void P2PMasterMetricManager::IncRemoveFailures(int64_t val) {
    remove_failures_.inc(val);
}

void P2PMasterMetricManager::IncRemoveByRegexRequests(int64_t val) {
    remove_by_regex_requests_.inc(val);
}

void P2PMasterMetricManager::IncRemoveByRegexFailures(int64_t val) {
    remove_by_regex_failures_.inc(val);
}
void P2PMasterMetricManager::IncRemoveAllRequests(int64_t val) {
    remove_all_requests_.inc(val);
}
void P2PMasterMetricManager::IncRemoveAllFailures(int64_t val) {
    remove_all_failures_.inc(val);
}

void P2PMasterMetricManager::IncMountSegmentRequests(int64_t val) {
    mount_segment_requests_.inc(val);
}

void P2PMasterMetricManager::IncMountSegmentFailures(int64_t val) {
    mount_segment_failures_.inc(val);
}

void P2PMasterMetricManager::IncUnmountSegmentRequests(int64_t val) {
    unmount_segment_requests_.inc(val);
}

void P2PMasterMetricManager::IncUnmountSegmentFailures(int64_t val) {
    unmount_segment_failures_.inc(val);
}

void P2PMasterMetricManager::IncHeartbeatRequests(int64_t val) {
    heartbeat_requests_.inc(val);
}

void P2PMasterMetricManager::IncHeartbeatFailures(int64_t val) {
    heartbeat_failures_.inc(val);
}

// Batch Operation Statistics (Counters)
void P2PMasterMetricManager::IncBatchExistKeyRequests(int64_t items) {
    batch_exist_key_requests_.inc(1);
    batch_exist_key_items_.inc(items);
}
void P2PMasterMetricManager::IncBatchExistKeyFailures(int64_t failed_items) {
    batch_exist_key_failures_.inc(1);
    batch_exist_key_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchExistKeyPartialSuccess(
    int64_t failed_items) {
    batch_exist_key_partial_successes_.inc(1);
    batch_exist_key_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchQueryIpRequests(int64_t items) {
    batch_query_ip_requests_.inc(1);
    batch_query_ip_items_.inc(items);
}
void P2PMasterMetricManager::IncBatchQueryIpFailures(int64_t failed_items) {
    batch_query_ip_failures_.inc(1);
    batch_query_ip_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchQueryIpPartialSuccess(
    int64_t failed_items) {
    batch_query_ip_partial_successes_.inc(1);
    batch_query_ip_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchGetReadRouteRequests(int64_t items) {
    batch_get_read_route_requests_.inc(1);
    batch_get_read_route_items_.inc(items);
}
void P2PMasterMetricManager::IncBatchGetReadRouteFailures(
    int64_t failed_items) {
    batch_get_read_route_failures_.inc(1);
    batch_get_read_route_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchGetReadRoutePartialSuccess(
    int64_t failed_items) {
    batch_get_read_route_partial_successes_.inc(1);
    batch_get_read_route_failed_items_.inc(failed_items);
}

// Operation Statistics Getters
int64_t P2PMasterMetricManager::GetGetReadRouteRequests() {
    return get_read_route_requests_.value();
}

int64_t P2PMasterMetricManager::GetGetReadRouteFailures() {
    return get_read_route_failures_.value();
}

int64_t P2PMasterMetricManager::GetGetReadRouteByRegexRequests() {
    return get_read_route_by_regex_requests_.value();
}

int64_t P2PMasterMetricManager::GetGetReadRouteByRegexFailures() {
    return get_read_route_by_regex_failures_.value();
}

int64_t P2PMasterMetricManager::GetExistKeyRequests() {
    return exist_key_requests_.value();
}

int64_t P2PMasterMetricManager::GetExistKeyFailures() {
    return exist_key_failures_.value();
}

int64_t P2PMasterMetricManager::GetRemoveByRegexRequests() {
    return remove_by_regex_requests_.value();
}

int64_t P2PMasterMetricManager::GetRemoveByRegexFailures() {
    return remove_by_regex_failures_.value();
}

int64_t P2PMasterMetricManager::GetRemoveRequests() {
    return remove_requests_.value();
}

int64_t P2PMasterMetricManager::GetRemoveFailures() {
    return remove_failures_.value();
}

int64_t P2PMasterMetricManager::GetRemoveAllRequests() {
    return remove_all_requests_.value();
}

int64_t P2PMasterMetricManager::GetRemoveAllFailures() {
    return remove_all_failures_.value();
}

int64_t P2PMasterMetricManager::GetMountSegmentRequests() {
    return mount_segment_requests_.value();
}

int64_t P2PMasterMetricManager::GetMountSegmentFailures() {
    return mount_segment_failures_.value();
}

int64_t P2PMasterMetricManager::GetUnmountSegmentRequests() {
    return unmount_segment_requests_.value();
}

int64_t P2PMasterMetricManager::GetUnmountSegmentFailures() {
    return unmount_segment_failures_.value();
}

int64_t P2PMasterMetricManager::GetHeartbeatRequests() {
    return heartbeat_requests_.value();
}

int64_t P2PMasterMetricManager::GetHeartbeatFailures() {
    return heartbeat_failures_.value();
}

int64_t P2PMasterMetricManager::GetBatchExistKeyRequests() {
    return batch_exist_key_requests_.value();
}

int64_t P2PMasterMetricManager::GetBatchExistKeyFailures() {
    return batch_exist_key_failures_.value();
}

int64_t P2PMasterMetricManager::GetBatchExistKeyPartialSuccesses() {
    return batch_exist_key_partial_successes_.value();
}

int64_t P2PMasterMetricManager::GetBatchExistKeyItems() {
    return batch_exist_key_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchExistKeyFailedItems() {
    return batch_exist_key_failed_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchQueryIpRequests() {
    return batch_query_ip_requests_.value();
}

int64_t P2PMasterMetricManager::GetBatchQueryIpFailures() {
    return batch_query_ip_failures_.value();
}

int64_t P2PMasterMetricManager::GetBatchQueryIpPartialSuccesses() {
    return batch_query_ip_partial_successes_.value();
}

int64_t P2PMasterMetricManager::GetBatchQueryIpItems() {
    return batch_query_ip_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchQueryIpFailedItems() {
    return batch_query_ip_failed_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetReadRouteRequests() {
    return batch_get_read_route_requests_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetReadRouteFailures() {
    return batch_get_read_route_failures_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetReadRoutePartialSuccesses() {
    return batch_get_read_route_partial_successes_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetReadRouteItems() {
    return batch_get_read_route_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetReadRouteFailedItems() {
    return batch_get_read_route_failed_items_.value();
}

// --- Serialization ---
std::string P2PMasterMetricManager::SerializeMetrics() {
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

    // Serialize Gauges
    serialize_metric(mem_allocated_size_);
    serialize_metric(mem_total_capacity_);
    serialize_metric(mem_allocated_size_per_segment_);
    serialize_metric(mem_total_capacity_per_segment_);
    serialize_metric(file_allocated_size_);
    serialize_metric(file_total_capacity_);
    serialize_metric(key_count_);
    serialize_metric(active_clients_);
    serialize_metric(register_client_requests_);
    serialize_metric(register_client_failures_);
    serialize_metric(unregister_client_requests_);
    serialize_metric(unregister_client_failures_);
    serialize_metric(clients_disconnected_total_);
    serialize_metric(clients_recovered_total_);
    serialize_metric(clients_crashed_total_);

    // Serialize Histogram
    serialize_metric(value_size_distribution_);

    // Serialize Request Counters
    serialize_metric(exist_key_requests_);
    serialize_metric(exist_key_failures_);
    serialize_metric(get_read_route_requests_);
    serialize_metric(get_read_route_failures_);
    serialize_metric(get_read_route_by_regex_requests_);
    serialize_metric(get_read_route_by_regex_failures_);
    serialize_metric(remove_requests_);
    serialize_metric(remove_failures_);
    serialize_metric(remove_by_regex_requests_);
    serialize_metric(remove_by_regex_failures_);
    serialize_metric(remove_all_requests_);
    serialize_metric(remove_all_failures_);
    serialize_metric(mount_segment_requests_);
    serialize_metric(mount_segment_failures_);
    serialize_metric(unmount_segment_requests_);
    serialize_metric(unmount_segment_failures_);
    serialize_metric(heartbeat_requests_);
    serialize_metric(heartbeat_failures_);

    // Serialize Batch Request Counters
    serialize_metric(batch_exist_key_requests_);
    serialize_metric(batch_exist_key_failures_);
    serialize_metric(batch_query_ip_requests_);
    serialize_metric(batch_query_ip_failures_);
    serialize_metric(batch_get_read_route_requests_);
    serialize_metric(batch_get_read_route_failures_);
    serialize_metric(batch_get_read_route_partial_successes_);
    serialize_metric(batch_get_read_route_items_);
    serialize_metric(batch_get_read_route_failed_items_);

    serialize_metric(get_write_route_requests_);
    serialize_metric(get_write_route_failures_);
    serialize_metric(publish_route_requests_);
    serialize_metric(publish_route_failures_);
    serialize_metric(withdraw_route_requests_);
    serialize_metric(withdraw_route_failures_);

    serialize_metric(batch_withdraw_route_requests_);
    serialize_metric(batch_withdraw_route_failures_);
    serialize_metric(batch_withdraw_route_partial_successes_);
    serialize_metric(batch_withdraw_route_items_);
    serialize_metric(batch_withdraw_route_failed_items_);
    serialize_metric(batch_get_write_route_requests_);
    serialize_metric(batch_get_write_route_failures_);
    serialize_metric(batch_get_write_route_partial_successes_);
    serialize_metric(batch_get_write_route_items_);
    serialize_metric(batch_get_write_route_failed_items_);

    serialize_metric(component_info_);

    std::string cluster_part;
    client_metrics_aggregator_.Serialize(cluster_part);
    ss << cluster_part;

    return ss.str();
}

// --- Human-Readable Summary ---
std::string P2PMasterMetricManager::GetSummaryString() {
    std::stringstream ss;

    // --- Get current values ---
    int64_t mem_allocated = mem_allocated_size_.value();
    int64_t mem_capacity = mem_total_capacity_.value();
    int64_t file_allocated = file_allocated_size_.value();
    int64_t file_capacity = file_total_capacity_.value();
    int64_t keys = key_count_.value();
    int64_t active_clients = active_clients_.value();

    // Request counters
    int64_t exist_keys = exist_key_requests_.value();
    int64_t exist_key_fails = exist_key_failures_.value();
    int64_t get_read_routes = get_read_route_requests_.value();
    int64_t get_read_route_fails = get_read_route_failures_.value();
    int64_t removes = remove_requests_.value();
    int64_t remove_fails = remove_failures_.value();
    int64_t remove_all = remove_all_requests_.value();
    int64_t remove_all_fails = remove_all_failures_.value();

    int64_t batch_get_read_route_requests =
        batch_get_read_route_requests_.value();
    int64_t batch_get_read_route_fails = batch_get_read_route_failures_.value();
    int64_t batch_get_read_route_partial_successes =
        batch_get_read_route_partial_successes_.value();
    int64_t batch_get_read_route_items = batch_get_read_route_items_.value();
    int64_t batch_get_read_route_failed_items =
        batch_get_read_route_failed_items_.value();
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

    // Heartbeat counters
    int64_t heartbeat = heartbeat_requests_.value();
    int64_t heartbeat_fails = heartbeat_failures_.value();

    // --- Format the summary string ---
    ss << "Mem Storage: " << ByteSizeToString(mem_allocated) << " / "
       << ByteSizeToString(mem_capacity);
    if (mem_capacity > 0) {
        ss << " (" << std::fixed << std::setprecision(1)
           << ((double)mem_allocated / (double)mem_capacity * 100.0) << "%)";
    }
    ss << " | SSD Storage: " << ByteSizeToString(file_allocated) << " / "
       << ByteSizeToString(file_capacity);
    ss << " | Keys: " << keys;
    ss << " | Clients: " << active_clients;

    // Request summary - focus on the most important metrics
    ss << " | Requests (Success/Total): ";
    ss << "GetReadRoute=" << get_read_routes - get_read_route_fails << "/"
       << get_read_routes << ", ";
    ss << "Exist=" << exist_keys - exist_key_fails << "/" << exist_keys << ", ";
    ss << "Del=" << removes - remove_fails << "/" << removes << ", ";
    ss << "DelAll=" << remove_all - remove_all_fails << "/" << remove_all
       << ", ";
    ss << "Heartbeat=" << heartbeat - heartbeat_fails << "/" << heartbeat;

    // Batch request summary
    ss << " | Batch Requests "
          "(Req=Success/PartialSuccess/Total, Item=Success/Total): ";
    ss << "GetReadRoute:(Req="
       << batch_get_read_route_requests - batch_get_read_route_fails -
              batch_get_read_route_partial_successes
       << "/" << batch_get_read_route_partial_successes << "/"
       << batch_get_read_route_requests << ", Item="
       << batch_get_read_route_items - batch_get_read_route_failed_items << "/"
       << batch_get_read_route_items << "), ";
    ss << "ExistKey:(Req="
       << batch_exist_key_requests - batch_exist_key_fails -
              batch_exist_key_partial_successes
       << "/" << batch_exist_key_partial_successes << "/"
       << batch_exist_key_requests
       << ", Item=" << batch_exist_key_items - batch_exist_key_failed_items
       << "/" << batch_exist_key_items << "), ";
    ss << "QueryIp:(Req="
       << batch_query_ip_requests - batch_query_ip_fails -
              batch_query_ip_partial_successes
       << "/" << batch_query_ip_partial_successes << "/"
       << batch_query_ip_requests
       << ", Item=" << batch_query_ip_items - batch_query_ip_failed_items << "/"
       << batch_query_ip_items << ")";

    std::string summary = "[Arch: P2P] ";
    summary += ss.str();
    std::stringstream arch_ss;

    int64_t get_write_routes = get_write_route_requests_.value();
    int64_t get_write_route_fails = get_write_route_failures_.value();
    int64_t publish_routes = publish_route_requests_.value();
    int64_t publish_route_fails = publish_route_failures_.value();
    int64_t withdraw_routes = withdraw_route_requests_.value();
    int64_t withdraw_route_fails = withdraw_route_failures_.value();

    int64_t batch_get_write_route_requests =
        batch_get_write_route_requests_.value();
    int64_t batch_get_write_route_fails =
        batch_get_write_route_failures_.value();
    int64_t batch_get_write_route_partial_successes =
        batch_get_write_route_partial_successes_.value();
    int64_t batch_withdraw_route_requests =
        batch_withdraw_route_requests_.value();
    int64_t batch_withdraw_route_fails = batch_withdraw_route_failures_.value();
    int64_t batch_withdraw_route_partial_successes =
        batch_withdraw_route_partial_successes_.value();
    int64_t batch_withdraw_route_items = batch_withdraw_route_items_.value();
    int64_t batch_withdraw_route_failed_items =
        batch_withdraw_route_failed_items_.value();

    arch_ss << "Requests (Success/Total): ";
    arch_ss << "GetWriteRoute=" << get_write_routes - get_write_route_fails
            << "/" << get_write_routes << ", ";
    arch_ss << "PublishRoute=" << publish_routes - publish_route_fails << "/"
            << publish_routes << ", ";
    arch_ss << "WithdrawRoute=" << withdraw_routes - withdraw_route_fails << "/"
            << withdraw_routes;

    arch_ss << " | Batch Requests "
               "(Req=Success/PartialSuccess/Total, Item=Success/Total): ";
    arch_ss << "GetWriteRoute:(Req="
            << batch_get_write_route_requests - batch_get_write_route_fails -
                   batch_get_write_route_partial_successes
            << "/" << batch_get_write_route_partial_successes << "/"
            << batch_get_write_route_requests << "), ";
    arch_ss << "WithdrawRoute:(Req="
            << batch_withdraw_route_requests - batch_withdraw_route_fails -
                   batch_withdraw_route_partial_successes
            << "/" << batch_withdraw_route_partial_successes << "/"
            << batch_withdraw_route_requests << ", Item="
            << batch_withdraw_route_items - batch_withdraw_route_failed_items
            << "/" << batch_withdraw_route_items << ")";

    summary += " | ";
    summary += arch_ss.str();
    summary += client_metrics_aggregator_.Summary();
    return summary;
}

void P2PMasterMetricManager::update_arch_metrics_for_zero_output_() {
    // inc(0) marks metrics changed so zeros serialize.
    get_write_route_requests_.inc(0);
    get_write_route_failures_.inc(0);
    publish_route_requests_.inc(0);
    publish_route_failures_.inc(0);
    withdraw_route_requests_.inc(0);
    withdraw_route_failures_.inc(0);

    batch_withdraw_route_requests_.inc(0);
    batch_withdraw_route_failures_.inc(0);
    batch_withdraw_route_partial_successes_.inc(0);
    batch_withdraw_route_items_.inc(0);
    batch_withdraw_route_failed_items_.inc(0);
    batch_get_write_route_requests_.inc(0);
    batch_get_write_route_failures_.inc(0);
    batch_get_write_route_partial_successes_.inc(0);
    batch_get_write_route_items_.inc(0);
    batch_get_write_route_failed_items_.inc(0);
}

// Operation Statistics (Counters)
void P2PMasterMetricManager::IncGetWriteRouteRequests(int64_t val) {
    get_write_route_requests_.inc(val);
}
void P2PMasterMetricManager::IncGetWriteRouteFailures(int64_t val) {
    get_write_route_failures_.inc(val);
}
void P2PMasterMetricManager::IncPublishRouteRequests(int64_t val) {
    publish_route_requests_.inc(val);
}
void P2PMasterMetricManager::IncPublishRouteFailures(int64_t val) {
    publish_route_failures_.inc(val);
}
void P2PMasterMetricManager::IncWithdrawRouteRequests(int64_t val) {
    withdraw_route_requests_.inc(val);
}
void P2PMasterMetricManager::IncWithdrawRouteFailures(int64_t val) {
    withdraw_route_failures_.inc(val);
}

// Batch Operation Statistics (Counters)
void P2PMasterMetricManager::IncBatchWithdrawRouteRequests(int64_t items) {
    batch_withdraw_route_requests_.inc(1);
    batch_withdraw_route_items_.inc(items);
}
void P2PMasterMetricManager::IncBatchWithdrawRouteFailures(
    int64_t failed_items) {
    batch_withdraw_route_failures_.inc(1);
    batch_withdraw_route_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchWithdrawRoutePartialSuccess(
    int64_t failed_items) {
    batch_withdraw_route_partial_successes_.inc(1);
    batch_withdraw_route_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchGetWriteRouteRequests(int64_t items) {
    batch_get_write_route_requests_.inc(1);
    batch_get_write_route_items_.inc(items);
}
void P2PMasterMetricManager::IncBatchGetWriteRouteFailures(
    int64_t failed_items) {
    batch_get_write_route_failures_.inc(1);
    batch_get_write_route_failed_items_.inc(failed_items);
}
void P2PMasterMetricManager::IncBatchGetWriteRoutePartialSuccess(
    int64_t failed_items) {
    batch_get_write_route_partial_successes_.inc(1);
    batch_get_write_route_failed_items_.inc(failed_items);
}

void P2PMasterMetricManager::UpdateClientMetrics(
    const UUID& client_id, const ClientMetricSnapshot& snapshot) {
    client_metrics_aggregator_.Update(client_id, snapshot);
}

void P2PMasterMetricManager::OnClientRemoved(const UUID& client_id) {
    client_metrics_aggregator_.OnClientRemoved(client_id);
}

// Operation Statistics Getters
int64_t P2PMasterMetricManager::GetGetWriteRouteRequests() {
    return get_write_route_requests_.value();
}
int64_t P2PMasterMetricManager::GetGetWriteRouteFailures() {
    return get_write_route_failures_.value();
}
int64_t P2PMasterMetricManager::GetPublishRouteRequests() {
    return publish_route_requests_.value();
}
int64_t P2PMasterMetricManager::GetPublishRouteFailures() {
    return publish_route_failures_.value();
}
int64_t P2PMasterMetricManager::GetWithdrawRouteRequests() {
    return withdraw_route_requests_.value();
}
int64_t P2PMasterMetricManager::GetWithdrawRouteFailures() {
    return withdraw_route_failures_.value();
}

// Batch Operation Statistics Getters
int64_t P2PMasterMetricManager::GetBatchWithdrawRouteRequests() {
    return batch_withdraw_route_requests_.value();
}

int64_t P2PMasterMetricManager::GetBatchWithdrawRouteFailures() {
    return batch_withdraw_route_failures_.value();
}

int64_t P2PMasterMetricManager::GetBatchWithdrawRoutePartialSuccesses() {
    return batch_withdraw_route_partial_successes_.value();
}

int64_t P2PMasterMetricManager::GetBatchWithdrawRouteItems() {
    return batch_withdraw_route_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchWithdrawRouteFailedItems() {
    return batch_withdraw_route_failed_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetWriteRouteRequests() {
    return batch_get_write_route_requests_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetWriteRouteFailures() {
    return batch_get_write_route_failures_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetWriteRoutePartialSuccesses() {
    return batch_get_write_route_partial_successes_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetWriteRouteItems() {
    return batch_get_write_route_items_.value();
}

int64_t P2PMasterMetricManager::GetBatchGetWriteRouteFailedItems() {
    return batch_get_write_route_failed_items_.value();
}

}  // namespace mooncake
