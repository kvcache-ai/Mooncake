#pragma once

#include <cstdint>
#include <string>

#include "master/client_metrics_aggregator.h"

#include "ylt/metric/counter.hpp"
#include "ylt/metric/gauge.hpp"
#include "ylt/metric/histogram.hpp"

namespace mooncake {

// P2P-architecture master metrics.
class P2PMasterMetricManager {
   public:
    // Returns the P2P singleton.
    static P2PMasterMetricManager& Instance();

    // Resets all P2P metrics to the initial state.
    // (for tests).
    void ResetAllMetrics();

    ~P2PMasterMetricManager();

    // Publishes the immutable build identity as an info gauge. This is called
    // once by the master RPC service before /metrics can be scraped.
    void SetComponentInfo(const std::string& component_name,
                          const std::string& component_version,
                          const std::string& architecture);

    P2PMasterMetricManager(const P2PMasterMetricManager&) = delete;
    P2PMasterMetricManager& operator=(const P2PMasterMetricManager&) = delete;
    P2PMasterMetricManager(P2PMasterMetricManager&&) = delete;
    P2PMasterMetricManager& operator=(P2PMasterMetricManager&&) = delete;

    // Memory capacity/usage Metrics (global & segment)
    void IncAllocatedMemSize(const std::string& segment, int64_t val = 1);
    void DecAllocatedMemSize(const std::string& segment, int64_t val = 1);
    void ResetAllocatedMemSize();
    void IncTotalMemCapacity(const std::string& segment, int64_t val = 1);
    void DecTotalMemCapacity(const std::string& segment, int64_t val = 1);
    void ResetTotalMemCapacity();
    double GetGlobalMemUsedRatio(void);

    // Memory Storage Metrics
    void IncAllocatedMemSize(int64_t val = 1);
    void DecAllocatedMemSize(int64_t val = 1);
    int64_t GetAllocatedMemSize();
    int64_t GetTotalMemCapacity();
    double GetSegmentMemUsedRatio(const std::string& segment);
    int64_t GetSegmentAllocatedMemSize(const std::string& segment);
    int64_t GetSegmentTotalMemCapacity(const std::string& segment);

    // File Storage Metrics
    void IncAllocatedFileSize(int64_t val = 1);
    void DecAllocatedFileSize(int64_t val = 1);
    void IncTotalFileCapacity(int64_t val = 1);
    void DecTotalFileCapacity(int64_t val = 1);
    int64_t GetAllocatedFileSize();
    int64_t GetTotalFileCapacity();
    double GetGlobalFileUsedRatio(void);

    // Key/Value Metrics
    void IncKeyCount(int64_t val = 1);
    void DecKeyCount(int64_t val = 1);
    void ObserveValueSize(int64_t size);
    int64_t GetKeyCount();

    // Cluster Metrics
    void IncActiveClients(int64_t val = 1);
    void DecActiveClients(int64_t val = 1);
    int64_t GetActiveClients();

    // Client RPC Metrics (requests / failures, like other RPCs)
    void IncRegisterClientRequests(int64_t val = 1);
    void IncRegisterClientFailures(int64_t val = 1);
    void IncUnregisterClientRequests(int64_t val = 1);
    void IncUnregisterClientFailures(int64_t val = 1);
    int64_t GetRegisterClientRequests();
    int64_t GetRegisterClientFailures();
    int64_t GetUnregisterClientRequests();
    int64_t GetUnregisterClientFailures();

    // Client Lifecycle Metrics (Counters)
    void IncClientsDisconnectedTotal(int64_t val = 1);
    void IncClientsRecoveredTotal(int64_t val = 1);
    void IncClientsCrashedTotal(int64_t val = 1);
    int64_t GetClientsDisconnectedTotal();
    int64_t GetClientsRecoveredTotal();
    int64_t GetClientsCrashedTotal();

    // Operation Statistics (Counters)
    void IncGetReadRouteByRegexRequests(int64_t val = 1);
    void IncGetReadRouteByRegexFailures(int64_t val = 1);
    void IncGetReadRouteRequests(int64_t val = 1);
    void IncGetReadRouteFailures(int64_t val = 1);
    void IncExistKeyRequests(int64_t val = 1);
    void IncExistKeyFailures(int64_t val = 1);
    void IncRemoveRequests(int64_t val = 1);
    void IncRemoveFailures(int64_t val = 1);
    void IncRemoveByRegexRequests(int64_t val = 1);
    void IncRemoveByRegexFailures(int64_t val = 1);
    void IncRemoveAllRequests(int64_t val = 1);
    void IncRemoveAllFailures(int64_t val = 1);
    void IncMountSegmentRequests(int64_t val = 1);
    void IncMountSegmentFailures(int64_t val = 1);
    void IncUnmountSegmentRequests(int64_t val = 1);
    void IncUnmountSegmentFailures(int64_t val = 1);
    void IncHeartbeatRequests(int64_t val = 1);
    void IncHeartbeatFailures(int64_t val = 1);

    // Batch Operation Statistics (Counters)
    void IncBatchExistKeyRequests(int64_t items);
    void IncBatchExistKeyFailures(int64_t failed_items);
    void IncBatchExistKeyPartialSuccess(int64_t failed_items);
    void IncBatchQueryIpRequests(int64_t items);
    void IncBatchQueryIpFailures(int64_t failed_items);
    void IncBatchQueryIpPartialSuccess(int64_t failed_items);
    void IncBatchGetReadRouteRequests(int64_t items);
    void IncBatchGetReadRouteFailures(int64_t failed_items);
    void IncBatchGetReadRoutePartialSuccess(int64_t failed_items);

    // Operation Statistics Getters
    int64_t GetGetReadRouteRequests();
    int64_t GetGetReadRouteFailures();
    int64_t GetGetReadRouteByRegexRequests();
    int64_t GetGetReadRouteByRegexFailures();
    int64_t GetExistKeyRequests();
    int64_t GetExistKeyFailures();
    int64_t GetRemoveRequests();
    int64_t GetRemoveFailures();
    int64_t GetRemoveByRegexRequests();
    int64_t GetRemoveByRegexFailures();
    int64_t GetRemoveAllRequests();
    int64_t GetRemoveAllFailures();
    int64_t GetMountSegmentRequests();
    int64_t GetMountSegmentFailures();
    int64_t GetUnmountSegmentRequests();
    int64_t GetUnmountSegmentFailures();
    int64_t GetHeartbeatRequests();
    int64_t GetHeartbeatFailures();

    // Batch Operation Statistics Getters
    int64_t GetBatchExistKeyRequests();
    int64_t GetBatchExistKeyFailures();
    int64_t GetBatchExistKeyPartialSuccesses();
    int64_t GetBatchExistKeyItems();
    int64_t GetBatchExistKeyFailedItems();
    int64_t GetBatchQueryIpRequests();
    int64_t GetBatchQueryIpFailures();
    int64_t GetBatchQueryIpPartialSuccesses();
    int64_t GetBatchQueryIpItems();
    int64_t GetBatchQueryIpFailedItems();
    int64_t GetBatchGetReadRouteRequests();
    int64_t GetBatchGetReadRouteFailures();
    int64_t GetBatchGetReadRoutePartialSuccesses();
    int64_t GetBatchGetReadRouteItems();
    int64_t GetBatchGetReadRouteFailedItems();

    // Operation Statistics (Counters)
    void IncGetWriteRouteRequests(int64_t val = 1);
    void IncGetWriteRouteFailures(int64_t val = 1);
    void IncPublishRouteRequests(int64_t val = 1);
    void IncPublishRouteFailures(int64_t val = 1);
    void IncWithdrawRouteRequests(int64_t val = 1);
    void IncWithdrawRouteFailures(int64_t val = 1);

    // Batch Operation Statistics (Counters)
    void IncBatchWithdrawRouteRequests(int64_t items);
    void IncBatchWithdrawRouteFailures(int64_t failed_items);
    void IncBatchWithdrawRoutePartialSuccess(int64_t failed_items);
    void IncBatchGetWriteRouteRequests(int64_t items);
    void IncBatchGetWriteRouteFailures(int64_t failed_items);
    void IncBatchGetWriteRoutePartialSuccess(int64_t failed_items);

    // Operation Statistics Getters
    int64_t GetGetWriteRouteRequests();
    int64_t GetGetWriteRouteFailures();
    int64_t GetPublishRouteRequests();
    int64_t GetPublishRouteFailures();
    int64_t GetWithdrawRouteRequests();
    int64_t GetWithdrawRouteFailures();

    // Batch Operation Statistics Getters
    int64_t GetBatchWithdrawRouteRequests();
    int64_t GetBatchWithdrawRouteFailures();
    int64_t GetBatchWithdrawRoutePartialSuccesses();
    int64_t GetBatchWithdrawRouteItems();
    int64_t GetBatchWithdrawRouteFailedItems();
    int64_t GetBatchGetWriteRouteRequests();
    int64_t GetBatchGetWriteRouteFailures();
    int64_t GetBatchGetWriteRoutePartialSuccesses();
    int64_t GetBatchGetWriteRouteItems();
    int64_t GetBatchGetWriteRouteFailedItems();

    void UpdateClientMetrics(const UUID& client_id,
                             const ClientMetricSnapshot& snapshot);
    void OnClientRemoved(const UUID& client_id);

    // --- Serialization ---
    /**
     * @brief Serializes all managed metrics into Prometheus text format.
     * @return A string containing the metrics in Prometheus format.
     */
    std::string SerializeMetrics();

    /**
     * @brief Generates a concise, human-readable summary of key metrics.
     * @return A string containing the formatted summary.
     */
    std::string GetSummaryString();

   private:
    P2PMasterMetricManager();

    // Update all metrics once to ensure zero values are serialized.
    void update_metrics_for_zero_output_();
    void update_arch_metrics_for_zero_output_();

    // --- Metric Members ---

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

    // File Storage Metrics
    ylt::metric::gauge_t file_allocated_size_;
    ylt::metric::gauge_t file_total_capacity_;

    // Key/Value Metrics
    ylt::metric::gauge_t key_count_;
    // Histogram (4KB, 64KB, 256KB, 1MB, 4MB, 16MB, 64MB)
    ylt::metric::histogram_t value_size_distribution_;

    // Cluster Metrics
    ylt::metric::gauge_t active_clients_;
    // Build identity labels; the value is fixed at 1.
    ylt::metric::dynamic_gauge_3t component_info_;
    bool component_info_initialized_{false};

    // Client RPC Metrics (register/unregister requests + failures)
    ylt::metric::counter_t register_client_requests_;
    ylt::metric::counter_t register_client_failures_;
    ylt::metric::counter_t unregister_client_requests_;
    ylt::metric::counter_t unregister_client_failures_;

    // Client Lifecycle Metrics
    ylt::metric::counter_t clients_disconnected_total_;
    ylt::metric::counter_t clients_recovered_total_;
    ylt::metric::counter_t clients_crashed_total_;

    // Operation Statistics
    ylt::metric::counter_t get_read_route_requests_;
    ylt::metric::counter_t get_read_route_failures_;
    ylt::metric::counter_t get_read_route_by_regex_requests_;
    ylt::metric::counter_t get_read_route_by_regex_failures_;
    ylt::metric::counter_t exist_key_requests_;
    ylt::metric::counter_t exist_key_failures_;
    ylt::metric::counter_t remove_requests_;
    ylt::metric::counter_t remove_failures_;
    ylt::metric::counter_t remove_by_regex_requests_;
    ylt::metric::counter_t remove_by_regex_failures_;
    ylt::metric::counter_t remove_all_requests_;
    ylt::metric::counter_t remove_all_failures_;
    ylt::metric::counter_t mount_segment_requests_;
    ylt::metric::counter_t mount_segment_failures_;
    ylt::metric::counter_t unmount_segment_requests_;
    ylt::metric::counter_t unmount_segment_failures_;
    ylt::metric::counter_t heartbeat_requests_;
    ylt::metric::counter_t heartbeat_failures_;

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
    ylt::metric::counter_t batch_get_read_route_requests_;
    ylt::metric::counter_t batch_get_read_route_failures_;
    ylt::metric::counter_t batch_get_read_route_partial_successes_;
    ylt::metric::counter_t batch_get_read_route_items_;
    ylt::metric::counter_t batch_get_read_route_failed_items_;

    // Operation Statistics
    ylt::metric::counter_t get_write_route_requests_;
    ylt::metric::counter_t get_write_route_failures_;
    ylt::metric::counter_t publish_route_requests_;
    ylt::metric::counter_t publish_route_failures_;
    ylt::metric::counter_t withdraw_route_requests_;
    ylt::metric::counter_t withdraw_route_failures_;

    // Batch Operation Statistics
    ylt::metric::counter_t batch_withdraw_route_requests_;
    ylt::metric::counter_t batch_withdraw_route_failures_;
    ylt::metric::counter_t batch_withdraw_route_partial_successes_;
    ylt::metric::counter_t batch_withdraw_route_items_;
    ylt::metric::counter_t batch_withdraw_route_failed_items_;
    ylt::metric::counter_t batch_get_write_route_requests_;
    ylt::metric::counter_t batch_get_write_route_failures_;
    ylt::metric::counter_t batch_get_write_route_partial_successes_;
    ylt::metric::counter_t batch_get_write_route_items_;
    ylt::metric::counter_t batch_get_write_route_failed_items_;

    // Cluster-wide data-plane metrics aggregated from client heartbeats.
    ClientMetricsAggregator client_metrics_aggregator_;
};

}  // namespace mooncake
