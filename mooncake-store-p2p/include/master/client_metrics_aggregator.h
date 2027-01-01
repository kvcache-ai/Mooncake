#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include <ylt/metric/gauge.hpp>

#include "client/heartbeat_type.h"
#include "common/types.h"

namespace mooncake {

// Aggregate client snapshots into cluster gauges and master removal counters.
// TODO: Report per-medium hits from client observations, not replica metadata.
class ClientMetricsAggregator {
   public:
    ClientMetricsAggregator();

    void update(const UUID& client_id, const ClientMetricSnapshot& snapshot);
    void on_client_removed(const UUID& client_id);

    void serialize(std::string& out);
    std::string summary();

   private:
    struct CounterGroup {
        CounterGroup(const std::string& prefix,
                     const std::string& granularity_help);

        ylt::metric::gauge_t get_requests;
        ylt::metric::gauge_t get_hits;
        ylt::metric::gauge_t get_misses;
        ylt::metric::gauge_t get_failures;
        ylt::metric::gauge_t get_bytes;
        ylt::metric::gauge_t put_requests;
        ylt::metric::gauge_t put_failures;
        ylt::metric::gauge_t put_bytes;
    };

    // Applies a signed delta to a gauge (dec for negative deltas).
    static void apply_delta_(int64_t delta, ylt::metric::gauge_t& gauge);

    void apply_data_metric_delta_(const DataMetricSnapshot& old_v,
                                  const DataMetricSnapshot& new_v,
                                  CounterGroup& group);

    void apply_remove_metric_delta_(const UUID& client_id,
                                    const ClientRemovalMetrics& old_v,
                                    ClientRemovalMetrics& new_v);

    // Updates retention aggregates using this client's stored baseline.
    // Callers must hold mutex_ and replace or erase the stored snapshot
    // afterwards.
    void update_retention_(const UUID& client_id,
                           const KeyRetentionSnapshot& current);

    mutable std::mutex mutex_;
    // Per-client baselines. Only the gauges are subtracted on client removal.
    std::unordered_map<UUID, ClientMetricSnapshot> client_snapshots_;

    CounterGroup total_;   // per-key granularity
    CounterGroup local_;   // per-op granularity
    CounterGroup remote_;  // per-op granularity
    ylt::metric::gauge_t remote_read_retries_;
    ylt::metric::gauge_t remote_write_retries_;

    // Cluster-wide key retention. The bucket arrays hold the merged
    // distributions (non-cumulative) over metric_util::LifetimeBuckets()
    // and are rendered as histograms at serialize time.
    ylt::metric::gauge_t key_live_count_;
    ylt::metric::gauge_t key_removed_count_;
    std::vector<int64_t> key_live_age_buckets_;
    std::vector<int64_t> key_removed_age_buckets_;
};

}  // namespace mooncake
