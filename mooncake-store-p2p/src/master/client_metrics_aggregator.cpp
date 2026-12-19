#include "master/client_metrics_aggregator.h"

#include <glog/logging.h>

#include <iomanip>
#include <sstream>

#include "master/p2p_master_metric_manager.h"
#include "util/metric_util.h"
#include "common/utils.h"

namespace mooncake {

namespace {

const char* kBatchGranularityHelp =
    "at request (batch) granularity: one BatchGet/BatchPut counts as one "
    "request";

const char* kLocalGranularityHelp =
    "at per-operation granularity: each individual local op contributes its "
    "own sample; local + remote op counts may exceed batch-level request "
    "counts due to multi-replica reads or retries";

const char* kRemoteGranularityHelp =
    "at per-operation granularity: each individual remote op contributes its "
    "own sample; local + remote op counts may exceed batch-level request "
    "counts due to multi-replica reads or retries";

const ClientMetricSnapshot kZeroSnapshot{};

}  // namespace

ClientMetricsAggregator::CounterGroup::CounterGroup(
    const std::string& prefix, const std::string& granularity_help)
    : get_requests(prefix + "_get_requests",
                   "Cluster-wide get requests " + granularity_help),
      get_hits(prefix + "_get_hits",
               "Cluster-wide get hits (keys found) " + granularity_help),
      get_misses(
          prefix + "_get_misses",
          "Cluster-wide get misses (keys not found) " + granularity_help),
      get_failures(prefix + "_get_failures",
                   "Cluster-wide failed gets " + granularity_help),
      get_bytes(prefix + "_get_bytes",
                "Cluster-wide bytes read by Get " + granularity_help),
      put_requests(prefix + "_put_requests",
                   "Cluster-wide put requests " + granularity_help),
      put_failures(prefix + "_put_failures",
                   "Cluster-wide failed puts " + granularity_help),
      put_bytes(prefix + "_put_bytes",
                "Cluster-wide bytes written by Put " + granularity_help) {
    // Mark every counter changed once so zero values are serialized.
    get_requests.inc(0);
    get_hits.inc(0);
    get_misses.inc(0);
    get_failures.inc(0);
    get_bytes.inc(0);
    put_requests.inc(0);
    put_failures.inc(0);
    put_bytes.inc(0);
}

ClientMetricsAggregator::ClientMetricsAggregator()
    : total_("master_cluster_total", kBatchGranularityHelp),
      local_("master_cluster_local", kLocalGranularityHelp),
      remote_("master_cluster_remote", kRemoteGranularityHelp),
      remote_read_retries_(
          "master_cluster_remote_read_retries",
          "Cluster-wide remote read retries (route-based remote flow)"),
      remote_write_retries_(
          "master_cluster_remote_write_retries",
          "Cluster-wide remote write retries (route-based remote flow)"),
      key_live_count_(
          "master_cluster_key_retention_live_count",
          "Cluster-wide number of keys currently retained on clients"),
      key_removed_count_("master_cluster_key_retention_removed_count",
                         "Cluster-wide number of keys removed from clients;"
                         "gauge summed from client-reported cumulative counts, "
                         "may decrease when clients restart or rejoin") {
    remote_read_retries_.inc(0);
    remote_write_retries_.inc(0);
    // Mark retention gauges changed once so zero values are serialized.
    key_live_count_.inc(0);
    key_removed_count_.inc(0);
    key_live_age_buckets_.assign(metric_util::LifetimeBuckets().size() + 1, 0);
    key_removed_age_buckets_.assign(metric_util::LifetimeBuckets().size() + 1,
                                    0);
}

void ClientMetricsAggregator::Update(const UUID& client_id,
                                     const ClientMetricSnapshot& snapshot) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = client_snapshots_.find(client_id);
    const ClientMetricSnapshot& previous =
        it != client_snapshots_.end() ? it->second : kZeroSnapshot;
    ApplyDataMetricDelta(previous.total_request, snapshot.total_request,
                         total_);
    ApplyDataMetricDelta(previous.local_request, snapshot.local_request,
                         local_);
    ApplyDataMetricDelta(previous.remote_request.data,
                         snapshot.remote_request.data, remote_);
    ApplyDelta(snapshot.remote_request.read_retries -
                   previous.remote_request.read_retries,
               remote_read_retries_);
    ApplyDelta(snapshot.remote_request.write_retries -
                   previous.remote_request.write_retries,
               remote_write_retries_);
    // Replace the stored baseline only after subtracting its contribution.
    UpdateRetention(client_id, snapshot.key_retention);
    const auto old_removals = previous.removals;
    auto& stored = client_snapshots_[client_id];
    stored = snapshot;
    ApplyRemoveMetricDelta(client_id, old_removals, stored.removals);
}

void ClientMetricsAggregator::ApplyDataMetricDelta(
    const DataMetricSnapshot& old_v, const DataMetricSnapshot& new_v,
    CounterGroup& group) {
    ApplyDelta(new_v.get_requests - old_v.get_requests, group.get_requests);
    ApplyDelta(new_v.get_hits - old_v.get_hits, group.get_hits);
    ApplyDelta(new_v.get_misses - old_v.get_misses, group.get_misses);
    ApplyDelta(new_v.get_failures - old_v.get_failures, group.get_failures);
    ApplyDelta(new_v.get_bytes - old_v.get_bytes, group.get_bytes);

    ApplyDelta(new_v.put_requests - old_v.put_requests, group.put_requests);
    ApplyDelta(new_v.put_failures - old_v.put_failures, group.put_failures);
    ApplyDelta(new_v.put_bytes - old_v.put_bytes, group.put_bytes);
}

void ClientMetricsAggregator::ApplyRemoveMetricDelta(
    const UUID& client_id, const ClientRemovalMetrics& old_v,
    ClientRemovalMetrics& new_v) {
    // A late or inconsistent report must not lower the counter baseline.
    const auto valid = [](const RemoveCounts& prev, const RemoveCounts& next) {
        return next.requests >= prev.requests &&
               next.failures >= prev.failures &&
               next.failures - prev.failures <= next.requests - prev.requests;
    };
    if (!valid(old_v.remove, new_v.remove) ||
        !valid(old_v.remove_all, new_v.remove_all) ||
        !valid(old_v.remove_by_regex, new_v.remove_by_regex)) {
        LOG(ERROR) << "Ignoring stale or invalid removal metrics, client_id="
                   << client_id;
        new_v = old_v;
        return;
    }

    auto& metrics = P2PMasterMetricManager::instance();
    metrics.inc_remove_requests(new_v.remove.requests - old_v.remove.requests);
    metrics.inc_remove_failures(new_v.remove.failures - old_v.remove.failures);
    metrics.inc_remove_all_requests(new_v.remove_all.requests -
                                    old_v.remove_all.requests);
    metrics.inc_remove_all_failures(new_v.remove_all.failures -
                                    old_v.remove_all.failures);
    metrics.inc_remove_by_regex_requests(new_v.remove_by_regex.requests -
                                         old_v.remove_by_regex.requests);
    metrics.inc_remove_by_regex_failures(new_v.remove_by_regex.failures -
                                         old_v.remove_by_regex.failures);
}

void ClientMetricsAggregator::OnClientRemoved(const UUID& client_id) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = client_snapshots_.find(client_id);
    if (it == client_snapshots_.end()) {
        return;
    }

    // Remove only live gauges. Completed removal counts stay on the master.
    const ClientMetricSnapshot& snap = it->second;
    ApplyDataMetricDelta(snap.total_request, kZeroSnapshot.total_request,
                         total_);
    ApplyDataMetricDelta(snap.local_request, kZeroSnapshot.local_request,
                         local_);
    ApplyDataMetricDelta(snap.remote_request.data,
                         kZeroSnapshot.remote_request.data, remote_);
    ApplyDelta(-snap.remote_request.read_retries, remote_read_retries_);
    ApplyDelta(-snap.remote_request.write_retries, remote_write_retries_);
    UpdateRetention(client_id, kZeroSnapshot.key_retention);
    client_snapshots_.erase(it);
}

void ClientMetricsAggregator::UpdateRetention(
    const UUID& client_id, const KeyRetentionSnapshot& current) {
    const auto it = client_snapshots_.find(client_id);
    const auto& previous = it != client_snapshots_.end()
                               ? it->second.key_retention
                               : kZeroSnapshot.key_retention;
    const size_t num_buckets = metric_util::LifetimeBuckets().size() + 1;

    ApplyDelta(current.live_count - previous.live_count, key_live_count_);
    ApplyDelta(current.removed_total - previous.removed_total,
               key_removed_count_);

    const bool previous_live_valid =
        previous.live_age_buckets.size() == num_buckets;
    const bool current_live_valid =
        current.live_age_buckets.size() == num_buckets;
    const bool previous_removed_valid =
        previous.removed_buckets.size() == num_buckets;
    const bool current_removed_valid =
        current.removed_buckets.size() == num_buckets;

    // Missing and malformed distributions contribute zero. Only report errors
    // in the incoming snapshot; an old malformed baseline was already logged.
    if (!current.live_age_buckets.empty() && !current_live_valid) {
        LOG(ERROR) << "ClientMetricsAggregator: key retention live_age"
                   << " bucket count mismatch, client_id=" << client_id
                   << ", expected=" << num_buckets
                   << ", got=" << current.live_age_buckets.size()
                   << "; treated as zero contribution";
    }
    if (!current.removed_buckets.empty() && !current_removed_valid) {
        LOG(ERROR) << "ClientMetricsAggregator: key retention removed"
                   << " bucket count mismatch, client_id=" << client_id
                   << ", expected=" << num_buckets
                   << ", got=" << current.removed_buckets.size()
                   << "; treated as zero contribution";
    }
    for (size_t i = 0; i < num_buckets; ++i) {
        key_live_age_buckets_[i] +=
            (current_live_valid ? current.live_age_buckets[i] : 0) -
            (previous_live_valid ? previous.live_age_buckets[i] : 0);
        key_removed_age_buckets_[i] +=
            (current_removed_valid ? current.removed_buckets[i] : 0) -
            (previous_removed_valid ? previous.removed_buckets[i] : 0);
    }
}

void ClientMetricsAggregator::ApplyDelta(int64_t delta,
                                         ylt::metric::gauge_t& gauge) {
    if (delta >= 0) {
        gauge.inc(delta);
    } else {
        gauge.dec(-delta);
    }
}

void ClientMetricsAggregator::Serialize(std::string& out) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto serialize_metric = [&out](auto& metric) {
        std::string metric_str;
        metric.serialize(metric_str);
        out += metric_str;
    };

    serialize_metric(total_.get_requests);
    serialize_metric(total_.get_hits);
    serialize_metric(total_.get_misses);
    serialize_metric(total_.get_failures);
    serialize_metric(total_.get_bytes);
    serialize_metric(total_.put_requests);
    serialize_metric(total_.put_failures);
    serialize_metric(total_.put_bytes);

    serialize_metric(local_.get_requests);
    serialize_metric(local_.get_hits);
    serialize_metric(local_.get_misses);
    serialize_metric(local_.get_failures);
    serialize_metric(local_.get_bytes);
    serialize_metric(local_.put_requests);
    serialize_metric(local_.put_failures);
    serialize_metric(local_.put_bytes);

    serialize_metric(remote_.get_requests);
    serialize_metric(remote_.get_hits);
    serialize_metric(remote_.get_misses);
    serialize_metric(remote_.get_failures);
    serialize_metric(remote_.get_bytes);
    serialize_metric(remote_.put_requests);
    serialize_metric(remote_.put_failures);
    serialize_metric(remote_.put_bytes);

    serialize_metric(remote_read_retries_);
    serialize_metric(remote_write_retries_);

    serialize_metric(key_live_count_);
    serialize_metric(key_removed_count_);
    // Merged retention distributions, rendered as scrape-time histograms
    // (quantiles via histogram_quantile() at query time).
    metric_util::SerializeBucketHistogram(
        out, "master_cluster_key_retention_live_age_seconds",
        "Cluster-wide current age distribution of live keys on clients "
        "(seconds; approximate, merged from per-client birth cohorts; sum "
        "estimated from bucket midpoints)",
        {}, metric_util::LifetimeBuckets(), key_live_age_buckets_);
    metric_util::SerializeBucketHistogram(
        out, "master_cluster_key_retention_removed_age_seconds",
        "Cluster-wide lifetime distribution of removed keys on clients "
        "(seconds; sum estimated from bucket midpoints)",
        {}, metric_util::LifetimeBuckets(), key_removed_age_buckets_);
    std::vector<int64_t> all_buckets(key_live_age_buckets_.size(), 0);
    for (size_t i = 0;
         i < all_buckets.size() && i < key_removed_age_buckets_.size(); ++i) {
        all_buckets[i] = key_live_age_buckets_[i] + key_removed_age_buckets_[i];
    }
    metric_util::SerializeBucketHistogram(
        out, "master_cluster_key_retention_all_lifetime_seconds",
        "Cluster-wide lifetime distribution of all keys seen by clients "
        "(seconds): live keys censored at current age + removed keys' "
        "exact lifetime; sum estimated from bucket midpoints)",
        {}, metric_util::LifetimeBuckets(), all_buckets);
}

std::string ClientMetricsAggregator::Summary() {
    std::lock_guard<std::mutex> lock(mutex_);

    std::ostringstream ss;
    ss << "\n Cluster Data Plane: ";

    auto append_get = [&ss](const char* label, CounterGroup& group) {
        ss << label << ": requests=" << group.get_requests.value()
           << ", hits=" << group.get_hits.value()
           << ", misses=" << group.get_misses.value()
           << ", failures=" << group.get_failures.value()
           << ", bytes=" << byte_size_to_string(group.get_bytes.value());
    };
    auto append_put = [&ss](const char* label, CounterGroup& group) {
        ss << label << ": requests=" << group.put_requests.value()
           << ", failures=" << group.put_failures.value()
           << ", bytes=" << byte_size_to_string(group.put_bytes.value());
    };

    append_get("Get(total)", total_);
    const int64_t hit_denominator =
        total_.get_hits.value() + total_.get_misses.value();
    if (hit_denominator > 0) {
        std::ostringstream rate;
        rate << std::fixed << std::setprecision(1)
             << (100.0 * total_.get_hits.value() / hit_denominator);
        ss << " (hit_rate=" << rate.str() << "%)";
    }
    ss << " | ";
    append_get("Get(local)", local_);
    ss << " | ";
    append_get("Get(remote)", remote_);
    ss << " | ";
    append_put("Put(total)", total_);
    ss << " | ";
    append_put("Put(local)", local_);
    ss << " | ";
    append_put("Put(remote)", remote_);
    ss << " | Retries: read=" << remote_read_retries_.value()
       << ", write=" << remote_write_retries_.value();

    const std::vector<double> kQuantiles = {0.30, 0.50, 0.80, 0.95};
    const std::vector<double>& lifetime_buckets =
        metric_util::LifetimeBuckets();
    std::vector<int64_t> all_buckets(key_live_age_buckets_.size(), 0);
    for (size_t i = 0;
         i < all_buckets.size() && i < key_removed_age_buckets_.size(); ++i) {
        all_buckets[i] = key_live_age_buckets_[i] + key_removed_age_buckets_[i];
    }
    const std::vector<int64_t> live_q = metric_util::InterpolateQuantiles(
        lifetime_buckets, key_live_age_buckets_, kQuantiles);
    const std::vector<int64_t> removed_q = metric_util::InterpolateQuantiles(
        lifetime_buckets, key_removed_age_buckets_, kQuantiles);
    const std::vector<int64_t> all_q = metric_util::InterpolateQuantiles(
        lifetime_buckets, all_buckets, kQuantiles);
    ss << " | Retention: live=" << key_live_count_.value()
       << ", removed=" << key_removed_count_.value()
       << ", live_age p50=" << live_q[1] << "s, p95=" << live_q[3]
       << "s, removed_age p50=" << removed_q[1] << "s, p95=" << removed_q[3]
       << "s, all_lifetime p50=" << all_q[1] << "s, p95=" << all_q[3] << "s";
    return ss.str();
}

}  // namespace mooncake
