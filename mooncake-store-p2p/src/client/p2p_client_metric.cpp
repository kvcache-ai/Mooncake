#include "client/p2p_client_metric.h"
#include "util/metric_util.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <iomanip>
#include <sstream>
#include <utility>
#include <vector>

#include "common/utils.h"

namespace mooncake {

namespace {

using metric_util::FormatLatencySummary;
using metric_util::FormatLatencySummaryFromBuckets;

DataMetricSnapshot SnapshotDataMetric(DataMetric& m) {
    DataMetricSnapshot s;
    s.get_requests = m.get_requests.value();
    s.get_hits = m.get_hits.value();
    s.get_misses = m.get_misses.value();
    s.get_failures = m.get_failures.value();
    s.get_bytes = m.get_bytes.value();
    s.put_requests = m.put_requests.value();
    s.put_failures = m.put_failures.value();
    s.put_bytes = m.put_bytes.value();
    return s;
}

}  // namespace

P2PTransferMetric::P2PTransferMetric(std::map<std::string, std::string> labels)
    : total_read_bytes("mooncake_transfer_read_bytes", "Total bytes read",
                       labels),
      total_write_bytes("mooncake_transfer_write_bytes", "Total bytes written",
                        labels),
      batch_put_latency_us("mooncake_transfer_batch_put_latency",
                           "Batch Put transfer latency (us)",
                           metric_util::LatencyBuckets(), labels),
      batch_get_latency_us("mooncake_transfer_batch_get_latency",
                           "Batch Get transfer latency (us)",
                           metric_util::LatencyBuckets(), labels),
      get_latency_us("mooncake_transfer_get_latency",
                     "Get transfer latency (us)", metric_util::LatencyBuckets(),
                     labels),
      put_latency_us("mooncake_transfer_put_latency",
                     "Put transfer latency (us)", metric_util::LatencyBuckets(),
                     labels) {}

void P2PTransferMetric::serialize(std::string& str) {
    total_read_bytes.serialize(str);
    total_write_bytes.serialize(str);
    batch_put_latency_us.serialize(str);
    batch_get_latency_us.serialize(str);
    get_latency_us.serialize(str);
    put_latency_us.serialize(str);
}

P2PMasterClientMetric::P2PMasterClientMetric(
    std::map<std::string, std::string> labels)
    : rpc_count("mooncake_client_rpc_count",
                "Total number of RPC calls made by the client", labels,
                rpc_names),
      rpc_latency("mooncake_client_rpc_latency",
                  "Latency of RPC calls made by the client (in us)",
                  metric_util::LatencyBuckets(), labels, rpc_names) {}

void P2PMasterClientMetric::serialize(std::string& str) {
    rpc_count.serialize(str);
    rpc_latency.serialize(str);
}

std::string P2PMasterClientMetric::summary_metrics() {
    std::stringstream ss;
    ss << "=== RPC Metrics Summary ===\n";

    if (rpc_count.label_value_count() == 0) {
        ss << "No RPC calls recorded\n";
        return ss.str();
    }

    // Dynamically iterate all recorded RPC names from rpc_count.
    // rpc_latency only observes successful calls, so its bucket counts
    // provide both the success count and the success latency distribution.
    auto count_map = rpc_count.copy();
    auto bucket_counts = rpc_latency.get_bucket_counts();
    bool found_any = false;

    for (auto& entry : count_map) {
        const auto& rpc_name = entry->label[0];
        std::array<std::string, 1> label_array = {rpc_name};

        int64_t total_calls = entry->value.load(std::memory_order::relaxed);
        if (total_calls == 0) continue;
        found_any = true;

        auto success_summary = FormatLatencySummaryFromBuckets(
            bucket_counts.size(),
            [&](size_t i) { return bucket_counts[i]->value(label_array); },
            "success");
        if (success_summary == "No data") {
            ss << rpc_name << ": total=" << total_calls << ", success=0\n";
        } else {
            ss << rpc_name << ": total=" << total_calls << ", "
               << success_summary << "\n";
        }
    }

    if (!found_any) {
        ss << "No RPC calls recorded\n";
    }

    return ss.str();
}

// ============================================================================
// DataMetric
// ============================================================================

DataMetric::DataMetric(const std::string& prefix,
                       const std::map<std::string, std::string>& labels)
    : get_requests(prefix + "_get_requests_total",
                   "Total number of Get requests", labels),
      get_hits(prefix + "_get_hits_total", "Total number of Get hits (found)",
               labels),
      get_misses(prefix + "_get_misses_total",
                 "Total number of Get misses (not found)", labels),
      get_failures(prefix + "_get_failures_total",
                   "Total number of failed Get requests", labels),
      get_bytes(prefix + "_get_bytes_total", "Total bytes read by Get", labels),
      get_latency_success(prefix + "_get_latency_success_us",
                          "Get latency for successful requests (us)",
                          metric_util::LatencyBuckets(), labels),
      get_latency_failure(prefix + "_get_latency_failure_us",
                          "Get latency for failed requests (us)",
                          metric_util::LatencyBuckets(), labels),
      put_requests(prefix + "_put_requests_total",
                   "Total number of Put requests", labels),
      put_failures(prefix + "_put_failures_total",
                   "Total number of failed Put requests", labels),
      put_bytes(prefix + "_put_bytes_total", "Total bytes written by Put",
                labels),
      put_latency_success(prefix + "_put_latency_success_us",
                          "Put latency for successful requests (us)",
                          metric_util::LatencyBuckets(), labels),
      put_latency_failure(prefix + "_put_latency_failure_us",
                          "Put latency for failed requests (us)",
                          metric_util::LatencyBuckets(), labels) {}

void DataMetric::serialize(std::string& str) {
    get_requests.serialize(str);
    get_hits.serialize(str);
    get_misses.serialize(str);
    get_failures.serialize(str);
    get_bytes.serialize(str);
    get_latency_success.serialize(str);
    get_latency_failure.serialize(str);
    put_requests.serialize(str);
    put_failures.serialize(str);
    put_bytes.serialize(str);
    put_latency_success.serialize(str);
    put_latency_failure.serialize(str);
}

void DataMetric::RecordGet(int64_t elapsed_us, ErrorCode err, uint64_t bytes) {
    get_requests.inc();
    if (err == ErrorCode::OK) {
        get_hits.inc();
        get_bytes.inc(bytes);
        get_latency_success.observe(elapsed_us);
    } else if (err == ErrorCode::OBJECT_NOT_FOUND) {
        get_misses.inc();
    } else {
        get_failures.inc();
        get_latency_failure.observe(elapsed_us);
    }
}

void DataMetric::RecordPut(int64_t elapsed_us, ErrorCode err, uint64_t bytes) {
    if (IsAlreadyExistsError(err)) {
        // ignore the exist writing
        return;
    }
    put_requests.inc();
    if (err == ErrorCode::OK) {
        put_bytes.inc(bytes);
        put_latency_success.observe(elapsed_us);
    } else {
        put_failures.inc();
        put_latency_failure.observe(elapsed_us);
    }
}

void DataMetric::append_get_put_summary(std::ostream& ss) {
    ss << "Get: " << get_requests.value() << " requests, " << get_hits.value()
       << " hits, " << get_misses.value() << " misses, " << get_failures.value()
       << " failures, " << byte_size_to_string(get_bytes.value()) << " read"
       << " | success: " << FormatLatencySummary(get_latency_success)
       << " | failure: " << FormatLatencySummary(get_latency_failure) << "\n";
    ss << "Put: " << put_requests.value() << " requests, "
       << put_failures.value() << " failures, "
       << byte_size_to_string(put_bytes.value()) << " written"
       << " | success: " << FormatLatencySummary(put_latency_success)
       << " | failure: " << FormatLatencySummary(put_latency_failure) << "\n";
}

std::string DataMetric::summary_metrics() {
    std::stringstream ss;
    append_get_put_summary(ss);
    return ss.str();
}

// ============================================================================
// RequestMetric
// ============================================================================

RequestMetric::RequestMetric(const std::string& prefix,
                             const std::map<std::string, std::string>& labels)
    : DataMetric(prefix, labels),
      inflight(prefix + "_inflight", "Number of currently in-flight requests",
               labels) {}

void RequestMetric::serialize(std::string& str) {
    DataMetric::serialize(str);
    inflight.serialize(str);
}

std::string RequestMetric::summary_metrics() {
    std::stringstream ss;
    append_get_put_summary(ss);
    ss << "In-flight: " << inflight.value() << " requests\n";
    return ss.str();
}

// ============================================================================
// RemoteRequestMetric
// ============================================================================

RemoteRequestMetric::RemoteRequestMetric(
    const std::string& prefix, const std::map<std::string, std::string>& labels)
    : DataMetric(prefix, labels),
      write_retries(prefix + "_write_retries_total",
                    "Total write attempts beyond the first candidate", labels),
      read_retries(prefix + "_read_retries_total",
                   "Total read attempts beyond the first route", labels) {}

void RemoteRequestMetric::serialize(std::string& str) {
    DataMetric::serialize(str);
    write_retries.serialize(str);
    read_retries.serialize(str);
}

std::string RemoteRequestMetric::summary_metrics() {
    std::stringstream ss;
    append_get_put_summary(ss);
    ss << "Retries: write=" << write_retries.value()
       << ", read=" << read_retries.value() << "\n";
    return ss.str();
}

// ============================================================================
// RollbackMetric
// ============================================================================

RollbackMetric::RollbackMetric(const std::string& prefix,
                               const std::map<std::string, std::string>& labels)
    : write_revoke_requests(prefix + "_write_revoke_requests_total",
                            "Total outgoing WriteRevoke rollback RPCs", labels),
      write_revoke_failures(prefix + "_write_revoke_failures_total",
                            "Total failed WriteRevoke rollback RPCs", labels),
      write_revoke_latency_success(
          prefix + "_write_revoke_latency_success_us",
          "WriteRevoke rollback RPC latency for successful requests (us)",
          metric_util::LatencyBuckets(), labels),
      write_revoke_latency_failure(
          prefix + "_write_revoke_latency_failure_us",
          "WriteRevoke rollback RPC latency for failed requests (us)",
          metric_util::LatencyBuckets(), labels),
      unpin_key_requests(prefix + "_unpin_key_requests_total",
                         "Total outgoing UnPinKey rollback RPCs", labels),
      unpin_key_failures(prefix + "_unpin_key_failures_total",
                         "Total failed UnPinKey rollback RPCs", labels),
      unpin_key_latency_success(prefix + "_unpin_key_latency_success_us",
                                "UnPinKey rollback RPC latency for successful "
                                "requests (us)",
                                metric_util::LatencyBuckets(), labels),
      unpin_key_latency_failure(prefix + "_unpin_key_latency_failure_us",
                                "UnPinKey rollback RPC latency for failed "
                                "requests (us)",
                                metric_util::LatencyBuckets(), labels) {}

void RollbackMetric::serialize(std::string& str) {
    write_revoke_requests.serialize(str);
    write_revoke_failures.serialize(str);
    write_revoke_latency_success.serialize(str);
    write_revoke_latency_failure.serialize(str);
    unpin_key_requests.serialize(str);
    unpin_key_failures.serialize(str);
    unpin_key_latency_success.serialize(str);
    unpin_key_latency_failure.serialize(str);
}

std::string RollbackMetric::summary_metrics() {
    std::stringstream ss;
    ss << "WriteRevoke rollback: " << write_revoke_requests.value()
       << " requests, " << write_revoke_failures.value() << " failures\n";
    ss << "UnPinKey rollback: " << unpin_key_requests.value() << " requests, "
       << unpin_key_failures.value() << " failures\n";
    return ss.str();
}

// ============================================================================
// RpcHandlerMetric / ReadRpcHandlerMetric
// ============================================================================

RpcHandlerMetric::RpcHandlerMetric(
    const std::string& metric_prefix, const std::string& rpc_name,
    const std::map<std::string, std::string>& labels)
    : requests(metric_prefix + "_" + rpc_name + "_requests_total",
               "Total incoming " + rpc_name + " RPC requests", labels),
      failures(metric_prefix + "_" + rpc_name + "_failures_total",
               "Total failed " + rpc_name + " RPC requests", labels),
      latency_success(metric_prefix + "_" + rpc_name + "_latency_success_us",
                      rpc_name + " RPC latency for successful requests (us)",
                      metric_util::LatencyBuckets(), labels),
      latency_failure(metric_prefix + "_" + rpc_name + "_latency_failure_us",
                      rpc_name + " RPC latency for failed requests (us)",
                      metric_util::LatencyBuckets(), labels) {}

void RpcHandlerMetric::serialize(std::string& str) {
    requests.serialize(str);
    failures.serialize(str);
    latency_success.serialize(str);
    latency_failure.serialize(str);
}

std::string RpcHandlerMetric::summary_line(const std::string& display_name) {
    std::stringstream ss;
    ss << display_name << ": " << requests.value() << " requests, "
       << failures.value() << " failures, "
       << FormatLatencySummary(latency_success) << "\n";
    return ss.str();
}

ReadRpcHandlerMetric::ReadRpcHandlerMetric(
    const std::string& metric_prefix, const std::string& rpc_name,
    const std::map<std::string, std::string>& labels)
    : RpcHandlerMetric(metric_prefix, rpc_name, labels),
      hits(metric_prefix + "_" + rpc_name + "_hits_total",
           "Total successful " + rpc_name + " RPC requests", labels),
      misses(metric_prefix + "_" + rpc_name + "_misses_total",
             "Total " + rpc_name + " RPC misses (not found)", labels) {}

void ReadRpcHandlerMetric::serialize(std::string& str) {
    RpcHandlerMetric::serialize(str);
    hits.serialize(str);
    misses.serialize(str);
}

std::string ReadRpcHandlerMetric::summary_line(
    const std::string& display_name) {
    std::stringstream ss;
    ss << display_name << ": " << requests.value() << " requests, "
       << hits.value() << " hits, " << misses.value() << " misses, "
       << failures.value() << " failures, "
       << FormatLatencySummary(latency_success) << "\n";
    return ss.str();
}

// ============================================================================
// PeerRequestMetrics
// ============================================================================

PeerRequestMetrics::PeerRequestMetrics(
    const std::string& prefix, const std::map<std::string, std::string>& labels)
    : read_remote_data(prefix, "read_remote_data", labels),
      write_remote_data(prefix, "write_remote_data", labels),
      prewrite(prefix, "prewrite", labels),
      write_commit(prefix, "write_commit", labels),
      write_revoke(prefix, "write_revoke", labels),
      pin_key(prefix, "pin_key", labels),
      unpin_key(prefix, "unpin_key", labels),
      inflight(prefix + "_inflight",
               "Number of currently in-flight incoming peer RPCs", labels) {}

void PeerRequestMetrics::serialize(std::string& str) {
    read_remote_data.serialize(str);
    write_remote_data.serialize(str);
    prewrite.serialize(str);
    write_commit.serialize(str);
    write_revoke.serialize(str);
    pin_key.serialize(str);
    unpin_key.serialize(str);
    inflight.serialize(str);
}

std::string PeerRequestMetrics::summary_metrics() {
    std::stringstream ss;
    ss << read_remote_data.summary_line("ReadRemoteData");
    ss << write_remote_data.summary_line("WriteRemoteData");
    ss << prewrite.summary_line("PreWrite");
    ss << write_commit.summary_line("WriteCommit");
    ss << write_revoke.summary_line("WriteRevoke");
    ss << pin_key.summary_line("PinKey");
    ss << unpin_key.summary_line("UnPinKey");
    ss << "In-flight: " << inflight.value() << " requests\n";
    return ss.str();
}

// ============================================================================
// TierMetric
// ============================================================================

namespace {
std::string TierIdToString(const UUID& tier_id) {
    return std::to_string(tier_id.first) + "_" + std::to_string(tier_id.second);
}
}  // namespace

void TierMetric::RegisterTier(const UUID& tier_id, const std::string& label,
                              MemoryType memory_type, int priority,
                              size_t capacity, TierUsageFn usage) {
    if (!usage) {
        LOG(ERROR) << "TierMetric::RegisterTier: no usage source, tier_id="
                   << TierIdToString(tier_id);
        return;
    }

    TierEntry entry;
    entry.label_array = {label};
    entry.memory_type = memory_type;
    entry.priority = priority;
    entry.capacity = capacity;
    entry.usage = std::move(usage);

    if (!tiers_.try_emplace(tier_id, std::move(entry)).second) {
        LOG(ERROR) << "TierMetric::RegisterTier: tier already registered"
                   << ", tier_id=" << TierIdToString(tier_id)
                   << ", label=" << label;
        return;
    }

    // Initialize all series so an idle tier still shows up in /metrics.
    const std::array<std::string, 1> label_array = {label};
    key_count.inc(label_array, 0);
    capacity_bytes.update(label_array, static_cast<int64_t>(capacity));
    used_bytes.update(label_array,
                      static_cast<int64_t>(tiers_.at(tier_id).usage()));
    evicted_keys.inc(label_array, 0);
    offloaded_keys.inc(label_array, 0);
    onboarded_keys.inc(label_array, 0);
}

bool TierMetric::HasTier(const UUID& tier_id) const {
    return tiers_.find(tier_id) != tiers_.end();
}

void TierMetric::OnReplicaAdded(const UUID& tier_id) {
    auto it = tiers_.find(tier_id);
    if (it == tiers_.end()) {
        LOG(ERROR) << "TierMetric::OnReplicaAdded: unregistered tier, tier_id="
                   << TierIdToString(tier_id);
        return;
    }
    key_count.inc(it->second.label_array, 1);
}

void TierMetric::OnReplicaRemoved(const UUID& tier_id) {
    auto it = tiers_.find(tier_id);
    if (it == tiers_.end()) {
        LOG(ERROR)
            << "TierMetric::OnReplicaRemoved: unregistered tier, tier_id="
            << TierIdToString(tier_id);
        return;
    }
    key_count.dec(it->second.label_array, 1);
}

void TierMetric::OnEvicted(const UUID& tier_id) {
    auto it = tiers_.find(tier_id);
    if (it == tiers_.end()) {
        LOG(ERROR) << "TierMetric::OnEvicted: unregistered tier, tier_id="
                   << TierIdToString(tier_id);
        return;
    }
    evicted_keys.inc(it->second.label_array, 1);
}

void TierMetric::OnMoved(const UUID& source_tier, const UUID& dest_tier) {
    auto src = tiers_.find(source_tier);
    auto dst = tiers_.find(dest_tier);
    if (src == tiers_.end() || dst == tiers_.end()) {
        LOG(ERROR) << "TierMetric::OnMoved: unregistered tier, source="
                   << TierIdToString(source_tier)
                   << ", dest=" << TierIdToString(dest_tier);
        return;
    }
    if (src->second.priority > dst->second.priority) {
        offloaded_keys.inc(src->second.label_array, 1);
    } else if (src->second.priority < dst->second.priority) {
        onboarded_keys.inc(src->second.label_array, 1);
    }
    // Same-priority movement is neither offload nor onboard; not counted.
}

void TierMetric::UnregisterTierUsage(const UUID& tier_id) {
    auto it = tiers_.find(tier_id);
    if (it == tiers_.end()) return;
    std::lock_guard<std::mutex> lock(*it->second.usage_mu);
    it->second.usage = {};
    used_bytes.update(it->second.label_array, 0);
}

void TierMetric::RefreshUsage() {
    for (const auto& [tier_id, entry] : tiers_) {
        std::lock_guard<std::mutex> lock(*entry.usage_mu);
        if (!entry.usage) {
            // Registered without a usage source; keep the last known value.
            continue;
        }
        used_bytes.update(entry.label_array,
                          static_cast<int64_t>(entry.usage()));
    }
}

void TierMetric::serialize(std::string& str) {
    RefreshUsage();
    key_count.serialize(str);
    capacity_bytes.serialize(str);
    used_bytes.serialize(str);
    evicted_keys.serialize(str);
    offloaded_keys.serialize(str);
    onboarded_keys.serialize(str);
}

std::string TierMetric::summary_metrics() {
    RefreshUsage();

    std::stringstream ss;
    if (tiers_.empty()) {
        ss << "No tiers registered\n";
        return ss.str();
    }

    // Display tiers by priority (descending), then by label, for stable and
    // readable output.
    std::vector<const TierEntry*> sorted;
    sorted.reserve(tiers_.size());
    for (const auto& [tier_id, entry] : tiers_) {
        sorted.push_back(&entry);
    }
    std::sort(sorted.begin(), sorted.end(),
              [](const TierEntry* a, const TierEntry* b) {
                  if (a->priority != b->priority) {
                      return a->priority > b->priority;
                  }
                  return a->label_array[0] < b->label_array[0];
              });

    for (const auto* entry : sorted) {
        const int64_t keys = key_count.value(entry->label_array);
        const int64_t used = used_bytes.value(entry->label_array);
        const int64_t capacity = static_cast<int64_t>(entry->capacity);
        ss << "Tier " << entry->label_array[0] << " ("
           << MemoryTypeToString(entry->memory_type)
           << ", priority=" << entry->priority << "): keys=" << keys
           << ", used=" << byte_size_to_string(used) << "/"
           << byte_size_to_string(capacity);
        if (capacity > 0) {
            ss << " (" << (used * 100 / capacity) << "%)";
        }
        ss << ", evicted_keys=" << evicted_keys.value(entry->label_array)
           << ", offloaded_keys=" << offloaded_keys.value(entry->label_array)
           << ", onboarded_keys=" << onboarded_keys.value(entry->label_array)
           << "\n";
    }
    return ss.str();
}

// ============================================================================
// KeyRetentionMetric
// ============================================================================

KeyRetentionMetric::KeyRetentionMetric(
    const std::string& prefix, const std::map<std::string, std::string>& labels,
    std::chrono::steady_clock::time_point anchor)
    : anchor_(anchor),
      prefix_(prefix),
      labels_(labels),
      live_keys(prefix + "_live_count",
                "Number of keys currently retained on this client", labels),
      removed_keys(prefix + "_removed_total",
                   "Cumulative number of keys removed from this client "
                   "(deleted or evicted)",
                   labels),
      removed_age(prefix + "_removed_age_seconds",
                  "Lifetime distribution of removed keys on this "
                  "client (seconds; deleted, evicted or cleared)",
                  metric_util::LifetimeBuckets(), labels),
      cohort_bounds_(BuildCohortBounds()),
      cohorts_(cohort_bounds_.size()) {
    for (auto& cohort : cohorts_) {
        cohort.store(0, std::memory_order_relaxed);
    }
}

std::vector<int64_t> KeyRetentionMetric::BuildCohortBounds() {
    std::vector<int64_t> bounds;
    int64_t bound = 1;
    while (bound < kCohortCoverageSeconds) {
        bounds.push_back(bound);
        const int64_t next = static_cast<int64_t>(bound * 1.3) + 1;
        bound = next > bound ? next : bound + 1;
    }
    bounds.push_back(bound);
    return bounds;
}

void KeyRetentionMetric::OnKeyCreated(
    std::chrono::steady_clock::time_point birth) {
    live_keys.inc();
    cohorts_[CohortIndex(ToOffsetSeconds(birth))].fetch_add(
        1, std::memory_order_relaxed);
}

void KeyRetentionMetric::OnKeyRemoved(
    std::chrono::steady_clock::time_point birth) {
    const int64_t birth_offset = ToOffsetSeconds(birth);
    const int64_t lifetime = std::max<int64_t>(
        0, ToOffsetSeconds(std::chrono::steady_clock::now()) - birth_offset);

    live_keys.dec();
    cohorts_[CohortIndex(birth_offset)].fetch_sub(1, std::memory_order_relaxed);
    removed_keys.inc();
    removed_age.observe(lifetime);
}

int64_t KeyRetentionMetric::ToOffsetSeconds(
    std::chrono::steady_clock::time_point tp) const {
    return std::chrono::duration_cast<std::chrono::seconds>(tp - anchor_)
        .count();
}

size_t KeyRetentionMetric::CohortIndex(int64_t birth_offset_seconds) const {
    const size_t not_greater = static_cast<size_t>(std::distance(
        cohort_bounds_.begin(),
        std::upper_bound(cohort_bounds_.begin(), cohort_bounds_.end(),
                         birth_offset_seconds)));
    if (not_greater == 0) {
        return 0;  // clamp (e.g. negative offset) into the first slot
    }
    return std::min(not_greater - 1, cohorts_.size() - 1);
}

KeyRetentionSnapshot KeyRetentionMetric::Snapshot() {
    KeyRetentionSnapshot snap;
    snap.live_count = live_keys.value();
    snap.removed_total = removed_keys.value();
    CollectBuckets(snap.live_age_buckets, snap.removed_buckets);
    return snap;
}

void KeyRetentionMetric::serialize(std::string& str) {
    std::vector<int64_t> live_age_buckets;
    std::vector<int64_t> removed_buckets;
    CollectBuckets(live_age_buckets, removed_buckets);
    live_keys.serialize(str);
    removed_keys.serialize(str);
    removed_age.serialize(str);
    metric_util::SerializeBucketHistogram(
        str, prefix_ + "_live_age_seconds",
        "Current age distribution of live keys on this client (seconds); "
        "approximate (birth cohorts); sum estimated from bucket midpoints",
        labels_, metric_util::LifetimeBuckets(), live_age_buckets);
    std::vector<int64_t> all_buckets(live_age_buckets.size(), 0);
    for (size_t i = 0; i < all_buckets.size() && i < removed_buckets.size();
         ++i) {
        all_buckets[i] = live_age_buckets[i] + removed_buckets[i];
    }
    metric_util::SerializeBucketHistogram(
        str, prefix_ + "_all_lifetime_seconds",
        "Lifetime distribution of all keys seen by this client (seconds): "
        "live keys censored at current age + removed keys' exact lifetime; "
        "sum estimated from bucket midpoints",
        labels_, metric_util::LifetimeBuckets(), all_buckets);
}

std::string KeyRetentionMetric::summary_metrics() {
    std::vector<int64_t> live_age_buckets;
    std::vector<int64_t> removed_buckets;
    CollectBuckets(live_age_buckets, removed_buckets);
    std::vector<int64_t> all_buckets(live_age_buckets.size(), 0);
    for (size_t i = 0; i < all_buckets.size() && i < removed_buckets.size();
         ++i) {
        all_buckets[i] = live_age_buckets[i] + removed_buckets[i];
    }

    const std::vector<double>& boundaries = metric_util::LifetimeBuckets();
    static const std::vector<double> kQuantiles = {0.30, 0.50, 0.80, 0.95};
    const std::vector<int64_t> live_q = metric_util::InterpolateQuantiles(
        boundaries, live_age_buckets, kQuantiles);
    const std::vector<int64_t> removed_q = metric_util::InterpolateQuantiles(
        boundaries, removed_buckets, kQuantiles);
    const std::vector<int64_t> all_q =
        metric_util::InterpolateQuantiles(boundaries, all_buckets, kQuantiles);

    std::stringstream ss;
    ss << "live=" << live_keys.value() << ", removed=" << removed_keys.value()
       << "\n";
    ss << "live_age: p30=" << live_q[0] << "s, p50=" << live_q[1]
       << "s, p80=" << live_q[2] << "s, p95=" << live_q[3] << "s\n";
    ss << "removed_age: p30=" << removed_q[0] << "s, p50=" << removed_q[1]
       << "s, p80=" << removed_q[2] << "s, p95=" << removed_q[3] << "s\n";
    ss << "all_lifetime: p30=" << all_q[0] << "s, p50=" << all_q[1]
       << "s, p80=" << all_q[2] << "s, p95=" << all_q[3] << "s\n";
    return ss.str();
}

// Builds the two scrape-time distributions: current age of live keys
// (from birth cohorts) and lifetime of removed keys.
void KeyRetentionMetric::CollectBuckets(std::vector<int64_t>& live_age_buckets,
                                        std::vector<int64_t>& removed_buckets) {
    live_age_buckets =
        BuildLiveAgeBuckets(ToOffsetSeconds(std::chrono::steady_clock::now()));
    removed_buckets.clear();
    for (const auto& counter : removed_age.get_bucket_counts()) {
        removed_buckets.push_back(counter->value());
    }
}

std::vector<int64_t> KeyRetentionMetric::BuildLiveAgeBuckets(int64_t t) const {
    const std::vector<double>& boundaries = metric_util::LifetimeBuckets();
    std::vector<int64_t> buckets(boundaries.size() + 1, 0);
    for (size_t i = 0; i < cohorts_.size(); ++i) {
        const int64_t count = cohorts_[i].load(std::memory_order_relaxed);
        if (count <= 0) {
            if (count < 0) {
                LOG(ERROR) << "KeyRetentionMetric: negative cohort count "
                           << count << " at slot " << i;
            }
            continue;
        }
        const int64_t lo = cohort_bounds_[i];
        // Clamp the slot's upper edge to t (no birth is newer than now) so
        // the frontier slot stays centered on the possible birth range.
        int64_t hi =
            (i + 1 < cohort_bounds_.size()) ? cohort_bounds_[i + 1] : t;
        hi = std::min(hi, std::max(t, lo + 1));
        if (hi <= lo) {
            hi = lo + 1;
        }
        const int64_t mid_age = std::max<int64_t>(0, t - (lo + hi) / 2);
        const size_t bucket = static_cast<size_t>(
            std::distance(boundaries.begin(),
                          std::lower_bound(boundaries.begin(), boundaries.end(),
                                           static_cast<double>(mid_age))));
        buckets[bucket] += count;
    }
    return buckets;
}

// ============================================================================
// P2PClientMetric
// ============================================================================

std::unique_ptr<P2PClientMetric> P2PClientMetric::Create(
    const std::map<std::string, std::string>& labels) {
    return std::make_unique<P2PClientMetric>(0, merge_labels(labels));
}

P2PClientMetric::P2PClientMetric(
    uint64_t interval_seconds, const std::map<std::string, std::string>& labels)
    : transfer_metric(labels),
      master_client_metric(labels),
      heartbeat_send_failures("mooncake_p2p_heartbeat_send_failures_total",
                              "Failed heartbeat calls to the P2P master",
                              labels),
      total_request("mooncake_p2p_total", labels),
      local_request("mooncake_p2p_local", labels),
      remote_request("mooncake_p2p_remote", labels),
      rollback("mooncake_p2p_rollback", labels),
      peer_request_metrics("mooncake_p2p_peer", labels),
      tier_metric(std::make_shared<TierMetric>()),
      key_retention(std::make_shared<KeyRetentionMetric>(
          "mooncake_p2p_key_retention", labels)),
      should_stop_metrics_thread_(false),
      metrics_interval_seconds_(interval_seconds) {
    // Export zero even before the first failed heartbeat.
    heartbeat_send_failures.inc(0);
    // Start only after every metric used by the reporting thread exists.
    if (metrics_interval_seconds_ > 0) {
        StartMetricsReportingThread();
    }
}

P2PClientMetric::~P2PClientMetric() { StopMetricReporting(); }

void P2PClientMetric::StartMetricReporting(uint64_t interval_seconds) {
    StopMetricReporting();
    metrics_interval_seconds_ = interval_seconds;
    if (metrics_interval_seconds_ > 0) {
        StartMetricsReportingThread();
    }
}

void P2PClientMetric::StartMetricsReportingThread() {
    should_stop_metrics_thread_ = false;
    metrics_reporting_thread_ = std::jthread([this](
                                                 std::stop_token stop_token) {
        LOG(INFO) << "Client metrics reporting thread started (interval: "
                  << metrics_interval_seconds_ << "s)";

        while (!stop_token.stop_requested() && !should_stop_metrics_thread_) {
            // Sleep for the interval, checking periodically for stop signal.
            for (uint64_t i = 0;
                 i < metrics_interval_seconds_ &&
                 !stop_token.stop_requested() && !should_stop_metrics_thread_;
                 ++i) {
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }

            if (stop_token.stop_requested() || should_stop_metrics_thread_) {
                break;
            }

            std::string summary = summary_metrics();
            LOG(INFO) << "Client Metrics Report:\n" << summary;
        }
        LOG(INFO) << "Client metrics reporting thread stopped";
    });
}

void P2PClientMetric::StopMetricReporting() {
    should_stop_metrics_thread_ = true;
    if (metrics_reporting_thread_.joinable()) {
        LOG(INFO) << "Waiting for client metrics reporting thread to join...";
        metrics_reporting_thread_.request_stop();
        metrics_reporting_thread_.join();
        LOG(INFO) << "Client metrics reporting thread joined";
    }
    metrics_interval_seconds_ = 0;
}

ClientMetricSnapshot P2PClientMetric::BuildSyncSnapshot() {
    ClientMetricSnapshot snap;

    snap.total_request = SnapshotDataMetric(total_request);
    snap.local_request = SnapshotDataMetric(local_request);
    snap.remote_request.data = SnapshotDataMetric(remote_request);
    snap.remote_request.read_retries = remote_request.read_retries.value();
    snap.remote_request.write_retries = remote_request.write_retries.value();
    snap.key_retention = key_retention->Snapshot();
    snap.removals.remove = remove.Snapshot();
    snap.removals.remove_all = remove_all.Snapshot();
    snap.removals.remove_by_regex = remove_by_regex.Snapshot();
    return snap;
}

void P2PClientMetric::serialize(std::string& str) {
    transfer_metric.serialize(str);
    master_client_metric.serialize(str);
    heartbeat_send_failures.serialize(str);
    total_request.serialize(str);
    local_request.serialize(str);
    remote_request.serialize(str);
    rollback.serialize(str);
    peer_request_metrics.serialize(str);
    tier_metric->serialize(str);
    key_retention->serialize(str);
}

std::string P2PClientMetric::summary_metrics() {
    std::stringstream ss;
    ss << "Client Metrics Summary\n";

    ss << master_client_metric.summary_metrics();
    ss << "Heartbeat send failures=" << heartbeat_send_failures.value() << "\n";

    ss << "=== P2P Total (per-request) ===\n";
    ss << total_request.summary_metrics();

    ss << "=== P2P Local (per-attempt) ===\n";
    ss << local_request.summary_metrics();

    ss << "=== P2P Remote (per-attempt) ===\n";
    ss << remote_request.summary_metrics();

    ss << "=== P2P Rollback ===\n";
    ss << rollback.summary_metrics();

    ss << "=== P2P Peer Request Metrics ===\n";
    ss << peer_request_metrics.summary_metrics();

    ss << "=== P2P Tier Metrics ===\n";
    ss << tier_metric->summary_metrics();

    ss << "=== P2P Key Retention ===\n";
    ss << key_retention->summary_metrics();

    return ss.str();
}

}  // namespace mooncake
