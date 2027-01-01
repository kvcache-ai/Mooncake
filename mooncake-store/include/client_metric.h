#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <iomanip>
#include <mutex>
#include <optional>
#include <sstream>
#include <thread>
#include <unordered_set>
#include <vector>
#include <ylt/metric/counter.hpp>
#include <ylt/metric/histogram.hpp>
#include <ylt/metric/summary.hpp>
#include "allocator_metric.h"
#include "hybrid_metric.h"
#include "master_heartbeat_metric.h"
#include "common/byte_size.h"
#include "timer_scheduler.h"

namespace mooncake {

// latency bucket is in microsecond
// Tuned for RDMA: fine-grained in <1ms, with ms-scale tail up to 1s
const std::vector<double> kLatencyBucket = {
    // sub-ms to 1ms region
    50, 75, 125, 150, 200, 250, 300, 400, 500, 750, 1000,
    // ms-level tail for batch/occasional spikes
    1500, 2000, 3000, 5000, 7000, 15000, 20000,
    // safeguards for long tails
    50000, 100000, 200000, 500000, 1000000, 2000000, 5000000, 10000000,
    20000000};

// In production mode, more labels are needed for monitoring and troubleshooting
// Static labels include but are not limited to machine address, cluster name,
// etc. These labels remain constant during the lifetime of the application
// Merge static labels with dynamic labels
const std::map<std::string, std::string> merge_labels(
    const std::map<std::string, std::string>& labels);

inline std::string format_metric_rate(double value, const char* suffix) {
    const double KB = 1024.0;
    const double MB = KB * 1024.0;
    const double GB = MB * 1024.0;
    const double TB = GB * 1024.0;

    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    if (value >= TB) {
        oss << value / TB << " T" << suffix;
    } else if (value >= GB) {
        oss << value / GB << " G" << suffix;
    } else if (value >= MB) {
        oss << value / MB << " M" << suffix;
    } else if (value >= KB) {
        oss << value / KB << " K" << suffix;
    } else {
        oss << value << " " << suffix;
    }
    return oss.str();
}

inline std::string format_metric_bandwidth(uint64_t total_bytes,
                                           double elapsed_seconds) {
    return format_metric_rate(total_bytes / elapsed_seconds, "B/s");
}

inline uint64_t elapsed_us_since(
    std::chrono::steady_clock::time_point start_time) {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start_time)
            .count());
}

template <typename Result, typename Operation, typename SuccessFn,
          typename ObserveFn>
Result execute_timed_operation(Operation&& operation, SuccessFn&& success_fn,
                               ObserveFn&& observe_fn) {
    const auto start_time = std::chrono::steady_clock::now();
    Result result = std::forward<Operation>(operation)();
    if (std::forward<SuccessFn>(success_fn)(result)) {
        std::forward<ObserveFn>(observe_fn)(elapsed_us_since(start_time),
                                            result);
    }
    return result;
}

enum class TransferOperationKind { kRead, kWrite };

enum class ReadOperationStage { kMetadata, kPostQuery };

enum class OperationOutcome { kOk, kPartial, kError };

inline const char* ToStageLabel(ReadOperationStage stage) {
    switch (stage) {
        case ReadOperationStage::kMetadata:
            return "metadata";
        case ReadOperationStage::kPostQuery:
            return "post_query";
    }
    return "unknown";
}

inline const char* ToOutcomeLabel(OperationOutcome outcome) {
    switch (outcome) {
        case OperationOutcome::kOk:
            return "ok";
        case OperationOutcome::kPartial:
            return "partial";
        case OperationOutcome::kError:
            return "error";
    }
    return "unknown";
}

inline const std::string& BatchGetMultiBuffersOpName() {
    static const auto* kName = new std::string("batch_get_into_multi_buffers");
    return *kName;
}

inline const std::array<std::string, 3>& BatchGetStageLabel(
    ReadOperationStage stage, OperationOutcome outcome) {
    static const auto* kLabels =
        new std::array<std::array<std::array<std::string, 3>, 3>, 2>{{
            {{
                {"batch_get_into_multi_buffers", "metadata", "ok"},
                {"batch_get_into_multi_buffers", "metadata", "partial"},
                {"batch_get_into_multi_buffers", "metadata", "error"},
            }},
            {{
                {"batch_get_into_multi_buffers", "post_query", "ok"},
                {"batch_get_into_multi_buffers", "post_query", "partial"},
                {"batch_get_into_multi_buffers", "post_query", "error"},
            }},
        }};
    const size_t stage_idx = stage == ReadOperationStage::kMetadata ? 0 : 1;
    size_t outcome_idx = 2;
    if (outcome == OperationOutcome::kOk) {
        outcome_idx = 0;
    } else if (outcome == OperationOutcome::kPartial) {
        outcome_idx = 1;
    }
    return (*kLabels)[stage_idx][outcome_idx];
}

struct TransferMetric {
    TransferMetric(std::map<std::string, std::string> labels = {})
        : total_read_bytes("mooncake_transfer_read_bytes", "Total bytes read",
                           labels),
          total_write_bytes("mooncake_transfer_write_bytes",
                            "Total bytes written", labels),
          batch_put_latency_us("mooncake_transfer_batch_put_latency",
                               "Batch Put transfer latency (us)",
                               kLatencyBucket, labels),
          batch_get_latency_us("mooncake_transfer_batch_get_latency",
                               "Batch Get transfer latency (us)",
                               kLatencyBucket, labels),
          get_latency_us("mooncake_transfer_get_latency",
                         "Get transfer latency (us)", kLatencyBucket, labels),
          put_latency_us("mooncake_transfer_put_latency",
                         "Put transfer latency (us)", kLatencyBucket, labels),
          start_time_(std::chrono::steady_clock::now()) {}

    ylt::metric::counter_t total_read_bytes;
    ylt::metric::counter_t total_write_bytes;
    ylt::metric::histogram_t batch_put_latency_us;
    ylt::metric::histogram_t batch_get_latency_us;
    ylt::metric::histogram_t get_latency_us;
    ylt::metric::histogram_t put_latency_us;

    void serialize(std::string& str) {
        total_read_bytes.serialize(str);
        total_write_bytes.serialize(str);
        batch_put_latency_us.serialize(str);
        batch_get_latency_us.serialize(str);
        get_latency_us.serialize(str);
        put_latency_us.serialize(str);
    }

    std::string summary_metrics(bool include_bandwidth = true) {
        std::stringstream ss;
        ss << "=== Transfer Metrics Summary ===\n";

        // Bytes transferred
        auto read_bytes = total_read_bytes.value();
        auto write_bytes = total_write_bytes.value();
        ss << "Total Read: " << byte_size_to_string(read_bytes) << "\n";
        ss << "Total Write: " << byte_size_to_string(write_bytes) << "\n";
        if (include_bandwidth) {
            ss << "Average Read Throughput: "
               << format_metric_bandwidth(read_bytes, elapsed_seconds())
               << "\n";
            ss << "Average Write Throughput: "
               << format_metric_bandwidth(write_bytes, elapsed_seconds())
               << "\n";
        }

        // Latency summaries
        ss << "\n=== Latency Summary (microseconds) ===\n";
        ss << "Get: " << format_latency_summary(get_latency_us) << "\n";
        ss << "Put: " << format_latency_summary(put_latency_us) << "\n";
        ss << "Batch Get: " << format_latency_summary(batch_get_latency_us)
           << "\n";
        ss << "Batch Put: " << format_latency_summary(batch_put_latency_us)
           << "\n";

        return ss.str();
    }

   private:
    std::chrono::steady_clock::time_point start_time_;

    double elapsed_seconds() const {
        const auto elapsed = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - start_time_);
        return std::max(elapsed.count(), 1e-9);
    }

    std::string format_latency_summary(ylt::metric::histogram_t& hist) {
        // Access the internal sum and bucket counts
        auto sum_ptr =
            const_cast<ylt::metric::histogram_t&>(hist).get_bucket_counts();
        if (sum_ptr.empty()) {
            return "No data";
        }

        // Calculate total count from all buckets
        int64_t total_count = 0;
        for (auto& bucket : sum_ptr) {
            total_count += bucket->value();
        }

        if (total_count == 0) {
            return "No data";
        }

        // Get sum from the histogram's internal sum gauge
        // Note: We need to access the private sum_ member, which requires
        // friendship or reflection For now, let's use a simpler approach
        // showing just count
        std::stringstream ss;
        ss << "count=" << total_count;

        // Find P95
        int64_t p95_target = (total_count * 95) / 100;
        int64_t cumulative = 0;
        double p95_bucket = 0;

        for (size_t i = 0; i < sum_ptr.size() && i < kLatencyBucket.size();
             i++) {
            cumulative += sum_ptr[i]->value();
            if (cumulative >= p95_target && p95_bucket == 0) {
                p95_bucket = kLatencyBucket[i];
                break;
            }
        }

        if (p95_bucket > 0) {
            ss << ", p95<" << p95_bucket << "μs";
        }

        // Find max bucket (highest bucket with data)
        double max_bucket = 0;
        for (size_t i = sum_ptr.size(); i > 0; i--) {
            size_t idx = i - 1;
            if (idx < kLatencyBucket.size() && sum_ptr[idx]->value() > 0) {
                max_bucket = kLatencyBucket[idx];
                break;
            }
        }

        if (max_bucket > 0) {
            ss << ", max<" << max_bucket << "μs";
        }

        return ss.str();
    }
};

struct MasterClientMetric {
    std::array<std::string, 1> rpc_names = {"rpc_name"};

    MasterClientMetric(std::map<std::string, std::string> labels = {})
        : rpc_count("mooncake_client_rpc_count",
                    "Total number of RPC calls made by the client", labels,
                    rpc_names),
          rpc_latency("mooncake_client_rpc_latency",
                      "Latency of RPC calls made by the client (in us)",
                      kLatencyBucket, labels, rpc_names) {}

    ylt::metric::hybrid_counter_1t rpc_count;
    ylt::metric::hybrid_histogram_1t rpc_latency;
    void serialize(std::string& str) {
        rpc_count.serialize(str);
        rpc_latency.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== RPC Metrics Summary ===\n";

        // For dynamic metrics, we need to check if there are any labels with
        // data
        if (rpc_count.label_value_count() == 0) {
            ss << "No RPC calls recorded\n";
            return ss.str();
        }

        // Get all available RPC names from the dynamic metrics
        // We'll iterate through all possible RPC names instead of using a fixed
        // list
        std::vector<std::string> all_rpc_names = {"GetReplicaList",
                                                  "PutStart",
                                                  "PutEnd",
                                                  "PutRevoke",
                                                  "ExistKey",
                                                  "Remove",
                                                  "RemoveAll",
                                                  "MountSegment",
                                                  "UnmountSegment",
                                                  "GetFsdir",
                                                  "BatchGetReplicaList",
                                                  "BatchPutStart",
                                                  "BatchPutEnd",
                                                  "BatchPutRevoke",
                                                  "MountLocalDiskSegment",
                                                  "OffloadObjectHeartbeat",
                                                  "NotifyOffloadSuccess"};

        bool found_any = false;
        for (const auto& rpc_name : all_rpc_names) {
            std::array<std::string, 1> label_array = {rpc_name};

            // Check if this RPC has any data by trying to access bucket counts
            auto bucket_counts = rpc_latency.get_bucket_counts();
            int64_t total_count = 0;
            for (auto& bucket : bucket_counts) {
                total_count += bucket->value(label_array);
            }

            // Skip RPCs with zero count
            if (total_count == 0) continue;

            found_any = true;
            ss << rpc_name << ": count=" << total_count;

            // Find P95
            int64_t p95_target = (total_count * 95) / 100;
            int64_t cumulative = 0;
            double p95_bucket = 0;

            for (size_t i = 0;
                 i < bucket_counts.size() && i < kLatencyBucket.size(); i++) {
                cumulative += bucket_counts[i]->value(label_array);
                if (cumulative >= p95_target && p95_bucket == 0) {
                    p95_bucket = kLatencyBucket[i];
                    break;
                }
            }

            if (p95_bucket > 0) {
                ss << ", p95<" << p95_bucket << "μs";
            }

            // Find max bucket (highest bucket with data)
            double max_bucket = 0;
            for (size_t i = bucket_counts.size(); i > 0; i--) {
                size_t idx = i - 1;
                if (idx < kLatencyBucket.size() &&
                    bucket_counts[idx]->value(label_array) > 0) {
                    max_bucket = kLatencyBucket[idx];
                    break;
                }
            }

            if (max_bucket > 0) {
                ss << ", max<" << max_bucket << "μs";
            }

            ss << "\n";
        }

        if (!found_any) {
            ss << "No RPC calls recorded\n";
        }

        return ss.str();
    }
};

struct TransferOperationMetric {
    std::array<std::string, 1> op_names = {"op_name"};
    std::array<std::string, 3> stage_label_names = {"op_name", "stage",
                                                    "outcome"};

    explicit TransferOperationMetric(
        std::map<std::string, std::string> labels = {})
        : read_op_count("mooncake_transfer_read_operation_count",
                        "Total read operations by interface type", labels,
                        op_names),
          read_op_bytes("mooncake_transfer_read_operation_bytes",
                        "Total read bytes by interface type", labels, op_names),
          read_op_latency_us("mooncake_transfer_read_operation_latency",
                             "Read operation latency by interface type (us)",
                             kLatencyBucket, labels, op_names),
          read_op_stage_latency_us(
              "mooncake_transfer_read_operation_stage_latency",
              "Read operation stage latency by interface, stage, and outcome "
              "(us)",
              kLatencyBucket, labels, stage_label_names),
          write_op_count("mooncake_transfer_write_operation_count",
                         "Total write operations by interface type", labels,
                         op_names),
          write_op_bytes("mooncake_transfer_write_operation_bytes",
                         "Total write bytes by interface type", labels,
                         op_names),
          write_op_latency_us("mooncake_transfer_write_operation_latency",
                              "Write operation latency by interface type (us)",
                              kLatencyBucket, labels, op_names) {}

    ylt::metric::hybrid_counter_1t read_op_count;
    ylt::metric::hybrid_counter_1t read_op_bytes;
    ylt::metric::hybrid_histogram_1t read_op_latency_us;
    ylt::metric::hybrid_histogram_3t read_op_stage_latency_us;
    ylt::metric::hybrid_counter_1t write_op_count;
    ylt::metric::hybrid_counter_1t write_op_bytes;
    ylt::metric::hybrid_histogram_1t write_op_latency_us;

    void Observe(TransferOperationKind kind, const std::string& op_name,
                 uint64_t bytes, uint64_t latency_us) {
        const std::array<std::string, 1> label = {op_name};
        {
            std::lock_guard<std::mutex> lock(observed_ops_mutex_);
            if (kind == TransferOperationKind::kRead) {
                observed_read_ops_.insert(op_name);
            } else {
                observed_write_ops_.insert(op_name);
            }
        }

        if (kind == TransferOperationKind::kRead) {
            read_op_count.inc(label);
            read_op_bytes.inc(label, bytes);
            read_op_latency_us.observe(label, latency_us);
        } else {
            write_op_count.inc(label);
            write_op_bytes.inc(label, bytes);
            write_op_latency_us.observe(label, latency_us);
        }
    }

    void ObserveReadStage(const std::string& op_name, ReadOperationStage stage,
                          OperationOutcome outcome, uint64_t latency_us) {
        if (op_name == BatchGetMultiBuffersOpName()) {
            read_op_stage_latency_us.observe(BatchGetStageLabel(stage, outcome),
                                             static_cast<int64_t>(latency_us));
            return;
        }
        const std::array<std::string, 3> label = {op_name, ToStageLabel(stage),
                                                  ToOutcomeLabel(outcome)};
        read_op_stage_latency_us.observe(label,
                                         static_cast<int64_t>(latency_us));
    }

    void serialize(std::string& str) {
        read_op_count.serialize(str);
        read_op_bytes.serialize(str);
        read_op_latency_us.serialize(str);
        read_op_stage_latency_us.serialize(str);
        write_op_count.serialize(str);
        write_op_bytes.serialize(str);
        write_op_latency_us.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== Interface Operation Metrics Summary ===\n";
        ss << format_operation_group_summary(
                  "Read Interfaces", snapshot_operations(observed_read_ops_),
                  read_op_count, read_op_bytes, read_op_latency_us)
           << "\n";
        ss << format_read_stage_summary() << "\n";
        ss << format_operation_group_summary(
            "Write Interfaces", snapshot_operations(observed_write_ops_),
            write_op_count, write_op_bytes, write_op_latency_us);
        return ss.str();
    }

   private:
    std::mutex observed_ops_mutex_;
    std::unordered_set<std::string> observed_read_ops_;
    std::unordered_set<std::string> observed_write_ops_;

    std::string format_read_stage_summary() {
        std::stringstream ss;
        ss << "Read Stage Breakdown:\n";
        if (read_op_stage_latency_us.label_value_count() == 0) {
            ss << "No data";
            return ss.str();
        }

        std::vector<std::string> ops = snapshot_operations(observed_read_ops_);
        if (std::find(ops.begin(), ops.end(), BatchGetMultiBuffersOpName()) ==
            ops.end()) {
            ops.push_back(BatchGetMultiBuffersOpName());
            std::sort(ops.begin(), ops.end());
        }

        static constexpr std::array<ReadOperationStage, 2> kStages = {
            ReadOperationStage::kMetadata, ReadOperationStage::kPostQuery};
        static constexpr std::array<OperationOutcome, 3> kOutcomes = {
            OperationOutcome::kOk, OperationOutcome::kPartial,
            OperationOutcome::kError};

        auto bucket_counts = read_op_stage_latency_us.get_bucket_counts();
        bool found_any = false;
        for (const auto& op_name : ops) {
            for (const auto stage : kStages) {
                for (const auto outcome : kOutcomes) {
                    const std::array<std::string, 3> label = {
                        op_name, ToStageLabel(stage), ToOutcomeLabel(outcome)};
                    int64_t total_count = 0;
                    for (auto& bucket : bucket_counts) {
                        total_count += bucket->value(label);
                    }
                    if (total_count == 0) {
                        continue;
                    }

                    found_any = true;
                    ss << op_name << " [stage=" << label[1]
                       << ", outcome=" << label[2]
                       << "]: count=" << total_count;

                    // Round rank upward (ceil(0.95 * total_count)) so small
                    // samples do not underestimate p95 into an earlier bucket.
                    const int64_t p95_target = (total_count * 95 + 99) / 100;
                    int64_t cumulative = 0;
                    for (size_t i = 0; i < bucket_counts.size(); ++i) {
                        cumulative += bucket_counts[i]->value(label);
                        if (cumulative >= p95_target) {
                            if (i < kLatencyBucket.size()) {
                                ss << ", p95<"
                                   << static_cast<int64_t>(kLatencyBucket[i])
                                   << "μs";
                            } else {
                                ss << ", p95>"
                                   << static_cast<int64_t>(
                                          kLatencyBucket.back())
                                   << "μs";
                            }
                            break;
                        }
                    }

                    for (size_t i = bucket_counts.size(); i > 0; --i) {
                        const size_t idx = i - 1;
                        if (bucket_counts[idx]->value(label) > 0) {
                            if (idx < kLatencyBucket.size()) {
                                ss << ", max<"
                                   << static_cast<int64_t>(kLatencyBucket[idx])
                                   << "μs";
                            } else {
                                ss << ", max>"
                                   << static_cast<int64_t>(
                                          kLatencyBucket.back())
                                   << "μs";
                            }
                            break;
                        }
                    }
                    ss << "\n";
                }
            }
        }
        if (!found_any) {
            ss << "No data";
        }
        return ss.str();
    }

    std::vector<std::string> snapshot_operations(
        const std::unordered_set<std::string>& source) {
        std::lock_guard<std::mutex> lock(observed_ops_mutex_);
        std::vector<std::string> ops(source.begin(), source.end());
        std::sort(ops.begin(), ops.end());
        return ops;
    }

    std::string format_operation_group_summary(
        const std::string& group_name, const std::vector<std::string>& ops,
        ylt::metric::hybrid_counter_1t& op_count,
        ylt::metric::hybrid_counter_1t& op_bytes,
        ylt::metric::hybrid_histogram_1t& op_latency_us) {
        std::stringstream ss;
        ss << group_name << ":\n";
        if (ops.empty()) {
            ss << "No data";
            return ss.str();
        }

        auto bucket_counts = op_latency_us.get_bucket_counts();
        bool found_any = false;
        for (const auto& op_name : ops) {
            const std::array<std::string, 1> label = {op_name};
            const int64_t total_count = op_count.value(label);
            if (total_count == 0) {
                continue;
            }

            found_any = true;
            ss << op_name << ": count=" << total_count << ", bytes="
               << byte_size_to_string(
                      static_cast<uint64_t>(op_bytes.value(label)));

            int64_t p95_target = (total_count * 95) / 100;
            int64_t cumulative = 0;
            double p95_bucket = 0;
            for (size_t i = 0;
                 i < bucket_counts.size() && i < kLatencyBucket.size(); ++i) {
                cumulative += bucket_counts[i]->value(label);
                if (cumulative >= p95_target && p95_bucket == 0) {
                    p95_bucket = kLatencyBucket[i];
                    break;
                }
            }
            if (p95_bucket > 0) {
                ss << ", p95<" << p95_bucket << "μs";
            }

            double max_bucket = 0;
            for (size_t i = bucket_counts.size(); i > 0; --i) {
                const size_t idx = i - 1;
                if (idx < kLatencyBucket.size() &&
                    bucket_counts[idx]->value(label) > 0) {
                    max_bucket = kLatencyBucket[idx];
                    break;
                }
            }
            if (max_bucket > 0) {
                ss << ", max<" << max_bucket << "μs";
            }
            ss << "\n";
        }

        if (!found_any) {
            ss << "No data";
        }
        return ss.str();
    }
};

// SSD latency bucket: microseconds, tuned for SSD/network storage
// Range: 50us (high-end NVMe) to 30s (3fs/nfs large object batch writes)
inline const std::vector<double> kSsdLatencyBucket = {
    50,       100,     200,                      // <200us (high-end NVMe)
    500,      1000,    2000,    5000,    10000,  // 500us - 10ms
    20000,    50000,   100000,  200000,          // 10ms - 200ms
    500000,   1000000, 2000000, 5000000,         // 500ms - 5s
    10000000, 30000000                           // 10s - 30s (3fs/nfs)
};

struct SsdMetric {
    SsdMetric(std::map<std::string, std::string> labels = {})
        : ssd_read_bytes("mooncake_ssd_read_bytes_total",
                         "Total bytes read from SSD", labels),
          ssd_write_bytes("mooncake_ssd_write_bytes_total",
                          "Total bytes written to SSD", labels),
          ssd_read_ops("mooncake_ssd_read_ops_total",
                       "Total number of SSD read operations (key count)",
                       labels),
          ssd_write_ops("mooncake_ssd_write_ops_total",
                        "Total number of SSD write operations (key count)",
                        labels),
          ssd_read_latency_us("mooncake_ssd_read_latency_us",
                              "SSD BatchLoad latency per batch (us)",
                              kSsdLatencyBucket, labels),
          ssd_write_latency_us("mooncake_ssd_write_latency_us",
                               "SSD BatchOffload latency per batch (us)",
                               kSsdLatencyBucket, labels),
          ssd_total_bytes("mooncake_ssd_total_bytes_total",
                          "Total bytes read and written to SSD", labels),
          ssd_total_ops("mooncake_ssd_total_ops_total",
                        "Total number of SSD operations (key count)", labels),
          ssd_total_latency_us("mooncake_ssd_total_latency_us",
                               "SSD total latency per batch (us)",
                               kSsdLatencyBucket, labels),
          ssd_read_latency_summary("mooncake_ssd_read_latency_summary_us",
                                   "SSD read latency quantiles (us)",
                                   {0.5, 0.9, 0.99}, labels),
          ssd_write_latency_summary("mooncake_ssd_write_latency_summary_us",
                                    "SSD write latency quantiles (us)",
                                    {0.5, 0.9, 0.99}, labels),
          ssd_total_latency_summary("mooncake_ssd_total_latency_summary_us",
                                    "SSD total latency quantiles (us)",
                                    {0.5, 0.9, 0.99}, labels),
          ssd_disk_fenced("mooncake_ssd_disk_fenced",
                          "1 after a disk failure fenced the SSD tier", labels),
          start_time_(std::chrono::steady_clock::now()) {}

    ylt::metric::counter_t ssd_read_bytes;
    ylt::metric::counter_t ssd_write_bytes;
    ylt::metric::counter_t ssd_read_ops;
    ylt::metric::counter_t ssd_write_ops;
    ylt::metric::histogram_t ssd_read_latency_us;
    ylt::metric::histogram_t ssd_write_latency_us;
    ylt::metric::counter_t ssd_total_bytes;
    ylt::metric::counter_t ssd_total_ops;
    ylt::metric::histogram_t ssd_total_latency_us;
    ylt::metric::summary_t ssd_read_latency_summary;
    ylt::metric::summary_t ssd_write_latency_summary;
    ylt::metric::summary_t ssd_total_latency_summary;
    ylt::metric::gauge_t ssd_disk_fenced;
    std::chrono::steady_clock::time_point start_time_;

    // SSD prefetch (SSD->DRAM promotion on exist) observation. Counted on the
    // holder that executes the promotion; PROMOTION_ALREADY_EXISTS skips are
    // not failures and are not counted here.
    std::atomic<uint64_t> prefetch_complete_total{0};
    std::atomic<uint64_t> prefetch_fail_total{0};

    void serialize(std::string& str) {
        ssd_read_bytes.serialize(str);
        ssd_write_bytes.serialize(str);
        ssd_read_ops.serialize(str);
        ssd_write_ops.serialize(str);
        ssd_read_latency_us.serialize(str);
        ssd_write_latency_us.serialize(str);
        ssd_total_bytes.serialize(str);
        ssd_total_ops.serialize(str);
        ssd_total_latency_us.serialize(str);
        ssd_read_latency_summary.serialize(str);
        ssd_write_latency_summary.serialize(str);
        ssd_total_latency_summary.serialize(str);
        ssd_disk_fenced.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== SSD Metrics Summary ===" << "\n";

        auto read_bytes = ssd_read_bytes.value();
        auto write_bytes = ssd_write_bytes.value();
        auto read_ops = ssd_read_ops.value();
        auto write_ops = ssd_write_ops.value();

        auto elapsed_s = std::chrono::duration<double>(
                             std::chrono::steady_clock::now() - start_time_)
                             .count();

        ss << "SSD Read: " << byte_size_to_string(read_bytes)
           << ", ops=" << read_ops;
        if (elapsed_s > 0 && read_bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(
                      static_cast<int64_t>(read_bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (read_ops / elapsed_s);
        }
        ss << "\n";

        ss << "SSD Write: " << byte_size_to_string(write_bytes)
           << ", ops=" << write_ops;
        if (elapsed_s > 0 && write_bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(
                      static_cast<int64_t>(write_bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (write_ops / elapsed_s);
        }
        ss << "\n";

        auto total_bytes = ssd_total_bytes.value();
        auto total_ops = ssd_total_ops.value();
        ss << "SSD Total: " << byte_size_to_string(total_bytes)
           << ", ops=" << total_ops;
        if (elapsed_s > 0 && total_bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(
                      static_cast<int64_t>(total_bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (total_ops / elapsed_s);
        }
        ss << "\n";

        ss << "SSD Prefetch: complete="
           << prefetch_complete_total.load(std::memory_order_relaxed)
           << ", failed=" << prefetch_fail_total.load(std::memory_order_relaxed)
           << "\n";

        ss << "\n" << "=== SSD Latency Summary (microseconds) ===" << "\n";
        ss << "Read: " << format_summary_percentiles(ssd_read_latency_summary)
           << "\n";
        ss << "Write: " << format_summary_percentiles(ssd_write_latency_summary)
           << "\n";
        ss << "Total: " << format_summary_percentiles(ssd_total_latency_summary)
           << "\n";

        return ss.str();
    }

   private:
    std::string format_summary_percentiles(ylt::metric::summary_t& summary) {
        double sum = 0;
        uint64_t count = 0;
        auto rates = summary.get_rates(sum, count);

        if (count == 0) {
            return "No data";
        }

        std::stringstream ss;
        ss << std::fixed << std::setprecision(1);
        ss << "count=" << count;
        if (rates.size() >= 1) ss << ", p50=" << rates[0] << "us";
        if (rates.size() >= 2) ss << ", p90=" << rates[1] << "us";
        if (rates.size() >= 3) ss << ", p99=" << rates[2] << "us";
        if (count > 0) {
            ss << ", avg=" << (sum / count) << "us";
        }
        return ss.str();
    }
};

// DFS metrics. The DFS data plane is descriptor-addressed BatchWrite/BatchRead
// against preallocated shard files and never passes through FileStorage, so
// SsdMetric does not observe any of it; these counters are recorded in Client
// instead. kSsdLatencyBucket is reused because DFS is 3fs/nfs backed and shares
// the same 50us-30s latency envelope as the SSD offload path.
struct DfsMetric {
    // Failures are dimensioned by ErrorCode name so a scrape can tell
    // DFS_SERVICE_UNAVAILABLE apart from FILE_WRITE_FAIL without log digging.
    std::array<std::string, 1> error_label_names = {"error"};

    explicit DfsMetric(std::map<std::string, std::string> labels = {})
        : dfs_read_bytes("mooncake_dfs_read_bytes_total",
                         "Total bytes read from DFS", labels),
          dfs_write_bytes("mooncake_dfs_write_bytes_total",
                          "Total bytes written to DFS", labels),
          dfs_read_ops("mooncake_dfs_read_ops_total",
                       "Total number of DFS read operations (key count)",
                       labels),
          dfs_write_ops("mooncake_dfs_write_ops_total",
                        "Total number of DFS write operations (key count)",
                        labels),
          dfs_read_latency_us("mooncake_dfs_read_latency_us",
                              "DFS BatchRead latency per batch (us)",
                              kSsdLatencyBucket, labels),
          dfs_write_latency_us(
              "mooncake_dfs_write_latency_us",
              "DFS BatchWrite latency per batch (us), excluding D2H staging",
              kSsdLatencyBucket, labels),
          dfs_write_staging_latency_us(
              "mooncake_dfs_write_staging_latency_us",
              "DFS device-to-host staging latency per batch (us)",
              kSsdLatencyBucket, labels),
          dfs_read_latency_summary("mooncake_dfs_read_latency_summary_us",
                                   "DFS read latency quantiles (us)",
                                   {0.5, 0.9, 0.99}, labels),
          dfs_write_latency_summary("mooncake_dfs_write_latency_summary_us",
                                    "DFS write latency quantiles (us)",
                                    {0.5, 0.9, 0.99}, labels),
          dfs_read_errors("mooncake_dfs_read_errors_total",
                          "DFS read failures by error code (key count)", labels,
                          error_label_names),
          dfs_write_errors("mooncake_dfs_write_errors_total",
                           "DFS write failures by error code (key count)",
                           labels, error_label_names),
          dfs_writes_skipped(
              "mooncake_dfs_writes_skipped_total",
              "DFS writes skipped without being attempted because a non-DFS "
              "replica transfer failed first (key count)",
              labels),
          start_time_(std::chrono::steady_clock::now()) {}

    ylt::metric::counter_t dfs_read_bytes;
    ylt::metric::counter_t dfs_write_bytes;
    ylt::metric::counter_t dfs_read_ops;
    ylt::metric::counter_t dfs_write_ops;
    ylt::metric::histogram_t dfs_read_latency_us;
    ylt::metric::histogram_t dfs_write_latency_us;
    ylt::metric::histogram_t dfs_write_staging_latency_us;
    ylt::metric::summary_t dfs_read_latency_summary;
    ylt::metric::summary_t dfs_write_latency_summary;
    ylt::metric::hybrid_counter_1t dfs_read_errors;
    ylt::metric::hybrid_counter_1t dfs_write_errors;
    ylt::metric::counter_t dfs_writes_skipped;
    std::chrono::steady_clock::time_point start_time_;

    // One op is one key, matching the SsdMetric convention. Only successful
    // keys are counted here; failures go to RecordReadErrors instead, so
    // ops/bytes stay a clean measure of delivered work.
    void ObserveRead(int64_t key_count, int64_t bytes, uint64_t latency_us) {
        dfs_read_ops.inc(key_count);
        dfs_read_bytes.inc(bytes);
        dfs_read_latency_us.observe(latency_us);
        dfs_read_latency_summary.observe(latency_us);
    }

    void ObserveWrite(int64_t key_count, int64_t bytes, uint64_t latency_us) {
        dfs_write_ops.inc(key_count);
        dfs_write_bytes.inc(bytes);
        dfs_write_latency_us.observe(latency_us);
        dfs_write_latency_summary.observe(latency_us);
    }

    // Staging is the GPU->host copy that precedes a DFS write. It is observed
    // separately because it is neither DFS I/O nor attributable to the DFS
    // backend, yet it sits inside the same put latency window.
    void ObserveWriteStaging(uint64_t latency_us) {
        dfs_write_staging_latency_us.observe(latency_us);
    }

    // error_name is the ErrorCode spelling from toString(); keeping it a string
    // avoids pulling types.h into the metric header.
    void RecordReadErrors(const std::string& error_name, int64_t count = 1) {
        const std::array<std::string, 1> error_label = {error_name};
        {
            std::lock_guard<std::mutex> lock(observed_errors_mutex_);
            observed_read_errors_.insert(error_name);
        }
        dfs_read_errors.inc(error_label, count);
    }

    void RecordWriteErrors(const std::string& error_name, int64_t count = 1) {
        const std::array<std::string, 1> error_label = {error_name};
        {
            std::lock_guard<std::mutex> lock(observed_errors_mutex_);
            observed_write_errors_.insert(error_name);
        }
        dfs_write_errors.inc(error_label, count);
    }

    void RecordSkippedWrites(int64_t count) { dfs_writes_skipped.inc(count); }

    void serialize(std::string& str) {
        dfs_read_bytes.serialize(str);
        dfs_write_bytes.serialize(str);
        dfs_read_ops.serialize(str);
        dfs_write_ops.serialize(str);
        dfs_read_latency_us.serialize(str);
        dfs_write_latency_us.serialize(str);
        dfs_write_staging_latency_us.serialize(str);
        dfs_read_latency_summary.serialize(str);
        dfs_write_latency_summary.serialize(str);
        dfs_read_errors.serialize(str);
        dfs_write_errors.serialize(str);
        dfs_writes_skipped.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== DFS Metrics Summary ===" << "\n";

        const auto read_bytes = dfs_read_bytes.value();
        const auto write_bytes = dfs_write_bytes.value();
        const auto read_ops = dfs_read_ops.value();
        const auto write_ops = dfs_write_ops.value();
        const auto elapsed_s =
            std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                          start_time_)
                .count();

        ss << format_io_line("DFS Read", read_bytes, read_ops, elapsed_s);
        ss << format_io_line("DFS Write", write_bytes, write_ops, elapsed_s);
        ss << "DFS Writes Skipped: " << dfs_writes_skipped.value() << "\n";
        ss << format_error_line("DFS Read Errors", observed_read_errors_,
                                dfs_read_errors);
        ss << format_error_line("DFS Write Errors", observed_write_errors_,
                                dfs_write_errors);

        ss << "\n" << "=== DFS Latency Summary (microseconds) ===" << "\n";
        ss << "Read: " << format_percentiles(dfs_read_latency_summary) << "\n";
        ss << "Write: " << format_percentiles(dfs_write_latency_summary)
           << "\n";

        return ss.str();
    }

   private:
    std::mutex observed_errors_mutex_;
    std::unordered_set<std::string> observed_read_errors_;
    std::unordered_set<std::string> observed_write_errors_;

    // Reads the label values seen so far so the text summary can enumerate the
    // hybrid counter, mirroring TransferOperationMetric::snapshot_operations.
    std::string format_error_line(
        const std::string& label,
        const std::unordered_set<std::string>& observed,
        ylt::metric::hybrid_counter_1t& counter) {
        std::vector<std::string> names;
        {
            std::lock_guard<std::mutex> lock(observed_errors_mutex_);
            names.assign(observed.begin(), observed.end());
        }
        if (names.empty()) {
            return "";
        }
        std::sort(names.begin(), names.end());

        std::stringstream ss;
        ss << label << ":";
        for (const auto& name : names) {
            const std::array<std::string, 1> error_label = {name};
            ss << " " << name << "=" << counter.value(error_label);
        }
        ss << "\n";
        return ss.str();
    }

    std::string format_io_line(const std::string& label, int64_t bytes,
                               int64_t ops, double elapsed_s) {
        std::stringstream ss;
        ss << label << ": " << byte_size_to_string(bytes) << ", ops=" << ops;
        if (elapsed_s > 0 && bytes > 0) {
            ss << ", throughput="
               << byte_size_to_string(static_cast<int64_t>(bytes / elapsed_s))
               << "/s";
            ss << ", IOPS=" << std::fixed << std::setprecision(1)
               << (ops / elapsed_s);
        }
        ss << "\n";
        return ss.str();
    }

    std::string format_percentiles(ylt::metric::summary_t& summary) {
        double sum = 0;
        uint64_t count = 0;
        auto rates = summary.get_rates(sum, count);
        if (count == 0) {
            return "No data";
        }

        std::stringstream ss;
        ss << std::fixed << std::setprecision(1);
        ss << "count=" << count;
        if (rates.size() >= 1) ss << ", p50=" << rates[0] << "us";
        if (rates.size() >= 2) ss << ", p90=" << rates[1] << "us";
        if (rates.size() >= 3) ss << ", p99=" << rates[2] << "us";
        ss << ", avg=" << (sum / count) << "us";
        return ss.str();
    }
};

#ifdef USE_NOF
// Client-wide NoF metrics, counted per SPDK I/O.
// Bytes and ops count successful completions.
// Errors count submission and completion failures.
struct NofMetric {
    explicit NofMetric(std::map<std::string, std::string> labels = {})
        : nof_read_bytes("mooncake_nof_read_bytes_total",
                         "Total bytes successfully read from NoF", labels),
          nof_write_bytes("mooncake_nof_write_bytes_total",
                          "Total bytes successfully written to NoF", labels),
          nof_read_ops("mooncake_nof_read_ops_total",
                       "Total successful NoF read I/Os", labels),
          nof_write_ops("mooncake_nof_write_ops_total",
                        "Total successful NoF write I/Os", labels),
          nof_read_errors(
              "mooncake_nof_read_errors_total",
              "Failed NoF read I/O attempts (submission or completion)",
              labels),
          nof_write_errors(
              "mooncake_nof_write_errors_total",
              "Failed NoF write I/O attempts (submission or completion)",
              labels) {
        nof_read_bytes.inc(0);
        nof_write_bytes.inc(0);
        nof_read_ops.inc(0);
        nof_write_ops.inc(0);
        nof_read_errors.inc(0);
        nof_write_errors.inc(0);
    }

    ylt::metric::counter_t nof_read_bytes;
    ylt::metric::counter_t nof_write_bytes;
    ylt::metric::counter_t nof_read_ops;
    ylt::metric::counter_t nof_write_ops;
    ylt::metric::counter_t nof_read_errors;
    ylt::metric::counter_t nof_write_errors;

    void ObserveRead(uint64_t bytes) {
        nof_read_ops.inc();
        nof_read_bytes.inc(bytes);
    }

    void ObserveWrite(uint64_t bytes) {
        nof_write_ops.inc();
        nof_write_bytes.inc(bytes);
    }

    void RecordReadErrors() { nof_read_errors.inc(); }

    void RecordWriteErrors() { nof_write_errors.inc(); }

    void serialize(std::string& str) {
        nof_read_bytes.serialize(str);
        nof_write_bytes.serialize(str);
        nof_read_ops.serialize(str);
        nof_write_ops.serialize(str);
        nof_read_errors.serialize(str);
        nof_write_errors.serialize(str);
    }

    std::string summary_metrics() {
        std::stringstream ss;
        ss << "=== NoF Metrics Summary ===\n";
        ss << format_io_line("NoF Read", nof_read_bytes.value(),
                             nof_read_ops.value(), nof_read_errors.value());
        ss << format_io_line("NoF Write", nof_write_bytes.value(),
                             nof_write_ops.value(), nof_write_errors.value());
        return ss.str();
    }

   private:
    std::string format_io_line(const std::string& label, int64_t bytes,
                               int64_t ops, int64_t errors) {
        std::stringstream ss;
        ss << label << ": " << byte_size_to_string(bytes) << ", ops=" << ops
           << ", errors=" << errors << '\n';
        return ss.str();
    }
};

#endif

struct ClientMetricConfig {
    bool enabled = true;
    std::chrono::milliseconds reporting_interval{0};
    bool bandwidth_reporting_enabled = true;

    static ClientMetricConfig FromEnvironment();
};

struct ClientMetric {
    TransferMetric transfer_metric;
    MasterClientMetric master_client_metric;
    TransferOperationMetric transfer_operation_metric;
    SsdMetric ssd_metric;
    DfsMetric dfs_metric;
#ifdef USE_NOF
    NofMetric nof_metric;
#endif
    AllocatorMetric allocator_metric;
    // Prometheus "info" pattern: the value carries no meaning and is always 1,
    // the version strings ride along as static labels next to any caller
    // supplied labels so a scrape can attribute samples to a concrete build.
    // Shares the `mooncake_build_info` name with the master-side metric; the
    // two are told apart by the scrape target's job/instance labels.
    ylt::metric::gauge_t build_info;
    MasterHeartbeatMetric master_heartbeat_metric;

    /**
     * @brief Creates a ClientMetric instance based on environment variables
     * @return std::unique_ptr<ClientMetric> containing the instance if enabled,
     *         nullptr if disabled
     *
     * Environment variables:
     * - MC_STORE_CLIENT_METRIC: Enable/disable metrics (enabled by default,
     *   set to 0/false to disable)
     * - MC_STORE_CLIENT_METRIC_INTERVAL: Reporting interval in seconds
     *   (default: 0, 0 = collect but don't report)
     */
    static std::unique_ptr<ClientMetric> Create(
        const std::map<std::string, std::string>& labels = {},
        bool master_rpc_metrics_enabled = true);

    void ObserveTransferOperation(TransferOperationKind kind,
                                  const std::string& op_name, uint64_t bytes,
                                  uint64_t latency_us) {
        transfer_operation_metric.Observe(kind, op_name, bytes, latency_us);
    }

    void ObserveReadOperationBreakdown(const std::string& op_name,
                                       OperationOutcome outcome,
                                       uint64_t metadata_us,
                                       uint64_t post_query_us) {
        transfer_operation_metric.ObserveReadStage(
            op_name, ReadOperationStage::kMetadata, outcome, metadata_us);
        transfer_operation_metric.ObserveReadStage(
            op_name, ReadOperationStage::kPostQuery, outcome, post_query_us);
    }

    void serialize(std::string& str);
    std::string summary_metrics();

    uint64_t GetReportingInterval() const { return metrics_interval_seconds_; }

    explicit ClientMetric(uint64_t interval_seconds = 0,
                          const std::map<std::string, std::string>& labels = {},
                          bool bandwidth_reporting_enabled = true,
                          bool master_rpc_metrics_enabled = true);
    ~ClientMetric();

   private:
    struct TransferSnapshot {
        uint64_t read_bytes;
        uint64_t write_bytes;
        std::chrono::steady_clock::time_point timestamp;
    };

    // Metrics reporting timer management
    TimerScheduler metrics_reporting_scheduler_{1};
    TimerScheduler::TimerPtr metrics_reporting_timer_;
    uint64_t metrics_interval_seconds_{0};
    bool bandwidth_reporting_enabled_{true};
    bool master_rpc_metrics_enabled_{true};
    std::mutex snapshot_mutex_;
    std::optional<TransferSnapshot> last_report_snapshot_;

    void StartMetricsReportingThread();
    void StopMetricsReportingThread();
    std::string BuildBandwidthReport();
};
};  // namespace mooncake
