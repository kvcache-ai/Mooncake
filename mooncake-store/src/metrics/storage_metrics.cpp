#include "metrics/storage_metrics.h"

#include <atomic>
#include <limits>
#include <mutex>
#include <set>
#include <string>

#include "segment/usage.h"

namespace mooncake {

MC_DEFINE_GAUGE(master_allocated_bytes, "master_allocated_bytes",
                "Total memory bytes currently allocated across all segments");
MC_DEFINE_GAUGE(master_total_capacity_bytes, "master_total_capacity_bytes",
                "Total memory capacity across all mounted segments");
MC_DEFINE_FAMILY(master_segment_allocated_bytes,
                 ::mooncake::store::metrics::Gauge, "segment_allocated_bytes",
                 "Total memory bytes currently allocated of the segment",
                 "segment");
MC_DEFINE_FAMILY(master_segment_total_capacity_bytes,
                 ::mooncake::store::metrics::Gauge,
                 "segment_total_capacity_bytes",
                 "Total memory capacity of the mounted segment", "segment");

MC_DEFINE_GAUGE(master_nof_allocated_bytes, "master_nof_allocated_bytes",
                "Total nof ssd bytes currently allocated across all segments");
MC_DEFINE_GAUGE(master_total_nof_capacity_bytes,
                "master_total_nof_capacity_bytes",
                "Total nof ssd capacity across all mounted segments");
MC_DEFINE_FAMILY(master_nof_segment_allocated_bytes,
                 ::mooncake::store::metrics::Gauge,
                 "nof_segment_allocated_bytes",
                 "Total nof ssd bytes currently allocated of the segment",
                 "segment");
MC_DEFINE_FAMILY(master_nof_segment_total_capacity_bytes,
                 ::mooncake::store::metrics::Gauge,
                 "nof_segment_total_capacity_bytes",
                 "Total nof ssd capacity of the mounted segment", "segment");

MC_DEFINE_GAUGE(master_allocated_file_size_bytes,
                "master_allocated_file_size_bytes",
                "Total bytes currently allocated for file storage in 3fs/nfs");
MC_DEFINE_GAUGE(master_total_file_capacity_bytes,
                "master_total_file_capacity_bytes",
                "Total capacity for file storage in 3fs/nfs");
MC_DEFINE_GAUGE(master_dfs_allocated_bytes, "master_dfs_allocated_bytes",
                "Total bytes currently allocated by the DFS "
                "allocator (shard/bucket mode)");
MC_DEFINE_GAUGE(master_dfs_total_capacity_bytes,
                "master_dfs_total_capacity_bytes",
                "Total capacity of the DFS allocator "
                "(shard/bucket mode)");
MC_DEFINE_GAUGE(master_dfs_file_count, "master_dfs_file_count",
                "Number of DFS backing files (shard files in shard "
                "mode, bucket files in bucket mode)");

namespace {

// Protects projected_mem_segments_ and projected_nof_segments_.
std::mutex g_storage_projection_mutex;
std::set<std::string> g_projected_mem_segments;
std::set<std::string> g_projected_nof_segments;
std::atomic<bool> g_dfs_capacity_unlimited{false};

void ProjectTier(
    const StorageUsageSnapshot& tier, store::metrics::Gauge& allocated,
    store::metrics::Gauge& capacity,
    store::metrics::Family<store::metrics::Gauge>& allocated_by_segment,
    store::metrics::Family<store::metrics::Gauge>& capacity_by_segment,
    std::set<std::string>& projected_segments) {
    allocated.Set(static_cast<int64_t>(tier.used_bytes));
    capacity.Set(static_cast<int64_t>(tier.capacity_bytes));

    std::set<std::string> current_segments;
    for (const auto& [segment_name, usage] : tier.segments) {
        current_segments.insert(segment_name);
        allocated_by_segment.Set({segment_name},
                                 static_cast<int64_t>(usage.used_bytes));
        capacity_by_segment.Set({segment_name},
                                static_cast<int64_t>(usage.capacity_bytes));
    }
    for (const auto& segment_name : projected_segments) {
        if (!current_segments.contains(segment_name)) {
            allocated_by_segment.Remove({segment_name});
            capacity_by_segment.Remove({segment_name});
        }
    }
    projected_segments = std::move(current_segments);
}

}  // namespace

void ProjectStorageUsage(const TieredStorageUsageSnapshot& snapshot) {
    std::lock_guard<std::mutex> lock(g_storage_projection_mutex);

    ProjectTier(snapshot.memory, master_allocated_bytes,
                master_total_capacity_bytes, master_segment_allocated_bytes,
                master_segment_total_capacity_bytes, g_projected_mem_segments);
    ProjectTier(
        snapshot.nof, master_nof_allocated_bytes,
        master_total_nof_capacity_bytes, master_nof_segment_allocated_bytes,
        master_nof_segment_total_capacity_bytes, g_projected_nof_segments);

    master_dfs_allocated_bytes.Set(
        static_cast<int64_t>(snapshot.dfs.used_bytes));
    master_dfs_total_capacity_bytes.Set(
        static_cast<int64_t>(snapshot.dfs.capacity_bytes));
    master_dfs_file_count.Set(static_cast<int64_t>(snapshot.dfs.file_count));
}

void IncTotalMemCapacity(std::string_view segment, int64_t val) {
    master_total_capacity_bytes.Increment(val);
    if (!segment.empty()) {
        master_segment_total_capacity_bytes.Increment({segment}, val);
    }
}

void DecTotalMemCapacity(std::string_view segment, int64_t val) {
    master_total_capacity_bytes.Decrement(val);
    if (!segment.empty()) {
        master_segment_total_capacity_bytes.Decrement({segment}, val);
    }
    RemoveSegmentMetrics(segment);
}

void RemoveSegmentMetrics(std::string_view segment) {
    if (segment.empty()) {
        return;
    }
    const auto allocated = master_segment_allocated_bytes.TryRead({segment});
    const auto capacity =
        master_segment_total_capacity_bytes.TryRead({segment});
    if ((allocated && *allocated != 0) || (capacity && *capacity != 0)) {
        return;
    }
    master_segment_allocated_bytes.Remove({segment});
    master_segment_total_capacity_bytes.Remove({segment});
}

int64_t GetSegmentAllocatedMemSize(std::string_view segment) {
    return master_segment_allocated_bytes.TryRead({segment}).value_or(0);
}

int64_t GetSegmentTotalMemCapacity(std::string_view segment) {
    return master_segment_total_capacity_bytes.TryRead({segment}).value_or(0);
}

void IncTotalNofCapacity(std::string_view segment, int64_t val) {
    master_total_nof_capacity_bytes.Increment(val);
    if (!segment.empty()) {
        master_nof_segment_total_capacity_bytes.Increment({segment}, val);
    }
}

void DecTotalNofCapacity(std::string_view segment, int64_t val) {
    master_total_nof_capacity_bytes.Decrement(val);
    if (!segment.empty()) {
        master_nof_segment_total_capacity_bytes.Decrement({segment}, val);
    }
}

void RemoveNofSegmentMetrics(std::string_view segment) {
    if (segment.empty()) {
        return;
    }
    master_nof_segment_allocated_bytes.Remove({segment});
    master_nof_segment_total_capacity_bytes.Remove({segment});
}

int64_t GetSegmentAllocatedNofSize(std::string_view segment) {
    return master_nof_segment_allocated_bytes.TryRead({segment}).value_or(0);
}

int64_t GetSegmentTotalNofCapacity(std::string_view segment) {
    return master_nof_segment_total_capacity_bytes.TryRead({segment}).value_or(
        0);
}

void SetDfsCapacityUnlimited(bool unlimited) noexcept {
    g_dfs_capacity_unlimited.store(unlimited, std::memory_order_relaxed);
}

bool IsDfsCapacityUnlimited() noexcept {
    return g_dfs_capacity_unlimited.load(std::memory_order_relaxed);
}

int64_t GetTotalFileCapacity() noexcept {
    const int64_t capacity = master_total_file_capacity_bytes.Value();
    if (g_dfs_capacity_unlimited.load(std::memory_order_relaxed) &&
        capacity == 0) {
        return std::numeric_limits<int64_t>::max();
    }
    return capacity;
}

double GetGlobalFileUsedRatio() noexcept {
    const int64_t capacity = master_total_file_capacity_bytes.Value();
    if (g_dfs_capacity_unlimited.load(std::memory_order_relaxed) &&
        capacity == 0) {
        return 0.0;
    }
    if (capacity == 0) {
        return 0.0;
    }
    return static_cast<double>(master_allocated_file_size_bytes.Value()) /
           static_cast<double>(capacity);
}

}  // namespace mooncake
