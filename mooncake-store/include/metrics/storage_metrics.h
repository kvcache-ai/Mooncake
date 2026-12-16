#pragma once

#include <cstdint>
#include <string_view>

#include "metrics/primitives.h"

namespace mooncake {

struct TieredStorageUsageSnapshot;

// Memory storage metrics.
MC_DECLARE_GAUGE(master_allocated_bytes);
MC_DECLARE_GAUGE(master_total_capacity_bytes);
MC_DECLARE_FAMILY(master_segment_allocated_bytes,
                  ::mooncake::store::metrics::Gauge);
MC_DECLARE_FAMILY(master_segment_total_capacity_bytes,
                  ::mooncake::store::metrics::Gauge);

// NoF storage metrics.
MC_DECLARE_GAUGE(master_nof_allocated_bytes);
MC_DECLARE_GAUGE(master_total_nof_capacity_bytes);
MC_DECLARE_FAMILY(master_nof_segment_allocated_bytes,
                  ::mooncake::store::metrics::Gauge);
MC_DECLARE_FAMILY(master_nof_segment_total_capacity_bytes,
                  ::mooncake::store::metrics::Gauge);

// File & DFS storage metrics.
MC_DECLARE_GAUGE(master_allocated_file_size_bytes);
MC_DECLARE_GAUGE(master_total_file_capacity_bytes);
MC_DECLARE_GAUGE(master_dfs_allocated_bytes);
MC_DECLARE_GAUGE(master_dfs_total_capacity_bytes);
MC_DECLARE_GAUGE(master_dfs_file_count);

void ProjectStorageUsage(const TieredStorageUsageSnapshot& snapshot);

void IncTotalMemCapacity(std::string_view segment, int64_t val);
void DecTotalMemCapacity(std::string_view segment, int64_t val);
void RemoveSegmentMetrics(std::string_view segment);
int64_t GetSegmentAllocatedMemSize(std::string_view segment);
int64_t GetSegmentTotalMemCapacity(std::string_view segment);

void IncTotalNofCapacity(std::string_view segment, int64_t val);
void DecTotalNofCapacity(std::string_view segment, int64_t val);
void RemoveNofSegmentMetrics(std::string_view segment);
int64_t GetSegmentAllocatedNofSize(std::string_view segment);
int64_t GetSegmentTotalNofCapacity(std::string_view segment);

void SetDfsCapacityUnlimited(bool unlimited) noexcept;
bool IsDfsCapacityUnlimited() noexcept;
int64_t GetTotalFileCapacity() noexcept;
double GetGlobalFileUsedRatio() noexcept;

}  // namespace mooncake
