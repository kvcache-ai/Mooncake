#pragma once

#include <atomic>
#include <shared_mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/transparent_string_hash.h"
#include "placement/index.h"
#include "placement/replica_allocator.h"
#include "segment/catalog.h"
#include "segment/region_driver.h"
#include "segment/usage.h"
#include "storage_usage.h"

namespace mooncake {

class SegmentPool final {
    struct AccessKey {
        explicit AccessKey() = default;
    };

   public:
    class WriteAccess;
    class ReadAccess;

    explicit SegmentPool(RegionDriverRegistry region_drivers);
    ~SegmentPool();

    WriteAccess AcquireWriteAccess();
    ReadAccess AcquireReadAccess() const;

    // Holds the Pool read lock through candidate selection and allocation.
    template <ReplicaPlacementPolicy Policy = RandomPlacementPolicy>
    tl::expected<std::vector<Replica>, ErrorCode> AllocateReplicas(
        const ReplicaAllocationRequest& request, Policy policy = {},
        PlacementDiagnostics* diagnostics = nullptr) const {
        auto access = AcquirePlacementAccess();
        return ReplicaAllocator<Policy>(std::move(policy))
            .Allocate(access, request, diagnostics);
    }

    // Allocates one replica under the read lock, with no segment/kind fallback.
    tl::expected<Replica, ErrorCode> AllocateInSegment(
        std::string_view segment_name, AllocationCandidateKind kind,
        size_t size, ReplicaType replica_type = ReplicaType::MEMORY,
        std::span<const std::string> preferred_hca_names = {}) const;

    [[nodiscard]] StorageUsageSnapshot GetMemoryUsageSnapshot() const;
    [[nodiscard]] StorageUsageSnapshot GetMemoryUsageSnapshot(
        StorageLevel level) const;
    [[nodiscard]] uint64_t AllocatableMemoryBytes() const;
    [[nodiscard]] StorageUsage GetMemoryUsage() const noexcept {
        const auto ram = GetMemoryUsage(StorageLevel::RAM);
        const auto cxl = GetMemoryUsage(StorageLevel::CXL);
        return {ram.used_bytes + cxl.used_bytes,
                ram.capacity_bytes + cxl.capacity_bytes};
    }

    [[nodiscard]] StorageUsage GetMemoryUsage(
        StorageLevel level) const noexcept {
        return MemoryUsageTracker(level)->GetUsage();
    }

    [[nodiscard]] StorageUsageSnapshot GetNoFUsageSnapshot() const;
    [[nodiscard]] StorageUsage GetNoFUsage() const noexcept {
        return nof_usage_tracker_->GetUsage();
    }

    [[nodiscard]] bool HasNoFRegions() const noexcept {
        return nof_region_count_.load(std::memory_order_acquire) > 0;
    }

    void ReleaseCapacityMetrics() noexcept;

   private:
    ScopedPlacementReadAccess AcquirePlacementAccess() const;
    void ReleaseCapacityMetricsLocked() noexcept;
    bool ExistsMemorySegmentNameLocked(std::string_view name) const;
    bool IsMemorySegmentAllocatableLocked(std::string_view name) const;
    bool HasAllocatedMemoryLocked(std::string_view name) const;
    const std::shared_ptr<StorageUsageTracker>& MemoryUsageTracker(
        StorageLevel level) const noexcept {
        return level == StorageLevel::CXL ? cxl_usage_tracker_
                                          : ram_usage_tracker_;
    }
    RegionDriver* GetDriver(RegionKind kind);
    const RegionDriver* GetDriver(RegionKind kind) const;
    RegionResource* GetResource(const MountedRegion& mounted);
    const RegionResource* GetResource(const MountedRegion& mounted) const;

    mutable std::shared_mutex pool_mutex_;
    PlacementIndex placement_index_;
    RegionDriverRegistry region_drivers_;
    RegionCatalog catalog_;
    std::unordered_set<UUID, boost::hash<UUID>> capacity_accounted_region_ids_;
    std::unordered_set<std::string, TransparentStringHash, std::equal_to<>>
        fenced_drain_sources_;
    std::unordered_map<std::string, std::unordered_set<UUID, boost::hash<UUID>>,
                       TransparentStringHash, std::equal_to<>>
        retained_unmounted_names_;
    std::atomic<size_t> nof_region_count_{0};
    std::shared_ptr<StorageUsageTracker> ram_usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
    std::shared_ptr<StorageUsageTracker> cxl_usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
    std::shared_ptr<StorageUsageTracker> nof_usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
};

}  // namespace mooncake
