#pragma once

#include <shared_mutex>
#include <string_view>
#include <vector>

#include "placement/index.h"
#include "segment/catalog.h"
#include "segment/pool.h"
#include "segment/region_driver.h"

namespace mooncake {

class SegmentPool::ReadAccess final {
   public:
    ReadAccess(ReadAccess&&) noexcept = default;
    ReadAccess& operator=(ReadAccess&&) noexcept = delete;
    ReadAccess(const ReadAccess&) = delete;
    ReadAccess& operator=(const ReadAccess&) = delete;

    const RegionCatalog& Catalog() const;
    const PlacementIndex& Placement() const;

    std::shared_ptr<BufferAllocatorBase> GetAllocator(
        const UUID& region_id) const;
    // Usage of active placement candidates for this segment name and kind.
    ErrorCode QueryAllocationCandidates(std::string_view name,
                                        AllocationCandidateKind kind,
                                        size_t& used, size_t& capacity) const;
    ErrorCode QueryMemorySegmentUsage(std::string_view name, size_t& used,
                                      size_t& capacity) const;
    // Usage of every mounted memory region with this name, including regions
    // that no longer take new allocations (DRAINING, GRACEFULLY_UNMOUNTING)
    // but still hold readable objects. For reporting, not placement.
    ErrorCode QueryMountedMemoryUsage(std::string_view name, size_t& used,
                                      size_t& capacity) const;
    bool IsMemorySegmentAllocatable(std::string_view name) const;
    bool ExistsMemorySegmentName(std::string_view name) const;
    bool HasAllocatedMemory(std::string_view name) const;
    bool IsDrainSourceFenced(std::string_view name) const;
    bool CanCopyWithinFabric(std::string_view source,
                             std::string_view target) const;
    bool IsFabricEligible(std::string_view name, std::string_view domain) const;
    bool HasSegmentByEndpoint(std::string_view endpoint,
                              RegionMedia media = RegionMedia::MEMORY) const;

    std::vector<MountedNoFSegmentSnapshot> SnapshotNoFRegions() const;
    std::vector<NoFRegionOwner> GetNoFRegionOwners(std::string_view name) const;

    ReadAccess(AccessKey, const SegmentPool& segment_pool);

   private:
    const RegionDriver* GetDriver(RegionKind kind) const;
    const RegionResource* GetResource(const MountedRegion& mounted) const;

    std::shared_lock<std::shared_mutex> lock_;
    const SegmentPool& segment_pool_;
    const RegionCatalog& catalog_;
    const RegionDriverRegistry& drivers_;
    const PlacementIndex& placement_;
};

}  // namespace mooncake
