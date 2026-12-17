#pragma once

#include <shared_mutex>
#include <string_view>

#include "placement/index.h"
#include "segment/catalog.h"
#include "segment/pool.h"

namespace mooncake {

class SegmentPool::ReadAccess final {
   public:
    ReadAccess(ReadAccess&&) noexcept = default;
    ReadAccess& operator=(ReadAccess&&) noexcept = delete;
    ReadAccess(const ReadAccess&) = delete;
    ReadAccess& operator=(const ReadAccess&) = delete;

    const RegionCatalog& Catalog() const { return segment_pool_.catalog_; }
    const PlacementIndex& Placement() const {
        return segment_pool_.placement_index_;
    }

    std::shared_ptr<BufferAllocatorBase> GetAllocator(
        const UUID& region_id) const;
    // Usage of active placement candidates for this segment name and kind.
    ErrorCode QueryAllocationCandidates(std::string_view name,
                                        AllocationCandidateKind kind,
                                        size_t& used, size_t& capacity) const;
    bool IsMemorySegmentAllocatable(std::string_view name) const;
    bool ExistsMemorySegmentName(std::string_view name) const;
    bool HasAllocatedMemory(std::string_view name) const;
    bool IsFabricEligible(std::string_view name, std::string_view domain) const;

    ReadAccess(AccessKey, const SegmentPool& segment_pool);

   private:
    std::shared_lock<std::shared_mutex> lock_;
    const SegmentPool& segment_pool_;
};

}  // namespace mooncake
