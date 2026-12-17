#include "segment/pool_read_access.h"

namespace mooncake {

SegmentPool::ReadAccess::ReadAccess(AccessKey, const SegmentPool& pool)
    : lock_(pool.pool_mutex_), segment_pool_(pool) {}

std::shared_ptr<BufferAllocatorBase> SegmentPool::ReadAccess::GetAllocator(
    const UUID& region_id) const {
    auto mounted = Catalog().Find(region_id);
    if (mounted == nullptr) {
        return nullptr;
    }
    const auto* resource = segment_pool_.GetResource(*mounted);
    return resource ? resource->allocator() : nullptr;
}

ErrorCode SegmentPool::ReadAccess::QueryAllocationCandidates(
    std::string_view name, AllocationCandidateKind kind, size_t& used,
    size_t& capacity) const {
    auto* entry = Placement().Find(name, kind);
    if (!entry) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    used = 0;
    capacity = 0;
    for (const auto* candidate : entry->candidates) {
        used += candidate->Used();
        capacity += candidate->Capacity();
    }
    return capacity == 0 ? ErrorCode::SEGMENT_NOT_FOUND : ErrorCode::OK;
}

bool SegmentPool::ReadAccess::IsMemorySegmentAllocatable(
    std::string_view name) const {
    return segment_pool_.IsMemorySegmentAllocatableLocked(name);
}

bool SegmentPool::ReadAccess::ExistsMemorySegmentName(
    std::string_view name) const {
    return segment_pool_.ExistsMemorySegmentNameLocked(name);
}

bool SegmentPool::ReadAccess::HasAllocatedMemory(std::string_view name) const {
    return segment_pool_.HasAllocatedMemoryLocked(name);
}

bool SegmentPool::ReadAccess::IsFabricEligible(std::string_view name,
                                               std::string_view domain) const {
    if (const auto* mounted =
            Catalog().FindPreferredByName(name, RegionMedia::MEMORY)) {
        return mooncake::IsFabricEligible(mounted->segment, domain);
    }
    if (const auto* cxl_driver = segment_pool_.GetDriver(RegionKind::CXL)) {
        if (const auto shared = cxl_driver->GetSharedAllocator();
            shared && shared->getSegmentName() == name) {
            // CXL buffers resolve getSegmentName() via the shared DAX allocator
            // (cxl_path) rather than a client-mounted segment name.
            return domain.empty();
        }
    }
    return false;
}

}  // namespace mooncake
