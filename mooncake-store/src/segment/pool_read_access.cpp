#include "segment/pool_read_access.h"

#include <algorithm>
#include <unordered_set>

namespace mooncake {

const RegionDriver* SegmentPool::ReadAccess::GetDriver(RegionKind kind) const {
    auto driver = drivers_.find(kind);
    return driver == drivers_.end() ? nullptr : driver->second.get();
}

const RegionResource* SegmentPool::ReadAccess::GetResource(
    const MountedRegion& mounted) const {
    const auto* driver = GetDriver(mounted.kind);
    return driver ? driver->GetResource(mounted.segment.id) : nullptr;
}

std::shared_ptr<BufferAllocatorBase> SegmentPool::ReadAccess::GetAllocator(
    const UUID& region_id) const {
    auto mounted = catalog_.Find(region_id);
    if (mounted == nullptr) {
        return nullptr;
    }
    const auto* resource = GetResource(*mounted);
    return resource ? resource->allocator() : nullptr;
}

ErrorCode SegmentPool::ReadAccess::QueryAllocationCandidates(
    std::string_view name, AllocationCandidateKind kind, size_t& used,
    size_t& capacity) const {
    auto* entry = placement_.Find(name, kind);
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

ErrorCode SegmentPool::ReadAccess::QueryMemorySegmentUsage(
    std::string_view name, size_t& used, size_t& capacity) const {
    size_t total_used = 0;
    size_t total_capacity = 0;
    for (auto kind :
         {AllocationCandidateKind::NATIVE, AllocationCandidateKind::CXL}) {
        size_t kind_used = 0;
        size_t kind_capacity = 0;
        if (QueryAllocationCandidates(name, kind, kind_used, kind_capacity) ==
            ErrorCode::OK) {
            total_used += kind_used;
            total_capacity += kind_capacity;
        }
    }
    if (total_capacity == 0) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    used = total_used;
    capacity = total_capacity;
    return ErrorCode::OK;
}

ErrorCode SegmentPool::ReadAccess::QueryMountedMemoryUsage(
    std::string_view name, size_t& used, size_t& capacity) const {
    size_t total_used = 0;
    size_t total_capacity = 0;
    std::unordered_set<const BufferAllocatorBase*> counted;
    for (const auto& mounted : catalog_.RegionsByName(name)) {
        if (!IsMemoryRegionKind(mounted.kind)) {
            continue;
        }
        const auto* resource = GetResource(mounted);
        const auto allocator = resource ? resource->allocator() : nullptr;
        if (!allocator || !counted.insert(allocator.get()).second) {
            continue;
        }
        total_used += allocator->size();
        total_capacity += allocator->capacity();
    }
    if (total_capacity == 0) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    used = total_used;
    capacity = total_capacity;
    return ErrorCode::OK;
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

bool SegmentPool::ReadAccess::IsDrainSourceFenced(std::string_view name) const {
    return segment_pool_.fenced_drain_sources_.contains(name);
}

bool SegmentPool::ReadAccess::CanCopyWithinFabric(
    std::string_view source, std::string_view target) const {
    const auto* src = catalog_.FindPreferredByName(source, RegionMedia::MEMORY);
    const auto* tgt = catalog_.FindPreferredByName(target, RegionMedia::MEMORY);
    return src && tgt &&
           mooncake::CanCopyWithinFabric(src->segment, tgt->segment);
}

bool SegmentPool::ReadAccess::IsFabricEligible(std::string_view name,
                                               std::string_view domain) const {
    if (const auto* mounted =
            catalog_.FindPreferredByName(name, RegionMedia::MEMORY)) {
        return mooncake::IsFabricEligible(mounted->segment, domain);
    }
    if (const auto* cxl_driver = GetDriver(RegionKind::CXL)) {
        if (const auto shared = cxl_driver->GetSharedAllocator();
            shared && shared->getSegmentName() == name) {
            // CXL buffers resolve getSegmentName() via the shared DAX allocator
            // (cxl_path) rather than a client-mounted segment name.
            return domain.empty();
        }
    }
    return false;
}

bool SegmentPool::ReadAccess::HasSegmentByEndpoint(std::string_view endpoint,
                                                   RegionMedia media) const {
    return catalog_.FindByEndpoint(endpoint, media) != nullptr;
}

std::vector<MountedNoFSegmentSnapshot>
SegmentPool::ReadAccess::SnapshotNoFRegions() const {
    std::vector<MountedNoFSegmentSnapshot> snapshots;
    for (const auto& mounted : catalog_.Regions()) {
        if (mounted.kind != RegionKind::NOF) {
            continue;
        }
        snapshots.push_back(MountedNoFSegmentSnapshot{
            .segment_id = mounted.segment.id,
            .client_id = mounted.client_id,
            .segment = ToNoFSegment(mounted.segment),
            .status = mounted.status,
        });
    }
    return snapshots;
}

std::vector<NoFRegionOwner> SegmentPool::ReadAccess::GetNoFRegionOwners(
    std::string_view name) const {
    std::vector<NoFRegionOwner> result;
    for (const auto& mounted : catalog_.RegionsByName(name)) {
        if (mounted.kind == RegionKind::NOF) {
            result.push_back(NoFRegionOwner{
                .segment_id = mounted.segment.id,
                .client_id = mounted.client_id,
            });
        }
    }
    return result;
}

SegmentPool::ReadAccess::ReadAccess(AccessKey, const SegmentPool& segment_pool)
    : lock_(segment_pool.pool_mutex_),
      segment_pool_(segment_pool),
      catalog_(segment_pool.catalog_),
      drivers_(segment_pool.region_drivers_),
      placement_(segment_pool.placement_index_) {}

const RegionCatalog& SegmentPool::ReadAccess::Catalog() const {
    return catalog_;
}

const PlacementIndex& SegmentPool::ReadAccess::Placement() const {
    return placement_;
}

}  // namespace mooncake
