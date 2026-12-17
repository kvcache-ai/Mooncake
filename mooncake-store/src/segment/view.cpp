#include "segment/view.h"

#include "segment/pool_read_access.h"
#include "replica.h"

namespace mooncake {
namespace {

StorageUsage UsageByName(const SegmentPool::ReadAccess& access,
                         std::string_view name) {
    StorageUsage result{};
    for (auto kind :
         {AllocationCandidateKind::NATIVE, AllocationCandidateKind::CXL}) {
        size_t used = 0, capacity = 0;
        if (access.QueryAllocationCandidates(name, kind, used, capacity) ==
            ErrorCode::OK) {
            result.used_bytes += used;
            result.capacity_bytes += capacity;
        }
    }
    return result;
}

bool CanCopy(const RegionCatalog& catalog, std::string_view source,
             std::string_view target) {
    const auto* src = catalog.FindPreferredByName(source, RegionMedia::MEMORY);
    const auto* dst = catalog.FindPreferredByName(target, RegionMedia::MEMORY);
    return src && dst && CanCopyWithinFabric(src->segment, dst->segment);
}

}  // namespace

std::vector<Segment> SegmentView::ClientSegments(const UUID& client) const {
    std::vector<Segment> result;
    auto access = pool_.AcquireReadAccess();
    for (const auto& region : access.Catalog().ClientRegions(client))
        if (IsMemoryRegionKind(region.kind)) result.push_back(region.segment);
    return result;
}

std::optional<MountedRegion> SegmentView::LookupRegion(const UUID& id) const {
    auto access = pool_.AcquireReadAccess();
    if (auto* mounted = access.Catalog().Find(id)) return *mounted;
    return std::nullopt;
}

std::vector<std::string> SegmentView::ActiveMemorySegments() const {
    std::vector<std::string> result;
    auto access = pool_.AcquireReadAccess();
    for (const auto& region : access.Catalog().Regions()) {
        if (IsMemoryRegionKind(region.kind) &&
            region.status == SegmentStatus::OK)
            result.push_back(region.segment.name);
    }
    return result;
}

std::vector<SegmentView::DrainCandidate> SegmentView::SnapshotDrainCandidates(
    std::string_view source, std::span<const std::string> targets) const {
    std::vector<DrainCandidate> result;
    auto access = pool_.AcquireReadAccess();
    const auto collect = [&](const std::string& name) {
        if (!access.IsMemorySegmentAllocatable(name) ||
            !CanCopy(access.Catalog(), source, name))
            return;
        const auto usage = UsageByName(access, name);
        if (usage.capacity_bytes != 0) result.push_back({name, usage});
    };
    if (targets.empty()) {
        for (const auto& region : access.Catalog().Regions())
            if (IsMemoryRegionKind(region.kind) &&
                region.status == SegmentStatus::OK)
                collect(region.segment.name);
    } else {
        result.reserve(targets.size());
        for (const auto& target : targets) collect(target);
    }
    return result;
}

std::vector<MemorySegmentSnapshot> SegmentView::MemorySegments() const {
    std::vector<MemorySegmentSnapshot> result;
    auto access = pool_.AcquireReadAccess();
    for (const auto& region : access.Catalog().Regions()) {
        if (!IsMemoryRegionKind(region.kind)) continue;
        const auto& name = region.segment.name;
        const auto* preferred =
            access.Catalog().FindPreferredByName(name, RegionMedia::MEMORY);
        result.push_back(
            {region.segment, region.client_id,
             preferred ? preferred->status : SegmentStatus::UNDEFINED,
             UsageByName(access, name),
             access.IsMemorySegmentAllocatable(name)});
    }
    return result;
}

std::optional<UUID> SegmentView::MemoryOwner(std::string_view name) const {
    return pool_.AcquireReadAccess().Catalog().FindOwnerClientId(
        name, RegionMedia::MEMORY);
}

std::optional<SegmentStatus> SegmentView::MemoryStatus(
    std::string_view name) const {
    auto access = pool_.AcquireReadAccess();
    auto* region =
        access.Catalog().FindPreferredByName(name, RegionMedia::MEMORY);
    if (region) return region->status;
    return std::nullopt;
}

tl::expected<StorageUsage, ErrorCode> SegmentView::MemoryUsage(
    std::string_view name) const {
    auto usage = UsageByName(pool_.AcquireReadAccess(), name);
    if (!usage.capacity_bytes)
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    return usage;
}

bool SegmentView::HasAllocatedMemory(std::string_view name) const {
    return pool_.AcquireReadAccess().HasAllocatedMemory(name);
}

bool SegmentView::HasMemoryEndpoint(std::string_view endpoint) const {
    return pool_.AcquireReadAccess().Catalog().FindByEndpoint(
               endpoint, RegionMedia::MEMORY) != nullptr;
}

bool SegmentView::IsFabricEligible(std::span<const Replica> replicas,
                                   std::string_view domain) const {
    auto access = pool_.AcquireReadAccess();
    for (const auto& replica : replicas) {
        if (!replica.is_completed() || !replica.is_memory_replica()) continue;
        for (const auto& name : replica.get_segment_names())
            if (name && !access.IsFabricEligible(*name, domain)) return false;
    }
    return true;
}

bool SegmentView::CanCopyWithinFabric(std::string_view source,
                                      std::string_view target) const {
    return CanCopy(pool_.AcquireReadAccess().Catalog(), source, target);
}

std::vector<MountedNoFSegmentSnapshot> SegmentView::NoFRegions() const {
    std::vector<MountedNoFSegmentSnapshot> snapshots;
    auto access = pool_.AcquireReadAccess();
    for (const auto& mounted : access.Catalog().Regions()) {
        if (mounted.kind != RegionKind::NOF) {
            continue;
        }
        snapshots.push_back(MountedNoFSegmentSnapshot{
            .segment_id = mounted.segment.id,
            .client_id = mounted.client_id,
            .segment = ToNoFSegment(mounted.segment),
            .status = mounted.status,
            .generation = mounted.generation,
        });
    }
    return snapshots;
}

std::vector<NoFRegionOwner> SegmentView::NoFOwners(
    std::string_view name) const {
    std::vector<NoFRegionOwner> result;
    auto access = pool_.AcquireReadAccess();
    for (const auto& mounted : access.Catalog().RegionsByName(name)) {
        if (mounted.kind == RegionKind::NOF) {
            result.push_back(NoFRegionOwner{
                .segment_id = mounted.segment.id,
                .client_id = mounted.client_id,
            });
        }
    }
    return result;
}

tl::expected<void, ErrorCode> SegmentView::ValidateTargets(
    std::span<const std::string> targets, ErrorCode missing) const {
    auto access = pool_.AcquireReadAccess();
    for (const auto& target : targets) {
        if (!access.ExistsMemorySegmentName(target))
            return tl::make_unexpected(missing);
        if (!access.IsMemorySegmentAllocatable(target))
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return {};
}

bool SegmentView::CanSubmitTransfer(
    std::string_view source, const UUID& owner,
    std::span<const std::string> targets) const {
    auto access = pool_.AcquireReadAccess();
    if (access.Catalog().FindOwnerClientId(source, RegionMedia::MEMORY) !=
        owner)
        return false;
    for (const auto& target : targets)
        if (!access.IsMemorySegmentAllocatable(target)) return false;
    return true;
}

}  // namespace mooncake
