#include "segment/view.h"

#include <utility>

namespace mooncake {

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
            !access.CanCopyWithinFabric(source, name))
            return;
        StorageUsage usage;
        if (access.QueryMemorySegmentUsage(
                name, usage.used_bytes, usage.capacity_bytes) == ErrorCode::OK)
            result.push_back({name, usage});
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
        StorageUsage usage;
        (void)access.QueryMemorySegmentUsage(name, usage.used_bytes,
                                             usage.capacity_bytes);
        result.push_back(
            {region.segment, region.client_id,
             preferred ? preferred->status : SegmentStatus::UNDEFINED, usage,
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
    StorageUsage usage;
    auto err = pool_.AcquireReadAccess().QueryMemorySegmentUsage(
        name, usage.used_bytes, usage.capacity_bytes);
    if (err != ErrorCode::OK) return tl::make_unexpected(err);
    return usage;
}

bool SegmentView::HasAllocatedMemory(std::string_view name) const {
    return pool_.AcquireReadAccess().HasAllocatedMemory(name);
}

bool SegmentView::HasMemoryEndpoint(std::string_view endpoint) const {
    return pool_.AcquireReadAccess().HasSegmentByEndpoint(endpoint);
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
    return pool_.AcquireReadAccess().CanCopyWithinFabric(source, target);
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
