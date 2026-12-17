#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "segment/pool_read_access.h"

namespace mooncake {

// Borrows the pool, never its lock. Each query takes one read guard and
// returns owned values so callers can schedule work after releasing it.
class SegmentView final {
   public:
    explicit SegmentView(const SegmentPool& pool) : pool_(pool) {}

    std::vector<Segment> ClientSegments(const UUID& client) const;
    std::optional<MountedRegion> LookupRegion(const UUID& id) const;
    std::vector<std::string> ActiveMemorySegments() const;
    struct DrainCandidate {
        std::string name;
        StorageUsage usage;
    };
    std::vector<DrainCandidate> SnapshotDrainCandidates(
        std::string_view source, std::span<const std::string> targets) const;
    std::vector<MemorySegmentSnapshot> MemorySegments() const;
    std::optional<SegmentStatus> MemoryStatus(std::string_view name) const;
    tl::expected<StorageUsage, ErrorCode> MemoryUsage(
        std::string_view name) const;
    std::optional<UUID> MemoryOwner(std::string_view name) const;
    bool HasAllocatedMemory(std::string_view name) const;
    bool HasMemoryEndpoint(std::string_view endpoint) const;
    bool IsFabricEligible(std::span<const Replica> replicas,
                          std::string_view domain) const;
    bool CanCopyWithinFabric(std::string_view source,
                             std::string_view target) const;
    auto NoFRegions() const {
        return pool_.AcquireReadAccess().SnapshotNoFRegions();
    }
    auto NoFOwners(std::string_view name) const {
        return pool_.AcquireReadAccess().GetNoFRegionOwners(name);
    }
    tl::expected<void, ErrorCode> ValidateTargets(
        std::span<const std::string> targets,
        ErrorCode missing = ErrorCode::SEGMENT_NOT_FOUND) const;
    bool CanSubmitTransfer(std::string_view source, const UUID& owner,
                           std::span<const std::string> targets) const;

   private:
    const SegmentPool& pool_;
};

}  // namespace mooncake
