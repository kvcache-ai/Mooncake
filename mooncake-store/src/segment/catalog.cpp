#include "segment/catalog.h"

#include <algorithm>
#include <limits>

namespace mooncake {

const MountedRegion* RegionCatalog::Find(const UUID& segment_id) const {
    auto it = records_.find(segment_id);
    return it == records_.end() ? nullptr : &*it;
}

ErrorCode RegionCatalog::Register(const MountedRegion& mounted) {
    if (Find(mounted.segment.id)) return ErrorCode::SEGMENT_ALREADY_EXISTS;
    auto record = mounted;
    record.generation = ++next_generation_;
    records_.insert(std::move(record));
    return ErrorCode::OK;
}

bool RegionCatalog::Erase(const UUID& segment_id) {
    return records_.erase(segment_id) != 0;
}

bool RegionCatalog::SetStatus(const UUID& segment_id, SegmentStatus status) {
    auto it = records_.find(segment_id);
    if (it == records_.end()) return false;
    if (it->status == status) return true;
    return records_.modify(it, [this, status](MountedRegion& r) noexcept {
        r.status = status;
        r.generation = ++next_generation_;
    });
}

bool RegionCatalog::SetLocality(
    const UUID& segment_id, const std::optional<SegmentLocality>& locality) {
    auto it = records_.find(segment_id);
    if (it == records_.end()) return false;
    return records_.modify(
        it, [&locality](MountedRegion& r) { r.segment.locality = locality; });
}

bool RegionCatalog::SetOwnerSession(const UUID& segment_id,
                                    ClientSessionSharedPtr session) {
    auto it = records_.find(segment_id);
    if (it == records_.end()) return false;
    return records_.modify(it, [&session](MountedRegion& r) noexcept {
        r.owner_session = std::move(session);
    });
}

uint64_t RegionCatalog::AllocateMountGeneration() {
    const uint64_t generation = next_mount_generation_;
    if (next_mount_generation_ < std::numeric_limits<uint64_t>::max()) {
        ++next_mount_generation_;
    }
    return generation == 0 ? 1 : generation;
}

void RegionCatalog::AdvanceMinMountGeneration(uint64_t min_next) {
    next_mount_generation_ = std::max(next_mount_generation_, min_next);
    if (next_mount_generation_ == 0) {
        next_mount_generation_ = 1;
    }
}

void RegionCatalog::Clear() { records_.clear(); }

const MountedRegion* RegionCatalog::FindPreferredByName(
    std::string_view name, RegionMedia media) const {
    const MountedRegion* best = nullptr;
    int best_rank = 0;
    for (const auto& mounted : RegionsByName(name)) {
        if (!MatchesRegionMedia(mounted.kind, media)) {
            continue;
        }
        if (mounted.status == SegmentStatus::OK) {
            return &mounted;
        }
        const int rank = SegmentStatusAvailabilityRank(mounted.status);
        if (!best || rank < best_rank) {
            best = &mounted;
            best_rank = rank;
        }
    }
    return best;
}

std::optional<UUID> RegionCatalog::FindOwnerClientId(std::string_view name,
                                                     RegionMedia media) const {
    const auto* mounted = FindPreferredByName(name, media);
    return mounted ? std::optional<UUID>(mounted->client_id) : std::nullopt;
}

const MountedRegion* RegionCatalog::FindByEndpoint(std::string_view endpoint,
                                                   RegionMedia media) const {
    const MountedRegion* best = nullptr;
    int best_rank = 0;
    for (const auto& mounted : records_) {
        if (!MatchesRegionMedia(mounted.kind, media) ||
            mounted.segment.te_endpoint != endpoint) {
            continue;
        }
        if (mounted.status == SegmentStatus::OK) {
            return &mounted;
        }
        const int rank = SegmentStatusAvailabilityRank(mounted.status);
        if (!best || rank < best_rank) {
            best = &mounted;
            best_rank = rank;
        }
    }
    return best;
}

}  // namespace mooncake
