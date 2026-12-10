#include "segment/pool_write_access.h"

#include <algorithm>
#include <utility>
#include <vector>

#include "master_metric_manager.h"
#include "segment/pool.h"

namespace mooncake {

SegmentPool::WriteAccess::WriteAccess(AccessKey, SegmentPool& segment_pool)
    : segment_pool_(segment_pool),
      lock_(segment_pool.pool_mutex_),
      catalog_(segment_pool.catalog_) {}

tl::expected<RegionUnmountTxn, ErrorCode>
SegmentPool::WriteAccess::PrepareUnmount(const UUID& segment_id,
                                         const UUID& client_id,
                                         RegionMedia expected_media) {
    auto mounted = catalog_.Find(segment_id);
    if (mounted == nullptr ||
        !MatchesRegionMedia(mounted->kind, expected_media)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (mounted->client_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (mounted->status == SegmentStatus::UNMOUNTING) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    RegionResource* resource = segment_pool_.GetResource(*mounted);
    if (!resource) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return RegionUnmountTxn(TransactionKey{}, *this, *mounted, *resource);
}

tl::expected<RegionUnmountTxn, ErrorCode>
SegmentPool::WriteAccess::PrepareGracefulUnmountCompletion(
    const UUID& segment_id, const UUID& client_id, uint64_t generation,
    RegionMedia expected_media) {
    auto mounted = catalog_.Find(segment_id);
    if (mounted == nullptr ||
        !MatchesRegionMedia(mounted->kind, expected_media)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (mounted->client_id != client_id ||
        mounted->status != SegmentStatus::GRACEFULLY_UNMOUNTING ||
        mounted->generation != generation) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    RegionResource* resource = segment_pool_.GetResource(*mounted);
    if (!resource) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return RegionUnmountTxn(TransactionKey{}, *this, *mounted, *resource);
}

RegionUnmountTxn::RegionUnmountTxn(TransactionKey,
                                   SegmentPool::WriteAccess& access,
                                   const MountedRegion& mounted,
                                   RegionResource& resource)
    : segment_(mounted.segment),
      client_id_(mounted.client_id),
      previous_status_(mounted.status) {
    resource.InvalidateLifetime();
    if (mounted.kind != RegionKind::CXL && resource.allocator()) {
        resource.allocator()->DetachUsageTracker();
    }
    const auto result =
        access.TransitionRegion(mounted, resource, SegmentStatus::UNMOUNTING);
    DCHECK(result == ErrorCode::OK);
    generation_ = mounted.generation;
}

RegionUnmountTxn::RegionUnmountTxn(RegionUnmountTxn&& other) noexcept
    : segment_(std::move(other.segment_)),
      client_id_(other.client_id_),
      previous_status_(other.previous_status_),
      generation_(other.generation_),
      finished_(std::exchange(other.finished_, true)) {}

RegionUnmountTxn& RegionUnmountTxn::operator=(
    RegionUnmountTxn&& other) noexcept {
    if (this != &other) {
        segment_ = std::move(other.segment_);
        client_id_ = other.client_id_;
        previous_status_ = other.previous_status_;
        generation_ = other.generation_;
        finished_ = std::exchange(other.finished_, true);
    }
    return *this;
}

ErrorCode RegionUnmountTxn::Commit(SegmentPool::WriteAccess& access,
                                   bool retain_name_registration) && {
    if (finished_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto result = access.EraseUnmountedRegion(
        segment_.id, client_id_, SegmentStatus::UNMOUNTING, generation_,
        retain_name_registration);
    if (result == ErrorCode::OK || result == ErrorCode::SEGMENT_NOT_FOUND) {
        finished_ = true;
    }
    return result;
}

ErrorCode RegionUnmountTxn::Rollback(SegmentPool::WriteAccess& access) && {
    auto transaction = std::move(*this);
    if (transaction.finished_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    return access.RestoreUnmountedRegion(
        transaction.segment_.id, transaction.client_id_,
        transaction.previous_status_, transaction.generation_);
}

ErrorCode SegmentPool::WriteAccess::RestoreUnmountedRegion(
    const UUID& segment_id, const UUID& client_id,
    SegmentStatus previous_status, uint64_t generation) {
    auto mounted = catalog_.Find(segment_id);
    if (mounted == nullptr) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    if (mounted->client_id != client_id ||
        mounted->status != SegmentStatus::UNMOUNTING ||
        mounted->generation != generation) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    RegionResource* resource = segment_pool_.GetResource(*mounted);
    RegionDriver* driver = segment_pool_.GetDriver(mounted->kind);
    if (!resource || !driver) {
        LOG(ERROR) << "Unmount rollback missing resource or driver: segment="
                   << mounted->segment.name << ", id=" << segment_id
                   << ", kind=" << static_cast<int>(mounted->kind)
                   << ", resource_present=" << (resource != nullptr)
                   << ", driver_present=" << (driver != nullptr);
        return ErrorCode::INTERNAL_ERROR;
    }
    resource->ReArmLifetime(mounted->owner_session);
    if (mounted->kind != RegionKind::CXL && resource->allocator()) {
        resource->allocator()->AttachUsageTracker(
            IsMemoryRegionKind(mounted->kind)
                ? segment_pool_.memory_usage_tracker_
                : segment_pool_.nof_usage_tracker_);
    }
    return TransitionRegion(*mounted, *resource, previous_status);
}

tl::expected<RegionGracefulUnmountTxn, ErrorCode>
SegmentPool::WriteAccess::PrepareGracefulUnmount(const UUID& segment_id,
                                                 const UUID& client_id,
                                                 RegionMedia expected_media) {
    auto mounted = catalog_.Find(segment_id);
    if (mounted == nullptr ||
        !MatchesRegionMedia(mounted->kind, expected_media)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (mounted->client_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (mounted->status != SegmentStatus::OK &&
        mounted->status != SegmentStatus::DRAINING &&
        mounted->status != SegmentStatus::GRACEFULLY_UNMOUNTING) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    RegionResource* resource = segment_pool_.GetResource(*mounted);
    if (!resource) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return RegionGracefulUnmountTxn(TransactionKey{}, *this, *mounted,
                                    *resource);
}

RegionGracefulUnmountTxn::RegionGracefulUnmountTxn(
    TransactionKey, SegmentPool::WriteAccess& access,
    const MountedRegion& mounted, RegionResource& resource)
    : segment_id_(mounted.segment.id), client_id_(mounted.client_id) {
    const auto result = access.TransitionRegion(
        mounted, resource, SegmentStatus::GRACEFULLY_UNMOUNTING);
    DCHECK(result == ErrorCode::OK);
    generation_ = mounted.generation;
}

RegionGracefulUnmountTxn::RegionGracefulUnmountTxn(
    RegionGracefulUnmountTxn&& other) noexcept
    : segment_id_(other.segment_id_),
      client_id_(other.client_id_),
      generation_(other.generation_),
      finished_(std::exchange(other.finished_, true)) {}

ErrorCode RegionGracefulUnmountTxn::Finalize(
    SegmentPool::WriteAccess& access) && {
    auto transaction = std::move(*this);
    if (transaction.finished_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    return access.EraseUnmountedRegion(
        transaction.segment_id_, transaction.client_id_,
        SegmentStatus::GRACEFULLY_UNMOUNTING, transaction.generation_, false);
}

ErrorCode SegmentPool::WriteAccess::EraseUnmountedRegion(
    const UUID& segment_id, const UUID& client_id,
    SegmentStatus expected_status, uint64_t generation,
    bool retain_name_registration) {
    auto mounted = catalog_.Find(segment_id);
    if (mounted == nullptr) {
        return ErrorCode::SEGMENT_NOT_FOUND;
    }
    if (mounted->client_id != client_id) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (mounted->status != expected_status ||
        mounted->generation != generation) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const MountedRegion record = *mounted;
    RegionDriver* driver = segment_pool_.GetDriver(record.kind);
    if (!driver || !driver->GetResource(segment_id)) {
        return ErrorCode::INTERNAL_ERROR;
    }
    // Resource existence was validated above. Erase is the commit point; all
    // remaining catalog/index operations are non-failing.
    const bool erased = driver->Erase(segment_id);
    DCHECK(erased);

    const bool capacity_accounted =
        segment_pool_.capacity_accounted_region_ids_.erase(segment_id) != 0;
    const bool removed = catalog_.Erase(segment_id);
    DCHECK(removed);
    if (record.kind == RegionKind::NOF) {
        segment_pool_.nof_region_count_.fetch_sub(1, std::memory_order_release);
    }
    if (retain_name_registration && IsMemoryRegionKind(record.kind)) {
        segment_pool_.retained_unmounted_names_[record.segment.name].insert(
            segment_id);
    }
    if (capacity_accounted) {
        auto& metrics = MasterMetricManager::instance();
        if (record.kind == RegionKind::NOF) {
            metrics.dec_total_nof_capacity(record.segment.name,
                                           record.segment.size);
            if (catalog_.FindPreferredByName(record.segment.name,
                                             RegionMedia::NOF) == nullptr) {
                metrics.remove_nof_segment_metrics(record.segment.name);
            }
        } else if (record.kind == RegionKind::HOST_MEMORY) {
            metrics.dec_total_mem_capacity(record.segment.name,
                                           record.segment.size);
            if (catalog_.FindPreferredByName(record.segment.name,
                                             RegionMedia::MEMORY) == nullptr) {
                metrics.remove_segment_metrics(record.segment.name);
            }
        }
    }
    return ErrorCode::OK;
}

void SegmentPool::WriteAccess::ReleaseUnmountedSegmentName(
    const UUID& segment_id, std::string_view segment_name) {
    auto it = segment_pool_.retained_unmounted_names_.find(segment_name);
    if (it == segment_pool_.retained_unmounted_names_.end()) {
        return;
    }
    it->second.erase(segment_id);
    if (it->second.empty()) {
        segment_pool_.retained_unmounted_names_.erase(it);
    }
}

void SegmentPool::WriteAccess::BindClientSession(
    const ClientSessionSharedPtr& owner_session) {
    CHECK(owner_session);
    std::vector<UUID> region_ids;
    for (const auto& mounted :
         catalog_.ClientRegions(owner_session->ClientId())) {
        if (IsMemoryRegionKind(mounted.kind) &&
            mounted.owner_session != owner_session) {
            region_ids.push_back(mounted.segment.id);
        }
    }
    for (const auto& id : region_ids) {
        const auto* mounted = catalog_.Find(id);
        if (!mounted) {
            continue;
        }
        if (auto* resource = segment_pool_.GetResource(*mounted)) {
            resource->ReplaceClientSession(owner_session);
        }
        (void)catalog_.SetOwnerSession(id, owner_session);
    }
}

void SegmentPool::WriteAccess::BindBufferToSegment(const UUID& segment_id,
                                                   AllocatedBuffer& buffer) {
    const auto* mounted = catalog_.Find(segment_id);
    CHECK(mounted != nullptr);
    auto* resource = segment_pool_.GetResource(*mounted);
    CHECK(resource != nullptr && resource->candidate != nullptr);
    resource->candidate->BindBuffer(buffer);
}

const RegionCatalog& SegmentPool::WriteAccess::Catalog() const {
    return catalog_;
}

std::shared_ptr<BufferAllocatorBase> SegmentPool::WriteAccess::GetAllocator(
    const UUID& region_id) const {
    const auto* mounted = catalog_.Find(region_id);
    if (!mounted) {
        return nullptr;
    }
    const auto* resource = segment_pool_.GetResource(*mounted);
    return resource ? resource->allocator() : nullptr;
}

bool SegmentPool::WriteAccess::ExistsMemorySegmentName(
    std::string_view name) const {
    return segment_pool_.ExistsMemorySegmentNameLocked(name);
}

bool SegmentPool::WriteAccess::IsMemorySegmentAllocatable(
    std::string_view name) const {
    return segment_pool_.IsMemorySegmentAllocatableLocked(name);
}

bool SegmentPool::WriteAccess::HasAllocatedMemory(std::string_view name) const {
    return segment_pool_.HasAllocatedMemoryLocked(name);
}

ErrorCode SegmentPool::WriteAccess::SetSegmentStatusByName(
    std::string_view segment_name, SegmentStatus status) {
    std::vector<UUID> region_ids;
    bool has_memory_region = false;
    for (const auto& mounted : catalog_.RegionsByName(segment_name)) {
        if (IsMemoryRegionKind(mounted.kind)) {
            has_memory_region = true;
            if (mounted.status != SegmentStatus::GRACEFULLY_UNMOUNTING) {
                region_ids.push_back(mounted.segment.id);
            }
        }
    }
    if (region_ids.empty()) {
        return has_memory_region ? ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS
                                 : ErrorCode::SEGMENT_NOT_FOUND;
    }
    for (const auto& id : region_ids) {
        auto mounted = catalog_.Find(id);
        if (mounted == nullptr || !segment_pool_.GetDriver(mounted->kind) ||
            !segment_pool_.GetResource(*mounted)) {
            return ErrorCode::INTERNAL_ERROR;
        }
        if (mounted->status == SegmentStatus::UNMOUNTING) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
    }

    for (const auto& id : region_ids) {
        const auto& mounted = *catalog_.Find(id);
        auto& resource = *segment_pool_.GetResource(mounted);
        const auto result = TransitionRegion(mounted, resource, status);
        if (result != ErrorCode::OK) return result;
    }
    return ErrorCode::OK;
}

bool SegmentPool::WriteAccess::IsDrainSourceFenced(
    std::string_view segment_name) const {
    return segment_pool_.fenced_drain_sources_.contains(segment_name);
}

void SegmentPool::WriteAccess::FenceDrainSource(std::string_view segment_name) {
    segment_pool_.fenced_drain_sources_.emplace(segment_name);
    SetDrainSourceStatus(segment_name, SegmentStatus::DRAINING);
}

void SegmentPool::WriteAccess::ReleaseDrainSourceFence(
    std::string_view segment_name) {
    auto it = segment_pool_.fenced_drain_sources_.find(segment_name);
    if (it != segment_pool_.fenced_drain_sources_.end()) {
        segment_pool_.fenced_drain_sources_.erase(it);
    }
}

void SegmentPool::WriteAccess::SetDrainSourceStatus(
    std::string_view segment_name, SegmentStatus status) {
    std::vector<UUID> region_ids;
    for (const auto& mounted : catalog_.RegionsByName(segment_name)) {
        if (IsMemoryRegionKind(mounted.kind)) {
            region_ids.push_back(mounted.segment.id);
        }
    }
    for (const auto& id : region_ids) {
        const auto* mounted = catalog_.Find(id);
        if (!mounted || mounted->status == SegmentStatus::UNMOUNTING ||
            mounted->status == SegmentStatus::GRACEFULLY_UNMOUNTING ||
            (status == SegmentStatus::DRAINING &&
             mounted->status == SegmentStatus::DRAINED)) {
            continue;
        }
        if (auto* resource = segment_pool_.GetResource(*mounted)) {
            (void)TransitionRegion(*mounted, *resource, status);
        }
    }
}

ErrorCode SegmentPool::WriteAccess::TransitionRegion(
    const MountedRegion& mounted, RegionResource& resource,
    SegmentStatus status) {
    auto& driver = *segment_pool_.GetDriver(mounted.kind);
    if (status == SegmentStatus::OK) {
        if (!resource.active && !driver.Reactivate(mounted.segment.id)) {
            LOG(ERROR) << "Failed to reactivate region: segment="
                       << mounted.segment.name << ", id=" << mounted.segment.id;
            return ErrorCode::INTERNAL_ERROR;
        }
        (void)segment_pool_.placement_index_.AddCandidate(
            mounted.segment.name, *resource.candidate, mounted.segment.host_id,
            PlacementFabricMetadata{mounted.segment.protocol == "mnnvl",
                                    mounted.segment.physical_placement});
    } else {
        (void)segment_pool_.placement_index_.RemoveCandidate(
            mounted.segment.name, *resource.candidate, mounted.segment.host_id);
        if (resource.active) {
            const bool deactivated = driver.Deactivate(mounted.segment.id);
            DCHECK(deactivated);
        }
    }
    const bool updated = catalog_.SetStatus(mounted.segment.id, status);
    DCHECK(updated);
    return ErrorCode::OK;
}

void SegmentPool::WriteAccess::Clear() noexcept {
    for (const auto& mounted : catalog_.Regions()) {
        if (auto* driver = segment_pool_.GetDriver(mounted.kind)) {
            (void)driver->Erase(mounted.segment.id);
        }
    }
    segment_pool_.ReleaseCapacityMetricsLocked();
    segment_pool_.placement_index_.Clear();
    catalog_.Clear();
    segment_pool_.fenced_drain_sources_.clear();
    segment_pool_.retained_unmounted_names_.clear();
    segment_pool_.nof_region_count_.store(0, std::memory_order_release);
}

}  // namespace mooncake
