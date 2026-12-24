#include "segment/pool.h"

#include <limits>
#include <unordered_set>
#include <utility>

#include "master_metric_manager.h"
#include "segment/pool_read_access.h"
#include "segment/pool_write_access.h"

namespace mooncake {
namespace {

void AddAllocatorUsage(
    StorageUsageSnapshot& snapshot,
    const std::shared_ptr<BufferAllocatorBase>& allocator,
    std::unordered_set<const BufferAllocatorBase*>& counted) {
    if (!allocator || !counted.insert(allocator.get()).second) {
        return;
    }
    const size_t used = allocator->size();
    const size_t capacity = allocator->capacity();
    snapshot.used_bytes += used;
    snapshot.capacity_bytes += capacity;

    const std::string segment_name = allocator->getSegmentName();
    if (!segment_name.empty()) {
        auto& region = snapshot.segments[segment_name];
        region.used_bytes += used;
        region.capacity_bytes += capacity;
    }
}

}  // namespace

SegmentPool::SegmentPool(RegionDriverRegistry region_drivers)
    : region_drivers_(std::move(region_drivers)) {
    for (const auto& [kind, driver] : region_drivers_) {
        if (!driver) {
            continue;
        }
        if (auto shared = driver->GetSharedAllocator()) {
            shared->AttachUsageTracker(
                IsMemoryRegionKind(kind)
                    ? MemoryUsageTracker(shared->getStorageLevel())
                    : nof_usage_tracker_);
        }
    }
}

SegmentPool::~SegmentPool() { ReleaseCapacityMetricsLocked(); }

SegmentPool::WriteAccess SegmentPool::AcquireWriteAccess() {
    return WriteAccess(AccessKey{}, *this);
}

SegmentPool::ReadAccess SegmentPool::AcquireReadAccess() const {
    return ReadAccess(AccessKey{}, *this);
}

ScopedPlacementReadAccess SegmentPool::AcquirePlacementAccess() const {
    return ScopedPlacementReadAccess(placement_index_, pool_mutex_);
}

tl::expected<Replica, ErrorCode> SegmentPool::AllocateInSegment(
    std::string_view segment_name, AllocationCandidateKind kind, size_t size,
    ReplicaType replica_type,
    std::span<const std::string> preferred_hca_names) const {
    auto access = AcquirePlacementAccess();
    return ReplicaAllocator<PreferredOnlyPlacementPolicy>(
               PreferredOnlyPlacementPolicy(kind))
        .AllocateFrom(access, size, segment_name, replica_type,
                      preferred_hca_names);
}

StorageUsageSnapshot SegmentPool::GetMemoryUsageSnapshot() const {
    std::shared_lock lock(pool_mutex_);
    StorageUsageSnapshot snapshot;
    std::unordered_set<const BufferAllocatorBase*> counted;

    for (const auto& [kind, driver] : region_drivers_) {
        if (!IsMemoryRegionKind(kind) || !driver) {
            continue;
        }
        AddAllocatorUsage(snapshot, driver->GetSharedAllocator(), counted);
    }

    for (const auto& mounted : catalog_.Regions()) {
        if (!IsMemoryRegionKind(mounted.kind) ||
            mounted.status == SegmentStatus::UNMOUNTING) {
            continue;
        }
        const auto* resource = GetResource(mounted);
        if (resource) {
            AddAllocatorUsage(snapshot, resource->allocator(), counted);
        }
    }
    return snapshot;
}

uint64_t SegmentPool::AllocatableMemoryBytes() const {
    std::shared_lock lock(pool_mutex_);
    uint64_t capacity = 0;
    for (const auto& mounted : catalog_.Regions()) {
        if (!IsMemoryRegionKind(mounted.kind)) {
            continue;
        }
        if (capacity >
            std::numeric_limits<uint64_t>::max() - mounted.segment.size) {
            return std::numeric_limits<uint64_t>::max();
        }
        capacity += mounted.segment.size;
    }
    return capacity;
}

StorageUsageSnapshot SegmentPool::GetMemoryUsageSnapshot(
    StorageLevel level) const {
    std::shared_lock lock(pool_mutex_);
    StorageUsageSnapshot snapshot;
    std::unordered_set<const BufferAllocatorBase*> counted;
    auto add = [&](const std::shared_ptr<BufferAllocatorBase>& allocator) {
        if (allocator && allocator->getStorageLevel() == level) {
            AddAllocatorUsage(snapshot, allocator, counted);
        }
    };
    for (const auto& [kind, driver] : region_drivers_) {
        if (IsMemoryRegionKind(kind) && driver) {
            add(driver->GetSharedAllocator());
        }
    }
    for (const auto& mounted : catalog_.Regions()) {
        if (!IsMemoryRegionKind(mounted.kind) ||
            mounted.status == SegmentStatus::UNMOUNTING) {
            continue;
        }
        if (const auto* resource = GetResource(mounted)) {
            add(resource->allocator());
        }
    }
    return snapshot;
}

StorageUsageSnapshot SegmentPool::GetNoFUsageSnapshot() const {
    std::shared_lock lock(pool_mutex_);
    StorageUsageSnapshot snapshot;
    std::unordered_set<const BufferAllocatorBase*> counted;
    for (const auto& mounted : catalog_.Regions()) {
        if (mounted.kind != RegionKind::NOF ||
            mounted.status == SegmentStatus::UNMOUNTING) {
            continue;
        }
        const auto* resource = GetResource(mounted);
        if (resource) {
            AddAllocatorUsage(snapshot, resource->allocator(), counted);
        }
    }
    return snapshot;
}

RegionDriver* SegmentPool::GetDriver(RegionKind kind) {
    return const_cast<RegionDriver*>(std::as_const(*this).GetDriver(kind));
}

const RegionDriver* SegmentPool::GetDriver(RegionKind kind) const {
    auto it = region_drivers_.find(kind);
    return it == region_drivers_.end() ? nullptr : it->second.get();
}

RegionResource* SegmentPool::GetResource(const MountedRegion& mounted) {
    return const_cast<RegionResource*>(
        std::as_const(*this).GetResource(mounted));
}

const RegionResource* SegmentPool::GetResource(
    const MountedRegion& mounted) const {
    auto* driver = GetDriver(mounted.kind);
    return driver ? driver->GetResource(mounted.segment.id) : nullptr;
}

void SegmentPool::ReleaseCapacityMetrics() noexcept {
    std::unique_lock lock(pool_mutex_);
    ReleaseCapacityMetricsLocked();
}

void SegmentPool::ReleaseCapacityMetricsLocked() noexcept {
    std::unordered_set<std::string> mem_segment_names;
    std::unordered_set<std::string> nof_segment_names;
    auto& metrics = MasterMetricManager::instance();
    for (const auto& id : capacity_accounted_region_ids_) {
        const auto* mounted = catalog_.Find(id);
        if (mounted == nullptr) {
            continue;
        }
        if (mounted->kind == RegionKind::NOF) {
            metrics.dec_total_nof_capacity(mounted->segment.name,
                                           mounted->segment.size);
            nof_segment_names.insert(mounted->segment.name);
        } else if (mounted->kind == RegionKind::HOST_MEMORY) {
            metrics.dec_total_mem_capacity(mounted->segment.name,
                                           mounted->segment.size);
            metrics.dec_total_dram_capacity(mounted->segment.name,
                                            mounted->segment.size);
            mem_segment_names.insert(mounted->segment.name);
        }
    }
    for (const auto& name : mem_segment_names) {
        metrics.remove_segment_metrics(name);
    }
    for (const auto& name : nof_segment_names) {
        metrics.remove_nof_segment_metrics(name);
    }
    capacity_accounted_region_ids_.clear();
}

bool SegmentPool::ExistsMemorySegmentNameLocked(std::string_view name) const {
    if (retained_unmounted_names_.contains(name)) {
        return true;
    }
    for (const auto& mounted : catalog_.RegionsByName(name)) {
        if (IsMemoryRegionKind(mounted.kind)) {
            return true;
        }
    }
    return false;
}

bool SegmentPool::IsMemorySegmentAllocatableLocked(
    std::string_view name) const {
    for (auto kind :
         {AllocationCandidateKind::NATIVE, AllocationCandidateKind::CXL}) {
        if (const auto* entry = placement_index_.Find(name, kind)) {
            if (std::any_of(entry->candidates.begin(), entry->candidates.end(),
                            [](const AllocationCandidate* candidate) {
                                return candidate->IsServing();
                            })) {
                return true;
            }
        }
    }
    return false;
}

bool SegmentPool::HasAllocatedMemoryLocked(std::string_view name) const {
    for (const auto& mounted : catalog_.RegionsByName(name)) {
        if (!IsMemoryRegionKind(mounted.kind)) {
            continue;
        }
        const auto* resource = GetResource(mounted);
        if (resource && resource->allocator() &&
            resource->allocator()->size() != 0) {
            return true;
        }
    }
    return false;
}

}  // namespace mooncake
