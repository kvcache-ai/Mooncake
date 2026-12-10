#include "segment/pool_write_access.h"

#include <algorithm>

#include "master_metric_manager.h"
#include "segment/pool.h"

namespace mooncake {
namespace {

RegionKind ClassifyRegion(const Segment& segment) {
    if (segment.protocol == "cxl") {
        return RegionKind::CXL;
    }
    if (segment.protocol == "nvmeof") {
        return RegionKind::NOF;
    }
    return RegionKind::HOST_MEMORY;
}

RegionResourceSpec MakeResourceSpec(
    const Segment& segment, ClientSessionSharedPtr owner_session = nullptr) {
    return RegionResourceSpec{segment.id,
                              segment.name,
                              segment.base,
                              segment.size,
                              segment.te_endpoint,
                              segment.protocol,
                              std::move(owner_session)};
}

bool LocalityConflict(const std::optional<SegmentLocality>& existing,
                      const std::optional<SegmentLocality>& incoming) {
    return existing && incoming && *existing != *incoming;
}

bool PhysicalPlacementConflict(
    const std::optional<PhysicalPlacement>& existing,
    const std::optional<PhysicalPlacement>& incoming) {
    return bool(existing) != bool(incoming) ||
           (existing && *existing != *incoming);
}

bool MatchesMountedSegmentIdentity(const Segment& existing,
                                   const Segment& incoming) {
    return existing.id == incoming.id && existing.name == incoming.name &&
           existing.base == incoming.base && existing.size == incoming.size &&
           existing.te_endpoint == incoming.te_endpoint &&
           existing.protocol == incoming.protocol &&
           existing.host_id == incoming.host_id &&
           !PhysicalPlacementConflict(existing.physical_placement,
                                      incoming.physical_placement) &&
           !LocalityConflict(existing.locality, incoming.locality);
}

ErrorCode LogAndFilterRemountError(const std::string& segment_name,
                                   ErrorCode err) {
    if (err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
        err == ErrorCode::INTERNAL_ERROR) {
        LOG(ERROR) << "segment_name=" << segment_name
                   << ", error=fail_to_remount_segment";
        return err;
    }
    if (err == ErrorCode::INVALID_PARAMS) {
        LOG(WARNING) << "segment_name=" << segment_name
                     << ", warn=invalid_params";
    } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
        LOG(WARNING) << "segment_name=" << segment_name
                     << ", warn=segment_already_exists";
    } else if (err != ErrorCode::OK) {
        LOG(ERROR) << "segment_name=" << segment_name
                   << ", error=unexpected_error (" << err << ")";
    }
    return ErrorCode::OK;
}

}  // namespace

ErrorCode SegmentPool::WriteAccess::ValidateNewMemorySegment(
    const Segment& segment) const {
    if (segment_pool_.retained_unmounted_names_.contains(segment.name)) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (segment_pool_.fenced_drain_sources_.contains(segment.name)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    for (const auto& mounted : catalog_.RegionsByName(segment.name)) {
        if (!IsMemoryRegionKind(mounted.kind)) {
            continue;
        }
        if (mounted.status == SegmentStatus::UNMOUNTING ||
            mounted.status == SegmentStatus::DRAINING ||
            mounted.status == SegmentStatus::DRAINED) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (mounted.segment.protocol != segment.protocol ||
            PhysicalPlacementConflict(mounted.segment.physical_placement,
                                      segment.physical_placement)) {
            return ErrorCode::INVALID_PARAMS;
        }
    }
    return ErrorCode::OK;
}

ErrorCode SegmentPool::WriteAccess::ValidateExistingMemorySegment(
    const MountedRegion& existing, const Segment& incoming,
    const UUID& client_id, RegionKind kind, bool allow_non_ok_status) const {
    if (!IsMemoryRegionKind(existing.kind)) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (existing.status == SegmentStatus::UNMOUNTING ||
        (!allow_non_ok_status && existing.status != SegmentStatus::OK)) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (existing.client_id != client_id || existing.kind != kind ||
        !MatchesMountedSegmentIdentity(existing.segment, incoming)) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

void SegmentPool::WriteAccess::EnrichLocalityIfMissing(
    const MountedRegion& existing, const Segment& incoming) {
    if (!existing.segment.locality && incoming.locality) {
        (void)catalog_.SetLocality(existing.segment.id, incoming.locality);
        if (auto* resource = segment_pool_.GetResource(existing);
            resource && resource->allocator()) {
            resource->allocator()->SetLocality(incoming.locality);
        }
    }
}

tl::expected<RegionMountTxn, ErrorCode> SegmentPool::WriteAccess::PrepareMount(
    const Segment& segment, ClientSessionSharedPtr owner_session) {
    return PrepareWithLiveAllocations(segment, std::move(owner_session), {}, 0);
}

tl::expected<RegionMountTxn, ErrorCode>
SegmentPool::WriteAccess::PrepareRestore(
    const Segment& segment, ClientSessionSharedPtr owner_session,
    std::span<const AllocatedBuffer::Descriptor> descriptors) {
    if (std::any_of(descriptors.begin(), descriptors.end(),
                    [](const auto& descriptor) {
                        return descriptor.protocol_ == "cxl";
                    })) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    auto live_allocations =
        BuildRegionLiveAllocations(MakeResourceSpec(segment), descriptors);
    if (!live_allocations) {
        return tl::make_unexpected(live_allocations.error());
    }
    uint64_t requested_bytes = 0;
    for (const auto& allocation : *live_allocations) {
        requested_bytes += allocation.requested_size;
    }
    return PrepareWithLiveAllocations(segment, std::move(owner_session),
                                      *live_allocations, requested_bytes);
}

tl::expected<RegionMountTxn, ErrorCode>
SegmentPool::WriteAccess::PrepareWithLiveAllocations(
    const Segment& segment, ClientSessionSharedPtr owner_session,
    const std::vector<LiveAllocation>& live_allocations,
    uint64_t imported_requested_bytes) {
    if (!owner_session) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (segment.locality && segment.locality->numa_node < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (segment.protocol == "mnnvl" &&
        (!segment.physical_placement || !segment.physical_placement->Valid())) {
        LOG(ERROR)
            << "MNNVL mount requires physical identity and fabric domain";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const RegionKind kind = ClassifyRegion(segment);
    if (!IsMemoryRegionKind(kind)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    RegionDriver* driver = segment_pool_.GetDriver(kind);
    if (!driver) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }

    const UUID client_id = owner_session->ClientId();
    auto existing = catalog_.Find(segment.id);
    const bool existed = existing != nullptr;
    std::weak_ptr<BufferAllocatorBase> previous_allocator;
    Segment effective_segment = segment;
    if (existed) {
        const auto err = ValidateExistingMemorySegment(
            *existing, segment, client_id, kind, /*allow_non_ok_status=*/true);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
        effective_segment = existing->segment;
        if (!effective_segment.locality && segment.locality) {
            effective_segment.locality = segment.locality;
        }
        const auto* existing_resource = segment_pool_.GetResource(*existing);
        if (!existing_resource) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        previous_allocator = existing_resource->allocator();
    } else {
        const auto err = ValidateNewMemorySegment(segment);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }

    auto resource = driver->PrepareOpen(
        MakeResourceSpec(effective_segment, owner_session), live_allocations);
    if (!resource) {
        return tl::make_unexpected(resource.error());
    }
    resource->resource().allocator()->SetLocality(effective_segment.locality);
    MountedRegion mounted{std::move(effective_segment),
                          client_id,
                          existed ? existing->status : SegmentStatus::OK,
                          kind,
                          0,
                          std::move(owner_session)};
    return RegionMountTxn(TransactionKey{}, std::move(mounted), existed, true,
                          std::move(*resource), imported_requested_bytes,
                          std::move(previous_allocator));
}

tl::expected<RegionMountTxn, ErrorCode> SegmentPool::WriteAccess::PrepareAdopt(
    MountedRegion mounted, std::shared_ptr<BufferAllocatorBase> allocator,
    bool account_capacity_metrics) {
    if (mounted.segment.locality && mounted.segment.locality->numa_node < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (mounted.segment.protocol == "mnnvl" &&
        (!mounted.segment.physical_placement ||
         !mounted.segment.physical_placement->Valid())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (mounted.owner_session &&
        mounted.owner_session->ClientId() != mounted.client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    mounted.kind = ClassifyRegion(mounted.segment);
    RegionDriver* driver = segment_pool_.GetDriver(mounted.kind);
    if (!driver) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (catalog_.Find(mounted.segment.id)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_ALREADY_EXISTS);
    }
    if (IsMemoryRegionKind(mounted.kind)) {
        const auto err = ValidateNewMemorySegment(mounted.segment);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }
    auto resource = driver->PrepareAdopt(
        MakeResourceSpec(mounted.segment, mounted.owner_session),
        std::move(allocator));
    if (!resource) {
        return tl::make_unexpected(resource.error());
    }
    resource->resource().allocator()->SetLocality(mounted.segment.locality);
    return RegionMountTxn(TransactionKey{}, std::move(mounted), false,
                          account_capacity_metrics, std::move(*resource));
}

ErrorCode RegionMountTxn::Commit(SegmentPool::WriteAccess& access) noexcept {
    if (committed_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto result =
        access.PublishMount(mounted_, existed_, account_capacity_metrics_,
                            resource_, previous_allocator_);
    if (result == ErrorCode::OK) {
        committed_ = true;
    }
    return result;
}

ErrorCode SegmentPool::WriteAccess::PublishMount(
    const MountedRegion& mounted, bool existed, bool account_capacity_metrics,
    PreparedRegionResource& prepared,
    const std::weak_ptr<BufferAllocatorBase>& previous_allocator) noexcept {
    const auto* current = catalog_.Find(mounted.segment.id);
    std::shared_ptr<BufferAllocatorBase> old_allocator;
    if (existed) {
        if (!current || current->client_id != mounted.client_id ||
            current->kind != mounted.kind ||
            current->status != mounted.status ||
            !MatchesMountedSegmentIdentity(current->segment, mounted.segment)) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        const auto* current_resource = segment_pool_.GetResource(*current);
        old_allocator =
            current_resource ? current_resource->allocator() : nullptr;
        if (!old_allocator || old_allocator != previous_allocator.lock()) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
    } else {
        if (current) {
            return ErrorCode::SEGMENT_ALREADY_EXISTS;
        }
        if (IsMemoryRegionKind(mounted.kind)) {
            const auto err = ValidateNewMemorySegment(mounted.segment);
            if (err != ErrorCode::OK) {
                return err;
            }
        }
    }
    auto& new_resource = prepared.resource();
    if (existed && mounted.status == SegmentStatus::OK) {
        auto& old_resource = *segment_pool_.GetResource(mounted);
        const bool replaced = segment_pool_.placement_index_.ReplaceCandidate(
            mounted.segment.name, *old_resource.candidate,
            *new_resource.candidate, mounted.segment.host_id);
        DCHECK(replaced);
        prepared.Commit();
        (void)catalog_.SetLocality(mounted.segment.id,
                                   mounted.segment.locality);
        (void)catalog_.SetOwnerSession(mounted.segment.id,
                                       mounted.owner_session);
    } else {
        prepared.Commit();
        if (!existed) {
            const auto registered = catalog_.Register(mounted);
            DCHECK(registered == ErrorCode::OK);
            if (mounted.kind == RegionKind::NOF) {
                segment_pool_.nof_region_count_.fetch_add(
                    1, std::memory_order_release);
            }
        } else {
            (void)catalog_.SetLocality(mounted.segment.id,
                                       mounted.segment.locality);
            (void)catalog_.SetOwnerSession(mounted.segment.id,
                                           mounted.owner_session);
        }
        const auto transitioned =
            TransitionRegion(mounted, new_resource, mounted.status);
        DCHECK(transitioned == ErrorCode::OK);
    }

    if (existed && mounted.kind != RegionKind::CXL && old_allocator) {
        old_allocator->DetachUsageTracker();
    }
    new_resource.allocator()->AttachUsageTracker(
        IsMemoryRegionKind(mounted.kind) ? segment_pool_.memory_usage_tracker_
                                         : segment_pool_.nof_usage_tracker_);

    if (account_capacity_metrics &&
        (mounted.kind == RegionKind::HOST_MEMORY ||
         mounted.kind == RegionKind::NOF) &&
        segment_pool_.capacity_accounted_region_ids_.insert(mounted.segment.id)
            .second) {
        if (mounted.kind == RegionKind::NOF) {
            MasterMetricManager::instance().inc_total_nof_capacity(
                mounted.segment.name, mounted.segment.size);
        } else {
            MasterMetricManager::instance().inc_total_mem_capacity(
                mounted.segment.name, mounted.segment.size);
        }
    }
    return ErrorCode::OK;
}

ErrorCode SegmentPool::WriteAccess::MountSegment(
    const Segment& segment, ClientSessionSharedPtr owner_session) {
    if (!owner_session) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (segment.locality && segment.locality->numa_node < 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (segment.protocol == "mnnvl" &&
        (!segment.physical_placement || !segment.physical_placement->Valid())) {
        LOG(ERROR)
            << "MNNVL mount requires physical identity and fabric domain";
        return ErrorCode::INVALID_PARAMS;
    }
    if (const auto* mounted = catalog_.Find(segment.id)) {
        const auto err = ValidateExistingMemorySegment(
            *mounted, segment, owner_session->ClientId(),
            ClassifyRegion(segment), /*allow_non_ok_status=*/false);
        if (err != ErrorCode::OK) {
            return err;
        }
        EnrichLocalityIfMissing(*mounted, segment);
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    auto prepared = PrepareMount(segment, std::move(owner_session));
    if (!prepared) {
        return prepared.error();
    }
    return prepared->Commit(*this);
}

ErrorCode SegmentPool::WriteAccess::ValidateRemountSegment(
    const Segment& segment, const UUID& client_id) const {
    if (segment.locality && segment.locality->numa_node < 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (segment.protocol == "mnnvl" &&
        (!segment.physical_placement || !segment.physical_placement->Valid())) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto* mounted = catalog_.Find(segment.id);
    if (!mounted) {
        return ErrorCode::OK;
    }
    if (!IsMemoryRegionKind(mounted->kind) || mounted->client_id != client_id ||
        !MatchesMountedSegmentIdentity(mounted->segment, segment)) {
        return ErrorCode::INVALID_PARAMS;
    }
    return ErrorCode::OK;
}

ErrorCode SegmentPool::WriteAccess::ApplyRemountSegments(
    const std::vector<RemountSegmentSpec>& specs,
    const ClientSessionSharedPtr& owner_session) {
    if (!owner_session) {
        return ErrorCode::INVALID_PARAMS;
    }
    const UUID client_id = owner_session->ClientId();
    for (const auto& spec : specs) {
        if (spec.segment == nullptr) {
            return ErrorCode::INVALID_PARAMS;
        }
        const ErrorCode validation =
            ValidateRemountSegment(*spec.segment, client_id);
        if (validation != ErrorCode::OK) {
            return validation;
        }
    }

    std::vector<UUID> mounted_new;
    auto rollback_new = [&] {
        for (const UUID& segment_id : mounted_new) {
            auto txn =
                PrepareUnmount(segment_id, client_id, RegionMedia::MEMORY);
            if (!txn || std::move(*txn).Commit(*this) != ErrorCode::OK) {
                LOG(ERROR) << "segment_id=" << segment_id
                           << ", error=remount_rollback_unmount_failed";
            }
        }
    };

    for (const auto& spec : specs) {
        const Segment& segment = *spec.segment;
        ErrorCode err = ErrorCode::OK;
        if (spec.prebuilt_allocator != nullptr) {
            if (catalog_.Find(segment.id) != nullptr) {
                rollback_new();
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            MountedRegion mounted{segment,
                                  client_id,
                                  SegmentStatus::OK,
                                  ClassifyRegion(segment),
                                  0,
                                  owner_session};
            auto prepared =
                PrepareAdopt(std::move(mounted), spec.prebuilt_allocator, true);
            err = prepared ? prepared->Commit(*this) : prepared.error();
        } else {
            err = MountSegment(segment, owner_session);
        }

        if (err == ErrorCode::OK) {
            mounted_new.push_back(segment.id);
        } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
            if (spec.prebuilt_allocator != nullptr) {
                rollback_new();
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
        } else {
            const ErrorCode fatal = LogAndFilterRemountError(segment.name, err);
            rollback_new();
            return fatal != ErrorCode::OK ? fatal : ErrorCode::INTERNAL_ERROR;
        }
        if (!GetAllocator(segment.id)) {
            rollback_new();
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    BindClientSession(owner_session);
    for (const auto& spec : specs) {
        if (spec.buffers == nullptr) {
            continue;
        }
        for (auto& buffer : *spec.buffers) {
            BindBufferToSegment(spec.segment->id, *buffer);
        }
    }
    return ErrorCode::OK;
}

ErrorCode SegmentPool::WriteAccess::MountNoFSegment(const NoFSegment& segment,
                                                    const UUID& client_id) {
    RegionDriver* driver = segment_pool_.GetDriver(RegionKind::NOF);
    if (!driver) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
    }

    if (const auto* existing = catalog_.Find(segment.id)) {
        if (existing->kind != RegionKind::NOF) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (existing->status == SegmentStatus::OK) {
            LOG(WARNING) << "NoF segment mount: segment_name=" << segment.name
                         << ", warn=segment_already_exists_by_id";
            return ErrorCode::SEGMENT_ALREADY_EXISTS;
        }
        LOG(ERROR) << "NoF segment mount: segment_name=" << segment.name
                   << ", error=segment_already_exists_but_not_ok"
                   << ", status=" << existing->status;
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    // Treat the same transport endpoint as the same remote SSD namespace even
    // if a retry arrives with a different generated UUID.
    if (const auto* by_endpoint =
            catalog_.FindByEndpoint(segment.te_endpoint, RegionMedia::NOF);
        by_endpoint != nullptr && by_endpoint->status == SegmentStatus::OK) {
        LOG(WARNING) << "NoF segment mount: segment_name=" << segment.name
                     << ", endpoint=" << segment.te_endpoint
                     << ", warn=segment_already_exists_with_different_id";
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }

    Segment region_segment = MakeNoFRegionSegment(segment);
    auto prepared = driver->PrepareOpen(MakeResourceSpec(region_segment), {});
    if (!prepared) {
        return prepared.error();
    }
    MountedRegion mounted{
        std::move(region_segment), client_id, SegmentStatus::OK,
        RegionKind::NOF,           0,         nullptr};
    RegionMountTxn txn(TransactionKey{}, std::move(mounted), false, true,
                       std::move(*prepared));
    return txn.Commit(*this);
}

ErrorCode SegmentPool::WriteAccess::ReMountNoFSegments(
    const std::vector<NoFSegment>& segments, const UUID& client_id) {
    for (const auto& segment : segments) {
        const ErrorCode err = MountNoFSegment(segment, client_id);
        const ErrorCode fatal = LogAndFilterRemountError(segment.name, err);
        if (fatal != ErrorCode::OK) {
            return fatal;
        }
    }
    return ErrorCode::OK;
}

}  // namespace mooncake
