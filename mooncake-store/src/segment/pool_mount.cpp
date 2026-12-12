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
                              std::move(owner_session),
                              segment.locality};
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
    for (const auto& id : segment_pool_.prepared_remount_regions_) {
        const auto* mounted = catalog_.Find(id);
        if (!mounted) {
            continue;
        }
        const auto& reserved = mounted->segment;
        if (reserved.te_endpoint == segment.te_endpoint &&
            (segment.base <= reserved.base
                 ? reserved.base - segment.base < segment.size
                 : segment.base - reserved.base < reserved.size)) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
    }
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
        auto* driver = segment_pool_.GetDriver(existing.kind);
        auto* resource = segment_pool_.GetResource(existing);
        if (resource && resource->allocator() &&
            (!driver ||
             resource->allocator() != driver->GetSharedAllocator())) {
            resource->allocator()->SetLocality(incoming.locality);
        }
    }
}

ErrorCode SegmentPool::WriteAccess::AdoptSegment(
    MountedRegion mounted, std::shared_ptr<BufferAllocatorBase> allocator,
    bool account_capacity_metrics) {
    if (mounted.segment.locality && mounted.segment.locality->numa_node < 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (mounted.segment.protocol == "mnnvl" &&
        (!mounted.segment.physical_placement ||
         !mounted.segment.physical_placement->Valid())) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (mounted.owner_session &&
        mounted.owner_session->ClientId() != mounted.client_id) {
        return ErrorCode::INVALID_PARAMS;
    }

    mounted.kind = ClassifyRegion(mounted.segment);
    RegionDriver* driver = segment_pool_.GetDriver(mounted.kind);
    if (!driver) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
    }
    if (catalog_.Find(mounted.segment.id)) {
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    if (IsMemoryRegionKind(mounted.kind)) {
        const auto err = ValidateNewMemorySegment(mounted.segment);
        if (err != ErrorCode::OK) {
            return err;
        }
    }
    auto resource =
        driver->Adopt(MakeResourceSpec(mounted.segment, mounted.owner_session),
                      std::move(allocator));
    if (!resource) {
        return resource.error();
    }
    return PublishNewRegion(mounted, **resource, account_capacity_metrics);
}

ErrorCode SegmentPool::WriteAccess::PublishNewRegion(
    const MountedRegion& mounted, RegionResource& resource,
    bool account_capacity_metrics) noexcept {
    const auto registered = catalog_.Register(mounted);
    DCHECK(registered == ErrorCode::OK);
    if (mounted.kind == RegionKind::NOF) {
        segment_pool_.nof_region_count_.fetch_add(1, std::memory_order_release);
    }
    const auto transitioned =
        TransitionRegion(mounted, resource, mounted.status);
    DCHECK(transitioned == ErrorCode::OK);

    if (mounted.kind != RegionKind::CXL) {
        resource.allocator()->AttachUsageTracker(
            IsMemoryRegionKind(mounted.kind)
                ? segment_pool_.memory_usage_tracker_
                : segment_pool_.nof_usage_tracker_);
    }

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
    const RegionKind kind = ClassifyRegion(segment);
    if (!IsMemoryRegionKind(kind)) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (const auto* mounted = catalog_.Find(segment.id)) {
        const auto err = ValidateExistingMemorySegment(
            *mounted, segment, owner_session->ClientId(), kind,
            /*allow_non_ok_status=*/false);
        if (err != ErrorCode::OK) {
            return err;
        }
        EnrichLocalityIfMissing(*mounted, segment);
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    RegionDriver* driver = segment_pool_.GetDriver(kind);
    if (!driver) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
    }
    const auto err = ValidateNewMemorySegment(segment);
    if (err != ErrorCode::OK) {
        return err;
    }
    auto resource = driver->Open(MakeResourceSpec(segment, owner_session));
    if (!resource) {
        return resource.error();
    }
    MountedRegion mounted{
        segment, owner_session->ClientId(), SegmentStatus::OK, kind,
        0,       std::move(owner_session)};
    return PublishNewRegion(mounted, **resource,
                            /*account_capacity_metrics=*/true);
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

ErrorCode SegmentPool::WriteAccess::StageRemount(
    const std::vector<RemountSegmentSpec>& specs,
    const ClientSessionSharedPtr& owner_session,
    std::vector<UUID>& mounted_new) {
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

    mounted_new.reserve(specs.size());
    for (const auto& spec : specs) {
        const Segment& segment = *spec.segment;
        ErrorCode err = ErrorCode::OK;
        if (spec.prebuilt_allocator != nullptr) {
            if (catalog_.Find(segment.id) != nullptr) {
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
            MountedRegion mounted{segment,
                                  client_id,
                                  SegmentStatus::OK,
                                  ClassifyRegion(segment),
                                  0,
                                  owner_session};
            err =
                AdoptSegment(std::move(mounted), spec.prebuilt_allocator, true);
        } else {
            err = MountSegment(segment, owner_session);
        }

        if (err == ErrorCode::OK) {
            mounted_new.push_back(segment.id);
        } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
            if (spec.prebuilt_allocator != nullptr) {
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
        } else {
            LOG(ERROR) << "segment_name=" << segment.name
                       << ", error=fail_to_remount_segment (" << err << ")";
            return err;
        }
        if (!GetAllocator(segment.id)) {
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    for (const auto& spec : specs) {
        if (!spec.buffers || spec.buffers->empty()) continue;
        const auto* mounted = catalog_.Find(spec.segment->id);
        segment_pool_.GetResource(*mounted)->SetServing(
            spec.serve_during_rebind);
        for (auto& buffer : *spec.buffers) {
            BindBufferToSegment(spec.segment->id, *buffer);
        }
    }
    return ErrorCode::OK;
}

SegmentPool::WriteAccess::RemountTxn SegmentPool::WriteAccess::BeginRemount(
    ClientSessionSharedPtr session) && {
    return RemountTxn(TransactionKey{}, std::move(*this), std::move(session));
}

SegmentPool::WriteAccess::RemountTxn::~RemountTxn() {
    if (phase_ == Phase::kRebinding) {
        FinishRebind();
        return;
    }
    if (phase_ != Phase::kOpen) return;
    for (const auto& id : mounted_) {
        auto undo = access_->PrepareUnmount(id, session_->ClientId(),
                                            RegionMedia::MEMORY);
        if (!undo || undo->Commit(*access_) != ErrorCode::OK) {
            LOG(ERROR) << "Unable to roll back prepared remount of " << id;
        }
    }
}

ErrorCode SegmentPool::WriteAccess::RemountTxn::Prepare(
    const std::vector<RemountSegmentSpec>& specs) {
    if (phase_ != Phase::kOpen) return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    return access_->StageRemount(specs, session_, mounted_);
}

void SegmentPool::WriteAccess::RemountTxn::Commit(bool rebind) {
    if (phase_ != Phase::kOpen) return;
    for (const auto& id : mounted_) {
        const auto* region = access_->catalog_.Find(id);
        pool_.restored_memory_charges_.erase(region->segment.name);
        if (rebind) {
            auto& resource = *pool_.GetResource(*region);
            (void)access_->TransitionRegion(*region, resource,
                                            SegmentStatus::DRAINING);
            pool_.prepared_remount_regions_.insert(id);
        }
    }
    if (!rebind) access_->BindClientSession(session_);
    phase_ = rebind ? Phase::kRebinding : Phase::kDone;
    access_.reset();
}

void SegmentPool::WriteAccess::RemountTxn::FinishRebind() {
    if (phase_ != Phase::kRebinding) return;
    auto access = pool_.AcquireWriteAccess();
    access.BindClientSession(session_);
    for (const auto& id : mounted_) {
        const auto* mounted = access.catalog_.Find(id);
        auto& resource = *pool_.GetResource(*mounted);
        resource.SetServing(true);
        const auto status = access.IsDrainSourceFenced(mounted->segment.name)
                                ? SegmentStatus::DRAINING
                                : SegmentStatus::OK;
        (void)access.TransitionRegion(*mounted, resource, status);
        pool_.prepared_remount_regions_.erase(id);
    }
    phase_ = Phase::kDone;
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
    auto resource = driver->Open(MakeResourceSpec(region_segment));
    if (!resource) {
        return resource.error();
    }
    MountedRegion mounted{
        std::move(region_segment), client_id, SegmentStatus::OK,
        RegionKind::NOF,           0,         nullptr};
    return PublishNewRegion(mounted, **resource,
                            /*account_capacity_metrics=*/true);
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
