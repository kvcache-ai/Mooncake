#include "storage/storage_pool.h"

#include <algorithm>
#include <limits>
#include <unordered_set>
#include <utility>
#include "config/replica_selection_config.h"
#include "config/distributed_storage_config.h"
#include "common/file_util.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"

namespace mooncake {
namespace {

// Decides whether PutStart may proceed with the replicas that were
// actually allocated. Three deliberately different policies apply:
//
//  - Memory-only (nof_replica_num == 0): best-effort. Fewer than
//    config.replica_num replicas (but at least one) still succeed, even
//    though DetermineReplicaWriteMode() classifies such configs as
//    RELIABLE_MULTI_REPLICA. The shortfall is surfaced via a WARNING log
//    (action=put_start_partial_allocation) and the
//    master_put_start_partial_allocations_total metric.
//  - FLEXIBLE_DUAL_REPLICA (1 memory + 1 NoF): allocating either side
//    alone is sufficient.
//  - Any other config with nof_replica_num > 0: strict. Both replica
//    types must match the requested counts exactly, otherwise PutStart
//    fails with NO_AVAILABLE_HANDLE.
//
// The "reliable" guarantee of RELIABLE_MULTI_REPLICA is enforced at the
// transfer stage (all allocated replicas must complete or the put is
// revoked), not at the allocation stage for memory-only configs.
bool HasExpectedReplicaAllocation(const ReplicateConfig& config,
                                  size_t allocated_memory_replicas,
                                  size_t allocated_nof_replicas) {
    if (config.nof_replica_num == 0 && config.dfs_replica_num == 0 &&
        config.shared_nvme_kv_replica_num == 0) {
        return allocated_memory_replicas > 0;
    }
    if (DetermineReplicaWriteMode(config) ==
        ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        return allocated_memory_replicas + allocated_nof_replicas > 0 ||
               config.shared_nvme_kv_replica_num > 0;
    }
    return allocated_memory_replicas == config.replica_num &&
           allocated_nof_replicas == config.nof_replica_num;
}

}  // namespace

StoragePool::StoragePool(RegionDriverRegistry drivers,
                         AllocationStrategyType strategy,
                         std::string root_fs_dir, std::string cluster_id)
    : root_fs_dir_(std::move(root_fs_dir)),
      cluster_id_(std::move(cluster_id)),
      allocation_strategy_type_(strategy),
      segment_pool_(std::move(drivers)) {}

void StoragePool::InitDistributed(const DistributedStorageConfig& config,
                                  StorageEvictionHost host,
                                  eviction::Reclaimer& reclaimer,
                                  bool allow_eviction) {
    auto initialized = config.UsesKvcs()
                           ? kvcs_manager_.Init(config, std::move(host),
                                                reclaimer, allow_eviction)
                           : dfs_manager_.Init(config, std::move(host));
    if (!initialized)
        LOG(ERROR) << "Distributed storage initialization failed: "
                   << toString(initialized.error());
}

void StoragePool::ConfigureKvcsForTesting(
    std::unique_ptr<KvcsCapacityProvider> provider, StorageEvictionHost host,
    eviction::Reclaimer& reclaimer, bool enabled, double high, double low,
    bool allow) {
    kvcs_manager_.ConfigureForTesting(std::move(provider), std::move(host),
                                      reclaimer, enabled, high, low, allow);
}

void StoragePool::Start() {
    kvcs_manager_.Start();
    dfs_manager_.Start();
}

void StoragePool::RequestStop() {
    dfs_manager_.RequestStop();
    kvcs_manager_.RequestStop();
}

void StoragePool::Stop() {
    RequestStop();
    dfs_manager_.Stop();
    kvcs_manager_.Stop();
}

TieredStorageUsageSnapshot StoragePool::UsageSnapshot() const {
    return {segment_pool_.GetMemoryUsageSnapshot(),
            segment_pool_.GetNoFUsageSnapshot(),
            kvcs_manager_.IsEnabled() ? kvcs_manager_.Usage()
                                      : dfs_manager_.Usage()};
}

LocalSsdMountLock::ExclusiveGuard StoragePool::ApplyTopology(MountLocalSsd op) {
    auto gate = local_ssd_mount_lock_.LockExclusive(op.client);
    local_ssd_manager_.RegisterClient(op.client, op.endpoint);
    return gate;
}

StoragePool::RetiredMount StoragePool::ApplyTopology(UnmountLocalSsd op) {
    auto gate = local_ssd_mount_lock_.LockExclusive(op.client);
    return {std::move(gate), local_ssd_manager_.FindMount(op.client),
            local_ssd_manager_.UnregisterClient(op.client)};
}

uint64_t StoragePool::AllocatableMemoryBytes() const {
    uint64_t capacity = 0;
    auto read_access = segment_pool_.AcquireReadAccess();
    for (const auto& mounted : read_access.Catalog().Regions()) {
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

StoragePool::DistributedCapabilities StoragePool::Distributed() const noexcept {
    const bool extents = dfs_manager_.IsEnabled();
    const bool objects = kvcs_manager_.IsEnabled();
    return {.enabled = extents || objects,
            .requires_allocator = extents,
            .immutable_extents = dfs_manager_.UsesImmutableBuckets(),
            .keyed_objects = objects};
}

tl::expected<void, ErrorCode> StoragePool::CommitReplicas(
    const std::string& key, ReplicaType target,
    std::span<const Replica> replicas) {
    if (target != ReplicaType::ALL && target != ReplicaType::DFS) return {};
    return dfs_manager_.CommitPendingReplicas(key, replicas);
}

void StoragePool::ReleaseReplicas(const std::string& key,
                                  std::span<const Replica> replicas) {
    dfs_manager_.FreeReplicas(key, replicas);
    for (const auto& replica : replicas) {
        if (!replica.is_local_disk_replica()) continue;
        const auto& disk = replica.local_disk_data();
        if (disk.mount && disk.object_size > 0)
            local_ssd_manager_.AdjustUsedBytes(
                disk.client_id, -static_cast<int64_t>(disk.object_size),
                disk.mount);
    }
}

StoragePool::LocalSsdWrite::LocalSsdWrite(StoragePool& pool, const UUID& client)
    : manager_(pool.local_ssd_manager_),
      client_(client),
      guard_(pool.local_ssd_mount_lock_.LockShared(client)),
      mount_(manager_.FindMount(client)) {}

std::optional<std::string> StoragePool::LocalSsdWrite::Endpoint() const {
    return manager_.GetWriteEndpoint(client_);
}

std::optional<Replica> StoragePool::LocalSsdWrite::Reserve(
    uint64_t bytes, ClientSessionSharedPtr session) {
    auto endpoint = manager_.TryReserveColdWrite(client_, bytes);
    if (!endpoint) return std::nullopt;
    Replica replica(client_, bytes, std::move(*endpoint),
                    ReplicaStatus::PROCESSING, std::move(session));
    replica.bindLocalDiskMount(mount_);
    return replica;
}

tl::expected<void, ErrorCode> StoragePool::LocalSsdWrite::ReportCapacity(
    int64_t bytes) {
    auto capacity = manager_.ReportCapacity(client_, bytes);
    if (!capacity) {
        if (capacity.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            LOG(ERROR) << "Local disk segment not found with client id = "
                       << client_;
        }
        return tl::make_unexpected(capacity.error());
    }
    int64_t old_capacity = capacity->previous_bytes;
    if (bytes != old_capacity) {
        if (old_capacity > 0) {
            MasterMetricManager::instance().dec_total_file_capacity(
                old_capacity);
        }
        if (bytes > 0) {
            MasterMetricManager::instance().inc_total_file_capacity(bytes);
        }
    }
    return {};
}

void StoragePool::LocalSsdWrite::Charge(int64_t bytes) {
    if (mount_ && bytes) manager_.AdjustUsedBytes(client_, bytes, mount_);
}

void StoragePool::LocalSsdWrite::Update(Replica& existing,
                                        const Replica& incoming) {
    const auto& disk = incoming.local_disk_data();
    const auto& previous = existing.local_disk_data();
    const int64_t old_size =
        mount_ == previous.mount ? previous.object_size : 0;
    Charge(static_cast<int64_t>(disk.object_size) - old_size);
    existing.updateLocalDisk(incoming);
}

std::vector<UUID> StoragePool::ColdWriteCandidates(const UUID& writer) const {
    auto owners = local_ssd_manager_.GetWriteEndpointClients();
    std::sort(owners.begin(), owners.end());
    auto preferred = std::find(owners.begin(), owners.end(), writer);
    if (preferred != owners.end())
        std::rotate(owners.begin(), preferred, preferred + 1);
    return owners;
}

tl::expected<std::vector<Replica>, ErrorCode>
StoragePool::AllocateMemoryReplicas(const ReplicaAllocationRequest& request,
                                    PlacementDiagnostics* diagnostics) const {
    switch (allocation_strategy_type_) {
        case AllocationStrategyType::FREE_RATIO_FIRST:
            return segment_pool_.AllocateReplicas(
                request, FreeRatioFirstPlacementPolicy{}, diagnostics);
        case AllocationStrategyType::CXL:
            return segment_pool_.AllocateReplicas(
                request,
                PreferredOnlyPlacementPolicy(AllocationCandidateKind::CXL),
                diagnostics);
        case AllocationStrategyType::SSD_FREE_RATIO_FIRST:
            return segment_pool_.AllocateReplicas(
                request,
                SsdFreeRatioFirstPlacementPolicy{
                    LocalSSDMetricsView(local_ssd_manager_)},
                diagnostics);
        case AllocationStrategyType::LOCAL_FIRST:
        case AllocationStrategyType::RANDOM:
        default:
            return segment_pool_.AllocateReplicas(
                request, RandomPlacementPolicy{}, diagnostics);
    }
}

tl::expected<Replica, ErrorCode> StoragePool::AllocateInMemorySegment(
    std::string_view segment_name, size_t size,
    std::span<const std::string> preferred_hca_names) const {
    if (allocation_strategy_type_ == AllocationStrategyType::CXL) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    return segment_pool_.AllocateInSegment(
        segment_name, AllocationCandidateKind::NATIVE, size,
        ReplicaType::MEMORY, preferred_hca_names);
}

#ifdef USE_NOF
tl::expected<std::vector<Replica>, ErrorCode> StoragePool::AllocateNoFReplicas(
    const ReplicaAllocationRequest& request,
    PlacementDiagnostics* diagnostics) const {
    switch (allocation_strategy_type_) {
        case AllocationStrategyType::FREE_RATIO_FIRST:
            return segment_pool_.AllocateReplicas(
                request, FreeRatioFirstPlacementPolicy{}, diagnostics);
        case AllocationStrategyType::LOCAL_FIRST:
        case AllocationStrategyType::CXL:
        case AllocationStrategyType::SSD_FREE_RATIO_FIRST:
        case AllocationStrategyType::RANDOM:
        default:
            return segment_pool_.AllocateReplicas(
                request, RandomPlacementPolicy{}, diagnostics);
    }
}
#endif

auto StoragePool::AllocateReplicas(std::vector<Replica>& replicas,
                                   const std::string& key,
                                   uint64_t value_length,
                                   const ReplicateConfig& config,
                                   const std::string& writer_host_id,
                                   bool require_exact_memory_replicas)
    -> tl::expected<void, AllocationError> {
    assert(replicas.empty());
    const auto write_mode = DetermineReplicaWriteMode(config);
    size_t allocated_memory_replicas = 0;
    size_t allocated_nof_replicas = 0;
    bool should_request_memory_eviction = false;
    bool should_request_nof_eviction = false;

    if (config.replica_num > 0) {
        auto resolved = ResolvePlacementRequest(config);
        if (!resolved) {
            return tl::make_unexpected(resolved.error());
        }
        ReplicaAllocationRequest request;
        request.replicas.size = value_length;
        request.replicas.count = config.replica_num;
        request.replicas.type = ReplicaType::MEMORY;
        request.replicas.candidate_kind = AllocationCandidateKind::NATIVE;
        if (!config.preferred_segment.empty()) {
            request.placement.preferred_segment_name = config.preferred_segment;
        } else {
            request.placement.preferred_segment_names =
                config.preferred_segments;
        }
        if (StoreHcaAffinityEnabled() && config.preferred_hca_names) {
            request.placement.preferred_hca_names = *config.preferred_hca_names;
        }
        request.placement.fabric_domain = resolved->fabric_domain;
        request.placement.requester = std::move(resolved->requester);
        if (!writer_host_id.empty() && !config.fabric_domain &&
            !config.requester_placement && !config.requester_self_id) {
            request.host_affinity.writer_host_id = writer_host_id;
            request.host_affinity.object_key = key;
        }

        PlacementDiagnostics diagnostics;
        auto allocation_result = AllocateMemoryReplicas(request, &diagnostics);
        should_request_memory_eviction =
            diagnostics.has_sufficient_active_entry_count &&
            diagnostics.has_serving_capacity_for_size;

        if (!allocation_result.has_value()) {
            VLOG(1) << "Failed to allocate replicas for key=" << key
                    << ", error: " << allocation_result.error();
            if (allocation_result.error() == ErrorCode::INVALID_PARAMS) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                MasterMetricManager::instance().inc_put_start_alloc_failures();
                if (should_request_memory_eviction) {
                    RecordAllocationFailure(RegionMedia::MEMORY);
                }
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            allocated_memory_replicas = allocation_result->size();
            replicas = std::move(allocation_result.value());
        }
    }

#ifdef USE_NOF
    if (config.nof_replica_num > 0 && segment_pool_.HasNoFRegions()) {
        ReplicaAllocationRequest nof_request;
        nof_request.replicas.size = value_length;
        nof_request.replicas.count = config.nof_replica_num;
        nof_request.replicas.type = ReplicaType::NOF_SSD;
        nof_request.replicas.candidate_kind = AllocationCandidateKind::NOF;
        nof_request.placement.preferred_segment_names =
            config.preferred_nof_segments;

        PlacementDiagnostics diagnostics;
        auto allocation_result = AllocateNoFReplicas(nof_request, &diagnostics);
        should_request_nof_eviction =
            diagnostics.has_sufficient_active_entry_count &&
            diagnostics.has_serving_capacity_for_size;

        if (!allocation_result.has_value()) {
            VLOG(1) << "Failed to allocate nof replicas for key=" << key
                    << ", error: " << allocation_result.error();
            if (allocation_result.error() == ErrorCode::INVALID_PARAMS) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                MasterMetricManager::instance().inc_put_start_alloc_failures();
                if (should_request_nof_eviction)
                    RecordAllocationFailure(RegionMedia::NOF);
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            allocated_nof_replicas = allocation_result->size();
            for (auto& replica : allocation_result.value()) {
                replicas.push_back(std::move(replica));
            }
        }
    }
#endif

    const bool satisfied =
        require_exact_memory_replicas
            ? (allocated_memory_replicas == config.replica_num &&
               allocated_nof_replicas == config.nof_replica_num)
            : HasExpectedReplicaAllocation(config, allocated_memory_replicas,
                                           allocated_nof_replicas);
    if (!satisfied) {
        if ((config.replica_num > 0 &&
             allocated_memory_replicas != config.replica_num) ||
            (config.nof_replica_num > 0 &&
             allocated_nof_replicas != config.nof_replica_num)) {
            MasterMetricManager::instance().inc_put_start_alloc_failures();
            if (config.replica_num > 0 &&
                allocated_memory_replicas != config.replica_num &&
                should_request_memory_eviction) {
                RecordAllocationFailure(RegionMedia::MEMORY);
            }
            if (config.nof_replica_num > 0 &&
                allocated_nof_replicas != config.nof_replica_num) {
                if (should_request_nof_eviction)
                    RecordAllocationFailure(RegionMedia::NOF);
            }
        }
        VLOG(1) << "Failed to satisfy replica allocation requirement for key="
                << key << ", requested_memory_replicas=" << config.replica_num
                << ", allocated_memory_replicas=" << allocated_memory_replicas
                << ", requested_nof_replicas=" << config.nof_replica_num
                << ", allocated_nof_replicas=" << allocated_nof_replicas;
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    // Best-effort / flexible modes may pass the check above with fewer
    // replicas than requested (see HasExpectedReplicaAllocation). Surface
    // the degradation so callers and operators can detect the reduced
    // redundancy instead of failing silently.
    if (allocated_memory_replicas < config.replica_num ||
        allocated_nof_replicas < config.nof_replica_num) {
        MasterMetricManager::instance().inc_put_start_partial_allocations();
        LOG(WARNING) << "key=" << key << ", action=put_start_partial_allocation"
                     << ", requested_memory_replicas=" << config.replica_num
                     << ", allocated_memory_replicas="
                     << allocated_memory_replicas
                     << ", requested_nof_replicas=" << config.nof_replica_num
                     << ", allocated_nof_replicas=" << allocated_nof_replicas;
    }

    if (!root_fs_dir_.empty()) {
        std::string file_path =
            FileUtil::ResolvePathFromKey(key, root_fs_dir_, cluster_id_);
        replicas.emplace_back(file_path, value_length,
                              ReplicaStatus::PROCESSING);
    }

    if (config.dfs_replica_num > 0) {
        if (kvcs_manager_.IsEnabled()) {
            replicas.emplace_back(kvcs_manager_.MakeDescriptor(value_length),
                                  ReplicaStatus::PROCESSING);
        } else {
            auto alloc = dfs_manager_.Allocate(key, value_length);
            if (!alloc) {
                return tl::make_unexpected(alloc.error());
            }
            replicas.emplace_back(std::move(*alloc), ReplicaStatus::PROCESSING);
        }
    }

    // Publish only after the client confirms the complete physical Store.
    if (config.shared_nvme_kv_replica_num > 0) {
        auto allocation_id = shared_kv_id_allocator_.Allocate();
        if (!allocation_id) {
            dfs_manager_.FreeReplicas(key, replicas);
            LOG(ERROR) << "Shared KV ID allocation failed: "
                       << toString(allocation_id.error());
            return tl::make_unexpected(allocation_id.error());
        }

        replicas.emplace_back(SharedKvDescriptor{value_length, *allocation_id},
                              ReplicaStatus::PROCESSING);
    }

    return {};
}

ErrorCode StoragePool::ApplyTopology(Mount op) {
    return segment_pool_.AcquireWriteAccess().MountSegment(
        op.segment, std::move(op.session));
}

ErrorCode StoragePool::ApplyTopology(MountNoF op) {
    return segment_pool_.AcquireWriteAccess().MountNoFSegment(op.segment,
                                                              op.client);
}

ErrorCode StoragePool::ApplyTopology(RemountNoF op) {
    return segment_pool_.AcquireWriteAccess().ReMountNoFSegments(op.segments,
                                                                 op.client);
}

tl::expected<std::vector<StoragePool::RemountState>, ErrorCode>
StoragePool::PrepareRemount(std::span<const Segment> segments,
                            const UUID& client) {
    std::vector<RemountState> result;
    result.reserve(segments.size());
    auto access = segment_pool_.AcquireReadAccess();
    for (const auto& segment : segments) {
        auto err = access.Catalog().ValidateRemountSegment(segment, client);
        if (err != ErrorCode::OK) return tl::make_unexpected(err);
        const auto* mounted = access.Catalog().Find(segment.id);
        result.push_back(
            {mounted ? mounted->segment : segment,
             mounted ? std::optional{mounted->generation} : std::nullopt});
    }
    return result;
}

tl::expected<bool, ErrorCode> StoragePool::ApplyTopology(Remount op) {
    auto access = segment_pool_.AcquireWriteAccess();
    for (const auto& spec : op.specs) {
        if (!spec.segment)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        const auto* current = access.Catalog().Find(spec.segment->id);
        if ((current ? std::optional{current->generation} : std::nullopt) !=
            spec.expected_generation)
            return false;
    }
    auto err = access.ApplyRemountSegments(op.specs, op.session);
    if (err != ErrorCode::OK) return tl::make_unexpected(err);
    return true;
}

tl::expected<RegionUnmountTxn, ErrorCode> StoragePool::ApplyTopology(
    PrepareUnmount op) {
    auto access = segment_pool_.AcquireWriteAccess();
    if (op.graceful) {
        if (!op.generation)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return access.PrepareGracefulUnmountCompletion(
            op.id, op.client, *op.generation, op.medium);
    }
    if (op.generation) {
        const auto* current = access.Catalog().Find(op.id);
        if (!current) return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        if (current->generation != *op.generation)
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return access.PrepareUnmount(op.id, op.client, op.medium);
}

ErrorCode StoragePool::ApplyTopology(CommitUnmount op) {
    auto access = segment_pool_.AcquireWriteAccess();
    return op.txn.Commit(access, op.retain_name);
}

void StoragePool::ApplyTopology(ReleaseName op) {
    segment_pool_.AcquireWriteAccess().ReleaseUnmountedSegmentName(op.id,
                                                                   op.name);
}

tl::expected<std::optional<uint64_t>, ErrorCode> StoragePool::ApplyTopology(
    GracefulUnmount op) {
    auto access = segment_pool_.AcquireWriteAccess();
    auto generation =
        access.BeginGracefulUnmount(op.id, op.client, RegionMedia::MEMORY);
    if (generation) return std::optional{*generation};
    if (generation.error() == ErrorCode::SEGMENT_NOT_FOUND)
        return std::optional<uint64_t>{};
    if (generation.error() == ErrorCode::INVALID_PARAMS) {
        const auto regions = access.Catalog().ClientRegions(op.client);
        if (std::none_of(regions.begin(), regions.end(),
                         [](const MountedRegion& region) {
                             return IsMemoryRegionKind(region.kind);
                         }))
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return tl::make_unexpected(generation.error());
}

std::vector<Segment> StoragePool::ClientSegments(const UUID& client) const {
    std::vector<Segment> result;
    auto access = segment_pool_.AcquireReadAccess();
    for (const auto& region : access.Catalog().ClientRegions(client))
        if (IsMemoryRegionKind(region.kind)) result.push_back(region.segment);
    return result;
}

std::optional<MountedRegion> StoragePool::LookupRegion(const UUID& id) const {
    auto access = segment_pool_.AcquireReadAccess();
    if (auto* mounted = access.Catalog().Find(id)) return *mounted;
    return std::nullopt;
}

tl::expected<void, ErrorCode> StoragePool::ApplyTopology(SetStatus op) {
    const auto& [segment_name, status] = op;
    if (status != SegmentStatus::OK && status != SegmentStatus::DRAINING) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto segment_access = segment_pool_.AcquireWriteAccess();
    if (segment_access.IsDrainSourceFenced(segment_name)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const auto* mounted = segment_access.Catalog().FindPreferredByName(
        segment_name, RegionMedia::MEMORY);
    if (!mounted) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (mounted->status != SegmentStatus::OK &&
        mounted->status != SegmentStatus::DRAINING) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto err = segment_access.SetSegmentStatusByName(segment_name, status);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return {};
}

tl::expected<void, ErrorCode> StoragePool::ApplyTopology(FenceDrain op) {
    if (op.sources.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_set<std::string> unique_segments(op.sources.begin(),
                                                    op.sources.end());
    if (unique_segments.size() != op.sources.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto segment_access = segment_pool_.AcquireWriteAccess();
    for (const auto& segment_name : op.sources) {
        if (segment_name.empty()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (segment_access.IsDrainSourceFenced(segment_name)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        const auto* mounted = segment_access.Catalog().FindPreferredByName(
            segment_name, RegionMedia::MEMORY);
        if (!mounted) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (mounted->status != SegmentStatus::OK &&
            mounted->status != SegmentStatus::DRAINING &&
            mounted->status != SegmentStatus::DRAINED) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    for (const auto& target_segment : op.targets) {
        if (target_segment.empty() ||
            unique_segments.contains(target_segment)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!segment_access.ExistsMemorySegmentName(target_segment)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (!segment_access.IsMemorySegmentAllocatable(target_segment)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    for (const auto& name : op.sources) segment_access.FenceDrainSource(name);
    return {};
}

bool StoragePool::ApplyTopology(MarkDrained op) {
    auto access = segment_pool_.AcquireWriteAccess();
    if (access.HasAllocatedMemory(op.source)) return false;
    access.SetDrainSourceStatus(op.source, SegmentStatus::DRAINED);
    return true;
}

void StoragePool::ApplyTopology(FinishDrain op) {
    auto access = segment_pool_.AcquireWriteAccess();
    for (const auto& source : op.sources) {
        if (op.reset) access.SetDrainSourceStatus(source, SegmentStatus::OK);
        access.ReleaseDrainSourceFence(source);
    }
}

std::vector<std::string> StoragePool::ActiveMemorySegments() const {
    std::vector<std::string> result;
    auto access = segment_pool_.AcquireReadAccess();
    for (const auto& region : access.Catalog().Regions()) {
        if (IsMemoryRegionKind(region.kind) &&
            region.status == SegmentStatus::OK)
            result.push_back(region.segment.name);
    }
    return result;
}

std::vector<StoragePool::DrainCandidate> StoragePool::SnapshotDrainCandidates(
    std::string_view source, std::span<const std::string> targets) const {
    std::vector<DrainCandidate> result;
    auto access = segment_pool_.AcquireReadAccess();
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

std::vector<MemorySegmentSnapshot> StoragePool::MemorySegments() const {
    std::vector<MemorySegmentSnapshot> result;
    auto access = segment_pool_.AcquireReadAccess();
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

std::optional<UUID> StoragePool::MemoryOwner(std::string_view name) const {
    return segment_pool_.AcquireReadAccess().Catalog().FindOwnerClientId(
        name, RegionMedia::MEMORY);
}

std::optional<SegmentStatus> StoragePool::MemoryStatus(
    std::string_view name) const {
    auto access = segment_pool_.AcquireReadAccess();
    auto* region =
        access.Catalog().FindPreferredByName(name, RegionMedia::MEMORY);
    if (region) return region->status;
    return std::nullopt;
}

tl::expected<StorageUsage, ErrorCode> StoragePool::MemoryUsage(
    std::string_view name) const {
    StorageUsage usage;
    auto err = segment_pool_.AcquireReadAccess().QueryMemorySegmentUsage(
        name, usage.used_bytes, usage.capacity_bytes);
    if (err != ErrorCode::OK) return tl::make_unexpected(err);
    return usage;
}

bool StoragePool::HasAllocatedMemory(std::string_view name) const {
    return segment_pool_.AcquireReadAccess().HasAllocatedMemory(name);
}

bool StoragePool::HasMemoryEndpoint(std::string_view endpoint) const {
    return segment_pool_.AcquireReadAccess().HasSegmentByEndpoint(endpoint);
}

bool StoragePool::IsFabricEligible(std::span<const Replica> replicas,
                                   std::string_view domain) const {
    auto access = segment_pool_.AcquireReadAccess();
    for (const auto& replica : replicas) {
        if (!replica.is_completed() || !replica.is_memory_replica()) continue;
        for (const auto& name : replica.get_segment_names())
            if (name && !access.IsFabricEligible(*name, domain)) return false;
    }
    return true;
}

bool StoragePool::CanCopyWithinFabric(std::string_view source,
                                      std::string_view target) const {
    return segment_pool_.AcquireReadAccess().CanCopyWithinFabric(source,
                                                                 target);
}

tl::expected<void, ErrorCode> StoragePool::ValidateTargets(
    std::span<const std::string> targets, ErrorCode missing) const {
    auto access = segment_pool_.AcquireReadAccess();
    for (const auto& target : targets) {
        if (!access.ExistsMemorySegmentName(target))
            return tl::make_unexpected(missing);
        if (!access.IsMemorySegmentAllocatable(target))
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return {};
}

bool StoragePool::CanSubmitTransfer(
    std::string_view source, const UUID& owner,
    std::span<const std::string> targets) const {
    auto access = segment_pool_.AcquireReadAccess();
    if (access.Catalog().FindOwnerClientId(source, RegionMedia::MEMORY) !=
        owner)
        return false;
    for (const auto& target : targets)
        if (!access.IsMemorySegmentAllocatable(target)) return false;
    return true;
}
}  // namespace mooncake
