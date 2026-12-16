#pragma once

#include <atomic>
#include <cassert>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "local_ssd/manager.h"
#include "local_ssd/mount_lock.h"
#include "segment/pool_read_access.h"
#include "segment/pool_write_access.h"
#include "shared_nvme_kv_id_allocator.h"
#include "storage/dfs_manager.h"
#include "storage/kvcs_manager.h"
#include "tenant_id.h"

namespace mooncake {

// Owns physical resources, never routes, client sessions or eviction policy.
// Each operation takes only the relevant manager's lock. A topology change
// never carries a segment lock into metadata cleanup, HA or task scheduling.
class StoragePool final {
   public:
    explicit StoragePool(
        RegionDriverRegistry drivers,
        AllocationStrategyType strategy = AllocationStrategyType::RANDOM,
        std::string root_fs_dir = {}, std::string cluster_id = {});
    void InitDistributed(const DistributedStorageConfig& config,
                         StorageEvictionHost host,
                         eviction::Reclaimer& reclaimer, bool allow_eviction);
    void Start();
    void RequestStop();
    void Stop();
    struct WorkerLifetime {
        StoragePool& pool;
        ~WorkerLifetime() { pool.Stop(); }
    };
    struct TestAccess;
    void ConfigureKvcsForTesting(std::unique_ptr<KvcsCapacityProvider> provider,
                                 StorageEvictionHost host,
                                 eviction::Reclaimer& reclaimer, bool enabled,
                                 double high, double low, bool allow);
    void ReleaseCapacityMetrics() { segment_pool_.ReleaseCapacityMetrics(); }

    // Internal write-admission error carrying optional DFS bucket exhaustion
    // context so AdmitWithDfsRecovery can reclaim after releasing key locks.
    struct AllocationError {
        ErrorCode code{ErrorCode::OK};
        std::optional<uint64_t> dfs_exhaustion_epoch;

        constexpr AllocationError(
            ErrorCode c, std::optional<uint64_t> epoch = std::nullopt) noexcept
            : code(c), dfs_exhaustion_epoch(epoch) {}
        constexpr AllocationError(const DfsManager::AllocateError& err) noexcept
            : code(err.code), dfs_exhaustion_epoch(err.exhaustion_epoch) {}
    };

    // Output must start empty. On failure any partial buffers stay with
    // the caller for destruction after leaving the object lock.
    auto AllocateReplicas(std::vector<Replica>& replicas,
                          const std::string& key, uint64_t value_length,
                          const ReplicateConfig& config,
                          const std::string& writer_host_id,
                          bool require_exact_memory_replicas = false)
        -> tl::expected<void, AllocationError>;

    tl::expected<std::vector<Replica>, ErrorCode> AllocateMemoryReplicas(
        const ReplicaAllocationRequest& request,
        PlacementDiagnostics* diagnostics = nullptr) const;
    tl::expected<Replica, ErrorCode> AllocateInMemorySegment(
        std::string_view segment_name, size_t size,
        std::span<const std::string> preferred_hca_names = {}) const;
#ifdef USE_NOF
    tl::expected<std::vector<Replica>, ErrorCode> AllocateNoFReplicas(
        const ReplicaAllocationRequest& request,
        PlacementDiagnostics* diagnostics) const;
#endif

    void ReleaseReplicas(const std::string& key,
                         std::span<const Replica> replicas);
    tl::expected<void, ErrorCode> CommitReplicas(
        const std::string& key, ReplicaType target,
        std::span<const Replica> replicas);
    void Touch(const std::string& key,
               std::span<const Replica::Descriptor> replicas) {
        dfs_manager_.TouchReplicas(key, replicas);
    }
    void Touch(const std::string& key, const DistributedFSDescriptor& desc) {
        dfs_manager_.Touch(key, desc);
    }
    StorageUsage Usage(RegionMedia medium) const noexcept {
        assert(medium != RegionMedia::ANY);
        return medium == RegionMedia::MEMORY ? segment_pool_.GetMemoryUsage()
                                             : segment_pool_.GetNoFUsage();
    }
    TieredStorageUsageSnapshot UsageSnapshot() const;
    uint64_t AllocatableMemoryBytes() const;
    uint64_t AllocationFailures(RegionMedia medium) const noexcept {
        assert(medium != RegionMedia::ANY);
        return (medium == RegionMedia::MEMORY ? memory_failures_
                                              : nof_failures_)
            .load(std::memory_order_relaxed);
    }
    void RecordAllocationFailure(RegionMedia medium) noexcept {
        assert(medium != RegionMedia::ANY);
        (medium == RegionMedia::MEMORY ? memory_failures_ : nof_failures_)
            .fetch_add(1, std::memory_order_relaxed);
    }
    // Object-store descriptors need no allocator reconstruction. Immutable
    // extents, unlike mutable ones, cannot be reused by an in-place upsert.
    struct DistributedCapabilities {
        bool enabled;
        bool requires_allocator;
        bool immutable_extents;
        bool keyed_objects;
    };
    DistributedCapabilities Distributed() const noexcept;
    bool CanWrite(const TenantId& tenant, const std::string& key) const {
        return !tenant.IsDefault() || !kvcs_manager_.IsDeleting(key);
    }
    bool RecoverAllocation(const AllocationError& error) {
        return error.dfs_exhaustion_epoch &&
               dfs_manager_.TryReclaimOnExhaustion(*error.dfs_exhaustion_epoch);
    }
    DfsShardAdmin& DfsShards() { return dfs_manager_; }
    const DfsShardAdmin& DfsShards() const { return dfs_manager_; }

    // Typed topology operations. The caller owns session admission, HA,
    // metadata cleanup and scheduling. The pool owns resource validation
    // and mutation under the same segment write guard.
    struct Mount {
        const Segment& segment;
        ClientSessionSharedPtr session;
    };
    struct MountNoF {
        const NoFSegment& segment;
        UUID client;
    };
    struct RemountNoF {
        const std::vector<NoFSegment>& segments;
        UUID client;
    };
    struct RemountState {
        Segment segment;
        std::optional<uint64_t> generation;
    };
    struct Remount {
        const std::vector<RemountSegmentSpec>& specs;
        ClientSessionSharedPtr session;
    };
    struct PrepareUnmount {
        UUID id;
        UUID client;
        RegionMedia medium;
        std::optional<uint64_t> generation{};
        bool graceful{false};
    };
    struct CommitUnmount {
        RegionUnmountTxn& txn;
        bool retain_name = false;
    };
    struct GracefulUnmount {
        UUID id;
        UUID client;
    };
    struct ReleaseName {
        UUID id;
        std::string_view name;
    };
    struct SetStatus {
        const std::string& name;
        SegmentStatus status;
    };
    struct FenceDrain {
        std::span<const std::string> sources, targets;
    };
    struct FinishDrain {
        std::span<const std::string> sources;
        bool reset;
    };
    struct MarkDrained {
        std::string_view source;
    };

    ErrorCode ApplyTopology(Mount op);
    ErrorCode ApplyTopology(MountNoF op);
    ErrorCode ApplyTopology(RemountNoF op);
    tl::expected<std::vector<RemountState>, ErrorCode> PrepareRemount(
        std::span<const Segment> segments, const UUID& client);
    tl::expected<bool, ErrorCode> ApplyTopology(Remount op);
    tl::expected<RegionUnmountTxn, ErrorCode> ApplyTopology(PrepareUnmount op);
    ErrorCode ApplyTopology(CommitUnmount op);
    // An absent segment needs no timer. An ownership mismatch is an error.
    tl::expected<std::optional<uint64_t>, ErrorCode> ApplyTopology(
        GracefulUnmount op);
    void ApplyTopology(ReleaseName op);
    tl::expected<void, ErrorCode> ApplyTopology(SetStatus op);
    tl::expected<void, ErrorCode> ApplyTopology(FenceDrain op);
    bool ApplyTopology(MarkDrained op);
    void ApplyTopology(FinishDrain op);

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
        return segment_pool_.AcquireReadAccess().SnapshotNoFRegions();
    }
    auto NoFOwners(std::string_view name) const {
        return segment_pool_.AcquireReadAccess().GetNoFRegionOwners(name);
    }
    tl::expected<void, ErrorCode> ValidateTargets(
        std::span<const std::string> targets,
        ErrorCode missing = ErrorCode::SEGMENT_NOT_FOUND) const;
    bool CanSubmitTransfer(std::string_view source, const UUID& owner,
                           std::span<const std::string> targets) const;

    // The exclusive gate spans the upper layer's matching queue change.
    struct MountLocalSsd {
        UUID client;
        const std::string& endpoint;
    };
    struct UnmountLocalSsd {
        UUID client;
    };
    struct RetiredMount {
        LocalSsdMountLock::ExclusiveGuard gate;
        LocalSsdManager::Mount mount;
        std::optional<int64_t> capacity;
    };
    [[nodiscard]] LocalSsdMountLock::ExclusiveGuard ApplyTopology(
        MountLocalSsd op);
    [[nodiscard]] RetiredMount ApplyTopology(UnmountLocalSsd op);
    // Acquire before the key. Registration, reservation and charging then
    // refer to one mount until publication or rollback completes.
    class LocalSsdWrite {
       public:
        LocalSsdWrite(StoragePool& pool, const UUID& client);
        const LocalSsdManager::Mount& mount() const { return mount_; }
        std::optional<std::string> Endpoint() const;
        std::optional<Replica> Reserve(uint64_t bytes,
                                       ClientSessionSharedPtr session);
        tl::expected<void, ErrorCode> ReportCapacity(int64_t bytes);
        void Charge(int64_t bytes);
        void Update(Replica& existing, const Replica& incoming);

       private:
        LocalSsdManager& manager_;
        UUID client_;
        LocalSsdMountLock::SharedGuard guard_;
        LocalSsdManager::Mount mount_;
    };
    [[nodiscard]] LocalSsdWrite LockLocalSsd(const UUID& client) {
        return LocalSsdWrite(*this, client);
    }
    bool HasLocalSsd(const UUID& client) const {
        return local_ssd_manager_.HasClient(client);
    }
    std::vector<UUID> ColdWriteCandidates(const UUID& writer) const;

   private:
    const std::string root_fs_dir_;
    const std::string cluster_id_;
    const AllocationStrategyType allocation_strategy_type_;
    std::atomic<uint64_t> memory_failures_{0};
    std::atomic<uint64_t> nof_failures_{0};
    SharedNvmeKvIdAllocator shared_kv_id_allocator_;
    SegmentPool segment_pool_;
    LocalSsdMountLock local_ssd_mount_lock_;
    LocalSsdManager local_ssd_manager_;
    DfsManager dfs_manager_;
    KvcsManager kvcs_manager_;
};
}  // namespace mooncake
