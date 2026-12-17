#pragma once

#include <atomic>
#include <cassert>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "local_ssd/manager.h"
#include "local_ssd/mount_lock.h"
#include "segment/view.h"
#include "segment/pool_write_access.h"
#include "shared_nvme_kv_id_allocator.h"
#include "storage/dfs_manager.h"
#include "storage/kvcs_manager.h"

namespace mooncake {

// Owns physical resources, never routes, client sessions or eviction policy.
// Each operation takes only the relevant manager's lock. A topology change
// never carries a segment lock into metadata cleanup, I/O or task scheduling.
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
    void ReleaseCapacityMetrics();

    // Internal write-admission error carrying optional DFS bucket exhaustion
    // context for reclaiming only after releasing group and key locks.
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
        const ReplicaAllocationRequest& request);
    tl::expected<Replica, ErrorCode> AllocateInMemorySegment(
        std::string_view segment_name, size_t size) const;

    void ReleaseReplicas(const std::string& key,
                         std::span<const Replica> replicas);
    tl::expected<void, ErrorCode> CommitReplicas(
        const std::string& key, ReplicaType target,
        std::span<const Replica> replicas);
    void Touch(const std::string& key,
               std::span<const Replica::Descriptor> replicas) {
        if (dfs_manager_.IsEnabled()) dfs_manager_.TouchReplicas(key, replicas);
    }
    void Touch(const std::string& key, const DistributedFSDescriptor& desc) {
        if (dfs_manager_.IsEnabled()) dfs_manager_.Touch(key, desc);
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
    // Object-store descriptors need no allocator reconstruction. Immutable
    // extents, unlike mutable ones, cannot be reused by an in-place upsert.
    struct DistributedCapabilities {
        bool enabled;
        bool requires_allocator;
        bool immutable_extents;
        bool keyed_objects;
    };
    DistributedCapabilities Distributed() const noexcept;
    bool IsDeletingKey(const std::string& key) const {
        return kvcs_manager_.IsDeleting(key);
    }
    // Run without group or object locks. Wait for any running reclaim,
    // then allow one more if its freed bucket was taken by another writer.
    bool RecoverAllocation(const AllocationError& error, size_t attempt) {
        constexpr size_t kMaxRecoveryAttempts = 2;
        return attempt < kMaxRecoveryAttempts && error.dfs_exhaustion_epoch &&
               dfs_manager_.TryReclaimOnExhaustion(*error.dfs_exhaustion_epoch);
    }
    [[nodiscard]] DfsManager::ShardView DfsShards() const {
        return DfsManager::ShardView(dfs_manager_);
    }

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
    // Keep the endpoint stable until the caller has validated its retirement
    // record. Release the write guard before metadata cleanup or journal I/O.
    class LockedUnmount {
       public:
        LockedUnmount(StoragePool& pool, PrepareUnmount op);
        std::string_view Endpoint() const;
        [[nodiscard]] tl::expected<RegionUnmountTxn, ErrorCode> Prepare();

       private:
        SegmentPool::WriteAccess access_;
        PrepareUnmount op_;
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

    [[nodiscard]] tl::expected<void, ErrorCode> ApplyTopology(Mount op);
    [[nodiscard]] tl::expected<void, ErrorCode> ApplyTopology(MountNoF op);
    [[nodiscard]] tl::expected<void, ErrorCode> ApplyTopology(RemountNoF op);
    tl::expected<std::vector<RemountState>, ErrorCode> PrepareRemount(
        std::span<const Segment> segments, const UUID& client);
    [[nodiscard]] tl::expected<bool, ErrorCode> ApplyTopology(Remount op);
    [[nodiscard]] LockedUnmount LockForUnmount(PrepareUnmount op) {
        return LockedUnmount(*this, op);
    }
    [[nodiscard]] tl::expected<void, ErrorCode> ApplyTopology(CommitUnmount op);
    // An absent segment needs no timer. An ownership mismatch is an error.
    [[nodiscard]] tl::expected<std::optional<uint64_t>, ErrorCode>
    ApplyTopology(GracefulUnmount op);
    void ApplyTopology(ReleaseName op);
    [[nodiscard]] tl::expected<void, ErrorCode> ApplyTopology(SetStatus op);
    [[nodiscard]] tl::expected<void, ErrorCode> ApplyTopology(FenceDrain op);
    bool ApplyTopology(MarkDrained op);
    void ApplyTopology(FinishDrain op);

    [[nodiscard]] SegmentView Segments() const {
        return SegmentView(segment_pool_);
    }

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
    tl::expected<std::vector<Replica>, ErrorCode> PlaceMemoryReplicas(
        const ReplicaAllocationRequest& request,
        PlacementDiagnostics* diagnostics) const;
#ifdef USE_NOF
    tl::expected<std::vector<Replica>, ErrorCode> AllocateNoFReplicas(
        const ReplicaAllocationRequest& request,
        PlacementDiagnostics* diagnostics) const;
#endif

    void RecordAllocationFailure(RegionMedia medium) noexcept {
        assert(medium != RegionMedia::ANY);
        (medium == RegionMedia::MEMORY ? memory_failures_ : nof_failures_)
            .fetch_add(1, std::memory_order_relaxed);
    }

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
