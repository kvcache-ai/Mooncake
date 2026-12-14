#pragma once

#include <atomic>
#include <cassert>
#include <shared_mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>

#include "common/transparent_string_hash.h"
#include "placement/index.h"
#include "placement/replica_allocator.h"
#include "segment/catalog.h"
#include "segment/region_driver.h"
#include "segment/usage.h"
#include "storage_usage.h"

namespace mooncake {

// Resolved by the composition root; single and batched allocation use
// the same concrete placement policies.
using MemoryPlacementPolicy =
    std::variant<RandomPlacementPolicy, FreeRatioFirstPlacementPolicy,
                 PreferredOnlyPlacementPolicy,
                 SsdFreeRatioFirstPlacementPolicy>;

class SegmentPool final {
    struct AccessKey {
        explicit AccessKey() = default;
    };

   public:
    class WriteAccess;
    class ReadAccess;

    explicit SegmentPool(RegionDriverRegistry region_drivers);
    ~SegmentPool();

    WriteAccess AcquireWriteAccess();
    ReadAccess AcquireReadAccess() const;

    // Holds the Pool read lock through candidate selection and allocation.
    template <ReplicaPlacementPolicy Policy = RandomPlacementPolicy>
    tl::expected<std::vector<Replica>, ErrorCode> AllocateReplicas(
        const ReplicaAllocationRequest& request, Policy policy = {},
        PlacementDiagnostics* diagnostics = nullptr) const {
        auto access = AcquirePlacementAccess();
        return ReplicaAllocator<Policy>(std::move(policy))
            .Allocate(access, request, diagnostics);
    }

    struct Allocation {
        tl::expected<std::vector<Replica>, ErrorCode> replicas;
        PlacementDiagnostics diagnostics;
    };

    // A batch shares a placement snapshot. Never call into an object route
    // until the read access has been released.
    std::vector<Allocation> BatchAllocate(
        std::span<const ReplicaAllocationRequest> requests,
        const MemoryPlacementPolicy& policy, bool prefer_first) const {
        std::vector<Allocation> results(requests.size());
        if (requests.empty()) return results;
        auto access = AcquirePlacementAccess();
        std::visit(
            [&](auto selected) {
                ReplicaAllocator allocator(selected);
                std::string preferred;
                for (size_t i = 0; i < requests.size(); ++i) {
                    auto request = requests[i];
                    if (!preferred.empty()) {
                        request.placement.preferred_segment_name = preferred;
                        request.placement.preferred_segment_names = {};
                    }
                    auto& result = results[i];
                    result.replicas = allocator.Allocate(access, request,
                                                         &result.diagnostics);
                    if (prefer_first && i == 0 && result.replicas &&
                        !result.replicas->empty())
                        preferred = result.replicas->back()
                                        .transport_endpoint()
                                        .value_or("");
                }
            },
            policy);
        return results;
    }

    // One request per object, with exact destinations and no fallback.
    // The caller owns even partial allocations until after the key unlocks.
    struct NamedAllocation {
        size_t bytes = 0;
        std::vector<std::string> segments;
        std::vector<Replica> replicas;
        ErrorCode error = ErrorCode::OK;
    };

    void BatchAllocate(std::span<NamedAllocation* const> requests) const {
        if (requests.empty()) return;
        auto access = AcquirePlacementAccess();
        ReplicaAllocator allocator(
            PreferredOnlyPlacementPolicy{AllocationCandidateKind::NATIVE});
        for (auto* request : requests) {
            assert(request && request->replicas.empty());
            request->replicas.reserve(request->segments.size());
            for (const auto& segment : request->segments) {
                auto target = allocator.AllocateFrom(
                    access, request->bytes, segment, ReplicaType::MEMORY);
                if (!target) {
                    request->error = target.error();
                    break;
                }
                request->replicas.push_back(std::move(*target));
            }
        }
    }

    // Allocates one replica under the read lock, with no segment/kind fallback.
    tl::expected<Replica, ErrorCode> AllocateInSegment(
        std::string_view segment_name, AllocationCandidateKind kind,
        size_t size, ReplicaType replica_type = ReplicaType::MEMORY,
        std::span<const std::string> preferred_hca_names = {}) const;

    [[nodiscard]] StorageUsageSnapshot GetMemoryUsageSnapshot() const;
    [[nodiscard]] StorageUsage GetMemoryUsage() const noexcept {
        return memory_usage_tracker_->GetUsage();
    }

    [[nodiscard]] StorageUsageSnapshot GetNoFUsageSnapshot() const;
    [[nodiscard]] StorageUsage GetNoFUsage() const noexcept {
        return nof_usage_tracker_->GetUsage();
    }

    [[nodiscard]] bool HasNoFRegions() const noexcept {
        return nof_region_count_.load(std::memory_order_acquire) > 0;
    }

    void ReleaseCapacityMetrics() noexcept;

   private:
    ScopedPlacementReadAccess AcquirePlacementAccess() const;
    void ReleaseCapacityMetricsLocked() noexcept;
    bool ExistsMemorySegmentNameLocked(std::string_view name) const;
    bool IsMemorySegmentAllocatableLocked(std::string_view name) const;
    bool HasAllocatedMemoryLocked(std::string_view name) const;
    RegionDriver* GetDriver(RegionKind kind);
    const RegionDriver* GetDriver(RegionKind kind) const;
    RegionResource* GetResource(const MountedRegion& mounted);
    const RegionResource* GetResource(const MountedRegion& mounted) const;

    mutable std::shared_mutex pool_mutex_;
    PlacementIndex placement_index_;
    RegionDriverRegistry region_drivers_;
    RegionCatalog catalog_;
    std::unordered_set<UUID, boost::hash<UUID>> capacity_accounted_region_ids_;
    std::unordered_set<std::string, TransparentStringHash, std::equal_to<>>
        fenced_drain_sources_;
    std::unordered_map<std::string, std::unordered_set<UUID, boost::hash<UUID>>,
                       TransparentStringHash, std::equal_to<>>
        retained_unmounted_names_;
    std::atomic<size_t> nof_region_count_{0};
    std::shared_ptr<StorageUsageTracker> memory_usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
    std::shared_ptr<StorageUsageTracker> nof_usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
};

}  // namespace mooncake
