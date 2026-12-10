#pragma once

#include <concepts>
#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "placement/candidate.h"
#include "replica.h"
#include "types.h"

namespace mooncake {

class LocalSsdManager;
class ScopedPlacementReadAccess;

class LocalSSDMetricsView final {
   public:
    explicit LocalSSDMetricsView(const LocalSsdManager& local_ssd)
        : local_ssd_(local_ssd) {}

    std::optional<double> GetFreeRatio(const UUID& client_id) const;

   private:
    const LocalSsdManager& local_ssd_;
};

struct ReplicaRequirements final {
    size_t size{0};
    size_t count{1};
    ReplicaType type{ReplicaType::MEMORY};
    AllocationCandidateKind candidate_kind{AllocationCandidateKind::NATIVE};
};

struct PlacementConstraints final {
    std::string_view preferred_segment_name;
    std::span<const std::string> preferred_segment_names;
    std::span<const std::string> excluded_segment_names;
    std::span<const std::string> preferred_hca_names;
    std::string_view fabric_domain;
    std::optional<PhysicalPlacement> requester;
};

struct HostAffinity final {
    std::string_view writer_host_id;
    std::string_view object_key;
};

struct ReplicaAllocationRequest final {
    ReplicaRequirements replicas;
    PlacementConstraints placement;
    HostAffinity host_affinity;
};

struct PlacementDiagnostics final {
    bool has_sufficient_active_entry_count{false};
    bool has_serving_capacity_for_size{false};
};

struct ResolvedPlacement final {
    std::string fabric_domain;
    std::optional<PhysicalPlacement> requester;
};

tl::expected<ResolvedPlacement, ErrorCode> ResolvePlacementRequest(
    const ReplicateConfig& config);

struct RandomPlacementPolicy final {};
struct FreeRatioFirstPlacementPolicy final {};
struct LocalFirstPlacementPolicy final {};

struct PreferredOnlyPlacementPolicy final {
    explicit PreferredOnlyPlacementPolicy(AllocationCandidateKind required_kind)
        : required_kind(required_kind) {}

    AllocationCandidateKind required_kind;
};

struct SsdFreeRatioFirstPlacementPolicy final {
    explicit SsdFreeRatioFirstPlacementPolicy(LocalSSDMetricsView metrics_view)
        : metrics(std::move(metrics_view)) {}

    LocalSSDMetricsView metrics;
};

template <typename Policy>
concept ReplicaPlacementPolicy =
    std::same_as<Policy, RandomPlacementPolicy> ||
    std::same_as<Policy, FreeRatioFirstPlacementPolicy> ||
    std::same_as<Policy, SsdFreeRatioFirstPlacementPolicy> ||
    std::same_as<Policy, LocalFirstPlacementPolicy> ||
    std::same_as<Policy, PreferredOnlyPlacementPolicy>;

template <ReplicaPlacementPolicy Policy>
class ReplicaAllocator final {
   public:
    explicit ReplicaAllocator(Policy policy) : policy_(std::move(policy)) {}

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        ScopedPlacementReadAccess& placement,
        const ReplicaAllocationRequest& request,
        PlacementDiagnostics* diagnostics = nullptr) const;

    // Allocates only in the named segment. PreferredOnly uses its required
    // kind; other policies use native memory. No segment or kind fallback.
    tl::expected<Replica, ErrorCode> AllocateFrom(
        ScopedPlacementReadAccess& placement, size_t size,
        std::string_view segment_name,
        ReplicaType replica_type = ReplicaType::MEMORY,
        std::span<const std::string> preferred_hca_names = {}) const;

    static constexpr bool UsesHostAffinity() noexcept {
        return std::same_as<Policy, LocalFirstPlacementPolicy>;
    }

   private:
    Policy policy_;
};

extern template class ReplicaAllocator<RandomPlacementPolicy>;
extern template class ReplicaAllocator<FreeRatioFirstPlacementPolicy>;
extern template class ReplicaAllocator<SsdFreeRatioFirstPlacementPolicy>;
extern template class ReplicaAllocator<LocalFirstPlacementPolicy>;
extern template class ReplicaAllocator<PreferredOnlyPlacementPolicy>;

inline RandomPlacementPolicy MakeNoFPlacementPolicy(
    const SsdFreeRatioFirstPlacementPolicy&) {
    return {};
}

inline RandomPlacementPolicy MakeNoFPlacementPolicy(
    const PreferredOnlyPlacementPolicy&) {
    return {};
}

template <ReplicaPlacementPolicy Policy>
Policy MakeNoFPlacementPolicy(const Policy& memory_policy) {
    return memory_policy;
}

}  // namespace mooncake
