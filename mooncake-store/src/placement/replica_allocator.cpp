#include "placement/replica_allocator.h"

#include <algorithm>
#include <unordered_set>

#include "local_ssd/manager.h"
#include "placement/index.h"
#include "random.h"

namespace mooncake {
namespace {

constexpr size_t kMaxRetryLimit = 100;
constexpr size_t kCandidateMultiplier = 6;
constexpr int kMaxStartDraws = 16;

struct ScoredPlacementEntry final {
    const PlacementIndex::Entry* entry;
    double score;
};

class EntryList final {
   public:
    void Clear() {
        entries_.clear();
        members_.clear();
    }

    void Add(const PlacementIndex::Entry* entry) {
        if (entry && members_.insert(entry).second) {
            entries_.push_back(entry);
        }
    }

    bool Contains(const PlacementIndex::Entry* entry) const {
        return members_.contains(entry);
    }

    bool empty() const noexcept { return entries_.empty(); }
    const PlacementIndex::Entry* front() const { return entries_.front(); }
    std::span<const PlacementIndex::Entry* const> Entries() const {
        return entries_;
    }
    auto begin() const noexcept { return entries_.begin(); }
    auto end() const noexcept { return entries_.end(); }

   private:
    // Preserve preference order; the set is only for membership queries.
    std::vector<const PlacementIndex::Entry*> entries_;
    std::unordered_set<const PlacementIndex::Entry*> members_;
};

struct PlacementScratch final {
    EntryList preferred;
    std::unordered_set<const PlacementIndex::Entry*> excluded;
    std::vector<const PlacementIndex::Entry*> used;
    std::vector<ScoredPlacementEntry> candidates;
    std::array<std::vector<const PlacementIndex::Entry*>, 4> tier_entries;
    std::vector<std::string_view> used_racks;

    bool HasUsed(const PlacementIndex::Entry* entry) const {
        return std::find(used.begin(), used.end(), entry) != used.end();
    }

    bool HasUsedRack(std::string_view rack) const {
        return std::find(used_racks.begin(), used_racks.end(), rack) !=
               used_racks.end();
    }

    void AddUsedRack(std::string_view rack) {
        if (!HasUsedRack(rack)) {
            used_racks.push_back(rack);
        }
    }

    void Clear() {
        preferred.Clear();
        excluded.clear();
        used.clear();
        candidates.clear();
        for (auto& tier : tier_entries) {
            tier.clear();
        }
        used_racks.clear();
    }
};

PlacementScratch& GetPlacementScratch() {
    thread_local PlacementScratch scratch;
    scratch.Clear();
    return scratch;
}

bool IsEntryServing(const PlacementIndex::Entry& entry) noexcept {
    return std::any_of(
        entry.candidates.begin(), entry.candidates.end(),
        [](const AllocationCandidate* c) { return c->IsServing(); });
}

bool IsEntryEligibleServing(const PlacementIndex::Entry& entry,
                            std::string_view fabric_domain) noexcept {
    return IsFabricEligible(entry.fabric, fabric_domain) &&
           IsEntryServing(entry);
}

std::unique_ptr<AllocatedBuffer> TryAllocateFromEntry(
    const PlacementIndex::Entry* entry, size_t size,
    std::span<const std::string> preferred_hca_names) {
    if (!entry || entry->candidates.empty()) {
        return nullptr;
    }
    const size_t num_candidates = entry->candidates.size();
    if (num_candidates == 1) {
        return (*entry->candidates.begin())->Allocate(size);
    }

    const size_t start_offset = randomIndex(num_candidates);
    const int tiers = preferred_hca_names.empty() ? 1 : 3;
    for (int tier = 0; tier < tiers; ++tier) {
        for (size_t i = 0; i < num_candidates; ++i) {
            const auto* candidate =
                *entry->candidates.nth((start_offset + i) % num_candidates);
            if (!preferred_hca_names.empty()) {
                const auto& allocator = candidate->allocator_handle();
                if (HcaAffinityTier(allocator
                                        ? allocator->GetLocalityHandle().get()
                                        : nullptr,
                                    preferred_hca_names) != tier) {
                    continue;
                }
            }
            if (auto buffer = candidate->Allocate(size)) [[likely]] {
                return buffer;
            }
        }
    }
    return nullptr;
}

double GetFreeRatio(const PlacementIndex::Entry& entry) {
    uint64_t total_capacity = 0;
    uint64_t total_free = 0;
    for (const auto* target : entry.candidates) {
        if (!target->IsServing()) {
            continue;
        }
        const uint64_t capacity = target->Capacity();
        const uint64_t used = target->Used();
        total_capacity += capacity;
        total_free += capacity - std::min(capacity, used);
    }
    return total_capacity == 0 ? 0.0
                               : static_cast<double>(total_free) /
                                     static_cast<double>(total_capacity);
}

size_t RandomStartIndex(std::span<const PlacementIndex::Entry* const> entries,
                        std::string_view fabric_domain) {
    size_t start = randomIndex(entries.size());
    for (int draw = 0; draw < kMaxStartDraws &&
                       !IsEntryEligibleServing(*entries[start], fabric_domain);
         ++draw) {
        start = randomIndex(entries.size());
    }
    return start;
}

struct RandomRanker final {
    static constexpr bool kRanked = false;
};

struct FreeRatioRanker final {
    static constexpr bool kRanked = true;

    double Score(const PlacementIndex::Entry* entry) const {
        return GetFreeRatio(*entry);
    }
};

struct SsdFreeRatioRanker final {
    static constexpr bool kRanked = true;

    const LocalSSDMetricsView& metrics;

    double Score(const PlacementIndex::Entry* entry) const {
        for (const auto* candidate : entry->candidates) {
            if (!candidate->IsServing()) {
                continue;
            }
            if (const auto& session = candidate->owner_session()) {
                return metrics.GetFreeRatio(session->ClientId()).value_or(1.0);
            }
        }
        return 1.0;
    }
};

bool HasExplicitPreference(const PlacementConstraints& constraints) {
    if (!constraints.preferred_segment_name.empty()) {
        return true;
    }
    return std::any_of(constraints.preferred_segment_names.begin(),
                       constraints.preferred_segment_names.end(),
                       [](const std::string& name) { return !name.empty(); });
}

bool ValidateExplicitFabricPreferences(const PlacementIndex& index,
                                       const PlacementConstraints& constraints,
                                       AllocationCandidateKind target_kind) {
    if (constraints.fabric_domain.empty()) {
        return true;
    }
    auto is_eligible = [&](std::string_view name) {
        const auto* entry = index.Find(name, target_kind);
        return entry != nullptr &&
               IsFabricEligible(entry->fabric, constraints.fabric_domain);
    };
    if (!constraints.preferred_segment_name.empty()) {
        return is_eligible(constraints.preferred_segment_name);
    }
    for (const auto& preferred : constraints.preferred_segment_names) {
        if (!preferred.empty() && !is_eligible(preferred)) {
            return false;
        }
    }
    return true;
}

void ResolveEntries(const PlacementIndex& index,
                    const PlacementConstraints& constraints,
                    AllocationCandidateKind target_kind,
                    PlacementScratch& scratch) {
    for (const auto& excluded : constraints.excluded_segment_names) {
        if (const auto* entry = index.Find(excluded, target_kind)) {
            scratch.excluded.insert(entry);
        }
    }

    if (!constraints.preferred_segment_name.empty()) {
        scratch.preferred.Add(
            index.Find(constraints.preferred_segment_name, target_kind));
    } else {
        for (const auto& preferred : constraints.preferred_segment_names) {
            if (!preferred.empty()) {
                scratch.preferred.Add(index.Find(preferred, target_kind));
            }
        }
    }
}

tl::expected<std::vector<Replica>, ErrorCode> AllocatePreferredOnly(
    const PlacementIndex& index, const ReplicaAllocationRequest& request,
    AllocationCandidateKind required_kind, PlacementScratch& scratch) {
    const auto& replicas = request.replicas;
    if (replicas.size == 0 || replicas.count == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!HasExplicitPreference(request.placement) ||
        !ValidateExplicitFabricPreferences(index, request.placement,
                                           required_kind)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (index.active_entries(required_kind).empty() ||
        scratch.preferred.empty()) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    const auto* entry = scratch.preferred.front();
    if (scratch.excluded.contains(entry) ||
        !IsEntryEligibleServing(*entry, request.placement.fabric_domain)) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    auto buffer = TryAllocateFromEntry(entry, replicas.size,
                                       request.placement.preferred_hca_names);
    if (!buffer) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    std::vector<Replica> result;
    result.reserve(1);
    result.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING,
                        replicas.type);
    return result;
}

bool TryAddReplica(const PlacementIndex::Entry* entry,
                   const ReplicaRequirements& requirements,
                   std::span<const std::string> preferred_hca_names,
                   PlacementScratch& scratch, std::vector<Replica>& result) {
    auto buffer =
        TryAllocateFromEntry(entry, requirements.size, preferred_hca_names);
    if (!buffer) {
        return false;
    }
    result.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING,
                        requirements.type);
    scratch.used.push_back(entry);
    return true;
}

void AllocatePreferredEntries(const ReplicaRequirements& requirements,
                              const PlacementConstraints& placement,
                              PlacementScratch& scratch,
                              std::vector<Replica>& result) {
    for (const auto* entry : scratch.preferred) {
        if (scratch.excluded.contains(entry) || scratch.HasUsed(entry) ||
            !IsEntryEligibleServing(*entry, placement.fabric_domain)) {
            continue;
        }
        if (TryAddReplica(entry, requirements, placement.preferred_hca_names,
                          scratch, result) &&
            result.size() == requirements.count) {
            return;
        }
    }
}

tl::expected<std::vector<Replica>, ErrorCode> AllocateWithRequester(
    const PlacementIndex& index, const ReplicaAllocationRequest& request,
    AllocationCandidateKind target_kind, PlacementScratch& scratch) {
    const auto& requirements = request.replicas;
    const auto& placement = request.placement;
    const auto& requester = *placement.requester;
    const auto active_entries = index.active_entries(target_kind);

    std::vector<Replica> result;
    result.reserve(std::min(requirements.count, active_entries.size()));

    for (const auto* entry : scratch.preferred) {
        if (scratch.excluded.contains(entry) || scratch.HasUsed(entry) ||
            !IsEntryEligibleServing(*entry, placement.fabric_domain) ||
            !entry->fabric.physical_placement) {
            continue;
        }
        if (TryAddReplica(entry, requirements, placement.preferred_hca_names,
                          scratch, result)) {
            scratch.AddUsedRack(entry->fabric.physical_placement->rack);
            if (result.size() >= requirements.count) {
                return result;
            }
        }
    }

    for (const auto* entry : active_entries) {
        if (scratch.excluded.contains(entry) || scratch.HasUsed(entry) ||
            !IsEntryEligibleServing(*entry, placement.fabric_domain) ||
            !entry->fabric.physical_placement) {
            continue;
        }
        const auto& physical = *entry->fabric.physical_placement;
        const bool same_rack = physical.rack == requester.rack;
        const bool same_gpu = physical.physical_gpu == requester.physical_gpu;
        size_t tier = 3;
        if (same_rack && same_gpu) {
            tier = physical.tray == requester.tray ? 0 : 1;
        } else if (!same_rack && same_gpu) {
            tier = 2;
        }
        scratch.tier_entries[tier].push_back(entry);
    }

    for (size_t tier = 0; tier < 4 && result.size() < requirements.count;
         ++tier) {
        if (tier == 2) {
            scratch.AddUsedRack(requester.rack);
        }
        auto& bucket = scratch.tier_entries[tier];
        if (bucket.empty()) {
            continue;
        }
        std::shuffle(bucket.begin(), bucket.end(), threadLocalRandomEngine());
        for (const auto* entry : bucket) {
            const auto& physical = *entry->fabric.physical_placement;
            if (tier >= 2 && scratch.HasUsedRack(physical.rack)) {
                continue;
            }
            if (TryAddReplica(entry, requirements,
                              placement.preferred_hca_names, scratch, result)) {
                scratch.AddUsedRack(physical.rack);
                if (result.size() >= requirements.count) {
                    break;
                }
            }
        }
    }

    if (result.empty()) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    return result;
}

template <typename Ranker>
void AllocateRankedEntries(
    std::span<const PlacementIndex::Entry* const> active_entries,
    const ReplicaAllocationRequest& request, const Ranker& ranker,
    PlacementScratch& scratch, std::vector<Replica>& result) {
    const auto& requirements = request.replicas;
    const auto& placement = request.placement;
    const size_t remaining = requirements.count - result.size();
    const size_t sample_count =
        std::min(active_entries.size(), kCandidateMultiplier * remaining);
    const size_t start =
        RandomStartIndex(active_entries, placement.fabric_domain);
    scratch.candidates.reserve(sample_count);
    size_t sampled = 0;
    for (size_t i = 0; i < active_entries.size() && sampled < sample_count;
         ++i) {
        const auto* entry = active_entries[(start + i) % active_entries.size()];
        if (!IsEntryEligibleServing(*entry, placement.fabric_domain)) {
            continue;
        }
        ++sampled;
        if (scratch.excluded.contains(entry) || scratch.HasUsed(entry)) {
            continue;
        }
        scratch.candidates.push_back({entry, ranker.Score(entry)});
    }
    std::sort(
        scratch.candidates.begin(), scratch.candidates.end(),
        [](const ScoredPlacementEntry& lhs, const ScoredPlacementEntry& rhs) {
            return lhs.score > rhs.score;
        });
    for (const auto& candidate : scratch.candidates) {
        if (TryAddReplica(candidate.entry, requirements,
                          placement.preferred_hca_names, scratch, result) &&
            result.size() == requirements.count) {
            return;
        }
    }
}

void AllocateFallbackEntries(
    std::span<const PlacementIndex::Entry* const> active_entries,
    const ReplicaAllocationRequest& request, PlacementScratch& scratch,
    std::vector<Replica>& result) {
    const auto& requirements = request.replicas;
    const auto& placement = request.placement;
    const size_t start =
        RandomStartIndex(active_entries, placement.fabric_domain);
    const size_t max_retry = std::min(kMaxRetryLimit, active_entries.size());
    size_t try_count = 0;
    for (size_t i = 0; i < active_entries.size() && try_count < max_retry &&
                       result.size() < requirements.count;
         ++i) {
        const auto* entry = active_entries[(start + i) % active_entries.size()];
        if (!IsEntryEligibleServing(*entry, placement.fabric_domain)) {
            continue;
        }
        ++try_count;
        if (scratch.excluded.contains(entry) || scratch.HasUsed(entry)) {
            continue;
        }
        TryAddReplica(entry, requirements, placement.preferred_hca_names,
                      scratch, result);
    }
}

template <typename Ranker>
tl::expected<std::vector<Replica>, ErrorCode> AllocateWithRanker(
    ScopedPlacementReadAccess& placement,
    const ReplicaAllocationRequest& request,
    AllocationCandidateKind target_kind, PlacementScratch& scratch,
    [[maybe_unused]] const Ranker& ranker) {
    const auto& index = placement.GetView();
    const auto& requirements = request.replicas;
    if (requirements.size == 0 || requirements.count == 0 ||
        !ValidateExplicitFabricPreferences(index, request.placement,
                                           target_kind)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto active_entries = index.active_entries(target_kind);
    if (active_entries.empty()) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    if (request.placement.requester.has_value()) {
        return AllocateWithRequester(index, request, target_kind, scratch);
    }

    std::vector<Replica> result;
    result.reserve(std::min(requirements.count, active_entries.size()));

    if (active_entries.size() == 1) {
        const auto* entry = active_entries.front();
        if (scratch.excluded.contains(entry) ||
            !IsEntryEligibleServing(*entry, request.placement.fabric_domain) ||
            !TryAddReplica(entry, requirements,
                           request.placement.preferred_hca_names, scratch,
                           result)) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return result;
    }

    AllocatePreferredEntries(requirements, request.placement, scratch, result);
    if (result.size() == requirements.count) {
        return result;
    }

    if (!request.host_affinity.writer_host_id.empty() &&
        request.placement.fabric_domain.empty()) {
        size_t try_count = 0;
        auto visit = [&](std::string_view name) {
            const auto* entry = index.Find(name, target_kind);
            if (!entry || scratch.preferred.Contains(entry) ||
                scratch.excluded.contains(entry) || scratch.HasUsed(entry) ||
                !IsEntryEligibleServing(*entry,
                                        request.placement.fabric_domain)) {
                return false;
            }
            ++try_count;
            const bool added = TryAddReplica(
                entry, requirements, request.placement.preferred_hca_names,
                scratch, result);
            return (added && result.size() == requirements.count) ||
                   try_count >= kMaxRetryLimit;
        };
        index.VisitHostOrderedSegmentNames(request.host_affinity.writer_host_id,
                                           request.host_affinity.object_key,
                                           std::ref(visit));
        if (result.size() == requirements.count) return result;
    }

    if constexpr (Ranker::kRanked) {
        AllocateRankedEntries(active_entries, request, ranker, scratch, result);
        if (result.size() == requirements.count) {
            return result;
        }
    }

    AllocateFallbackEntries(active_entries, request, scratch, result);
    if (result.empty()) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    return result;
}

void UpdateDiagnostics(
    std::span<const PlacementIndex::Entry* const> entries,
    const ReplicaAllocationRequest& request,
    const tl::expected<std::vector<Replica>, ErrorCode>& result,
    PlacementDiagnostics* diagnostics) {
    if (!diagnostics) {
        return;
    }
    if (result.has_value() && result->size() == request.replicas.count) {
        diagnostics->has_sufficient_active_entry_count = true;
        diagnostics->has_serving_capacity_for_size = true;
        return;
    }
    if (!result.has_value() && result.error() == ErrorCode::INVALID_PARAMS) {
        diagnostics->has_sufficient_active_entry_count = false;
        diagnostics->has_serving_capacity_for_size = false;
        return;
    }

    size_t serving_entries = 0;
    bool has_capacity = false;
    for (const auto* entry : entries) {
        if (!IsFabricEligible(entry->fabric, request.placement.fabric_domain)) {
            continue;
        }
        bool entry_serving = false;
        for (const auto* candidate : entry->candidates) {
            if (!candidate->IsServing()) {
                continue;
            }
            entry_serving = true;
            if (candidate->Capacity() >= request.replicas.size) {
                has_capacity = true;
            }
        }
        if (entry_serving) {
            ++serving_entries;
        }
        if (serving_entries >= request.replicas.count && has_capacity) {
            break;
        }
    }
    diagnostics->has_sufficient_active_entry_count =
        serving_entries >= request.replicas.count;
    diagnostics->has_serving_capacity_for_size = has_capacity;
}

// Resolve only the named entries under the placement read lock. Do not
// enter the single-entry, locality, ranking or fallback paths for strict puts.
tl::expected<std::vector<Replica>, ErrorCode> AllocateAllowedEntries(
    const PlacementIndex& index, const ReplicaAllocationRequest& request,
    AllocationCandidateKind kind, PlacementDiagnostics* diagnostics) {
    const auto& names = *request.placement.allowed_segment_names;
    if (names.empty() || !request.replicas.size || !request.replicas.count) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto& scratch = GetPlacementScratch();
    const auto excluded = request.placement.excluded_segment_names;
    bool any_resolved = false;
    for (const auto& name : names) {
        if (name.empty()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const auto* entry = index.Find(name, kind);
        if (!entry) {
            continue;
        }
        any_resolved = true;
        if (std::find(excluded.begin(), excluded.end(), name) ==
            excluded.end()) {
            scratch.preferred.Add(entry);
        }
    }
    tl::expected<std::vector<Replica>, ErrorCode> result(tl::in_place);
    AllocatePreferredEntries(request.replicas, request.placement, scratch,
                             *result);
    if (result->empty()) {
        result =
            tl::make_unexpected(any_resolved ? ErrorCode::NO_AVAILABLE_HANDLE
                                             : ErrorCode::INVALID_PARAMS);
    }
    UpdateDiagnostics(scratch.preferred.Entries(), request, result,
                      diagnostics);
    return result;
}

template <typename Ranker>
tl::expected<std::vector<Replica>, ErrorCode> AllocateUsingRanker(
    ScopedPlacementReadAccess& placement,
    const ReplicaAllocationRequest& request, PlacementDiagnostics* diagnostics,
    const Ranker& ranker) {
    const auto target_kind = request.replicas.candidate_kind;
    const auto& index = placement.GetView();
    auto& scratch = GetPlacementScratch();
    ResolveEntries(index, request.placement, target_kind, scratch);
    auto result =
        AllocateWithRanker(placement, request, target_kind, scratch, ranker);
    UpdateDiagnostics(index.active_entries(target_kind), request, result,
                      diagnostics);
    return result;
}

tl::expected<std::vector<Replica>, ErrorCode> AllocateUsingPreferences(
    ScopedPlacementReadAccess& placement,
    const ReplicaAllocationRequest& request, PlacementDiagnostics* diagnostics,
    AllocationCandidateKind required_kind) {
    const auto& index = placement.GetView();
    auto& scratch = GetPlacementScratch();
    ResolveEntries(index, request.placement, required_kind, scratch);
    auto result = AllocatePreferredOnly(index, request, required_kind, scratch);
    UpdateDiagnostics(index.active_entries(required_kind), request, result,
                      diagnostics);
    return result;
}

tl::expected<Replica, ErrorCode> AllocateFromNamedEntry(
    ScopedPlacementReadAccess& placement, size_t size,
    std::string_view segment_name, ReplicaType replica_type,
    AllocationCandidateKind kind,
    std::span<const std::string> preferred_hca_names) {
    if (size == 0 || segment_name.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto* entry = placement.GetView().Find(segment_name, kind);
    if (!entry) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    auto buffer = TryAllocateFromEntry(entry, size, preferred_hca_names);
    if (!buffer) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    return Replica(std::move(buffer), ReplicaStatus::PROCESSING, replica_type);
}

}  // namespace

tl::expected<ResolvedPlacement, ErrorCode> ResolvePlacementRequest(
    const ReplicateConfig& config) {
    std::optional<PhysicalPlacement> requester;
    if (config.requester_placement) {
        requester = *config.requester_placement;
    }
    if (config.requester_self_id && !config.requester_self_id->empty()) {
        auto parsed = PhysicalPlacement::FromSelfId(*config.requester_self_id);
        if (!parsed) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (requester && (requester->rack != parsed->rack ||
                          requester->tray != parsed->tray ||
                          requester->physical_gpu != parsed->physical_gpu)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!requester) {
            requester = std::move(parsed);
        }
    }
    std::string domain = config.fabric_domain ? *config.fabric_domain : "";
    if (requester) {
        if (!domain.empty() && !requester->fabric_domain.empty() &&
            domain != requester->fabric_domain) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (domain.empty()) {
            domain = requester->fabric_domain;
        }
        requester->fabric_domain = domain;
        if (!requester->Valid()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    if (config.fabric_domain && config.fabric_domain->empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return ResolvedPlacement{std::move(domain), std::move(requester)};
}

std::optional<double> LocalSSDMetricsView::GetFreeRatio(
    const UUID& client_id) const {
    auto usage = local_ssd_.GetUsage(client_id);
    if (!usage || usage->total_capacity_bytes <= 0) {
        return std::nullopt;
    }
    const int64_t used =
        std::clamp<int64_t>(usage->used_bytes, 0, usage->total_capacity_bytes);
    return static_cast<double>(usage->total_capacity_bytes - used) /
           static_cast<double>(usage->total_capacity_bytes);
}

template <ReplicaPlacementPolicy Policy>
tl::expected<std::vector<Replica>, ErrorCode>
ReplicaAllocator<Policy>::Allocate(ScopedPlacementReadAccess& placement,
                                   const ReplicaAllocationRequest& request,
                                   PlacementDiagnostics* diagnostics) const {
    if (request.placement.allowed_segment_names) {
        auto kind = request.replicas.candidate_kind;
        if constexpr (std::same_as<Policy, PreferredOnlyPlacementPolicy>) {
            kind = policy_.required_kind;
        }
        return AllocateAllowedEntries(placement.GetView(), request, kind,
                                      diagnostics);
    }
    if constexpr (std::same_as<Policy, PreferredOnlyPlacementPolicy>) {
        return AllocateUsingPreferences(placement, request, diagnostics,
                                        policy_.required_kind);
    } else if constexpr (std::same_as<Policy, FreeRatioFirstPlacementPolicy>) {
        return AllocateUsingRanker(placement, request, diagnostics,
                                   FreeRatioRanker{});
    } else if constexpr (std::same_as<Policy,
                                      SsdFreeRatioFirstPlacementPolicy>) {
        return AllocateUsingRanker(placement, request, diagnostics,
                                   SsdFreeRatioRanker{policy_.metrics});
    } else {
        return AllocateUsingRanker(placement, request, diagnostics,
                                   RandomRanker{});
    }
}

template <ReplicaPlacementPolicy Policy>
tl::expected<Replica, ErrorCode> ReplicaAllocator<Policy>::AllocateFrom(
    ScopedPlacementReadAccess& placement, size_t size,
    std::string_view segment_name, ReplicaType replica_type,
    std::span<const std::string> preferred_hca_names) const {
    constexpr bool preferred_only =
        std::same_as<Policy, PreferredOnlyPlacementPolicy>;
    if constexpr (preferred_only) {
        return AllocateFromNamedEntry(placement, size, segment_name,
                                      replica_type, policy_.required_kind,
                                      preferred_hca_names);
    } else {
        return AllocateFromNamedEntry(
            placement, size, segment_name, replica_type,
            AllocationCandidateKind::NATIVE, preferred_hca_names);
    }
}

template class ReplicaAllocator<RandomPlacementPolicy>;
template class ReplicaAllocator<FreeRatioFirstPlacementPolicy>;
template class ReplicaAllocator<SsdFreeRatioFirstPlacementPolicy>;
template class ReplicaAllocator<PreferredOnlyPlacementPolicy>;

}  // namespace mooncake
