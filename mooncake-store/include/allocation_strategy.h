#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <iterator>
#include <time.h>
#include <ylt/util/tl/expected.hpp>

#include "segment_allocator_registration.h"
#include "replica.h"
#include "types.h"
#include "random.h"

namespace mooncake {

class LocalSsdManager;
class ScopedAllocatorAccess;
class ScopedSegmentAccess;

/**
 * @brief A container for managing valid allocators.
 *
 * @note Thread safety: External synchronization is required for thread-safe
 * usage of this class. In this codebase, thread safety is provided by
 * `SegmentManager`'s `segment_mutex_`.
 */
class AllocatorManager {
   public:
    AllocatorManager() = default;
    ~AllocatorManager() = default;

    // Request-local preference on the existing allocator snapshot.
    void SetHcaAffinity(std::vector<std::string> names) {
        preferred_hcas_ = std::move(names);
    }
    const std::vector<std::string>& GetHcaAffinity() const {
        return preferred_hcas_;
    }

    // Copy-construct disallowed.
    AllocatorManager(const AllocatorManager&) = delete;
    AllocatorManager& operator=(const AllocatorManager&) = delete;

    // Move-construct allowed.
    AllocatorManager(AllocatorManager&&) = default;
    AllocatorManager& operator=(AllocatorManager&&) = default;

    /**
     * @brief Add an allocator of segment `name` into the manager.
     * @param name the name of the segment
     * @param allocator the buffer allocator to add for the segment
     */
    std::shared_ptr<SegmentAllocatorRegistration> addAllocator(
        const std::string& name,
        const std::shared_ptr<BufferAllocatorBase>& allocator) {
        return addAllocator(name, allocator, nullptr);
    }

    std::shared_ptr<SegmentAllocatorRegistration> addAllocator(
        const std::string& name,
        const std::shared_ptr<BufferAllocatorBase>& allocator,
        ClientSessionSharedPtr owner_session) {
        auto registration = std::shared_ptr<SegmentAllocatorRegistration>(
            new SegmentAllocatorRegistration(
                allocator, SegmentLifetime(std::move(owner_session))));
        addRegistration(name, registration);
        return registration;
    }

    /**
     * @brief Remove an allocator of segment `name` from the manager. This
     *        also removes the name if there are no allocators after the
     *        removal.
     * @param name the name of the segment
     * @param registration the allocator registration to remove
     * @return true if the registration is removed, false if it does not exist
     */
    bool removeAllocator(
        const std::string& name,
        const std::shared_ptr<SegmentAllocatorRegistration>& registration) {
        auto it = allocators_.find(name);
        if (it == allocators_.end()) {
            return false;
        }

        bool registration_removed = false;
        auto registration_it =
            std::find(it->second.begin(), it->second.end(), registration);
        if (registration_it != it->second.end()) {
            it->second.erase(registration_it);
            registration_removed = true;
        }

        if (it->second.empty()) {
            allocators_.erase(name);
            segment_metadata_.erase(name);
            auto name_it = std::find(names_.begin(), names_.end(), name);
            if (name_it != names_.end()) {
                std::swap(*name_it, names_.back());
                names_.pop_back();
            }
        }

        return registration_removed;
    }

    struct RegistrationReplacement {
        std::string name;
        std::shared_ptr<SegmentAllocatorRegistration> expected;
        std::shared_ptr<SegmentAllocatorRegistration> replacement;
    };

    bool replaceRegistrations(
        const std::vector<RegistrationReplacement>& replacements) {
        // Slot addresses remain stable: validation never resizes the per-name
        // vectors, and commit only overwrites their elements.
        std::vector<std::shared_ptr<SegmentAllocatorRegistration>*> targets;
        targets.reserve(replacements.size());
        for (const auto& replacement : replacements) {
            auto it = allocators_.find(replacement.name);
            if (it == allocators_.end() || !replacement.replacement) {
                return false;
            }
            auto target = std::find(it->second.begin(), it->second.end(),
                                    replacement.expected);
            if (target == it->second.end()) {
                return false;
            }
            auto* slot = std::addressof(*target);
            if (std::find(targets.begin(), targets.end(), slot) !=
                targets.end()) {
                return false;
            }
            targets.push_back(slot);
        }
        for (size_t i = 0; i < replacements.size(); ++i) {
            *targets[i] = replacements[i].replacement;
        }
        return true;
    }

    AllocatorManager Snapshot(
        const std::unordered_map<std::string, UUID>* owners = nullptr) const {
        AllocatorManager snapshot;
        snapshot.names_ = names_;
        snapshot.allocators_ = allocators_;
        snapshot.segment_metadata_ = segment_metadata_;
        snapshot.preferred_hcas_ = preferred_hcas_;
        if (owners) {
            snapshot.owner_by_name_ = *owners;
        }
        return snapshot;
    }

    void SetSegmentMetadata(const Segment& segment) {
        segment_metadata_[segment.name] = segment;
    }
    const Segment* GetSegmentMetadata(const std::string& name) const {
        auto it = segment_metadata_.find(name);
        return it == segment_metadata_.end() ? nullptr : &it->second;
    }

    bool IsFabricEligible(const std::string& name,
                          const std::string& domain) const {
        const auto* segment = GetSegmentMetadata(name);
        const bool mnnvl = segment && segment->protocol == "mnnvl";
        return domain.empty()
                   ? !mnnvl
                   : mnnvl && segment->physical_placement &&
                         segment->physical_placement->Valid() &&
                         segment->physical_placement->fabric_domain == domain;
    }

    // Explicit copies/moves have no requester config. Derive eligibility from
    // the source segment and never cross between MNNVL and other transports.
    static bool CanCopyWithinFabric(const Segment& source,
                                    const Segment& target) {
        const bool source_mnnvl = source.protocol == "mnnvl";
        const bool target_mnnvl = target.protocol == "mnnvl";
        if (!source_mnnvl || !target_mnnvl)
            return !source_mnnvl && !target_mnnvl;
        return source.physical_placement &&
               source.physical_placement->Valid() &&
               target.physical_placement &&
               target.physical_placement->Valid() &&
               source.physical_placement->fabric_domain ==
                   target.physical_placement->fabric_domain;
    }
    bool CanCopyWithinFabric(const std::string& source,
                             const std::string& target) const {
        const auto* src = GetSegmentMetadata(source);
        const auto* tgt = GetSegmentMetadata(target);
        // Unknown identity is not evidence of a legacy/non-MNNVL source.
        return src && tgt && CanCopyWithinFabric(*src, *tgt);
    }

    // Produces a restricted snapshot, including getAllocators/AllocateFrom.
    // Merely excluding fallback names would leave explicit preferences open.
    AllocatorManager FilterForFabric(const std::string& domain) const {
        auto result = Snapshot(&owner_by_name_);
        for (const auto& name : names_) {
            if (!IsFabricEligible(name, domain)) {
                result.allocators_.erase(name);
                result.segment_metadata_.erase(name);
                result.owner_by_name_.erase(name);
            }
        }
        std::erase_if(result.names_, [&](const auto& name) {
            return !result.allocators_.contains(name);
        });
        return result;
    }

    [[nodiscard]] std::optional<UUID> GetOwnerClientId(
        const std::string& name) const {
        const auto owner = owner_by_name_.find(name);
        return owner == owner_by_name_.end()
                   ? std::nullopt
                   : std::optional<UUID>(owner->second);
    }

    /**
     * @brief Get the names of all segments. This returns a vector of the
     *        names so that we can randomly pick a segment without traversing.
     * @return a vector of names of all mounted segments
     */
    const std::vector<std::string>& getNames() const { return names_; }

    // A segment is serving while any of its registrations is.
    [[nodiscard]] bool isServing(const std::string& name) const {
        const auto it = allocators_.find(name);
        return it != allocators_.end() &&
               std::any_of(it->second.begin(), it->second.end(),
                           [](const auto& registration) {
                               return registration->IsAllocatable();
                           });
    }

    [[nodiscard]] std::vector<std::string> getServingNames() const {
        std::vector<std::string> serving_names;
        serving_names.reserve(names_.size());
        for (const auto& name : names_) {
            if (isServing(name)) {
                serving_names.push_back(name);
            }
        }
        return serving_names;
    }

    // Like getServingNames().size() >= min_count, without materializing names.
    // Registration serving state is still observed on the retained snapshot.
    [[nodiscard]] bool hasEnoughServingNames(size_t min_count) const {
        if (min_count == 0) {
            return true;
        }
        size_t count = 0;
        for (const auto& name : names_) {
            if (isServing(name) && ++count == min_count) {
                return true;
            }
        }
        return false;
    }

    /**
     * @brief Get allocator registrations belonging to the given segment name.
     * @return a vector of registrations belonging to the segment name
     */
    const std::vector<std::shared_ptr<SegmentAllocatorRegistration>>*
    getAllocators(const std::string& name) const {
        auto it = allocators_.find(name);
        if (it != allocators_.end()) {
            return &it->second;
        } else {
            return nullptr;
        }
    }

   private:
    void addRegistration(
        const std::string& name,
        const std::shared_ptr<SegmentAllocatorRegistration>& registration) {
        if (!allocators_.contains(name)) {
            names_.push_back(name);
        }
        allocators_[name].push_back(registration);
    }

    // Name array for randomly picking allocators.
    std::vector<std::string> names_;
    // Segment name to allocator registrations mapping.
    std::unordered_map<
        std::string, std::vector<std::shared_ptr<SegmentAllocatorRegistration>>>
        allocators_;
    std::unordered_map<std::string, UUID> owner_by_name_;
    std::vector<std::string> preferred_hcas_;
    std::unordered_map<std::string, Segment> segment_metadata_;
    friend class ScopedSegmentAccess;
};

/**
 * @brief Abstract interface for allocation strategy, responsible for
 *        allocating a slice (with one or more replicas) using available
 *        BufferAllocators.
 *
 * The allocation strategy follows best-effort semantics: if the requested
 * number of replicas cannot be fully satisfied due to resource constraints,
 * it will allocate as many replicas as possible rather than failing entirely.
 * Only returns an error if no replicas can be allocated at all.
 */
class AllocationStrategy {
   public:
    virtual ~AllocationStrategy() = default;

    struct ResolvedPlacement {
        std::string fabric_domain;
        std::optional<PhysicalPlacement> requester;
    };
    static tl::expected<ResolvedPlacement, ErrorCode> ResolvePlacement(
        const ReplicateConfig& config);

    // Request-scoped fabric eligibility and physical locality. Other storage
    // classes and requests without physical placement retain their strategy.
    tl::expected<std::vector<Replica>, ErrorCode> AllocateForRequest(
        const AllocatorManager& manager, size_t length,
        const ReplicateConfig& config,
        const std::vector<std::string>& preferred_segments);

    /**
     * @brief Allocates a slice across the requested number of replicas
     *        using best-effort semantics.
     *
     * The allocation follows best-effort semantics: if the full requested
     * replica count cannot be satisfied, the method will allocate as many
     * replicas as possible across different segments. For each slice, replicas
     * are guaranteed to be placed on different segments to ensure redundancy.
     *
     * @param allocator_manager The allocator manager that manages the
     *                          allocators to use
     * @param slice_length Length of the slice to be allocated
     * @param replica_num Number of replicas to allocate
     * @param preferred_segments Preferred segments to allocate buffers from
     * @param excluded_segments Excluded segments that should not allocate
     * buffers from
     * @return tl::expected<std::vector<Replica>, ErrorCode> containing
     *         allocated replicas.
     *         - On success: vector of allocated replicas (may be fewer than
     *           requested due to resource constraints, but at least 1)
     *         - On failure: ErrorCode::NO_AVAILABLE_HANDLE if no replicas can
     *           be allocated, ErrorCode::INVALID_PARAMS for invalid
     *           configuration
     */
    virtual tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) = 0;

    virtual tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const ScopedAllocatorAccess& placement, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY);

    /**
     * @brief Allocate one replica from the specified segment.
     *
     * @param allocator_manager The allocator manager that manages the
     *                          allocators to use
     * @param slice_length Length of the slice to be allocated
     * @param segment_name The name of the segment to allocate the replica from
     * @return tl::expected<Replica, ErrorCode> containing the allocated replica
     *         on success, or ErrorCode specifying the failure reason:
     *         - ErrorCode::SEGMENT_NOT_FOUND if the segment does not exist
     *         - ErrorCode::NO_AVAILABLE_HANDLE if the segment does not have
     *           enough space
     *         - ErrorCode::INVALID_PARAMS if configuration invalid
     */
    virtual tl::expected<Replica, ErrorCode> AllocateFrom(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const std::string& segment_name) = 0;
};

/**
 * @brief Random batch allocation strategy with local preference and
 *        replication guarantees support using best-effort semantics.
 *
 * This strategy ensures that for each slice, its replicas are placed in
 * different segments. Different slices may use the same segments.
 *
 * Best-effort behavior:
 * - Attempts to allocate the requested number of replicas
 * - If insufficient segments are available, allocates as many replicas as
 *   possible (limited by the number of available segments)
 * - Only fails if no replicas can be allocated at all
 * - Preferred segment allocation is attempted first if specified
 */
class RandomAllocationStrategy : public AllocationStrategy {
   public:
    RandomAllocationStrategy() = default;

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) override {
        // Validate input parameters
        if (slice_length == 0 || replica_num == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Check available segments.
        const auto& names = allocator_manager.getNames();
        if (names.empty()) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        std::vector<Replica> replicas;
        replicas.reserve(replica_num);

        // Fast path: single segment case
        if (names.size() == 1) {
            if (excluded_segments.contains(names[0])) {
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }

            auto buffer =
                allocateSingle(allocator_manager, names[0], slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                return replicas;
            }
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        std::set<std::string> used_segments;

        // Try preferred segments first if specified
        for (auto& preferred_segment : preferred_segments) {
            if (excluded_segments.contains(preferred_segment) ||
                used_segments.contains(preferred_segment)) {
                // Skip excluded and used segments
                continue;
            }

            auto buffer = allocateSingle(allocator_manager, preferred_segment,
                                         slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                if (replicas.size() == replica_num) {
                    return replicas;
                }

                // Add preferred segment to used_segments on allocation success
                used_segments.insert(preferred_segment);
            }
        }

        // If replica_num is not satisfied, allocate the remaining replicas
        // randomly. Non-serving segments are skipped here instead of building
        // the serving list, which would check every segment per allocation;
        // they do not count toward the retry limit.
        const size_t start_idx = randomStartIndex(allocator_manager, names);
        size_t try_count = 0;

        for (size_t i = 0; i < names.size() && replicas.size() < replica_num &&
                           try_count < kMaxRetryLimit;
             ++i) {
            const auto& name = names[(start_idx + i) % names.size()];
            if (!allocator_manager.isServing(name)) {
                continue;
            }
            try_count++;

            // Skip excluded and used segments
            if (excluded_segments.contains(name) ||
                used_segments.contains(name)) {
                continue;
            }

            auto buffer = allocateSingle(allocator_manager, name, slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                // Nit: no need to insert name into used_segments here
                // because we only traverse all names once, thus there is no
                // chance to try allocating from a segment for the second time.
            }
        }

        // Return allocated replicas (may be fewer than requested)
        if (replicas.empty()) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return replicas;
    }

    tl::expected<Replica, ErrorCode> AllocateFrom(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const std::string& segment_name) {
        // Validate input parameters
        if (slice_length == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Check segment existence
        if (allocator_manager.getAllocators(segment_name) == nullptr) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }

        auto buffer =
            allocateSingle(allocator_manager, segment_name, slice_length);
        if (buffer == nullptr) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        return Replica{std::move(buffer), ReplicaStatus::PROCESSING};
    }

    std::unique_ptr<AllocatedBuffer> allocateSingle(
        const AllocatorManager& allocator_manager, const std::string& name,
        const size_t slice_length) {
        const auto allocators = allocator_manager.getAllocators(name);
        if (allocators == nullptr || allocators->size() == 0) {
            return nullptr;
        }

        const auto num_segs = allocators->size();
        if (num_segs == 1) {
            // Fast path for single segment
            return (*allocators)[0]->Allocate(slice_length);
        }

        // Randomly select a start point to distribute
        // allocations across all segments
        // Select a start segment to place the replica.
        size_t seg_offset = randomIndex(num_segs);
        const auto& preferred_hca_names = allocator_manager.GetHcaAffinity();
        const int tiers = preferred_hca_names.empty() ? 1 : 3;
        for (int tier = 0; tier < tiers; ++tier) {
            for (size_t i = 0; i < num_segs; ++i) {
                const auto& registration =
                    (*allocators)[(i + seg_offset) % num_segs];
                if (!preferred_hca_names.empty()) {
                    const auto& allocator = registration->GetAllocator();
                    if (HcaAffinityTier(
                            allocator ? allocator->GetLocalityHandle().get()
                                      : nullptr,
                            preferred_hca_names) != tier) {
                        continue;
                    }
                }
                if (auto buffer = registration->Allocate(slice_length)) {
                    return buffer;
                }
            }
        }

        return nullptr;
    }

   protected:
    // Draws again on a non-serving segment, so the serving segment right after
    // a run of them is not more likely to come first.
    static size_t randomStartIndex(const AllocatorManager& allocator_manager,
                                   const std::vector<std::string>& names) {
        size_t start_idx = randomIndex(names.size());
        for (int draw = 0; draw < kMaxStartDraws &&
                           !allocator_manager.isServing(names[start_idx]);
             ++draw) {
            start_idx = randomIndex(names.size());
        }
        return start_idx;
    }

   private:
    static constexpr size_t kMaxRetryLimit = 100;
    static constexpr int kMaxStartDraws = 16;
};

/**
 * @brief Shared sampled-and-ranked placement algorithm.
 *
 * Derived strategies provide only the score for each candidate segment.
 */
class RankedAllocationStrategy : public RandomAllocationStrategy {
   protected:
    template <typename ScoreFn>
    tl::expected<std::vector<Replica>, ErrorCode> AllocateRanked(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num,
        const std::vector<std::string>& preferred_segments,
        const std::set<std::string>& excluded_segments,
        const ReplicaType replica_type, ScoreFn&& score) {
        if (slice_length == 0 || replica_num == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        const auto& names = allocator_manager.getNames();
        if (names.empty()) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        std::vector<Replica> replicas;
        replicas.reserve(replica_num);
        std::set<std::string> used_segments;

        for (const auto& preferred_segment : preferred_segments) {
            if (excluded_segments.contains(preferred_segment) ||
                used_segments.contains(preferred_segment)) {
                continue;
            }
            auto buffer = allocateSingle(allocator_manager, preferred_segment,
                                         slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                used_segments.insert(preferred_segment);
                if (replicas.size() == replica_num) {
                    return replicas;
                }
            }
        }

        const size_t remaining = replica_num - replicas.size();
        const size_t sample_count = kCandidateMultiplier * remaining;
        const size_t start_idx = randomStartIndex(allocator_manager, names);

        struct Candidate {
            size_t name_idx;
            double score;
        };
        std::vector<Candidate> candidates;
        candidates.reserve(std::min(sample_count, names.size()));
        size_t sampled = 0;
        // Non-serving segments do not take a sample slot.
        for (size_t i = 0; i < names.size() && sampled < sample_count; ++i) {
            const size_t idx = (start_idx + i) % names.size();
            const auto& name = names[idx];
            if (!allocator_manager.isServing(name)) {
                continue;
            }
            ++sampled;
            if (excluded_segments.contains(name) ||
                used_segments.contains(name)) {
                continue;
            }
            candidates.push_back({idx, score(name)});
        }

        std::sort(candidates.begin(), candidates.end(),
                  [](const Candidate& lhs, const Candidate& rhs) {
                      return lhs.score > rhs.score;
                  });
        for (const auto& candidate : candidates) {
            if (replicas.size() >= replica_num) {
                break;
            }
            const auto& name = names[candidate.name_idx];
            auto buffer = allocateSingle(allocator_manager, name, slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                used_segments.insert(name);
            }
        }

        if (replicas.size() >= replica_num) {
            return replicas;
        }

        const size_t fallback_idx = randomIndex(names.size());
        size_t try_count = 0;
        for (size_t i = 0; i < names.size() && replicas.size() < replica_num &&
                           try_count < kMaxRetryLimit;
             ++i) {
            const auto& name = names[(fallback_idx + i) % names.size()];
            if (!allocator_manager.isServing(name)) {
                continue;
            }
            ++try_count;
            if (excluded_segments.contains(name) ||
                used_segments.contains(name)) {
                continue;
            }
            auto buffer = allocateSingle(allocator_manager, name, slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                used_segments.insert(name);
            }
        }

        if (replicas.empty()) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return replicas;
    }

   private:
    static constexpr size_t kMaxRetryLimit = 100;
    static constexpr size_t kCandidateMultiplier = 6;
};

class FreeRatioFirstAllocationStrategy final : public RankedAllocationStrategy {
   public:
    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) override {
        return AllocateRanked(
            allocator_manager, slice_length, replica_num, preferred_segments,
            excluded_segments, replica_type, [&](const std::string& name) {
                return GetSegmentFreeRatio(allocator_manager, name);
            });
    }

   private:
    static double GetSegmentFreeRatio(const AllocatorManager& allocator_manager,
                                      const std::string& name) {
        const auto* allocators = allocator_manager.getAllocators(name);
        if (!allocators || allocators->empty()) {
            return 0.0;
        }

        uint64_t total_capacity = 0;
        uint64_t total_free = 0;
        for (const auto& registration : *allocators) {
            if (!registration->IsAllocatable()) {
                continue;
            }
            const auto& buffer_allocator = registration->GetAllocator();
            if (!buffer_allocator) {
                continue;
            }
            const auto capacity =
                static_cast<uint64_t>(buffer_allocator->capacity());
            total_capacity += capacity;
            total_free +=
                capacity - static_cast<uint64_t>(buffer_allocator->size());
        }
        if (total_capacity == 0) {
            return 0.0;
        }
        return static_cast<double>(total_free) /
               static_cast<double>(total_capacity);
    }
};

/**
 * @brief Capacity-aware power-of-two-choices allocation strategy.
 *
 * Each replica samples two distinct eligible segments uniformly. The segment
 * with the higher free-space ratio wins; when the ratios differ by less than
 * one percentage point, the segment with more absolute free bytes wins. This
 * keeps utilization balanced across heterogeneous capacities without sending
 * every write to a newly mounted empty segment.
 */
class CapacityAwareP2CAllocationStrategy final
    : public RandomAllocationStrategy {
   public:
    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) override {
        if (slice_length == 0 || replica_num == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        const auto& names = allocator_manager.getNames();
        if (names.empty()) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        std::vector<Replica> replicas;
        replicas.reserve(replica_num);
        std::set<std::string> used_segments;

        for (const auto& preferred_segment : preferred_segments) {
            if (excluded_segments.contains(preferred_segment) ||
                used_segments.contains(preferred_segment)) {
                continue;
            }
            auto buffer = allocateSingle(allocator_manager, preferred_segment,
                                         slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                used_segments.insert(preferred_segment);
                if (replicas.size() == replica_num) {
                    return replicas;
                }
            }
        }

        while (replicas.size() < replica_num) {
            std::vector<size_t> eligible;
            eligible.reserve(names.size());
            for (size_t index = 0; index < names.size(); ++index) {
                const auto& name = names[index];
                if (!excluded_segments.contains(name) &&
                    !used_segments.contains(name)) {
                    eligible.push_back(index);
                }
            }
            if (eligible.empty()) {
                break;
            }

            bool allocated = false;
            const size_t max_trials =
                std::min(kMaxP2CTrials, (eligible.size() + 1) / 2);
            for (size_t trial = 0;
                 trial < max_trials && !eligible.empty() && !allocated;
                 ++trial) {
                const size_t first_position = randomIndex(eligible.size());
                size_t second_position = first_position;
                if (eligible.size() > 1) {
                    second_position = randomIndex(eligible.size() - 1);
                    if (second_position >= first_position) {
                        ++second_position;
                    }
                }

                const size_t first_index = eligible[first_position];
                const size_t second_index = eligible[second_position];
                const bool first_wins =
                    first_index == second_index ||
                    PreferFirst(allocator_manager, names[first_index],
                                names[second_index]);
                const size_t winner_index =
                    first_wins ? first_index : second_index;
                const size_t runner_up_index =
                    first_wins ? second_index : first_index;

                auto buffer = allocateSingle(allocator_manager,
                                             names[winner_index], slice_length);
                size_t allocated_index = winner_index;
                if (!buffer && runner_up_index != winner_index) {
                    buffer =
                        allocateSingle(allocator_manager,
                                       names[runner_up_index], slice_length);
                    allocated_index = runner_up_index;
                }
                if (buffer) {
                    replicas.emplace_back(std::move(buffer),
                                          ReplicaStatus::PROCESSING,
                                          replica_type);
                    used_segments.insert(names[allocated_index]);
                    allocated = true;
                    break;
                }

                RemoveEligiblePosition(
                    eligible, std::max(first_position, second_position));
                if (first_position != second_position) {
                    RemoveEligiblePosition(
                        eligible, std::min(first_position, second_position));
                }
            }

            if (!allocated) {
                break;
            }
        }

        if (replicas.size() >= replica_num) {
            return replicas;
        }

        size_t fallback_index = randomIndex(names.size());
        // Reaching this path means the sampled candidates were full. Walk the
        // complete segment list so scale-out can use remaining capacity even
        // when the cluster contains more than Random's normal retry limit.
        const size_t max_retry = names.size();
        for (size_t retry = 0;
             retry < max_retry && replicas.size() < replica_num; ++retry) {
            const auto& name = names[fallback_index % names.size()];
            ++fallback_index;
            if (excluded_segments.contains(name) ||
                used_segments.contains(name)) {
                continue;
            }
            auto buffer = allocateSingle(allocator_manager, name, slice_length);
            if (buffer) {
                replicas.emplace_back(std::move(buffer),
                                      ReplicaStatus::PROCESSING, replica_type);
                used_segments.insert(name);
            }
        }

        if (replicas.empty()) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return replicas;
    }

   private:
    struct SegmentLoad {
        uint64_t capacity = 0;
        uint64_t free_bytes = 0;
        double free_ratio = 0.0;
    };

    static constexpr size_t kMaxP2CTrials = 4;
    static constexpr double kFreeRatioEpsilon = 0.01;

    static void RemoveEligiblePosition(std::vector<size_t>& eligible,
                                       size_t position) {
        eligible[position] = eligible.back();
        eligible.pop_back();
    }

    static SegmentLoad GetSegmentLoad(const AllocatorManager& allocator_manager,
                                      const std::string& name) {
        SegmentLoad load;
        const auto* allocators = allocator_manager.getAllocators(name);
        if (!allocators) {
            return load;
        }
        for (const auto& allocator : *allocators) {
            if (!allocator) {
                continue;
            }
            const auto capacity = static_cast<uint64_t>(allocator->capacity());
            const auto used = static_cast<uint64_t>(allocator->size());
            load.capacity += capacity;
            load.free_bytes += capacity > used ? capacity - used : 0;
        }
        if (load.capacity > 0) {
            load.free_ratio = static_cast<double>(load.free_bytes) /
                              static_cast<double>(load.capacity);
        }
        return load;
    }

    static bool PreferFirst(const AllocatorManager& allocator_manager,
                            const std::string& first,
                            const std::string& second) {
        const auto first_load = GetSegmentLoad(allocator_manager, first);
        const auto second_load = GetSegmentLoad(allocator_manager, second);
        const double ratio_difference =
            first_load.free_ratio - second_load.free_ratio;
        if (ratio_difference > kFreeRatioEpsilon) {
            return true;
        }
        if (ratio_difference < -kFreeRatioEpsilon) {
            return false;
        }
        return first_load.free_bytes > second_load.free_bytes;
    }
};

class SsdFreeRatioFirstAllocationStrategy final
    : public RankedAllocationStrategy {
   public:
    explicit SsdFreeRatioFirstAllocationStrategy(
        const LocalSsdManager& local_ssd)
        : local_ssd_(local_ssd) {}

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const ScopedAllocatorAccess& placement, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) override;

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) override;

   private:
    const LocalSsdManager& local_ssd_;
};

class CxlAllocationStrategy : public AllocationStrategy {
   public:
    CxlAllocationStrategy() = default;
    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments =
            std::vector<std::string>(),
        const std::set<std::string>& excluded_segments =
            std::set<std::string>(),
        const ReplicaType replica_type = ReplicaType::MEMORY) override {
        if (slice_length == 0 || replica_num == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        if (preferred_segments.empty()) {
            LOG(ERROR) << "Preferred_segments is empty.";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        const std::string& cxl_segment_name = preferred_segments[0];

        VLOG(1) << "Do cxl allocate, overwritten segment=" << cxl_segment_name;

        const auto cxl_allocators =
            allocator_manager.getAllocators(cxl_segment_name);

        if (cxl_allocators == nullptr || cxl_allocators->size() == 0) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        std::vector<Replica> replicas;
        replicas.reserve(replica_num);

        std::unique_ptr<AllocatedBuffer> buffer;
        for (const auto& registration : *cxl_allocators) {
            if (registration->IsAllocatable()) {
                buffer = registration->Allocate(slice_length);
                if (buffer) {
                    break;
                }
            }
        }
        if (!buffer) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }

        buffer->change_to_cxl(cxl_segment_name);
        replicas.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING,
                              replica_type);

        VLOG(1) << "Successfully allocated " << replicas.size()
                << " CXL replica.";
        return replicas;
    }

    tl::expected<Replica, ErrorCode> AllocateFrom(
        const AllocatorManager& allocator_manager, const size_t slice_length,
        const std::string& segment_name) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
};

/**
 * @brief Factory function to create allocation strategy based on type
 */
inline std::shared_ptr<AllocationStrategy> CreateAllocationStrategy(
    AllocationStrategyType type, const LocalSsdManager& local_ssd) {
    switch (type) {
        case AllocationStrategyType::RANDOM:
            return std::make_shared<RandomAllocationStrategy>();
        case AllocationStrategyType::FREE_RATIO_FIRST:
            return std::make_shared<FreeRatioFirstAllocationStrategy>();
        case AllocationStrategyType::CXL:
            return std::make_shared<CxlAllocationStrategy>();
        case AllocationStrategyType::SSD_FREE_RATIO_FIRST:
            return std::make_shared<SsdFreeRatioFirstAllocationStrategy>(
                local_ssd);
        case AllocationStrategyType::LOCAL_FIRST:
            return std::make_shared<RandomAllocationStrategy>();
        case AllocationStrategyType::CAPACITY_AWARE_P2C:
            return std::make_shared<CapacityAwareP2CAllocationStrategy>();
        default:
            return std::make_shared<RandomAllocationStrategy>();
    }
}

}  // namespace mooncake
