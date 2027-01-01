#include "weight_residency_planner.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <set>
#include <tuple>
#include <utility>

namespace mooncake {
namespace {

struct Subset {
    uint64_t bytes;
    uint32_t mask;
};

// Masks enumerate IDs in ascending order, including the shorter-prefix rule.
bool LexicographicallyLess(uint32_t lhs, uint32_t rhs) {
    while (lhs != 0 && rhs != 0) {
        const auto left = std::countr_zero(lhs);
        const auto right = std::countr_zero(rhs);
        if (left != right) return left < right;
        lhs &= lhs - 1;
        rhs &= rhs - 1;
    }
    return lhs == 0 && rhs != 0;
}

std::vector<Subset> Enumerate(const std::vector<WeightAffinityUnit>& units,
                              size_t begin, size_t count) {
    std::vector<Subset> sums{{0, 0}};
    sums.reserve(size_t{1} << count);
    for (size_t i = 0; i < count; ++i) {
        const auto size = sums.size();
        for (size_t j = 0; j < size; ++j) {
            sums.push_back({sums[j].bytes + units[begin + i].logical_bytes,
                            sums[j].mask | (uint32_t{1} << i)});
        }
    }
    return sums;
}

}  // namespace

tl::expected<WeightMixedResidencyPlan, WeightManagementError>
PlanMixedWeightResidency(const std::vector<WeightAffinityUnit>& units,
                         double target_hot_ratio) {
    if (!std::isfinite(target_hot_ratio) || target_hot_ratio <= 0.0 ||
        target_hot_ratio >= 1.0 || units.size() < 2) {
        return tl::make_unexpected(WeightManagementError::POLICY_UNSATISFIABLE);
    }

    uint64_t total_bytes = 0;
    std::set<std::string> affinity_ids;
    for (const auto& unit : units) {
        if (unit.affinity_id.empty() || unit.logical_bytes == 0 ||
            !affinity_ids.insert(unit.affinity_id).second ||
            unit.logical_bytes >
                std::numeric_limits<uint64_t>::max() - total_bytes) {
            return tl::make_unexpected(
                WeightManagementError::POLICY_UNSATISFIABLE);
        }
        total_bytes += unit.logical_bytes;
    }

    auto ordered = units;
    std::sort(ordered.begin(), ordered.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.affinity_id < rhs.affinity_id;
              });
    const long double target =
        static_cast<long double>(total_bytes) * target_hot_ratio;
    std::vector<std::string> selected;
    uint64_t hot_bytes = 0;
    long double best_distance = std::numeric_limits<long double>::infinity();
    constexpr size_t kExactAffinityLimit = 32;
    if (ordered.size() <= kExactAffinityLimit) {
        // Each half has at most 65536 states, independent of byte magnitudes.
        const size_t middle = ordered.size() / 2;
        const auto left = Enumerate(ordered, 0, middle);
        auto right = Enumerate(ordered, middle, ordered.size() - middle);
        std::sort(right.begin(), right.end(),
                  [](const auto& lhs, const auto& rhs) {
                      return lhs.bytes != rhs.bytes
                                 ? lhs.bytes < rhs.bytes
                                 : LexicographicallyLess(lhs.mask, rhs.mask);
                  });
        // Positive sizes prevent equal-sum subsets from being strict prefixes.
        // The first mask therefore remains lexicographically best with any
        // fixed left half; retain one representative per distinct right sum.
        right.erase(std::unique(right.begin(), right.end(),
                                [](const auto& lhs, const auto& rhs) {
                                    return lhs.bytes == rhs.bytes;
                                }),
                    right.end());
        uint32_t best_mask = 0;
        for (const auto& lhs : left) {
            const auto lower = std::lower_bound(
                right.begin(), right.end(), target - lhs.bytes,
                [](const auto& rhs, long double desired) {
                    return static_cast<long double>(rhs.bytes) < desired;
                });
            const auto index = static_cast<ptrdiff_t>(lower - right.begin());
            // Empty/full are the only invalid sums; inspect their next
            // neighbor.
            for (ptrdiff_t offset = -2; offset <= 1; ++offset) {
                const auto candidate = index + offset;
                if (candidate < 0 ||
                    candidate >= static_cast<ptrdiff_t>(right.size())) {
                    continue;
                }
                const auto& rhs = right[candidate];
                const uint64_t bytes = lhs.bytes + rhs.bytes;
                if (bytes == 0 || bytes == total_bytes) continue;
                const auto distance =
                    std::fabs(static_cast<long double>(bytes) - target);
                const uint32_t mask = lhs.mask | (rhs.mask << middle);
                if (distance < best_distance ||
                    (distance == best_distance &&
                     LexicographicallyLess(mask, best_mask))) {
                    best_distance = distance;
                    hot_bytes = bytes;
                    best_mask = mask;
                }
            }
        }
        for (size_t i = 0; i < ordered.size(); ++i) {
            if (best_mask & (uint32_t{1} << i))
                selected.push_back(ordered[i].affinity_id);
        }
    } else {
        std::sort(ordered.begin(), ordered.end(),
                  [](const auto& lhs, const auto& rhs) {
                      return std::tie(lhs.logical_bytes, lhs.affinity_id) <
                             std::tie(rhs.logical_bytes, rhs.affinity_id);
                  });
        // Proper prefixes plus complement(min) span [min, total-min], with
        // gaps <= max. Nearest distance is <= max/2 inside that interval;
        // outside it, the closest feasible endpoint is selected exactly.
        auto consider = [&](uint64_t bytes) {
            const auto distance =
                std::fabs(static_cast<long double>(bytes) - target);
            if (distance >= best_distance) return false;
            best_distance = distance;
            hot_bytes = bytes;
            return true;
        };
        uint64_t prefix = 0;
        size_t begin = 0;
        size_t end = 0;
        for (size_t i = 0; i + 1 < ordered.size(); ++i) {
            prefix += ordered[i].logical_bytes;
            if (consider(prefix)) end = i + 1;
        }
        if (consider(total_bytes - ordered.front().logical_bytes)) {
            begin = 1;
            end = ordered.size();
        }
        for (size_t i = begin; i < end; ++i)
            selected.push_back(ordered[i].affinity_id);
        std::sort(selected.begin(), selected.end());
    }

    return WeightMixedResidencyPlan{
        .hot_affinity_ids = std::move(selected),
        .hot_logical_bytes = hot_bytes,
        .total_logical_bytes = total_bytes,
    };
}

std::optional<WeightAutoMigrationTarget> PlanAutomaticWeightMigration(
    const WeightRevisionMetadata& metadata, uint64_t active_lease_count,
    WeightAutoMigrationSignal signal, uint64_t now_ms, uint64_t cooldown_ms) {
    const uint64_t cooldown_origin =
        signal == WeightAutoMigrationSignal::MEMORY_PRESSURE
            ? std::max(metadata.updated_at_ms, metadata.last_accessed_at_ms)
            : metadata.updated_at_ms;
    if (metadata.availability != WeightAvailabilityState::READY ||
        metadata.policy.migration_mode != WeightMigrationMode::AUTO ||
        metadata.operation_id.has_value() ||
        (active_lease_count != 0 &&
         signal != WeightAutoMigrationSignal::ACCESS) ||
        !ValidateWeightStoragePolicy(metadata.policy).ok() ||
        now_ms < cooldown_origin || now_ms - cooldown_origin < cooldown_ms) {
        return std::nullopt;
    }

    if (signal == WeightAutoMigrationSignal::MEMORY_PRESSURE) {
        if (metadata.residency == WeightResidencyState::HOT) {
            if (metadata.affinity_count < 2) {
                return WeightAutoMigrationTarget{
                    .residency = WeightResidencyState::COLD,
                    .mixed_hot_ratio = std::nullopt,
                };
            }
            return WeightAutoMigrationTarget{
                .residency = WeightResidencyState::MIXED,
                .mixed_hot_ratio = metadata.policy.mixed_hot_ratio,
            };
        }
        if (metadata.residency == WeightResidencyState::MIXED) {
            return WeightAutoMigrationTarget{
                .residency = WeightResidencyState::COLD,
                .mixed_hot_ratio = std::nullopt,
            };
        }
        return std::nullopt;
    }
    if (signal != WeightAutoMigrationSignal::CAPACITY_AVAILABLE &&
        signal != WeightAutoMigrationSignal::ACCESS) {
        return std::nullopt;
    }

    if (metadata.residency == WeightResidencyState::COLD) {
        if (metadata.policy.preferred_residency == WeightResidencyState::HOT) {
            return WeightAutoMigrationTarget{
                .residency = WeightResidencyState::HOT,
                .mixed_hot_ratio = std::nullopt,
            };
        }
        if (metadata.policy.preferred_residency ==
            WeightResidencyState::MIXED) {
            return WeightAutoMigrationTarget{
                .residency = WeightResidencyState::MIXED,
                .mixed_hot_ratio = metadata.policy.mixed_hot_ratio,
            };
        }
        return std::nullopt;
    }

    // Indivisible affinities can leave the closest MIXED plan below its ratio.
    if (metadata.residency == WeightResidencyState::MIXED &&
        metadata.policy.preferred_residency == WeightResidencyState::HOT) {
        return WeightAutoMigrationTarget{
            .residency = WeightResidencyState::HOT,
            .mixed_hot_ratio = std::nullopt,
        };
    }
    return std::nullopt;
}

bool WeightAutoMigrationCandidateLess(const WeightRevisionMetadata& lhs,
                                      const WeightRevisionMetadata& rhs) {
    if (lhs.last_accessed_at_ms != rhs.last_accessed_at_ms) {
        return lhs.last_accessed_at_ms < rhs.last_accessed_at_ms;
    }
    if (lhs.manifest.logical_bytes != rhs.manifest.logical_bytes) {
        return lhs.manifest.logical_bytes > rhs.manifest.logical_bytes;
    }
    return lhs.identity < rhs.identity;
}

}  // namespace mooncake
