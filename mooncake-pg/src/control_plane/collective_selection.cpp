#include "control_plane/collective_selection.h"

#include <algorithm>
#include <charconv>
#include <limits>
#include <span>
#include <unordered_map>

#include <glog/logging.h>

namespace mooncake {
namespace {

const std::unordered_map<std::string_view, DeviceCollectiveAlgorithm>
    kAlgorithmByName{
        {"ring", DeviceCollectiveAlgorithm::Ring},
        {"oneshot", DeviceCollectiveAlgorithm::OneShot},
        {"tree", DeviceCollectiveAlgorithm::Tree},
        {"twoshot", DeviceCollectiveAlgorithm::TwoShot},
        {"pairwise", DeviceCollectiveAlgorithm::Pairwise},
        {"star", DeviceCollectiveAlgorithm::Star},
        {"recursive_doubling", DeviceCollectiveAlgorithm::RecursiveDoubling},
    };

std::string_view algorithmName(DeviceCollectiveAlgorithm algorithm) {
    for (const auto& [name, value] : kAlgorithmByName) {
        if (value == algorithm) return name;
    }
    return "unknown";
}

bool algorithmSupportsOperation(DeviceCollectiveAlgorithm algorithm,
                                OpType operation) noexcept {
    switch (algorithm) {
        case DeviceCollectiveAlgorithm::Ring:
            return operation == OpType::AllReduce ||
                   operation == OpType::AllGather ||
                   operation == OpType::ReduceScatter ||
                   operation == OpType::Broadcast ||
                   operation == OpType::Reduce || operation == OpType::Barrier;
        case DeviceCollectiveAlgorithm::OneShot:
            return operation == OpType::AllReduce ||
                   operation == OpType::AllGather ||
                   operation == OpType::ReduceScatter;
        case DeviceCollectiveAlgorithm::Tree:
        case DeviceCollectiveAlgorithm::TwoShot:
            return operation == OpType::AllReduce;
        case DeviceCollectiveAlgorithm::RecursiveDoubling:
            return operation == OpType::AllGather;
        case DeviceCollectiveAlgorithm::Pairwise:
            return operation == OpType::AllToAll;
        case DeviceCollectiveAlgorithm::Star:
            return operation == OpType::Gather ||
                   operation == OpType::Scatter ||
                   operation == OpType::Broadcast ||
                   operation == OpType::Reduce;
    }
    return false;
}

bool requiresDirectAtomics(DeviceCollectiveAlgorithm algorithm) noexcept {
    return algorithm == DeviceCollectiveAlgorithm::OneShot ||
           algorithm == DeviceCollectiveAlgorithm::TwoShot;
}

bool memberSupportsNewBackend(const GroupMember& member,
                              bool require_default_algorithms) {
    if (!member.endpoint) return false;
    const auto& endpoint = member.endpoint->device_collective;
    if (endpoint.view_epoch_signal_count == 0) return false;
    if (!require_default_algorithms) return true;
    // The default policy uses Ring, Pairwise, and Star.
    return endpoint.supportsAlgorithm(DeviceCollectiveAlgorithm::Ring) &&
           endpoint.supportsAlgorithm(DeviceCollectiveAlgorithm::Pairwise) &&
           endpoint.supportsAlgorithm(DeviceCollectiveAlgorithm::Star);
}

// Prefer safe, performant defaults without assuming optional capabilities.
// Add capability-dependent defaults only after verifying their requirements
// for the group.
std::vector<DeviceCollectiveAlgorithmChoice>
defaultDeviceCollectiveAlgorithmChoices() {
    constexpr auto max_bytes = std::numeric_limits<uint64_t>::max();
    return {{OpType::AllReduce, max_bytes, DeviceCollectiveAlgorithm::Ring},
            {OpType::AllGather, max_bytes, DeviceCollectiveAlgorithm::Ring},
            {OpType::ReduceScatter, max_bytes, DeviceCollectiveAlgorithm::Ring},
            {OpType::Broadcast, max_bytes, DeviceCollectiveAlgorithm::Ring},
            {OpType::Reduce, max_bytes, DeviceCollectiveAlgorithm::Ring},
            {OpType::AllToAll, max_bytes, DeviceCollectiveAlgorithm::Pairwise},
            {OpType::Gather, max_bytes, DeviceCollectiveAlgorithm::Star},
            {OpType::Scatter, max_bytes, DeviceCollectiveAlgorithm::Star},
            {OpType::Barrier, max_bytes, DeviceCollectiveAlgorithm::Ring}};
}

bool groupHasDirectAtomicsRoutes(
    std::span<const size_t> active,
    const DeviceTransferRouteTable& installed_routes) {
    // Direct-memory kernels access each peer's memory in both directions.
    for (const auto source : active) {
        if (source >= installed_routes.size()) return false;
        const auto& routes = installed_routes[source];
        for (const auto destination : active) {
            if (source == destination) continue;
            if (destination >= routes.size()) return false;
            const auto& route = routes[destination];
            if (!route.reachable || !route.directly_addressable ||
                !route.native_atomics) {
                return false;
            }
        }
    }
    return true;
}

// Returns whether OneShot can be selected for the group's active members.
// OneShot is not usable in every case: each active rank must advertise
// OneShot, and every pair of active ranks must have a directly addressable
// route with native atomics. This is a limitation of our current OneShot
// implementation.
//
// With the current implementation, a OneShot kernel captured in a CUDA Graph
// cannot communicate with new members whose routes lack these capabilities.
// TODO: Extend OneShot (and TwoShot) to support routes without direct memory
// access or native atomics, or provide a generic fallback path, so captured
// kernels remain usable after arbitrary group expansion.
bool groupSupportsOneShot(const GroupView& view,
                          const DeviceTransferRouteTable& installed_routes) {
    std::vector<size_t> active;
    for (size_t rank = 0; rank < view.members.size(); ++rank) {
        const auto& member = view.members[rank];
        if (!member.isActive()) continue;
        if (!member.endpoint ||
            !member.endpoint->device_collective.supportsAlgorithm(
                DeviceCollectiveAlgorithm::OneShot)) {
            return false;
        }
        active.push_back(rank);
    }
    if (active.empty()) return false;
    if (active.size() == 1) return true;
    return groupHasDirectAtomicsRoutes(active, installed_routes);
}

std::vector<DeviceCollectiveAlgorithmChoice> selectDeviceCollectiveAlgorithms(
    const GroupView& view, const DeviceTransferRouteTable& installed_routes,
    const std::optional<std::vector<DeviceCollectiveAlgorithmChoice>>&
        algorithm_choices_override) {
    auto choices = defaultDeviceCollectiveAlgorithmChoices();
    if (groupSupportsOneShot(view, installed_routes)) {
        choices.push_back({OpType::AllReduce, 512 * 1024,
                           DeviceCollectiveAlgorithm::OneShot});
    }
    if (algorithm_choices_override) {
        const auto& overrides = *algorithm_choices_override;
        // Explicit rules cover a prefix through their largest bound. Keep
        // automatic rules whose upper bounds extend beyond that prefix.
        std::erase_if(choices, [&](const auto& choice) {
            return std::any_of(
                overrides.begin(), overrides.end(),
                [&](const auto& configured) {
                    return configured.operation == choice.operation &&
                           configured.max_bytes >= choice.max_bytes;
                });
        });
        choices.insert(choices.end(), overrides.begin(), overrides.end());
    }
    std::stable_sort(choices.begin(), choices.end(),
                     [](const auto& left, const auto& right) {
                         return left.operation != right.operation
                                    ? left.operation < right.operation
                                    : left.max_bytes < right.max_bytes;
                     });
    return choices;
}

std::optional<GpuCollectiveBackend> selectGpuCollectiveBackend(
    const GroupView& view, bool require_default_algorithms) {
    std::optional<GpuCollectiveBackend> consensus;
    bool has_active_rank = false;
    bool preferences_conflict = false;
    size_t active_rank_count = 0;

    for (const auto& member : view.members) {
        if (!member.isActive()) continue;
        ++active_rank_count;

        const auto& preferred = member.preferred_gpu_collective_backend;
        if (!has_active_rank) {
            consensus = preferred;
            has_active_rank = true;
            continue;
        }
        preferences_conflict |= consensus != preferred;
    }

    if (!has_active_rank) return std::nullopt;

    if (preferences_conflict) {
        LOG(WARNING) << "[PG] Conflicting GPU collective backend preferences; "
                        "falling back to legacy"
                     << " group=" << view.group_id
                     << " active_rank_count=" << active_rank_count;
        consensus = GpuCollectiveBackend::Legacy;
    }

    // CPU groups consistently have no GPU backend preference.
    if (!consensus.has_value()) return std::nullopt;

    auto selected = *consensus;
    const bool all_support_selected =
        selected == GpuCollectiveBackend::Legacy ||
        std::all_of(view.members.begin(), view.members.end(),
                    [&](const GroupMember& member) {
                        return !member.isActive() ||
                               memberSupportsNewBackend(
                                   member, require_default_algorithms);
                    });
    if (!all_support_selected) {
        LOG(WARNING) << "[PG] Preferred GPU collective backend is not "
                        "available on every active rank; falling back to legacy"
                     << " group=" << view.group_id
                     << " preferred=" << gpuCollectiveBackendName(selected)
                     << " active_rank_count=" << active_rank_count;
        selected = GpuCollectiveBackend::Legacy;
    }

    if (view.gpu_collective_backend != selected) {
        LOG(INFO) << "[PG] Coordinator selected GPU collective backend"
                  << " group=" << view.group_id
                  << " backend=" << gpuCollectiveBackendName(selected)
                  << " active_rank_count=" << active_rank_count;
    }
    return selected;
}

PGResult<void> validateAlgorithmChoices(
    const GroupView& view,
    std::span<const DeviceCollectiveAlgorithmChoice> choices,
    const DeviceTransferRouteTable* installed_routes) {
    std::vector<size_t> active;
    for (size_t rank = 0; rank < view.members.size(); ++rank) {
        const auto& member = view.members[rank];
        if (!member.isActive()) continue;
        if (!member.endpoint) {
            return makePGError(
                PGErrorCode::NotSupported,
                "active member has not published a device collective endpoint");
        }
        if (member.endpoint->device_collective.view_epoch_signal_count == 0) {
            return makePGError(PGErrorCode::NotSupported,
                               "active member lacks required view-epoch "
                               "signals for the new GPU collective backend");
        }
        active.push_back(rank);
    }
    if (active.empty()) return {};

    for (const auto& choice : choices) {
        const std::string name(algorithmName(choice.algorithm));
        if (!algorithmSupportsOperation(choice.algorithm, choice.operation)) {
            return makePGError(PGErrorCode::NotSupported,
                               "algorithm '" + name +
                                   "' does not support the requested "
                                   "operation");
        }
        for (const auto rank : active) {
            if (!view.members[rank]
                     .endpoint->device_collective.supportsAlgorithm(
                         choice.algorithm)) {
                return makePGError(PGErrorCode::NotSupported,
                                   "algorithm '" + name +
                                       "' is not supported by every active "
                                       "rank");
            }
        }
        if (requiresDirectAtomics(choice.algorithm) && active.size() > 1 &&
            installed_routes != nullptr &&
            !groupHasDirectAtomicsRoutes(active, *installed_routes)) {
            return makePGError(
                PGErrorCode::NotSupported,
                "algorithm '" + name +
                    "' requires reachable, directly addressable routes with "
                    "native atomics in both directions");
        }
    }
    return {};
}

}  // namespace

PGResult<std::optional<std::vector<DeviceCollectiveAlgorithmChoice>>>
parseCollectiveAlgorithmChoices(std::string_view value) {
    const auto trim = [](std::string_view text) {
        const auto first = text.find_first_not_of(" \t\r\n");
        if (first == std::string_view::npos) return std::string_view{};
        return text.substr(first, text.find_last_not_of(" \t\r\n") - first + 1);
    };
    auto remaining = trim(value);
    if (remaining.empty() || remaining == "auto") {
        return std::nullopt;
    }

    static const std::unordered_map<std::string_view, OpType> kOperationByName{
        {"allreduce", OpType::AllReduce},
        {"allgather", OpType::AllGather},
        {"reducescatter", OpType::ReduceScatter},
        {"broadcast", OpType::Broadcast},
        {"reduce", OpType::Reduce},
        {"alltoall", OpType::AllToAll},
        {"gather", OpType::Gather},
        {"scatter", OpType::Scatter},
        {"barrier", OpType::Barrier},
    };
    if (const auto algorithm = kAlgorithmByName.find(remaining);
        algorithm != kAlgorithmByName.end()) {
        PG_VALIDATE_ARG(
            algorithmSupportsOperation(algorithm->second, OpType::AllReduce),
            "invalid MOONCAKE_PG_COLLECTIVE_ALGORITHM '" +
                std::string(remaining) + "': algorithm '" +
                std::string(remaining) + "' does not support 'allreduce'");
        return std::vector<DeviceCollectiveAlgorithmChoice>{
            {OpType::AllReduce, std::numeric_limits<uint64_t>::max(),
             algorithm->second}};
    }
    std::vector<DeviceCollectiveAlgorithmChoice> choices;
    while (true) {
        const auto semicolon = remaining.find(';');
        const auto group = trim(remaining.substr(0, semicolon));
        const auto colon = group.find(':');
        const std::string error_prefix =
            "invalid MOONCAKE_PG_COLLECTIVE_ALGORITHM group '" +
            std::string(group) + "': ";
        PG_VALIDATE_ARG(colon != std::string_view::npos,
                        error_prefix + "expected op:algorithm[@max_bytes],...");
        const auto operation_name = trim(group.substr(0, colon));
        const auto operation = kOperationByName.find(operation_name);
        PG_VALIDATE_ARG(
            operation != kOperationByName.end(),
            error_prefix + "unknown op '" + std::string(operation_name) + "'");

        auto rules = group.substr(colon + 1);
        while (true) {
            const auto comma = rules.find(',');
            const auto rule = trim(rules.substr(0, comma));
            const auto at = rule.find('@');
            const auto algorithm_name = trim(rule.substr(0, at));
            const auto algorithm = kAlgorithmByName.find(algorithm_name);
            PG_VALIDATE_ARG(algorithm != kAlgorithmByName.end(),
                            error_prefix + "unknown algorithm '" +
                                std::string(algorithm_name) + "'");
            PG_VALIDATE_ARG(
                algorithmSupportsOperation(algorithm->second,
                                           operation->second),
                error_prefix + "algorithm '" + std::string(algorithm_name) +
                    "' does not support '" + std::string(operation_name) + "'");
            DeviceCollectiveAlgorithmChoice choice{
                .operation = operation->second,
                .max_bytes = std::numeric_limits<uint64_t>::max(),
                .algorithm = algorithm->second,
            };
            if (at != std::string_view::npos) {
                const auto bound = trim(rule.substr(at + 1));
                PG_VALIDATE_ARG(!bound.empty(), error_prefix + "missing size");
                const auto [end, error] =
                    std::from_chars(bound.data(), bound.data() + bound.size(),
                                    choice.max_bytes);
                PG_VALIDATE_ARG(error == std::errc{},
                                error_prefix +
                                    "max_bytes must be an unsigned byte count "
                                    "with an optional KiB, MiB, or GiB suffix");
                const std::string_view suffix(
                    end,
                    static_cast<size_t>(bound.data() + bound.size() - end));
                uint64_t scale = 1;
                if (suffix == "KiB") {
                    scale = 1024;
                } else if (suffix == "MiB") {
                    scale = 1024ull * 1024;
                } else if (suffix == "GiB") {
                    scale = 1024ull * 1024 * 1024;
                } else {
                    PG_VALIDATE_ARG(
                        suffix.empty(),
                        error_prefix + "size suffix must be KiB, MiB, or GiB");
                }
                PG_VALIDATE_ARG(
                    choice.max_bytes <=
                        std::numeric_limits<uint64_t>::max() / scale,
                    error_prefix + "max_bytes overflows uint64_t");
                choice.max_bytes *= scale;
            }
            choices.push_back(choice);
            if (comma == std::string_view::npos) break;
            rules.remove_prefix(comma + 1);
        }
        if (semicolon == std::string_view::npos) break;
        remaining.remove_prefix(semicolon + 1);
    }
    return std::optional{std::move(choices)};
}

PGResult<std::optional<GpuCollectiveSelection>> selectGpuCollective(
    const GroupView& view, const DeviceTransferRouteTable& installed_routes,
    const std::optional<std::vector<DeviceCollectiveAlgorithmChoice>>&
        algorithm_choices_override) {
    const auto backend =
        selectGpuCollectiveBackend(view, !algorithm_choices_override);
    if (!backend) return std::nullopt;

    GpuCollectiveSelection selection{.backend = *backend};
    if (*backend == GpuCollectiveBackend::Legacy) {
        if (algorithm_choices_override) {
            LOG(WARNING) << "[PG] Ignoring MOONCAKE_PG_COLLECTIVE_ALGORITHM "
                            "because group selected legacy backend"
                         << " group=" << view.group_id;
        }
        return std::optional{std::move(selection)};
    }

    auto choices = selectDeviceCollectiveAlgorithms(view, installed_routes,
                                                    algorithm_choices_override);
    PG_TRY(validateAlgorithmChoices(view, choices, &installed_routes));
    selection.algorithm_choices = std::move(choices);
    return std::optional{std::move(selection)};
}

PGResult<void> validateCollectiveSelection(
    const GroupView& view, const DeviceTransferRouteTable* installed_routes) {
    if (view.gpu_collective_backend != GpuCollectiveBackend::New) return {};
    for (const auto& member : view.members) {
        if (!member.isActive()) continue;
        if (member.preferred_gpu_collective_backend !=
            GpuCollectiveBackend::New) {
            return makePGError(PGErrorCode::NotSupported,
                               "active member does not match the group's new "
                               "GPU collective backend");
        }
    }
    PG_TRY(validateAlgorithmChoices(view, view.collective_algorithm_choices,
                                    installed_routes));
    // An existing group must not install incompatible provider versions when
    // admitting a rank or replacing an endpoint. Keep this independent of the
    // selected algorithm's communication schedule and version numbering.
    for (const auto& choice : view.collective_algorithm_choices) {
        auto key = algorithmName(choice.algorithm);
        if (choice.algorithm == DeviceCollectiveAlgorithm::OneShot)
            key = "one_shot";
        else if (choice.algorithm == DeviceCollectiveAlgorithm::TwoShot)
            key = "two_shot";
        std::optional<uint32_t> version;
        for (const auto& member : view.members) {
            if (!member.isActive()) continue;
            const auto& endpoints =
                member.endpoint->device_collective.algorithms;
            const auto endpoint = std::find_if(
                endpoints.begin(), endpoints.end(),
                [&](const auto& entry) { return entry.key == key; });
            if (endpoint == endpoints.end() ||
                (version && endpoint->version != *version)) {
                return makePGError(
                    PGErrorCode::NotSupported,
                    "incompatible algorithm endpoint: " + std::string(key));
            }
            version = endpoint->version;
        }
    }
    return {};
}

}  // namespace mooncake
