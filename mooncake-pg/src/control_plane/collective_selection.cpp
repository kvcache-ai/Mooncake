#include "control_plane/collective_selection.h"

#include <algorithm>
#include <limits>

#include <glog/logging.h>

namespace mooncake {
namespace {

bool isStrictAlgorithm(std::optional<DeviceAllReduceAlgorithm> requested) {
    return requested == DeviceAllReduceAlgorithm::Tree;
}

bool supportsRequiredEndpoint(
    const DeviceGroupEndpoint& endpoint,
    std::optional<DeviceAllReduceAlgorithm> requested) {
    return !isStrictAlgorithm(requested) || endpoint.supportsTree();
}

bool validTreeEndpoint(const DeviceGroupEndpoint& endpoint,
                       const DeviceCollectiveWorkspaceEndpoint& workspace,
                       const DeviceTransferEndpoint& transfer,
                       uint32_t capacity) {
    if (!endpoint.supportsTree()) return false;
    const auto signal_words = kMaxDeviceCollectiveChannels * capacity *
                              (1 + 2 * kSimplePipelineDepth);
    const auto range_valid = [&](uint64_t offset, uint64_t bytes) {
        return offset % alignof(uint64_t) == 0 &&
               offset <= transfer.region_size &&
               bytes <= transfer.region_size - offset;
    };
    const auto disjoint = [](uint64_t a, uint64_t as, uint64_t b, uint64_t bs) {
        return a + as <= b || b + bs <= a;
    };
    const auto simple_bytes =
        uint64_t{endpoint.simple->signal_count} * sizeof(uint64_t);
    const auto epoch_bytes =
        uint64_t{endpoint.view_epoch_signal_count} * sizeof(uint64_t);
    // Tree v1 uses two child receive roles and one parent role, each pipelined.
    return workspace.buffer_offset % kSimplePayloadAlignment == 0 &&
           workspace.buffer_size >=
               3 * kSimplePipelineDepth * kSimplePayloadAlignment &&
           endpoint.simple->signal_count >= signal_words &&
           endpoint.view_epoch_signal_count >= capacity &&
           range_valid(endpoint.simple->signal_offset, simple_bytes) &&
           range_valid(endpoint.view_epoch_signal, epoch_bytes) &&
           disjoint(endpoint.simple->signal_offset, simple_bytes,
                    workspace.buffer_offset, workspace.buffer_size) &&
           disjoint(endpoint.view_epoch_signal, epoch_bytes,
                    workspace.buffer_offset, workspace.buffer_size) &&
           disjoint(endpoint.view_epoch_signal, epoch_bytes,
                    endpoint.simple->signal_offset, simple_bytes);
}

bool memberSupportsGpuCollectiveBackend(const GroupMember& member,
                                        GpuCollectiveBackend backend) {
    if (backend == GpuCollectiveBackend::Legacy) return true;
    return member.endpoint.has_value() &&
           member.endpoint->device_collective.supportsBackend(backend);
}

bool groupSupportsOneShot(const GroupView& view) {
    std::vector<const LLEndpoint*> endpoints;
    for (const auto& member : view.members) {
        if (!member.isActive()) continue;
        if (!member.endpoint) return false;
        const auto& endpoint = member.endpoint->device_collective;
        if (!endpoint.ll || !endpoint.one_shot) return false;
        endpoints.push_back(&*endpoint.ll);
    }
    // One-shot needs every directed edge, not just a connected topology.
    for (const auto* source : endpoints) {
        for (const auto* destination : endpoints) {
            if (source == destination) continue;
            const auto& peers = source->native_atomic_peer_uuids;
            if (std::find(peers.begin(), peers.end(),
                          destination->device_uuid) == peers.end()) {
                return false;
            }
        }
    }
    return true;
}

// Direct two-shot needs every directed native-atomic P2P edge. Validate the
// active set together so ranks never select incompatible collective paths.
bool groupSupportsTwoShot(const GroupView& view) {
    std::vector<const TwoShotEndpoint*> endpoints;
    for (const auto& member : view.members) {
        if (!member.isActive()) continue;
        if (!member.endpoint) return false;
        const auto& endpoint = member.endpoint->device_collective;
        if (!endpoint.simple || !endpoint.two_shot ||
            endpoint.two_shot->version != kTwoShotEndpointVersion)
            return false;
        endpoints.push_back(&*endpoint.two_shot);
    }
    for (const auto* source : endpoints) {
        for (const auto* destination : endpoints) {
            if (source == destination) continue;
            const auto& peers = source->native_atomic_peer_uuids;
            if (std::find(peers.begin(), peers.end(),
                          destination->device_uuid) == peers.end())
                return false;
        }
    }
    return !endpoints.empty();
}

}  // namespace

bool selectGpuCollectives(GroupView& view,
                          std::optional<DeviceAllReduceAlgorithm> requested) {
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

    if (!has_active_rank) return true;

    if (preferences_conflict) {
        LOG(WARNING) << "[PG] Conflicting GPU collective backend preferences; "
                        "falling back to legacy"
                     << " group=" << view.group_id
                     << " active_rank_count=" << active_rank_count;
        consensus = GpuCollectiveBackend::Legacy;
    }

    // CPU groups consistently have no GPU backend preference.
    if (!consensus.has_value()) return true;

    auto selected = *consensus;
    const bool all_support_selected = std::all_of(
        view.members.begin(), view.members.end(),
        [&](const GroupMember& member) {
            return !member.isActive() ||
                   memberSupportsGpuCollectiveBackend(member, selected);
        });
    if (isStrictAlgorithm(requested) &&
        (preferences_conflict || selected != GpuCollectiveBackend::New ||
         !all_support_selected ||
         std::any_of(
             view.members.begin(), view.members.end(), [&](const auto& member) {
                 return member.isActive() &&
                        (!member.endpoint ||
                         !supportsRequiredEndpoint(
                             member.endpoint->device_collective, requested));
             }))) {
        LOG(ERROR) << "[PG] Explicit Tree rejects an incompatible GPU group"
                   << " group=" << view.group_id;
        return false;
    }
    if (!all_support_selected) {
        LOG(WARNING) << "[PG] Preferred GPU collective backend is not "
                        "available on every active rank; falling back to legacy"
                     << " group=" << view.group_id
                     << " preferred=" << gpuCollectiveBackendName(selected)
                     << " active_rank_count=" << active_rank_count;
        selected = GpuCollectiveBackend::Legacy;
    }

    if (view.gpu_collective_backend != selected) {
        view.gpu_collective_backend = selected;
        LOG(INFO) << "[PG] Coordinator selected GPU collective backend"
                  << " group=" << view.group_id
                  << " backend=" << gpuCollectiveBackendName(selected)
                  << " active_rank_count=" << active_rank_count;
    }

    view.all_reduce_algorithm_choices.clear();
    if (selected != GpuCollectiveBackend::New) return true;

    if (requested == DeviceAllReduceAlgorithm::Tree) {
        view.all_reduce_algorithm_choices.push_back(
            {std::numeric_limits<uint64_t>::max(),
             DeviceAllReduceAlgorithm::Tree});
        LOG(INFO) << "[PG] Coordinator selected AllReduce algorithm=tree"
                  << " group=" << view.group_id;
        return true;
    }

    // Keep auto's existing policy until two-shot has benchmarked thresholds.
    const bool use_two_shot = requested == DeviceAllReduceAlgorithm::TwoShot &&
                              groupSupportsTwoShot(view);
    const bool use_one_shot =
        (!requested || requested == DeviceAllReduceAlgorithm::OneShot) &&
        groupSupportsOneShot(view);
    if (use_two_shot) {
        view.all_reduce_algorithm_choices.push_back(
            {std::numeric_limits<uint64_t>::max(),
             DeviceAllReduceAlgorithm::TwoShot});
    } else if (use_one_shot) {
        const uint64_t max_bytes =
            requested == DeviceAllReduceAlgorithm::OneShot
                ? std::numeric_limits<uint64_t>::max()
                : 512 * 1024;
        view.all_reduce_algorithm_choices.push_back(
            {max_bytes, DeviceAllReduceAlgorithm::OneShot});
    }
    if (requested.has_value()) {
        LOG(INFO) << "[PG] Coordinator selected AllReduce algorithm="
                  << (use_two_shot   ? "twoshot"
                      : use_one_shot ? "oneshot"
                                     : "ring")
                  << " group=" << view.group_id;
        if (requested == DeviceAllReduceAlgorithm::OneShot && !use_one_shot) {
            LOG(WARNING) << "[PG] OneShot is unavailable on this group; "
                            "falling back to Ring"
                         << " group=" << view.group_id;
        }
        if (requested == DeviceAllReduceAlgorithm::TwoShot && !use_two_shot) {
            LOG(WARNING) << "[PG] TwoShot is unavailable on this group; "
                            "falling back to Ring"
                         << " group=" << view.group_id;
        }
    }
    return true;
}

bool preservesCollectiveSelection(
    const GroupView& current, GroupView candidate,
    std::optional<DeviceAllReduceAlgorithm> requested) {
    return selectGpuCollectives(candidate, requested) &&
           candidate.gpu_collective_backend == current.gpu_collective_backend &&
           candidate.all_reduce_algorithm_choices ==
               current.all_reduce_algorithm_choices;
}

const char* validateCollectivePreference(
    std::optional<GpuCollectiveBackend> preferred,
    std::optional<DeviceAllReduceAlgorithm> requested) {
    if (isStrictAlgorithm(requested) && preferred &&
        preferred != GpuCollectiveBackend::New) {
        return "explicit tree requires the new GPU collective backend";
    }
    return nullptr;
}

const char* validateCollectiveJoin(
    const GroupView& view, GlobalRank rank,
    std::optional<DeviceAllReduceAlgorithm> requested,
    bool allow_missing_endpoint) {
    if (!isStrictAlgorithm(requested)) return nullptr;
    const auto& member = view.members[rank];
    const bool gpu_group =
        allow_missing_endpoint
            ? view.gpu_collective_backend == GpuCollectiveBackend::New
            : member.preferred_gpu_collective_backend.has_value();
    if (!gpu_group) return nullptr;
    if (member.preferred_gpu_collective_backend != GpuCollectiveBackend::New ||
        (!member.endpoint && !allow_missing_endpoint) ||
        (member.endpoint &&
         !supportsRequiredEndpoint(member.endpoint->device_collective,
                                   requested))) {
        return "joining member is incompatible with explicit Tree";
    }
    return nullptr;
}

const char* validateCollectiveEndpoint(
    const GroupView& view, GlobalRank rank, const GroupEndpointInfo& info,
    const std::optional<DeviceTransferEndpoint>& transfer,
    const std::optional<DeviceCollectiveWorkspaceEndpoint>& workspace,
    std::optional<DeviceAllReduceAlgorithm> requested) {
    const auto& member = view.members[rank];
    const auto& endpoint = info.device_collective;
    const bool gpu_group = std::any_of(
        view.members.begin(), view.members.end(), [](const auto& participant) {
            return participant.isMember() &&
                   participant.preferred_gpu_collective_backend.has_value();
        });
    if (isStrictAlgorithm(requested) && gpu_group &&
        (member.preferred_gpu_collective_backend != GpuCollectiveBackend::New ||
         !transfer || !workspace ||
         !validTreeEndpoint(endpoint, *workspace, *transfer,
                            view.max_group_size))) {
        return "explicit tree requires new backend, Simple and Tree v1 "
               "endpoints";
    }
    if (!endpoint.empty() && !workspace) {
        return "device group endpoint requires a collective workspace, but the "
               "rank did not publish one";
    }
    if (view.gpu_collective_backend && member.isActive() &&
        !endpoint.supportsBackend(*view.gpu_collective_backend)) {
        return "active member does not support the group's GPU collective "
               "backend";
    }
    return nullptr;
}

}  // namespace mooncake
