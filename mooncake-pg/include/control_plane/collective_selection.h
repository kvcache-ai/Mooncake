#ifndef MOONCAKE_PG_CONTROL_PLANE_COLLECTIVE_SELECTION_H
#define MOONCAKE_PG_CONTROL_PLANE_COLLECTIVE_SELECTION_H

#include <optional>
#include <string_view>
#include <vector>

#include "control_plane/control_types.h"
#include "error_types.h"

namespace mooncake {

using DeviceTransferRouteTable =
    std::vector<std::vector<DeviceTransferRouteInfo>>;

struct GpuCollectiveSelection {
    GpuCollectiveBackend backend;
    std::vector<DeviceCollectiveAlgorithmChoice> algorithm_choices;
};

// Parses the coordinator's collective algorithm policy from
// MOONCAKE_PG_COLLECTIVE_ALGORITHM.
//
// Syntax:
//   <algorithm>
//   or <op>:<rule>[,<rule>...][;<op>:<rule>...]
//   where each <rule> is <algorithm>[@<max_bytes>]
//
// Format & Semantics:
//   - A bare algorithm name ("ring", "oneshot", "tree", or "twoshot") sets the
//     AllReduce algorithm for all sizes.
//   - Operations are separated by ';', and per-operation rules by ','.
//   - '@max_bytes' is an inclusive upper bound; omit it for no upper bound.
//   - Sizes are unsigned decimal bytes, with optional KiB, MiB or GiB suffixes.
//   - Rules for an operation are sorted by bound, smallest first.
//   - Textual order only matters when bounds are equal.
//
// Behavior & Fallback:
//   - Unset, empty, whitespace-only, or "auto": use the automatic policy.
//   - For each configured op, explicit rules cover [0, largest max_bytes].
//   - Explicit rules take precedence within that range.
//   - Other operations and sizes above that range retain the automatic policy.
//   - No fallback if the selected algorithm is unsupported or unavailable.
//
// Examples:
//   unset, "", or "auto":
//     Let the coordinator automatically choose algorithms based on
//     capabilities.
//   "tree" or "allreduce:tree":
//     Use Tree for AllReduce across all sizes. Other operations keep their
//     automatic policy.
//   "alltoall:pairwise;gather:star;scatter:star":
//     Use Pairwise for AllToAll and Star for Gather/Scatter.
//   "broadcast:star;reduce:star":
//     Use Star instead of Ring for the two rooted operations.
//   "allreduce:oneshot@512KiB":
//     Use OneShot for AllReduce inputs <= 512 KiB. Larger inputs and other
//     operations keep their automatic policy.
//   "allreduce:ring;allgather:ring":
//     Use Ring for both AllReduce and AllGather across all sizes.
//   "allreduce:twoshot@4MiB,ring;allgather:oneshot@512KiB":
//     AllReduce uses TwoShot for inputs <= 4 MiB and Ring for larger inputs.
//     AllGather uses OneShot for inputs <= 512 KiB and keeps its automatic
//     policy for larger inputs.
//   "allreduce:ring@1048576":
//     Force Ring for AllReduce inputs <= 1 MiB, including sizes that would
//     otherwise use OneShot. Larger inputs and other operations keep their
//     automatic policy.
[[nodiscard]] PGResult<
    std::optional<std::vector<DeviceCollectiveAlgorithmChoice>>>
parseCollectiveAlgorithmChoices(std::string_view value);

// Select the GPU collective backend and algorithm choices for a bootstrapping
// group. Returns an empty selection for CPU groups or groups with no active
// members. Pass an empty route table if route installation is incomplete.
[[nodiscard]] PGResult<std::optional<GpuCollectiveSelection>>
selectGpuCollective(
    const GroupView& view, const DeviceTransferRouteTable& installed_routes,
    const std::optional<std::vector<DeviceCollectiveAlgorithmChoice>>&
        algorithm_choices_override);

// Validate that active members satisfy the group's committed GPU collective
// backend and algorithm choices. Pass nullptr for installed_routes to validate
// only member preferences and endpoints.
[[nodiscard]] PGResult<void> validateCollectiveSelection(
    const GroupView& view,
    const DeviceTransferRouteTable* installed_routes = nullptr);

}  // namespace mooncake

#endif  // MOONCAKE_PG_CONTROL_PLANE_COLLECTIVE_SELECTION_H
