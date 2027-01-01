#ifndef MOONCAKE_PG_CONTROL_PLANE_COLLECTIVE_SELECTION_H
#define MOONCAKE_PG_CONTROL_PLANE_COLLECTIVE_SELECTION_H

#include "control_plane/control_types.h"

namespace mooncake {

// Resolve the active group's backend and algorithm policy without publishing a
// view. The coordinator owns membership, epochs and lifecycle only.
bool selectGpuCollectives(GroupView& view,
                          std::optional<DeviceAllReduceAlgorithm> requested);

bool preservesCollectiveSelection(
    const GroupView& current, GroupView candidate,
    std::optional<DeviceAllReduceAlgorithm> requested);

// Return a rejection reason, or nullptr when the request is compatible.
const char* validateCollectivePreference(
    std::optional<GpuCollectiveBackend> preferred,
    std::optional<DeviceAllReduceAlgorithm> requested);
const char* validateCollectiveJoin(
    const GroupView& view, GlobalRank rank,
    std::optional<DeviceAllReduceAlgorithm> requested,
    bool allow_missing_endpoint);
const char* validateCollectiveEndpoint(
    const GroupView& view, GlobalRank rank, const GroupEndpointInfo& info,
    const std::optional<DeviceTransferEndpoint>& transfer,
    const std::optional<DeviceCollectiveWorkspaceEndpoint>& workspace,
    std::optional<DeviceAllReduceAlgorithm> requested);

}  // namespace mooncake

#endif
