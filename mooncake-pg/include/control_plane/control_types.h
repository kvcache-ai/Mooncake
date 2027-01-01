#ifndef MOONCAKE_PG_CONTROL_PLANE_CONTROL_TYPES_H
#define MOONCAKE_PG_CONTROL_PLANE_CONTROL_TYPES_H

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <ylt/struct_pack/compatible.hpp>

#include "common_types.h"

namespace mooncake {

// Bootstrap ID: Backend type ("cpu:" or "device:") + PyTorch-assigned group_id.
using GroupBootstrapId = std::string;
// Coordinator-assigned unique group id
using GroupId = std::string;
using DeviceUUID = std::array<uint8_t, 16>;

// Resolves a registration only against runtime groups stored under the same
// GroupBootstrapId, i.e. the same device kind and PyTorch group id.
// An exact match requires both rank_order and max_group_size to be equal.
//
// CreateOrAttach:
//   * Attach when exactly one existing group is an exact match.
//   * Create a new group when there is no exact match.
//   * Reject multiple exact matches and never modify an existing rank_order.
//
// AttachOrExtend:
//   * Resolve exactly one matching or prefix-compatible existing order with
//     the same max_group_size. An assigned slot can reattach or initiate an
//     extension when it is not active.
//   * Reject zero or multiple compatible groups and never create a new
//     group.
enum class GroupBootstrapIdResolvePolicy : uint8_t {
    CreateOrAttach = 0,
    AttachOrExtend = 1,
};

// Process-level state for a rank.
// All transitions are driven by the Coordinator.
enum class RankState : uint8_t {
    Offline = 0,
    Synced = 1,
    Healthy = 2,
};

// Route-specific bootstrap metadata published by one device transfer service.
// `route_key` and `version` identify the in-process RouteProvider that can
// interpret `metadata`. Unknown routes are intentionally preserved so peers
// with different locally available hardware can still exchange endpoints.
struct RouteEndpoint {
    std::string route_key;
    uint32_t version = 0;
    std::vector<uint8_t> metadata;

    bool operator==(const RouteEndpoint&) const = default;
};

// Process-level collective buffer in DTS's peer-accessible region.
struct DeviceCollectiveWorkspaceEndpoint {
    uint64_t buffer_offset = 0;
    uint64_t buffer_size = 0;

    bool operator==(const DeviceCollectiveWorkspaceEndpoint&) const = default;
};

// Process-level metadata for the device transfer service.
struct DeviceTransferEndpoint {
    uint64_t region_address = 0;
    uint64_t region_size = 0;

    std::vector<RouteEndpoint> routes;
    // Orders publications within a rank epoch. Publishing alone does not
    // request an installation or invalidate installed resources.
    uint64_t version = 0;

    bool operator==(const DeviceTransferEndpoint&) const = default;
};

// Process-level endpoints selected by the Coordinator for one installation.
// endpoints and rank_epochs are indexed by GlobalRank.
struct DeviceTransferSnapshot {
    std::vector<std::optional<DeviceTransferEndpoint>> endpoints;
    std::vector<uint64_t> rank_epochs;
    std::vector<GlobalRank> participants;
    uint64_t version = 0;

    bool operator==(const DeviceTransferSnapshot&) const = default;
};

// Communicator-local signals interpreted by Simple primitives. Payload uses
// the process-level collective workspace.
struct SimpleEndpoint {
    uint64_t signal_offset = 0;
    uint32_t signal_count = 0;

    bool operator==(const SimpleEndpoint&) const = default;
};

// Communicator-local control signals interpreted by LL primitives.
struct LLEndpoint {
    uint64_t signal_offset = 0;
    uint32_t signal_count = 0;
    DeviceUUID device_uuid{};
    // Hardware peers supporting native atomics from this device.
    std::vector<DeviceUUID> native_atomic_peer_uuids;

    bool operator==(const LLEndpoint&) const = default;
};

// Private one-shot packet storage.
struct OneShotEndpoint {
    uint64_t buffer_offset = 0;
    uint64_t buffer_size = 0;

    bool operator==(const OneShotEndpoint&) const = default;
};

inline constexpr uint32_t kTreeEndpointVersion = 1;

// Tree borrows Simple and the process workspace; it publishes capability only.
struct TreeEndpoint {
    uint32_t version = kTreeEndpointVersion;
    bool operator==(const TreeEndpoint&) const = default;
};

// Two-shot reuses Simple signals and the shared workspace. Its initial direct
// path conservatively requires native atomic P2P access for signal updates.
inline constexpr uint32_t kTwoShotEndpointVersion = 1;

struct TwoShotEndpoint {
    uint32_t version = kTwoShotEndpointVersion;
    DeviceUUID device_uuid{};
    std::vector<DeviceUUID> native_atomic_peer_uuids;

    bool operator==(const TwoShotEndpoint&) const = default;
};

// Runtime, protocol and algorithm endpoints owned by one communicator.
struct DeviceGroupEndpoint {
    // Runtime-owned signal slice for synchronizing one GroupView incarnation.
    // Each slot is written only by the peer with the matching InGroupRank.
    uint64_t view_epoch_signal = 0;
    uint32_t view_epoch_signal_count = 0;

    std::optional<SimpleEndpoint> simple;
    std::optional<LLEndpoint> ll;
    std::optional<OneShotEndpoint> one_shot;
    // A plain appended optional would change struct_pack's wire type hash.
    // compatible preserves the #4372 schema; old messages decode as absent.
    struct_pack::compatible<TreeEndpoint, 20260930> tree;
    struct_pack::compatible<TwoShotEndpoint, 20261030> two_shot;

    [[nodiscard]] bool empty() const noexcept {
        return view_epoch_signal_count == 0 && !simple.has_value() &&
               !ll.has_value() && !one_shot.has_value() && !tree.has_value() &&
               !two_shot.has_value();
    }

    // Ring is the baseline; LL and one-shot resources are optional.
    [[nodiscard]] bool hasAllRequiredEndpoints() const noexcept {
        return view_epoch_signal_count != 0 && simple.has_value();
    }

    [[nodiscard]] bool supportsTree() const noexcept {
        return hasAllRequiredEndpoints() && tree &&
               tree->version == kTreeEndpointVersion;
    }

    [[nodiscard]] bool supportsBackend(
        GpuCollectiveBackend backend) const noexcept {
        switch (backend) {
            case GpuCollectiveBackend::Legacy:
                return true;
            case GpuCollectiveBackend::New:
                return hasAllRequiredEndpoints();
        }
        return false;
    }

    bool operator==(const DeviceGroupEndpoint&) const = default;
};

// Transfer Engine P2P exports of the two collective receive buffers. A peer
// whose host_id is equal and whose peer-copy policy (MOONCAKE_PG_NVLINK_COPY)
// admits device_uuid may map them and store chunks directly instead of going
// through Transfer Engine writes.
struct CollectivePeerEndpoint {
    // Kernel boot id of the publishing process.
    std::string host_id;
    // GPU that holds the receive buffers.
    DeviceUUID device_uuid{};
    // One device::exportP2pMemory() result per collective receive buffer.
    std::vector<std::vector<int32_t>> recv_buffer_handles;

    bool operator==(const CollectivePeerEndpoint&) const = default;
};

// A host worker's optional same-host inbox for collective sync flags.
struct CollectiveLocalSyncEndpoint {
    uint32_t version = 1;
    uint64_t region_bytes = 0;
    uint64_t instance_id = 0;
    std::string handle;

    bool operator==(const CollectiveLocalSyncEndpoint&) const = default;
};

// Group-level, per-(group_id, rank) buffer/sync/P2P addresses.
struct GroupEndpointInfo {
    // Coordinator-assigned endpoint version.
    // The Agent publishes with 0 (it does not know the epoch);
    // the Coordinator fills it in before pushing the ViewUpdate.
    uint64_t endpoint_epoch = 0;

    // collective
    uint64_t send_buffer[2] = {};
    uint64_t recv_buffer[2] = {};
    uint64_t send_sync[2] = {};
    uint64_t recv_sync[2] = {};

    // p2p
    uint64_t p2p_credit_region = 0;
    uint64_t p2p_ack_region = 0;

    // Empty for CPU communicators and ranks without device algorithms.
    DeviceGroupEndpoint device_collective;

    // Absent when the rank does not export its receive buffers. A plain field
    // would change struct_pack's wire type hash. compatible keeps the schema
    // of older builds, which decode it as absent.
    struct_pack::compatible<CollectivePeerEndpoint, 20261126> collective_peer;
    struct_pack::compatible<CollectiveLocalSyncEndpoint, 20261226>
        collective_local_sync;

    bool operator==(const GroupEndpointInfo&) const = default;
};

// State of one rank inside a GroupView.
//
// Founding member:
//   None ------------(initial group declaration)-----------> Active
//
// Joining member:
//   None ----------------(registerGroup)-------------------> Inactive
//   Inactive ---(joinGroup confirms local preparation)-----> AwaitingActivation
//   AwaitingActivation --(Coordinator activates the rank)--> Active
//
// Active -----------------------(deactivate)-----------------------> Inactive
// AwaitingActivation ------(new agent session or offline)----------> Inactive
// Inactive/AwaitingActivation/Active ----(unregisterGroup)---------> Left
// Left --------------------------(registerGroup)-------------------> Inactive
//
// Only Active participates in collectives.
// AwaitingActivation may become activatable once its endpoint, health, and
// connectivity are ready; Inactive may not.
enum class GroupMemberState : uint8_t {
    None = 0,                // slot has not registered with this group
    Inactive = 1,            // registered, but not ready for activation
    AwaitingActivation = 2,  // local join preparation is complete
    Active = 3,              // committed collective participant
    Left = 4,                // explicitly left (called destroy_group)
};

// Rank state inside a single GroupView.
struct GroupMember {
    GroupMemberState status = GroupMemberState::None;
    // GPU ranks advertise a concrete preference at registration. CPU ranks
    // leave it empty because this decision does not govern CPU collectives.
    std::optional<GpuCollectiveBackend> preferred_gpu_collective_backend;
    std::optional<GroupEndpointInfo> endpoint;

    bool isNone() const { return status == GroupMemberState::None; }
    bool isActive() const { return status == GroupMemberState::Active; }
    bool isAwaitingActivation() const {
        return status == GroupMemberState::AwaitingActivation;
    }
    bool isMember() const {
        return status == GroupMemberState::Inactive ||
               status == GroupMemberState::AwaitingActivation ||
               status == GroupMemberState::Active;
    }
    bool hasLeft() const { return status == GroupMemberState::Left; }
    bool hasEndpoint() const { return endpoint.has_value(); }

    bool operator==(const GroupMember&) const = default;
};

// Group lifecycle status.
//
//   Bootstrapping      - collecting endpoints and waiting for all active ranks
//                        to become Healthy with valid endpoints.
//   BootstrapSyncing   - Coordinator initiated 2PC barrier; waiting for all
//                        active ranks to ACK the initial ViewUpdate.
//                        If a peer dies here, waitUntilGroupReady() hangs
//                        until its timeout.
//   Ready              - barrier complete; all ranks ready for data-plane
//                        transfers.
enum class GroupStatus : uint8_t {
    Bootstrapping = 0,
    BootstrapSyncing = 1,
    Ready = 2,
};

enum class DeviceAllReduceAlgorithm : uint8_t {
    Ring = 1,
    OneShot = 2,
    Tree = 3,
    TwoShot = 4,
};

// Coordinator-provided upper bounds, in increasing byte order.
struct DeviceAllReduceAlgorithmChoice {
    uint64_t max_bytes = 0;
    DeviceAllReduceAlgorithm algorithm = DeviceAllReduceAlgorithm::Ring;

    bool operator==(const DeviceAllReduceAlgorithmChoice&) const = default;
};

// Runtime state for a group.
struct GroupView {
    GroupId group_id;
    GroupStatus status = GroupStatus::Bootstrapping;
    uint64_t epoch = 0;
    bool auto_deactivate = true;
    // Coordinator-selected implementation for active GPU group members. It is
    // empty for CPU groups and until a GPU group leaves Bootstrapping.
    std::optional<GpuCollectiveBackend> gpu_collective_backend;
    std::vector<DeviceAllReduceAlgorithmChoice> all_reduce_algorithm_choices;
    int32_t max_group_size = 0;          // fixed in-group slot capacity
    std::vector<GlobalRank> rank_order;  // InGroupRank -> GlobalRank
    std::vector<GroupMember> members;    // indexed by GlobalRank

    bool operator==(const GroupView&) const = default;
};

struct LinkEvent {
    enum class EventType : uint8_t {
        None = 0,
        Success = 1,
        Failure = 2,
    };

    std::vector<EventType> events;
    // The Coordinator-assigned epoch of the target rank observed by the
    // event source.  This is parallel to events and prevents a late event for
    // an old process incarnation from being attributed to its replacement.
    std::vector<uint64_t> target_rank_epochs;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_CONTROL_PLANE_CONTROL_TYPES_H
