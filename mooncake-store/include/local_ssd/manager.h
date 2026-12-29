#pragma once

#include <atomic>
#include <boost/functional/hash.hpp>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "local_ssd/mount_state.h"
#include "types.h"

namespace mooncake {

// Registry of LocalSSD clients, their reported capacity/used bytes, per-mount
// lifecycle state, and optional cold-write endpoints.
//
// Split across three separate components by responsibility and lock order:
// - LocalSsdMountLock: per-client shared/exclusive lock ordered above
//   KeySlot to serialize mount/unmount across LocalSsdManager,
//   LocalSsdTaskDispatcher, and ObjectStore replica publication.
// - LocalSsdManager (this class): Tier 5 leaf resource/capacity/endpoint
//   ledger only; acquires no upstream locks.
// - LocalSsdTaskDispatcher: independent Tier 5 leaf tiering task queues and
//   in-flight offload tracking, decoupled from storage capacity accounting.
class LocalSsdManager {
   public:
    struct CapacityChange {
        int64_t previous_bytes;
        int64_t current_bytes;
    };

    struct Usage {
        int64_t total_capacity_bytes;
        int64_t used_bytes;
    };

    // Re-registering updates a nonempty endpoint; a new owner_session starts a
    // fresh LocalDiskMountState, clears any prior endpoint, and returns the
    // replaced mount's capacity.
    std::optional<int64_t> RegisterClient(
        const UUID& client_id, std::string write_endpoint = {},
        ClientSessionSharedPtr owner_session = nullptr);
    // Invalidates the current mount and returns reported capacity if present.
    std::optional<int64_t> UnregisterClient(const UUID& client_id);

    bool HasClient(const UUID& client_id) const;

    std::shared_ptr<LocalDiskMountState> GetMountState(
        const UUID& client_id) const;

    tl::expected<CapacityChange, ErrorCode> ReportCapacity(
        const UUID& client_id, int64_t bytes);

    std::optional<Usage> GetUsage(const UUID& client_id) const;

    // Reserve bytes on an eligible writable mount as an RAII reservation.
    tl::expected<LocalDiskReservation, ErrorCode> Reserve(
        const UUID& writer_id, uint64_t bytes,
        LocalDiskCapacityPolicy capacity_policy,
        LocalDiskOwnerScope owner_scope);

    bool AdjustUsedBytes(const UUID& client_id, int64_t delta);

    std::optional<std::string> GetWriteEndpoint(const UUID& client_id) const;
    std::vector<UUID> GetWriteEndpointClients() const;

   private:
    struct ClientRecord {
        std::string write_endpoint;
        std::atomic<int64_t> total_capacity_bytes{0};
        std::shared_ptr<LocalDiskMountState> mount;
    };

    mutable std::shared_mutex mutex_;
    std::unordered_map<UUID, ClientRecord, boost::hash<UUID>> clients_;
};

}  // namespace mooncake
