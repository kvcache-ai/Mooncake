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

    // Re-registering returns SEGMENT_ALREADY_EXISTS and replaces the write
    // endpoint only if the supplied endpoint is nonempty. Supplying a new
    // owner_session invalidates the previous mount incarnation and allocates
    // a fresh LocalDiskMountState.
    ErrorCode RegisterClient(const UUID& client_id,
                             std::string write_endpoint = {},
                             ClientSessionSharedPtr owner_session = nullptr);
    // Atomically marks the client's current mount invalid and returns reported
    // capacity if the client was registered.
    std::optional<int64_t> UnregisterClient(const UUID& client_id);

    bool HasClient(const UUID& client_id) const;
    // Fast mount + write-endpoint + liveness + capacity precheck mirroring
    // Reserve() without copying the endpoint string.
    bool CanAdmit(const UUID& client_id, uint64_t bytes,
                  LocalDiskCapacityPolicy policy =
                      LocalDiskCapacityPolicy::kStrictFree) const;

    std::shared_ptr<LocalDiskMountState> GetMountState(
        const UUID& client_id) const;

    tl::expected<CapacityChange, ErrorCode> ReportCapacity(
        const UUID& client_id, int64_t bytes);

    std::optional<Usage> GetUsage(const UUID& client_id) const;

    // Reserve bytes on an eligible writable mount according to capacity and
    // owner scope policies. Returns an RAII reservation holding the mount
    // incarnation whose used_bytes was debited.
    tl::expected<LocalDiskReservation, ErrorCode> Reserve(
        const UUID& writer_id, uint64_t bytes,
        LocalDiskCapacityPolicy capacity_policy =
            LocalDiskCapacityPolicy::kStrictFree,
        LocalDiskOwnerScope owner_scope = LocalDiskOwnerScope::kAnyEligible);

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
