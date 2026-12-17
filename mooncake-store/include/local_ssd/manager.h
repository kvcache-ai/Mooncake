#pragma once

#include <boost/functional/hash.hpp>
#include <atomic>
#include <memory>
#include <cstdint>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "mutex.h"
#include "types.h"

namespace mooncake {

// Registry of LocalSSD clients, their reported capacity/used bytes, and
// optional cold-write endpoints.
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
    // A mount survives endpoint updates but never an unregister/register
    // cycle, even if the same client session immediately registers again.
    using Mount = std::shared_ptr<const std::atomic<bool>>;
    Mount FindMount(const UUID& client_id) const;

    struct CapacityChange {
        int64_t previous_bytes;
        int64_t current_bytes;
    };

    struct Usage {
        int64_t total_capacity_bytes;
        int64_t used_bytes;
    };

    // Re-registering returns SEGMENT_ALREADY_EXISTS and replaces the write
    // endpoint only if the supplied endpoint is nonempty.
    ErrorCode RegisterClient(const UUID& client_id,
                             std::string write_endpoint = {});
    struct RetiredClient {
        Mount mount;
        int64_t reported_capacity;
    };
    std::optional<RetiredClient> UnregisterClient(const UUID& client_id);
    // Shutdown only. Take the remaining contributions once, after all writers
    // stop.
    int64_t TakeReportedCapacity();

    bool HasClient(const UUID& client_id) const;

    tl::expected<CapacityChange, ErrorCode> ReportCapacity(
        const UUID& client_id, int64_t bytes);

    std::optional<Usage> GetUsage(const UUID& client_id) const;
    // Reserve only on a writable mount and return its current endpoint.
    std::optional<std::string> TryReserveColdWrite(const UUID& client_id,
                                                   uint64_t bytes);
    bool AdjustUsedBytes(const UUID& client_id, int64_t delta,
                         const Mount& expected = {});

    std::optional<std::string> GetWriteEndpoint(const UUID& client_id) const;
    std::vector<UUID> GetWriteEndpointClients() const;

   private:
    struct ClientRecord {
        // Registration and the endpoint are protected by mutex_. Operations
        // on different clients can update their stats independently.
        std::shared_ptr<std::atomic<bool>> mounted =
            std::make_shared<std::atomic<bool>>(true);
        std::string write_endpoint;
        mutable Mutex stats_mutex;
        int64_t total_capacity_bytes GUARDED_BY(stats_mutex){0};
        int64_t used_bytes GUARDED_BY(stats_mutex){0};
    };

    mutable std::shared_mutex mutex_;
    std::unordered_map<UUID, ClientRecord, boost::hash<UUID>> clients_;
};

}  // namespace mooncake
