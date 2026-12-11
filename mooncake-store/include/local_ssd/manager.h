#pragma once

#include <atomic>
#include <boost/functional/hash.hpp>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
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
    struct CapacityChange {
        int64_t previous_bytes;
        int64_t current_bytes;
    };

    struct Usage {
        int64_t total_capacity_bytes;
        int64_t used_bytes;
    };

    ErrorCode RegisterClient(const UUID& client_id,
                             std::string write_endpoint = {});
    // Returns reported capacity if the client was registered.
    std::optional<int64_t> UnregisterClient(const UUID& client_id);

    bool HasClient(const UUID& client_id) const;

    // UUIDs of all registered LocalSSD clients. Used to rebuild client
    // liveness records after an HA snapshot restore.
    std::vector<UUID> GetClientIds() const;

    tl::expected<CapacityChange, ErrorCode> ReportCapacity(
        const UUID& client_id, int64_t bytes);

    std::optional<Usage> GetUsage(const UUID& client_id) const;
    bool TryReserveBytes(const UUID& client_id, uint64_t bytes);
    bool AdjustUsedBytes(const UUID& client_id, int64_t delta);

    std::optional<std::string> GetWriteEndpoint(const UUID& client_id) const;
    std::vector<std::pair<UUID, std::string>> SnapshotWriteEndpoints() const;

    void Clear();

   private:
    struct ClientRecord {
        explicit ClientRecord(std::string endpoint)
            : write_endpoint(std::move(endpoint)) {}

        // Unregistration removes the record from clients_ first, then takes
        // this lock exclusively to wait for operations that already found it.
        mutable std::shared_mutex lifecycle_mutex;
        mutable Mutex stats_mutex;
        int64_t total_capacity_bytes GUARDED_BY(stats_mutex){0};
        std::atomic<int64_t> used_bytes{0};
        std::string write_endpoint GUARDED_BY(stats_mutex);
    };

    struct ClientAccess {
        ClientAccess(UUID id, std::shared_ptr<ClientRecord> client)
            : client_id(id),
              record(std::move(client)),
              lifecycle_lock(record->lifecycle_mutex) {}
        ClientAccess(ClientAccess&&) noexcept = default;
        ClientAccess& operator=(ClientAccess&&) noexcept = default;
        ClientAccess(const ClientAccess&) = delete;
        ClientAccess& operator=(const ClientAccess&) = delete;

        UUID client_id;
        std::shared_ptr<ClientRecord> record;
        std::shared_lock<std::shared_mutex> lifecycle_lock;
    };

    using ClientMap = std::unordered_map<UUID, std::shared_ptr<ClientRecord>,
                                         boost::hash<UUID>>;

    std::optional<ClientAccess> FindClient(const UUID& client_id) const;
    std::vector<ClientAccess> SnapshotClients() const;
    static void WaitForOperations(const ClientMap& clients);

    mutable std::shared_mutex mutex_;
    ClientMap clients_;
};

}  // namespace mooncake
