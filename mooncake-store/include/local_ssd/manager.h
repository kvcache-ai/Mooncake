#pragma once

#include <boost/functional/hash.hpp>
#include <atomic>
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
    struct Account {
        std::atomic<bool> registered{true};
        mutable Mutex stats_mutex;
        int64_t total_capacity_bytes GUARDED_BY(stats_mutex){0};
        int64_t used_bytes GUARDED_BY(stats_mutex){0};
    };

   public:
    using Registration = std::shared_ptr<const std::atomic<bool>>;

    // A snapshot of one mounted disk. Only the caller's shared mount lock
    // authorizes publication; the account never follows a client ID on reuse.
    struct Mount {
        Mount(std::shared_ptr<Account> account,
              std::shared_ptr<const std::string> endpoint)
            : write_endpoint(std::move(endpoint)),
              account_(std::move(account)) {}
        std::shared_ptr<const std::string> write_endpoint;

        Registration registration() const {
            return {account_, &account_->registered};
        }
        void AdjustUsedBytes(int64_t delta) const;

       private:
        std::shared_ptr<Account> account_;
    };
    std::optional<Mount> GetMount(const UUID& client_id) const;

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
    // Returns reported capacity if the client was registered.
    std::optional<int64_t> UnregisterClient(const UUID& client_id,
                                            Registration* retired = nullptr);

    bool HasClient(const UUID& client_id) const;

    tl::expected<CapacityChange, ErrorCode> ReportCapacity(
        const UUID& client_id, int64_t bytes);

    std::optional<Usage> GetUsage(const UUID& client_id) const;
    // Reserve only on a writable mount and return its current endpoint.
    std::optional<std::string> TryReserveColdWrite(
        const UUID& client_id, uint64_t bytes,
        Registration* registration = nullptr);
    bool AdjustUsedBytes(const UUID& client_id, int64_t delta,
                         const Registration& expected = {});

    std::optional<std::string> GetWriteEndpoint(const UUID& client_id) const;
    std::vector<UUID> GetWriteEndpointClients() const;

   private:
    struct ClientRecord {
        // Registration and the endpoint are protected by mutex_. Operations
        // on different clients can update their stats independently.
        std::shared_ptr<const std::string> write_endpoint;
        std::shared_ptr<Account> account = std::make_shared<Account>();
    };

    mutable std::shared_mutex mutex_;
    std::unordered_map<UUID, ClientRecord, boost::hash<UUID>> clients_;
};

}  // namespace mooncake
