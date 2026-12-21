#pragma once

#include <boost/functional/hash.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "mutex.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

// Per-client promotion task queues and RemoveAll broadcast flags, decoupled
// from LocalSsdManager capacity/registration state and OffloadManager's
// downward offload queues. Will be retired once PromotionManager absorbs
// promotion queues.
class LocalSsdTaskDispatcher {
   public:
    LocalSsdTaskDispatcher() = default;

    ErrorCode RegisterClient(const UUID& client_id);
    bool UnregisterClient(const UUID& client_id);

    ErrorCode EnqueuePromotion(const UUID& client_id, PromotionTaskItem task);
    tl::expected<std::vector<PromotionTaskItem>, ErrorCode> TakePromotions(
        const UUID& client_id, size_t max_items);
    bool RemovePromotion(const UUID& client_id, const TenantId& tenant_id,
                         std::string_view key);
    bool TouchPromotion(const UUID& client_id, const TenantId& tenant_id,
                        std::string_view key);

    void RequestRemoveAll();
    tl::expected<bool, ErrorCode> ConsumeRemoveAll(const UUID& client_id);

   private:
    class ClientTaskQueue {
       public:
        ClientTaskQueue() = default;

        ErrorCode EnqueuePromotion(PromotionTaskItem task);
        std::vector<PromotionTaskItem> TakePromotions(size_t max_items);
        bool RemovePromotion(const TenantId& tenant_id, std::string_view key);
        // Re-mark a queued promotion as most-recently-touched. No-op (returns
        // false) when the key is not queued, e.g. already taken by a
        // heartbeat.
        bool TouchPromotion(const TenantId& tenant_id, std::string_view key);

        void RequestRemoveAll();
        bool ConsumeRemoveAll();

       private:
        struct PromotionEntry {
            PromotionTaskItem task;
            uint64_t seq;
        };

        mutable Mutex mutex_;
        std::unordered_map<std::string, PromotionEntry> pending_promotions_
            GUARDED_BY(mutex_);
        uint64_t promotion_seq_ GUARDED_BY(mutex_){0};
        bool pending_remove_all_ GUARDED_BY(mutex_){false};
    };

    struct ClientRecord {
        mutable std::shared_mutex lifecycle_mutex;
        ClientTaskQueue queue;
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

    mutable std::shared_mutex mutex_;
    ClientMap clients_;
};

}  // namespace mooncake
