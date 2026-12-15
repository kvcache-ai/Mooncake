#pragma once

#include <array>
#include <boost/functional/hash.hpp>
#include <cstddef>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <utility>

#include "types.h"

namespace mooncake {

// Per-client shared/exclusive lock serializing local SSD mount/unmount against
// replica publication into ObjectStore. Ordered above Tier 4 KeySlot and above
// Tier 5 LocalSsdManager / LocalSsdTaskDispatcher.
class LocalSsdMountLock final {
    struct Entry {
        std::shared_mutex mutex;
        // Includes waiters. Protected by the shard mutex.
        size_t holders{0};
    };

    struct Shard {
        // The shard lock protects only the map and holder counts. Each
        // client has a distinct lock even when a cold put needs several
        // clients in the same shard.
        std::mutex mutex;
        std::unordered_map<UUID, Entry, boost::hash<UUID>> entries;

        std::shared_mutex& Acquire(const UUID& client_id);
        void Release(const UUID& client_id);
    };

    template <class Lock>
    class Guard final {
       public:
        Guard() = default;
        Guard(Guard&&) noexcept = default;
        Guard& operator=(Guard other) noexcept {
            std::swap(shard_, other.shard_);
            std::swap(client_id_, other.client_id_);
            lock_.swap(other.lock_);
            return *this;
        }
        ~Guard() {
            if (lock_.owns_lock()) {
                lock_.unlock();
                shard_->Release(client_id_);
            }
        }

       private:
        friend class LocalSsdMountLock;
        Guard(Shard& shard, const UUID& client_id)
            : shard_(&shard),
              client_id_(client_id),
              lock_(shard.Acquire(client_id)) {}

        Shard* shard_{nullptr};
        UUID client_id_{0, 0};
        Lock lock_;
    };

   public:
    using SharedGuard = Guard<std::shared_lock<std::shared_mutex>>;
    using ExclusiveGuard = Guard<std::unique_lock<std::shared_mutex>>;

    [[nodiscard]] SharedGuard LockShared(const UUID& client_id) const;
    [[nodiscard]] ExclusiveGuard LockExclusive(const UUID& client_id) const;
    [[nodiscard]] size_t EntryCountForTesting() const;

   private:
    Shard& ShardFor(const UUID& client_id) const {
        return shards_[boost::hash<UUID>{}(client_id) % shards_.size()];
    }

    mutable std::array<Shard, 64> shards_;
};

}  // namespace mooncake
