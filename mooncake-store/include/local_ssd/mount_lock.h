#pragma once

#include <boost/functional/hash.hpp>
#include <cstddef>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>

#include "types.h"

namespace mooncake {

// Per-client shared/exclusive lock serializing local SSD mount/unmount against
// replica publication into ObjectStore. Ordered above Tier 4 KeySlot and above
// Tier 5 LocalSsdManager / LocalSsdTaskDispatcher.
class LocalSsdMountLock final {
    struct Entry {
        mutable std::shared_mutex mutex;
    };

   public:
    class SharedGuard final {
       public:
        SharedGuard() = default;
        SharedGuard(SharedGuard&&) noexcept = default;
        SharedGuard& operator=(SharedGuard&& other) noexcept;
        SharedGuard(const SharedGuard&) = delete;
        SharedGuard& operator=(const SharedGuard&) = delete;
        ~SharedGuard();

       private:
        friend class LocalSsdMountLock;
        SharedGuard(const LocalSsdMountLock* owner, const UUID& client_id,
                    std::shared_ptr<Entry> entry);

        const LocalSsdMountLock* owner_{nullptr};
        UUID client_id_{0, 0};
        std::shared_ptr<Entry> entry_;
        std::shared_lock<std::shared_mutex> lock_;
    };

    class ExclusiveGuard final {
       public:
        ExclusiveGuard() = default;
        ExclusiveGuard(ExclusiveGuard&&) noexcept = default;
        ExclusiveGuard& operator=(ExclusiveGuard&& other) noexcept;
        ExclusiveGuard(const ExclusiveGuard&) = delete;
        ExclusiveGuard& operator=(const ExclusiveGuard&) = delete;
        ~ExclusiveGuard();

       private:
        friend class LocalSsdMountLock;
        ExclusiveGuard(const LocalSsdMountLock* owner, const UUID& client_id,
                       std::shared_ptr<Entry> entry);

        const LocalSsdMountLock* owner_{nullptr};
        UUID client_id_{0, 0};
        std::shared_ptr<Entry> entry_;
        std::unique_lock<std::shared_mutex> lock_;
    };

    [[nodiscard]] SharedGuard LockShared(const UUID& client_id) const;
    [[nodiscard]] ExclusiveGuard LockExclusive(const UUID& client_id) const;

    [[nodiscard]] size_t EntryCountForTesting() const;

   private:
    std::shared_ptr<Entry> AcquireEntry(const UUID& client_id) const;
    void ReleaseEntry(const UUID& client_id,
                      std::shared_ptr<Entry> entry) const;

    mutable std::mutex map_mutex_;
    mutable std::unordered_map<UUID, std::shared_ptr<Entry>, boost::hash<UUID>>
        entries_;
};

}  // namespace mooncake
