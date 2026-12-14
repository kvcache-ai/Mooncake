#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <string_view>

#include "metadata/object_route.h"

namespace mooncake {

namespace metadata {
class Namespace;
class NamespaceTable;
class ObjectView;
}  // namespace metadata

namespace eviction {
class EvictionPolicy;
class EvictionObserver;
class Evictor;
class Reclaimer;
}  // namespace eviction

// Read-lock-safe eviction verdict for filesystem DFS candidates.
enum class DfsEvictionDecision : uint8_t {
    kAccept,
    kDefer,
    kReject,
};

// Storage supplies allocation identities. Only the object owner can open
// the directory, validate a candidate and retire the corresponding record.
class StorageEvictionHost {
   public:
    using Time = std::chrono::system_clock::time_point;
    struct Hooks {
        const eviction::EvictionPolicy* policy{nullptr};
        std::function<DfsEvictionDecision(const metadata::ObjectView&, Time,
                                          bool)>
            decide_dfs;
        std::function<void(metadata::Namespace&, const route::WriteGuard&)>
            tear_down;
        std::function<bool()> admits_workers;
        std::function<bool(const std::function<void()>&)> with_state_read_lock;
    };
    StorageEvictionHost() = default;
    StorageEvictionHost(metadata::NamespaceTable& table, Hooks hooks)
        : table_(&table), hooks_(std::move(hooks)) {}
    [[nodiscard]] bool Valid() const noexcept {
        return table_ && hooks_.admits_workers && hooks_.with_state_read_lock;
    }
    [[nodiscard]] bool HasDfsPolicy() const noexcept {
        return Valid() && hooks_.decide_dfs && hooks_.tear_down;
    }
    [[nodiscard]] bool HasKvcsPolicy() const noexcept {
        return Valid() && hooks_.policy;
    }
    bool AdmitsWorkers() const { return Valid() && hooks_.admits_workers(); }
    bool WithStateReadLock(const std::function<void()>& fn) const {
        return Valid() && hooks_.with_state_read_lock(fn);
    }
    // Shards can retire independently. An immutable bucket is checked
    // before storage commits it, then detached by exact allocation.
    DfsEvictionDecision ReclaimShard(std::string_view key, int shard,
                                     uint64_t offset, Time now,
                                     bool fallback) const;
    DfsEvictionDecision CheckBucketMember(
        std::string_view key, const DistributedFSDescriptor& allocation,
        Time now, bool fallback) const;
    Time DetachBucketMember(std::string_view key,
                            const DistributedFSDescriptor& allocation) const;
    // The provider supplies physical deletion and metrics. Bind the catalog
    // here so neither the table nor a mutable policy escapes to storage.
    [[nodiscard]] eviction::Evictor MakeKvcsEvictor(
        eviction::Reclaimer& reclaimer,
        eviction::EvictionObserver& metrics) const;

   private:
    metadata::NamespaceTable* table_ = nullptr;
    Hooks hooks_;
};

}  // namespace mooncake
