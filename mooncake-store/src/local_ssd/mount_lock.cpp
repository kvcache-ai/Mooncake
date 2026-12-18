#include "local_ssd/mount_lock.h"

namespace mooncake {

std::shared_mutex& LocalSsdMountLock::Shard::Acquire(const UUID& client_id) {
    std::lock_guard lock(mutex);
    auto& entry = entries[client_id];
    ++entry.holders;
    // Rehash preserves references to entries. Wait for the client lock
    // only after dropping the shard lock.
    return entry.mutex;
}

void LocalSsdMountLock::Shard::Release(const UUID& client_id) {
    decltype(entries)::node_type removed;
    std::lock_guard lock(mutex);
    auto it = entries.find(client_id);
    if (--it->second.holders == 0) {
        removed = entries.extract(it);
    }
}

LocalSsdMountLock::SharedGuard LocalSsdMountLock::LockShared(
    const UUID& client_id) const {
    return SharedGuard(ShardFor(client_id), client_id);
}

LocalSsdMountLock::ExclusiveGuard LocalSsdMountLock::LockExclusive(
    const UUID& client_id) const {
    return ExclusiveGuard(ShardFor(client_id), client_id);
}

size_t LocalSsdMountLock::EntryCountForTesting() const {
    size_t count = 0;
    for (auto& shard : shards_) {
        std::lock_guard lock(shard.mutex);
        count += shard.entries.size();
    }
    return count;
}

}  // namespace mooncake
