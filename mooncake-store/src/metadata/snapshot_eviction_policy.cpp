#include "metadata/snapshot_eviction_policy.h"

#include <optional>

namespace mooncake {
namespace metadata {
namespace {

bool Needed(std::optional<uint32_t> children) {
    return children && *children != 1;
}

}  // namespace

void SnapshotEvictionPolicy::Apply(
    const std::vector<PrefixSnapshotChange>& changes) {
    std::lock_guard lock(lock_);
    for (const auto& [snapshot, before, after] : changes) {
        const int32_t change = Needed(after) - Needed(before);
        if (change == 0) continue;
        for (const std::string& key : snapshot->state_keys) {
            const auto it = counts_.try_emplace(key, 0).first;
            if ((it->second += change) == 0) counts_.erase(key);
        }
    }
}

bool SnapshotEvictionPolicy::EvictFirst(std::string_view state_key) const {
    std::lock_guard lock(lock_);
    const auto it = counts_.find(state_key);
    return it == counts_.end() || it->second <= 0;
}

}  // namespace metadata
}  // namespace mooncake
