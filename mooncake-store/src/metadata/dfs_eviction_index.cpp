#include "metadata/dfs_eviction_index.h"

#include <algorithm>
#include <utility>

namespace mooncake {
namespace metadata {

void DfsEvictionIndex::File(const std::string& key,
                            Clock::time_point accessed_at) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = by_key_.find(key);
    if (it != by_key_.end()) {
        // Refile: remove the old time entry, insert the new one.
        auto range = by_time_.equal_range(it->second);
        for (auto time_it = range.first; time_it != range.second; ++time_it) {
            if (time_it->second == key) {
                by_time_.erase(time_it);
                break;
            }
        }
        it->second = accessed_at;
    } else {
        by_key_[key] = accessed_at;
    }
    by_time_.emplace(accessed_at, key);
}

void DfsEvictionIndex::Unfile(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = by_key_.find(key);
    if (it == by_key_.end()) return;
    auto range = by_time_.equal_range(it->second);
    for (auto time_it = range.first; time_it != range.second; ++time_it) {
        if (time_it->second == key) {
            by_time_.erase(time_it);
            break;
        }
    }
    by_key_.erase(it);
}

void DfsEvictionIndex::Touch(const std::string& key,
                             Clock::time_point accessed_at) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = by_key_.find(key);
    if (it == by_key_.end()) return;
    // Only move forward: a stale read must not lower the rank.
    if (accessed_at <= it->second) return;
    auto range = by_time_.equal_range(it->second);
    for (auto time_it = range.first; time_it != range.second; ++time_it) {
        if (time_it->second == key) {
            by_time_.erase(time_it);
            break;
        }
    }
    it->second = accessed_at;
    by_time_.emplace(accessed_at, key);
}

std::vector<DfsEvictionIndex::Entry> DfsEvictionIndex::Coldest(
    size_t limit) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Entry> result;
    result.reserve(std::min(limit, by_time_.size()));
    for (auto it = by_time_.begin();
         it != by_time_.end() && result.size() < limit; ++it) {
        result.push_back({it->second, it->first});
    }
    return result;
}

size_t DfsEvictionIndex::Size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return by_key_.size();
}

bool DfsEvictionIndex::Empty() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return by_key_.empty();
}

}  // namespace metadata
}  // namespace mooncake
