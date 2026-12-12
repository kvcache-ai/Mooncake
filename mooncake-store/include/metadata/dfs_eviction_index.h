#pragma once

// DfsEvictionIndex: the candidate source for the KVCS DFS watermark evictor.
// An object enters when a DFS replica becomes COMPLETE (offload success) and
// leaves when its last DFS replica does (eviction, remove, teardown). The
// rank is the object's last-access time: the coldest DFS-backed objects are
// visited first.
//
// Unlike LeaseEvictionIndex, this index does not require a memory replica.
// An object whose memory replica was reclaimed after the offload completed
// stays filed here -- the KVCS DFS watermark evictor must be able to reclaim
// disk space that DRAM no longer mirrors. This index is owned by
// MasterService, not by Namespace, and is maintained at the exact points
// where DFS replicas are added and removed.

#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

namespace mooncake {
namespace metadata {

// Standalone LRU index of keys that have a COMPLETE DFS replica. Not an
// EvictionIndex subclass: it is not wired into the route's guard-release
// notifications. MasterService maintains it at the DFS replica add/remove
// call sites, and the KVCS DFS watermark evictor scans it directly.
class DfsEvictionIndex {
   public:
    using Clock = std::chrono::system_clock;

    // Records that "key" has a COMPLETE DFS replica, at "accessed_at".
    // Re-filing the same key updates its rank.
    void File(const std::string& key, Clock::time_point accessed_at);

    // Records that "key" no longer has a DFS replica. Idempotent.
    void Unfile(const std::string& key);

    // Refreshes the last-access time of "key". No-op if not filed.
    void Touch(const std::string& key, Clock::time_point accessed_at);

    // Up to "limit" keys in ascending last-access order, starting from the
    // coldest. The caller decides which are actually due.
    struct Entry {
        std::string key;
        Clock::time_point accessed_at;
    };
    std::vector<Entry> Coldest(size_t limit) const;

    // Number of filed keys.
    size_t Size() const;

    // Whether the index is empty.
    bool Empty() const;

   private:
    mutable std::mutex mutex_;
    // Key -> last access time.
    std::map<std::string, Clock::time_point> by_key_;
    // Last-access time -> keys. Iteration is ascending: begin() is coldest.
    std::multimap<Clock::time_point, std::string> by_time_;
};

}  // namespace metadata
}  // namespace mooncake
