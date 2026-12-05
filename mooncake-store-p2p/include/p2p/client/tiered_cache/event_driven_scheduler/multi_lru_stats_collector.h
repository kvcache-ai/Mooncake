#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

#include "p2p/client/tiered_cache/event_driven_scheduler/event_driven_stats_collector.h"
#include "p2p/client/tiered_cache/event_driven_scheduler/frequency_sketch.h"
#include "p2p/client/tiered_cache/event_driven_scheduler/multi_lru.h"
#include "p2p/common/p2p_types.h"

namespace mooncake {

/**
 * @class MultiLRUStatsCollector
 * @brief TinyLFU frequency memory + 4-band MultiLRU over fast-tier residents.
 *
 * Concerns are separated: the FrequencySketch is a GLOBAL frequency
 * memory (never deleted on key removal), while the MultiLRU tracks ONLY keys
 * currently resident in the fast tier. Fast-tier residency is maintained purely
 * by the tier-aware OnDelete — there is no tier-agnostic
 * RemoveKey, because a fast-tier replica is often dropped while the key still
 * lives in the slow tier (so "last replica gone" would never fire).
 *
 * Locking: none of its own — sketch_ and fast_lru_ are each internally
 * thread-safe and are never locked simultaneously (every method acquires
 * sketch_'s lock and fast_lru_'s lock separately).
 */
class MultiLRUStatsCollector : public EventDrivenStatsCollector {
   public:
    explicit MultiLRUStatsCollector(size_t sketch_capacity,
                                    BandThresholds band_thresholds = {},
                                    uint32_t sample_size = 0);

    void SetFastTier(UUID fast_tier_id) override;
    void OnAccess(std::string_view key, UUID served_tier_id) override;
    void OnCommit(std::string_view key, UUID tier_id,
                  size_t size_bytes) override;
    void OnDelete(std::string_view key,
                  std::optional<UUID> tier_id = std::nullopt) override;
    uint64_t GetAccessFrequency(std::string_view key) const override;
    AccessStats GetHotKeyStats(size_t hot_key_num) const override;

    // Concrete-type extension used by EventDrivenClientScheduler's evict loop:
    // returns up to `max_n` eviction candidates by re-evaluating live sketch
    // frequencies over bounded LRU tail samples (`max(max_n, 64)` from kCold,
    // up to `512` from other bands before any sketch reset — or up to `4096`
    // after a reset — and wider when kCold needs more or may cross the
    // admission floor), ranking candidates by live band and recency while
    // keeping a 30% projected kCold admission floor against older live kWarm
    // entries within the sampled pool.
    std::vector<MultiLRUEntry> CollectEvictionCandidates(size_t max_n) const;

    // Remove `key` from fast_lru_ only if its mutation token still equals
    // `expected_version` (used by MultiLRUPolicy::DecideEvict to prune missing
    // phantom entries without dropping concurrently re-committed or refreshed
    // keys).
    bool PruneIfUnchanged(std::string_view key, uint64_t expected_version);

   private:
    // Protect kCold from being starved by stale kWarm entries between sketch
    // resets: whenever evicting a stored-cold entry would drop live kCold bytes
    // below 30% of remaining resident bytes, older live kWarm entries (smaller
    // seq) in the sampled pool yield ahead of it, while kHot / kVeryHot remain
    // strictly protected above kCold within the sampled pool.
    static constexpr double kMinColdByteRatio = 0.30;
    static constexpr size_t kMinTailProbe = 64;
    static constexpr size_t kNonColdTailProbe = 512;
    static constexpr size_t kMaxDecayedTailProbe = 4096;

    static uint64_t HashKey(std::string_view key) {
        return std::hash<std::string_view>{}(key);
    }

    bool IsFastTier(UUID tier_id) const {
        return fast_tier_set_ && tier_id == fast_tier_id_;
    }

    FrequencySketch sketch_;  // internally thread-safe
    MultiLRU fast_lru_;       // internally thread-safe

    UUID fast_tier_id_{};
    bool fast_tier_set_ = false;
};

}  // namespace mooncake
