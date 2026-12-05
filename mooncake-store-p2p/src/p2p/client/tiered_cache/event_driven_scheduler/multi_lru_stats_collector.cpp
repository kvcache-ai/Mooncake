#include "p2p/client/tiered_cache/event_driven_scheduler/multi_lru_stats_collector.h"

#include <algorithm>
#include <utility>

namespace mooncake {

MultiLRUStatsCollector::MultiLRUStatsCollector(size_t sketch_capacity,
                                               BandThresholds band_thresholds,
                                               uint32_t sample_size)
    : sketch_(sketch_capacity, sample_size), fast_lru_(band_thresholds) {}

void MultiLRUStatsCollector::SetFastTier(UUID fast_tier_id) {
    fast_tier_id_ = fast_tier_id;
    fast_tier_set_ = true;
}

void MultiLRUStatsCollector::OnAccess(std::string_view key,
                                      UUID served_tier_id) {
    // Every access bumps the global frequency memory, regardless of which tier
    // served it (separation of concerns); the fused call keeps it to one mutex
    // acquisition on the read hot path.
    const uint32_t freq = sketch_.IncrementAndEstimate(HashKey(key));
    // Re-classify the key's band on fast-tier hits only, avoiding fast_lru_
    // mutex contention on slow-tier-only hits and preventing delayed slow-tier
    // callbacks from downgrading a fast-tier promotion. Any promotion from
    // slow-tier reads (or concurrent fast-tier reordering) is observed via live
    // BatchEstimate during CollectEvictionCandidates.
    if (IsFastTier(served_tier_id)) {
        fast_lru_.Touch(key, freq);
    }
}

void MultiLRUStatsCollector::OnCommit(std::string_view key, UUID tier_id,
                                      size_t size_bytes) {
    if (!IsFastTier(tier_id)) {
        return;  // only fast-tier replicas enter the MultiLRU
    }
    if (size_bytes == 0) {
        // A zero-size entry contributes nothing to reclaim and cannot advance
        // the eviction target; keep it out of the MultiLRU entirely.
        return;
    }
    // A commit is NOT a frequency hit (the key's 4-bit counters are NOT
    // incremented), but it advances the sketch's decay window counter so
    // write-heavy workloads (OnCommit >> OnAccess) still age historical
    // frequencies proportionally to total cache turnover.
    const uint32_t freq = sketch_.EstimateAndAdvanceDecay(HashKey(key));
    fast_lru_.Insert(key, size_bytes, freq);
}

void MultiLRUStatsCollector::OnDelete(std::string_view key,
                                      std::optional<UUID> tier_id) {
    // Tier-aware: a delete on some other tier must NOT remove the
    // key from the fast-tier MultiLRU. Only an explicit fast-tier delete, or a
    // full-key delete (nullopt), drops fast-tier residency.
    if (tier_id.has_value() && !IsFastTier(tier_id.value())) {
        return;
    }
    fast_lru_.Remove(key);
    // The sketch is intentionally left intact: it is a global frequency memory
    // and should remember a key's heat across residency churn.
}

uint64_t MultiLRUStatsCollector::GetAccessFrequency(
    std::string_view key) const {
    return sketch_.Estimate(HashKey(key));
}

AccessStats MultiLRUStatsCollector::GetHotKeyStats(size_t hot_key_num) const {
    AccessStats stats;
    stats.metric = AccessStatMetric::kFrequency;
    for (auto& entry : fast_lru_.CollectHot(hot_key_num)) {
        AccessStatEntry out;
        out.key = std::move(entry.key);
        stats.hot_keys.push_back(std::move(out));
    }
    return stats;
}

bool MultiLRUStatsCollector::PruneIfUnchanged(std::string_view key,
                                              uint64_t expected_version) {
    return fast_lru_.RemoveIfVersionMatches(key, expected_version);
}

std::vector<MultiLRUEntry> MultiLRUStatsCollector::CollectEvictionCandidates(
    size_t max_n) const {
    if (max_n == 0) {
        return {};
    }

    std::vector<MultiLRUEntry> pool;
    size_t cold_count = 0;
    size_t cold_bytes = 0;
    size_t total_bytes = 0;
    // Once at least one sketch reset has occurred, entries still sitting in
    // kWarm / kHot / kVeryHot may have decayed into kCold; widen the non-cold
    // tail probe up to kMaxDecayedTailProbe so large eviction passes drain
    // decayed entries instead of evicting fresh kCold arrivals.
    const size_t non_cold_probe =
        sketch_.reset_count() > 0
            ? std::min(std::max(max_n, kMinTailProbe), kMaxDecayedTailProbe)
            : kNonColdTailProbe;
    fast_lru_.CollectEvictionPool(max_n, kMinColdByteRatio, kMinTailProbe,
                                  non_cold_probe, pool, &cold_count,
                                  &cold_bytes, &total_bytes);
    if (pool.empty()) {
        return {};
    }

    // Re-evaluate live frequencies for the entire sampled pool (both stored
    // cold and non-cold LRU tails) in one BatchEstimate call outside
    // fast_lru_'s mutex. BatchEstimate slices lock holds in 512-key chunks and
    // normalizes all chunks to the final reset epoch, catching both decayed
    // warm/hot keys and stored-cold keys promoted via slow-tier reads or
    // concurrent races.
    std::vector<uint64_t> hashes;
    hashes.reserve(pool.size());
    for (const auto& entry : pool) {
        hashes.push_back(HashKey(entry.key));
    }
    std::vector<uint32_t> freqs;
    (void)sketch_.BatchEstimate(hashes, freqs);

    auto sub_clamped = [](size_t& acc, size_t delta) {
        acc = acc > delta ? acc - delta : 0;
    };

    std::vector<size_t> live_bands[kNumHeatBands];
    const BandThresholds& thresholds = fast_lru_.thresholds();
    size_t sim_cold_bytes = cold_bytes;
    size_t sim_total_bytes = total_bytes;
    for (size_t i = 0; i < pool.size(); ++i) {
        const HeatBand live_band = BandOf(freqs[i], thresholds);
        pool[i].band = live_band;
        if (i < cold_count && live_band != HeatBand::kCold) {
            // Promoted out of stored kCold: exclude from live cold bytes.
            sub_clamped(sim_cold_bytes, pool[i].size_bytes);
        } else if (i >= cold_count && live_band == HeatBand::kCold) {
            // Decayed into live kCold: include in live cold bytes (capped at
            // resident total_bytes).
            const size_t headroom = sim_total_bytes > sim_cold_bytes
                                        ? sim_total_bytes - sim_cold_bytes
                                        : 0;
            sim_cold_bytes += std::min(pool[i].size_bytes, headroom);
        }
        live_bands[static_cast<int>(live_band)].push_back(i);
    }
    const auto idx_seq_asc = [&pool](size_t a, size_t b) {
        return pool[a].seq < pool[b].seq;
    };
    for (int b = 0; b < kNumHeatBands; ++b) {
        std::sort(live_bands[b].begin(), live_bands[b].end(), idx_seq_asc);
    }

    // Rank sampled victims by live band (cold -> warm -> hot -> very-hot) and
    // strict recency (`seq` ascending). When the next live-cold candidate is a
    // stored-cold entry whose eviction would drop remaining live kCold bytes
    // below kMinColdByteRatio of remaining resident bytes, let an older live
    // kWarm entry (`warm.seq < cold.seq`) yield ahead of it so kWarm cannot
    // starve fresh kCold entries between sketch resets. kHot / kVeryHot remain
    // protected above kCold within the sampled pool.
    const auto& live_cold = live_bands[0];
    const auto& live_warm = live_bands[1];
    const auto& live_hot = live_bands[2];
    const auto& live_veryhot = live_bands[3];

    std::vector<MultiLRUEntry> out;
    out.reserve(std::min(max_n, pool.size()));
    size_t ci = 0;
    size_t wi = 0;
    size_t hi = 0;
    size_t vi = 0;

    while (out.size() < max_n) {
        if (ci < live_cold.size()) {
            const size_t idx = live_cold[ci];
            const bool is_stored_cold = (idx < cold_count);
            auto& e = pool[idx];
            if (is_stored_cold && wi < live_warm.size() &&
                pool[live_warm[wi]].seq < e.seq) {
                const size_t after_cold = sim_cold_bytes > e.size_bytes
                                              ? sim_cold_bytes - e.size_bytes
                                              : 0;
                const size_t after_total = sim_total_bytes > e.size_bytes
                                               ? sim_total_bytes - e.size_bytes
                                               : 0;
                const bool would_breach_floor =
                    after_total > 0 &&
                    static_cast<double>(after_cold) <
                        kMinColdByteRatio * static_cast<double>(after_total);
                if (would_breach_floor) {
                    auto& w = pool[live_warm[wi++]];
                    sub_clamped(sim_total_bytes, w.size_bytes);
                    out.push_back(std::move(w));
                    continue;
                }
            }
            sub_clamped(sim_cold_bytes, e.size_bytes);
            sub_clamped(sim_total_bytes, e.size_bytes);
            out.push_back(std::move(e));
            ++ci;
            continue;
        }
        if (wi < live_warm.size()) {
            auto& e = pool[live_warm[wi++]];
            sub_clamped(sim_total_bytes, e.size_bytes);
            out.push_back(std::move(e));
            continue;
        }
        if (hi < live_hot.size()) {
            auto& e = pool[live_hot[hi++]];
            sub_clamped(sim_total_bytes, e.size_bytes);
            out.push_back(std::move(e));
            continue;
        }
        if (vi < live_veryhot.size()) {
            auto& e = pool[live_veryhot[vi++]];
            sub_clamped(sim_total_bytes, e.size_bytes);
            out.push_back(std::move(e));
            continue;
        }
        break;
    }
    return out;
}

}  // namespace mooncake
