#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <list>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "utils.h"  // StringHash

namespace mooncake {

/**
 * @enum HeatBand
 * @brief Frequency-derived heat band for a key.
 */
enum class HeatBand : uint8_t {
    kCold = 0,
    kWarm = 1,
    kHot = 2,
    kVeryHot = 3,
};

inline constexpr int kNumHeatBands = 4;

/**
 * @struct BandThresholds
 * @brief Frequency cutoffs that map a key's access frequency to a HeatBand.
 *
 * Bands are half-open frequency ranges:
 *   cold     [0, warm)
 *   warm     [warm, hot)
 *   hot      [hot, very_hot)
 *   very-hot [very_hot, inf)
 *
 * Operator-tunable via scheduler config; defaults to warm=3, hot=8,
 * very_hot=15. Must be strictly increasing with warm >= 1 so all four bands are
 * reachable (warm < 1 would leave the cold band empty). Run values through
 * ValidateBandThresholds before use.
 */
struct BandThresholds {
    uint64_t warm = 3;       // freq >= warm  -> at least warm band
    uint64_t hot = 8;        // freq >= hot   -> at least hot band
    uint64_t very_hot = 15;  // freq >= very_hot -> very-hot band
};

inline HeatBand BandOf(uint64_t freq, const BandThresholds& t) {
    if (freq >= t.very_hot) return HeatBand::kVeryHot;
    if (freq >= t.hot) return HeatBand::kHot;
    if (freq >= t.warm) return HeatBand::kWarm;
    return HeatBand::kCold;
}

/**
 * @brief Repair an out-of-range BandThresholds in place, warning on each fix.
 *
 * Enforces warm >= 1 < hot < very_hot by clamping upward (rather than silently
 * banding keys): warm is raised to 1, then hot/very_hot are pushed to at
 * least one above their predecessor. Mirrors the watermark-validation style in
 * the scheduler factory.
 */
inline void ValidateBandThresholds(BandThresholds& t) {
    if (t.warm < 1) {
        LOG(WARNING) << "band_warm_threshold (" << t.warm
                     << ") must be >= 1; clamping to 1";
        t.warm = 1;
    }
    if (t.hot <= t.warm) {
        LOG(WARNING) << "band_hot_threshold (" << t.hot
                     << ") must be > band_warm_threshold (" << t.warm
                     << "); clamping to " << (t.warm + 1);
        t.hot = t.warm + 1;
    }
    if (t.very_hot <= t.hot) {
        LOG(WARNING) << "band_veryhot_threshold (" << t.very_hot
                     << ") must be > band_hot_threshold (" << t.hot
                     << "); clamping to " << (t.hot + 1);
        t.very_hot = t.hot + 1;
    }
}

/**
 * @struct MultiLRUEntry
 * @brief A snapshot row returned by MultiLRU enumeration helpers.
 */
struct MultiLRUEntry {
    std::string key;
    size_t size_bytes = 0;
    HeatBand band = HeatBand::kCold;
    uint64_t seq = 0;      // recency order (higher = more recent)
    uint64_t version = 0;  // per-mutation token for compare-and-remove
};

/**
 * @class MultiLRU
 * @brief Four banded LRU lists (cold/warm/hot/very-hot) over the set of keys
 *        resident in the fast tier.
 *
 * Each band is a doubly-linked recency list (front = MRU, back = LRU). A key's
 * band is its frequency band; re-classification on access moves it between
 * bands while preserving recency within a band. Thread-safe — every public
 * method locks an internal mutex.
 *
 * Precondition: the aggregate `size_bytes` of all simultaneously resident keys
 * must fit in `size_t` (always true for physical cache capacity).
 */
class MultiLRU {
   public:
    // Banding thresholds default to BandThresholds{} (3/8/15); pass operator-
    // configured (and validated) thresholds to override.
    explicit MultiLRU(BandThresholds thresholds = {})
        : thresholds_(thresholds) {}

    const BandThresholds& thresholds() const { return thresholds_; }

    // Insert (or refresh) a key at the MRU of the band derived from `freq`. If
    // the key is already present, its size is updated and it is moved to that
    // band's MRU position. Takes a raw frequency and computes the band itself,
    // mirroring Touch() (callers no longer hand-roll BandOf).
    void Insert(std::string_view key, size_t size_bytes, uint64_t freq) {
        std::lock_guard<std::mutex> lock(mu_);
        const HeatBand band = BandOf(freq, thresholds_);
        auto it = index_.find(key);
        if (it != index_.end()) {
            auto node_it = it->second;
            const int old_b = static_cast<int>(node_it->band);
            const size_t old_size = node_it->size_bytes;
            band_bytes_[old_b] -= old_size;
            total_bytes_ -= old_size;
            node_it->size_bytes = size_bytes;
            node_it->seq = ++next_mru_seq_;
            node_it->version = ++next_version_;
            MoveToBand(node_it, band, Recency::kMru);
            band_bytes_[static_cast<int>(band)] += size_bytes;
            total_bytes_ += size_bytes;
            return;
        }
        InsertNodeLocked(key, size_bytes, band, Recency::kMru);
    }

    // Insert (or refresh) a key at the LRU end of its band, so that band offers
    // it as a candidate first. For a record recovered from an authoritative
    // index rather than observed: its band is known from `freq`, its recency is
    // not, and entering at the MRU would push it past keys that really were
    // touched. A key that is already resident keeps its position unless its
    // band changed, because that position is real evidence this call has none
    // of. Every refresh advances `version` so compare-and-remove tokens stay
    // invalidated across size updates as well as moves.
    void InsertColdest(std::string_view key, size_t size_bytes, uint64_t freq) {
        std::lock_guard<std::mutex> lock(mu_);
        const HeatBand band = BandOf(freq, thresholds_);
        auto it = index_.find(key);
        if (it != index_.end()) {
            auto node_it = it->second;
            const int old_b = static_cast<int>(node_it->band);
            const size_t old_size = node_it->size_bytes;
            band_bytes_[old_b] -= old_size;
            total_bytes_ -= old_size;
            node_it->size_bytes = size_bytes;
            node_it->version = ++next_version_;
            if (node_it->band != band) {
                node_it->seq = --next_lru_seq_;
                MoveToBand(node_it, band, Recency::kLru);
            }
            band_bytes_[static_cast<int>(node_it->band)] += size_bytes;
            total_bytes_ += size_bytes;
            return;
        }
        InsertNodeLocked(key, size_bytes, band, Recency::kLru);
    }

    // Recompute the key's band from `freq` and move it to that band's MRU.
    // No-op if the key is not resident. Returns true if the key was present.
    bool Touch(std::string_view key, uint64_t freq) {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = index_.find(key);
        if (it == index_.end()) {
            return false;
        }
        auto node_it = it->second;
        const HeatBand band = BandOf(freq, thresholds_);
        const int src_b = static_cast<int>(node_it->band);
        const int dst_b = static_cast<int>(band);
        if (src_b != dst_b) {
            band_bytes_[src_b] -= node_it->size_bytes;
            band_bytes_[dst_b] += node_it->size_bytes;
        }
        node_it->seq = ++next_mru_seq_;
        node_it->version = ++next_version_;
        MoveToBand(node_it, band, Recency::kMru);
        return true;
    }

    // Remove a key from whatever band holds it. Returns true if removed.
    bool Remove(std::string_view key) {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = index_.find(key);
        if (it == index_.end()) {
            return false;
        }
        EraseLocked(it);
        return true;
    }

    // Remove `key` only if its current mutation token still equals
    // `expected_version`. Used to self-heal stale/phantom entries without
    // dropping a key that was concurrently re-committed or refreshed.
    bool RemoveIfVersionMatches(std::string_view key,
                                uint64_t expected_version) {
        std::lock_guard<std::mutex> lock(mu_);
        auto it = index_.find(key);
        if (it == index_.end() || it->second->version != expected_version) {
            return false;
        }
        EraseLocked(it);
        return true;
    }

    bool Contains(std::string_view key) const {
        std::lock_guard<std::mutex> lock(mu_);
        return index_.find(key) != index_.end();
    }

    size_t Size() const {
        std::lock_guard<std::mutex> lock(mu_);
        return index_.size();
    }

    // Hottest-first: very-hot MRU->LRU, then hot MRU->LRU, ... until `n` rows
    // are collected. Only as many as exist are returned.
    std::vector<MultiLRUEntry> CollectHot(size_t n) const {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<MultiLRUEntry> out;
        if (n == 0) return out;
        out.reserve(std::min(n, index_.size()));
        for (int band = kNumHeatBands - 1; band >= 0; --band) {
            for (const auto& node : lists_[band]) {  // front(MRU) -> back(LRU)
                if (out.size() >= n) return out;
                out.push_back(MultiLRUEntry{node.key, node.size_bytes,
                                            node.band, node.seq, node.version});
            }
        }
        return out;
    }

    // Coldest-first eviction candidates: cold band LRU->MRU, then warm, ...,
    // up to `max_n`. Within a band, the LRU (back) comes first.
    std::vector<MultiLRUEntry> CollectColdFirst(size_t max_n) const {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<MultiLRUEntry> out;
        if (max_n == 0) return out;
        out.reserve(std::min(max_n, index_.size()));
        for (int band = 0; band < kNumHeatBands; ++band) {
            const auto& list = lists_[band];
            for (auto rit = list.rbegin(); rit != list.rend(); ++rit) {
                if (out.size() >= max_n) return out;
                out.push_back(MultiLRUEntry{rit->key, rit->size_bytes,
                                            rit->band, rit->seq, rit->version});
            }
        }
        return out;
    }

    // Sample a bounded eviction candidate pool under a single lock acquisition
    // for live frequency re-ranking outside `mu_`:
    //  - First appends up to `max(max_n, min_tail_probe)` entries from kCold
    //    (LRU->MRU) and writes the count to `*out_cold_count`.
    //  - Then appends bounded LRU tails from non-cold bands (at least
    //    `min(non_cold_tail_limit, max(max_n, min_tail_probe))` per band, and
    //    up to `max(max_n, min_tail_probe)` from kWarm whenever evicting the
    //    sampled kCold prefix could drop kCold below `min_cold_byte_ratio`),
    //    always guaranteeing `out_pool.size() >= min(max_n, Size())`.
    void CollectEvictionPool(size_t max_n, double min_cold_byte_ratio,
                             size_t min_tail_probe, size_t non_cold_tail_limit,
                             std::vector<MultiLRUEntry>& out_pool,
                             size_t* out_cold_count, size_t* out_cold_bytes,
                             size_t* out_total_bytes) const {
        out_pool.clear();
        std::lock_guard<std::mutex> lock(mu_);
        const size_t cold_bytes = band_bytes_[0];
        const size_t total_bytes = total_bytes_;
        if (out_cold_count != nullptr) {
            *out_cold_count = 0;
        }
        if (out_cold_bytes != nullptr) {
            *out_cold_bytes = cold_bytes;
        }
        if (out_total_bytes != nullptr) {
            *out_total_bytes = total_bytes;
        }
        if (max_n == 0 || index_.empty()) {
            return;
        }

        const size_t cold_probe = std::max(max_n, min_tail_probe);
        const size_t cold_take = std::min(cold_probe, lists_[0].size());
        out_pool.reserve(
            std::min(index_.size(), cold_take + non_cold_tail_limit));
        size_t cold_sampled_bytes = 0;
        for (auto rit = lists_[0].rbegin();
             rit != lists_[0].rend() && out_pool.size() < cold_take; ++rit) {
            cold_sampled_bytes += rit->size_bytes;
            out_pool.push_back(MultiLRUEntry{
                rit->key, rit->size_bytes, rit->band, rit->seq, rit->version});
        }
        if (out_cold_count != nullptr) {
            *out_cold_count = out_pool.size();
        }

        const size_t rem_cold_bytes = cold_bytes > cold_sampled_bytes
                                          ? cold_bytes - cold_sampled_bytes
                                          : 0;
        const size_t rem_total_bytes = total_bytes > cold_sampled_bytes
                                           ? total_bytes - cold_sampled_bytes
                                           : 0;
        const bool cold_may_cross_floor =
            (total_bytes > 0 &&
             static_cast<double>(cold_bytes) <
                 min_cold_byte_ratio * static_cast<double>(total_bytes)) ||
            (rem_total_bytes > 0 &&
             static_cast<double>(rem_cold_bytes) <
                 min_cold_byte_ratio * static_cast<double>(rem_total_bytes));

        size_t remaining_needed =
            (max_n > out_pool.size()) ? (max_n - out_pool.size()) : 0;
        const size_t probe_floor =
            std::min(non_cold_tail_limit, std::max(max_n, min_tail_probe));
        for (int b = 1; b < kNumHeatBands; ++b) {
            const auto& list = lists_[b];
            if (list.empty()) {
                continue;
            }
            const size_t tail_probe = (b == 1 && cold_may_cross_floor)
                                          ? std::max(max_n, min_tail_probe)
                                          : probe_floor;
            const size_t take =
                std::min(std::max(remaining_needed, tail_probe), list.size());
            size_t taken = 0;
            for (auto rit = list.rbegin(); rit != list.rend() && taken < take;
                 ++rit, ++taken) {
                out_pool.push_back(MultiLRUEntry{rit->key, rit->size_bytes,
                                                 rit->band, rit->seq,
                                                 rit->version});
            }
            remaining_needed =
                remaining_needed > taken ? remaining_needed - taken : 0;
        }
    }

   private:
    static constexpr uint64_t kSeqOrigin = uint64_t{1} << 63;

    struct Node {
        std::string key;
        size_t size_bytes = 0;
        HeatBand band = HeatBand::kCold;
        uint64_t seq = 0;
        uint64_t version = 0;
    };
    using ListIter = std::list<Node>::iterator;
    using IndexMap =
        std::unordered_map<std::string, ListIter, StringHash, std::equal_to<>>;

    // Which end of a band's list a node lands on: kMru = front (evicted last),
    // kLru = back (evicted first).
    enum class Recency { kMru, kLru };

    void EraseLocked(IndexMap::iterator it) {
        auto node_it = it->second;
        const int src_b = static_cast<int>(node_it->band);
        band_bytes_[src_b] -= node_it->size_bytes;
        total_bytes_ -= node_it->size_bytes;
        index_.erase(it);
        lists_[src_b].erase(node_it);
    }

    // Splice `node_it` to one end of `target_band`'s list, updating its band
    // tag. std::list::splice preserves the iterator, so `index_` stays valid
    // without re-insertion.
    void MoveToBand(ListIter node_it, HeatBand target_band, Recency where) {
        auto& dst = lists_[static_cast<int>(target_band)];
        auto& src = lists_[static_cast<int>(node_it->band)];
        node_it->band = target_band;
        dst.splice(where == Recency::kMru ? dst.begin() : dst.end(), src,
                   node_it);
    }

    // Add a node for a key that is not resident yet.
    //
    // The node is built in a local list and only spliced into lists_ after
    // index_ names it. Doing it the other way round -- push_front then
    // index_.emplace -- means a throwing emplace (a rehash under memory
    // pressure) leaves a node in lists_ that index_ does not name: every
    // enumeration keeps returning that key, Remove() cannot find it, and
    // nothing can ever take it out again. splice() is the only step that
    // touches lists_ and it cannot throw, so a failure here changes nothing.
    void InsertNodeLocked(std::string_view key, size_t size_bytes,
                          HeatBand band, Recency where) {
        std::list<Node> staged;
        const uint64_t seq = (where == Recency::kMru) ? (next_mru_seq_ + 1)
                                                      : (next_lru_seq_ - 1);
        const uint64_t version = next_version_ + 1;
        staged.push_front(
            Node{std::string(key), size_bytes, band, seq, version});
        index_.emplace(staged.front().key, staged.begin());
        if (where == Recency::kMru) {
            ++next_mru_seq_;
        } else {
            --next_lru_seq_;
        }
        ++next_version_;
        const int b = static_cast<int>(band);
        auto& list = lists_[b];
        list.splice(where == Recency::kMru ? list.begin() : list.end(), staged,
                    staged.begin());
        band_bytes_[b] += size_bytes;
        total_bytes_ += size_bytes;
    }

    const BandThresholds thresholds_;  // frequency -> band cutoffs (immutable)
    mutable std::mutex mu_;
    // lists_[band]: front = MRU (highest seq), back = LRU (lowest seq).
    std::list<Node> lists_[kNumHeatBands];
    size_t band_bytes_[kNumHeatBands]{};
    size_t total_bytes_ = 0;
    // Dual-direction monotonic sequence numbers preserve strict LRU->MRU order
    // across both MRU inserts/touches and InsertColdest() LRU placements.
    uint64_t next_mru_seq_ = kSeqOrigin;
    uint64_t next_lru_seq_ = kSeqOrigin;
    uint64_t next_version_ = 0;
    IndexMap index_;
};

}  // namespace mooncake
