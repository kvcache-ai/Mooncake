#pragma once

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <vector>

namespace mooncake {

/**
 * @file frequency_sketch.h
 * @brief Thread-safe 4-bit Count-Min Sketch with periodic halving decay
 *        (TinyLFU frequency estimator, Caffeine-style 64-bit word table).
 *
 * Sizing & indexing:
 *   - Allocates `max(1, capacity)` 64-bit words (`16 * max(1, capacity)` 4-bit
 *     counters total).
 *   - The 16 nibbles inside each 64-bit word are partitioned disjointly across
 *     the 4 hash rows: row `r` (`0..3`) owns nibbles `[4*r, 4*r + 3]`, giving
 *     `4 * table_.size()` independent counters per row.
 *   - Indexing extracts `nibble_in_row = h & 3` from the low 2 bits and
 *     `cell = (h >> 2) % table_.size()` from the upper 62 bits so power-of-2
 *     table sizes never alias cell and nibble selection.
 *   - Once the tracked non-saturated increment / commit counter reaches
 *     `sample_size` (default `10 * table_.size()`, saturated at `UINT32_MAX`,
 *     matching Caffeine's `W = 10 * C`), every counter is halved (bitwise
 *     right-shift with per-nibble mask `0x7777...`) and the tracked counter is
 *     adjusted for truncated odd nibbles before halving so stale history decays
 *     exponentially.
 *
 * Hashing:
 *   4 independent splitmix64 finalizers (one per row). Thread-safe via an
 *   internal mutex.
 */
class FixedDecayPolicy {
   public:
    static constexpr uint32_t kDefaultSampleMultiplier = 10;

    explicit FixedDecayPolicy(uint32_t sample_size)
        : sample_size_(sample_size) {}

    static FixedDecayPolicy FromCapacity(size_t capacity) {
        constexpr size_t kMaxCap =
            std::numeric_limits<uint32_t>::max() / kDefaultSampleMultiplier;
        const uint32_t sample =
            (capacity > kMaxCap)
                ? std::numeric_limits<uint32_t>::max()
                : static_cast<uint32_t>(capacity * kDefaultSampleMultiplier);
        return FixedDecayPolicy(sample);
    }

    bool ShouldDecay(uint32_t increments_since_last_reset) const {
        return increments_since_last_reset >= sample_size_;
    }

    uint32_t sample_size() const { return sample_size_; }

   private:
    uint32_t sample_size_;
};

class FrequencySketch {
   public:
    // Minimum table size is 1 word (16 4-bit counters). When sample_size == 0,
    // derive the decay threshold from the effective capacity (`table_.size()`)
    // so capacity == 0 still ages instead of disabling resets.
    explicit FrequencySketch(size_t capacity, uint32_t sample_size = 0)
        : table_(std::max<size_t>(1, capacity), 0),
          sample_size_(
              sample_size == 0
                  ? FixedDecayPolicy::FromCapacity(table_.size()).sample_size()
                  : sample_size) {}

    // Bump all 4 rows (saturating at 15). Triggers a halving reset on
    // threshold.
    void Increment(uint64_t key) {
        std::lock_guard<std::mutex> lock(mu_);
        IncrementLocked(key);
    }

    // Fused Increment + Estimate under one lock acquisition. Equivalent to
    // Increment(key) followed by Estimate(key), with half the mutex traffic on
    // the OnAccess hot path.
    uint32_t IncrementAndEstimate(uint64_t key) {
        std::lock_guard<std::mutex> lock(mu_);
        if (table_.empty()) {
            return 0;
        }
        bool added = false;
        uint32_t min_count = std::numeric_limits<uint32_t>::max();
        for (int row = 0; row < kDepth; ++row) {
            const Slot slot = LocateInTable(table_.size(), key, row);
            if (IncrementAt(slot.cell, slot.nibble)) {
                added = true;
            }
            min_count = std::min<uint32_t>(
                min_count, CountAt(table_, slot.cell, slot.nibble));
        }
        if (added) {
            ++size_;
            if (sample_size_ != 0 && size_ >= sample_size_) {
                ResetLocked();
                // The halving invalidated the counts read above; recompute.
                return EstimateLocked(key);
            }
        }
        return min_count;
    }

    // Read the key's current frequency estimate while advancing the decay
    // window counter by 1 without incrementing the key's own 4-bit counters.
    // Used on cache commits/misses so write-heavy workloads (OnCommit >>
    // OnAccess) still age the sketch proportionally to total cache traffic
    // without double-counting a commit as an access hit.
    uint32_t EstimateAndAdvanceDecay(uint64_t key) {
        std::lock_guard<std::mutex> lock(mu_);
        if (table_.empty()) {
            return 0;
        }
        ++size_;
        if (sample_size_ != 0 && size_ >= sample_size_) {
            ResetLocked();
        }
        return EstimateLocked(key);
    }

    // Minimum of the 4 row counters (standard Count-Min upper bound, 0..15).
    uint32_t Estimate(uint64_t key) const {
        std::lock_guard<std::mutex> lock(mu_);
        return EstimateLocked(key);
    }

    // Estimate a batch of hashed keys in bounded 512-key lock slices without
    // copying the counter table, so unlimited eviction scans cannot stall
    // concurrent hot-path readers/writers on mu_. If one or more halving resets
    // occur between slices, earlier slices are right-shifted by the elapsed
    // reset delta so all returned estimates are normalized to the final slice's
    // reset epoch (which is returned).
    uint64_t BatchEstimate(const std::vector<uint64_t>& keys,
                           std::vector<uint32_t>& out) const {
        return BatchEstimateImpl(keys, out, [](size_t) {});
    }

    // Halve all counters immediately (also triggered automatically at
    // sample_size_).
    void Reset() {
        std::lock_guard<std::mutex> lock(mu_);
        ResetLocked();
    }

    // Observability / testing helpers.
    uint32_t size() const {
        std::lock_guard<std::mutex> lock(mu_);
        return size_;
    }

    uint64_t reset_count() const {
        return reset_count_.load(std::memory_order_acquire);
    }

    size_t MemoryBytes() const { return table_.size() * sizeof(uint64_t); }

    size_t NonZeroCounterCount() const {
        std::lock_guard<std::mutex> lock(mu_);
        size_t nonzero = 0;
        for (uint64_t word : table_) {
            for (int n = 0; n < 16; ++n) {
                if (((word >> (n * 4)) & 0xFULL) != 0) {
                    ++nonzero;
                }
            }
        }
        return nonzero;
    }

   private:
    friend struct FrequencySketchTestAccess;

    template <typename AfterChunkFn>
    uint64_t BatchEstimateImpl(const std::vector<uint64_t>& keys,
                               std::vector<uint32_t>& out,
                               AfterChunkFn&& after_chunk) const {
        out.resize(keys.size());
        constexpr size_t kChunkSize = 512;
        if (keys.size() <= kChunkSize) {
            std::lock_guard<std::mutex> lock(mu_);
            const uint64_t epoch = reset_count_.load(std::memory_order_relaxed);
            for (size_t i = 0; i < keys.size(); ++i) {
                out[i] = EstimateLocked(keys[i]);
            }
            return epoch;
        }
        std::vector<uint64_t> chunk_epochs;
        chunk_epochs.reserve((keys.size() + kChunkSize - 1) / kChunkSize);
        size_t chunk_idx = 0;
        for (size_t base = 0; base < keys.size();
             base += kChunkSize, ++chunk_idx) {
            const size_t end = std::min(keys.size(), base + kChunkSize);
            {
                std::lock_guard<std::mutex> lock(mu_);
                chunk_epochs.push_back(
                    reset_count_.load(std::memory_order_relaxed));
                for (size_t i = base; i < end; ++i) {
                    out[i] = EstimateLocked(keys[i]);
                }
            }
            if (end < keys.size()) {
                after_chunk(chunk_idx);
            }
        }
        const uint64_t final_epoch = chunk_epochs.back();
        for (size_t c = 0; c + 1 < chunk_epochs.size(); ++c) {
            const uint64_t delta = final_epoch - chunk_epochs[c];
            if (delta == 0) {
                continue;
            }
            const size_t base = c * kChunkSize;
            const size_t end = std::min(keys.size(), base + kChunkSize);
            if (delta >= 4) {
                std::fill(out.begin() + static_cast<std::ptrdiff_t>(base),
                          out.begin() + static_cast<std::ptrdiff_t>(end), 0u);
            } else {
                for (size_t i = base; i < end; ++i) {
                    out[i] >>= delta;
                }
            }
        }
        return final_epoch;
    }

    static constexpr int kDepth = 4;
    static constexpr uint64_t kResetMask = 0x7777777777777777ULL;
    static constexpr uint64_t kOneMask = 0x1111111111111111ULL;

    struct Slot {
        size_t cell;
        uint8_t nibble;
    };

    // Row-partitioned disjoint indexing: each row `r` owns 4 nibbles
    // `[4*r, 4*r + 3]` inside every 64-bit word. Low 2 bits select the nibble
    // within the row's 4-nibble slice; upper 62 bits select the 64-bit word,
    // avoiding bit-aliasing for power-of-2 table sizes and eliminating
    // cross-row self-collision even when table_size == 1.
    static Slot LocateInTable(size_t table_size, uint64_t key, int row) {
        const uint64_t h = Hash(key, row);
        const uint8_t nibble =
            static_cast<uint8_t>((row << 2) | static_cast<int>(h & 3u));
        const size_t cell = static_cast<size_t>((h >> 2) % table_size);
        return Slot{cell, nibble};
    }

    static uint32_t CountAt(const std::vector<uint64_t>& table, size_t cell,
                            uint8_t nibble) {
        return static_cast<uint32_t>(
            (table[cell] >> (static_cast<unsigned>(nibble) * 4u)) & 0xFULL);
    }

    static uint32_t EstimateInTable(const std::vector<uint64_t>& table,
                                    uint64_t key) {
        if (table.empty()) {
            return 0;
        }
        uint32_t min_count = std::numeric_limits<uint32_t>::max();
        for (int row = 0; row < kDepth; ++row) {
            const Slot slot = LocateInTable(table.size(), key, row);
            min_count = std::min<uint32_t>(
                min_count, CountAt(table, slot.cell, slot.nibble));
        }
        return min_count;
    }

    void IncrementLocked(uint64_t key) {
        if (table_.empty()) {
            return;
        }
        bool added = false;
        for (int row = 0; row < kDepth; ++row) {
            const Slot slot = LocateInTable(table_.size(), key, row);
            if (IncrementAt(slot.cell, slot.nibble)) {
                added = true;
            }
        }
        if (added) {
            ++size_;
            if (sample_size_ != 0 && size_ >= sample_size_) {
                ResetLocked();
            }
        }
    }

    uint32_t EstimateLocked(uint64_t key) const {
        return EstimateInTable(table_, key);
    }

    void ResetLocked() {
        uint64_t count = 0;
        for (auto& word : table_) {
            count += static_cast<uint64_t>(std::popcount(word & kOneMask));
            word = (word >> 1) & kResetMask;
        }
        const uint64_t dec = count >> 2;
        const uint32_t adj =
            (dec >= size_) ? 0u : (size_ - static_cast<uint32_t>(dec));
        size_ = adj >> 1;
        reset_count_.fetch_add(1, std::memory_order_release);
    }

    // Returns true if the counter was below 15 and got incremented.
    bool IncrementAt(size_t cell, uint8_t nibble) {
        const unsigned offset = static_cast<unsigned>(nibble) * 4u;
        const uint64_t mask = 0xFULL << offset;
        if ((table_[cell] & mask) != mask) {
            table_[cell] += (1ULL << offset);
            return true;
        }
        return false;
    }

    // 4 independent splitmix64 finalizers. Each row uses a distinct additive
    // increment and two distinct odd multipliers, so no two rows share
    // structure.
    static uint64_t Hash(uint64_t key, int row) {
        static constexpr uint64_t kInc[kDepth] = {
            0x9E3779B97F4A7C15ULL, 0xD1B54A32D192ED03ULL, 0xCA5A826395121157ULL,
            0x2545F4914F6CDD1DULL};
        static constexpr uint64_t kMulA[kDepth] = {
            0xBF58476D1CE4E5B9ULL, 0xC2B2AE3D27D4EB4FULL, 0xFF51AFD7ED558CCDULL,
            0x9FB21C651E98DF25ULL};
        static constexpr uint64_t kMulB[kDepth] = {
            0x94D049BB133111EBULL, 0x165667B19E3779F9ULL, 0xC4CEB9FE1A85EC53ULL,
            0x9E3779B97F4A7C15ULL};
        uint64_t x = key + kInc[row];
        x = (x ^ (x >> 30)) * kMulA[row];
        x = (x ^ (x >> 27)) * kMulB[row];
        x ^= x >> 31;
        return x;
    }

    mutable std::mutex mu_;
    std::vector<uint64_t> table_;
    uint32_t size_ = 0;
    uint32_t sample_size_;
    std::atomic<uint64_t> reset_count_{0};
};

}  // namespace mooncake
