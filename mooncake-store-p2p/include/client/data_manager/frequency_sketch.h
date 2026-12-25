#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <vector>

namespace mooncake {

/**
 * @file frequency_sketch.h
 * @brief Count-Min Sketch with 4-bit saturating counters and periodic halving
 *        decay — a TinyLFU frequency estimator (Caffeine-style 64-bit word
 *        table).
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
 *   - Once tracked non-saturated increments reach `sample_size` (default
 *     `10 * table_.size()`, saturated at `UINT32_MAX`, matching Caffeine's
 *     `W = 10 * C`), every counter is halved (bitwise right-shift with
 *     per-nibble mask `0x7777...`) and `size_` is adjusted for truncated odd
 *     nibbles before halving so stale history decays exponentially.
 *
 * Hashing:
 *   Each of the 4 rows runs an independent splitmix64 finalizer with its own
 *   (additive, multiplier_a, multiplier_b) constants.
 *
 * Threading:
 *   Thread-safe — every public method locks an internal mutex (except
 *   `memory_bytes()`, as `table_.size()` is immutable after construction).
 */
class FixedDecayPolicy {
   public:
    static constexpr uint32_t DEFAULT_SAMPLE_MULTIPLIER = 10;

    explicit FixedDecayPolicy(uint32_t sample_size)
        : sample_size_(sample_size) {}

    // min(capacity * 10, UINT32_MAX), with saturating multiply.
    static FixedDecayPolicy from_capacity(size_t capacity) {
        constexpr size_t MAX_CAP =
            std::numeric_limits<uint32_t>::max() / DEFAULT_SAMPLE_MULTIPLIER;
        const uint32_t sample =
            (capacity > MAX_CAP)
                ? std::numeric_limits<uint32_t>::max()
                : static_cast<uint32_t>(capacity * DEFAULT_SAMPLE_MULTIPLIER);
        return FixedDecayPolicy(sample);
    }

    bool should_decay(uint32_t increments_since_last_reset) const {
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
                  ? FixedDecayPolicy::from_capacity(table_.size()).sample_size()
                  : sample_size) {}

    // Bump all 4 rows (saturating at 15). Triggers a halving reset on
    // threshold.
    void increment(uint64_t key) {
        std::lock_guard<std::mutex> lock(mu_);
        increment_locked_(key);
    }

    // Fused Increment + Estimate: bump all 4 rows AND return the post-increment
    // Count-Min estimate in a single pass — one Hash() per row instead of the
    // two passes (8 hashes) that increment() then estimate() would do.
    uint32_t increment_and_estimate(uint64_t key) {
        std::lock_guard<std::mutex> lock(mu_);
        bool added = false;
        uint32_t min_count = std::numeric_limits<uint32_t>::max();
        for (int row = 0; row < DEPTH; ++row) {
            const Slot slot = locate_(key, row);
            if (increment_at_(slot.cell, slot.nibble)) {
                added = true;
            }
            min_count = std::min<uint32_t>(min_count,
                                           count_at_(slot.cell, slot.nibble));
        }
        if (added) {
            ++size_;
            if (size_ >= sample_size_) {
                reset_locked_();
                // The halving invalidated the counts read above; recompute.
                return estimate_locked_(key);
            }
        }
        return min_count;
    }

    // Count-Min estimate: min across the 4 rows. Range [0, 15].
    uint32_t estimate(uint64_t key) const {
        std::lock_guard<std::mutex> lock(mu_);
        return estimate_locked_(key);
    }

    // Halving decay: every nibble >>= 1; size_ is adjusted for lost odd low
    // bits before halving.
    void reset() {
        std::lock_guard<std::mutex> lock(mu_);
        reset_locked_();
    }

    // Observability / testing helpers.
    uint32_t size() const {
        std::lock_guard<std::mutex> lock(mu_);
        return size_;
    }

    uint64_t reset_count() const {
        std::lock_guard<std::mutex> lock(mu_);
        return reset_count_;
    }

    // Resident memory of the sketch table: 8 * max(1, capacity) bytes.
    // table_ size is fixed after construction.
    size_t memory_bytes() const { return table_.size() * sizeof(uint64_t); }

    size_t non_zero_counter_count() const {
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
    static constexpr int DEPTH = 4;
    static constexpr uint64_t ONE_MASK = 0x1111111111111111ULL;
    static constexpr uint64_t RESET_MASK = 0x7777777777777777ULL;

    struct Slot {
        size_t cell;
        uint8_t nibble;
    };

    // Row-partitioned disjoint indexing: each row `r` owns 4 nibbles
    // `[4*r, 4*r + 3]` inside every 64-bit word. Low 2 bits select the nibble
    // within the row's 4-nibble slice; upper 62 bits select the 64-bit word,
    // avoiding bit-aliasing for power-of-2 table sizes and eliminating
    // cross-row self-collision even when table_.size() == 1.
    Slot locate_(uint64_t key, int row) const {
        const uint64_t h = hash_(key, row);
        const uint8_t nibble =
            static_cast<uint8_t>((row << 2) | static_cast<int>(h & 3u));
        const size_t cell = static_cast<size_t>((h >> 2) % table_.size());
        return Slot{cell, nibble};
    }

    // --- Internal, NON-locking primitives (caller must hold mu_). ---

    void increment_locked_(uint64_t key) {
        bool added = false;
        for (int row = 0; row < DEPTH; ++row) {
            const Slot slot = locate_(key, row);
            if (increment_at_(slot.cell, slot.nibble)) {
                added = true;
            }
        }
        if (added) {
            ++size_;
            if (size_ >= sample_size_) {
                reset_locked_();
            }
        }
    }

    uint32_t estimate_locked_(uint64_t key) const {
        uint32_t min_count = std::numeric_limits<uint32_t>::max();
        for (int row = 0; row < DEPTH; ++row) {
            const Slot slot = locate_(key, row);
            min_count = std::min<uint32_t>(min_count,
                                           count_at_(slot.cell, slot.nibble));
        }
        return min_count;
    }

    void reset_locked_() {
        uint64_t count = 0;
        for (auto& word : table_) {
            count += static_cast<uint64_t>(std::popcount(word & ONE_MASK));
            word = (word >> 1) & RESET_MASK;
        }
        const uint64_t dec = count >> 2;
        const uint32_t adj =
            (dec >= size_) ? 0u : (size_ - static_cast<uint32_t>(dec));
        size_ = adj >> 1;
        ++reset_count_;
    }

    // Returns true if the counter was below 15 and got incremented.
    bool increment_at_(size_t cell, uint8_t nibble) {
        const unsigned offset = static_cast<unsigned>(nibble) * 4u;
        const uint64_t mask = 0xFULL << offset;
        if ((table_[cell] & mask) != mask) {
            table_[cell] += (1ULL << offset);
            return true;
        }
        return false;
    }

    uint32_t count_at_(size_t cell, uint8_t nibble) const {
        const unsigned offset = static_cast<unsigned>(nibble) * 4u;
        return static_cast<uint32_t>((table_[cell] >> offset) & 0xFULL);
    }

    // 4 independent splitmix64 finalizers. Each row uses a distinct additive
    // increment and two distinct odd multipliers, so no two rows share
    // structure.
    static uint64_t hash_(uint64_t key, int row) {
        static constexpr uint64_t INCREMENT[DEPTH] = {
            0x9E3779B97F4A7C15ULL, 0xD1B54A32D192ED03ULL, 0xCA5A826395121157ULL,
            0x2545F4914F6CDD1DULL};
        static constexpr uint64_t MUL_A[DEPTH] = {
            0xBF58476D1CE4E5B9ULL, 0xC2B2AE3D27D4EB4FULL, 0xFF51AFD7ED558CCDULL,
            0x9FB21C651E98DF25ULL};
        static constexpr uint64_t MUL_B[DEPTH] = {
            0x94D049BB133111EBULL, 0x165667B19E3779F9ULL, 0xC4CEB9FE1A85EC53ULL,
            0x9E3779B97F4A7C15ULL};
        uint64_t x = key + INCREMENT[row];
        x = (x ^ (x >> 30)) * MUL_A[row];
        x = (x ^ (x >> 27)) * MUL_B[row];
        x ^= x >> 31;
        return x;
    }

    mutable std::mutex mu_;
    std::vector<uint64_t> table_;
    uint32_t size_ = 0;
    const uint32_t sample_size_;
    uint64_t reset_count_ = 0;
};

}  // namespace mooncake
