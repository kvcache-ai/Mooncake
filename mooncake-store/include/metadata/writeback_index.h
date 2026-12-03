#pragma once

// WritebackIndex: a sharded slot index that groups keys by when their
// object's DRAM residence began, so a writeback run takes exactly one slot at
// a time: the oldest one. A slot is the quotient of a write time over the
// configured age threshold, so every write lands in slot `write_ms /
// threshold_ms` and a run takes slot `now_ms / threshold_ms - 1` -- the slot
// whose writes are all past the threshold -- then drops it. It is not an
// eviction index: the sweep it serves keeps the object's memory and only
// copies it to local disk.
//
// A key is filed while it holds an object with a completed memory replica and
// no completed LOCAL_DISK replica. Every write to the key refiles it at its
// write time (that is, now), which resets its age: a key is never filed
// earlier than its object's write time. Reads never move a key.
//
// Sharding mirrors LeaseEvictionIndex: the shard is saved in
// `SlotOwnerState::writeback.shard`, standalone keys hop across shards via a
// sticky thread-local hint, and a run walks the shards of one slot.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "metadata/object_route.h"

namespace mooncake {
namespace metadata {

class WritebackIndex {
   public:
    using Clock = std::chrono::system_clock;
    // A slot number: a write time's quotient over the age threshold. Lower
    // slots hold older writes and are written back first.
    using Slot = int64_t;

    static constexpr size_t kShardBits = 9;
    static constexpr size_t kShards = size_t{1} << kShardBits;
    static_assert(std::has_single_bit(kShards));

    // What one run hands out: the keys of one slot. The keys view the run
    // that handed the entry out, until it is asked for the next entry or
    // destroyed.
    struct Entry {
        std::span<const std::string_view> keys;
        Slot slot;
    };

    // One walk over the keys of one slot. The snapshot: a key may be refiled
    // or gone by the time it is acted on, so the caller rechecks the slot
    // under the key's lock.
    class Cursor {
       public:
        virtual ~Cursor() = default;
        virtual std::optional<Entry> Next() = 0;
        [[nodiscard]] virtual size_t Total() const = 0;
    };

    WritebackIndex();
    ~WritebackIndex();
    WritebackIndex(const WritebackIndex&) = delete;
    WritebackIndex& operator=(const WritebackIndex&) = delete;

    // Whether a writeback sweep may ever act on `metadata`: an object with a
    // completed memory replica and no completed LOCAL_DISK one.
    [[nodiscard]] static bool Qualifies(const ObjectMetadata& metadata);

    // The slot a write at `now` belongs to. A threshold of zero disables the
    // index; every write then lands in slot 0.
    [[nodiscard]] static Slot SlotOf(Clock::time_point now,
                                     uint64_t threshold_ms);

    // Called as a write guard on the key is released, with the key's lock
    // held exclusively: files, refiles or drops the key to match the object
    // it holds now. Every write refiles the key at `now`.
    void OnWrite(const route::WriteGuard& guard, Clock::time_point now,
                 uint64_t threshold_ms);
    // Drops the key from the index, whatever it holds. Used when a sweep
    // takes a slot and its key is acted on.
    void Unfile(const route::WriteGuard& guard);

    // The oldest slot that holds keys, if any: the slot a run takes next.
    [[nodiscard]] std::optional<Slot> OldestSlot() const;

    // A walk over the keys filed in `slot`, which the caller takes: the run
    // hands the keys out once and drops the slot behind itself. The caller
    // releases each key through `Cursor::Release` when it is done with it.
    [[nodiscard]] std::unique_ptr<Cursor> TakeSlot(Slot slot);

    [[nodiscard]] size_t Size() const;

   private:
    struct Shard;
    struct LockedShard;
    class SlotCursor;

    [[nodiscard]] LockedShard LockAnyShardForStandalone() const;
    [[nodiscard]] LockedShard LockRecordedShard(
        const route::SlotWritebackState& state) const;

    static std::atomic<uint64_t> next_index_id_;

    const uint64_t id_;
    mutable std::atomic<uint16_t> next_writer_shard_{0};
    const std::unique_ptr<Shard[]> shards_;
};

}  // namespace metadata
}  // namespace mooncake
