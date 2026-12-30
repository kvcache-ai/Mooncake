#pragma once

// LeaseEvictionIndex: a sharded time-bucket EvictionIndex that ranks keys by
// when their object's lease runs out, so eviction visits the oldest expired
// buckets first without scanning the entire keyspace.
//
// A key is filed while it holds an object that is not hard pinned and has a
// completed memory replica that nothing holds (Replica::is_busy). The tasks
// that hold a replica (an offload, a replication or a move copying it) keep
// its ReplicaPin in the key's state, so they take and let go of it under the
// key's write lock, and the release of that lock takes the key out once its
// last such replica is held, and files it again once one is let go. A pin
// dropped without that lock would leave the key out until its next write. A
// group member whose memory is held leaves its group's entry, and the other
// members stay; it joins again once let go.
//
// A standalone key ranks by its lease deadline minus its prefix age. Each
// shard defers keys ranked ahead of a live lease until its bucket is due.
// Scans move them to their adjusted ranks before counting keys per bucket.
// With `Options::defer_until_soft_pin_expiry`, a later soft pin sets a lower
// bound on the rank. A group always ranks by its shared lease alone.
// Soft pins are set, changed and dropped under the key's write lock; one that
// runs out is cleared lazily, under any lock, and leaves the key filed where
// it is, which is due by then.
//
// Only writes move a key: a read that extends a lease leaves it where it was,
// so a key is never filed later than it may go, only earlier (or, after a
// soft pin that ran out was cleared, at the soft pin's bucket, which is due by
// then), and the index does not observe reads. A cursor tells such a key apart
// by its real rank under the key's write lock, and releasing that lock refiles
// it at its real bucket.
//
// Sharding strategy (kShards cacheline-aligned shards):
// - Standalone keys need no key-hash routing because the chosen shard is saved
//   in `SlotEvictionState::shard` for later updates and removal. Writer threads
//   stick to one shard for a batch of insertions and hop without blocking on
//   contention (`LockAnyShardForStandalone`), keeping single-threaded order
//   deterministic while eliminating cross-thread mutex contention.
// - Grouped keys must share one Group entry under a single shard lock, so they
//   route deterministically by Fibonacci-hashing their shared `Lease*` pointer
//   (`LockShardForGroup`).
// - Subsequent rank updates and removals go straight to `LockRecordedShard`.
// - A serial walk (Scan) takes due (rank, shard) buckets in ascending rank
//   order as it reaches them: each shard also keeps its bucket ranks in order,
//   so a run that stops early reads only what it got to. A range scan
//   (ScanRanges), for a run whose callbacks all support concurrency (on one
//   worker or several), schedules them before the workers start, taking only
//   the oldest age band needed for small targets and widening on demand.

#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>

#include "metadata/eviction_index.h"
#include "metadata/object_route.h"
#include "object_metadata.h"

namespace mooncake {
namespace metadata {

class LeaseEvictionIndex final : public EvictionIndex {
   public:
    static constexpr Clock::duration kBucketWidth =
        std::chrono::milliseconds(100);
    static constexpr size_t kShardBits = 9;
    static constexpr size_t kShards = size_t{1} << kShardBits;
    static_assert(std::has_single_bit(kShards));

    struct Options {
        // When true, a key on its own with a soft pin is filed no earlier
        // than the soft pin runs out, rather than when its lease does: for an
        // evictor that may not evict soft-pinned objects.
        bool defer_until_soft_pin_expiry = false;
        // Filing and scans must use the same clock.
        Clock::time_point (*now)() = Clock::now;
    };

    LeaseEvictionIndex();
    explicit LeaseEvictionIndex(Options options);
    ~LeaseEvictionIndex() override;

    // Whether eviction may take memory from `metadata` now or once its lease
    // and soft pin run out: it is not hard pinned and has a completed memory
    // replica nothing holds.
    [[nodiscard]] static bool Qualifies(const ObjectMetadata& metadata);

    [[nodiscard]] std::unique_ptr<Cursor> Scan(
        Clock::time_point now) const override;

    using EvictionIndex::ScanRanges;
    [[nodiscard]] std::unique_ptr<RangeCursor> ScanRanges(
        Clock::time_point now,
        const TargetForTotal& target_for_total) const override;

   private:
    struct Shard;
    struct LockedShard;
    class ShardedCursor;
    class SerialCursor;

    void OnRead(const route::ReadGuard& guard) override;
    void OnBeforeTearDown(const route::WriteGuard& guard) override;
    void OnWrite(const route::WriteGuard& guard) override;

    // Symmetric shard-locking entry points for the three write cases:
    // - fresh standalone key: any uncontended shard (sticky thread-local hint);
    // - fresh grouped key: fixed shard hashed from its shared `group_lease`;
    // - already-filed key: the shard previously saved in `state.shard`.
    [[nodiscard]] LockedShard LockAnyShardForStandalone() const;
    [[nodiscard]] LockedShard LockShardForGroup(const Lease* group_lease) const;
    [[nodiscard]] LockedShard LockRecordedShard(
        const route::SlotEvictionState& state) const;

    static uint16_t ShardForGroupLease(const Lease* group_lease);
    // Age only changes ordering. The original lease bucket decides when
    // a standalone key can enter a scan.
    struct Filing {
        Rank rank;
        uint32_t lease_delay;
        bool live = false;
    };
    [[nodiscard]] Filing FilingOf(const route::WriteGuard& guard) const;
    // Cursor::StillAt for either cursor.
    [[nodiscard]] bool StillFiledAt(const route::WriteGuard& guard,
                                    const Entry& entry) const;
    static Rank BucketOf(Clock::time_point deadline);

    static std::atomic<uint64_t> next_index_id_;

    const Options options_;
    const uint64_t id_;
    mutable std::atomic<uint16_t> next_writer_shard_{0};
    const std::unique_ptr<Shard[]> shards_;
};

}  // namespace metadata
}  // namespace mooncake
