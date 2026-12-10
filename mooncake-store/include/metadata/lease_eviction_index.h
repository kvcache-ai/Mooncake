#pragma once

// LeaseEvictionIndex: a sharded time-bucket EvictionIndex that ranks keys by
// when their object's lease runs out, so eviction visits the oldest expired
// buckets first without scanning the entire keyspace.
//
// A key is filed while it holds an object that is not hard pinned and has a
// completed memory replica. If all of a key's completed memory replicas are
// transiently busy (`Replica::is_busy()`, held by a `ReplicaBusyGuard`), the
// key stays filed but is parked with read-only `ReplicaBusyWatch` handles
// (excluded from `Cursor::Total()` and active bucket walks) until `OnWrite`
// sees an idle memory replica or `Scan`/`ScanRanges` sweeps idle watches back
// into active buckets. Lock-free busy releases outside the key's write lock
// therefore never strand a key. A parked group member leaves its group's
// active entry while other members stay, and rejoins at the group's latest
// rank once idle.
//
// A key is filed at the bucket its lease runs out in. With
// `Options::defer_until_soft_pin_expiry` (soft-pinned objects may not be
// evicted), a key on its own whose soft pin outlasts its lease is filed at the
// bucket the soft pin runs out in instead, so walks leave it out until then.
// A group goes by its shared lease alone: its members' soft pins differ.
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
// - Both cursors sweep idle `ReplicaBusyWatch` entries before recording their
//   snapshot cutoffs so lock-free external busy releases are recovered
//   automatically.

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
    static constexpr std::chrono::steady_clock::duration
        kDefaultUnparkSweepInterval = std::chrono::seconds(1);
    static constexpr size_t kShardBits = 9;
    static constexpr size_t kShards = size_t{1} << kShardBits;
    static_assert(std::has_single_bit(kShards));

    struct Options {
        // When true, a key on its own with a soft pin is filed no earlier
        // than the soft pin runs out, rather than when its lease does: for an
        // evictor that may not evict soft-pinned objects.
        bool defer_until_soft_pin_expiry = false;
        // Minimum interval between per-shard busy-watch unpark sweeps while
        // the shard still has due active buckets.
        std::chrono::steady_clock::duration unpark_sweep_interval =
            kDefaultUnparkSweepInterval;
    };

    LeaseEvictionIndex();
    explicit LeaseEvictionIndex(Options options);
    ~LeaseEvictionIndex() override;

    // Whether eviction may ever take memory from `metadata`.
    //
    // CONTRACT: Must ONLY inspect conditions that change strictly under the
    // key's WriteGuard. Transient lock-free predicates (`Replica::is_busy()`,
    // `Replica::is_available()`) are strictly forbidden here.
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
    // The bucket `metadata` is due in: its lease's, or, with
    // `defer_until_soft_pin_expiry`, its soft pin's if that is later and the
    // key is on its own.
    [[nodiscard]] Rank RankOf(const ObjectMetadata& metadata) const;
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
