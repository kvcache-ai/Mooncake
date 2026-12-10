#include "metadata/lease_eviction_index.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <boost/intrusive/list.hpp>

#include "common/shrink_buckets.h"
#include "lease.h"
#include "mutex.h"
#include "replica.h"

namespace mooncake {
namespace metadata {
namespace {

using Rank = EvictionIndex::Rank;
using Entry = EvictionIndex::Entry;
using SlotList = route::KeySlot::EvictionList;
using SteadyClock = std::chrono::steady_clock;
using BusyWatchList = boost::container::small_vector<ReplicaBusyWatch, 2>;

enum class MemoryState { kNoMemory, kHasIdle, kAllBusy };

MemoryState ClassifyMemoryReplicas(const ObjectMetadata& metadata) {
    if (metadata.IsHardPinned()) {
        return MemoryState::kNoMemory;
    }
    bool has_completed_memory = false;
    for (const Replica& replica : metadata.GetAllReplicas()) {
        if (!replica.is_memory_replica() || !replica.is_completed()) {
            continue;
        }
        if (!replica.is_busy()) {
            return MemoryState::kHasIdle;
        }
        has_completed_memory = true;
    }
    return has_completed_memory ? MemoryState::kAllBusy
                                : MemoryState::kNoMemory;
}

BusyWatchList CollectBusyWatchesIfAllBusy(const ObjectMetadata& metadata) {
    BusyWatchList watches;
    for (const Replica& replica : metadata.GetAllReplicas()) {
        if (!replica.is_memory_replica() || !replica.is_completed()) {
            continue;
        }
        if (ReplicaBusyWatch watch = replica.WatchBusy(); watch.Valid()) {
            watches.push_back(std::move(watch));
        } else {
            watches.clear();
            return watches;
        }
    }
    return watches;
}

bool IsStillAllBusy(const BusyWatchList& watches) noexcept {
    return !watches.empty() &&
           std::all_of(watches.begin(), watches.end(),
                       [](const ReplicaBusyWatch& w) { return w.IsBusy(); });
}

constexpr uint16_t kShardMask =
    static_cast<uint16_t>(LeaseEvictionIndex::kShards - 1);
// Odd step coprime with power-of-two `kShards`, spreading new writer threads.
constexpr uint16_t kWriterSpreadStep = 7;
// Consecutive standalone insertions on one shard before rotating, keeping its
// cacheline and 1-entry `hot_bucket_` warm while preserving single-thread
// order.
constexpr uint16_t kWriterBatchSize = 512;
// Non-blocking `try_to_lock` hops before falling back to a blocking lock.
constexpr uint16_t kContentionProbes = 8;
// 64-bit Fibonacci hash multiplier (~2^64 / phi) for pointer hashing.
constexpr uint64_t kFibonacciMultiplier = 11400714819323198485ULL;

// Sampled age-band cutoff activates only above this population size.
constexpr size_t kBandThresholdKeys = 262'144;
constexpr size_t kSampleShards = 4;
// Waves a walk on the range cursor takes, once every due rank is scheduled,
// only to revisit entries refiled into buckets it already read. One meets a
// read renewal found at its stale rank again; writes that keep refiling keys
// into due buckets (a soft pin set and dropped again files its key back at
// its lease's rank) would hold a walk without a bound.
constexpr uint32_t kMaxRevisitWaves = 1;

// Encodes and checks `Entry::identity` values so bit layout stays in one place:
// - Bit 63 == 0: standalone publication (`KeySlot::generation` masked to 63b).
// - Bit 63 == 1: group incarnation (`shard_id` in bits 48..62 + per-shard seq).
class EntryIdentity {
   public:
    static uint64_t ForStandalone(route::Generation generation) {
        return generation & ~kGroupBit;
    }

    static uint64_t ForGroup(uint16_t shard_id, uint64_t shard_group_seq) {
        return kGroupBit | (static_cast<uint64_t>(shard_id) << 48) |
               shard_group_seq;
    }

    static bool IsGroup(uint64_t identity) {
        return (identity & kGroupBit) != 0;
    }

    static bool MatchesSlot(uint64_t entry_identity,
                            const route::WriteGuard& guard) {
        const route::SlotEvictionState& state = guard.owner_state().eviction;
        if (!state.filed || state.identity != entry_identity) {
            return false;
        }
        if (!IsGroup(entry_identity) &&
            ForStandalone(guard.generation()) != entry_identity) {
            return false;
        }
        return true;
    }

   private:
    static constexpr uint64_t kGroupBit = uint64_t{1} << 63;
};

// One shard bucket copied under the shard lock: key bytes are packed back to
// back so copying a bucket takes one contiguous string buffer per worker.
class CopiedBucket {
   public:
    void Clear() {
        bytes_.clear();
        key_ends_.clear();
        keys_.clear();
        entries_.clear();
    }

    void StartEntry(Rank rank, uint64_t identity) {
        entries_.push_back(Filed{key_ends_.size(), rank, identity});
    }

    void AddKey(const std::string& key) {
        bytes_.append(key);
        key_ends_.push_back(bytes_.size());
    }

    void Seal() {
        keys_.reserve(key_ends_.size());
        size_t begin = 0;
        for (const size_t end : key_ends_) {
            keys_.emplace_back(bytes_.data() + begin, end - begin);
            begin = end;
        }
    }

    [[nodiscard]] size_t size() const { return entries_.size(); }

    [[nodiscard]] Entry operator[](size_t i) const {
        const Filed& filed = entries_[i];
        const size_t end =
            i + 1 < entries_.size() ? entries_[i + 1].first_key : keys_.size();
        return Entry{std::span<const std::string_view>(keys_).subspan(
                         filed.first_key, end - filed.first_key),
                     filed.rank, filed.identity};
    }

   private:
    struct Filed {
        size_t first_key;
        Rank rank;
        uint64_t identity;
    };

    std::string bytes_;
    std::vector<size_t> key_ends_;
    std::vector<std::string_view> keys_;
    std::vector<Filed> entries_;
};

class Buckets;

// The filed members of one group inside its shard, linked into `buckets` at
// the latest deadline rank seen across its members. `born_seq_` belongs to the
// group incarnation rather than individual members: if a new key joins an
// existing group after a scan starts, either it extends the shared group lease
// (moving the group out of due buckets, and failing StillAt/IsLeaseExpired if
// the bucket was already copied) or the shared lease remains expired and the
// whole group is still visited together without stranding the new member.
class Group {
   public:
    Group(std::shared_ptr<const Lease> lease, uint64_t identity,
          uint64_t born_seq, Rank rank, Buckets& buckets);
    ~Group();
    Group(const Group&) = delete;
    Group& operator=(const Group&) = delete;

    [[nodiscard]] const Lease* lease() const { return lease_.get(); }
    [[nodiscard]] uint64_t identity() const { return identity_; }
    [[nodiscard]] uint64_t born_seq() const { return born_seq_; }
    [[nodiscard]] uint64_t refile_seq() const { return refile_seq_; }
    [[nodiscard]] size_t member_count() const { return members_.size(); }

    void MoveTo(Rank rank, uint64_t& shard_seq);
    void Join(route::KeySlot& slot, bool parked);
    void SetParked(route::KeySlot& slot, bool parked, uint64_t refile_seq);
    [[nodiscard]] bool Leave(route::KeySlot& slot, bool was_parked);

    void AppendKeys(CopiedBucket& out) const {
        for (const route::KeySlot& slot : members_) {
            out.AddKey(slot.key());
        }
    }

   private:
    void AttachActive(route::KeySlot& slot, uint64_t refile_seq);
    void DetachActive(route::KeySlot& slot);
    using Hook = boost::intrusive::list_member_hook<
        boost::intrusive::link_mode<boost::intrusive::safe_link>>;

    const std::shared_ptr<const Lease> lease_;
    const uint64_t identity_;
    const uint64_t born_seq_;
    uint64_t refile_seq_ = 0;
    Rank rank_;
    Buckets& buckets_;
    SlotList members_;
    size_t parked_count_ = 0;
    Hook hook_;

   public:
    using List = boost::intrusive::list<
        Group, boost::intrusive::member_hook<Group, Hook, &Group::hook_>>;
};

// Per-shard hash table of non-empty 100ms buckets, with a 1-entry hot cache so
// consecutive writes in the same tick bypass hash lookup. Their ranks are also
// kept in order, touched only as a bucket comes or goes, so a serial walk can
// take the shard's buckets oldest first without visiting them all.
class Buckets {
   public:
    struct Bucket {
        Bucket() = default;
        Bucket(const Bucket&) = delete;
        Bucket& operator=(const Bucket&) = delete;

        [[nodiscard]] bool Empty() const {
            return keys.empty() && groups.empty();
        }
        [[nodiscard]] size_t TotalKeys() const {
            return keys.size() + group_members;
        }

        SlotList keys;
        Group::List groups;
        size_t group_members = 0;
        uint64_t last_refile_seq = 0;
    };

    using Map = std::unordered_map<Rank, Bucket>;

    void Add(Rank rank, route::KeySlot& slot, uint64_t refile_seq) {
        Bucket& bucket = GetOrCreate(rank);
        bucket.keys.push_back(slot);
        if (refile_seq > bucket.last_refile_seq) {
            bucket.last_refile_seq = refile_seq;
        }
    }

    void Remove(Rank rank, route::KeySlot& slot) {
        if (hot_bucket_ != nullptr && hot_rank_ == rank) {
            hot_bucket_->keys.erase(hot_bucket_->keys.iterator_to(slot));
            if (hot_bucket_->Empty()) {
                hot_bucket_ = nullptr;
                buckets_.erase(rank);
                ranks_.erase(rank);
                ShrinkBucketsIfSparse(buckets_);
            }
            return;
        }
        const auto it = buckets_.find(rank);
        it->second.keys.erase(it->second.keys.iterator_to(slot));
        DropIfEmpty(it);
    }

    void Add(Rank rank, Group& group, uint64_t refile_seq) {
        Bucket& bucket = GetOrCreate(rank);
        bucket.groups.push_back(group);
        bucket.group_members += group.member_count();
        if (refile_seq > bucket.last_refile_seq) {
            bucket.last_refile_seq = refile_seq;
        }
    }

    void Remove(Rank rank, Group& group) {
        if (hot_bucket_ != nullptr && hot_rank_ == rank) {
            hot_bucket_->groups.erase(hot_bucket_->groups.iterator_to(group));
            hot_bucket_->group_members -= group.member_count();
            if (hot_bucket_->Empty()) {
                hot_bucket_ = nullptr;
                buckets_.erase(rank);
                ranks_.erase(rank);
                ShrinkBucketsIfSparse(buckets_);
            }
            return;
        }
        const auto it = buckets_.find(rank);
        it->second.groups.erase(it->second.groups.iterator_to(group));
        it->second.group_members -= group.member_count();
        DropIfEmpty(it);
    }

    void AddGroupMember(Rank rank, uint64_t refile_seq = 0) {
        Bucket& bucket = LookupExisting(rank);
        ++bucket.group_members;
        if (refile_seq > bucket.last_refile_seq) {
            bucket.last_refile_seq = refile_seq;
        }
    }

    void RemoveGroupMember(Rank rank) { --LookupExisting(rank).group_members; }

    [[nodiscard]] bool HasDue(Rank last_rank) const {
        return !ranks_.empty() && *ranks_.begin() <= last_rank;
    }

    void ReadMatching(Rank rank, uint64_t born_cutoff, uint64_t min_refile_seq,
                      CopiedBucket& out) const {
        const Bucket* bucket = Find(rank);
        if (bucket == nullptr) {
            return;
        }
        for (const route::KeySlot& slot : bucket->keys) {
            const route::SlotEvictionState& state = slot.owner_state().eviction;
            if (state.born_seq <= born_cutoff &&
                state.refile_seq >= min_refile_seq) {
                out.StartEntry(rank, state.identity);
                out.AddKey(slot.key());
            }
        }
        for (const Group& group : bucket->groups) {
            if (group.born_seq() <= born_cutoff &&
                group.refile_seq() >= min_refile_seq) {
                out.StartEntry(rank, group.identity());
                group.AppendKeys(out);
            }
        }
    }

    [[nodiscard]] const Map& map() const { return buckets_; }

    // The rank of the first bucket at or after `from`, if there is one.
    [[nodiscard]] std::optional<Rank> FirstFrom(Rank from) const {
        const auto it = ranks_.lower_bound(from);
        if (it == ranks_.end()) {
            return std::nullopt;
        }
        return *it;
    }

   private:
    Bucket& GetOrCreate(Rank rank) {
        if (hot_bucket_ != nullptr && hot_rank_ == rank) {
            return *hot_bucket_;
        }
        auto [it, inserted] = buckets_.try_emplace(rank);
        if (inserted) {
            ranks_.insert(rank);
        }
        hot_rank_ = rank;
        hot_bucket_ = &it->second;
        return *hot_bucket_;
    }

    Bucket& LookupExisting(Rank rank) {
        if (hot_bucket_ != nullptr && hot_rank_ == rank) {
            return *hot_bucket_;
        }
        const auto it = buckets_.find(rank);
        hot_rank_ = rank;
        hot_bucket_ = &it->second;
        return *hot_bucket_;
    }

    [[nodiscard]] const Bucket* Find(Rank rank) const {
        if (hot_bucket_ != nullptr && hot_rank_ == rank) {
            return hot_bucket_;
        }
        const auto it = buckets_.find(rank);
        return it == buckets_.end() ? nullptr : &it->second;
    }

    void DropIfEmpty(Map::iterator it) {
        if (it->second.Empty()) {
            if (hot_bucket_ == &it->second) {
                hot_bucket_ = nullptr;
            }
            ranks_.erase(it->first);
            buckets_.erase(it);
            ShrinkBucketsIfSparse(buckets_);
        }
    }

    Map buckets_;
    // The keys of `buckets_`, in order.
    std::set<Rank> ranks_;
    Rank hot_rank_ = std::numeric_limits<Rank>::min();
    Bucket* hot_bucket_ = nullptr;
};

Group::Group(std::shared_ptr<const Lease> lease, uint64_t identity,
             uint64_t born_seq, Rank rank, Buckets& buckets)
    : lease_(std::move(lease)),
      identity_(identity),
      born_seq_(born_seq),
      rank_(rank),
      buckets_(buckets) {}

Group::~Group() {
    if (hook_.is_linked()) {
        buckets_.Remove(rank_, *this);
    }
}

void Group::MoveTo(Rank rank, uint64_t& shard_seq) {
    if (rank == rank_) {
        return;
    }
    const uint64_t refile_seq = ++shard_seq;
    const bool linked = hook_.is_linked();
    if (linked) {
        buckets_.Remove(rank_, *this);
    }
    rank_ = rank;
    refile_seq_ = refile_seq;
    if (linked) {
        buckets_.Add(rank_, *this, refile_seq);
    }
}

void Group::AttachActive(route::KeySlot& slot, uint64_t refile_seq) {
    const bool was_empty = members_.empty();
    members_.push_back(slot);
    if (refile_seq != 0) refile_seq_ = refile_seq;
    if (was_empty) {
        buckets_.Add(rank_, *this, refile_seq_);
    } else {
        buckets_.AddGroupMember(rank_, refile_seq);
    }
}

void Group::DetachActive(route::KeySlot& slot) {
    if (members_.size() == 1) {
        buckets_.Remove(rank_, *this);
        members_.erase(members_.iterator_to(slot));
    } else {
        members_.erase(members_.iterator_to(slot));
        buckets_.RemoveGroupMember(rank_);
    }
}

void Group::Join(route::KeySlot& slot, bool parked) {
    if (parked) {
        ++parked_count_;
    } else {
        AttachActive(slot, /*refile_seq=*/0);
    }
}

void Group::SetParked(route::KeySlot& slot, bool parked, uint64_t refile_seq) {
    if (parked) {
        DetachActive(slot);
        ++parked_count_;
    } else {
        --parked_count_;
        AttachActive(slot, refile_seq);
    }
}

bool Group::Leave(route::KeySlot& slot, bool was_parked) {
    if (was_parked) {
        --parked_count_;
    } else {
        DetachActive(slot);
    }
    return members_.empty() && parked_count_ == 0;
}

const Lease* GroupLeaseOf(const ObjectMetadata& metadata) {
    if (!metadata.IsGrouped()) {
        return nullptr;
    }
    SpinLocker locker(&metadata.lock);
    return metadata.lease_.get();
}

// Per-WorkUnit snapshot sequence recorded when a worker copies the bucket, used
// by a later `Widen()` wave to revisit only entries refiled after that copy.
class ObservedSeq {
   public:
    ObservedSeq() = default;
    ObservedSeq(const ObservedSeq& other) noexcept : value_(other.Load()) {}
    ObservedSeq& operator=(const ObservedSeq& other) noexcept {
        Store(other.Load());
        return *this;
    }

    [[nodiscard]] uint64_t Load() const noexcept {
        return value_.load(std::memory_order_relaxed);
    }
    void Store(uint64_t seq) const noexcept {
        value_.store(seq, std::memory_order_relaxed);
    }

   private:
    mutable std::atomic<uint64_t> value_{0};
};

struct WorkUnit {
    Rank rank = 0;
    uint64_t min_refile_seq = 0;
    ObservedSeq observed_seq{};
    size_t key_count = 0;
    uint16_t shard = 0;
};

struct ThreadShardHint {
    uint64_t index_id = 0;
    uint16_t shard = 0;
    uint16_t batch = 0;
};

}  // namespace

// --- Single-shard storage and mutations -------------------------------------

struct alignas(128) LeaseEvictionIndex::Shard {
    mutable std::mutex mutex;
    Buckets buckets;
    // Declared after `buckets` so groups unlink before their buckets go.
    std::unordered_map<const Lease*, std::unique_ptr<Group>> groups;
    // Watch handles for parked slots (kept unlinked from `buckets` and
    // `Group::members_`). `SlotEvictionState::parked` mirrors membership
    // per-slot for the lock-free `OnWrite` and `StillFiledAt` fast paths.
    std::unordered_map<route::KeySlot*, BusyWatchList> parked_watches;
    uint64_t seq = 0;
    uint64_t groups_created = 0;
    size_t size = 0;
    uint64_t last_seen_idle_epoch = 0;
    SteadyClock::time_point last_unpark_sweep = SteadyClock::time_point::min();

    [[nodiscard]] size_t ActiveSize() const {
        return size - parked_watches.size();
    }

    static Group* GroupOf(const route::SlotEvictionState& state) {
        return static_cast<Group*>(state.group);
    }

    static bool IsSameFiledEntry(const route::SlotEvictionState& state,
                                 const Lease* group_lease,
                                 uint64_t standalone_id) {
        if (!state.filed) {
            return false;
        }
        const Group* const filed_group = GroupOf(state);
        if (group_lease == nullptr) {
            return filed_group == nullptr && state.identity == standalone_id;
        }
        return filed_group != nullptr && filed_group->lease() == group_lease;
    }

    void SetParkedWatch(route::KeySlot& slot, BusyWatchList busy_watches,
                        uint64_t watch_epoch) {
        if (parked_watches.empty()) {
            last_seen_idle_epoch = watch_epoch;
        }
        parked_watches.insert_or_assign(&slot, std::move(busy_watches));
    }

    void EraseParkedWatch(route::KeySlot& slot) {
        parked_watches.erase(&slot);
        ShrinkBucketsIfSparse(parked_watches);
    }

    void FileStandalone(uint16_t shard_id, route::KeySlot& slot,
                        route::SlotEvictionState& state, Rank rank,
                        uint64_t standalone_id, BusyWatchList busy_watches,
                        uint64_t watch_epoch) {
        ++size;
        const uint64_t born = ++seq;
        const bool is_parked = !busy_watches.empty();
        state.FileStandalone(shard_id, rank, standalone_id, born, is_parked);
        if (is_parked) {
            SetParkedWatch(slot, std::move(busy_watches), watch_epoch);
        } else {
            buckets.Add(rank, slot, /*refile_seq=*/0);
        }
    }

    void FileInGroup(uint16_t shard_id, route::KeySlot& slot,
                     route::SlotEvictionState& state,
                     const ObjectMetadata& metadata, const Lease* group_lease,
                     Rank rank, BusyWatchList busy_watches,
                     uint64_t watch_epoch) {
        ++size;
        auto it = groups.find(group_lease);
        if (it == groups.end()) {
            std::shared_ptr<const Lease> held_lease;
            {
                SpinLocker locker(&metadata.lock);
                held_lease = metadata.lease_;
            }
            const uint64_t identity =
                EntryIdentity::ForGroup(shard_id, ++groups_created);
            const uint64_t born = ++seq;
            it = groups
                     .emplace(group_lease, std::make_unique<Group>(
                                               std::move(held_lease), identity,
                                               born, rank, buckets))
                     .first;
        } else {
            it->second->MoveTo(rank, seq);
        }
        const bool is_parked = !busy_watches.empty();
        it->second->Join(slot, is_parked);
        state.FileGroup(shard_id, rank, it->second->identity(),
                        it->second.get(), is_parked);
        if (is_parked) {
            SetParkedWatch(slot, std::move(busy_watches), watch_epoch);
        }
    }

    void SyncSameEntry(route::KeySlot& slot, route::SlotEvictionState& state,
                       Rank rank, BusyWatchList busy_watches,
                       uint64_t watch_epoch) {
        const bool cur_parked = state.IsParked();
        const bool want_parked = !busy_watches.empty();
        const Rank old_rank = state.rank;
        if (rank == old_rank && !cur_parked && !want_parked) {
            return;
        }

        if (Group* const filed_group = GroupOf(state); filed_group == nullptr) {
            if (!cur_parked && (want_parked || rank != old_rank)) {
                buckets.Remove(old_rank, slot);
            }
            if (rank != old_rank || (cur_parked && !want_parked)) {
                state.rank = rank;
                state.refile_seq = ++seq;
            }
            if (!want_parked && (cur_parked || rank != old_rank)) {
                buckets.Add(rank, slot, state.refile_seq);
            }
        } else {
            filed_group->MoveTo(rank, seq);
            state.rank = rank;
            if (cur_parked != want_parked) {
                filed_group->SetParked(slot, want_parked,
                                       want_parked ? 0 : ++seq);
            }
        }

        if (want_parked) {
            SetParkedWatch(slot, std::move(busy_watches), watch_epoch);
            if (!cur_parked) {
                state.SetParked(true);
            }
        } else if (cur_parked) {
            EraseParkedWatch(slot);
            state.SetParked(false);
        }
    }

    void Unfile(route::KeySlot& slot, route::SlotEvictionState& state) {
        --size;
        Group* const filed_group = GroupOf(state);
        const Rank old_rank = state.rank;
        const bool was_parked = state.IsParked();
        state.Clear();
        if (was_parked) {
            EraseParkedWatch(slot);
        }
        if (filed_group != nullptr) {
            if (filed_group->Leave(slot, was_parked)) {
                groups.erase(groups.find(filed_group->lease()));
            }
        } else if (!was_parked) {
            buckets.Remove(old_rank, slot);
        }
    }

    // Moves idle parked slots back into `buckets` under `shard.mutex`.
    // Skips in O(1) when no Replica has released to idle since the last sweep;
    // throttles by `interval` while due active buckets remain, and sweeps
    // immediately when no due active buckets exist.
    void MaybeUnparkIdle(SteadyClock::time_point now,
                         SteadyClock::duration interval, uint64_t idle_epoch,
                         Rank last_rank) {
        if (parked_watches.empty() || last_seen_idle_epoch == idle_epoch) {
            return;
        }
        if (buckets.HasDue(last_rank) &&
            last_unpark_sweep != SteadyClock::time_point::min() &&
            now >= last_unpark_sweep && (now - last_unpark_sweep) < interval) {
            return;
        }
        last_unpark_sweep = now;
        last_seen_idle_epoch = idle_epoch;

        bool erased_any = false;
        for (auto it = parked_watches.begin(); it != parked_watches.end();) {
            if (IsStillAllBusy(it->second)) {
                ++it;
                continue;
            }
            route::KeySlot& slot = *it->first;
            const route::SlotEvictionState& state = slot.owner_state().eviction;
            if (Group* const g = GroupOf(state); g != nullptr) {
                g->SetParked(slot, /*parked=*/false, /*refile_seq=*/0);
            } else {
                buckets.Add(state.rank, slot, state.refile_seq);
            }
            state.SetParked(false);
            it = parked_watches.erase(it);
            erased_any = true;
        }
        if (erased_any) {
            ShrinkBucketsIfSparse(parked_watches);
        }
    }
};

struct LeaseEvictionIndex::LockedShard {
    uint16_t id;
    Shard& shard;
    std::unique_lock<std::mutex> lock;
};

// --- Wave-scheduled cursor --------------------------------------------------

// Walks due (rank, shard) buckets in ascending rank order, either serially via
// Next() or across parallel workers via VisitRange(). The initial wave schedule
// is built eagerly at construction, from every bucket of every shard, which a
// walk on workers needs and a serial one does not (SerialCursor);
// Widen() runs only after workers join, and once every due rank is scheduled
// it revisits refiled entries kMaxRevisitWaves times at most.
class LeaseEvictionIndex::ShardedCursor final : public RangeCursor {
   public:
    ShardedCursor(const LeaseEvictionIndex& index, Rank last_rank,
                  const TargetForTotal& target_for_total)
        : index_(index), last_rank_(last_rank) {
        const auto sweep_now = SteadyClock::now();
        const uint64_t idle_epoch = ReplicaBusyWatch::IdleEpoch();
        size_t total = 0;
        for (uint16_t s = 0; s < kShards; ++s) {
            Shard& shard = index_.shards_[s];
            std::lock_guard<std::mutex> lock(shard.mutex);
            shard.MaybeUnparkIdle(sweep_now,
                                  index_.options_.unpark_sweep_interval,
                                  idle_epoch, last_rank_);
            born_cutoff_[s] = shard.seq;
            wave_seq_[s] = shard.seq;
            total += shard.ActiveSize();
        }
        total_ = total;
        target_ = target_for_total ? target_for_total(total_) : 0;
        BuildFirstWave();
    }

    std::optional<Entry> Next() override {
        while (pos_ == serial_copy_.size()) {
            if (unit_idx_ == schedule_.size()) {
                if (!Widen()) {
                    return std::nullopt;
                }
            }
            pos_ = 0;
            ReadUnit(schedule_[unit_idx_++], serial_copy_);
            examined_.fetch_add(serial_copy_.size(), std::memory_order_relaxed);
        }
        return serial_copy_[pos_++];
    }

    bool StillAt(const route::WriteGuard& guard,
                 const Entry& entry) const override {
        return index_.StillFiledAt(guard, entry);
    }

    size_t Total() const override { return total_; }

    uint64_t Limit() const override { return schedule_.size(); }

    uint64_t GrainSize() const override { return 1; }

    void VisitRange(uint64_t begin, uint64_t end,
                    const Visitor& visitor) const override {
        CopiedBucket local;
        uint64_t inspected = 0;
        for (uint64_t i = begin; i < end; ++i) {
            ReadUnit(schedule_[i], local);
            inspected += local.size();
            for (size_t e = 0; e < local.size(); ++e) {
                if (!visitor(local[e])) {
                    examined_.fetch_add(inspected, std::memory_order_relaxed);
                    return;
                }
            }
        }
        examined_.fetch_add(inspected, std::memory_order_relaxed);
    }

    bool Widen() override {
        if (total_ == 0) {
            return false;
        }
        if (band_rank_ == last_rank_) {
            if (revisit_waves_ >= kMaxRevisitWaves) {
                return false;
            }
            ++revisit_waves_;
        }

        // Record the shard sequence each visited bucket observed so only
        // entries refiled after that snapshot are revisited.
        std::array<std::unordered_map<Rank, uint64_t>, kShards> observed;
        for (const WorkUnit& unit : schedule_) {
            const uint64_t seq = unit.observed_seq.Load();
            if (seq != 0) {
                observed[unit.shard][unit.rank] = seq;
            }
        }

        const Rank prev_band = band_rank_;
        band_rank_ = last_rank_;
        schedule_.clear();
        unit_idx_ = 0;
        pos_ = 0;
        serial_copy_.Clear();

        for (uint16_t s = 0; s < kShards; ++s) {
            const Shard& shard = index_.shards_[s];
            std::lock_guard<std::mutex> lock(shard.mutex);
            const uint64_t prev_wave_seq = wave_seq_[s];
            wave_seq_[s] = shard.seq;
            if (prev_band == last_rank_ && shard.seq == prev_wave_seq) {
                continue;
            }
            for (const auto& [rank, bucket] : shard.buckets.map()) {
                if (rank > last_rank_) {
                    continue;
                }
                if (rank > prev_band) {
                    schedule_.push_back(
                        WorkUnit{.rank = rank,
                                 .min_refile_seq = 0,
                                 .key_count = bucket.TotalKeys(),
                                 .shard = s});
                    continue;
                }
                uint64_t floor = prev_wave_seq;
                const auto it = observed[s].find(rank);
                if (it != observed[s].end()) {
                    floor = it->second;
                }
                if (bucket.last_refile_seq > floor) {
                    schedule_.push_back(WorkUnit{.rank = rank,
                                                 .min_refile_seq = floor + 1,
                                                 .key_count = 0,
                                                 .shard = s});
                }
            }
        }

        SortSchedule();
        if (prev_band < std::numeric_limits<Rank>::max()) {
            CapScheduleToTarget(prev_band + 1);
        }
        return !schedule_.empty();
    }

    uint64_t Examined() const override {
        return examined_.load(std::memory_order_relaxed);
    }

   private:
    Rank ChooseBandRank() const {
        if (target_ == 0 || total_ <= kBandThresholdKeys ||
            target_ >= total_ / 2) {
            return last_rank_;
        }
        constexpr size_t kStep = kShards / kSampleShards;
        std::vector<std::pair<Rank, size_t>> sample;
        for (size_t i = 0; i < kSampleShards; ++i) {
            const Shard& shard = index_.shards_[i * kStep];
            std::lock_guard<std::mutex> lock(shard.mutex);
            for (const auto& [rank, bucket] : shard.buckets.map()) {
                if (rank <= last_rank_) {
                    sample.emplace_back(rank, bucket.TotalKeys());
                }
            }
        }
        if (sample.empty()) {
            return last_rank_;
        }
        std::sort(
            sample.begin(), sample.end(),
            [](const auto& a, const auto& b) { return a.first < b.first; });
        const size_t wanted = target_ * 2 + 65'536;
        size_t accumulated = 0;
        for (const auto& [rank, count] : sample) {
            accumulated += count * kStep;
            if (accumulated >= wanted) {
                return rank;
            }
        }
        return last_rank_;
    }

    void BuildFirstWave() {
        band_rank_ = last_rank_;
        if (total_ == 0) {
            return;
        }

        band_rank_ = ChooseBandRank();
        size_t scheduled_keys = 0;
        for (uint16_t s = 0; s < kShards; ++s) {
            const Shard& shard = index_.shards_[s];
            std::lock_guard<std::mutex> lock(shard.mutex);
            wave_seq_[s] = shard.seq;
            for (const auto& [rank, bucket] : shard.buckets.map()) {
                if (rank <= band_rank_) {
                    const size_t keys = bucket.TotalKeys();
                    schedule_.push_back(WorkUnit{.rank = rank,
                                                 .min_refile_seq = 0,
                                                 .key_count = keys,
                                                 .shard = s});
                    scheduled_keys += keys;
                }
            }
        }

        // If sampled shards over-estimated density, include the remaining due
        // ranks immediately rather than paying an extra wave.
        if (band_rank_ < last_rank_ && scheduled_keys < target_) {
            const Rank prev_band = band_rank_;
            band_rank_ = last_rank_;
            for (uint16_t s = 0; s < kShards; ++s) {
                const Shard& shard = index_.shards_[s];
                std::lock_guard<std::mutex> lock(shard.mutex);
                wave_seq_[s] = shard.seq;
                for (const auto& [rank, bucket] : shard.buckets.map()) {
                    if (rank > prev_band && rank <= last_rank_) {
                        schedule_.push_back(
                            WorkUnit{.rank = rank,
                                     .min_refile_seq = 0,
                                     .key_count = bucket.TotalKeys(),
                                     .shard = s});
                    }
                }
            }
        }

        SortSchedule();
        CapScheduleToTarget(std::numeric_limits<Rank>::min());
    }

    // Truncates `schedule_` at the earliest complete rank (>= `min_rank`)
    // whose cumulative fresh keys reach `target_`, so parallel workers do not
    // advance into newer rank buckets while an older rank has enough
    // candidates. If skips leave the wave short, `Widen()` advances past
    // `band_rank_`.
    void CapScheduleToTarget(Rank min_rank) {
        if (target_ == 0 || schedule_.empty()) {
            return;
        }
        size_t accumulated = 0;
        size_t i = 0;
        while (i < schedule_.size()) {
            const Rank rank = schedule_[i].rank;
            while (i < schedule_.size() && schedule_[i].rank == rank) {
                if (schedule_[i].min_refile_seq == 0) {
                    accumulated += schedule_[i].key_count;
                }
                ++i;
            }
            if (rank >= min_rank && accumulated >= target_) {
                schedule_.resize(i);
                band_rank_ = rank;
                return;
            }
        }
    }

    void SortSchedule() {
        std::sort(schedule_.begin(), schedule_.end(),
                  [](const WorkUnit& a, const WorkUnit& b) {
                      return a.rank != b.rank ? a.rank < b.rank
                                              : a.shard < b.shard;
                  });
    }

    void ReadUnit(const WorkUnit& unit, CopiedBucket& out) const {
        out.Clear();
        const Shard& shard = index_.shards_[unit.shard];
        {
            std::lock_guard<std::mutex> lock(shard.mutex);
            unit.observed_seq.Store(shard.seq);
            shard.buckets.ReadMatching(unit.rank, born_cutoff_[unit.shard],
                                       unit.min_refile_seq, out);
        }
        out.Seal();
    }

    const LeaseEvictionIndex& index_;
    const Rank last_rank_;
    size_t total_ = 0;
    size_t target_ = 0;
    std::array<uint64_t, kShards> born_cutoff_{};
    std::array<uint64_t, kShards> wave_seq_{};
    Rank band_rank_ = 0;
    // Waves taken only to revisit refiled entries (kMaxRevisitWaves).
    uint32_t revisit_waves_ = 0;
    std::vector<WorkUnit> schedule_;
    size_t unit_idx_ = 0;
    CopiedBucket serial_copy_;
    size_t pos_ = 0;
    mutable std::atomic<uint64_t> examined_{0};
};

// --- Serial cursor ----------------------------------------------------------

// Walks due buckets oldest first, (rank, shard) as the range cursor orders
// them, reading each only when the walk gets to it: a heap holds the next due
// rank of every shard, which keeps its ranks in order. So a run that meets its
// goal in its first buckets reads only those, however many the index holds.
//
// Each shard's part of the walk only moves forward, past each bucket it reads
// or finds gone. A key refiled ahead of it (a read renewal met at its stale
// rank) is met again in its turn, or, if its shard had no due bucket left,
// when the heap first runs dry: the cursor then looks once more, and only
// once, for buckets filed ahead of where each shard's walk stands. A key
// refiled behind it waits for the next walk. So writes that keep filing keys
// into due buckets cannot hold the walk: each pop of a shard's head moves that
// shard's walk past at least one due rank.
class LeaseEvictionIndex::SerialCursor final : public Cursor {
   public:
    SerialCursor(const LeaseEvictionIndex& index, Rank last_rank)
        : index_(index), last_rank_(last_rank) {
        from_.fill(std::numeric_limits<Rank>::min());
        heads_.reserve(kShards);
        const auto sweep_now = SteadyClock::now();
        const uint64_t idle_epoch = ReplicaBusyWatch::IdleEpoch();
        size_t total = 0;
        for (uint16_t s = 0; s < kShards; ++s) {
            Shard& shard = index_.shards_[s];
            std::lock_guard<std::mutex> lock(shard.mutex);
            shard.MaybeUnparkIdle(sweep_now,
                                  index_.options_.unpark_sweep_interval,
                                  idle_epoch, last_rank_);
            born_cutoff_[s] = shard.seq;
            total += shard.ActiveSize();
            AddHead(s, shard);
        }
        total_ = total;
        std::make_heap(heads_.begin(), heads_.end(), std::greater<>());
    }

    std::optional<Entry> Next() override {
        while (pos_ == copy_.size()) {
            if (!ReadNextBucket()) {
                return std::nullopt;
            }
        }
        return copy_[pos_++];
    }

    bool StillAt(const route::WriteGuard& guard,
                 const Entry& entry) const override {
        return index_.StillFiledAt(guard, entry);
    }

    size_t Total() const override { return total_; }

   private:
    // A shard's next due rank as last seen, and the shard.
    using Head = std::pair<Rank, uint16_t>;

    // Under `shard`'s lock: appends its first due bucket from where its walk
    // stands to `heads_`, out of heap order, if it has one.
    bool AddHead(uint16_t s, const Shard& shard) {
        const std::optional<Rank> rank = shard.buckets.FirstFrom(from_[s]);
        if (!rank || *rank > last_rank_) {
            return false;
        }
        heads_.emplace_back(*rank, s);
        return true;
    }

    void PushHead(Head head) {
        heads_.push_back(head);
        std::push_heap(heads_.begin(), heads_.end(), std::greater<>());
    }

    // Copies the next due bucket into `copy_`; false once there is none.
    bool ReadNextBucket() {
        copy_.Clear();
        pos_ = 0;
        while (!heads_.empty() || Refill()) {
            std::pop_heap(heads_.begin(), heads_.end(), std::greater<>());
            const Head head = heads_.back();
            heads_.pop_back();
            const uint16_t s = head.second;
            const Shard& shard = index_.shards_[s];
            {
                std::lock_guard<std::mutex> lock(shard.mutex);
                // The shard's head may have changed since it was queued. If
                // the bucket queued went, nothing is filed between where the
                // shard's walk stood and it, so the walk moves past it.
                const std::optional<Rank> rank =
                    shard.buckets.FirstFrom(from_[s]);
                if (!rank || *rank > head.first) {
                    from_[s] = head.first + 1;
                    if (!rank || *rank > last_rank_) {
                        continue;
                    }
                    const Head now_first{*rank, s};
                    if (!heads_.empty() && heads_.front() < now_first) {
                        PushHead(now_first);
                        continue;
                    }
                }
                shard.buckets.ReadMatching(*rank, born_cutoff_[s],
                                           /*min_refile_seq=*/0, copy_);
                from_[s] = *rank + 1;
                if (AddHead(s, shard)) {
                    std::push_heap(heads_.begin(), heads_.end(),
                                   std::greater<>());
                }
            }
            if (copy_.size() != 0) {
                copy_.Seal();
                return true;
            }
        }
        return false;
    }

    // The first time no shard is known to have a due bucket left, and only
    // then: looks again, in each shard whose walk has not passed the last due
    // rank, for a bucket filed since ahead of where that walk stands.
    bool Refill() {
        if (refilled_) {
            return false;
        }
        refilled_ = true;
        for (uint16_t s = 0; s < kShards; ++s) {
            if (from_[s] > last_rank_) {
                continue;
            }
            const Shard& shard = index_.shards_[s];
            std::lock_guard<std::mutex> lock(shard.mutex);
            AddHead(s, shard);
        }
        std::make_heap(heads_.begin(), heads_.end(), std::greater<>());
        return !heads_.empty();
    }

    const LeaseEvictionIndex& index_;
    const Rank last_rank_;
    size_t total_ = 0;
    std::array<uint64_t, kShards> born_cutoff_{};
    // Where each shard's walk stands: the rank after the last bucket read.
    std::array<Rank, kShards> from_{};
    // A min-heap on (rank, shard), at most one head per shard.
    std::vector<Head> heads_;
    // Whether Refill() has looked once more.
    bool refilled_ = false;
    CopiedBucket copy_;
    size_t pos_ = 0;
};

// --- LeaseEvictionIndex public contract & shard routing ---------------------

std::atomic<uint64_t> LeaseEvictionIndex::next_index_id_{1};

LeaseEvictionIndex::LeaseEvictionIndex() : LeaseEvictionIndex(Options{}) {}

LeaseEvictionIndex::LeaseEvictionIndex(Options options)
    : EvictionIndex(/*observes_reads=*/false),
      options_(options),
      id_(next_index_id_.fetch_add(1, std::memory_order_relaxed)),
      shards_(std::make_unique<Shard[]>(kShards)) {
    assert(reinterpret_cast<uintptr_t>(shards_.get()) % alignof(Shard) == 0);
}

LeaseEvictionIndex::~LeaseEvictionIndex() = default;

// Qualifies() MUST ONLY inspect conditions that change strictly under the
// key's WriteGuard. Do NOT add transient lock-free checks such as
// `!replica.is_busy()` or `replica.is_available()` here: they can change back
// without a WriteGuard and would permanently strand an unfiled key. Busy
// replicas are handled via `Shard::parked_watches` and `ReplicaBusyWatch`.
bool LeaseEvictionIndex::Qualifies(const ObjectMetadata& metadata) {
    return !metadata.IsHardPinned() &&
           metadata.HasReplica([](const Replica& replica) {
               return replica.is_memory_replica() && replica.is_completed();
           });
}

void LeaseEvictionIndex::OnRead(const route::ReadGuard&) {}

void LeaseEvictionIndex::OnWrite(const route::WriteGuard& guard) {
    route::SlotEvictionState& state = guard.owner_state().eviction;
    if (!guard.has_object()) {
        if (state.filed) {
            LockRecordedShard(state).shard.Unfile(guard.slot(), state);
        }
        return;
    }

    const ObjectMetadata& metadata = guard.metadata();
    const MemoryState mem_state = ClassifyMemoryReplicas(metadata);
    if (mem_state == MemoryState::kNoMemory) {
        if (state.filed) {
            LockRecordedShard(state).shard.Unfile(guard.slot(), state);
        }
        return;
    }

    const Rank rank = RankOf(metadata);
    const Lease* const group_lease = GroupLeaseOf(metadata);
    const uint64_t standalone_id =
        EntryIdentity::ForStandalone(guard.generation());

    // Fast path for the common case: already filed at the same rank, unparked,
    // and at least one completed memory replica is idle. Avoids shard.mutex
    // and BusyWatchList construction entirely.
    if (mem_state == MemoryState::kHasIdle &&
        Shard::IsSameFiledEntry(state, group_lease, standalone_id) &&
        rank == state.rank && !state.IsParked()) {
        return;
    }

    uint64_t watch_epoch = 0;
    BusyWatchList busy_watches;
    if (mem_state == MemoryState::kAllBusy) {
        watch_epoch = ReplicaBusyWatch::IdleEpoch();
        busy_watches = CollectBusyWatchesIfAllBusy(metadata);
    }

    if (Shard::IsSameFiledEntry(state, group_lease, standalone_id)) {
        if (rank == state.rank && busy_watches.empty() && !state.IsParked()) {
            return;
        }
        LockRecordedShard(state).shard.SyncSameEntry(
            guard.slot(), state, rank, std::move(busy_watches), watch_epoch);
        return;
    }

    if (state.filed) {
        LockRecordedShard(state).shard.Unfile(guard.slot(), state);
    }

    if (group_lease == nullptr) {
        LockedShard target = LockAnyShardForStandalone();
        target.shard.FileStandalone(target.id, guard.slot(), state, rank,
                                    standalone_id, std::move(busy_watches),
                                    watch_epoch);
    } else {
        LockedShard target = LockShardForGroup(group_lease);
        target.shard.FileInGroup(target.id, guard.slot(), state, metadata,
                                 group_lease, rank, std::move(busy_watches),
                                 watch_epoch);
    }
}

std::unique_ptr<EvictionIndex::Cursor> LeaseEvictionIndex::Scan(
    Clock::time_point now) const {
    return std::make_unique<SerialCursor>(*this, BucketOf(now));
}

std::unique_ptr<EvictionIndex::RangeCursor> LeaseEvictionIndex::ScanRanges(
    Clock::time_point now, const TargetForTotal& target_for_total) const {
    return std::make_unique<ShardedCursor>(*this, BucketOf(now),
                                           target_for_total);
}

LeaseEvictionIndex::LockedShard LeaseEvictionIndex::LockAnyShardForStandalone()
    const {
    thread_local ThreadShardHint hint;
    if (hint.index_id != id_) {
        const uint16_t start =
            next_writer_shard_.fetch_add(kWriterSpreadStep,
                                         std::memory_order_relaxed) &
            kShardMask;
        hint = ThreadShardHint{id_, start, 0};
    }
    if (hint.batch >= kWriterBatchSize) {
        hint.shard = static_cast<uint16_t>((hint.shard + 1) & kShardMask);
        hint.batch = 0;
    }
    for (uint16_t probe = 0; probe < kContentionProbes; ++probe) {
        const uint16_t s =
            static_cast<uint16_t>((hint.shard + probe) & kShardMask);
        std::unique_lock<std::mutex> lock(shards_[s].mutex, std::try_to_lock);
        if (lock.owns_lock()) {
            if (probe != 0) {
                hint.shard = s;
                hint.batch = 0;
            }
            ++hint.batch;
            return LockedShard{s, shards_[s], std::move(lock)};
        }
    }
    const uint16_t s =
        static_cast<uint16_t>((hint.shard + kContentionProbes) & kShardMask);
    hint.shard = s;
    hint.batch = 1;
    return LockedShard{s, shards_[s],
                       std::unique_lock<std::mutex>(shards_[s].mutex)};
}

LeaseEvictionIndex::LockedShard LeaseEvictionIndex::LockShardForGroup(
    const Lease* group_lease) const {
    const uint16_t s = ShardForGroupLease(group_lease);
    return LockedShard{s, shards_[s],
                       std::unique_lock<std::mutex>(shards_[s].mutex)};
}

LeaseEvictionIndex::LockedShard LeaseEvictionIndex::LockRecordedShard(
    const route::SlotEvictionState& state) const {
    const uint16_t s = state.shard;
    return LockedShard{s, shards_[s],
                       std::unique_lock<std::mutex>(shards_[s].mutex)};
}

uint16_t LeaseEvictionIndex::ShardForGroupLease(const Lease* group_lease) {
    // Discard low alignment zeros by taking the top `kShardBits` of the 64-bit
    // Fibonacci hash of the shared Lease address.
    const auto addr =
        static_cast<uint64_t>(reinterpret_cast<uintptr_t>(group_lease));
    return static_cast<uint16_t>((addr * kFibonacciMultiplier) >>
                                 (64 - kShardBits));
}

bool LeaseEvictionIndex::StillFiledAt(const route::WriteGuard& guard,
                                      const Entry& entry) const {
    if (!guard.has_object() ||
        !EntryIdentity::MatchesSlot(entry.identity, guard) ||
        guard.owner_state().eviction.IsParked()) {
        return false;
    }
    return RankOf(guard.metadata()) <= entry.rank;
}

Rank LeaseEvictionIndex::RankOf(const ObjectMetadata& metadata) const {
    Clock::time_point deadline = metadata.EvictionDeadline();
    if (options_.defer_until_soft_pin_expiry && !metadata.IsGrouped()) {
        // One that ran out may not be cleared yet; it is in the past then,
        // so it delays nothing past the walk at `now` that meets the key.
        if (const auto soft_pin = metadata.GetCommittedSoftPinTimeout()) {
            deadline = std::max(deadline, *soft_pin);
        }
    }
    return BucketOf(deadline);
}

Rank LeaseEvictionIndex::BucketOf(Clock::time_point deadline) {
    const auto since_epoch = deadline.time_since_epoch();
    Rank bucket = since_epoch / kBucketWidth;
    if (since_epoch < Clock::duration::zero() &&
        since_epoch % kBucketWidth != Clock::duration::zero()) {
        --bucket;
    }
    return bucket;
}

}  // namespace metadata
}  // namespace mooncake
