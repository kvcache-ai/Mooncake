#include "metadata/writeback_index.h"

#include <atomic>
#include <cassert>
#include <chrono>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/shrink_buckets.h"
#include "mutex.h"

namespace mooncake {
namespace metadata {
namespace {

using Slot = WritebackIndex::Slot;
using SlotList = route::KeySlot::WritebackList;

// The slot a key's filing record holds once its slot was taken: the key is
// out of the buckets and only its record is left to clear.
constexpr Slot kTakenSlot = route::SlotWritebackState::kTakenSlot;

constexpr uint16_t kShardMask =
    static_cast<uint16_t>(WritebackIndex::kShards - 1);
// Odd step coprime with power-of-two `kShards`, spreading new writer threads.
constexpr uint16_t kWriterSpreadStep = 7;
// Consecutive standalone insertions on one shard before rotating, keeping its
// cacheline and 1-entry `hot_bucket_` warm while preserving single-thread
// order.
constexpr uint16_t kWriterBatchSize = 512;
// Non-blocking `try_to_lock` hops before falling back to a blocking lock.
constexpr uint16_t kContentionProbes = 8;

int64_t ToEpochMs(WritebackIndex::Clock::time_point time) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               time.time_since_epoch())
        .count();
}

// The keys of one slot copied under the shard lock: key bytes are packed back
// to back so copying a slot takes one contiguous string buffer per worker.
class CopiedSlot {
   public:
    void Clear() {
        bytes_.clear();
        key_ends_.clear();
        keys_.clear();
        slot_ = 0;
        any_ = false;
    }

    void Start(Slot slot) {
        slot_ = slot;
        any_ = true;
    }

    void AddKey(const std::string& key) {
        bytes_.append(key);
        key_ends_.push_back(bytes_.size());
    }

    // Packs the copied keys.
    void Seal() {
        keys_.reserve(key_ends_.size());
        size_t begin = 0;
        for (const size_t end : key_ends_) {
            keys_.emplace_back(bytes_.data() + begin, end - begin);
            begin = end;
        }
    }

    [[nodiscard]] bool any() const { return any_; }
    [[nodiscard]] size_t key_count() const { return keys_.size(); }

    [[nodiscard]] WritebackIndex::Entry entry() const {
        return WritebackIndex::Entry{
            std::span<const std::string_view>(keys_), slot_};
    }

   private:
    std::string bytes_;
    std::vector<size_t> key_ends_;
    std::vector<std::string_view> keys_;
    Slot slot_ = 0;
    bool any_ = false;
};

// Per-shard hash table of non-empty slots, with a 1-entry hot cache so
// consecutive writes in the same slot bypass hash lookup.
class Slots {
   public:
    struct Bucket {
        Bucket() = default;
        Bucket(const Bucket&) = delete;
        Bucket& operator=(const Bucket&) = delete;

        [[nodiscard]] bool Empty() const { return keys.empty(); }

        SlotList keys;
    };

    using Map = std::unordered_map<Slot, Bucket>;

    void Add(Slot slot, route::KeySlot& key) {
        GetOrCreate(slot).keys.push_back(key);
    }

    // The keys the last take left unlinked.
    std::vector<route::KeySlot*> take_taken() {
        std::vector<route::KeySlot*> out;
        out.swap(taken_);
        return out;
    }

    void Remove(Slot slot, route::KeySlot& key) {
        // A key whose hook is not linked (its slot was taken) is in no
        // bucket: nothing to remove.
        if (!key.writeback_hook_linked()) {
            return;
        }
        if (hot_bucket_ != nullptr && hot_slot_ == slot) {
            hot_bucket_->keys.erase(hot_bucket_->keys.iterator_to(key));
            if (hot_bucket_->Empty()) {
                hot_bucket_ = nullptr;
                buckets_.erase(slot);
                ShrinkBucketsIfSparse(buckets_);
            }
            return;
        }
        const auto it = buckets_.find(slot);
        if (it == buckets_.end()) {
            return;
        }
        it->second.keys.erase(it->second.keys.iterator_to(key));
        DropIfEmpty(it);
    }

    // The bucket map, for a shard's linked-key count.
    [[nodiscard]] const Map& buckets() const { return buckets_; }

    // The oldest slot that holds keys, if any.
    [[nodiscard]] std::optional<Slot> Oldest() const {
        std::optional<Slot> oldest;
        for (const auto& [slot, bucket] : buckets_) {
            if (!bucket.Empty() && (!oldest || slot < *oldest)) {
                oldest = slot;
            }
        }
        return oldest;
    }

    void CopySlot(Slot slot, CopiedSlot& out) const {
        const Bucket* bucket = Find(slot);
        if (bucket == nullptr) {
            return;
        }
        out.Start(slot);
        for (const route::KeySlot& key : bucket->keys) {
            out.AddKey(key.key());
        }
    }

    // Takes `slot` out of the table, handing its keys to `out`. The intrusive
    // list nodes are the slots' own hooks: each key's hook is unlinked before
    // the bucket goes, so the slot state the caller clears under the key lock
    // never sees a half-unlinked hook.
    void TakeSlot(Slot slot, CopiedSlot& out) {
        const auto it = buckets_.find(slot);
        if (it == buckets_.end()) {
            return;
        }
        out.Start(slot);
        SlotList& keys = it->second.keys;
        while (!keys.empty()) {
            route::KeySlot& key = keys.front();
            out.AddKey(key.key());
            // The hook is about to leave the bucket. The filing record is
            // owned by the key's write lock; the sweep clears it there, and
            // until it does it must not point back at a slot the key is no
            // longer linked in.
            taken_.push_back(&key);
            keys.pop_front();
        }
        if (hot_bucket_ == &it->second) {
            hot_bucket_ = nullptr;
        }
        buckets_.erase(it);
        ShrinkBucketsIfSparse(buckets_);
    }

   private:
    Bucket& GetOrCreate(Slot slot) {
        if (hot_bucket_ != nullptr && hot_slot_ == slot) {
            return *hot_bucket_;
        }
        auto [it, _] = buckets_.try_emplace(slot);
        hot_slot_ = slot;
        hot_bucket_ = &it->second;
        return *hot_bucket_;
    }

    [[nodiscard]] const Bucket* Find(Slot slot) const {
        if (hot_bucket_ != nullptr && hot_slot_ == slot) {
            return hot_bucket_;
        }
        const auto it = buckets_.find(slot);
        return it == buckets_.end() ? nullptr : &it->second;
    }

    void DropIfEmpty(Map::iterator it) {
        if (it->second.Empty()) {
            if (hot_bucket_ == &it->second) {
                hot_bucket_ = nullptr;
            }
            buckets_.erase(it);
            ShrinkBucketsIfSparse(buckets_);
        }
    }

    Map buckets_;
    Slot hot_slot_ = std::numeric_limits<Slot>::min();
    Bucket* hot_bucket_ = nullptr;
    // The keys one take left unlinked; the caller clears each filing record
    // under the key's write lock.
    std::vector<route::KeySlot*> taken_;
};

}  // namespace

// --- Single-shard storage and mutations -------------------------------------

struct alignas(128) WritebackIndex::Shard {
    mutable std::mutex mutex;
    Slots slots;
    size_t size = 0;

    void File(uint16_t shard_id, route::KeySlot& key,
              route::SlotWritebackState& state, Slot slot, int64_t written_ms) {
        ++size;
        slots.Add(slot, key);
        state.File(shard_id, slot, written_ms);
    }

    void Refile(route::KeySlot& key, route::SlotWritebackState& state,
                Slot slot, int64_t written_ms) {
        const uint16_t shard = state.shard;
        // A key whose slot was taken left the buckets already; a write files
        // it again at its new slot.
        const bool was_filed =
            !state.taken() && key.writeback_hook_linked();
        if (was_filed) {
            slots.Remove(state.slot, key);
        }
        slots.Add(slot, key);
        state.File(shard, slot, written_ms);
        if (!was_filed) {
            ++size;
        }
    }

    // The number of keys the shard's buckets link right now.
    [[nodiscard]] size_t LinkedSize() const {
        size_t n = 0;
        for (const auto& [slot, bucket] : slots.buckets()) {
            (void)slot;
            n += bucket.keys.size();
        }
        return n;
    }

    void Unfile(route::KeySlot& key, route::SlotWritebackState& state) {
        // A key whose slot was taken already left the bucket's list; only the
        // filing record is left to clear.
        if (state.taken()) {
            state.Clear();
            return;
        }
        if (!key.writeback_hook_linked()) {
            state.Clear();
            return;
        }
        // Unlink from the bucket first: the hook must be in a list before
        // `Remove` asks the intrusive list for its iterator.
        --size;
        const Slot old_slot = state.slot;
        slots.Remove(old_slot, key);
        state.Clear();
    }

    // Takes `slot`'s keys and drops the slot, un-filing each key as the walk
    // goes: what a run hands out leaves the index behind it.
    void TakeSlot(Slot slot, CopiedSlot& out) {
        // The keys of a taken slot leave the buckets as the slot goes; the
        // sweep clears each key's filing record under the key's own lock.
        slots.TakeSlot(slot, out);
        for (route::KeySlot* key : slots.take_taken()) {
            // The hook is gone and the filing record must not point back at
            // the taken slot: a key left in the record stays "taken" until
            // the sweep's own write guard clears it.
            key->owner_state().writeback.MarkTaken();
        }
    }
};

struct WritebackIndex::LockedShard {
    uint16_t id;
    Shard& shard;
    std::unique_lock<std::mutex> lock;
};

// --- Slot cursor -----------------------------------------------------------

// The keys of one slot, copied once, handed out one entry at a time.
class WritebackIndex::SlotCursor final : public Cursor {
   public:
    explicit SlotCursor(CopiedSlot&& snapshot)
        : snapshot_(std::move(snapshot)) {
        snapshot_.Seal();
        total_ = snapshot_.key_count();
    }

    std::optional<Entry> Next() override {
        if (done_) {
            return std::nullopt;
        }
        done_ = true;
        if (!snapshot_.any()) {
            return std::nullopt;
        }
        entry_ = snapshot_.entry();
        return entry_;
    }

    [[nodiscard]] size_t Total() const override { return total_; }

    void Release(const Entry&, size_t) {
        // The keys of a taken slot leave the buckets as the slot goes; the
        // sweep clears each key's filing record under the key's own lock.
    }

   private:
    CopiedSlot snapshot_;
    Entry entry_{};
    size_t total_ = 0;
    bool done_ = false;
};

// --- WritebackIndex public contract & shard routing -------------------------

std::atomic<uint64_t> WritebackIndex::next_index_id_{1};

WritebackIndex::WritebackIndex()
    : id_(next_index_id_.fetch_add(1, std::memory_order_relaxed)),
      shards_(std::make_unique<Shard[]>(kShards)) {}

WritebackIndex::~WritebackIndex() = default;

bool WritebackIndex::Qualifies(const ObjectMetadata& metadata) {
    return metadata.HasReplica([](const Replica& replica) {
               return replica.is_memory_replica() && replica.is_completed();
           }) &&
           !metadata.HasReplica([](const Replica& replica) {
               return replica.is_local_disk_replica() && replica.is_completed();
           });
}

WritebackIndex::Slot WritebackIndex::SlotOf(Clock::time_point now,
                                            uint64_t threshold_ms) {
    if (threshold_ms == 0) {
        return 0;
    }
    return ToEpochMs(now) / static_cast<int64_t>(threshold_ms);
}

void WritebackIndex::OnWrite(const route::WriteGuard& guard,
                             Clock::time_point now, uint64_t threshold_ms) {
    route::SlotWritebackState& state = guard.owner_state().writeback;
    if (!guard.has_object() || !Qualifies(guard.metadata())) {
        if (state.filed) {
            LockRecordedShard(state).shard.Unfile(guard.slot(), state);
        }
        return;
    }

    const Slot slot = SlotOf(now, threshold_ms);
    const int64_t written_ms = ToEpochMs(now);
    if (state.filed) {
        // Every write resets the clock on the object's DRAM residence.
        LockRecordedShard(state).shard.Refile(guard.slot(), state, slot,
                                              written_ms);
        return;
    }
    LockedShard target = LockAnyShardForStandalone();
    target.shard.File(target.id, guard.slot(), state, slot, written_ms);
}

void WritebackIndex::Unfile(const route::WriteGuard& guard) {
    route::SlotWritebackState& state = guard.owner_state().writeback;
    if (state.filed) {
        LockRecordedShard(state).shard.Unfile(guard.slot(), state);
    }
}

std::optional<WritebackIndex::Slot> WritebackIndex::OldestSlot() const {
    std::optional<Slot> oldest;
    for (uint16_t s = 0; s < kShards; ++s) {
        const Shard& shard = shards_[s];
        std::lock_guard<std::mutex> lock(shard.mutex);
        const std::optional<Slot> shard_oldest = shard.slots.Oldest();
        if (shard_oldest && (!oldest || *shard_oldest < *oldest)) {
            oldest = shard_oldest;
        }
    }
    return oldest;
}

std::unique_ptr<WritebackIndex::Cursor> WritebackIndex::TakeSlot(Slot slot) {
    CopiedSlot snapshot;
    for (uint16_t s = 0; s < kShards; ++s) {
        Shard& shard = shards_[s];
        std::lock_guard<std::mutex> lock(shard.mutex);
        shard.TakeSlot(slot, snapshot);
    }
    return std::make_unique<SlotCursor>(std::move(snapshot));
}

size_t WritebackIndex::Size() const {
    size_t total = 0;
    for (uint16_t s = 0; s < kShards; ++s) {
        const Shard& shard = shards_[s];
        std::lock_guard<std::mutex> lock(shard.mutex);
        total += shard.LinkedSize();
    }
    return total;
}

WritebackIndex::LockedShard WritebackIndex::LockAnyShardForStandalone() const {
    thread_local struct {
        uint64_t index_id = 0;
        uint16_t shard = 0;
        uint16_t batch = 0;
    } hint;
    if (hint.index_id != id_) {
        const uint16_t start =
            next_writer_shard_.fetch_add(kWriterSpreadStep,
                                         std::memory_order_relaxed) &
            kShardMask;
        hint = {id_, start, 0};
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

WritebackIndex::LockedShard WritebackIndex::LockRecordedShard(
    const route::SlotWritebackState& state) const {
    const uint16_t s = state.shard;
    return LockedShard{s, shards_[s],
                       std::unique_lock<std::mutex>(shards_[s].mutex)};
}

}  // namespace metadata
}  // namespace mooncake
