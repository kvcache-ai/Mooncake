#pragma once

#include <algorithm>
#include <chrono>
#include <map>
#include <mutex>
#include <tuple>
#include <string>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <boost/multi_index_container.hpp>
#include <boost/multi_index/hashed_index.hpp>
#include <boost/multi_index/member.hpp>
#include <boost/multi_index/ordered_index.hpp>
#include "common/heap_optional.h"
#include "ha/oplog/ha_journal.h"
#include "eviction/evictor.h"
#include "eviction/offloading_reclaimer.h"
#include "metadata/namespace_table.h"
#include "mutex.h"
#include "object/object_store.h"

namespace mooncake {

inline bool IncludesReplica(std::span<const ReplicaID> ids, ReplicaID id) {
    return std::ranges::find(ids, id) != ids.end();
}

class SoftPinDeadlineIndex {
   public:
    using TimePoint = std::chrono::system_clock::time_point;

    struct Entry {
        TimePoint deadline;
        std::string scoped_key;
    };

    void Remove(const std::string& key);
    std::vector<Entry> PopExpired(const TimePoint& now);
    void Apply(const TenantId&, const std::string&,
               const ObjectMetadata::SoftPinEvaluation&);

   private:
    // One record per key. Renewal moves the deadline, leaving no stale timers.
    using Deadlines = boost::multi_index_container<
        Entry,
        boost::multi_index::indexed_by<
            boost::multi_index::hashed_unique<boost::multi_index::member<
                Entry, std::string, &Entry::scoped_key>>,
            boost::multi_index::ordered_non_unique<boost::multi_index::member<
                Entry, TimePoint, &Entry::deadline>>>>;
    std::mutex mutex_;
    Deadlines entries_ GUARDED_BY(mutex_);
};

// A single queue for unfinished writes and previously leased allocations.
// Move out due entries while locked; their physical owners die after unlock.
class DiscardedReplicaQueue {
   public:
    using TimePoint = ObjectStore::Clock::time_point;
    struct Entry {
        std::vector<Replica> replicas;
        uint64_t bytes = 0;
        explicit Entry(std::vector<Replica>&& data)
            : replicas(std::move(data)) {
            for (const auto& r : replicas)
                if (r.is_memory_replica()) bytes += r.get_memory_buffer_size();
            MasterMetricManager::instance().inc_put_start_discard_cnt(1, bytes);
        }
        ~Entry() {
            MasterMetricManager::instance().inc_put_start_release_cnt(1, bytes);
        }
    };
    using Batch = std::multimap<TimePoint, Entry>;
    void Add(std::vector<Replica>&& replicas, TimePoint deadline);
    void ReleaseDue(TimePoint now);

   private:
    std::mutex mutex_;
    Batch entries_ GUARDED_BY(mutex_);
};

// One row per key. The writer owns all variable-size inputs until Finish.
// A detached buffer is kept here until the route has released the key.
struct ObjectStore::Change {
    std::string key;
    size_t hash = 0;
    Version version;

    using Slot = const route::WriteGuard&;
    Change() = default;
    explicit Change(Batch<ReplicaID> drop)
        : removed(drop.begin(), drop.end()) {}

    ErrorCode error = ErrorCode::OK;
    GuardMode guard = GuardMode::kNone;
    bool revoke = false;
    boost::container::small_vector<size_t, 1> inputs;
    const std::pair<Version, Write>* write = nullptr;
    HeapOptional<Reset> reset;
    std::optional<Duration> lease, soft;
    std::optional<ReplicaID> pin;
    Pin* release = nullptr;
    size_t bytes = 0;
    std::vector<std::string> segments;
    HeapOptional<std::vector<std::tuple<ReplicaID, uintptr_t, Replica>>> swaps;
    std::vector<Replica> resources;
    boost::container::small_vector<ReplicaID, 1> completed, removed;

    template <class Field, class T>
    void Set(Field& field, const T& value) {
        if (field)
            error = ErrorCode::INVALID_PARAMS;
        else
            field.emplace(value);
    }

    bool HasReplicaEdits() const {
        return pin || bytes || swaps || !resources.empty() ||
               !completed.empty() || !removed.empty();
    }
    ErrorCode Validate() const {
        if (error != ErrorCode::OK) return error;
        const bool primary = !inputs.empty();
        const bool edits = HasReplicaEdits();
        if (((primary || reset) && edits) ||
            (reset && (primary || lease || soft)))
            return ErrorCode::INVALID_PARAMS;
        // A retained source is checked by identity under the key lock.
        if (!version.generation && (reset || edits) &&
            (!release || bytes || swaps || !completed.empty() ||
             (!removed.empty() &&
              (guard != GuardMode::kEvictable || removed.size() != 1 ||
               removed.front() != pin))))
            return ErrorCode::INVALID_VERSION;
        return ErrorCode::OK;
    }
    Status Commit(State&, metadata::Namespace&, Slot, WriteResults&, size_t,
                  const std::shared_ptr<const Pin::Origin>&);

   private:
    ErrorCode Select(const State&, Slot, const Replica*, Clock::time_point);
    Result<uint64_t> CheckInstalls(Slot);
    void Publish(State&, metadata::Namespace&, Slot, Clock::time_point, bool,
                 WriteResults&, size_t);
};

// The directory and secondary indexes have one owner. No controller gets a
// State reference. Destroy eviction workers before their directory.
struct ObjectStore::State final : eviction::EvictionPolicy,
                                  eviction::Reclaimer,
                                  eviction::OffloadQueue,
                                  std::enable_shared_from_this<State> {
    using Slot = const route::WriteGuard&;
    State(SegmentPool&, HaJournal&, Options);

    SegmentPool& pool;
    HaJournal& journal;
    const Options options;
    metadata::NamespaceTable directory;
    SoftPinDeadlineIndex deadlines;
    DiscardedReplicaQueue discarded;
    std::optional<eviction::OffloadingReclaimer> offloading;
    eviction::Evictor evictor;

    Status Persist(const TenantId&, Slot, const Change&,
                   Clock::time_point until = {});
    void DrainExpired(Clock::time_point);
    static void SyncObjectCounts(ObjectMetadata&);
    std::vector<Replica> Detach(metadata::Namespace&, Slot, Batch<ReplicaID>);
    KVCacheEvictControl Control(const ObjectMetadata& m) const {
        return m.data_type == ObjectDataType::KVCACHE
                   ? options.kind_policy.ControlFor(m.kv_cache_kind)
                   : KVCacheEvictControl::NORMAL;
    }
    bool Protected(const ObjectMetadata& m) const {
        return m.IsGrouped() && options.protected_group &&
               options.protected_group(m.group_id);
    }
    std::optional<eviction::SkipReason> EvictionBlock(const ObjectMetadata&,
                                                      Clock::time_point,
                                                      bool fallback) const;
    Status RemoveBucket(UUID, std::span<BucketKey>);
    static OpLogEntry Image(const TenantId&, Slot, const Change&);
    void Finalize(const OpLogEntry&, uint64_t generation,
                  std::span<const ReplicaID>, Clock::time_point until = {});
    Pushed Push(const TenantId&, const std::string&, Replica&,
                std::vector<UUID>*) override;
    bool HasActive(const TenantId& tenant,
                   std::string_view key) const override {
        return options.offload_queue->HasActive(tenant, key);
    }
    bool AllFull() const override { return options.offload_queue->AllFull(); }
    bool SupportsParallel() const override { return !journal.IsEnabled(); }
    tl::expected<eviction::Plan, eviction::SkipReason> Decide(
        const eviction::Candidate&) const override;
    Result<eviction::Effect> Apply(metadata::Namespace&, Slot,
                                   const eviction::Plan&,
                                   const eviction::Report&) override;
    void TearDown(metadata::Namespace&, Slot) override;
};

}  // namespace mooncake
