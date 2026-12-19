#pragma once

#include "object/object_store.h"

namespace mooncake {

// Access is fixed at wiring time. These values borrow one owner and never
// expose it. The caller gets owned snapshots, not references into a slot.
class ObjectStore::Reads final {
   public:
    enum class Mode { kInspect, kGrantLease };
    explicit Reads(const ObjectStore& store, Mode mode = Mode::kInspect)
        : store_(store), lease_(mode == Mode::kGrantLease) {}
    using Keys = std::span<const std::string_view>;
    std::vector<PresenceResult> Exists(const TenantId& tenant,
                                       Keys keys) const {
        return store_
            .BatchRead(tenant, keys, {ReadProjection::kExistenceOnly, lease_})
            .presence;
    }
    std::vector<tl::expected<ReadResult, ErrorCode>> Get(const TenantId& tenant,
                                                         Keys keys) const {
        return store_
            .BatchRead(tenant, keys,
                       {ReadProjection::kReadableDescriptors, lease_})
            .items;
    }

   private:
    const ObjectStore& store_;
    bool lease_;
};

// Planning only. No addresses, backing tokens, session objects or leases.
class ObjectStore::Sources final {
   public:
    struct Location {
        ReplicaID id;
        UUID client;
        std::string segment;
        bool busy;
        SessionIdentity session;
    };
    struct Snapshot {
        route::Generation generation;
        size_t bytes;
        Clock::time_point write_started;
        bool processing;
        bool replicating;
        std::vector<Location> memory;
        SourceRef Select(const std::string& key,
                         const Location& selected) const {
            return {{key, generation},
                    selected.id,
                    write_started,
                    selected.session};
        }
    };
    explicit Sources(const ObjectStore& store) : store_(store) {}
    std::vector<std::optional<Snapshot>> Inspect(const TenantId& tenant,
                                                 Reads::Keys keys) const;

   private:
    const ObjectStore& store_;
};

// Drain owns its scan progress. The candidate is a generation-stamped
// value and must be checked again when the transfer is admitted.
class ObjectStore::Drain final {
   public:
    explicit Drain(const ObjectStore& store) : store_(store) {}
    struct SourceInfo {
        route::Generation generation;
        size_t bytes;
        std::vector<std::string> segments;
        bool busy;
        bool leased;
        bool memory_only;
    };
    // Inspect a source without granting a lease or holding the key during
    // placement. A transfer must still validate its target at write start.
    std::optional<SourceInfo> InspectSource(const TenantId& tenant,
                                            const std::string& key,
                                            const std::string& source) const;
    struct SegmentMatch {
        TenantId tenant;
        route::ObjectRef object;
        size_t source;
    };
    // A page covers at most eight hash stripes. No iterator or key lock
    // escapes.
    class Cursor {
       public:
        explicit Cursor(const ObjectStore& store);
        bool Next(const std::unordered_map<std::string_view, size_t>& sources,
                  std::vector<SegmentMatch>& matches);

       private:
        const ObjectStore& store_;
        std::vector<TenantId> tenants_;
        size_t tenant_ = 0;
        size_t stripe_ = 0;
    };
    Cursor StartScan() const { return Cursor(store_); }
    bool Replicating(const TenantId& tenant,
                     const route::ObjectRef& candidate) const;

   private:
    const ObjectStore& store_;
};

// The writer exposes only conditional replica operations. Whole-object
// publication, deletion and restore are reserved for the composition root.
class ObjectStore::Replicas final {
   public:
    explicit Replicas(ObjectStore& store) : store_(store) {}
    BatchWriter OpenBatchWriter(const TenantId& tenant) const {
        return {store_, tenant};
    }

   private:
    ObjectStore& store_;
};

// A lifecycle caller already knows which publication and replica to look
// for. A valid standby range is visible here before it can serve reads.
class ObjectStore::Backings final {
   public:
    struct Match {
        MemoryDescriptor memory;
        BackingIdentity identity;
    };
    explicit Backings(ObjectStore& store) : store_(store) {}
    std::vector<std::optional<Match>> Resolve(
        const TenantId& tenant, std::span<const KeyReplicaId> candidates) const;
    std::vector<MutationResult> Replace(const TenantId& tenant,
                                        std::span<BackingUpdate> updates) const;

   private:
    ObjectStore& store_;
};

// The caller holds the owner's retaining session and mount gate. Each
// successful result says whether storage must charge a new disk copy.
class ObjectStore::LocalDisk final {
   public:
    struct Landing {
        Pin source;
        Replica& replica;
    };
    explicit LocalDisk(ObjectStore& store) : store_(store) {}
    std::vector<tl::expected<bool, ErrorCode>> Register(
        const TenantId& tenant, const UUID& owner,
        std::span<const Landing> reports) const;
    // Promotion sees only the reporting owner's readable disk source.
    std::vector<std::optional<SourceRef>> SourcesFor(
        const TenantId& tenant, const SessionIdentity& owner,
        Reads::Keys keys) const;
    // Validate the entire bucket across tenants before detaching any item.
    MutationResult DropBucket(const UUID& owner,
                              std::span<const TenantKey> keys) const;

   private:
    ObjectStore& store_;
};

// WeightManager arbitrates revision leases. The catalog rechecks group
// membership and cold readability under the same key guard as retirement.
class ObjectStore::Weights final {
   public:
    explicit Weights(ObjectStore& store) : store_(store) {}
    tl::expected<std::vector<WeightGroupMemberSnapshot>, WeightManagementError>
    Snapshot(const TenantId& tenant, const std::string& group) const;
    auto Members(const TenantId& tenant, const std::string& group) const {
        return store_.GroupMembers(tenant, group);
    }
    MutationResult ReleaseHot(const TenantId& tenant, const std::string& group,
                              std::span<const std::string> keys) const;

   private:
    ObjectStore& store_;
};

class ObjectStore::Eviction final {
   public:
    explicit Eviction(ObjectStore& store) : store_(store) {}
    uint64_t Reap(Clock::time_point now) const { return store_.Reap(now); }
    NoFScan NoFCandidates(const TenantId& tenant, Clock::time_point now) const;
    tl::expected<uint64_t, ErrorCode> ReleaseNoF(const TenantId& tenant,
                                                 const route::ObjectRef& ref,
                                                 bool fallback) const;
    eviction::Report Run(const EvictBudget& budget) const {
        return store_.BatchEvict(budget);
    }
    eviction::Report Run(const TenantId& tenant,
                         const eviction::ByteGoal& goal) const {
        return store_.BatchEvict(tenant, goal);
    }

   private:
    ObjectStore& store_;
};

}  // namespace mooncake
