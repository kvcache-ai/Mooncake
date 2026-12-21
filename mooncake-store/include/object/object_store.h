#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <boost/unordered/unordered_flat_map.hpp>
#include "common/transparent_string_hash.h"
#include "eviction/evictor.h"
#include "eviction/offloading_reclaimer.h"
#include "kv_cache_kind.h"
#include "metadata/object_route.h"
#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

struct StandbyObjectMetadata;
namespace metadata {
class NamespaceObserver;
}  // namespace metadata

class NamespacePolicy;
class HaJournal;
class SegmentPool;

// Object metadata only. Callers own their tasks and supply placement intent.
// Journal, allocator and optional observers must outlive the store.
class ObjectStore {
    struct Change;
    struct State;

   public:
    using Clock = std::chrono::system_clock;
    using Duration = std::chrono::milliseconds;
    template <typename T>
    using Batch = std::span<const T>;
    template <typename T>
    using Result = tl::expected<T, ErrorCode>;
    using Status = Result<void>;
    class Pin;
    using OffloadQueue = eviction::OffloadQueue::Receiver<Pin>;
    // Static dependencies. The journal must drain before the store is
    // destroyed.
    struct Options {
        Duration lease{10000};
        Duration discard{30000};
        Duration release{600000};
        Duration max_soft_pin{86400000};
        bool evict_soft_pinned{true};
        NamespacePolicy* quota = nullptr;
        metadata::NamespaceObserver* observer = nullptr;
        KVCacheKindPolicy kind_policy{};
        std::function<bool(const std::string&)> protected_group;
        OffloadQueue* offload_queue = nullptr;
        eviction::OffloadingReclaimer::Options offload{};
        uint32_t workers = 0;
        // Fixed for the store, not supplied by individual writers.
        bool free_ratio_first = false;
    };
    ObjectStore(SegmentPool& pool, HaJournal& journal, Options options);
    ~ObjectStore();
    ObjectStore(const ObjectStore&) = delete;
    ObjectStore& operator=(const ObjectStore&) = delete;

    enum class Projection {
        kExistenceOnly,
        kReadableDescriptors,
        kFullInspect
    };
    struct ReadOptions {
        Projection projection = Projection::kReadableDescriptors;
        bool grant_lease = false;
    };
    using Object = route::ObjectRef;
    struct Read {
        std::vector<Replica::Descriptor> replicas;
        std::optional<uint64_t> checksum;
        uint64_t bytes;
    };
    struct Location {
        ReplicaID id;
        ReplicaType type;
        ReplicaStatus status;
        bool available;
        bool busy;
        std::vector<std::optional<std::string>> segments;
        std::optional<UUID> holder;
        std::optional<MemoryDescriptor> memory{};
    };
    // A replacement changes generation. An in-place reset changes started.
    struct Version {
        uint64_t generation = 0;
        Clock::time_point started{};
        bool operator==(const Version&) const = default;
    };
    struct Inspection {
        Version version;
        uint64_t bytes;
        bool writing;
        bool busy;
        bool leased;
        std::string group_id;
        std::string residency_affinity_id;
        ObjectDataType data_type;
        KVCacheKind kv_cache_kind;
        UUID client_id;
        std::optional<uint64_t> checksum;
        std::vector<Location> locations{};
    };
    struct ReadResults {
        // Only the selected projection is materialized.
        std::vector<Result<bool>> presence;
        std::vector<Result<Read>> reads;
        std::vector<Result<Inspection>> inspections;
    };
    [[nodiscard]] ReadResults BatchRead(
        const TenantId&, Batch<std::string_view>,
        ReadOptions = {Projection::kReadableDescriptors, false}) const;
    [[nodiscard]] ReadResults BatchRead(const TenantId&, Batch<std::string>,
                                        ReadOptions = {
                                            Projection::kReadableDescriptors,
                                            false}) const;

    struct PutBatchReq {
        UUID writer;
        Batch<std::string> keys;
        Batch<uint64_t> sizes;
        const ReplicateConfig& config;
        ResolvedSoftPinRequest soft_pin{};
        std::string_view writer_host{};
        // Aligned with keys. Empty or zero means insert, otherwise compare
        // the version before replacing.
        Batch<Version> expected{};
    };
    struct Targets {
        Version version;
        std::vector<Replica::Descriptor> replicas;
    };
    using PutResult = Result<Targets>;
    struct PutResults {
        std::vector<PutResult> items;
        bool allocation_pressure = false;
    };
    // One attempt per key. A duplicate receives the first failure or an
    // already-present/version conflict. Only the first entry gets addresses.
    [[nodiscard]] PutResults BatchPut(const TenantId&, const PutBatchReq&);

    // Scan results can guard a delete by generation. A full version also
    // guards against an in-place rewrite and is mandatory for quarantine.
    struct Delete {
        std::string_view key;
        bool force = false;
        Version version{};
        bool quarantine = false;
    };
    [[nodiscard]] std::vector<Result<uint64_t>> BatchDelete(const TenantId&,
                                                            Batch<Delete>);

    struct Scan {
        std::string_view prefix;
        size_t first_stripe = 0;
        bool readable_only = false;
        bool include_segments = false;
    };
    struct Page {
        std::vector<Object> objects;
        std::optional<size_t> next_stripe;
        std::vector<std::vector<std::string>> segments;
    };
    [[nodiscard]] Page ScanKeys(const TenantId&, Scan) const;
    // Index lookup returns names only. A group can change between this
    // lookup and BatchRead; consumers recheck the group on each snapshot.
    struct Group {
        explicit Group(std::string_view name) : id(name) {}
        std::string_view id;
    };
    [[nodiscard]] std::vector<std::string> ScanKeys(const TenantId&,
                                                    Group) const;

    // Supplied by the restore coordinator before ingress starts. Successful
    // restore consumes keys and replicas. A rejected preflight consumes none.
    struct RestoreEntry {
        const StandbyObjectMetadata& metadata;
        TenantId tenant_id;
        std::string user_key;
        std::vector<Replica> replicas;
        uint8_t initial_media = 0;
    };
    [[nodiscard]] Result<std::vector<Object>> RestoreBulk(
        std::span<RestoreEntry> entries);

    // Periodic tick from the eviction loop, independent of eviction pressure.
    // Controller tasks have their own deadlines. The caller drives cadence.
    void Reap(Clock::time_point now);

    struct EvictBudget {
        eviction::ObjectGoal goal;
        bool pressure = false;
        bool queue_offloads = true;
    };
    [[nodiscard]] eviction::Report BatchEvict(EvictBudget);
    [[nodiscard]] eviction::Report BatchEvict(const TenantId&,
                                              eviction::ByteGoal);

    // Composed changes are per key, in first-seen order. Retry in a new writer.
    struct Item {
        std::string_view key;
        Version version{};
    };
    struct AllocateTarget {
        Item item;
        std::string_view segment;
        size_t bytes;
    };
    // For a rebind, borrow the inspected location only during AddReplicas.
    // The lifecycle controller serializes imports for the same segment.
    struct PreparedInstall {
        Item item;
        Replica resource;
        const Location* expected = nullptr;
    };
    // Reuse the same layout and classification. A change of type or KV kind
    // is a replacement, selected by the caller from a full inspection.
    struct Reset {
        UUID writer;
        std::string session;
        ResolvedSoftPinRequest soft_pin{};
    };
    // Primary writes accept the wire identity (writer + allocation) alone.
    // Without a version, an earlier write with the same wire identity
    // cannot be distinguished. Asynchronous work retains the exact version.
    // ALL covers foreground media only. Revoke ignores the checksum.
    struct Write {
        UUID writer;
        std::optional<uint64_t> checksum{};
        ReplicaType type = ReplicaType::ALL;
        uint64_t allocation = 0;
    };
    template <class T>
    struct Update {
        Item item;
        T value;
    };
    using InPlaceReset = Update<Reset>;
    using WriteTarget = Update<Write>;
    using ReplicaTarget = Update<ReplicaID>;
    // The source is stable until Finish consumes this token. Abandonment
    // re-enters the key so that eviction observes the final unpin too.
    class Pin {
        friend class ObjectStore;
        // All pins from one batch share the store lifetime check.
        struct Origin {
            std::weak_ptr<State> store;
            TenantId tenant;
        };
        std::shared_ptr<const Origin> origin_;
        std::string key_;
        ReplicaPin held_;
        Pin(std::shared_ptr<const Origin>, std::string, Replica&);

       public:
        Pin() = default;
        Pin(Pin&&) noexcept = default;
        Pin& operator=(Pin&&) noexcept;
        ~Pin();
        bool Active() const { return held_.Active(); }
        explicit operator bool() const { return Active(); }
        ReplicaID replica_id() const { return held_.replica_id(); }
        const std::string& key() const { return key_; }
        const TenantId& tenant() const {
            return origin_ ? origin_->tenant : TenantId::Default();
        }
    };
    struct PinChange {
        Item item;
        ReplicaID id;
        // Unpin borrows the matching pin through Finish().
        Pin* release = nullptr;
        // A live token proves source identity for ACK/NACK, including
        // a local disk install and an optional kEvictable drop of this ID.
        static PinChange Release(Pin& pin) {
            return {{pin.key()}, pin.replica_id(), &pin};
        }
    };
    using TimedUpdate = Update<Duration>;
    enum class LeaseKind { kRead, kSoftPin };
    enum class GuardMode : uint8_t { kNone, kLeaseExpired, kEvictable };
    struct WriteResults {
        // A batch of primary completions OR revokes, optionally with
        // zero-TTL initialization, returns one status per input. Mixed
        // operations return one atomic status per key in first-seen order.
        std::vector<Status> items;
        struct Pinned {
            size_t row;
            Pin pin;
            Replica::Descriptor source;
        };
        std::vector<Pinned> pins;
        // Empty for status-only batches, otherwise indexed like items.
        std::vector<Targets> targets;
        // One entry per newly completed memory replica. Retries emit none.
        struct Published {
            std::string key;
            Version version;
            ReplicaID id;
            std::optional<UUID> holder;
            size_t bytes;
            PinChange source() const& { return {{key, version}, id}; }
            PinChange source() const&& = delete;
        };
        std::vector<Published> published;
    };
    // A non-empty physical SSD bucket returns one collective verdict.
    enum class Atomicity { kPerKey, kAllOrNone };
    using BucketKey = std::pair<TenantId, std::string>;
    class BatchWriter {
        friend class ObjectStore;
        BatchWriter(State&, std::optional<TenantId>, Atomicity);
        State& store_;
        std::optional<TenantId> tenant_;
        struct Equal {
            bool operator()(PrehashedStringView a,
                            PrehashedStringView b) const noexcept {
                return a.value == b.value;
            }
        };
        boost::unordered_flat_map<PrehashedStringView, size_t,
                                  TransparentStringHash, Equal>
            keys_;
        std::vector<Change> rows_;
        std::vector<std::pair<Version, Write>> writes_;
        void Complete(Batch<WriteTarget>, bool revoke);
        UUID owner_{};
        std::vector<BucketKey> bucket_;
        // Consumed or rejected batches have no commit mode.
        std::optional<Atomicity> mode_;
        Change& Row(size_t i, std::string_view key);
        template <class T, class Stage>
        void Buffer(std::span<T>, Stage);

       public:
        BatchWriter(BatchWriter&&) noexcept;
        BatchWriter(const BatchWriter&) = delete;
        ~BatchWriter();
        void AddReplicas(Batch<AllocateTarget>);
        void AddReplicas(std::span<PreparedInstall>);
        void SetReplicaStatus(Batch<WriteTarget>);
        void SetReplicaStatus(Batch<InPlaceReset>);
        void SetReplicaStatus(Batch<ReplicaTarget>);
        void DropReplicas(Batch<WriteTarget>);
        // One guard per key. kEvictable retains the source unless a readable
        // copy survives. A skipped drop does not cancel a valid install.
        void DropReplicas(Batch<ReplicaTarget>, GuardMode = GuardMode::kNone);
        void DropReplicas(Batch<BucketKey>, const UUID& owner);
        // Unpin consumes the caller's matching RAII pin only on success.
        void PinReplicas(Batch<PinChange>, bool pin);
        // Publication initializes the deadline. Only an extension needs an
        // explicit read grant. A zero soft-pin TTL clears the soft pin.
        void GrantLeases(Batch<TimedUpdate>, LeaseKind kind = LeaseKind::kRead);
        [[nodiscard]] WriteResults Finish();
    };
    // Finish is the only publication point for staged replica changes.
    [[nodiscard]] BatchWriter OpenBatchWriter(
        const TenantId& tenant, Atomicity mode = Atomicity::kPerKey) {
        return {*state_, tenant, mode};
    }
    [[nodiscard]] BatchWriter OpenBatchWriter(
        Atomicity mode = Atomicity::kAllOrNone) {
        return {*state_, std::nullopt, mode};
    }

   private:
    std::shared_ptr<State> state_;

    template <class Key>
    ReadResults ReadBatch(const TenantId&, Batch<Key>, ReadOptions) const;
};
}  // namespace mooncake
