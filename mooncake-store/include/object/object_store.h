#pragma once

#include <cassert>
#include <chrono>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <regex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>

#include "aborted_piece_write_fence.h"
#include "ha/oplog/ha_journal.h"
#include "rpc_types.h"
#include "kv_cache_kind.h"
#include "eviction/evictor.h"
#include "eviction/offloading_reclaimer.h"
#include "segment/pool.h"
#include "metadata/namespace_table.h"
#include "storage/storage_eviction_host.h"
#include "metadata/object_view.h"
#include "mutex.h"
#include "object/group_member_snapshot.h"

namespace mooncake {

struct StandbyObjectEntry;

enum class ReadProjection { kExistenceOnly, kReadableDescriptors };
struct ReadOptions {
    ReadProjection projection{ReadProjection::kReadableDescriptors};
    bool grant_lease{false};
};

// No controller owns the catalog or supplies a per-key mutation callback.
struct ObjectStoreConfig {
    uint64_t lease_ms;
    uint64_t discard_sec = DEFAULT_PUT_START_DISCARD_TIMEOUT;
    uint64_t release_sec = DEFAULT_PUT_START_RELEASE_TIMEOUT;
    bool allow_evict_soft_pinned = true;
    bool enable_ha = false;
    KVCacheKindPolicy kind_policy{};
};

struct ObjectStoreHooks {
    metadata::NamespaceObserver* observer = nullptr;
    std::function<bool(const std::string&)> is_protected;
};

class ObjectStore {
   protected:
    class Write;
    struct JournalImage;

   public:
    // The composition root issues small, non-owning interfaces. A controller
    // receives only its own access types, never a catalog or a key guard.
    struct StaleSelection {
        std::optional<UUID> disk_owner;
        ClientSessionSharedPtr retired;
        bool operator()(const Replica& replica) const;
    };
    class TestAccess;
    class Reads;
    class Sources;
    class Drain;
    class Replicas;
    class Backings;
    class LocalDisk;
    class Eviction;
    class Weights;
    using Clock = std::chrono::system_clock;
    using PresenceResult = tl::expected<bool, ErrorCode>;

    struct ReadResult {
        std::vector<Replica::Descriptor> replicas;
        std::optional<uint64_t> checksum;
        size_t bytes;
    };

    using BackingIdentity = Replica::MemoryBinding;
    // Clients can re-register with the same UUID. Consumers may compare
    // the incarnation without obtaining a mutable session or a route guard.
    class SessionIdentity {
       public:
        explicit SessionIdentity(const ClientSessionSharedPtr& session)
            : session_(session) {}
        bool Matches(const ClientSessionSharedPtr& active) const {
            return active && session_.lock() == active;
        }

       private:
        std::weak_ptr<const ClientLivenessRecord> session_;
    };

    // Only the requested projection allocates a result array.
    struct BatchReadResult {
        std::vector<PresenceResult> presence;
        std::vector<tl::expected<ReadResult, ErrorCode>> items;
    };
    // The caller supplies resolved placement constraints. BatchPut reserves
    // only missing keys and keeps every losing allocation until after unlock.
    struct PutBatchReq {
        const UUID& owner;
        std::span<const std::string> keys;
        std::span<const uint64_t> sizes;
        const ReplicateConfig& config;
        ReplicaAllocationRequest placement;
        MemoryPlacementPolicy policy;
        ResolvedSoftPinRequest soft_pin;
    };
    using PutResult = tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;
    struct BatchPutResult {
        std::vector<PutResult> items;
        // Only stale or expired objects still needing controller cleanup.
        std::vector<size_t> pending_cleanup;
        bool wake_eviction = false;
        bool allocated = false;
    };
    struct ScanPage {
        std::vector<route::ObjectRef> objects;
        std::optional<size_t> next_stripe;
    };
    struct EvictBudget {
        eviction::ObjectGoal goal;
        bool pressure = false;
        bool queue_offloads = true;
    };
    class BatchWriter;
    // A transfer owns one source pin and exactly the unpublished targets
    // that were allocated with it. Drop the handle to abandon an operation.
    class SourcePin {
        friend class BatchWriter;
        friend class LocalDisk;
        struct Key {
            explicit Key() = default;
        };

       public:
        SourcePin(Key, ObjectStore& store, metadata::Namespace& ns,
                  route::ObjectRef ref, ReplicaPin pin,
                  std::vector<ReplicaID> targets)
            : store_(store),
              ns_(ns),
              ref_(std::move(ref)),
              pin_(std::move(pin)),
              targets_(std::move(targets)) {}
        ~SourcePin();
        SourcePin(const SourcePin&) = delete;
        SourcePin& operator=(const SourcePin&) = delete;

       private:
        void Cancel();
        ObjectStore& store_;
        metadata::Namespace& ns_;
        route::ObjectRef ref_;
        ReplicaPin pin_;
        std::vector<ReplicaID> targets_;
    };
    using Pin = std::shared_ptr<SourcePin>;
    struct KeyReplicaId {
        route::ObjectRef object;
        ReplicaID id;
    };
    struct SourceRef {
        route::ObjectRef object;
        ReplicaID id;
        Clock::time_point write_started;
        SessionIdentity session;
    };
    struct KeyAllocReplica {
        route::ObjectRef object;
        std::string segment;
        uint64_t bytes;
    };
    enum class Completion { kCopy, kMove, kPromote };
    using MutationResult = tl::expected<void, ErrorCode>;
    struct ReplicaResults {
        std::vector<MutationResult> items;
        // Indexed by the input position that created the pin or destination.
        std::vector<std::pair<size_t, Pin>> pins;
        std::vector<std::pair<size_t, Replica::Descriptor>> destinations;
    };
    struct BatchWriteResult {
        std::vector<MutationResult> items;
        // External reservations and controller-owned tasks have their
        // existing owner until their caller migrates. No mutation occurred.
        std::vector<size_t> external;
    };
    struct DeleteReq {
        std::string_view key;
        bool force = false;
        route::Generation expected_gen = 0;
    };
    struct KeyReplicaStatus {
        std::string_view key;
        UUID owner;
        ReplicaType type;
        std::optional<uint64_t> checksum;
        uint64_t allocation_id = 0;
        route::Generation expected_gen = 0;
        bool operator==(const KeyReplicaStatus&) const = default;
    };
    using TenantKey = std::pair<TenantId, std::string>;
    struct BackingUpdate {
        route::ObjectRef object;
        ReplicaID replica_id;
        BackingIdentity expected;
        MemoryReplicaData replacement;
    };
    class BatchWriter {
       public:
        BatchWriter(const BatchWriter&) = delete;
        BatchWriter& operator=(const BatchWriter&) = delete;
        BatchWriter(BatchWriter&&) noexcept = default;
        // Buffer owned records. No key lock is acquired until Finish.
        void PinReplicas(std::span<const SourceRef> sources);
        void AddReplicas(std::span<const KeyAllocReplica> targets);
        void CompleteReplicas(std::span<const Pin> transfers,
                              Completion mode = Completion::kCopy);
        void AbortReplicas(std::span<const Pin> transfers);
        [[nodiscard]] ReplicaResults Finish();

       private:
        friend class Replicas;
        BatchWriter(ObjectStore& store, const TenantId& tenant)
            : store_(store), tenant_(tenant) {}
        struct Edits {
            route::Generation generation = 0;
            boost::container::small_vector<size_t, 2> indexes;
            std::optional<SourceRef> source;
            size_t source_index = 0;
            SegmentPool::NamedAllocation targets;
            Pin transfer;
            std::optional<Completion> completion;
            ErrorCode error = ErrorCode::OK;
        };
        Edits& Edit(const route::ObjectRef& object);
        void Settle(std::span<const Pin> transfers,
                    std::optional<Completion> mode);
        MutationResult Stage(metadata::Namespace& ns, Edits& edit,
                             ReplicaResults& result);
        MutationResult Complete(SourcePin& transfer, Completion mode);
        ObjectStore& store_;
        TenantId tenant_;
        std::unordered_map<std::string, Edits> edits_;
        size_t edit_count_ = 0;
        bool finished_ = false;
    };
    struct PreparedObject {
        const StandbyObjectEntry* entry;
        TenantId tenant_id;
        std::string user_key;
        std::vector<Replica> replicas;
    };

   protected:
    BatchReadResult BatchRead(const TenantId& tenant,
                              std::span<const std::string_view> keys,
                              ReadOptions options = {}) const;

    BatchPutResult BatchPut(const TenantId& tenant, const PutBatchReq& request);

    ScanPage ScanKeys(const TenantId& tenant, std::string_view prefix,
                      size_t first_stripe = 0,
                      bool readable_only = false) const;
    eviction::Report BatchEvict(const EvictBudget& budget);
    eviction::Report BatchEvict(const TenantId& tenant,
                                const eviction::ByteGoal& budget);

    BatchWriteResult BatchDelete(const TenantId& tenant,
                                 std::span<const DeleteReq> requests);

    // The returned identities follow input order. The restore caller owns
    // any storage indexes built from the published identities.
    tl::expected<void, ErrorCode> RestoreBulk(
        std::vector<PreparedObject>& objects,
        std::vector<std::pair<TenantId, route::ObjectRef>>& installed);

    BatchWriteResult FinishPrimary(const TenantId& tenant,
                                   std::span<const KeyReplicaStatus> changes,
                                   bool publish);
    explicit ObjectStore(ObjectStoreConfig config, SegmentPool* segments,
                         LocalSsdManager* local_ssd, HaJournal* journal,
                         ObjectStoreHooks hooks);

    StorageEvictionHost ForStorage(StorageEvictionHost::Hooks hooks) {
        return {namespaces_, std::move(hooks)};
    }
    // Only the composition root can wire these services.
    // Constructed once before workers start. Policies and the queue outlive
    // the object store. Only this owner holds an Evictor or a reclaimer.
    void InitializeEviction(const eviction::EvictionPolicy& policy,
                            eviction::Reclaimer& immediate,
                            eviction::Reclaimer* journaled,
                            eviction::OffloadQueue* queue,
                            eviction::OffloadingReclaimer::Options options,
                            std::vector<eviction::EvictionObserver*> observers,
                            uint32_t workers);
    // Only during startup, before the first tenant is created.
    void SetPolicy(NamespacePolicy& policy) { policy_ = &policy; }
    // The quota subsystem already implements StoreControl. Only that role
    // can visit raw routes to rebuild the quota words during offline restore.
    class QuotaControl : public StoreControl {
       protected:
        explicit QuotaControl(ObjectStore& objects) : objects_(objects) {}

       private:
        void VisitNamespaces(
            const std::function<void(const TenantId&, route::ObjectRoute&)>& fn)
            final;
        size_t ObjectCount(const TenantId& tenant) const final;
        ObjectStore& objects_;
    };
    std::vector<TenantId> ActiveTenants() const;
    std::vector<std::string> InFlightKeys(const TenantId& tenant) const;

    class Inspection {
       public:
        // Reads the object without copying its identity, which a batch read
        // would otherwise pay for once per key.
        Inspection(const ObjectStore& store, const TenantId& tenant,
                   const std::string& key)
            : ns_(store.namespaces_.Lookup(tenant)),
              guard_(ns_ ? ns_->objects.Read(key) : std::nullopt) {}
        Inspection(const Inspection&) = delete;
        Inspection& operator=(const Inspection&) = delete;

        bool Exists() const {
            return IsPublished() && guard_->metadata().IsValid();
        }

        // Holds an object, whether or not a replica is still valid.
        bool IsPublished() const { return guard_.has_value(); }

        bool InProcessing() const {
            return IsPublished() && guard_->state().is_processing;
        }

        // The held key and its tenant (only call when IsPublished() is true).
        const std::string& GetKey() const { return guard_->key(); }
        const TenantId& GetTenantId() const { return ns_->id(); }
        // Bound read-only view of the held publication (only call when
        // IsPublished()). Deleted on rvalues so a view cannot outlive a
        // temporary accessor.
        [[nodiscard]] metadata::ObjectView View() const& {
            assert(IsPublished());
            return ns_->View(*guard_);
        }
        metadata::ObjectView View() const&& = delete;

        // Revalidate a discovery snapshot with the key held until submission.
        bool Matches(const SourceRef& source) const;
        SourceRef Source(const Replica& replica) const {
            return {guard_->ref(), replica.id(), Get().put_start_time,
                    SessionIdentity(replica.getClientSession())};
        }
        // Get metadata (only call when Exists() is true)
        const ObjectMetadata& Get() const { return guard_->metadata(); }

        // The tasks in flight for the object (only call when IsPublished()
        // is true)
        const route::ObjectState& GetState() const { return guard_->state(); }

       private:
        const metadata::Namespace* ns_;
        std::optional<route::ReadGuard> guard_;
    };

    static bool HasReadableReplica(const ObjectMetadata& metadata);
    std::vector<std::string> GroupMembers(const TenantId& tenant_id,
                                          const std::string& group_id) const;
    std::vector<std::string> Keys(const TenantId& tenant_id) const;
    using ReplicaMap =
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>;
    tl::expected<ReplicaMap, ErrorCode> Match(const TenantId& tenant_id,
                                              const std::regex& pattern) const;
    bool IsSoftPinActive(
        const metadata::ObjectView& object,
        const std::chrono::system_clock::time_point& now) const;
    void CleanupExpiredSoftPins(
        const std::chrono::system_clock::time_point& now);
    struct PinCounts {
        size_t queued;
        size_t active;
    };
    PinCounts PinStats() const { return soft_pin_deadline_index_.GetStats(); }

    // The two existing eviction backends pass an already-locked key.
    void TearDownEvicted(metadata::Namespace& ns,
                         const route::WriteGuard& hold);

   private:
    class DiscardedReplicas {
       public:
        DiscardedReplicas(std::vector<Replica>&& replicas,
                          Clock::time_point deadline);
        ~DiscardedReplicas();
        uint64_t memSize() const { return mem_size_; }

        bool isExpired(Clock::time_point now) const { return ttl_ <= now; }

       private:
        std::vector<Replica> replicas_;
        Clock::time_point ttl_;
        uint64_t mem_size_;
    };

   protected:
    using DeferredBatch = std::list<DiscardedReplicas>;
    void Defer(std::vector<Replica> replicas, Clock::time_point deadline);
    void Defer(DeferredBatch replicas);
    uint64_t Reap(Clock::time_point now);
    size_t Count() const;
    struct StaleHandleCleanupPlan {
        std::vector<ReplicaID> removed_ids;
        bool would_invalidate{false};
    };
    static bool IsStale(const Replica& replica);
    // One publication and one key lock. Neither the guard nor a mutable
    // record is returned to the caller. A transaction ends before the
    // client transfers data. A retry opens a new one and checks the writer.
    class Write {
       public:
        enum class Open { Existing, Create };
        enum class Finish { Commit, Abort };
        enum class Detach { Now, AfterDurability };
        enum class WriteStatus { Pending, AlreadyCommitted };
        Write(ObjectStore& store, const TenantId& tenant,
              const std::string& key, Open mode = Open::Existing)
            : store_(store),
              ns_(mode == Open::Create ? &store.namespaces_.GetOrCreate(tenant)
                                       : store.namespaces_.Lookup(tenant)),
              guard_(Hold(ns_, key, mode)) {}
        Write(ObjectStore& store, const TenantId& tenant,
              const route::ObjectRef& ref)
            : store_(store),
              ns_(store.namespaces_.Lookup(tenant)),
              guard_(ns_ ? ns_->objects.Write(ref) : std::nullopt) {}
        ~Write() {
            if (retiring_) Erase();
        }
        Write(const Write&) = delete;
        Write& operator=(const Write&) = delete;

        bool Exists() const {
            return IsPublished() && guard_->metadata().IsValid();
        }

        // Holds an object, whether or not a replica is still valid.
        bool IsPublished() const {
            return guard_.has_value() && guard_->has_object();
        }

        bool InProcessing() const {
            return IsPublished() && guard_->state().is_processing;
        }

        bool HasReplicationTask() const {
            return IsPublished() && guard_->state().replication_task();
        }

        // The held key and its tenant; only while a key is held.
        const std::string& GetKey() const { return guard_->key(); }
        const TenantId& GetTenantId() const { return ns_->id(); }
        // The current publication, valid while the key is held.
        route::ObjectRef GetRef() const { return guard_->ref(); }
        // Bound read-only view of the held publication (only call when
        // IsPublished()). Deleted on rvalues so a view cannot outlive a
        // temporary accessor.
        [[nodiscard]] metadata::ObjectView View() const& {
            assert(IsPublished());
            return ns_->View(*guard_);
        }
        metadata::ObjectView View() const&& = delete;

        // The namespace policy's say on the held key taking `bytes` more
        // memory, asked before it is allocated; zero bytes asks only whether
        // the namespace admits writes. Only while a key is held. A caller that
        // fails after growing needs no rollback: releasing the key settles the
        // account to what the object holds then, which gives the growth back.
        [[nodiscard]] tl::expected<void, ErrorCode> Grow(uint64_t bytes) const {
            return ns_->Grow(*guard_, bytes);
        }

        // Tells the namespace policy the held object is about to be replaced
        // under this same lock (see NamespacePolicy::OnReplace).
        void BeforeReplace() const { ns_->BeforeReplace(*guard_); }

        auto BeginWrite(const UUID& client_id, uint64_t value_length,
                        const ReplicateConfig& config,
                        const std::string& group_id,
                        const std::string& residency_affinity_id,
                        const std::chrono::system_clock::time_point& now,
                        const ResolvedSoftPinRequest& soft_pin_request,
                        std::vector<Replica>&& replicas,
                        std::optional<std::chrono::system_clock::time_point>
                            committed_soft_pin_timeout = std::nullopt)
            -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode>;

        // A joined producer gets its range now. An empty result asks the
        // caller to place the first producer's replicas under this same guard.
        tl::expected<std::optional<PiecePutStartResponse>, ErrorCode> JoinPiece(
            const UUID& writer, const PiecePutStartItem& item,
            const PieceWriteSpec& spec, ViewVersionId view,
            Clock::time_point now);
        tl::expected<PiecePutStartResponse, ErrorCode> BeginPiece(
            const UUID& writer, const PiecePutStartItem& item,
            const ReplicateConfig& config, PieceWriteSpec spec,
            ViewVersionId view, Clock::time_point now,
            std::vector<Replica> replicas);
        // Only the last committed span publishes the object.
        tl::expected<bool, ErrorCode> FinishPiece(
            const UUID& writer, const PiecePutFinishRequest& request,
            Clock::time_point now);
        bool HasPieceWrite() const { return Piece() != nullptr; }
        bool AbortInvalidPiece();
        void AbortPiece(std::optional<ErrorCode> reason, Clock::time_point now);
        bool WriteExpired(Clock::time_point now) const;
        bool ReapPiece(Clock::time_point now);

        // Placement has confirmed that the existing allocation can be reused.
        tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
        BeginOverwrite(const UUID& writer, const ReplicateConfig& config,
                       Clock::time_point now,
                       const ResolvedSoftPinRequest& soft_pin_request);

        // Check and finish use the same key guard. A repeated commit is a no-op
        // only when all matching replicas have already been published.
        tl::expected<WriteStatus, ErrorCode> CheckWrite(
            const UUID& writer, ReplicaType type, uint64_t allocation_id,
            Finish action, std::optional<ReplicaID> reservation = std::nullopt);
        tl::expected<bool, ErrorCode> CommitWrite(
            std::optional<uint64_t> checksum);

        // The caller holds the retained session and the local disk mount
        // gate. Only a rescan may reconstruct an absent key.
        tl::expected<bool, ErrorCode> RegisterLocalDisk(
            Replica& landed, bool allow_create = false);

        // The write owns the detached replicas through unlock. Views are
        // valid only until the next mutation or the end of this write.
        bool IsAbortTarget(const Replica& replica) const;
        tl::expected<std::span<const Replica>, ErrorCode> AbortWrite(
            Detach when) &;
        tl::expected<void, ErrorCode> RecordPublication(
            const std::vector<Replica::Descriptor>& post,
            HaJournal::Reservation* reserved = nullptr) const;
        // Keep this value outside the key guard. Failed or unused targets
        // release their buffers when the caller leaves the allocation scope.
        struct Reservation {
            SourceRef source;
            SegmentPool::NamedAllocation targets;
            // An existing destination can disappear during allocation.
            boost::container::small_vector<ReplicaID, 1> reused;
        };
        tl::expected<Reservation, ErrorCode> PlanReplicas(
            const std::string& source, std::span<const std::string> targets,
            bool move);
        tl::expected<CopyStartResponse, ErrorCode> StageReplication(
            Reservation& plan, const UUID& client, ReplicationTask::Type type,
            const UUID& lease, uint64_t epoch);
        // A rejected commit leaves the task intact. A terminal result can
        // still report lost targets after publishing the survivors.
        struct Settlement {
            std::span<const Replica> removed;
            bool incomplete;
        };
        tl::expected<Settlement, ErrorCode> SettleReplication(
            Finish action, HaJournal::DurableCallback on_durable) &;
        MutationResult PublishReplicas(std::span<const ReplicaID> targets);
        StaleHandleCleanupPlan PlanCleanup(
            const std::function<bool(const Replica&)>& is_stale =
                IsStale) const;
        tl::expected<void, ErrorCode> UpdatePin(
            const ResolvedSoftPinRequest& request,
            Clock::time_point now = Clock::now());
        tl::expected<void, ErrorCode> CheckDrop(bool force,
                                                Clock::time_point now) const;
        // Schedule a standalone removal. The caller may settle controller
        // state before this transaction closes.
        tl::expected<void, ErrorCode> Drop(bool force, Clock::time_point now);
        // Like AbortWrite, the view borrows from this write until its next
        // mutation. The last replica retires the key on scope exit.
        [[nodiscard]] std::span<const Replica> Drop(
            const std::vector<ReplicaID>& removed) &;
        bool MatchesProcessingWrite(Clock::time_point start) const {
            return InProcessing() && guard_->metadata().put_start_time == start;
        }

       protected:
        // Only bucket eviction takes additional keys, always by try-lock.
        Write(ObjectStore& store, const TenantId& tenant,
              const std::string& key, std::try_to_lock_t, bool& busy)
            : store_(store), ns_(store.namespaces_.Lookup(tenant)) {
            busy = false;
            if (ns_) {
                auto held = ns_->objects.TryWrite(key, &busy);
                if (held) guard_.emplace(std::move(*held));
            }
        }
        std::vector<Replica> Preempt();
        // The storage owner settles DFS and local disk before deferral.
        [[nodiscard]] std::vector<Replica> ReapWrite(
            Clock::time_point deadline);
        void Erase(bool replacing = false);
        std::span<const Replica> DetachReplicas(
            const std::function<bool(const Replica&)>& matches);
        bool Retiring() const { return retiring_; }
        // The remaining controller transactions are scoped to this key.
        // They may not take another route lock, publish a guard or cache it.
        ObjectMetadata& Get() { return guard_->metadata(); }
        route::ObjectState& GetState() { return guard_->state(); }
        void AddCompletedDisk(Replica&& replica);
        void PrepareLocalDisk(const UUID& writer, size_t size,
                              ObjectDataType type = ObjectDataType::UNKNOWN,
                              const std::string& group = {},
                              const std::string& affinity = {},
                              std::optional<uint64_t> checksum = std::nullopt);
        void EraseFromProcessing() {
            if (IsPublished()) {
                GetState().is_processing = false;
                GetState().ClearPieceWrite();
            }
        }

       private:
        friend class ObjectStore;
        friend class BatchWriter;
        friend class LocalDisk;
        // Hand ownership to the caller's existing task or batch handle.
        // The catalog keeps no second copy of the pin or the target list.
        struct Installation {
            ReplicaPin pin;
            Replica::Descriptor source;
            std::vector<ReplicaID> ids;
            std::vector<Replica::Descriptor> descriptors;
        };
        tl::expected<Installation, ErrorCode> InstallReplicas(
            const SourceRef& source, SegmentPool::NamedAllocation& targets,
            std::span<const ReplicaID> reused = {}, bool move = false);
        MutationResult CommitMove(const Replica& source,
                                  std::span<const ReplicaID> targets,
                                  std::optional<ReplicaID> existing = {},
                                  HaJournal::DurableCallback on_durable = {});
        std::span<const Replica> CancelReplicas(
            std::span<const ReplicaID> targets) &;

        JournalImage ReplicaImage(std::span<const ReplicaID> targets,
                                  std::optional<ReplicaID> retiring = {}) const;
        bool NeedsController() const;
        route::Generation Generation() const { return guard_->generation(); }
        Write(ObjectStore& store, metadata::Namespace* ns, std::string_view key,
              Open mode)
            : store_(store), ns_(ns), guard_(Hold(ns, key, mode)) {}
        ObjectStore& store_;
        metadata::Namespace* ns_;
        // Destroy after the key is unlocked. This is local to an object
        // mutation. The generic route and the eviction scan need no queue.
        boost::container::small_vector<Replica, 1> retired_;
        bool retiring_ = false;

        std::optional<route::WriteGuard> guard_;

        std::span<const Replica> Retire(std::vector<Replica> detached);
        std::span<const Replica> SettleDetached(
            const std::function<bool(const Replica&)>& matches);
        static std::optional<route::WriteGuard> Hold(metadata::Namespace* ns,
                                                     std::string_view key,
                                                     Open mode) {
            if (!ns) return std::nullopt;
            if (mode == Open::Create) return ns->objects.WriteKey(key);
            return ns->objects.Write(key);
        }

        PieceWriteState* Piece() const {
            return IsPublished() ? guard_->state().piece_write() : nullptr;
        }
        tl::expected<PiecePutStartResponse, ErrorCode> SlicePiece(
            const PiecePutStartItem& item, ViewVersionId view);
        void FinishPublication(bool commit_pin);
        void FencePiece(ErrorCode reason, Clock::time_point now);

        struct Target {
            ReplicaType type;
            Finish action;
            std::optional<ReplicaID> reservation;
        };
        std::optional<Target> checked_;
    };

    using RepairKeys = std::vector<std::pair<TenantId, std::string>>;
    // Restore is offline. Finish the whole repair batch before activation.
    tl::expected<void, ErrorCode> Repair(const RepairKeys& removed,
                                         const RepairKeys& canonical,
                                         uint64_t timeout_ms) const;

    struct KvMediaMasks {
        // COMPLETE replicas whose handles are still valid (eligible to be
        // announced as `stored`).
        uint8_t live{0};
        // COMPLETE and pending REMOVED replicas still resident in `metadata`.
        // Keep already-announced tiers until cleanup or durable finalization
        // erases their records; REMOVED replicas cannot announce new tiers.
        uint8_t retained{0};
    };

    static KvMediaMasks KvMediaMasksForMetadata(const ObjectMetadata& metadata);
    struct JournalImage {
        OpType type;
        std::string payload;

        tl::expected<uint64_t, ErrorCode> Append(
            HaJournal& journal, const TenantId& tenant, const std::string& key,
            HaJournal::DurableCallback on_durable = nullptr,
            HaJournal::Reservation* reserved = nullptr) &&;
    };

    tl::expected<size_t, ErrorCode> PersistRemoval(
        Write& write, const std::function<bool(const Replica&)>& matches,
        JournalImage&& image, HaJournal::DurableCallback on_durable = {});

    // A selection is local to the caller's key guard. Only the immutable
    // replica IDs leave that scope, in the journal's durable callback.
    class PendingDrop {
       public:
        PendingDrop(ObjectMetadata& metadata,
                    const std::function<bool(const Replica&)>& matches);
        PendingDrop(const PendingDrop&) = delete;
        PendingDrop& operator=(const PendingDrop&) = delete;
        std::vector<ReplicaID> Ids() const;
        tl::expected<size_t, ErrorCode> Commit(
            HaJournal& journal, const TenantId& tenant, const std::string& key,
            JournalImage&& image, HaJournal::DurableCallback on_durable) &&;

       private:
        boost::container::small_vector<Replica*, 2> targets_;
    };
    static JournalImage DescribeCleanup(
        const ObjectMetadata& metadata, bool empty,
        const std::unordered_set<ReplicaID>& removed);
    // Describe the post-removal object without changing its visibility.
    static JournalImage DescribeRemoval(
        const ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& remove);
    static std::string SerializeMetadataForOpLog(
        const ObjectMetadata& metadata);
    static std::string SerializeMetadataForOpLogFromReplicaDescriptors(
        const ObjectMetadata& metadata,
        const std::vector<Replica::Descriptor>& replicas,
        const std::optional<uint64_t>* checksum = nullptr);

    static std::vector<Replica> TakePendingReplicas(
        ObjectMetadata& metadata, std::span<const ReplicaID> targets);
    static void SyncCacheTotalAccounting(ObjectMetadata& metadata);
    static std::vector<Replica> PopReplicasWithCacheTotalAccounting(
        ObjectMetadata& metadata,
        const std::function<bool(const Replica&)>& pred_fn);
    static std::vector<Replica> PopReplicasWithCacheTotalAccounting(
        ObjectMetadata& metadata);
    struct RemovalCandidates {
        std::vector<route::ObjectRef> objects;
        bool skipped = false;
    };
    RemovalCandidates FindRemovable(
        const TenantId& tenant, bool force, Clock::time_point now,
        const std::function<bool(const std::string&)>& matches) const;
    std::vector<route::ObjectRef> FindStale(const TenantId& tenant,
                                            const StaleSelection& stale) const;
    // An offline owner invalidates every incomplete round targeting it.
    // Ordinary writes must still settle through their own completion path.
    bool AbortPiecesAndCheckPending(const ClientSessionSharedPtr& session);
    std::optional<ErrorCode> AbortedPiece(const TenantId& tenant,
                                          const WriteToken& token,
                                          Clock::time_point now) {
        return aborted_piece_writes_.Find(tenant.value(), token.key,
                                          token.target.write_id, now);
    }

    struct NoFCandidate {
        route::ObjectRef object;
        bool deferred;
    };
    struct NoFScan {
        size_t count = 0;
        std::vector<NoFCandidate> candidates;
    };
    static bool UnusedNoF(const Replica& replica);
    KVCacheEvictControl KindControl(const ObjectMetadata& meta) const {
        return meta.data_type == ObjectDataType::KVCACHE
                   ? kind_policy_.ControlFor(meta.kv_cache_kind)
                   : KVCacheEvictControl::NORMAL;
    }
    tl::expected<size_t, ErrorCode> DropSelected(
        Write& write, const std::function<bool(const Replica&)>& selected);
    bool CanDropNoF(const metadata::ObjectView& object,
                    Clock::time_point now) const;

   private:
    static tl::expected<void, ErrorCode> CheckRemovable(
        const ObjectMetadata& metadata, const route::ObjectState& state,
        bool force, std::chrono::system_clock::time_point now);

    static std::vector<Replica::Descriptor> GetReadableReplicaDescriptors(
        const ObjectMetadata& metadata);

    void RetireUnfinishedPiece(const route::WriteGuard& hold);
    void TearDown(const TenantId& tenant, const route::WriteGuard& hold);
    class SoftPinDeadlineIndex {
       public:
        using TimePoint = std::chrono::system_clock::time_point;

        struct Entry {
            TimePoint deadline;
            std::string scoped_key;
        };

        struct Due {
            Entry entry;
            route::Generation generation;
        };
        void Upsert(std::string scoped_key, const TimePoint& deadline,
                    route::Generation generation);
        void Remove(const std::string& scoped_key);
        void RemoveIfMatches(const std::string& scoped_key,
                             const TimePoint& deadline);
        std::vector<Due> PopExpired(const TimePoint& now);
        PinCounts GetStats() const {
            std::lock_guard lock(mutex_);
            return {heap_.size(), registrations_.size()};
        }

       private:
        struct Registration {
            TimePoint deadline;
            route::Generation generation;
        };

        struct EarlierDeadline {
            bool operator()(const Entry& lhs, const Entry& rhs) const {
                return lhs.deadline > rhs.deadline;
            }
        };

        static constexpr size_t kMinCompactionThreshold = 4096;
        static constexpr size_t kCompactionRatio = 2;

        void MaybeCompactLocked() REQUIRES(mutex_);

        mutable std::mutex mutex_;
        std::priority_queue<Entry, std::vector<Entry>, EarlierDeadline> heap_
            GUARDED_BY(mutex_);
        std::unordered_map<std::string, Registration> registrations_
            GUARDED_BY(mutex_);
    };

    struct Removal {
        route::Generation generation;
        std::vector<ReplicaID> ids;
    };
    void FinalizeRemoval(const OpLogEntry& entry, const Removal& removal);
    SegmentPool* const segments_;
    LocalSsdManager* const local_ssd_;
    const KVCacheKindPolicy kind_policy_;
    HaJournal* const journal_;
    const ObjectStoreHooks hooks_;
    const bool allow_evict_soft_pinned_;
    const bool enable_ha_;
    NamespacePolicy* policy_{nullptr};
    metadata::NamespaceTable namespaces_;
    // Destroy the worker pool before either its reclaimer or namespaces.
    std::optional<eviction::OffloadingReclaimer> offloading_;
    std::optional<eviction::Evictor> eviction_;
    const std::chrono::milliseconds ttl_;
    const std::chrono::seconds discard_timeout_;
    const std::chrono::seconds release_timeout_;
    AbortedPieceWriteFence aborted_piece_writes_;
    mutable SoftPinDeadlineIndex soft_pin_deadline_index_;

    void ApplySoftPinEvaluation(const metadata::ObjectView& object,
                                const ObjectMetadata::SoftPinEvaluation& result,
                                route::Generation generation = 0) const;
    static void ApplySoftPinMetricDelta(int metric_delta);
    std::mutex discarded_replicas_mutex_;
    DeferredBatch discarded_replicas_ GUARDED_BY(discarded_replicas_mutex_);
};

}  // namespace mooncake
