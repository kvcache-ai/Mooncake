#pragma once

#include <atomic>
#include <boost/functional/hash.hpp>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "client_liveness.h"
#include "mutex.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

class Replica;

// How an offload is queued (LocalSsdManager::EnqueueOffload).
struct OffloadEnqueueOptions {
    // Pending entries a client's mailbox may hold (offloading_queue_limit).
    size_t pending_limit = 0;
    // Keep the entry once a heartbeat takes it (in flight) until its copy
    // ends: CompleteOffload, DetachOffloadSource, UnregisterClient or
    // ReapExpiredOffloads. A tracked entry gets a token, which the store
    // reports its copy with. Untracked entries (write-through, plain
    // offload-on-evict) are forgotten once taken, as they always were.
    bool track = false;
    // Tracked only. Above 0, the entry counts toward its clients' offload
    // state (GetOffloadStates) and is refused with KEYS_ULTRA_LIMIT while
    // any of them already has this many counted entries, pending or in
    // flight. 0: tracked but not counted (a managed weight move).
    size_t max_inflight = 0;
    // Counted only: refused with KEYS_ULTRA_LIMIT while any of the clients
    // has counted entries and has ended none (nor received its first) for
    // this long. 0: no stall gate.
    std::chrono::milliseconds stall_window{0};
    // Tracked only: when ReapExpiredOffloads ends the entry.
    std::chrono::system_clock::time_point expires_at{};
};

class LocalSsdTaskMailbox {
   public:
    // @p ordered_offloads: SetOffloadingAndTakePending returns offload tasks
    // in enqueue order (master flag offload_ordered_buckets) instead of the
    // map's iteration order.
    explicit LocalSsdTaskMailbox(bool enable_offloading,
                                 bool ordered_offloads = false);

    // Queues an untracked offload.
    ErrorCode EnqueueOffload(OffloadTaskItem task, size_t limit);
    // Hands the pending offloads to the store. Tracked ones stay, in flight;
    // with `enabled` false they end instead, as no copy will follow.
    std::vector<OffloadTaskItem> SetOffloadingAndTakePending(bool enabled);
    // Drops a pending offload.
    bool RemoveOffload(const TenantId& tenant_id, std::string_view key);

    ErrorCode EnqueuePromotion(PromotionTaskItem task);
    std::vector<PromotionTaskItem> TakePromotions(size_t max_items);
    bool RemovePromotion(const TenantId& tenant_id, std::string_view key);
    // Re-mark a queued promotion as most-recently-touched. No-op (returns
    // false) when the key is not queued, e.g. already taken by a heartbeat.
    bool TouchPromotion(const TenantId& tenant_id, std::string_view key);

    void RequestRemoveAll();
    bool ConsumeRemoveAll();

   private:
    using SteadyClock = std::chrono::steady_clock;
    using DetachedSource = std::shared_ptr<std::vector<Replica>>;

    struct PendingOffload {
        OffloadTaskItem task;
        bool tracked = false;
        bool counted = false;
        std::chrono::system_clock::time_point expires_at{};
        // Enqueue order (offload_seq_), for ordered_offloads_.
        uint64_t seq = 0;
    };
    // Tracked only.
    struct InFlightOffload {
        OffloadTaskItem task;
        bool counted = false;
        std::chrono::system_clock::time_point expires_at{};
        // The copy's source, once its object went while the store may still
        // read it; released as the copy ends.
        DetachedSource detached_source;
    };
    using PendingMap = std::unordered_map<std::string, PendingOffload>;
    using InFlightMap = std::unordered_map<std::string, InFlightOffload>;
    // Counted offloads, pending and in flight.
    struct Counts {
        size_t pending_objects = 0;
        size_t inflight_objects = 0;
        uint64_t pending_bytes = 0;
        uint64_t inflight_bytes = 0;

        size_t objects() const { return pending_objects + inflight_objects; }
    };

    // Whether an offload of `index` may be queued here now.
    ErrorCode CheckOffloadLocked(const std::string& index,
                                 const OffloadEnqueueOptions& options,
                                 SteadyClock::time_point now) const
        REQUIRES(mutex_);
    void InsertOffloadLocked(std::string index, OffloadTaskItem task,
                             const OffloadEnqueueOptions& options,
                             SteadyClock::time_point now) REQUIRES(mutex_);
    // Counts (`add`) or uncounts a counted offload of `task`.
    void CountLocked(const OffloadTaskItem& task, bool inflight, bool add)
        REQUIRES(mutex_);
    void ErasePendingLocked(PendingMap::iterator it) REQUIRES(mutex_);
    // Returns the detached source the entry held, for the caller to release
    // once the mutex is let go.
    DetachedSource EraseInFlightLocked(InFlightMap::iterator it)
        REQUIRES(mutex_);

    mutable Mutex mutex_;
    bool enable_offloading_ GUARDED_BY(mutex_);
    PendingMap pending_offloads_ GUARDED_BY(mutex_);
    InFlightMap inflight_offloads_ GUARDED_BY(mutex_);
    Counts counted_ GUARDED_BY(mutex_);
    std::unordered_map<std::string, Counts> counted_by_tenant_
        GUARDED_BY(mutex_);
    // In-flight entries holding a detached source.
    size_t detached_sources_ GUARDED_BY(mutex_){0};
    // When the store last reported a counted copy, or the first counted
    // offload came while none was queued.
    SteadyClock::time_point last_progress_ GUARDED_BY(mutex_){};
    // offload_ordered_buckets: deliver offload tasks in enqueue order, so
    // that keys put together stay adjacent and the store packs them into the
    // same bucket. Every accepted enqueue takes the next offload_seq_, and the
    // take sorts by it. A key removed before the take is gone; one removed and
    // enqueued again is a new enqueue and goes after the others.
    const bool ordered_offloads_;
    uint64_t offload_seq_ GUARDED_BY(mutex_){0};
    // Dedup map + recency order. seq is monotone; enqueue, a duplicate
    // enqueue, and TouchPromotion all re-mark the entry with a fresh seq, so
    // TakePromotions can deliver the most-recently-touched key first instead
    // of an arbitrary (hash-order) one.
    struct PromotionEntry {
        PromotionTaskItem task;
        uint64_t seq;
    };
    std::unordered_map<std::string, PromotionEntry> pending_promotions_
        GUARDED_BY(mutex_);
    uint64_t promotion_seq_ GUARDED_BY(mutex_){0};
    bool pending_remove_all_ GUARDED_BY(mutex_){false};

    friend class LocalSsdManager;
};

// The registry of LocalSSD clients and their task mailboxes.
//
// An offload is untracked (forgotten once a heartbeat takes it) or tracked:
// pending until a heartbeat takes it, then in flight until its copy ends
// (reported, cancelled, its client unregistered, or expired). For tracked
// offloads the manager is the one record of what each client has queued and
// in flight; it knows nothing of objects or eviction policy.
class LocalSsdManager {
   public:
    using OffloadEnqueueOptions = mooncake::OffloadEnqueueOptions;
    // Source replicas of a copy whose object went, shared by the clients
    // still copying it. The manager only holds references: whoever drops the
    // last one frees the replicas, never under a mailbox lock.
    using DetachedSource = std::shared_ptr<std::vector<Replica>>;

    struct CapacityChange {
        int64_t previous_bytes;
        int64_t current_bytes;
    };

    struct Usage {
        int64_t total_capacity_bytes;
        int64_t used_bytes;
    };

    // A tracked offload that ended without its copy being reported.
    struct EndedOffload {
        UUID client_id;
        TenantId tenant_id;
        std::string key;
        uint64_t token = 0;
    };

    struct UnregisteredClient {
        int64_t reported_capacity = 0;
        // The client's tracked offloads, pending or in flight.
        std::vector<EndedOffload> ended_offloads;
    };

    // One client's counted offloads (OffloadEnqueueOptions::max_inflight),
    // in all or of one tenant.
    struct ClientOffloadState {
        UUID client_id;
        // Whether its store last said it accepts offloads.
        bool offloading_enabled = false;
        size_t pending_objects = 0;
        size_t inflight_objects = 0;
        uint64_t pending_bytes = 0;
        uint64_t inflight_bytes = 0;
        // In-flight copies holding the source of an object that went (any
        // tenant).
        size_t detached_sources = 0;
        // When its store last reported a counted copy, or its first counted
        // offload came while it had none. Meaningful only while it has some.
        std::chrono::steady_clock::time_point last_progress;

        size_t objects() const { return pending_objects + inflight_objects; }
        uint64_t bytes() const { return pending_bytes + inflight_bytes; }
    };

    // What a DetachOffloadSource did.
    struct Detached {
        // In-flight copies that hold the source now.
        size_t held_by = 0;
        // Pending copies dropped.
        size_t dropped = 0;
    };

    // @p ordered_offloads: every client's mailbox delivers offload tasks in
    // enqueue order (see LocalSsdTaskMailbox).
    explicit LocalSsdManager(bool ordered_offloads = false);

    bool ordered_offloads() const { return ordered_offloads_; }

    ErrorCode RegisterClient(const UUID& client_id, bool enable_offloading,
                             ClientSessionSharedPtr session = nullptr);
    // The client's offloads end with it; a detached source only they held is
    // released once its mailbox is let go.
    std::optional<UnregisteredClient> UnregisterClient(const UUID& client_id);
    LocalDiskRegistrationPtr GetRegistration(const UUID& client_id) const;

    // UUIDs of all registered LocalSSD clients. Used to rebuild client
    // liveness records after an HA snapshot restore.
    std::vector<UUID> GetClientIds() const;

    tl::expected<CapacityChange, ErrorCode> ReportCapacity(
        const UUID& client_id, int64_t bytes);

    std::optional<Usage> GetUsage(const UUID& client_id) const;
    bool TryReserveBytes(const UUID& client_id, uint64_t bytes);
    bool AdjustUsedBytes(const UUID& client_id, int64_t delta);

    // Queues `task` to each of `client_ids`, all or none: every client must
    // be registered (else SEGMENT_NOT_FOUND), accept offloads
    // (UNABLE_OFFLOADING), have room (KEYS_ULTRA_LIMIT) and have nothing of
    // the key queued or in flight (OBJECT_ALREADY_EXISTS). Returns a tracked
    // offload's token (also set on the queued items), or 0.
    tl::expected<uint64_t, ErrorCode> EnqueueOffload(
        std::span<const UUID> client_ids, OffloadTaskItem task,
        const OffloadEnqueueOptions& options);
    // Hands over the client's pending offloads; the tracked ones go in
    // flight, or, with `enabled` false, end.
    tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
    SetOffloadingAndTakePending(const UUID& client_id, bool enabled);
    bool RemoveOffload(const UUID& client_id, const TenantId& tenant_id,
                       std::string_view key);
    size_t RemoveOffloadFromAll(const TenantId& tenant_id,
                                std::string_view key);
    // Drops the key's pending offload from every one of `client_ids` if each
    // still has it pending; otherwise drops nothing and returns false.
    bool CancelOffloadsIfAllPending(const std::vector<UUID>& client_ids,
                                    const TenantId& tenant_id,
                                    std::string_view key);
    // The client reported its copy of the key, landed or failed: ends its
    // tracked offload with `token`, or with any token for 0 (an older store
    // or a rescan reports none). True when one ended.
    bool CompleteOffload(const UUID& client_id, const TenantId& tenant_id,
                         std::string_view key, uint64_t token);
    // The key's object went while its copy `token` was queued to
    // `client_ids`: each of them still copying it holds `source` until its
    // copy ends, at the latest at `expires_at`, and a copy still pending is
    // dropped. With no holder, the caller's reference is the last.
    Detached DetachOffloadSource(
        std::span<const UUID> client_ids, const TenantId& tenant_id,
        std::string_view key, uint64_t token, DetachedSource source,
        std::chrono::system_clock::time_point expires_at);
    // Ends the tracked offloads, pending or in flight, due by `now`.
    std::vector<EndedOffload> ReapExpiredOffloads(
        std::chrono::system_clock::time_point now);
    // Every registered client's counted offloads, in all or of `tenant_id`.
    std::vector<ClientOffloadState> GetOffloadStates(
        const TenantId* tenant_id = nullptr) const;

    ErrorCode EnqueuePromotion(const UUID& client_id, PromotionTaskItem task);
    tl::expected<std::vector<PromotionTaskItem>, ErrorCode> TakePromotions(
        const UUID& client_id, size_t max_items);
    bool RemovePromotion(const UUID& client_id, const TenantId& tenant_id,
                         std::string_view key);
    bool TouchPromotion(const UUID& client_id, const TenantId& tenant_id,
                        std::string_view key);

    void RequestRemoveAll();
    void RequestRemoveAll(const std::vector<UUID>& clients);
    tl::expected<bool, ErrorCode> ConsumeRemoveAll(const UUID& client_id);

    void Clear();

   private:
    struct ClientRecord {
        ClientRecord(bool enable_offloading, bool ordered_offloads,
                     ClientSessionSharedPtr session)
            : registration(
                  std::make_shared<LocalDiskRegistration>(std::move(session))),
              mailbox(enable_offloading, ordered_offloads) {}

        // Unregistration removes the record from clients_ first, then takes
        // this lock exclusively to wait for operations that already found it.
        mutable std::shared_mutex lifecycle_mutex;
        mutable Mutex stats_mutex;
        int64_t total_capacity_bytes GUARDED_BY(stats_mutex){0};
        const std::shared_ptr<LocalDiskRegistration> registration;
        LocalSsdTaskMailbox mailbox;
    };

    struct ClientAccess {
        ClientAccess(UUID id, std::shared_ptr<ClientRecord> client)
            : client_id(id),
              record(std::move(client)),
              lifecycle_lock(record->lifecycle_mutex) {}
        ClientAccess(ClientAccess&&) noexcept = default;
        ClientAccess& operator=(ClientAccess&&) noexcept = default;
        ClientAccess(const ClientAccess&) = delete;
        ClientAccess& operator=(const ClientAccess&) = delete;

        UUID client_id;
        std::shared_ptr<ClientRecord> record;
        std::shared_lock<std::shared_mutex> lifecycle_lock;
    };

    // Several clients, each mailbox locked, in client order.
    struct LockedMailboxes {
        std::vector<ClientAccess> clients;
        std::vector<std::unique_lock<Mutex>> locks;
    };

    using ClientMap = std::unordered_map<UUID, std::shared_ptr<ClientRecord>,
                                         boost::hash<UUID>>;

    std::optional<ClientAccess> FindClient(const UUID& client_id) const;
    std::vector<ClientAccess> SnapshotClients() const;
    // Each of `client_ids` once, its mailbox locked: all are held before any
    // entry is read, so a heartbeat drains a mailbox either before or after
    // the caller's whole operation. A client not registered is skipped, or,
    // with `require_all`, makes it nullopt.
    std::optional<LockedMailboxes> LockMailboxes(
        std::span<const UUID> client_ids, bool require_all) const;
    static void WaitForOperations(const ClientMap& clients);

    const bool ordered_offloads_;
    mutable std::shared_mutex mutex_;
    ClientMap clients_;
    // The next tracked offload's token, never 0. Seeded at random, so a copy
    // queued before a master restart is not taken for one queued after it.
    std::atomic<uint64_t> next_token_;
};

}  // namespace mooncake
