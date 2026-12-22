#pragma once

#include <array>
#include <atomic>
#include <boost/container/small_vector.hpp>
#include <boost/functional/hash.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <ylt/util/tl/expected.hpp>

#include "config/offload_config.h"
#include "eviction/offloading_reclaimer.h"
#include "mutex.h"
#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

// How an offload is queued (OffloadManager::Start).
struct OffloadEnqueueOptions {
    // Pending entries a client's queue may hold (offloading_queue_limit).
    size_t pending_limit = 0;
    // Keep the entry in flight once a heartbeat takes it until its copy ends:
    // CompleteCopy, DetachOrCancel, UnregisterClient, or ReapExpired. A tracked
    // entry gets a non-zero token. Untracked entries (write-through, sync
    // offload-on-evict) leave the pending queue on delivery while remaining in
    // ObjectShard until ACK/NACK or expiry.
    bool track = false;
    // Tracked only. Above 0, the entry counts toward its clients' offload
    // state (GetOffloadStates) and is refused with KEYS_ULTRA_LIMIT while
    // any of them already has this many counted entries, pending or in flight.
    // 0: tracked but not counted (a managed weight move).
    size_t max_inflight = 0;
    // Counted only: refused with KEYS_ULTRA_LIMIT while any of the clients
    // has counted entries and has ended none (nor received its first) for
    // this long. 0: no stall gate.
    std::chrono::milliseconds stall_window{0};
    // When ReapExpired ends the entry. If default, OffloadManager uses
    // now + task_timeout_.
    std::chrono::system_clock::time_point expires_at{};
};

// Self-contained downward MEMORY -> LOCAL_DISK offload manager (Layer 2a).
//
// Single-hash-table architecture:
//  1. Object Index (sole hash table): 256 cache-line-aligned ObjectShards
//     keyed by zero-allocation transparent (TenantId, key) owning canonical
//     OffloadTask handles, detached in-flight tasks, and async retry backoffs.
//  2. Per-Client Queues: client-level atomic quota/state fast-path counters
//     plus 16 append-only pending vectors (weak_ptr<OffloadTask>). Heartbeats
//     swap pending vectors in O(1) and coordinate state transitions lock-free
//     via per-task/per-mirror atomics — zero client hash tables, zero client
//     locks on CompleteCopy / TryCancelPending / DetachOrCancel / ReapExpired.
//
// Concurrency & lock hierarchy (Tier 5 leaf locks only):
//  - Never acquires KeySlot, LocalSsdMountLock, SegmentPool, or MasterService
//    locks while holding any internal mutex.
//  - Internal strict monotonic lock order:
//        ObjectShard::mutex -> ClientRecord::lifecycle_mutex (shared)
//                           -> PendingStripe::mutex (sorted by client_id)
//                           -> ClientQueue::tenant_counts_mutex (leaf)
//  - ReplicaPin, DetachedSource, and user callbacks are always invoked/dropped
//    outside all internal locks.
class OffloadManager final : public eviction::OffloadQueue {
   public:
    using Clock = std::chrono::system_clock;
    using SteadyClock = std::chrono::steady_clock;
    using OwnerResolver = std::function<std::optional<UUID>(std::string_view)>;
    using DetachedSource = std::shared_ptr<const void>;

    // One client's counted offloads (OffloadEnqueueOptions::max_inflight),
    // across all tenants or for one tenant.
    struct ClientOffloadState {
        UUID client_id;
        bool offloading_enabled = false;
        size_t pending_objects = 0;
        size_t inflight_objects = 0;
        uint64_t pending_bytes = 0;
        uint64_t inflight_bytes = 0;
        size_t detached_sources = 0;
        SteadyClock::time_point last_progress{};

        size_t objects() const { return pending_objects + inflight_objects; }
        uint64_t bytes() const { return pending_bytes + inflight_bytes; }
    };

    // Async eviction configuration used when OffloadManager serves
    // eviction::OffloadQueue::Push / AllFull.
    struct EvictOffloadConfig {
        bool async_enabled = false;
        size_t owner_room = 0;
        std::chrono::milliseconds stall_window{30'000};
    };

    struct StartOptions {
        OffloadEnqueueOptions enqueue{};
        bool managed_weight = false;
        std::optional<uint64_t> weight_operation_id;
        // True for PutEnd write-through (best-effort across mirrors: skip
        // unavailable hosts and succeed if at least one mirror enqueues).
        // False for strict all-or-nothing enqueue (eviction / weight).
        bool best_effort_mirrors = false;
    };

    struct AckResult {
        bool matched = false;
        bool task_ended = false;
        bool evict_copy = false;
        bool tracked_ended = false;
        Clock::time_point queued_at{};
        std::optional<uint64_t> failed_weight_operation_id;
        // Keeps any detached source alive until the caller drops AckResult
        // outside higher-tier locks (KeySlot, LocalSsdMountLock).
        DetachedSource released_detached;
    };

    enum class WeightAttach : uint8_t {
        kNoTask,
        kAttached,
        kConflict,
    };

    struct EndedKey {
        TenantId tenant_id;
        std::string key;
    };

    struct UnregisterResult {
        bool tracked_ended = false;
        std::vector<EndedKey> ended_keys;
    };

    struct HeartbeatResult {
        std::vector<OffloadTaskItem> tasks;
        bool tracked_ended = false;
        std::vector<EndedKey> ended_keys;
    };

    struct ReapResult {
        size_t expired_count = 0;
        bool tracked_ended = false;
        std::vector<EndedKey> ended_keys;
    };

    OffloadManager(OwnerResolver resolve_owner, OffloadConfig config,
                   std::chrono::seconds task_timeout,
                   bool ordered_offloads = false);
    OffloadManager(OwnerResolver resolve_owner, OffloadConfig config,
                   std::chrono::seconds task_timeout, bool ordered_offloads,
                   EvictOffloadConfig evict_config);
    ~OffloadManager() override;

    OffloadManager(const OffloadManager&) = delete;
    OffloadManager& operator=(const OffloadManager&) = delete;

    bool ordered_offloads() const noexcept { return ordered_offloads_; }
    void ConfigureEvictOffload(EvictOffloadConfig evict_config) noexcept {
        evict_config_ = evict_config;
    }

    // --- Client lifecycle ---
    ErrorCode RegisterClient(const UUID& client_id, bool enable_offloading);
    std::optional<UnregisterResult> UnregisterClient(const UUID& client_id);

    // --- eviction::OffloadQueue ---
    bool HasActiveOffload(const TenantId& tenant_id,
                          std::string_view key) const override;
    bool IsRetryDue(const TenantId& tenant_id, std::string_view key,
                    Clock::time_point now) const override;
    void DelayRetry(const TenantId& tenant_id, std::string_view key,
                    Clock::time_point until) override;
    Pushed Push(const TenantId& tenant_id, const std::string& key,
                Replica& source, Clock::time_point now) override;
    bool AllFull() const override;

    // --- Enqueue & managed weight attachment ---
    Pushed Start(const TenantId& tenant_id, const std::string& key,
                 std::span<Replica* const> sources, const StartOptions& options,
                 Clock::time_point now = Clock::now());
    WeightAttach TryAttachWeightOp(const TenantId& tenant_id,
                                   std::string_view key,
                                   const std::optional<uint64_t>& op_id);

    // --- Cancel / Detach (called under KeySlot write lock) ---
    bool TryCancelPending(const TenantId& tenant_id, std::string_view key);
    bool DetachOrCancel(
        const TenantId& tenant_id, std::string_view key,
        const std::function<bool(ReplicaID)>& match_source,
        const std::function<DetachedSource(ReplicaID)>& pop_source);

    // --- Worker RPCs & periodic expiry ---
    tl::expected<HeartbeatResult, ErrorCode> HandleHeartbeat(
        const UUID& client_id, bool enable_offloading);
    AckResult CompleteCopy(const UUID& client_id, const TenantId& tenant_id,
                           std::string_view key, uint64_t token, bool succeeded,
                           Clock::time_point nack_backoff_until = {});
    ReapResult ReapExpired(Clock::time_point now);
    std::vector<ClientOffloadState> GetOffloadStates(
        const TenantId* tenant_id = nullptr) const;

   private:
    static constexpr size_t kNumShards = 256;
    static constexpr size_t kClientStripes = 16;

    // Atomic cancel gate values for strict all-or-nothing TryCancelPending.
    static constexpr uint8_t kGateAllPending = 0;
    static constexpr uint8_t kGateActive = 1;
    static constexpr uint8_t kGateCancelled = 2;

    enum class MirrorState : uint8_t {
        kPending = 0,
        kInFlight = 1,
        kDelivered = 2,
        kEnded = 3,
    };

    struct ClientRecord;
    struct OffloadTask;

    struct ScopedKey {
        TenantId tenant_id;
        std::string key;

        bool operator==(const ScopedKey&) const = default;
    };

    struct ScopedKeyView {
        const TenantId* tenant_id;
        std::string_view key;
    };

    struct ScopedKeyHash {
        using is_transparent = void;

        size_t operator()(const ScopedKey& k) const noexcept {
            return HashParts(k.tenant_id, k.key);
        }
        size_t operator()(const ScopedKeyView& k) const noexcept {
            return HashParts(*k.tenant_id, k.key);
        }

        static size_t HashParts(const TenantId& tenant_id,
                                std::string_view key) noexcept {
            uint64_t h =
                TenantIdHash{}(tenant_id) ^
                (std::hash<std::string_view>{}(key) * 1099511628211ULL);
            h ^= h >> 33;
            h *= 0xff51afd7ed558ccdULL;
            h ^= h >> 33;
            return static_cast<size_t>(h);
        }
    };

    struct ScopedKeyEq {
        using is_transparent = void;

        bool operator()(const ScopedKey& a, const ScopedKey& b) const noexcept {
            return a.tenant_id == b.tenant_id && a.key == b.key;
        }
        bool operator()(const ScopedKey& a,
                        const ScopedKeyView& b) const noexcept {
            return a.tenant_id == *b.tenant_id && a.key == b.key;
        }
        bool operator()(const ScopedKeyView& a,
                        const ScopedKey& b) const noexcept {
            return *a.tenant_id == b.tenant_id && a.key == b.key;
        }
    };

    struct Mirror {
        Mirror(std::shared_ptr<ClientRecord> rec, int64_t sz, uint64_t s)
            : client(std::move(rec)), size(sz), seq(s) {}
        Mirror(Mirror&& other) noexcept
            : client(std::move(other.client)),
              size(other.size),
              seq(other.seq),
              state(other.state.load(std::memory_order_relaxed)),
              holds_detached(
                  other.holds_detached.load(std::memory_order_relaxed)) {}
        Mirror& operator=(Mirror&&) = delete;
        Mirror(const Mirror&) = delete;
        Mirror& operator=(const Mirror&) = delete;

        std::shared_ptr<ClientRecord> client;
        int64_t size = 0;
        uint64_t seq = 0;
        std::atomic<MirrorState> state{MirrorState::kPending};
        std::atomic<bool> holds_detached{false};
    };

    struct OffloadTask {
        OffloadTask(TenantId tid, std::string k, uint64_t tok, bool is_counted,
                    bool is_managed_weight, std::optional<uint64_t> weight_op,
                    Clock::time_point start, Clock::time_point expires,
                    ReplicaID primary_source, uint32_t mirror_count)
            : tenant_id(std::move(tid)),
              key(std::move(k)),
              token(tok),
              counted(is_counted),
              managed_weight(is_managed_weight),
              weight_operation_id(weight_op),
              start_time(start),
              expires_at(expires),
              primary_source_id(primary_source),
              live_mirrors(mirror_count) {}

        const TenantId tenant_id;
        const std::string key;
        const uint64_t token = 0;  // 0 = untracked, != 0 = tracked
        const bool counted = false;
        const bool managed_weight = false;
        std::optional<uint64_t> weight_operation_id;
        const Clock::time_point start_time{};
        Clock::time_point expires_at{};
        const ReplicaID primary_source_id = 0;
        bool detached = false;
        boost::container::small_vector<ReplicaPin, 2> source_pins;
        DetachedSource detached_source;
        boost::container::small_vector<Mirror, 2> mirrors;
        std::atomic<uint8_t> cancel_gate{kGateAllPending};
        std::atomic<uint32_t> live_mirrors{0};
    };

    struct TaskPtrHash {
        using is_transparent = void;

        size_t operator()(
            const std::shared_ptr<OffloadTask>& t) const noexcept {
            return ScopedKeyHash::HashParts(t->tenant_id, t->key);
        }
        size_t operator()(const ScopedKeyView& k) const noexcept {
            return ScopedKeyHash::HashParts(*k.tenant_id, k.key);
        }
    };

    struct TaskPtrEq {
        using is_transparent = void;

        bool operator()(const std::shared_ptr<OffloadTask>& a,
                        const std::shared_ptr<OffloadTask>& b) const noexcept {
            return a->tenant_id == b->tenant_id && a->key == b->key;
        }
        bool operator()(const std::shared_ptr<OffloadTask>& a,
                        const ScopedKeyView& b) const noexcept {
            return a->tenant_id == *b.tenant_id && a->key == b.key;
        }
        bool operator()(const ScopedKeyView& a,
                        const std::shared_ptr<OffloadTask>& b) const noexcept {
            return *a.tenant_id == b->tenant_id && a.key == b->key;
        }
    };

    using TaskSet = std::unordered_set<std::shared_ptr<OffloadTask>,
                                       TaskPtrHash, TaskPtrEq>;
    using RetryMap =
        std::unordered_map<ScopedKey, uint32_t, ScopedKeyHash, ScopedKeyEq>;

    struct alignas(64) ObjectShard {
        // Total entries across `tasks` and `detached_tasks`.
        std::atomic<uint32_t> count{0};
        std::atomic<uint32_t> retry_count{0};
        mutable Mutex mutex;
        TaskSet tasks GUARDED_BY(mutex);
        // Tracked tasks detached from deleted objects while still in flight.
        std::vector<std::shared_ptr<OffloadTask>> detached_tasks
            GUARDED_BY(mutex);
        RetryMap retry_after GUARDED_BY(mutex);
    };

    struct PendingItem {
        std::weak_ptr<OffloadTask> task;
        uint8_t mirror_idx = 0;
    };

    // Signed counts tolerate transient 1ns reordering between concurrent
    // HandleHeartbeat(true) (+1) and CompleteCopy (-1) on the same mirror;
    // readers clamp negative transients to 0.
    struct Counts {
        int64_t pending_objects = 0;
        int64_t inflight_objects = 0;
        int64_t pending_bytes = 0;
        int64_t inflight_bytes = 0;

        bool IsZero() const noexcept {
            return pending_objects == 0 && inflight_objects == 0 &&
                   pending_bytes == 0 && inflight_bytes == 0;
        }
    };

    struct ClientQueue {
        explicit ClientQueue(bool enable) : enable_offloading(enable) {}

        struct alignas(64) PendingStripe {
            mutable Mutex mutex;
            std::vector<PendingItem> items GUARDED_BY(mutex);
        };

        struct Reservation {
            bool pending = false;
            bool counted = false;
        };

        ErrorCode TryReserve(const OffloadEnqueueOptions& options,
                             int64_t steady_now_ns, Reservation& out);
        void RollbackReservation(const Reservation& r);
        void AdjustNonDefaultTenantCount(const std::string& tenant_value,
                                         int64_t bytes, bool inflight,
                                         bool add);
        void TransitionNonDefaultTenantToInFlight(
            const std::string& tenant_value, int64_t bytes);

        // Client-level atomic fast-path state.
        std::atomic<bool> enable_offloading;
        std::atomic<size_t> pending_size{0};
        std::atomic<size_t> active_tasks{0};
        std::atomic<size_t> counted_total{0};
        std::atomic<int64_t> counted_inflight_objects{0};
        std::atomic<int64_t> counted_pending_bytes{0};
        std::atomic<int64_t> counted_inflight_bytes{0};
        std::atomic<size_t> detached_sources{0};
        std::atomic<int64_t> last_progress_ns{0};
        std::atomic<uint64_t> offload_seq{0};
        std::atomic<bool> has_non_default_tenants{false};

        // Leaf mutex for non-default per-tenant breakdown (never locked for
        // the default empty tenant, which is derived as total - non_default).
        mutable Mutex tenant_counts_mutex;
        Counts non_default_counts GUARDED_BY(tenant_counts_mutex);
        std::unordered_map<std::string, Counts> counted_by_tenant
            GUARDED_BY(tenant_counts_mutex);

        std::array<PendingStripe, kClientStripes> pending_stripes;
    };

    struct ClientRecord {
        ClientRecord(const UUID& id, bool enable_offloading)
            : client_id(id),
              client_id_str(UuidToString(id)),
              queue(enable_offloading) {}

        const UUID client_id;
        const std::string client_id_str;
        std::atomic<bool> unregistered{false};
        mutable std::shared_mutex lifecycle_mutex;
        ClientQueue queue;
    };

    struct ClientAccess {
        ClientAccess(UUID id, std::shared_ptr<ClientRecord> rec)
            : client_id(id),
              record(std::move(rec)),
              lifecycle_lock(record->lifecycle_mutex) {}
        ClientAccess(ClientAccess&&) noexcept = default;
        ClientAccess& operator=(ClientAccess&&) noexcept = default;
        ClientAccess(const ClientAccess&) = delete;
        ClientAccess& operator=(const ClientAccess&) = delete;

        UUID client_id;
        std::shared_ptr<ClientRecord> record;
        std::shared_lock<std::shared_mutex> lifecycle_lock;
    };

    using ClientMap = std::unordered_map<UUID, std::shared_ptr<ClientRecord>,
                                         boost::hash<UUID>>;

    static uint32_t SecondsOf(Clock::time_point at) noexcept;
    static int64_t SteadyNowNs() noexcept;
    static void RelaxMin(std::atomic<uint32_t>& target,
                         uint32_t value) noexcept;
    static void RelaxMax(std::atomic<int64_t>& target, int64_t value) noexcept;
    static OffloadTaskItem MakeWireItem(const OffloadTask& task, int64_t size);
    static bool TryAdvanceGateToActive(OffloadTask& task) noexcept;
    static bool TryDeliverMirror(OffloadTask& task, size_t mirror_idx);
    // Attempts to transition mirror `mirror_idx` to kEnded. If `pending_only`
    // is true, only transitions from kPending. Returns the previous state if
    // this call won the transition, or std::nullopt otherwise.
    static std::optional<MirrorState> TryEndMirror(OffloadTask& task,
                                                   size_t mirror_idx,
                                                   bool pending_only);
    static void ReleaseEndedMirrorCounters(OffloadTask& task, Mirror& mirror,
                                           MirrorState prev);
    static size_t ShardIndexForHash(size_t hash) noexcept {
        return hash & (kNumShards - 1);
    }
    static size_t StripeIndexForHash(size_t hash) noexcept {
        return (hash >> 8) & (kClientStripes - 1);
    }

    struct ExtractedEntry {
        std::shared_ptr<OffloadTask> task;
        boost::container::small_vector<ReplicaPin, 2> pins;
        DetachedSource detached_source;
    };

    std::optional<ClientAccess> FindClient(const UUID& client_id) const;
    std::vector<ClientAccess> SnapshotClients() const;
    void UpdateShardCountLocked(ObjectShard& shard) REQUIRES(shard.mutex);
    ExtractedEntry ExtractShardEntryLocked(ObjectShard& shard,
                                           TaskSet::iterator it)
        REQUIRES(shard.mutex);
    std::vector<EndedKey> FinalizeEndedPendingTasks(
        std::vector<std::shared_ptr<OffloadTask>> candidates);

    OwnerResolver resolve_owner_;
    const OffloadConfig config_;
    const std::chrono::seconds task_timeout_;
    const bool ordered_offloads_;
    EvictOffloadConfig evict_config_;

    std::atomic<size_t> active_count_{0};
    std::atomic<size_t> retry_total_{0};
    std::atomic<uint32_t> earliest_expiry_sec_{
        std::numeric_limits<uint32_t>::max()};
    std::atomic<uint32_t> earliest_retry_expiry_sec_{
        std::numeric_limits<uint32_t>::max()};
    std::array<ObjectShard, kNumShards> shards_;

    mutable std::shared_mutex clients_mutex_;
    ClientMap clients_;
    std::atomic<uint64_t> next_token_;
};

}  // namespace mooncake
