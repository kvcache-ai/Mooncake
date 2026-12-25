#pragma once

// DataManager is the local data plane used by P2PClientService,
// ClientRpcService and MetadataRecoveryWorker. It coordinates the block
// registry, logical tiers, leases, transfers and shutdown. RPC handlers use
// the asynchronous transfer methods so they can suspend while I/O completes.
//
// A LifecycleGate::Guard travels with the TaskHandle because a deferred
// Put/Get may run in Wait() after the API call has returned. DataManager owns
// the movement workers so it can join them before destroying the migration
// and eviction engines they use.

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <regex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <async_simple/Executor.h>
#include <async_simple/Future.h>
#include <async_simple/coro/Lazy.h>
#include <json/value.h>
#include <ylt/coro_io/io_context_pool.hpp>
#include <ylt/util/tl/expected.hpp>

#include "client_buffer.h"
#include "client/async_memcpy_executor.h"
#include "client/client_rpc_types.h"
#include "client/data_manager_types.h"
#include "client/task_handle.h"
#include "client/data_manager/block_index.h"
#include "client/data_manager/block_registry.h"
#include "client/data_manager/copier.h"
#include "client/data_manager/evict_engine.h"
#include "client/data_manager/event_center.h"
#include "client/data_manager/frequency_tracker.h"
#include "client/data_manager/lease_manager.h"
#include "client/data_manager/migration_engine.h"
#include "client/data_manager/p2p_local_copy_engine.h"
#include "client/data_manager/movement_consumers.h"
#include "client/data_manager/tier_graph.h"
#include "client/data_manager/tiler_manager.h"
#include "client/data_manager/transfer_coordinator.h"
#include "client/data_manager/common.h"
#include "transfer_engine.h"
#include "common/types.h"

namespace mooncake {

struct TierMetric;
struct KeyRetentionMetric;

// Null members disable the corresponding metric sink.
struct DataManagerMetrics {
    std::shared_ptr<TierMetric> tier_metric;
    std::shared_ptr<KeyRetentionMetric> key_retention;
};

// Effective settings for a DataManager, parsed from tier JSON or built in C++.
struct DataManagerOptions {
    BlockRegistryConfig registry;
    BlockIndexConfig block_index;
    FrequencyTrackerConfig frequency_tracker;
    EventCenterConfig events;
    MovementConsumerConfig movement;
    TierPlacementPolicyConfig tier_placement;
    AllocationFailurePolicyConfig allocation_failure;
    LocalTransferConfig local_transfer;
    CopierConfig copier;
    MovementTrackerConfig movement_tracker;
    MigrationSchedulerConfig migration;
    KeyLeaseConfig key_lease;
    std::vector<TilerConfig> tilers;

    // Bound on the "take handle -> take guard -> found retired -> retry" loop.
    // Sustained put/delete churn on one key would otherwise livelock it.
    uint32_t max_registration_retry = 8;

    // Initial in-flight wait. On timeout deferred handles are cancelled;
    // already executing I/O still drains. Service callers drain before stop().
    std::chrono::milliseconds stop_drain_timeout{5000};

    // Shard count for the lease tables.
    size_t lease_shard_count = 64;

    // Threads consuming the movement queue. They belong to DataManager, not
    // to the EventCenter: they call the migration and eviction engines, so
    // owning them here is what makes the member destruction order safe.
    size_t movement_worker_count = 2;

    // A local-only configuration may opt out of memory registration.
    bool register_tiers_with_transfer_engine = true;
};

/**
 * @brief Parse tier JSON. Each entry maps to a distinct logical tier with
 *        its own UUID, priority and Master segment. Unsupported media fail
 *        initialization before any pool can allocate or open a file.
 */
tl::expected<DataManagerOptions, ErrorCode> ParseDataManagerOptions(
    const Json::Value& tier_config);

// Both JSON and directly constructed options must pass validation.
tl::expected<void, ErrorCode> ValidateDataManagerOptions(
    const DataManagerOptions& config);

/**
 * @struct DataManagerStats
 * @brief DataManager counters beyond the shared tier metrics.
 */
struct DataManagerStats {
    /** Rising means the event queue is saturated: the policy is still correct
     *  but is no longer producing movement commands for those events. */
    uint64_t lifecycle_event_inline_applied = 0;
    /** Non-zero means a key is being put and deleted fast enough to starve
     *  its own registration; those Puts failed with INTERNAL_ERROR. */
    uint64_t registration_retry_exhausted = 0;
    /** Operations or deferred handles that exceeded the initial shutdown
     *  timeout. Executing I/O still drains before resources are destroyed. */
    uint64_t stop_drain_timeout_hit = 0;
    /** Rising means RectifyReadRoute asked Master to drop replicas that were
     *  in fact live: rectify is best-effort and can race a concurrent commit.
     */
    uint64_t rectify_false_positive_suspected = 0;
    /**
     * Objects destroyed by reclamation because they existed on only one tier.
     *
     * Reclamation is tier-local by design: it does not demote and
     * does not wait for an offload, so an object the offload pipeline has not
     * copied down yet is lost when its tier fills. This is the number that says
     * how often that is actually happening. Non-zero means offload is not
     * keeping ahead of the write rate, or its threshold sits too close to the
     * point where reclamation starts.
     */
    uint64_t reclaim_destroyed_sole_replica = 0;
    /**
     * Movement commands the queue refused. With durability delegated to the
     * offload pipeline, a dropped offload command is a step towards the loss
     * above rather than a missed optimisation.
     */
    uint64_t movement_commands_dropped = 0;
};

/**
 * @class DataManager
 * @brief Local data plane for one P2P client: local IO, remote IO, the
 *        PreWrite/Pin forward protocol, topology reporting and route rectify.
 *
 * Lifetime rules:
 *  - `stop()` and `destroy()` are idempotent.
 *  - No `std::string_view` argument may be retained past the call. Task
 *    handles returned by Put/Get own a copy of the key; the caller only has to
 *    keep the *slices* alive until I/O completes. Zero local workers defer the
 *    copy until Wait(); configured workers may start it before Wait().
 */
class DataManager final {
   public:
    // ================================================================
    // Lifecycle
    // ================================================================

    // Return a fully initialized manager or the initialization error.
    // The caller owns commit_consumer and keeps it alive through stop().
    static tl::expected<std::unique_ptr<DataManager>, ErrorCode> create(
        const DataManagerOptions& config,
        std::shared_ptr<TransferEngine> transfer_engine,
        MetadataCallbacks callbacks, DataManagerMetrics metrics = {},
        EventConsumer* commit_consumer = nullptr);

    // Direct construction from typed options requires a subsequent init().
    // The same commit_consumer lifetime rule applies.
    DataManager(const DataManagerOptions& config,
                std::shared_ptr<TransferEngine> transfer_engine,
                MetadataCallbacks callbacks,
                std::shared_ptr<TierMetric> tier_metric = nullptr,
                std::shared_ptr<KeyRetentionMetric> key_retention = nullptr,
                std::shared_ptr<Clock> clock = std::make_shared<SteadyClock>(),
                EventConsumer* commit_consumer = nullptr);

    /** Stops background work and releases the tiers. */
    ~DataManager();

    tl::expected<void, ErrorCode> init();

    /** After callers and peer leases drain, stop internal background work. */
    void stop();

    void wait_for_lease_drain();

    /** Release tiers and notify the external metadata system. After stop(). */
    void destroy();

    // ================================================================
    // Local IO
    // ================================================================

    // The Put operation consists of three phases:
    // 1. Allocation: reserve space for the object
    // 2. Write: write the data into the reserved space
    // 3. Commit: make the object visible
    //
    // IMPORTANT: the caller must keep the memory referenced by `slices` alive
    // from the time put() returns until TaskHandle::Wait() completes. The key
    // does NOT have to outlive the call: the manager copies it.
    tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode> put(
        std::string_view key, std::vector<Slice>& slices);

    // Keep the destination memory alive through TaskHandle::Wait(). In TE
    // mode, callers must also keep the destination registered for TE writes
    // throughout the read, including buffers supplied by a custom allocator.
    // The key does not have to outlive the call.
    tl::expected<ReadTaskHandle, ErrorCode> get(
        std::string_view key, const std::vector<Slice>& slices);

    tl::expected<ReadTaskHandle, ErrorCode> get(
        std::string_view key, std::shared_ptr<ClientBufferAllocator> allocator);

    // ================================================================
    // Metadata
    // ================================================================

    /** @return (tier id of a readable replica, object size). */
    tl::expected<std::pair<UUID, uint64_t>, ErrorCode> query(
        std::string_view key);

    tl::expected<size_t, ErrorCode> query_object_size(std::string_view key);

    /** Exact existence check; never satisfied from a cached presence hint. */
    bool exist(std::string_view key,
               std::optional<UUID> tier_id = std::nullopt) const;

    // Pin exactly the replica named by the token without reading its bytes or
    // recording an access. Returns OBJECT_NOT_FOUND for stale tokens.
    tl::expected<ImmutableBlock, ErrorCode> match_commit(
        const BlockToken& token) const;

    tl::expected<void, ErrorCode> delete_key(
        std::string_view key, std::optional<UUID> tier_id = std::nullopt,
        bool notify_master = true);

    /** @return number of distinct keys removed. */
    tl::expected<long, ErrorCode> remove_all();

    tl::expected<long, ErrorCode> remove_by_regex(const std::regex& pattern);

    // ================================================================
    // Topology / HA
    // ================================================================

    std::vector<TierView> get_tier_views() const;

    /** All tier ids that currently hold an exact replica of `key`. */
    std::vector<UUID> get_replica_tier_ids(std::string_view key) const;

    /**
     * @brief Iterate all local replicas in batches.
     *
     * Granularity is per-replica, not per-key: a key with replicas on N tiers
     * produces N ReplicaLocation entries. MetadataRecoveryWorker resyncs
     * metadata per (key, tier_id) and GetLocalKeyCount sums batch sizes, so
     * changing this to per-key would change both. Returning false stops the
     * walk.
     */
    void for_each_key_batch(
        const std::function<bool(std::vector<ReplicaLocation>&&)>& callback)
        const;

    /**
     * @param hot_key_num nullopt = implementation default; 0 = all tracked
     *        keys (subject to an internal snapshot cap).
     */
    AccessStats get_hot_key_stats(
        std::optional<size_t> hot_key_num = std::nullopt) const;

    // ================================================================
    // Remote IO
    // ================================================================

    /** Reverse read: local object -> peer buffers, via TransferEngine. */
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    read_remote_data_async(std::string_view key,
                           const std::vector<RemoteBufferDesc>& dest_buffers);

    /** Reverse write: peer buffers -> local object. @return target tier id. */
    async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>>
    write_remote_data_async(std::string_view key,
                            const std::vector<RemoteBufferDesc>& src_buffers,
                            std::optional<UUID> tier_id = std::nullopt);

    // ================================================================
    // Forward (PreWrite / Pin) protocol
    // ================================================================

    tl::expected<PreWriteResponse, ErrorCode> pre_write(
        std::string_view key, size_t size_bytes,
        std::optional<UUID> tier_id = std::nullopt);

    tl::expected<void, ErrorCode> write_commit(std::string_view key,
                                               const UUID& write_operation_id);

    tl::expected<void, ErrorCode> write_revoke(std::string_view key,
                                               const UUID& write_operation_id);

    tl::expected<PinKeyResponse, ErrorCode> pin_key(
        std::string_view key, std::optional<UUID> tier_id = std::nullopt);

    tl::expected<void, ErrorCode> un_pin_key(std::string_view key,
                                             const UUID& read_operation_id);

    // ================================================================
    // TransferEngine
    // ================================================================

    /**
     * @brief Transfer between local TE-ready memory and remote buffers.
     * @param opcode WRITE: local -> peer_buffers; READ: peer_buffers -> local
     *
     * The returned Future must always complete, including after stop().
     */
    async_simple::Future<tl::expected<void, ErrorCode>> transfer_data_async(
        void* local_transfer_base, size_t total_size,
        const std::vector<RemoteBufferDesc>& peer_buffers,
        Transport::TransferRequest::OpCode opcode);

    /** Never null; owned by the DataManager. */
    async_simple::Executor* get_coro_executor() const;

    // ================================================================
    // Route rectification
    // ================================================================

    /**
     * @brief Best-effort: when `key` is not found locally, ask Master to drop
     *        the stale replica route.
     *
     * The miss check and the callback are deliberately not atomic with respect
     * to a concurrent Put/WriteCommit, so a false positive (a remove for a
     * replica that has just become visible) is possible and accepted; holding
     * a metadata lock across a Master RPC costs more.
     */
    void rectify_read_route(std::string_view key,
                            std::optional<UUID> tier_id = std::nullopt);

    /** Later calls replace earlier ones; an empty function disables rectify. */
    void set_rectify_callback(RectifyRouteCallback fn);

    /** Snapshot of the DataManager counters. */
    DataManagerStats metrics() const;

    /** Hot-key snapshots that returned a partial answer because of the cap. */
    uint64_t hot_key_truncation_count() const;

   private:
    // Wait for background events and the migrations they trigger to settle.
    void drain_for_test_();

    struct ReplicaSite {
        TilerManager* tiler = nullptr;
        ImmutableBlock block;
    };

    /**
     * @brief Allocate on one tiler, applying that tiler's allocation-failure
     *        policy. Never falls back to another tiler: a request-path source
     *        that cannot be served from a TE-addressable tiler fails with
     *        NO_AVAILABLE_HANDLE rather than quietly landing on a slow tier.
     */
    tl::expected<MutableBlock, ErrorCode> allocate_with_policy_(
        TilerManager& tiler, size_t size_bytes, size_t alignment,
        AllocationSource source);

    AllocationFailurePolicyConfig allocation_policy_for_(
        const UUID& tiler_id) const;

    /** Candidate tilers for `source`, in placement order. */
    std::vector<TilerManager*> candidate_tilers_(AllocationSource source) const;

    /** Exact lookup across tilers, in priority order. */
    std::optional<ReplicaSite> find_replica_(
        const BlockRegistrationHandle& registration,
        std::optional<UUID> tier_id) const;

    /**
     * @brief Size of any exact replica of `key`, without touching the access
     *        statistics.
     *
     * get(key, allocator) needs the size before it can size its buffer, and it
     * then delegates to the slice-based Get, which records the access itself.
     * Going through the public QueryObjectSize would count that one read
     * twice.
     */
    tl::expected<size_t, ErrorCode> lookup_replica_size_(
        std::string_view key) const;

    /** Commit a completed block under a fresh canonical registration. */
    tl::expected<void, ErrorCode> commit_block_(const std::string& key,
                                                TilerManager& tiler,
                                                CompletedBlock&& block,
                                                size_t size_bytes);

    /**
     * @brief Resolve the tiler a forward write should land on.
     *
     * An explicitly requested tiler that cannot hand out a TransferEngine
     * address is refused rather than silently redirected: the caller is about
     * to publish that address to a peer, so quietly substituting a different
     * tiler would return an address for storage the caller did not ask for.
     */
    tl::expected<TilerManager*, ErrorCode> resolve_forward_write_tiler_(
        std::optional<UUID> tier_id) const;

    /** Build the descriptor a peer will RDMA into or out of. */
    tl::expected<RemoteBufferDesc, ErrorCode> make_remote_buffer_desc_(
        const std::optional<TransferAddress>& address) const;

    /**
     * @struct RemoteReadPlan
     * @brief Everything a reverse read needs to keep alive while the transfer
     *        runs: the lifecycle guard, the source snapshot, and -- when the
     *        source cannot be addressed directly -- the staging block its
     *        bytes were copied into.
     */
    struct RemoteReadPlan {
        LifecycleGate::Guard guard;
        ImmutableBlock source;
        MutableBlock staging;
        void* base = nullptr;
        size_t size = 0;
    };

    /** Resolve the source and, if needed, stage it into addressable memory. */
    tl::expected<RemoteReadPlan, ErrorCode> prepare_remote_read_(
        std::string_view key);

    void notify_add_replica_(const std::string& key, const UUID& tier_id,
                             size_t size);
    void notify_remove_replica_(const std::string& key, const UUID& tier_id);

    /** Consumes the movement queue until the EventCenter closes it. */
    void movement_worker_main_();

    /** Schedules periodic offload checks and optional index maintenance. */
    void maintenance_worker_main_();
    void maintain_tiers_();

    void observe_replica_(const BlockRegistrationHandle& registration,
                          const UUID& tiler_id, bool added);
    std::unique_ptr<TaskHandle<void>> dispatch_local_task_(
        std::unique_ptr<TaskHandle<void>> task);

    /** Remember that rectify just asked Master to drop `key`. */
    void note_rectify_witness_(std::string_view key) const;
    /** Count a commit of a key rectify recently dropped as a false positive. */
    void note_commit_for_rectify_witness_(std::string_view key) const;

    DataManagerOptions config_;
    std::shared_ptr<Clock> clock_;
    /**
     * Restrict nested reclaim on the current call stack so it cannot start
     * another wait with a fresh deadline. Other threads can still reclaim
     * space independently.
     */
    static thread_local bool reclaiming_;
    // Held by pointer so an outstanding Guard -- which stop() explicitly
    // allows to survive this object -- keeps the gate alive.
    std::shared_ptr<LifecycleGate> lifecycle_ =
        std::make_shared<LifecycleGate>();
    // Unlike lifecycle_, contains no deferred handles. Stop must drain it.
    std::shared_ptr<LifecycleGate> execution_ =
        std::make_shared<LifecycleGate>();
    std::atomic<uint64_t> access_tick_{0};
    std::unique_ptr<AsyncMemcpyExecutor> local_io_executor_;

    BlockRegistry block_registry_;
    MultiTiler tilers_;
    std::unique_ptr<LeaseManager> leases_;
    // Shared with the placement policy so hot-key reporting has exactly one
    // source of truth.
    std::shared_ptr<FrequencyTracker> frequency_tracker_;
    std::unique_ptr<AllocationFailureMetrics> allocation_failure_metrics_;

    std::shared_ptr<TransferEngine> transfer_engine_;
    std::shared_ptr<coro_io::io_context_pool> coro_executor_pool_;
    std::shared_ptr<coro_io::io_context_pool> te_wait_pool_;
    std::unique_ptr<P2PLocalCopyEngine> local_copy_engine_;
    std::unique_ptr<TransferCoordinator> transfer_coordinator_;

    MetadataCallbacks metadata_callbacks_;
    mutable std::mutex rectify_mu_;
    RectifyRouteCallback rectify_callback_;

    std::shared_ptr<TierMetric> tier_metric_;
    std::shared_ptr<KeyRetentionMetric> key_retention_metric_;

    std::atomic<uint64_t> registration_retry_exhausted_{0};
    std::atomic<uint64_t> stop_drain_timeout_hit_{0};
    // Mutable: the witness is updated from RectifyReadRoute, which is const on
    // neither path, and from the commit path via a const helper.
    mutable std::atomic<uint64_t> rectify_false_positive_suspected_{0};
    /**
     * Keys RectifyReadRoute recently asked Master to drop. A commit of one of
     * them means the miss was a false positive. Bounded and sampled rather
     * than exact: observing this risk must not put a lock on the commit path.
     */
    static constexpr size_t RECTIFY_WITNESS_SLOTS = 256;
    mutable std::array<std::atomic<uint64_t>, RECTIFY_WITNESS_SLOTS>
        rectify_witness_{};

    bool initialized_ = false;

    // Declaration order is destruction order reversed, and it is deliberate:
    // movement_workers_ is destroyed first, so the threads are joined before
    // the engines, the EventCenter and the policy they call into disappear.
    // If the EventCenter owned the workers instead, a destructor that skipped
    // stop() would be a use-after-free.
    std::shared_ptr<const TierGraph> tier_graph_;
    std::unique_ptr<TierPlacementPolicy> tier_placement_;
    std::unique_ptr<MovementTracker> movement_tracker_;
    // Declared after everything they borrow and before the center they
    // register with, so they outlive neither.
    std::unique_ptr<EventConsumer> offload_consumer_;
    std::unique_ptr<EventConsumer> onboard_consumer_;
    EventConsumer* const commit_consumer_;  // Borrowed through stop().
    std::shared_ptr<EventCenter> event_center_;
    std::unique_ptr<MigrationEngine> migration_engine_;
    std::unique_ptr<EvictEngine> evict_engine_;
    std::vector<std::thread> movement_workers_;
    std::mutex maintenance_mu_;
    std::condition_variable maintenance_cv_;
    bool maintenance_stopped_ = false;
    std::thread maintenance_worker_;
};

}  // namespace mooncake
