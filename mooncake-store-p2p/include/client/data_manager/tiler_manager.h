#pragma once

// TilerManager: one logical tier.
//
// A tiler is a logical layer, not a device. It knows its own UUID, its sharded
// BlockIndex, a BlockPool interface, the BlockRegistry and its own policy
// inputs. It does not know about NUMA nodes, DRAM regions, NVMe disks, files,
// file descriptors, offset allocators or TransferEngine registrations -- all of
// that is inside the injected pool.
//
// Identity is the UUID alone. MemoryType is demoted to a display field on
// TierView and a capability label, and must not be used for indexing, routing
// or branching: a deployment may legitimately configure several DRAM tiers
// (different NUMA nodes, different allocators, different priorities), each an
// independent logical layer and an independent Master segment.

#include <cstddef>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <boost/functional/hash.hpp>
#include <ylt/util/tl/expected.hpp>

#include "client/data_manager_types.h"
#include "client/data_manager/block.h"
#include "client/data_manager/block_index.h"
#include "client/data_manager/block_pool.h"
#include "client/data_manager/block_registry.h"
#include "client/data_manager/event_center.h"
#include "client/data_manager/common.h"
#include "common/types.h"

namespace mooncake {

/**
 * @struct LogicalTilerConfig
 * @brief Everything a TilerManager itself needs. No physical fields.
 */
struct LogicalTilerConfig {
    UUID tiler_id{0, 0};
    MemoryType memory_type = MemoryType::DRAM;
    int32_t priority = 0;
    std::vector<std::string> tags;
};

/**
 * @struct TilerConfig
 * @brief Logical configuration plus the pool description. DataManager
 *        reads the physical half and builds the pool. Only the
 *        logical half reaches TilerManager.
 */
struct TilerConfig {
    inline static constexpr double DEFAULT_OFFLOAD_HIGH_WATERMARK = 0.9;

    LogicalTilerConfig logical;
    BlockPoolConfig pool;
    std::optional<AllocationFailurePolicyConfig> allocation_failure_override;
    /** Source-tier policy for deciding when this tier should offload. */
    struct PlacementPolicy {
        // nullopt inherits the global movement.offload_high_watermark.
        std::optional<double> offload_high_watermark;

        double effective_offload_high_watermark(
            double fallback = DEFAULT_OFFLOAD_HIGH_WATERMARK) const {
            return offload_high_watermark.value_or(fallback);
        }
    } placement_policy;
    /** nullopt inherits the global BlockIndex configuration. */
    std::optional<BlockIndexConfig> block_index_override;
};

/**
 * @class TilerManager
 */
class TilerManager {
   public:
    TilerManager(const LogicalTilerConfig& logical_config,
                 std::unique_ptr<BlockIndex> block_index,
                 std::shared_ptr<BlockPool> block_pool,
                 BlockRegistry block_registry, EventPublisher event_publisher,
                 double offload_high_watermark =
                     TilerConfig::DEFAULT_OFFLOAD_HIGH_WATERMARK);

    /** @param alignment 0 means the pool's minimum alignment. */
    tl::expected<MutableBlock, ErrorCode> allocate(size_t size,
                                                   size_t alignment = 0);

    /** Register under this tiler's own view of the key's registration. */
    tl::expected<ImmutableBlock, ErrorCode> register_block(
        std::string_view key, CompletedBlock&& block);

    /**
     * @brief Register under a registration the caller already holds.
     *
     * Cross-tiler replicas share one registration identity, so migration must
     * use this form rather than looking the key up again.
     */
    /**
     * @param defer_notify when true the presence marker and the commit event
     *        are NOT published here, and the caller must call
     *        NotifyRegistered once it has released the registration's mutation
     *        guard. Publishing under that guard would run a queue push -- and,
     *        on a full queue, a whole inline policy update -- while the key is
     *        locked, blocking other mutations of the same key.
     */
    tl::expected<ImmutableBlock, ErrorCode> register_with_handle(
        CompletedBlock&& block, const BlockRegistrationHandle& registration,
        bool defer_notify = false);

    /** The deferred half of register_with_handle(defer_notify = true). */
    void notify_registered(const BlockRegistrationHandle& registration,
                           const BlockId& block_id, size_t size_bytes,
                           CommitSource source = CommitSource::UNKNOWN) const;

    /** Exact lookup. A registry presence hint is never a substitute. */
    tl::expected<ImmutableBlock, ErrorCode> match(
        const BlockRegistrationHandle& registration) const;

    /**
     * @brief Publish a read of `block` as an access fact.
     *
     * Separate from Match because a lookup is not a read: Query and Exist look
     * up without consuming the data, and only an actual read should make a
     * block look warmer. Without this the placement policy sees commit order
     * and nothing else -- eviction would ignore reads entirely and onboarding
     * could never fire.
     *
     * Call it outside every index shard lock.
     */
    void notify_access(const BlockRegistrationHandle& registration,
                       const ImmutableBlock& block) const;

    /**
     * @param expected_id when set, only remove a matching BlockId.
     * @return OBJECT_NOT_FOUND when this tiler holds no such entry.
     */
    /**
     * @param defer_notify see RegisterWithHandle. When true the caller must
     *        call NotifyDeleted after releasing the mutation guard.
     */
    tl::expected<void, ErrorCode> delete_key(
        const BlockRegistrationHandle& registration,
        std::optional<BlockId> expected_id = std::nullopt,
        bool defer_notify = false);

    /** The deferred half of delete_key(defer_notify = true). */
    void notify_deleted(const BlockRegistrationHandle& registration,
                        const BlockId& block_id, size_t size_bytes) const;

    /** The injected visibility and victim-ordering backend. */
    BlockIndex* index() const { return block_index_.get(); }

    /** Detach every entry. Returns the detached entries for outside release. */
    std::vector<BlockEntryPtr> drain_all();

    /** Snapshot one index shard without locking any other. */
    std::vector<BlockEntryPtr> snapshot_shard(size_t shard_id) const;
    size_t shard_count() const;

    TierView get_view() const;
    UUID id() const { return tiler_id_; }
    MemoryType medium() const { return memory_type_; }
    int32_t priority() const { return priority_; }
    double offload_high_watermark() const { return offload_high_watermark_; }
    BlockPoolCapabilities capabilities() const;
    bool is_te_addressable() const;

    size_t capacity() const;
    size_t usage() const;
    std::function<size_t()> usage_reader() const;
    using ReplicaObserver =
        std::function<void(const BlockRegistrationHandle&, bool)>;
    void set_replica_observer(ReplicaObserver observer) {
        replica_observer_ = std::move(observer);
    }
    size_t free_bytes() const;
    BlockIndexStats index_stats() const;

    /**
     * @brief Attach the event sink.
     *
     * Separate from the constructor because the sink depends on the placement
     * policy, which in turn needs the full tiler topology. Must be called
     * during initialization, before any request is served.
     */
    void set_event_publisher(EventPublisher publisher);

    /**
     * @brief Reject new work. Allocate and Register report SHUTTING_DOWN
     *        afterwards; Match keeps serving the committed index, which stays
     *        intact until drain_all().
     */
    void stop();
    bool is_stopped() const;

   private:
    tl::expected<ImmutableBlock, ErrorCode> insert_registered_(
        CompletedBlock&& block, const BlockRegistrationHandle& registration,
        bool defer_notify);

    UUID tiler_id_;
    MemoryType memory_type_;
    int32_t priority_ = 0;
    double offload_high_watermark_ = 0.9;
    std::vector<std::string> tags_;
    std::shared_ptr<BlockPool> block_pool_;
    std::unique_ptr<BlockIndex> block_index_;
    BlockRegistry block_registry_;
    EventPublisher event_publisher_;
    std::atomic<bool> stopped_{false};
    ReplicaObserver replica_observer_;
    // DrainAll must observe additions/removals after their lifecycle hooks.
    mutable std::shared_mutex replica_mutation_mu_;
};

/**
 * @struct MultiTiler
 * @brief The set of logical tilers, ordered by priority and indexed by UUID.
 *
 * Indexed by UUID, never by MemoryType: several tilers may share a medium.
 * Both containers are built once at initialization and never mutated
 * (DataManager does not support dynamic mount/unmount), so lookups need no
 * lock.
 */
struct MultiTiler {
    // Descending priority: iteration order is placement/lookup order.
    std::vector<std::unique_ptr<TilerManager>> by_priority;
    // Non-owning index, built alongside by_priority.
    std::unordered_map<UUID, TilerManager*, boost::hash<UUID>> by_id;

    TilerManager* find(const UUID& tiler_id) const;

    /**
     * @brief Tilers whose blocks expose a TransferEngine-usable address, in
     *        descending priority order.
     *
     * This is the request-path placement set and the set a
     * forward write or pin may publish an address from. It is a medium
     * property: a slow tier exposes no address and is therefore never in it.
     * Whether the process actually registered that memory with an engine is a
     * separate deployment fact, warned about at pool init rather than used to
     * reroute writes.
     */
    std::vector<TilerManager*> te_addressable() const;

    /** All tilers, in descending priority order. */
    std::vector<TilerManager*> all() const;

    bool empty() const { return by_priority.empty(); }
    size_t size() const { return by_priority.size(); }

    /** Rebuilds by_id from by_priority and sorts by descending priority. */
    void rebuild();
};

}  // namespace mooncake
