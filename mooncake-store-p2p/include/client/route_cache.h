#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <deque>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <span>
#include <vector>
#include <memory>
#include <optional>
#include <utility>
#include "common/types.h"
#include "offset_allocator/offset_allocator.h"
#include "common/mutex.h"

namespace mooncake {

/**
 * @brief Memory-efficient, flat storage for P2P replica routes.
 */
struct P2PRouteData {
    struct Item {
        UUID client_id;
        UUID segment_id;
        char ip_address[48];
        uint16_t rpc_port;
        uint64_t object_size;
    };
    size_t count;
    // items follow count in memory

    [[nodiscard]] const Item* data() const {
        return reinterpret_cast<const Item*>(
            reinterpret_cast<const char*>(this) + sizeof(size_t));
    }

    [[nodiscard]] Item* data() {
        return reinterpret_cast<Item*>(reinterpret_cast<char*>(this) +
                                       sizeof(size_t));
    }

    static size_t calculate_size(size_t replica_count) {
        // Ensure 8-byte alignment for the entire record
        return (sizeof(size_t) + replica_count * sizeof(Item) + 7) & ~7;
    }

    /**
     * @brief Serialize replica data and key into a continuous memory block.
     * @return Total bytes written.
     */
    static size_t serialize(void* dest, std::string_view key,
                            const std::vector<P2PRouteDescriptor>& replicas);
};

/**
 * @brief High-performance read-only handle for RouteCache entries.
 *
 * Holds a shared_ptr to the underlying OffsetAllocationHandle, ensuring the
 * data memory remains valid as long as this handle exists — even after the
 * Node is recycled by the epoch-based reclamation system.
 */
class P2PRouteHandle {
   public:
    P2PRouteHandle() : record_(nullptr) {}
    P2PRouteHandle(
        const P2PRouteData* record,
        std::shared_ptr<offset_allocator::OffsetAllocationHandle> handle)
        : record_(record), handle_(std::move(handle)) {}

    [[nodiscard]] std::span<const P2PRouteData::Item> items() const {
        if (!record_ || record_->count == 0) return {};
        return {record_->data(), record_->count};
    }

   private:
    const P2PRouteData* record_;
    std::shared_ptr<offset_allocator::OffsetAllocationHandle> handle_;
};

/**
 * @brief Client-side route cache for P2P read operations.
 *
 * This implementation uses an Atomic Bucket Array with Epoch-Based Reclamation
 * (EBR) for lock-free reads and a Clock algorithm (Second Chance) for eviction.
 *
 * Attention!!!!!
 * In Future, we will consider removing this module if workload evidence does
 * not justify it.
 *
 * TODO(route-cache): Keep disabled by default pending safety and value review.
 * Known bugs reproduced on 2026-11-10:
 * - EpochGuard hashes threads into shared reader slots. Overlapping readers
 *   can overwrite or clear another reader's epoch, allowing early reclamation.
 * - inner_put_ retains the old node and predecessor across acquire_resource_(),
 *   whose eviction/GC can unlink or reuse them. retire_node_() enqueues even if
 *   unlinking fails, causing duplicate retirement and free-list corruption.
 * - compute_safe_epoch_() returns 0 for an active epoch-0 reader, while
 *   sync_gc_() reclaims retire_epoch <= safe_epoch, prematurely reclaiming
 * epoch-0 nodes. These bugs can recycle nodes still in use and cause invalid
 * memory access, including a null-pointer memcmp. They have not been fixed by
 * disabling the default configuration. Representative batch/local-first
 * workloads have not established a net benefit from this cache. Validate master
 * load and end-to-end latency savings against client memory/CPU and
 * invalidation costs before enabling by default.
 *
 * INTENDED PROTECTION MODEL (currently violated by the bugs above):
 * 1. [Node Metadata]: Readers enter an epoch guard before traversing bucket
 *    chains. Nodes must only be recycled after all readers that observed them
 *    have left their epoch.
 * 2. [Data Memory]: Protected by shared_ptr within P2PRouteHandle. Even after
 *    the Node is recycled, the underlying P2PRouteData remains valid as long
 *    as the caller holds the handle.
 */
class RouteCache {
   public:
    RouteCache(size_t max_memory_bytes, uint64_t ttl_ms);
    ~RouteCache();

    /**
     * @brief Lock-free lookup protected by EBR epoch guard.
     */
    P2PRouteHandle get(std::string_view key);

    /**
     * @brief overwrite
     */
    void replace(std::string_view key,
                 const std::vector<P2PRouteDescriptor>& replicas);

    /**
     * @brief update if key exists, otherwise insert
     */
    void upsert(std::string_view key,
                const std::vector<P2PRouteDescriptor>& replicas);

    void remove_replica(std::string_view key,
                        const std::vector<P2PRouteDescriptor>& remove_replicas);

    struct Metrics {
        size_t free_node_count;
        size_t total_node_count;
        size_t free_memory_bytes;
        size_t total_memory_bytes;
    };

    Metrics get_metrics() const;

   private:
    // ========================================================================
    // Epoch-Based Reclamation (EBR) Infrastructure
    // ========================================================================

    static constexpr uint64_t EPOCH_INACTIVE = UINT64_MAX;
    static constexpr size_t MAX_READER_SLOTS = 256;

    struct alignas(64) ReaderSlot {
        std::atomic<uint64_t> epoch{EPOCH_INACTIVE};
    };

    /**
     * @brief RAII guard that pins the current epoch for the calling thread.
     *
     * While the guard is alive, sync_gc_ will not recycle any Node that was
     * retired in or after the pinned epoch. This ensures safe lock-free
     * traversal of bucket chains in get() and remove_replica().
     */
    class EpochGuard {
       public:
        explicit EpochGuard(RouteCache* cache) : cache_(cache) {
            slot_ = get_reader_slot_();
            cache_->reader_slots_[slot_].epoch.store(
                cache_->global_epoch_.load(std::memory_order_acquire),
                std::memory_order_release);
        }

        ~EpochGuard() {
            cache_->reader_slots_[slot_].epoch.store(EPOCH_INACTIVE,
                                                     std::memory_order_release);
        }

        EpochGuard(const EpochGuard&) = delete;
        EpochGuard& operator=(const EpochGuard&) = delete;

       private:
        static size_t get_reader_slot_() {
            static thread_local size_t slot =
                std::hash<std::thread::id>{}(std::this_thread::get_id()) %
                MAX_READER_SLOTS;
            return slot;
        }

        RouteCache* cache_;
        size_t slot_;
    };

    /**
     * @brief Compute the safe epoch for reclamation.
     *
     * Returns the maximum epoch E such that no active reader is in epoch <= E.
     * Nodes retired at epoch <= E can be safely recycled.
     */
    uint64_t compute_safe_epoch_() const;

    std::atomic<uint64_t> global_epoch_{0};
    std::unique_ptr<ReaderSlot[]> reader_slots_;

    // ========================================================================
    // Node & Shard Structures
    // ========================================================================

    struct alignas(64) Node {
        const char* key;
        uint32_t key_len;
        std::atomic<bool> accessed{false};
        std::atomic<bool> is_deleted{false};

        std::shared_ptr<offset_allocator::OffsetAllocationHandle> handle;
        std::atomic<int64_t> deadline;
        std::atomic<Node*> next;

        // Hash of the full key for fast bucket location during eviction
        uint32_t key_hash{0};

        node() : key(nullptr), key_len(0), next(nullptr) {}

        void init(
            const char* key, uint32_t key_len, size_t key_hash,
            std::shared_ptr<offset_allocator::OffsetAllocationHandle> handle,
            int64_t deadline_count) {
            this->key = key;
            this->key_len = key_len;
            this->key_hash = (uint32_t)key_hash;
            this->handle = std::move(handle);
            deadline.store(deadline_count, std::memory_order_relaxed);
            next.store(nullptr, std::memory_order_relaxed);
            accessed.store(false, std::memory_order_relaxed);
            is_deleted.store(false, std::memory_order_release);
        }

        /**
         * @brief Read handle.
         * Caller MUST be within an EpochGuard or holding the shard mutex.
         */
        std::shared_ptr<offset_allocator::OffsetAllocationHandle> get_handle()
            const {
            return handle;
        }

        void mark_deleted() {
            is_deleted.store(true, std::memory_order_release);
        }

        bool is_deleted() const {
            return is_deleted.load(std::memory_order_acquire);
        }

        bool is_expired(int64_t now_count) const {
            return now_count >= deadline.load(std::memory_order_relaxed);
        }

        bool is_active(int64_t now) {
            return !is_deleted() && !is_expired(now);
        }
    };

    struct alignas(64) Shard {
        mutable Mutex mtx;
        std::unique_ptr<std::atomic<Node*>[]> buckets GUARDED_BY(mtx);

        // Clock Eviction scanning cursor
        std::atomic<size_t> evict_cursor{0};

        // Shard-local Node pool manager
        struct NodeResourcePool {
            std::unique_ptr<Node[]> storage;
            Node* free_head{nullptr};
            size_t free_count{0};

            void init(size_t count) {
                storage = std::make_unique<Node[]>(count);
                Node* prev = nullptr;
                for (size_t i = 0; i < count; ++i) {
                    storage[i].next.store(prev, std::memory_order_relaxed);
                    prev = &storage[i];
                }
                free_head = prev;
                free_count = count;
            }

            Node* pop() {
                if (!free_head) return nullptr;
                Node* node = free_head;
                free_head = node->next.load(std::memory_order_relaxed);
                free_count--;
                return node;
            }

            void push(Node* node) {
                if (!node) return;
                node->next.store(free_head, std::memory_order_relaxed);
                free_head = node;
                free_count++;
            }
        } nodes GUARDED_BY(mtx);

        // EBR Garbage Collection Queue
        struct PendingDelete {
            Node* node;
            uint64_t retire_epoch;
        };
        std::vector<PendingDelete> pending_deletes GUARDED_BY(mtx);

        std::shared_ptr<offset_allocator::OffsetAllocator> allocator;
        void* base_addr = nullptr;
        size_t gc_skip_count = 0;

        Shard() = default;
        // Non-copyable & Non-movable (due to mutex and arrays)
        Shard(const Shard&) = delete;
        Shard& operator=(const Shard&) = delete;
        Shard(Shard&&) = delete;
        Shard& operator=(Shard&&) = delete;
    };

   private:
    void inner_put_(Shard& shard, size_t bucket_idx, size_t hash_val,
                    std::string_view key,
                    const std::vector<P2PRouteDescriptor>& replicas,
                    bool merge);

    void build_replica_list_(
        Node* old_node,
        const std::vector<P2PRouteDescriptor>& increment_replicas,
        const std::vector<P2PRouteDescriptor>& remove_replicas,
        std::vector<P2PRouteDescriptor>& out);

    size_t evict_(Shard& shard, size_t goal_free_count) REQUIRES(shard.mtx);
    void gc_loop_();
    void sync_gc_(Shard& shard) REQUIRES(shard.mtx);

    // Internal Helpers

    // Returns {prev, node} for a given key in the bucket.
    std::pair<Node*, Node*> find_node_in_bucket_(Shard& shard,
                                                 size_t bucket_idx,
                                                 const char* key_ptr,
                                                 uint32_t key_len);

    void retire_node_(Shard& shard, Node* prev, Node* node, size_t bucket_idx)
        REQUIRES(shard.mtx);

    bool acquire_resource_(
        Shard& shard, size_t total_size, Node** out_node,
        std::optional<offset_allocator::OffsetAllocationHandle>& out_handle)
        REQUIRES(shard.mtx);

   private:
    // Estimation of memory cost for dynamic resource allocation
    static constexpr size_t AVG_REPLICA_COUNT = 1;
    static constexpr size_t AVG_KEY_LEN = 64;
    static constexpr size_t ENTRY_METADATA_COST =
        sizeof(Node) + sizeof(std::atomic<Node*>);
    static constexpr size_t ENTRY_DATA_COST =
        sizeof(P2PRouteData) +
        (AVG_REPLICA_COUNT * sizeof(P2PRouteData::Item)) + AVG_KEY_LEN;
    static constexpr size_t TOTAL_AVG_COST_PER_ENTRY =
        ENTRY_METADATA_COST + ENTRY_DATA_COST;

    const size_t max_memory_bytes_;
    const uint64_t ttl_ms_;

    size_t shard_count_;
    size_t nodes_per_shard_;
    size_t buckets_per_shard_;

    static constexpr int MAX_TRY_LOCK_RETRIES = 5;

    // GC Control
    static constexpr size_t MAX_GC_SKIP_COUNT = 5;
    static constexpr auto GC_IDLE_SLEEP = std::chrono::milliseconds(2000);
    static constexpr auto GC_LOW_PRESSURE_SLEEP =
        std::chrono::milliseconds(300);
    static constexpr auto GC_HIGH_PRESSURE_SLEEP =
        std::chrono::milliseconds(50);
    static constexpr double LOW_WATERMARK = 0.7;
    static constexpr double HIGH_WATERMARK = 0.9;
    static constexpr double ASYNC_EVICT_PROPORTION = 0.05;
    static constexpr size_t SYNC_EVICT_BATCH_SIZE = 5;

    std::atomic<bool> stop_gc_{false};
    std::thread gc_thread_;

    void* base_all_ = nullptr;
    std::vector<std::unique_ptr<Shard>> shards_;
};

}  // namespace mooncake
