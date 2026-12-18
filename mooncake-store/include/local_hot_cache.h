#pragma once

#include <atomic>
#include <condition_variable>
#include <cstring>
#include <list>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "mutex.h"
#include "shm_helper.h"
#include "types.h"

namespace mooncake {

class PrefixMatcher;

struct LocalHotCacheConfig {
    size_t total_size_bytes = 0;
    size_t block_size_bytes = 16 * 1024 * 1024;
    bool use_shm = false;
    uint8_t admission_threshold = 2;

    static LocalHotCacheConfig FromEnvironment();
};

/**
 * @brief Token captured before querying replicas for a cacheable read.
 * Invalidated when RemoveHotKey, BumpKeyGeneration, or Clear bumps
 * generation/epoch.
 */
struct HotCachePutToken {
    uint64_t cache_epoch = 0;
    uint64_t key_generation = 0;
};

/**
 * @brief Memory block metadata for hot cache.
 */
struct HotMemBlock {
    void* addr;
    size_t size;
    std::atomic<int> ref_count;
    std::string key_;
    std::atomic<bool> accessed{false};  // Deferred LRU touch flag
    HotMemBlock() : addr(nullptr), size(0), ref_count(0) {}
};

/**
 * @brief Local hot cache used for hot kv cache in the distributed store.
 */
class LocalHotCache {
   public:
    /**
     * @brief Construct a LocalHotCache.
     * @param total_size_bytes Desired total local hot cache size in bytes.
     * @param block_size_bytes Block size in bytes. If 0, uses default 16MB.
     * @param use_shm If true, allocate via memfd for cross-process sharing.
     */
    LocalHotCache(size_t total_size_bytes, size_t block_size_bytes = 0,
                  bool use_shm = false);

    /**
     * @brief Destructor.
     */
    ~LocalHotCache();

    /**
     * @brief Insert a populated block into the cache.
     * Takes ownership of the block and inserts it into the LRU.
     * The block must have been obtained from GetFreeBlock() and have key_ set.
     * If the key already exists (race condition) or is empty, the block is
     * cleared and returned to the pool as a free block.
     * @param block The block containing the data and key.
     * @return true if inserted successfully, false if race condition or error.
     */
    bool PutHotKey(HotMemBlock* block);
    // `block` must come from this cache's GetFreeBlock()/TryGetFreeBlock().
    // Lower `prefix_pos` within the same `epoch` ranks closer to MRU.
    bool PutHotKey(HotMemBlock* block, uint64_t epoch, uint32_t prefix_pos);

    /**
     * @brief Insert a populated block only if its async fill token is still
     * valid, checking the token and publishing atomically under one lock.
     * If the token is stale (the key was removed/overwritten since the fill
     * started), the block is returned to the pool instead of being published.
     * @return true if the block was published, false if cancelled or on error.
     */
    bool PutHotKey(HotMemBlock* block, const HotCachePutToken& token);
    bool PutHotKey(HotMemBlock* block, const HotCachePutToken& token,
                   uint64_t epoch, uint32_t prefix_pos);

    /**
     * @brief Check if the key exists in cache.
     * @param key Cache key: {request key}
     */
    bool HasHotKey(const std::string& key) const;

    /**
     * @brief Get the underlying HotMemBlock pointer and touch LRU.
     * The block will be marked as in_use to prevent it from being reused
     * until ReleaseHotKey is called.
     * @param key : {request key}
     * @return HotMemBlock* on hit; nullptr on miss.
     */
    HotMemBlock* GetHotKey(const std::string& key);
    HotMemBlock* GetHotKey(const std::string& key, uint64_t epoch,
                           uint32_t prefix_pos);

    /**
     * @brief Release a hot key block, marking it as no longer in use.
     * This should be called after the block is no longer being read from.
     * @param key : {request key}
     */
    void ReleaseHotKey(const std::string& key);

    /**
     * @brief Touch a key if it exists in the hot cache.
     * Only touches the LRU, does not modify data or allocation.
     * @param key Cache key.
     * @return true if key exists and was touched, false otherwise.
     */
    bool TouchHotKey(const std::string& key);
    bool TouchHotKey(const std::string& key, uint64_t epoch,
                     uint32_t prefix_pos);

    /**
     * @brief Remove a key from the hot cache immediately.
     * Bumps the key generation so in-flight async fills are invalidated.
     * @param key The key to remove from cache.
     * @return true if a published cache entry was removed, false otherwise.
     */
    bool RemoveHotKey(const std::string& key);

    /**
     * @brief Remove a batch of keys from the hot cache under one lock.
     * Bumps each key generation so in-flight async fills are invalidated.
     * @return number of published cache entries removed.
     */
    size_t RemoveHotKeys(const std::vector<std::string>& keys);

    // Invalidate outstanding fills and evict entries matching validated
    // prefixes.
    size_t RemoveHotKeysByPrefixes(const PrefixMatcher& matcher);

    /**
     * @brief Remove cached keys matching a regex from the hot cache.
     * Bumps key generation for matching published entries.
     * @return number of published cache entries removed.
     */
    size_t RemoveHotKeysByRegex(const std::string& regex_pattern);

    /**
     * @brief Remove every published hot cache entry and invalidate async fills.
     * @return number of published cache entries removed.
     */
    size_t RemoveAllHotKeys();

    /**
     * @brief Invalidate in-flight async fills for a key without evicting it.
     */
    void BumpKeyGeneration(const std::string& key);

    /**
     * @brief Invalidate in-flight async fills for multiple keys.
     */
    void BumpKeyGenerations(const std::vector<std::string>& keys);

    /**
     * @brief Invalidate all in-flight async fills without evicting entries.
     */
    void BumpCacheEpoch();

    /**
     * @brief Clear all hot cache entries and invalidate in-flight async fills.
     */
    void Clear();

    /**
     * @brief Capture the current put token for async hot cache fill validation.
     */
    HotCachePutToken AcquirePutToken(const std::string& key);
    std::vector<HotCachePutToken> AcquirePutTokens(
        const std::vector<std::string>& keys);

    /**
     * @brief Check whether an async put token is still valid.
     */
    bool IsPutTokenValid(const std::string& key,
                         const HotCachePutToken& token) const;

    /**
     * @brief Get a free block for writing.
     * Detaches a block from the LRU tail (evicting if necessary) and returns
     * it. The returned block is owned by the caller and must be returned via
     * PutHotKey.
     * @return Pointer to a HotMemBlock, or nullptr if no block is available.
     */
    HotMemBlock* GetFreeBlock();
    // When `epoch` or `prefix_pos` is non-zero, refuses to evict blocks ranked
    // at or above `(epoch, prefix_pos)` and seeds the detached block's rank.
    HotMemBlock* TryGetFreeBlock(uint64_t epoch = 0, uint32_t prefix_pos = 0);
    // Monotonic batch epoch generator for prefix-ordered touches/admissions.
    uint64_t NextTouchEpoch() noexcept;

    /**
     * @brief Get the number of cache blocks available.
     * @return Number of blocks in LRU queue (cache size).
     */
    size_t GetCacheSize() const;

    /**
     * @brief Get the block size used by this cache.
     * @return Block size in bytes.
     */
    size_t GetBlockSize() const { return block_size_; }

    /**
     * @brief Get the base address of the bulk allocation.
     */
    void* GetBaseAddress() const { return bulk_memory_standard_; }

    /**
     * @brief Get the total size of the bulk allocation in bytes.
     */
    size_t GetTotalSize() const { return bulk_memory_size_; }

    /**
     * @brief Get the shm segment backing this cache.
     * Only valid when constructed with use_shm=true.
     * @return shared_ptr to the ShmSegment, or nullptr if shm is disabled.
     */
    std::shared_ptr<ShmHelper::ShmSegment> GetShmSegment() const {
        return shm_segment_;
    }

    /**
     * @brief Whether this cache was allocated in shm mode (cross-process).
     */
    bool IsShm() const { return use_shm_; }

    /**
     * @brief Compute offset of a block address relative to the bulk base.
     * Used by dummy clients to translate to their own mmap'd address.
     * @return offset in bytes, or SIZE_MAX if addr is not in the bulk region.
     */
    size_t GetBlockOffset(const void* addr) const;

   private:
    // Keep ranking metadata private so the public block layout stays stable.
    struct RankedBlock : HotMemBlock {
        std::atomic<uint64_t> pending_touch_stamp{0};
        uint64_t rank_stamp{0};  // Exclusive lru_mutex_ only.
        void ResetRank(uint64_t pending = 0) {
            pending_touch_stamp.store(pending, std::memory_order_relaxed);
            accessed.store(false, std::memory_order_relaxed);
            rank_stamp = 0;
        }
    };
    static constexpr uint64_t kMaxTouchEpoch = (1ULL << 40) - 1;
    static constexpr uint32_t kMaxPrefixPos = 0xFFFFFFu;
    std::atomic<uint64_t> next_touch_epoch_{1};
    static uint64_t MakeTouchStamp(uint64_t epoch, uint32_t prefix_pos);
    void RecordTouch(RankedBlock* block, uint64_t epoch, uint32_t prefix_pos);
    void drainDeferredTouches();
    void rebaseTouchEpochsLocked();
    bool putHotKeyLocked(HotMemBlock* raw, uint64_t epoch, uint32_t prefix_pos);
    bool removeHotKeyLocked(const std::string& key);
    bool hasActiveBlockForKeyLocked(const std::string& key) const;
    HotCachePutToken getPutTokenLocked(const std::string& key) const;
    bool isPutTokenValidLocked(const std::string& key,
                               const HotCachePutToken& token) const;

    size_t block_size_;  // Actual block size used by this cache

    // All blocks owned by this cache (auto-cleaned on destruction)
    std::vector<std::unique_ptr<RankedBlock>> blocks_;

    // Bulk allocated memory pointer (nullptr if allocation failed)
    void* bulk_memory_standard_;
    size_t bulk_memory_size_ = 0;

    // Shared memory segment (non-null only when use_shm=true)
    std::shared_ptr<ShmHelper::ShmSegment> shm_segment_;
    bool use_shm_ = false;

    mutable std::shared_mutex lru_mutex_;
    std::list<RankedBlock*> lru_queue_ GUARDED_BY(lru_mutex_);  // prefilled LRU
    // key -> iterator of lru_queue_
    std::unordered_map<std::string, std::list<RankedBlock*>::iterator>
        key_to_lru_it_ GUARDED_BY(lru_mutex_);
    std::unordered_map<std::string, uint64_t> key_generation_
        GUARDED_BY(lru_mutex_);
    std::atomic<uint64_t> cache_epoch_;
};

/**
 * @brief Task for async hot cache put operation.
 */
struct HotCachePutTask {
    std::string key;
    HotMemBlock* block;  // Pointer to the allocated block
    size_t size;
    std::shared_ptr<LocalHotCache> hot_cache;
    HotCachePutToken token;

    // Default constructor for empty task
    HotCachePutTask() : block(nullptr), size(0), hot_cache(nullptr) {}

    HotCachePutTask(const std::string& k, const Slice& slice, HotMemBlock* blk,
                    std::shared_ptr<LocalHotCache> cache,
                    HotCachePutToken put_token)
        : key(k),
          block(blk),
          size(slice.size),
          hot_cache(std::move(cache)),
          token(put_token) {
        // No data copy here; memcpy is done by SubmitPutTask into block->addr.
    }
};

/**
 * @brief Handler for asynchronously executing PutHotKey operations.
 */
class LocalHotCacheHandler {
   public:
    /**
     * @brief Construct a LocalHotCacheHandler.
     * @param hot_cache Pointer to LocalHotCache instance (can be null if cache
     * disabled).
     * @param num_worker_threads Number of worker threads for async processing
     * (default: 2).
     * @param max_queue_capacity Maximum task queue capacity (default: 1024).
     */
    LocalHotCacheHandler(std::shared_ptr<LocalHotCache> hot_cache,
                         size_t num_worker_threads = 2,
                         size_t max_queue_capacity = 1024);

    ~LocalHotCacheHandler();

    // Non-copyable, non-movable
    LocalHotCacheHandler(const LocalHotCacheHandler&) = delete;
    LocalHotCacheHandler& operator=(const LocalHotCacheHandler&) = delete;
    LocalHotCacheHandler(LocalHotCacheHandler&&) = delete;
    LocalHotCacheHandler& operator=(LocalHotCacheHandler&&) = delete;

    /**
     * @brief Submit an async task to put a slice into the hot cache.
     *
     * Data is copied into the cache block synchronously within this call.
     * The caller may free the source slice memory after this function returns.
     * @param key Cache key: {object key}
     * @param slice Source slice to cache.
     * @param token Invalidation token captured before querying the key.
     * @return true if task was successfully submitted, false otherwise (e.g.,
     * hot_cache_ is null or handler is shutdown).
     */
    bool SubmitPutTask(const std::string& key, const Slice& slice,
                       HotCachePutToken token);
    bool SubmitPutTask(const std::string& key, const Slice& slice,
                       HotCachePutToken token, uint64_t epoch,
                       uint32_t prefix_pos = 0);

   private:
    void workerThread();

    std::shared_ptr<LocalHotCache> hot_cache_;
    std::vector<std::thread> workers_;
    std::queue<HotCachePutTask> task_queue_;
    size_t max_queue_capacity_;
    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    bool shutdown_;
};

}  // namespace mooncake
