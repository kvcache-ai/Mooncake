#include "common/prefix_matcher.h"
#include "local_hot_cache.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <cstdlib>
#include <cstdint>
#include <regex>
#include <shared_mutex>
#include <glog/logging.h>

namespace mooncake {
namespace {
constexpr size_t DEFAULT_BLOCK_SIZE = 16 * 1024 * 1024;  // 16MB default block

// A QueryResult can outlive its client or be passed to another client.
// Reserve zero for queries without a cache and give each cache distinct epochs.
uint64_t NextCacheEpoch() {
    static std::atomic<uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}
}

// ---------------------------------------------------------------------------
// LocalHotCache
// ---------------------------------------------------------------------------

LocalHotCache::LocalHotCache(size_t total_size_bytes, size_t block_size_bytes,
                             bool use_shm)
    : block_size_((block_size_bytes > 0) ? block_size_bytes
                                         : DEFAULT_BLOCK_SIZE),
      bulk_memory_standard_(nullptr),
      use_shm_(use_shm),
      cache_epoch_(NextCacheEpoch()) {
    size_t block_num = 0;
    if (total_size_bytes > 0) {
        block_num = total_size_bytes / block_size_;
    }

    blocks_.reserve(block_num);
    size_t total_size = block_num * block_size_;
    bulk_memory_size_ = total_size;

    if (block_num == 0 || total_size == 0) return;

    // Allocate bulk region: memfd (cross-process shareable) or malloc (private)
    if (use_shm_) {
        try {
            bulk_memory_standard_ =
                ShmHelper::getInstance()->allocate(total_size);
            shm_segment_ =
                ShmHelper::getInstance()->get_shm(bulk_memory_standard_);
            LOG(INFO) << "Hot cache allocated via shm, size=" << total_size
                      << " fd=" << shm_segment_->fd;
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to allocate shm for hot cache: " << e.what();
            return;
        }
    } else {
        bulk_memory_standard_ = std::malloc(total_size);
        if (!bulk_memory_standard_) return;
    }

    // Split bulk region into fixed-size blocks
    char* base_ptr = static_cast<char*>(bulk_memory_standard_);
    for (size_t i = 0; i < block_num; ++i) {
        auto block = std::make_unique<RankedBlock>();
        block->addr = base_ptr + i * block_size_;
        block->size = block_size_;
        block->ref_count = 0;
        block->key_.clear();
        lru_queue_.push_back(block.get());
        blocks_.emplace_back(std::move(block));
    }
}

LocalHotCache::~LocalHotCache() {
    if (use_shm_ && bulk_memory_standard_) {
        // ShmHelper owns the mapping; release via its free()
        ShmHelper::getInstance()->free(bulk_memory_standard_);
    } else if (bulk_memory_standard_) {
        std::free(bulk_memory_standard_);
    }
}

uint64_t LocalHotCache::NextTouchEpoch() noexcept {
    auto cur = next_touch_epoch_.load(std::memory_order_relaxed);
    while (cur < kMaxTouchEpoch) {
        if (next_touch_epoch_.compare_exchange_weak(
                cur, cur + 1, std::memory_order_relaxed)) {
            return cur;
        }
    }
    return kMaxTouchEpoch;
}

uint64_t LocalHotCache::MakeTouchStamp(uint64_t epoch, uint32_t prefix_pos) {
    return (std::min(epoch, kMaxTouchEpoch) << 24) |
           (kMaxPrefixPos - std::min(prefix_pos, kMaxPrefixPos));
}

void LocalHotCache::RecordTouch(RankedBlock* block, uint64_t epoch,
                                uint32_t prefix_pos) {
    const uint64_t effective_epoch =
        epoch ? std::min(epoch, kMaxTouchEpoch) : NextTouchEpoch();
    if (epoch) {
        const uint64_t target = std::min(kMaxTouchEpoch, effective_epoch + 1);
        auto cur = next_touch_epoch_.load(std::memory_order_relaxed);
        while (cur < target && !next_touch_epoch_.compare_exchange_weak(
                                   cur, target, std::memory_order_relaxed)) {
        }
    }
    const auto stamp = MakeTouchStamp(effective_epoch, prefix_pos);
    auto& pending = block->pending_touch_stamp;
    auto prev = pending.load(std::memory_order_relaxed);
    while (prev < stamp && !pending.compare_exchange_weak(
                               prev, stamp, std::memory_order_relaxed)) {
    }
    block->accessed.store(true, std::memory_order_relaxed);
}

bool LocalHotCache::PutHotKey(HotMemBlock* block) {
    return PutHotKey(block, 0, 0);
}

bool LocalHotCache::PutHotKey(HotMemBlock* block, uint64_t epoch,
                              uint32_t prefix_pos) {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    return putHotKeyLocked(block, epoch, prefix_pos);
}

bool LocalHotCache::PutHotKey(HotMemBlock* block,
                              const HotCachePutToken& token) {
    return PutHotKey(block, token, 0, 0);
}

bool LocalHotCache::PutHotKey(HotMemBlock* block, const HotCachePutToken& token,
                              uint64_t epoch, uint32_t prefix_pos) {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    // Validate the token and publish under the same lock so a concurrent
    // Remove/Bump cannot slip in between the check and the publish.
    if (block && !block->key_.empty() &&
        !isPutTokenValidLocked(block->key_, token)) {
        // Stale async fill: drop the data and return the block to the pool.
        block->key_.clear();
    }
    return putHotKeyLocked(block, epoch, prefix_pos);
}

bool LocalHotCache::putHotKeyLocked(HotMemBlock* raw, uint64_t epoch,
                                    uint32_t prefix_pos) {
    assert(!raw || std::any_of(blocks_.begin(), blocks_.end(),
                               [raw](const auto& owned) {
                                   return owned.get() == raw;
                               }));
    auto* block = static_cast<RankedBlock*>(raw);
    // Drain deferred LRU touches
    drainDeferredTouches();

    if (!block) return false;

    // Handle return-to-lru tail case (empty key or cancelled task)
    if (block->key_.empty()) {
        block->ref_count = 0;
        block->ResetRank();
        lru_queue_.push_back(block);  // Add to tail as free block
        return false;
    }

    const std::string& key = block->key_;
    const auto pending =
        block->pending_touch_stamp.exchange(0, std::memory_order_relaxed);
    if (!epoch && !pending) epoch = NextTouchEpoch();
    const uint64_t candidate_stamp =
        std::max(pending, MakeTouchStamp(epoch, prefix_pos));

    // Race condition check: did someone else insert this key while we were
    // copying. If an active mapped entry exists and our valid candidate carries
    // a higher prefix rank, promote the live entry before retiring our block.
    auto existing_it = key_to_lru_it_.find(key);
    if (existing_it != key_to_lru_it_.end() ||
        hasActiveBlockForKeyLocked(key)) {
        if (existing_it != key_to_lru_it_.end()) {
            auto* live = *(existing_it->second);
            if (live && candidate_stamp > live->rank_stamp) {
                live->rank_stamp = candidate_stamp;
                lru_queue_.erase(existing_it->second);
                auto pos = lru_queue_.begin();
                while (pos != lru_queue_.end() && !(*pos)->key_.empty() &&
                       (*pos)->rank_stamp >= live->rank_stamp) {
                    ++pos;
                }
                existing_it->second = lru_queue_.insert(pos, live);
            }
        }
        // Lost race -> Return to lru tail as free block
        block->key_.clear();
        block->ref_count = 0;
        block->ResetRank();
        lru_queue_.push_back(block);
        return false;
    }

    // Publish the new mapping
    block->ref_count = 0;
    block->rank_stamp = candidate_stamp;
    block->accessed.store(false, std::memory_order_relaxed);
    auto pos = lru_queue_.begin();
    while (pos != lru_queue_.end() && !(*pos)->key_.empty() &&
           (*pos)->rank_stamp >= block->rank_stamp)
        ++pos;
    key_to_lru_it_[key] = lru_queue_.insert(pos, block);
    if ((candidate_stamp >> 24) >= kMaxTouchEpoch) {
        rebaseTouchEpochsLocked();
    } else if (epoch) {
        const uint64_t target =
            std::min(kMaxTouchEpoch, std::min(epoch, kMaxTouchEpoch) + 1);
        auto cur = next_touch_epoch_.load(std::memory_order_relaxed);
        while (cur < target && !next_touch_epoch_.compare_exchange_weak(
                                   cur, target, std::memory_order_relaxed)) {
        }
    }
    return true;
}

bool LocalHotCache::HasHotKey(const std::string& key) const {
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    return key_to_lru_it_.find(key) != key_to_lru_it_.end();
}

HotMemBlock* LocalHotCache::GetHotKey(const std::string& key) {
    return GetHotKey(key, 0, 0);
}

HotMemBlock* LocalHotCache::GetHotKey(const std::string& key, uint64_t epoch,
                                      uint32_t prefix_pos) {
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    auto it = key_to_lru_it_.find(key);
    if (it == key_to_lru_it_.end()) {
        return nullptr;
    }
    auto* blk = *(it->second);
    if (!blk) {
        LOG(ERROR) << "Invalid block for key: " << key;
        return nullptr;
    }

    // Mark block as in use to prevent it from being reused during memcpy
    blk->ref_count++;

    // Defer LRU reordering via atomic flag (drained before eviction)
    RecordTouch(blk, epoch, prefix_pos);

    return blk;
}

void LocalHotCache::ReleaseHotKey(const std::string& key) {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    auto it = key_to_lru_it_.find(key);
    if (it != key_to_lru_it_.end()) {
        HotMemBlock* block = *(it->second);
        if (block && block->ref_count > 0) {
            block->ref_count--;
            return;
        }
    }

    // The entry may have been removed while a reader still holds the block.
    // Keep the key on active removed blocks so release can find and retire it.
    for (auto& owned_block : blocks_) {
        auto* block = owned_block.get();
        // Detached fill blocks have no readers and their key is caller-owned.
        if (block && block->ref_count > 0 && block->key_ == key) {
            block->ref_count--;
            const auto mit = key_to_lru_it_.find(key);
            const bool still_mapped =
                mit != key_to_lru_it_.end() && *(mit->second) == block;
            if (block->ref_count == 0 && !still_mapped) {
                block->key_.clear();
                block->ResetRank();
            }
            return;
        }
    }
}

bool LocalHotCache::hasActiveBlockForKeyLocked(const std::string& key) const {
    for (const auto& owned_block : blocks_) {
        const HotMemBlock* block = owned_block.get();
        if (block && block->ref_count > 0 && block->key_ == key) {
            return true;
        }
    }
    return false;
}

bool LocalHotCache::removeHotKeyLocked(const std::string& key) {
    auto it = key_to_lru_it_.find(key);
    if (it == key_to_lru_it_.end()) {
        return false;
    }

    auto* block = *(it->second);
    lru_queue_.erase(it->second);
    key_to_lru_it_.erase(it);

    if (block->ref_count == 0) {
        block->key_.clear();
    }
    block->ResetRank();
    lru_queue_.push_back(block);

    return true;
}

bool LocalHotCache::RemoveHotKey(const std::string& key) {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);

    key_generation_[key]++;
    drainDeferredTouches();

    const bool removed = removeHotKeyLocked(key);
    if (removed) {
        VLOG(2) << "Removed hot key: " << key << " from hot cache";
    }
    return removed;
}

size_t LocalHotCache::RemoveHotKeys(const std::vector<std::string>& keys) {
    if (keys.empty()) {
        return 0;
    }

    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    drainDeferredTouches();

    size_t removed = 0;
    for (const auto& key : keys) {
        key_generation_[key]++;
        if (removeHotKeyLocked(key)) {
            ++removed;
        }
    }
    return removed;
}

size_t LocalHotCache::RemoveHotKeysByPrefixes(const PrefixMatcher& matcher) {
    if (matcher.Empty()) return 0;
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    BumpCacheEpoch();
    size_t removed = 0;
    for (auto it = key_to_lru_it_.begin(); it != key_to_lru_it_.end();) {
        const auto current = it++;
        if (matcher.Matches(current->first)) {
            removeHotKeyLocked(current->first);
            ++removed;
        }
    }
    return removed;
}

size_t LocalHotCache::RemoveHotKeysByRegex(const std::string& regex_pattern) {
    std::regex pattern;
    try {
        pattern = std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "RemoveHotKeysByRegex: invalid pattern: " << regex_pattern
                   << ", error: " << e.what();
        return 0;
    }

    std::vector<std::string> matching_keys;
    {
        std::shared_lock<std::shared_mutex> lk(lru_mutex_);
        matching_keys.reserve(key_to_lru_it_.size());
        for (const auto& [key, _] : key_to_lru_it_) {
            if (std::regex_search(key, pattern)) {
                matching_keys.emplace_back(key);
            }
        }
    }

    if (matching_keys.empty()) {
        return 0;
    }

    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    drainDeferredTouches();

    size_t removed = 0;
    for (const auto& key : matching_keys) {
        key_generation_[key]++;
        if (removeHotKeyLocked(key)) {
            ++removed;
        }
    }
    return removed;
}

size_t LocalHotCache::RemoveAllHotKeys() {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    BumpCacheEpoch();

    std::vector<std::string> keys;
    keys.reserve(key_to_lru_it_.size());
    for (const auto& [key, _] : key_to_lru_it_) {
        keys.emplace_back(key);
    }

    size_t removed = 0;
    for (const auto& key : keys) {
        if (removeHotKeyLocked(key)) {
            ++removed;
        }
    }
    key_generation_.clear();
    return removed;
}

void LocalHotCache::BumpKeyGeneration(const std::string& key) {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    key_generation_[key]++;
}

void LocalHotCache::BumpKeyGenerations(const std::vector<std::string>& keys) {
    if (keys.empty()) {
        return;
    }

    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    for (const auto& key : keys) {
        key_generation_[key]++;
    }
}

void LocalHotCache::BumpCacheEpoch() {
    cache_epoch_.store(NextCacheEpoch(), std::memory_order_relaxed);
}

void LocalHotCache::Clear() {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);
    BumpCacheEpoch();

    std::vector<std::string> keys;
    keys.reserve(key_to_lru_it_.size());
    for (const auto& [key, _] : key_to_lru_it_) {
        keys.emplace_back(key);
    }

    for (const auto& key : keys) {
        removeHotKeyLocked(key);
    }
    key_generation_.clear();
}

HotCachePutToken LocalHotCache::AcquirePutToken(const std::string& key) {
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    return getPutTokenLocked(key);
}

std::vector<HotCachePutToken> LocalHotCache::AcquirePutTokens(
    const std::vector<std::string>& keys) {
    std::vector<HotCachePutToken> tokens;
    tokens.reserve(keys.size());
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    for (const auto& key : keys) tokens.push_back(getPutTokenLocked(key));
    return tokens;
}

HotCachePutToken LocalHotCache::getPutTokenLocked(
    const std::string& key) const {
    HotCachePutToken token;
    token.cache_epoch = cache_epoch_.load(std::memory_order_relaxed);
    auto it = key_generation_.find(key);
    token.key_generation = (it != key_generation_.end()) ? it->second : 0;
    return token;
}

bool LocalHotCache::isPutTokenValidLocked(const std::string& key,
                                          const HotCachePutToken& token) const {
    if (token.cache_epoch != cache_epoch_.load(std::memory_order_relaxed)) {
        return false;
    }
    auto it = key_generation_.find(key);
    const uint64_t current_gen = (it != key_generation_.end()) ? it->second : 0;
    return token.key_generation == current_gen;
}

bool LocalHotCache::IsPutTokenValid(const std::string& key,
                                    const HotCachePutToken& token) const {
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    return isPutTokenValidLocked(key, token);
}

bool LocalHotCache::TouchHotKey(const std::string& key) {
    return TouchHotKey(key, 0, 0);
}

bool LocalHotCache::TouchHotKey(const std::string& key, uint64_t epoch,
                                uint32_t prefix_pos) {
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    auto it = key_to_lru_it_.find(key);
    if (it == key_to_lru_it_.end()) {
        return false;
    }
    auto* blk = *(it->second);
    if (blk) {
        RecordTouch(blk, epoch, prefix_pos);
    }
    return true;
}

HotMemBlock* LocalHotCache::GetFreeBlock() { return TryGetFreeBlock(); }

HotMemBlock* LocalHotCache::TryGetFreeBlock(uint64_t epoch,
                                            uint32_t prefix_pos) {
    std::unique_lock<std::shared_mutex> lk(lru_mutex_);

    // Drain deferred LRU touches before scanning for victims
    drainDeferredTouches();

    if (lru_queue_.empty()) {
        return nullptr;
    }

    const auto stamp =
        (epoch || prefix_pos)
            ? MakeTouchStamp(epoch ? epoch : NextTouchEpoch(), prefix_pos)
            : 0;
    // Find the first block from the tail that is not in use
    auto victim_it = lru_queue_.end();
    for (auto it = lru_queue_.rbegin(); it != lru_queue_.rend(); ++it) {
        // A fast worker may already have published a shallower batch member.
        if (stamp && (*it)->rank_stamp >= stamp) break;
        if ((*it)->ref_count == 0) {
            // Convert reverse iterator to forward iterator
            victim_it = std::next(it).base();
            break;
        }
    }

    // If all blocks are in use, cannot reuse any block
    if (victim_it == lru_queue_.end()) {
        return nullptr;
    }

    auto* victim = *victim_it;
    // Carry the reservation rank on the detached block across worker handoff.
    victim->ResetRank(stamp);

    // If victim was bound to an old key, remove the old mapping BEFORE erasing
    // victim_it from lru_queue_ so key_to_lru_it_'s stored iterator remains
    // valid during comparison.
    if (!victim->key_.empty()) {
        auto it_map = key_to_lru_it_.find(victim->key_);
        if (it_map != key_to_lru_it_.end() && it_map->second == victim_it) {
            key_to_lru_it_.erase(it_map);
        }
        victim->key_.clear();
    }

    // Remove from LRU list completely (detach)
    lru_queue_.erase(victim_it);

    // Now this block is exclusively owned by the caller.
    // It is detached from the cache structure.
    victim->ref_count = 0;

    return victim;
}

void LocalHotCache::drainDeferredTouches() {
    // Caller must hold exclusive lock on lru_mutex_.
    // Splicing preserves the iterators held in key_to_lru_it_.
    std::vector<decltype(lru_queue_)::iterator> touched;
    for (auto it = lru_queue_.begin(); it != lru_queue_.end();) {
        auto* blk = *it;
        auto pending =
            blk->pending_touch_stamp.exchange(0, std::memory_order_relaxed);
        if (blk->accessed.exchange(false, std::memory_order_relaxed) ||
            pending) {
            if (!pending) pending = MakeTouchStamp(NextTouchEpoch(), 0);
            blk->rank_stamp = std::max(blk->rank_stamp, pending);
            touched.push_back(it++);
        } else {
            ++it;
        }
    }
    if (!touched.empty()) {
        std::stable_sort(touched.begin(), touched.end(), [](auto a, auto b) {
            return (*a)->rank_stamp > (*b)->rank_stamp;
        });
        decltype(lru_queue_) ordered;
        for (auto it : touched) ordered.splice(ordered.end(), lru_queue_, it);
        lru_queue_.merge(ordered, [](auto* a, auto* b) {
            return a->rank_stamp > b->rank_stamp;
        });
    }
    if (next_touch_epoch_.load(std::memory_order_relaxed) >= kMaxTouchEpoch ||
        (!lru_queue_.empty() &&
         (lru_queue_.front()->rank_stamp >> 24) >= kMaxTouchEpoch)) {
        rebaseTouchEpochsLocked();
    }
}

void LocalHotCache::rebaseTouchEpochsLocked() {
    uint64_t next_epoch = 1;
    uint64_t prev_stamp = 0;
    uint64_t current_epoch = 0;
    for (auto it = lru_queue_.rbegin(); it != lru_queue_.rend(); ++it) {
        auto* blk = *it;
        if (blk->key_.empty() || blk->rank_stamp == 0) {
            blk->rank_stamp = 0;
            continue;
        }
        const uint64_t old_stamp = blk->rank_stamp;
        const uint32_t low_bits =
            static_cast<uint32_t>(old_stamp & kMaxPrefixPos);
        if (current_epoch == 0 || (old_stamp >> 24) != (prev_stamp >> 24)) {
            current_epoch = next_epoch++;
        }
        prev_stamp = old_stamp;
        blk->rank_stamp = (current_epoch << 24) | low_bits;
    }
    const uint64_t detached_epoch = next_epoch;
    bool any_detached_pending = false;
    for (auto& owned : blocks_) {
        auto pending =
            owned->pending_touch_stamp.load(std::memory_order_relaxed);
        if (pending != 0) {
            const uint32_t low_bits =
                static_cast<uint32_t>(pending & kMaxPrefixPos);
            owned->pending_touch_stamp.store((detached_epoch << 24) | low_bits,
                                             std::memory_order_relaxed);
            any_detached_pending = true;
        }
    }
    if (any_detached_pending) {
        ++next_epoch;
    }
    next_touch_epoch_.store(next_epoch, std::memory_order_relaxed);
}

size_t LocalHotCache::GetCacheSize() const {
    std::shared_lock<std::shared_mutex> lk(lru_mutex_);
    return lru_queue_.size();
}

size_t LocalHotCache::GetBlockOffset(const void* addr) const {
    if (!bulk_memory_standard_ || !addr) return SIZE_MAX;
    auto base = reinterpret_cast<uintptr_t>(bulk_memory_standard_);
    auto target = reinterpret_cast<uintptr_t>(addr);
    if (target < base || target >= base + bulk_memory_size_) return SIZE_MAX;
    return static_cast<size_t>(target - base);
}

constexpr size_t kDefaultHotCacheWorkers = 2;

LocalHotCacheHandler::LocalHotCacheHandler(
    std::shared_ptr<LocalHotCache> hot_cache, size_t num_worker_threads,
    size_t max_queue_capacity)
    : hot_cache_(hot_cache),
      max_queue_capacity_(max_queue_capacity),
      shutdown_(false) {
    size_t workers =
        (num_worker_threads > 0) ? num_worker_threads : kDefaultHotCacheWorkers;

    // Start worker threads
    workers_.reserve(workers);
    for (size_t i = 0; i < workers; ++i) {
        workers_.emplace_back(&LocalHotCacheHandler::workerThread, this);
    }
}

LocalHotCacheHandler::~LocalHotCacheHandler() {
    // Signal shutdown
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        shutdown_ = true;
    }
    queue_cv_.notify_all();

    // Wait for all workers to finish
    for (auto& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
}

bool LocalHotCacheHandler::SubmitPutTask(const std::string& key,
                                         const Slice& slice,
                                         HotCachePutToken token) {
    return SubmitPutTask(key, slice, token, 0, 0);
}

bool LocalHotCacheHandler::SubmitPutTask(const std::string& key,
                                         const Slice& slice,
                                         HotCachePutToken token, uint64_t epoch,
                                         uint32_t prefix_pos) {
    if (!hot_cache_) {
        return false;
    }

    if (slice.ptr == nullptr || slice.size == 0) {
        return false;
    }

    // Optimization: if key exists, just touch LRU to avoid data copy
    if (hot_cache_->TouchHotKey(key, epoch, prefix_pos)) {
        return true;
    }

    // Check queue capacity before copy
    if (max_queue_capacity_ > 0) {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (task_queue_.size() >= max_queue_capacity_) {
            LOG_EVERY_N(WARNING, 100)
                << "Hot cache task queue full (" << task_queue_.size()
                << "), dropping key: " << key;
            return false;
        }
    }

    // Try to get a free block (may evict from LRU tail)
    HotMemBlock* block = hot_cache_->TryGetFreeBlock(epoch, prefix_pos);
    if (!block) {
        VLOG(1) << "No eligible hot cache block for key: " << key;
        return false;
    }

    // Check size compatibility against the block's physical capacity.
    // block->size carries the *logical* length of the last object stored in
    // the block (set below and relied upon as the object length on the read
    // path), and GetFreeBlock() does not reset it on reuse. Comparing against
    // block->size would therefore reject any object larger than the previous
    // one a recycled block happened to hold, permanently shrinking the block's
    // usable capacity. The true capacity is the fixed block size.
    if (slice.size > hot_cache_->GetBlockSize()) {
        // Slice too big for block, return block to pool
        block->key_.clear();
        hot_cache_->PutHotKey(block);
        return false;
    }

    // Copy data directly into the block (No Lock held here!)
    // This is the only copy operation: Source -> Block
    std::memcpy(block->addr, slice.ptr, slice.size);
    block->size = slice.size;
    block->key_ = key;  // Set key for insertion

    HotCachePutTask task(key, slice, block, hot_cache_, token);

    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (shutdown_) {
            // Must return block to avoid leak
            block->key_.clear();
            hot_cache_->PutHotKey(block);
            LOG(WARNING)
                << "Attempting to submit task to shutdown LocalHotCacheHandler";
            return false;
        }
        task_queue_.push(std::move(task));
    }
    queue_cv_.notify_one();
    return true;
}

void LocalHotCacheHandler::workerThread() {
    VLOG(2) << "LocalHotCacheHandler worker thread started";

    while (true) {
        HotCachePutTask task;

        // Wait for task or shutdown signal
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            while (!shutdown_ && task_queue_.empty()) {
                queue_cv_.wait(lock);
            }

            if (shutdown_ && task_queue_.empty()) {
                break;
            }

            if (!task_queue_.empty()) {
                task = std::move(task_queue_.front());
                task_queue_.pop();
            }
        }

        // Execute the task if we have one
        if (task.hot_cache && task.block) {
            try {
                // Validate token and publish atomically: a Remove/Bump that
                // races after the check can no longer resurrect a stale fill.
                if (task.hot_cache->PutHotKey(task.block, task.token)) {
                    VLOG(2) << "Put task completed: " << task.key;
                } else {
                    VLOG(2) << "Put task skipped or cancelled: " << task.key;
                }
            } catch (const std::exception& e) {
                LOG(ERROR) << "Exception during async hot cache put for key "
                           << task.key << ": " << e.what();
                // Ensure block is returned to pool on exception
                // Clear key to force return-to-pool behavior
                task.block->key_.clear();
                task.hot_cache->PutHotKey(task.block);
            }
        }
    }

    VLOG(2) << "LocalHotCacheHandler worker thread exiting";
}
}  // namespace mooncake
