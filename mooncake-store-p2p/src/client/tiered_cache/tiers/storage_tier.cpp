#include <glog/logging.h>

#include <chrono>
#include <cstring>
#include <exception>

#include "client/tiered_cache/tiers/storage_tier.h"
#include "client/tiered_cache/tiered_backend.h"
#include "client/tiered_cache/copier_registry.h"
#include "common/client_buffer_allocation.h"
#include "common/utils.h"
#include "environ.h"
#include "environment_variables.h"

namespace mooncake {

namespace {

tl::expected<v1::BucketStorageConfig, ErrorCode> ParseStorageConfig(
    const Json::Value& tier_config) {
    auto backend_type =
        GetEnvStringOr("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                       "bucket_storage_backend");
    if (backend_type != "bucket_storage_backend" &&
        backend_type != "file_per_key_storage_backend" &&
        backend_type != "offset_allocator_storage_backend") {
        LOG(ERROR) << "Unknown storage backend.";
        backend_type = "bucket_storage_backend";
    }
    if (tier_config.isMember("storage_backend_type")) {
        const auto type = tier_config["storage_backend_type"].asString();
        if (type == "bucket_storage_backend" ||
            type == "file_per_key_storage_backend") {
            backend_type = type;
        } else {
            LOG(WARNING) << "Unknown storage_backend_type: " << type
                         << ", keeping current value";
        }
    }
    if (backend_type != "bucket_storage_backend") {
        LOG(ERROR) << "StorageTier only supports bucket storage backend. "
                      "Check MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR "
                      "or the storage_backend_type field in tier config.";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    v1::BucketStorageConfig config;
    config.storage_filepath = GetEnvStringOr(
        "MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", config.storage_filepath);

    using StorageVariables = FileStorageEnvironmentVariables;
    using BucketVariables = BucketBackendEnvironmentVariables;
    config.total_keys_limit =
        Environ::ReadOr(StorageVariables::MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT,
                        config.total_keys_limit);
    config.total_size_limit = Environ::ReadOr(
        StorageVariables::MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES,
        config.total_size_limit);
    config.bucket_keys_limit =
        Environ::ReadOr(BucketVariables::MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT,
                        config.bucket_keys_limit);
    config.bucket_size_limit = Environ::ReadOr(
        BucketVariables::MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES,
        config.bucket_size_limit);

    if (tier_config.isMember("storage_filepath")) {
        config.storage_filepath = tier_config["storage_filepath"].asString();
    }
    if (tier_config.isMember("total_size_limit")) {
        const auto& node = tier_config["total_size_limit"];
        if (node.isString()) {
            config.total_size_limit =
                static_cast<int64_t>(string_to_byte_size(node.asString()));
        } else if (node.isIntegral()) {
            config.total_size_limit = node.asInt64();
        } else {
            LOG(WARNING) << "total_size_limit has unexpected type, ignored";
        }
    }
    if (tier_config.isMember("bucket_size_limit")) {
        const auto& node = tier_config["bucket_size_limit"];
        if (node.isString()) {
            config.bucket_size_limit =
                static_cast<int64_t>(string_to_byte_size(node.asString()));
        } else if (node.isIntegral()) {
            config.bucket_size_limit = node.asInt64();
        } else {
            LOG(WARNING) << "bucket_size_limit has unexpected type, ignored";
        }
    }
    if (tier_config.isMember("bucket_keys_limit")) {
        const auto& node = tier_config["bucket_keys_limit"];
        if (node.isIntegral()) {
            config.bucket_keys_limit = node.asInt64();
        } else {
            LOG(WARNING) << "bucket_keys_limit has unexpected type, ignored";
        }
    }
    if (config.bucket_keys_limit <= 0 || config.bucket_size_limit <= 0) {
        LOG(ERROR) << "Bucket size and key limits must be greater than zero";
        // The previous backend factory surfaced invalid bucket limits through
        // StorageTier::Init's INTERNAL_ERROR path.
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return config;
}

}  // namespace

namespace v1 {

tl::expected<int64_t, ErrorCode> SelectBucketForEviction(
    const BucketStorageBackend& backend) {
    const auto buckets = backend.GetBucketStats();
    if (buckets.empty()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    constexpr float kFragmentationThreshold = 0.5f;
    int64_t best_fragmented = -1;
    for (const auto& bucket : buckets) {
        if (bucket.total_keys == 0) continue;
        const float fragmentation =
            1.0f - static_cast<float>(bucket.valid_keys) / bucket.total_keys;
        if (fragmentation > kFragmentationThreshold &&
            (best_fragmented == -1 || bucket.bucket_id < best_fragmented)) {
            best_fragmented = bucket.bucket_id;
        }
    }
    if (best_fragmented != -1) {
        LOG(INFO) << "Selected fragmented bucket " << best_fragmented
                  << " for eviction";
        return best_fragmented;
    }
    const int64_t oldest_bucket = buckets.front().bucket_id;
    LOG(INFO) << "Selected oldest bucket " << oldest_bucket << " for eviction";
    return oldest_bucket;
}

}  // namespace v1

void StorageTier::CleanStoragePath() {
    namespace fs = std::filesystem;
    // This is best-effort cleanup and is invoked from StorageTier's destructor,
    // which is implicitly noexcept. Wrap the whole body so that no exception
    // (filesystem_error from iteration, bad_alloc, ...) can escape into the
    // destructor and trip std::terminate().
    try {
        const std::string& path = storage_config_.storage_filepath;
        if (path.empty()) {
            LOG(WARNING) << "CleanStoragePath: storage path is empty, skipping";
            return;
        }

        // Refuse to wipe dangerous paths. Requiring an absolute, non-root
        // directory rejects "", ".", ".." and any relative path, so a
        // misconfigured storage_filepath cannot wipe the current working
        // directory, its parent, or the filesystem root.
        const fs::path normalized = fs::path(path).lexically_normal();
        if (!normalized.is_absolute() || normalized == normalized.root_path()) {
            LOG(ERROR) << "CleanStoragePath: refusing to clean unsafe path "
                          "(must be an absolute, non-root directory): "
                       << path;
            return;
        }

        std::error_code ec;
        const bool exists = fs::exists(normalized, ec);
        if (ec) {
            LOG(ERROR) << "CleanStoragePath: failed to stat " << path
                       << ", error: " << ec.message();
            return;
        }
        if (!exists) {
            return;
        }
        const bool is_directory = fs::is_directory(normalized, ec);
        if (ec) {
            LOG(ERROR) << "CleanStoragePath: failed to inspect " << path
                       << ", error: " << ec.message();
            return;
        }
        if (!is_directory) {
            LOG(WARNING) << "CleanStoragePath: not a directory, skipping: "
                         << path;
            return;
        }

        // Snapshot entries first so removal does not invalidate the iterator.
        // Use the non-throwing increment(ec) overload: a range-based for loop
        // would call the throwing operator++(), which ignores the ec passed to
        // the constructor and raises filesystem_error if the directory changes
        // mid-traversal.
        std::vector<fs::path> entries;
        for (fs::directory_iterator it(normalized, ec), end; !ec && it != end;
             it.increment(ec)) {
            entries.push_back(it->path());
        }
        if (ec) {
            LOG(ERROR) << "CleanStoragePath: failed to iterate " << path
                       << ", error: " << ec.message();
        }

        size_t removed = 0;
        for (const auto& entry : entries) {
            std::error_code rm_ec;
            fs::remove_all(entry, rm_ec);
            if (rm_ec) {
                LOG(ERROR) << "CleanStoragePath: failed to remove " << entry
                           << ", error: " << rm_ec.message();
            } else {
                ++removed;
            }
        }
        LOG(INFO) << "CleanStoragePath: wiped storage path " << path
                  << ", removed " << removed << " top-level entries";
    } catch (const std::exception& e) {
        LOG(ERROR) << "CleanStoragePath: unexpected exception, skipping: "
                   << e.what();
    } catch (...) {
        LOG(ERROR) << "CleanStoragePath: unexpected non-standard exception, "
                      "skipping";
    }
}

StorageTier::StorageTier(UUID tier_id, const std::vector<std::string>& tags,
                         size_t capacity)
    : tier_id_(tier_id), tags_(tags), capacity_(capacity) {}

void StorageTier::FreeStagingMemory(char* ptr) {
    if (ptr) {
        free_memory("", ptr);
    }
}

StorageTier::~StorageTier() {
    // Stop flush thread
    stop_flush_thread_.store(true);
    flush_trigger_cv_.notify_all();
    if (flush_thread_.joinable()) {
        flush_thread_.join();
    }

    // Discard any pending data rather than blocking on I/O.
    // As a cache, we can tolerate data loss.
    {
        std::unique_lock<std::mutex> lock(batch_mutex_);
        if (!pending_batch_.empty()) {
            LOG(INFO) << "StorageTier dtor: Discarding "
                      << pending_batch_.size() << " pending items.";
            pending_batch_.clear();
            pending_batch_size_.store(0);
        }
    }

    if (staging_allocator_) {
        size_t allocated_size = staging_allocator_->size();
        if (allocated_size > 0) {
            LOG(WARNING) << "StorageTier " << tier_id_
                         << " is being destroyed with " << allocated_size
                         << " bytes still pinned in the staging pool. Waiting "
                            "for buffers to be released...";

            constexpr int kCheckIntervalMs = 100;
            int log_counter = 0;
            while (allocated_size > 0) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(kCheckIntervalMs));
                allocated_size = staging_allocator_->size();
                if (++log_counter == 10 && allocated_size > 0) {
                    LOG(INFO) << "StorageTier " << tier_id_ << " waiting for "
                              << allocated_size
                              << " bytes to be released from staging pool...";
                    log_counter = 0;
                }
            }
        }
    }

    staging_allocator_.reset();
    staging_memory_.reset();

    // P2P tiered cache treats SSD as ephemeral: wipe the storage path on exit
    // so nothing is left behind for the next run. Wipe while the backend is
    // still alive (CleanStoragePath unlinks the files), then destroy it so its
    // worker threads stop and file handles close, releasing the inodes. Scoped
    // to the P2P path only (centralized FileStorage is unaffected).
    if (storage_backend_) {
        CleanStoragePath();
        storage_backend_.reset();
    }
}

tl::expected<void, ErrorCode> StorageTier::Init(TieredBackend* backend,
                                                TransferEngine* engine) {
    return Init(backend, engine, Json::Value{});
}

tl::expected<void, ErrorCode> StorageTier::Init(
    TieredBackend* backend, TransferEngine* engine,
    const Json::Value& tier_config) {
    static_cast<void>(engine);
    backend_ = backend;
    try {
        auto config = ParseStorageConfig(tier_config);
        if (!config) {
            return tl::make_unexpected(config.error());
        }
        storage_config_ = std::move(config.value());

        if (!tier_config.isNull()) {
            if (tier_config.isMember("staging_buffer_capacity")) {
                const auto& node = tier_config["staging_buffer_capacity"];
                staging_buffer_capacity_ =
                    node.isString() ? static_cast<size_t>(
                                          string_to_byte_size(node.asString()))
                                    : static_cast<size_t>(node.asUInt64());
            }
            if (tier_config.isMember("batch_size_threshold")) {
                const auto& node = tier_config["batch_size_threshold"];
                batch_size_threshold_ =
                    node.isString() ? static_cast<size_t>(
                                          string_to_byte_size(node.asString()))
                                    : static_cast<size_t>(node.asUInt64());
            }
            if (tier_config.isMember("batch_count_threshold")) {
                batch_count_threshold_ = static_cast<size_t>(
                    tier_config["batch_count_threshold"].asUInt64());
            }
        }

        constexpr size_t kStagingAlignment = 64;
        staging_memory_.reset(
            static_cast<char*>(allocate_buffer_allocator_memory(
                staging_buffer_capacity_, "", kStagingAlignment)));
        if (!staging_memory_) {
            LOG(ERROR) << "Failed to preallocate storage staging pool, size="
                       << staging_buffer_capacity_;
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        std::string segment_name = "storage_tier_staging_" +
                                   std::to_string(tier_id_.first) + "-" +
                                   std::to_string(tier_id_.second);
        staging_allocator_ = std::make_shared<OffsetBufferAllocator>(
            segment_name, reinterpret_cast<uintptr_t>(staging_memory_.get()),
            staging_buffer_capacity_, segment_name);

        storage_backend_ =
            std::make_shared<v1::BucketStorageBackend>(storage_config_);

        // P2P tiered cache treats SSD as a purely ephemeral tier: wipe any
        // leftover contents from a previous run on startup, before the backend
        // scans the path. This is scoped to the P2P path only; the centralized
        // FileStorage path keeps its persist/recover-across-restart behavior.
        CleanStoragePath();

        auto init_res = storage_backend_->Init();
        if (!init_res) {
            LOG(ERROR) << "Failed to init storage backend: "
                       << init_res.error();
            return init_res;
        }

        // Start background flush thread
        flush_thread_ = std::thread(&StorageTier::FlushWorker, this);

    } catch (const std::exception& e) {
        LOG(ERROR) << "Exception during StorageTier init: " << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    LOG(INFO) << "StorageTier initialized successfully. staging_pool_size="
              << staging_buffer_capacity_;
    return {};
}

tl::expected<void, ErrorCode> StorageTier::Allocate(size_t size,
                                                    DataSource& data) {
    // Check capacity before allocation (pending + persisted)
    size_t current_usage = GetUsage();
    if (capacity_ > 0 && current_usage + size > capacity_) {
        size_t needed = (current_usage + size) - capacity_;
        VLOG(1) << "StorageTier capacity exceeded: usage=" << current_usage
                << ", requested=" << size << ", capacity=" << capacity_
                << ", need to free=" << needed;

        // Try to evict buckets to free up enough space
        auto evict_res = TriggerBucketEviction(needed);
        if (evict_res.has_value()) {
            size_t freed = evict_res.value();
            // Recheck capacity after eviction
            current_usage = GetUsage();
            if (current_usage + size <= capacity_) {
                LOG(INFO) << "Successfully freed " << freed
                          << " bytes via bucket eviction, new usage="
                          << current_usage;
            } else {
                LOG(WARNING) << "Freed " << freed
                             << " bytes but still insufficient space (usage="
                             << current_usage << ", requested=" << size
                             << ", capacity=" << capacity_ << ")";
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            LOG(WARNING) << "Failed to evict buckets: " << evict_res.error();
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
    }

    if (!staging_allocator_) {
        LOG(ERROR) << "StorageTier staging allocator is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (size > staging_buffer_capacity_) {
        LOG(WARNING) << "Requested staging buffer exceeds configured local "
                        "buffer pool: requested="
                     << size << ", pool_capacity=" << staging_buffer_capacity_;
        return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
    }

    auto staging_handle = staging_allocator_->allocate(size);
    if (!staging_handle) {
        LOG(WARNING) << "Failed to allocate " << size
                     << " bytes from storage staging pool. largest_free_region="
                     << staging_allocator_->getLargestFreeRegion()
                     << ", pool_capacity=" << staging_buffer_capacity_
                     << ", pool_usage=" << staging_allocator_->size();
        return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
    }

    data.buffer = std::make_unique<StorageBuffer>(std::move(staging_handle),
                                                  storage_backend_.get());
    data.type = MemoryType::NVME;

    return {};
}

tl::expected<void, ErrorCode> StorageTier::Free(DataSource data) {
    if (!data.buffer) return {};

    auto* staging = static_cast<StorageBuffer*>(data.buffer.get());
    if (!staging) return {};

    size_t size = staging->size();
    std::string key = staging->GetKey();

    {
        std::unique_lock<std::mutex> lock(batch_mutex_);

        // Wait for any in-progress flush referencing this buffer.
        // State changes happen under batch_mutex_, so no TOCTOU race.
        flush_cv_.wait(lock, [staging] { return !staging->IsFlushing(); });

        if (!key.empty()) {
            auto it = pending_batch_.find(key);
            if (it != pending_batch_.end() && it->second == staging) {
                pending_batch_.erase(it);
                pending_batch_size_.fetch_sub(size);
                VLOG(1) << "Removed key " << key
                        << " from pending batch (Freed explicitly)";
                return {};
            }
        }
    }

    // Not in pending batch — update persisted accounting if needed
    if (staging->IsPersisted()) {
        persisted_live_data_bytes_.fetch_sub(size, std::memory_order_acq_rel);
        VLOG(1) << "Freed persisted live data for key " << key
                << ", size=" << size;

        // Mark key as deleted for fragmentation tracking
        if (storage_backend_) {
            auto mark_res = storage_backend_->MarkKeyDeleted(key);
            if (!mark_res) {
                LOG(WARNING) << "Failed to mark key " << key
                             << " as deleted: " << mark_res.error();
            }
        }
    }

    return {};
}

tl::expected<void, ErrorCode> StorageTier::Commit(std::string_view key,
                                                  const DataSource& data) {
    auto* staging = static_cast<StorageBuffer*>(data.buffer.get());
    if (!staging) {
        LOG(ERROR) << "Invalid buffer type for StorageTier commit";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    {
        std::unique_lock<std::mutex> lock(batch_mutex_);

        // Add to pending batch
        staging->SetKey(key);
        pending_batch_.emplace(key, staging);
        pending_batch_size_.fetch_add(staging->size());

        // Check thresholds for async flush trigger
        const size_t batch_size = pending_batch_.size();
        if (batch_size >= batch_count_threshold_ ||
            pending_batch_size_.load() >= batch_size_threshold_) {
            flush_requested_.store(true);
            flush_trigger_cv_.notify_one();
        }
    }

    return {};
}

tl::expected<void, ErrorCode> StorageTier::Flush() { return FlushInternal(); }

void StorageTier::FlushWorker() {
    while (!stop_flush_thread_.load()) {
        std::unique_lock<std::mutex> lock(flush_trigger_mutex_);
        flush_trigger_cv_.wait(lock, [this] {
            return flush_requested_.load() || stop_flush_thread_.load();
        });

        if (stop_flush_thread_.load()) break;

        flush_requested_.store(false);
        lock.unlock();

        // Execute flush
        auto result = FlushInternal();
        if (!result.has_value()) {
            LOG(ERROR) << "Background flush failed: " << result.error();
        }
    }
}

tl::expected<void, ErrorCode> StorageTier::FlushInternal() {
    std::unordered_map<std::string, StorageBuffer*> snapshot;
    std::unordered_map<std::string, std::vector<Slice>> batch_to_write;
    size_t batch_total_size = 0;

    // 1. Snapshot under lock: mark flushing, swap out pending batch
    {
        std::unique_lock<std::mutex> lock(batch_mutex_);
        if (pending_batch_.empty()) return {};

        snapshot.swap(pending_batch_);
        pending_batch_size_.store(0);

        batch_to_write.reserve(snapshot.size());
        for (const auto& kv : snapshot) {
            kv.second->SetFlushing(true);
            batch_to_write[kv.first] = {kv.second->ToSlice()};
            batch_total_size += kv.second->size();
        }
    }

    // 2. IO without lock
    auto res = storage_backend_->BatchOffload(batch_to_write);

    // 3. Finalize under lock: update state and notify waiters
    {
        std::unique_lock<std::mutex> lock(batch_mutex_);

        if (!res) {
            LOG(ERROR) << "Flush failed: " << res.error();
            // Known V1 limitation: physical space/quota exhaustion does not
            // trigger bucket reclaim here. Deleted keys lower live usage but
            // leave files behind, so Allocate may never trigger eviction and
            // these pending writes can eventually exhaust the staging pool.
            // Intentionally deferred: retire V1 after V2 validation/deployment.
            // Restore pending entries on failure
            for (auto& kv : snapshot) {
                kv.second->SetFlushing(false);
                pending_batch_[kv.first] = kv.second;
                pending_batch_size_.fetch_add(kv.second->size());
            }
            flush_cv_.notify_all();
            return tl::make_unexpected(res.error());
        }

        for (auto& kv : snapshot) {
            kv.second->Persist();  // Releases staging memory
            kv.second->SetFlushing(false);
        }
        persisted_live_data_bytes_.fetch_add(batch_total_size);
    }
    flush_cv_.notify_all();

    return {};
}

size_t StorageTier::GetCapacity() const {
    // Use configured capacity if set, otherwise use config default
    if (capacity_ > 0) {
        return capacity_;
    }
    // Fallback to storage backend config
    if (storage_backend_) {
        return storage_config_.total_size_limit;
    }
    return 1024ULL * 1024 * 1024 * 1024;  // 1TB fallback
}

size_t StorageTier::GetUsage() const {
    // Total usage = live bytes already persisted in the backend + all bytes
    // currently reserved from the staging pool, including uncommitted
    // allocations.
    const size_t staging_usage =
        staging_allocator_ ? staging_allocator_->size() : 0;
    return persisted_live_data_bytes_.load() + staging_usage;
}

tl::expected<size_t, ErrorCode> StorageTier::TriggerBucketEviction(
    size_t target_free_size) {
    if (!storage_backend_) {
        LOG(ERROR) << "Storage backend not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto* bucket_backend = storage_backend_.get();

    size_t total_freed = 0;
    constexpr int MAX_EVICTION_ATTEMPTS = 10;  // Prevent infinite loop
    int attempts = 0;

    // If target_free_size is 0, evict just one bucket
    if (target_free_size == 0) {
        auto select_res = v1::SelectBucketForEviction(*bucket_backend);
        if (!select_res) {
            LOG(ERROR) << "Failed to select bucket for eviction: "
                       << select_res.error();
            return tl::make_unexpected(select_res.error());
        }

        int64_t bucket_id = select_res.value();

        // Snapshot the bucket's keys BEFORE the physical eviction so high-level
        // metadata can be synchronized afterwards (see NotifyBucketEviction).
        std::vector<std::string> evicted_keys;
        if (auto keys_res =
                bucket_backend->GetBucketKeys(bucket_id, evicted_keys);
            !keys_res) {
            LOG(WARNING) << "Failed to snapshot keys for bucket " << bucket_id
                         << " before eviction: " << keys_res.error();
        }

        auto evict_res = bucket_backend->EvictBucket(bucket_id);
        if (!evict_res) {
            LOG(ERROR) << "Failed to evict bucket " << bucket_id << ": "
                       << evict_res.error();
            return tl::make_unexpected(evict_res.error());
        }

        total_freed = evict_res.value();

        // Synchronize high-level state: release the per-key AllocationHandles
        // (whose destruction performs the symmetric persisted_live_data_bytes_
        // decrement via Free) and clear scheduler/Master state. This replaces a
        // direct fetch_sub here, which would otherwise double-count against the
        // per-key Free path and underflow the byte counter.
        if (backend_ && !evicted_keys.empty()) {
            backend_->NotifyBucketEviction(evicted_keys, tier_id_);
        }

        LOG(INFO) << "Evicted 1 bucket, freed " << total_freed << " bytes";
        return total_freed;
    }

    // Loop until we free enough space or run out of buckets
    while (total_freed < target_free_size && attempts < MAX_EVICTION_ATTEMPTS) {
        auto select_res = v1::SelectBucketForEviction(*bucket_backend);
        if (!select_res) {
            // No more buckets to evict
            if (total_freed > 0) {
                LOG(WARNING)
                    << "Freed " << total_freed << " bytes but target was "
                    << target_free_size << " bytes (no more buckets)";
                return total_freed;
            }
            LOG(ERROR) << "Failed to select bucket for eviction: "
                       << select_res.error();
            return tl::make_unexpected(select_res.error());
        }

        int64_t bucket_id = select_res.value();

        // Snapshot the bucket's keys BEFORE the physical eviction so high-level
        // metadata can be synchronized afterwards (see NotifyBucketEviction).
        std::vector<std::string> evicted_keys;
        if (auto keys_res =
                bucket_backend->GetBucketKeys(bucket_id, evicted_keys);
            !keys_res) {
            LOG(WARNING) << "Failed to snapshot keys for bucket " << bucket_id
                         << " before eviction: " << keys_res.error();
        }

        auto evict_res = bucket_backend->EvictBucket(bucket_id);
        if (!evict_res) {
            LOG(ERROR) << "Failed to evict bucket " << bucket_id << ": "
                       << evict_res.error();
            // Continue trying other buckets
            attempts++;
            continue;
        }

        size_t freed = evict_res.value();
        total_freed += freed;
        attempts++;

        // Synchronize high-level state: release the per-key AllocationHandles
        // (whose destruction performs the symmetric persisted_live_data_bytes_
        // decrement via Free) and clear scheduler/Master state. This replaces a
        // direct fetch_sub here, which would otherwise double-count against the
        // per-key Free path and underflow the byte counter.
        if (backend_ && !evicted_keys.empty()) {
            backend_->NotifyBucketEviction(evicted_keys, tier_id_);
        }

        LOG(INFO) << "Evicted bucket " << bucket_id << ", freed " << freed
                  << " bytes (total: " << total_freed << "/" << target_free_size
                  << ")";
    }

    if (total_freed >= target_free_size) {
        LOG(INFO) << "Successfully freed " << total_freed
                  << " bytes (target: " << target_free_size << ") in "
                  << attempts << " evictions";
    } else {
        LOG(WARNING) << "Only freed " << total_freed << " bytes out of target "
                     << target_free_size << " bytes after " << attempts
                     << " attempts";
    }

    return total_freed;
}

// Static registration of copy functions for NVME tier (Staging Buffer)
static CopierRegistrar storage_tier_copier_registrar(
    MemoryType::NVME,
    // To DRAM (NVME -> DRAM)
    [](const DataSource& src,
       const DataSource& dst) -> tl::expected<void, ErrorCode> {
        if (!src.buffer || !dst.buffer)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        if (dst.buffer->size() < src.buffer->size())
            return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);

        StorageBuffer* storage_buf =
            static_cast<StorageBuffer*>(src.buffer.get());
        if (storage_buf) {
            return storage_buf->ReadTo(
                reinterpret_cast<void*>(dst.buffer->data()),
                dst.buffer->size());
        }

        // Fallback or error (should be StorageBuffer)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    },
    // From DRAM (DRAM -> NVME)
    [](const DataSource& src,
       const DataSource& dst) -> tl::expected<void, ErrorCode> {
        if (!src.buffer || !dst.buffer)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        if (dst.buffer->size() < src.buffer->size())
            return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);

        // Snapshot destination pointer once to avoid TOCTOU with Persist()
        uint64_t dst_addr = dst.buffer->data();
        if (dst_addr == 0) {
            return tl::make_unexpected(
                ErrorCode::INVALID_PARAMS);  // OnDisk, cannot write
        }
        memcpy(reinterpret_cast<void*>(dst_addr),
               reinterpret_cast<const void*>(src.buffer->data()),
               src.buffer->size());
        return {};
    });

}  // namespace mooncake
