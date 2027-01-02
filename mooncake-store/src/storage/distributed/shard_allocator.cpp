#include "storage/distributed/shard_allocator.h"

#include <algorithm>
#include <charconv>
#include <exception>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <map>
#include <sstream>
#include <string_view>
#include <utility>

#include "config/distributed_storage_config.h"
#include "storage/distributed/fs_adapter.h"
#include "storage/distributed/posix_fs_adapter.h"
#ifdef USE_3FS
#include "storage/distributed/hf3fs_adapter.h"
#endif

namespace mooncake {

ShardAllocator::PendingEviction::~PendingEviction() {
    if (owner_ != nullptr) {
        owner_->RestorePreparedEviction(std::move(*this));
    }
}

ShardAllocator::PendingEviction::PendingEviction(
    PendingEviction&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)),
      candidates_(std::move(other.candidates_)),
      prepared_(std::move(other.prepared_)) {}

ShardAllocator::~ShardAllocator() {
    if (fs_adapter_) fs_adapter_->Shutdown();
}

tl::expected<void, ErrorCode> ShardAllocator::Init(
    const DistributedStorageConfig& config) {
    std::lock_guard expansion_lock(expansion_mutex_);
    if (initialized_.load(std::memory_order_acquire)) return {};
    if (!config.ValidateForAllocator() ||
        config.shard_capacity >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        config.shard_capacity > std::numeric_limits<uint64_t>::max() /
                                    static_cast<uint64_t>(config.shard_count)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    roots_ = config.root_dirs;
    if (roots_.empty()) roots_.push_back(config.fsdir);
    const auto& primary_root = roots_.front();
    shard_capacity_ = config.shard_capacity;
    alignment_ = config.alignment;
    eviction_enabled_ = config.eviction_enabled;
    eviction_high_watermark_ = config.eviction_high_watermark;
    eviction_low_watermark_ = config.eviction_low_watermark;
    deferred_free_duration_ = config.deferred_free_duration;
    eviction_check_interval_ = config.eviction_check_interval;

    std::error_code ec;
    std::filesystem::create_directories(primary_root, ec);
    if (ec) {
        LOG(ERROR) << "Failed to create DFS mount path " << primary_root << ": "
                   << ec.message();
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    if (fs_adapter_) fs_adapter_->Shutdown();
    if (config.fs_adapter_type == "posix") {
        fs_adapter_ = std::make_unique<PosixFsAdapter>();
    } else if (config.fs_adapter_type == "hf3fs") {
#ifdef USE_3FS
        fs_adapter_ = std::make_unique<Hf3fsAdapter>();
#else
        LOG(ERROR) << "The hf3fs DFS adapter requires Mooncake to be built "
                      "with the USE_3FS compile-time option "
                      "(-DUSE_3FS=ON)";
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
    }

    auto adapter_init = fs_adapter_->Init(primary_root);
    if (!adapter_init) {
        LOG(ERROR) << "Failed to initialize DFS fs adapter "
                   << config.fs_adapter_type
                   << " for mount_path=" << primary_root
                   << ", error=" << adapter_init.error();
        return tl::make_unexpected(adapter_init.error());
    }

    // Recover the capacity layout only. Allocation handles and key metadata
    // remain empty; snapshot/oplog recovery is deliberately still unsupported.
    // Keep the exact paths of older layouts whose padding depended on count.
    std::map<int, std::string> existing_paths;
    constexpr std::string_view prefix = "dfs_shard_";
    constexpr std::string_view suffix = ".data";
    for (const auto& root : roots_) {
        auto files = fs_adapter_->ListFiles(root);
        if (!files) return tl::make_unexpected(files.error());
        for (const auto& name : *files) {
            std::string_view view(name);
            if (!view.starts_with(prefix) || !view.ends_with(suffix)) continue;
            const auto digits = view.substr(
                prefix.size(), view.size() - prefix.size() - suffix.size());
            int index = -1;
            const auto [end, error] = std::from_chars(
                digits.data(), digits.data() + digits.size(), index);
            if (digits.size() < 2 || digits.front() < '0' ||
                digits.front() > '9' || error != std::errc{} ||
                end != digits.data() + digits.size() || index < 0 ||
                index == std::numeric_limits<int>::max() ||
                config.RootForShard(index) != root ||
                !existing_paths.emplace(index, root + "/" + name).second) {
                LOG(ERROR) << "Invalid, misplaced or ambiguous DFS shard "
                           << root << "/" << name;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
    }

    int discovered_count = 0;
    for (const auto& [index, path] : existing_paths) {
        if (index != discovered_count++) {
            LOG(ERROR) << "DFS shard layout is not contiguous at " << path;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    const int target_count = std::max(config.shard_count, discovered_count);
    if (shard_capacity_ > std::numeric_limits<uint64_t>::max() /
                              static_cast<uint64_t>(target_count)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<std::string> created_files;
    try {
        auto ready = std::make_unique<ShardList>();
        ready->reserve(target_count);
        for (int i = 0; i < target_count; ++i) {
            const auto existing = existing_paths.find(i);
            const std::string path = existing == existing_paths.end()
                                         ? ShardPath(i)
                                         : existing->second;
            auto shard = CreateShard(path, created_files);
            if (!shard) {
                CleanupCreatedFiles(created_files);
                return tl::make_unexpected(shard.error());
            }
            ready->push_back(std::move(*shard));
        }
        published_shards_.push_back(std::move(ready));
        shards_.store(published_shards_.back().get(),
                      std::memory_order_release);
    } catch (const std::exception& error) {
        CleanupCreatedFiles(created_files);
        LOG(ERROR) << "Failed to initialize DFS shards: " << error.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    initialized_.store(true, std::memory_order_release);
    return {};
}

std::string ShardAllocator::ShardPath(int index) const {
    // Older clients compare the exact path, including a trailing root slash.
    return roots_[index % roots_.size()] + "/dfs_shard_" +
           FormatShardIdx(index, 0) + ".data";
}

int ShardAllocator::GetShardCount() const {
    const auto* shards = shards_.load(std::memory_order_acquire);
    return shards ? static_cast<int>(shards->size()) : 0;
}

tl::expected<int, ErrorCode> ShardAllocator::ExpandShards(int target_count) {
    std::lock_guard expansion_lock(expansion_mutex_);
    if (!initialized_.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    const auto* current = shards_.load(std::memory_order_acquire);
    if (target_count <= 0 || target_count < static_cast<int>(current->size()) ||
        shard_capacity_ > std::numeric_limits<uint64_t>::max() /
                              static_cast<uint64_t>(target_count)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (target_count == static_cast<int>(current->size())) return target_count;

    std::vector<std::string> created_files;
    try {
        auto ready = std::make_unique<ShardList>();
        ready->reserve(target_count);
        ready->assign(current->begin(), current->end());
        for (int i = static_cast<int>(current->size()); i < target_count; ++i) {
            const std::string path = ShardPath(i);
            auto shard = CreateShard(path, created_files);
            if (!shard) {
                // Files from before this operation are never truncated or
                // removed. Failed cleanup can leave a ready file for retry,
                // but no staged shard is allocatable before publication.
                CleanupCreatedFiles(created_files);
                return tl::make_unexpected(shard.error());
            }
            ready->push_back(std::move(*shard));
        }
        published_shards_.push_back(std::move(ready));
        shards_.store(published_shards_.back().get(),
                      std::memory_order_release);
    } catch (const std::exception& error) {
        CleanupCreatedFiles(created_files);
        LOG(ERROR) << "Failed to expand DFS shards: " << error.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return target_count;
}

tl::expected<std::shared_ptr<ShardAllocator::ShardState>, ErrorCode>
ShardAllocator::CreateShard(const std::string& path,
                            std::vector<std::string>& created_files) {
    auto exists = fs_adapter_->FileExists(path);
    if (!exists) return tl::make_unexpected(exists.error());
    if (*exists) {
        std::error_code ec;
        if (!std::filesystem::is_regular_file(path, ec)) {
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        auto size = fs_adapter_->GetFileSize(path);
        if (!size) return tl::make_unexpected(size.error());
        if (*size != shard_capacity_) {
            LOG(ERROR) << "DFS shard capacity mismatch for " << path
                       << ": expected=" << shard_capacity_
                       << ", actual=" << *size;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    } else {
        created_files.push_back(path);
        auto prealloc = fs_adapter_->PreallocateFile(path, shard_capacity_);
        if (!prealloc) return tl::make_unexpected(prealloc.error());
    }

    auto shard = std::make_shared<ShardState>();
    shard->path = path;
    shard->capacity = shard_capacity_;
    uint32_t init_cap = static_cast<uint32_t>(std::max<uint64_t>(
        1, std::min<uint64_t>(shard_capacity_ / 4096, 64ULL * 1024)));
    uint32_t max_cap = static_cast<uint32_t>(std::max<uint64_t>(
        init_cap,
        std::min<uint64_t>(shard_capacity_ / 1024, 64ULL * 1024 * 1024)));
    shard->allocator =
        OffsetAllocator::create(0, shard_capacity_, init_cap, max_cap);
    if (!shard->allocator) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return shard;
}

void ShardAllocator::CleanupCreatedFiles(
    const std::vector<std::string>& created_files) {
    for (const auto& path : created_files) {
        auto result = fs_adapter_->DeleteFile(path);
        if (!result && result.error() != ErrorCode::FILE_NOT_FOUND) {
            LOG(WARNING) << "Failed to clean up unpublished DFS shard " << path
                         << ": " << result.error();
        }
    }
}

tl::expected<DistributedFSDescriptor, ErrorCode> ShardAllocator::Allocate(
    const std::string& key, uint64_t size) {
    if (!initialized_.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (key.empty() || size == 0 ||
        size > std::numeric_limits<uint64_t>::max() - (alignment_ - 1)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // No leading slack is needed: each shard allocator starts at offset 0 and
    // only receives alignment-multiple requests, whose size-class rounding
    // stays a multiple of the power-of-two alignment. Every returned offset is
    // therefore already aligned.
    const uint64_t aligned_size = AlignSize(size);
    if (aligned_size > shard_capacity_) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto key_lock = LockKey(key);
    const auto* shards = shards_.load(std::memory_order_acquire);
    const size_t preferred = std::hash<std::string>{}(key) % shards->size();
    // A full preferred shard must not hide capacity in newly appended shards.
    // Existing descriptors remain authoritative even when the modulo changes.
    for (size_t attempt = 0; attempt < shards->size(); ++attempt) {
        const size_t shard_idx = (preferred + attempt) % shards->size();
        auto& shard = *(*shards)[shard_idx];
        std::unique_lock handle_lock(shard.handle_mutex);
        CleanupExpiredPendingFrees(shard, std::chrono::steady_clock::now());
        const uint64_t reserved_bytes =
            shard.allocator->normalizedAllocationSize(aligned_size);
        auto handle = shard.allocator->allocate(aligned_size);
        if (!handle) continue;

        const uint64_t alloc_offset = handle->address();
        if ((alloc_offset & (alignment_ - 1)) != 0) {
            // The reservation has no slack to round into; the handle releases
            // the extent when it goes out of scope.
            LOG(ERROR) << "DFS shard allocator returned unaligned offset "
                       << alloc_offset << " for alignment " << alignment_;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        auto alloc_handle =
            std::make_shared<OffsetAllocationHandle>(std::move(*handle));
        shard.offset_to_handle[alloc_offset] = {key, std::move(alloc_handle),
                                                reserved_bytes};
        return DistributedFSDescriptor{shard.path, alloc_offset, size,
                                       aligned_size,
                                       static_cast<int>(shard_idx)};
    }
    return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
}

std::vector<BatchAllocateResult> ShardAllocator::BatchAllocate(
    const std::vector<BatchAllocateRequest>& requests) {
    std::vector<BatchAllocateResult> results;
    results.reserve(requests.size());
    for (const auto& request : requests) {
        results.push_back(
            BatchAllocateResult{request.key, {}, false, ErrorCode::OK});
    }

    for (size_t i = 0; i < requests.size(); ++i) {
        auto descriptor = Allocate(requests[i].key, requests[i].size);
        if (descriptor) {
            results[i].descriptor = std::move(*descriptor);
            results[i].success = true;
            continue;
        }

        const ErrorCode error = descriptor.error();
        for (size_t j = i; j > 0; --j) {
            auto& allocated = results[j - 1];
            if (allocated.success) {
                Free(allocated.key, allocated.descriptor);
            }
        }
        for (auto& result : results) {
            result.descriptor = {};
            result.success = false;
            result.error = error;
        }
        return results;
    }
    return results;
}

void ShardAllocator::Free(const std::string& key,
                          const DistributedFSDescriptor& descriptor) {
    Free(descriptor.offset, descriptor.aligned_size, descriptor.shard_idx, key);
}

void ShardAllocator::UpdateAccess(const std::string& key,
                                  const DistributedFSDescriptor& descriptor) {
    UpdateAccess(key, descriptor.shard_idx, descriptor.offset);
}

uint64_t ShardAllocator::GetUsedBytes() const {
    uint64_t used = 0;
    const auto* shards = shards_.load(std::memory_order_acquire);
    if (!shards) return 0;
    for (const auto& shard : *shards) {
        if (!shard) continue;
        std::shared_lock lock(shard->handle_mutex);
        const auto report = shard->allocator->storageReport();
        const uint64_t free_space =
            std::min<uint64_t>(report.totalFreeSpace, shard->capacity);
        used += shard->capacity - free_space;
    }
    return used;
}

uint64_t ShardAllocator::GetTotalCapacity() const {
    uint64_t total = 0;
    const auto* shards = shards_.load(std::memory_order_acquire);
    if (!shards) return 0;
    for (const auto& shard : *shards) {
        if (shard) total += shard->capacity;
    }
    return total;
}

uint64_t ShardAllocator::GetFileCount() const {
    return static_cast<uint64_t>(GetShardCount());
}

void ShardAllocator::Free(uint64_t offset, uint64_t /*aligned_size*/,
                          int shard_idx, const std::string& key) {
    if (!initialized_.load(std::memory_order_acquire)) return;
    const auto* shards = shards_.load(std::memory_order_acquire);
    if (shard_idx < 0 || shard_idx >= static_cast<int>(shards->size())) return;

    auto& shard = *(*shards)[shard_idx];
    std::lock_guard lru_lock(shard.lru_mutex);
    std::lock_guard handle_lock(shard.handle_mutex);

    auto lru_it = shard.lru_index.find(key);
    if (lru_it != shard.lru_index.end() && lru_it->second->second == offset) {
        const auto list_it = lru_it->second;
        shard.lru_index.erase(lru_it);
        shard.lru_list.erase(list_it);
    }

    auto it = shard.offset_to_handle.find(offset);
    if (it == shard.offset_to_handle.end()) return;
    if (it->second.key != key) return;

    QueuePendingFree(
        shard, it->second.handle, it->second.bytes,
        std::chrono::steady_clock::now() + deferred_free_duration_);
    shard.offset_to_handle.erase(it);
}

void ShardAllocator::UpdateAccess(const std::string& key, int shard_idx,
                                  uint64_t offset) {
    if (!initialized_.load(std::memory_order_acquire)) return;
    const auto* shards = shards_.load(std::memory_order_acquire);
    if (shard_idx < 0 || shard_idx >= static_cast<int>(shards->size())) return;

    auto& shard = *(*shards)[shard_idx];
    std::lock_guard lru_lock(shard.lru_mutex);
    {
        std::shared_lock handle_lock(shard.handle_mutex);
        auto handle_it = shard.offset_to_handle.find(offset);
        if (handle_it == shard.offset_to_handle.end() ||
            handle_it->second.key != key ||
            handle_it->second.eviction_prepared) {
            return;
        }
    }
    auto lru_it = shard.lru_index.find(key);
    if (lru_it != shard.lru_index.end()) {
        lru_it->second->second = offset;
        shard.lru_list.splice(shard.lru_list.begin(), shard.lru_list,
                              lru_it->second);
    } else {
        shard.lru_list.push_front({key, offset});
        shard.lru_index.emplace(shard.lru_list.front().first,
                                shard.lru_list.begin());
    }
}

ShardAllocator::PendingEviction ShardAllocator::PrepareEviction() {
    PendingEviction pending(this);
    if (!initialized_.load(std::memory_order_acquire)) return pending;

    const auto* shards = shards_.load(std::memory_order_acquire);
    for (size_t i = 0; i < shards->size(); ++i) {
        auto& shard = *(*shards)[i];
        {
            std::unique_lock handle_lock(shard.handle_mutex);
            CleanupExpiredPendingFrees(shard, std::chrono::steady_clock::now());
        }
        PrepareEvictionFromShard(shard, static_cast<int>(i), pending);
    }
    return pending;
}

void ShardAllocator::CommitPreparedEviction(PendingEviction&& pending) {
    if (pending.owner_ != this) return;
    const auto* shards = shards_.load(std::memory_order_acquire);

    const auto free_at =
        std::chrono::steady_clock::now() + deferred_free_duration_;
    for (const auto& prepared : pending.prepared_) {
        auto& shard = *(*shards)[prepared.candidate.shard_idx];
        std::lock_guard handle_lock(shard.handle_mutex);
        auto it = shard.offset_to_handle.find(prepared.candidate.offset);
        if (it == shard.offset_to_handle.end() ||
            it->second.key != prepared.candidate.key ||
            it->second.handle != prepared.handle) {
            // A concurrent metadata removal may already have called Free().
            continue;
        }

        QueuePendingFree(shard, prepared.handle, prepared.bytes, free_at);
        shard.offset_to_handle.erase(it);
    }

    pending.prepared_.clear();
    pending.candidates_.clear();
    pending.owner_ = nullptr;
}

void ShardAllocator::RestorePreparedEviction(PendingEviction&& pending) {
    if (pending.owner_ != this) return;
    const auto* shards = shards_.load(std::memory_order_acquire);

    // Candidates were removed oldest-first. Restore in reverse order so the
    // original relative LRU order is preserved.
    for (auto prepared_it = pending.prepared_.rbegin();
         prepared_it != pending.prepared_.rend(); ++prepared_it) {
        const auto& prepared = *prepared_it;
        auto& shard = *(*shards)[prepared.candidate.shard_idx];
        std::lock_guard lru_lock(shard.lru_mutex);
        std::lock_guard handle_lock(shard.handle_mutex);

        auto handle_it = shard.offset_to_handle.find(prepared.candidate.offset);
        if (handle_it == shard.offset_to_handle.end() ||
            handle_it->second.key != prepared.candidate.key ||
            handle_it->second.handle != prepared.handle) {
            // Free() or a replacement already retired this allocation.
            continue;
        }

        handle_it->second.eviction_prepared = false;
        if (shard.lru_index.find(prepared.candidate.key) ==
            shard.lru_index.end()) {
            shard.lru_list.push_back(
                {prepared.candidate.key, prepared.candidate.offset});
            shard.lru_index.emplace(shard.lru_list.back().first,
                                    std::prev(shard.lru_list.end()));
        }
    }

    pending.prepared_.clear();
    pending.candidates_.clear();
    pending.owner_ = nullptr;
}

void ShardAllocator::ResolvePreparedEviction(
    PendingEviction&& pending, const std::vector<bool>& accepted) {
    if (pending.owner_ != this) return;
    const auto* shards = shards_.load(std::memory_order_acquire);
    if (accepted.size() != pending.prepared_.size()) {
        LOG(ERROR) << "DFS eviction decision count " << accepted.size()
                   << " does not match prepared candidate count "
                   << pending.prepared_.size();
        RestorePreparedEviction(std::move(pending));
        return;
    }

    const auto free_at =
        std::chrono::steady_clock::now() + deferred_free_duration_;
    for (size_t i = 0; i < pending.prepared_.size(); ++i) {
        if (!accepted[i]) continue;

        const auto& prepared = pending.prepared_[i];
        auto& shard = *(*shards)[prepared.candidate.shard_idx];
        std::lock_guard handle_lock(shard.handle_mutex);
        auto handle_it = shard.offset_to_handle.find(prepared.candidate.offset);
        if (handle_it == shard.offset_to_handle.end() ||
            handle_it->second.key != prepared.candidate.key ||
            handle_it->second.handle != prepared.handle) {
            // Free() or a replacement already retired this allocation.
            continue;
        }

        QueuePendingFree(shard, prepared.handle, prepared.bytes, free_at);
        shard.offset_to_handle.erase(handle_it);
    }

    // Candidates were removed oldest-first. Restore rejected entries in
    // reverse order so their relative LRU order is preserved.
    for (size_t i = pending.prepared_.size(); i > 0; --i) {
        if (accepted[i - 1]) continue;

        const auto& prepared = pending.prepared_[i - 1];
        auto& shard = *(*shards)[prepared.candidate.shard_idx];
        std::lock_guard lru_lock(shard.lru_mutex);
        std::lock_guard handle_lock(shard.handle_mutex);

        auto handle_it = shard.offset_to_handle.find(prepared.candidate.offset);
        if (handle_it == shard.offset_to_handle.end() ||
            handle_it->second.key != prepared.candidate.key ||
            handle_it->second.handle != prepared.handle) {
            continue;
        }

        handle_it->second.eviction_prepared = false;
        if (shard.lru_index.find(prepared.candidate.key) ==
            shard.lru_index.end()) {
            shard.lru_list.push_back(
                {prepared.candidate.key, prepared.candidate.offset});
            shard.lru_index.emplace(shard.lru_list.back().first,
                                    std::prev(shard.lru_list.end()));
        }
    }

    pending.prepared_.clear();
    pending.candidates_.clear();
    pending.owner_ = nullptr;
}

std::string ShardAllocator::FormatShardIdx(int idx, int /*shard_count*/) {
    // Retain the second argument for source compatibility. New filenames are
    // independent of total count; discovered legacy filenames stay unchanged.
    constexpr int width = 2;
    std::ostringstream oss;
    oss << std::setw(width) << std::setfill('0') << idx;
    return oss.str();
}

void ShardAllocator::QueuePendingFree(
    ShardState& shard, const std::shared_ptr<OffsetAllocationHandle>& handle,
    uint64_t bytes, std::chrono::steady_clock::time_point when) {
    if (!handle) return;
    std::lock_guard pending_lock(shard.pending_mutex);
    if (bytes == 0) bytes = handle->size();
    shard.pending_free.push_back({handle, bytes, when});
    shard.pending_free_bytes += bytes;
}

void ShardAllocator::CleanupExpiredPendingFrees(
    ShardState& shard, std::chrono::steady_clock::time_point now) {
    std::lock_guard pending_lock(shard.pending_mutex);
    while (!shard.pending_free.empty() &&
           shard.pending_free.front().when <= now) {
        const uint64_t bytes = shard.pending_free.front().bytes;
        shard.pending_free.pop_front();
        if (bytes > shard.pending_free_bytes) {
            shard.pending_free_bytes = 0;
        } else {
            shard.pending_free_bytes -= bytes;
        }
    }
}

double ShardAllocator::EffectiveUsage(ShardState& shard) {
    uint64_t physical_free = 0;
    {
        std::shared_lock lock(shard.handle_mutex);
        auto report = shard.allocator->storageReport();
        physical_free = report.totalFreeSpace;
    }

    uint64_t pending_free_bytes = 0;
    {
        std::lock_guard pending_lock(shard.pending_mutex);
        pending_free_bytes = shard.pending_free_bytes;
    }

    const uint64_t capped_physical_free =
        std::min<uint64_t>(physical_free, shard.capacity);
    const uint64_t remaining_capacity = shard.capacity - capped_physical_free;
    const uint64_t effective_free =
        capped_physical_free + std::min(pending_free_bytes, remaining_capacity);
    if (shard.capacity == 0) return 0.0;
    return 1.0 - static_cast<double>(effective_free) /
                     static_cast<double>(shard.capacity);
}

void ShardAllocator::PrepareEvictionFromShard(ShardState& shard, int shard_idx,
                                              PendingEviction& pending) {
    const double usage = EffectiveUsage(shard);
    uint64_t prepared_bytes = 0;
    std::lock_guard lru_lock(shard.lru_mutex);
    std::lock_guard handle_lock(shard.handle_mutex);

    if (usage >= eviction_high_watermark_) {
        shard.eviction_active = true;
    }
    if (!shard.eviction_active) return;
    if (usage < eviction_low_watermark_) {
        shard.eviction_active = false;
        return;
    }

    while (true) {
        if (shard.lru_list.empty()) break;
        auto lru_it = std::prev(shard.lru_list.end());
        const std::string evict_key = lru_it->first;
        const uint64_t evict_offset = lru_it->second;

        auto handle_it = shard.offset_to_handle.find(evict_offset);
        if (handle_it == shard.offset_to_handle.end() ||
            handle_it->second.key != evict_key ||
            handle_it->second.eviction_prepared) {
            shard.lru_index.erase(evict_key);
            shard.lru_list.erase(lru_it);
            continue;
        }

        EvictionCandidate candidate{evict_key, shard_idx, evict_offset};
        PendingEviction::PreparedAllocation prepared{
            candidate, handle_it->second.handle, handle_it->second.bytes};
        pending.prepared_.push_back(std::move(prepared));
        try {
            pending.candidates_.push_back(std::move(candidate));
        } catch (...) {
            pending.prepared_.pop_back();
            throw;
        }

        handle_it->second.eviction_prepared = true;
        prepared_bytes += handle_it->second.bytes;
        shard.lru_index.erase(evict_key);
        shard.lru_list.erase(lru_it);

        const double projected_usage =
            usage - static_cast<double>(prepared_bytes) /
                        static_cast<double>(shard.capacity);
        if (projected_usage < eviction_low_watermark_) break;
    }
}

uint64_t ShardAllocator::AlignSize(uint64_t size) const {
    return (size + alignment_ - 1) & ~(alignment_ - 1);
}

}  // namespace mooncake
