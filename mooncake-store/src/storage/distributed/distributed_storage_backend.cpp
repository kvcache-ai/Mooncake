#include "storage/distributed/distributed_storage_backend.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <iterator>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <boost/functional/hash.hpp>

#include "environ.h"
#include "environment_variables.h"
#include "types.h"

namespace mooncake {

namespace {

std::optional<int> ParseShardFileName(std::string_view name) {
    constexpr std::string_view prefix = "dfs_shard_";
    constexpr std::string_view suffix = ".data";
    if (!name.starts_with(prefix) || !name.ends_with(suffix)) {
        return std::nullopt;
    }
    name.remove_prefix(prefix.size());
    name.remove_suffix(suffix.size());
    if (name.size() < 2) return std::nullopt;

    int index = 0;
    for (char digit : name) {
        if (digit < '0' || digit > '9' ||
            index > (std::numeric_limits<int>::max() - (digit - '0')) / 10) {
            return std::nullopt;
        }
        index = index * 10 + (digit - '0');
    }
    return index;
}

std::optional<int> ParseBucketFileName(std::string_view name) {
    constexpr std::string_view prefix = "bucket_";
    constexpr std::string_view suffix = ".data";
    if (!name.starts_with(prefix) || !name.ends_with(suffix)) {
        return std::nullopt;
    }
    name.remove_prefix(prefix.size());
    name.remove_suffix(suffix.size());
    if (name.empty()) return std::nullopt;

    int index = 0;
    for (char digit : name) {
        if (digit < '0' || digit > '9' ||
            index > (std::numeric_limits<int>::max() - (digit - '0')) / 10) {
            return std::nullopt;
        }
        index = index * 10 + (digit - '0');
    }
    return index;
}

bool IsDfsDescriptorRangeValid(const DistributedFSDescriptor& desc,
                               const DistributedStorageConfig& config) {
    if (config.alignment == 0 || desc.object_size == 0 ||
        desc.aligned_size < desc.object_size ||
        desc.offset % config.alignment != 0 ||
        desc.aligned_size % config.alignment != 0) {
        return false;
    }
    if (desc.offset > config.shard_capacity ||
        desc.aligned_size > config.shard_capacity - desc.offset) {
        return false;
    }

    constexpr uint64_t kMaxFileOffset =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    return desc.offset <= kMaxFileOffset &&
           desc.aligned_size <= kMaxFileOffset - desc.offset;
}

bool IsBucketDescriptorRangeValid(const DistributedFSDescriptor& desc,
                                  const DistributedStorageConfig& config) {
    if (config.alignment == 0 || desc.shard_idx < 0 || desc.object_size == 0 ||
        desc.aligned_size < desc.object_size ||
        desc.offset % config.alignment != 0 ||
        desc.aligned_size % config.alignment != 0 ||
        desc.offset > config.bucket_capacity ||
        desc.aligned_size > config.bucket_capacity - desc.offset ||
        desc.object_size > config.bucket_capacity - desc.offset) {
        return false;
    }
    constexpr uint64_t kMaxOffset =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    return desc.offset <= kMaxOffset &&
           desc.object_size <= kMaxOffset - desc.offset &&
           desc.aligned_size <= kMaxOffset - desc.offset;
}

// Completes a positional transfer of `total` bytes at `offset` whose first
// `transferred` bytes are already done, retrying short transfers.
tl::expected<void, ErrorCode> TransferAll(FileSystemAdapter& adapter, int fd,
                                          std::vector<iovec> iovs,
                                          int64_t offset, uint64_t total,
                                          uint64_t transferred, bool write) {
    size_t index = 0;
    size_t consumed = transferred;
    while (true) {
        while (consumed > 0 && index < iovs.size()) {
            if (consumed >= iovs[index].iov_len) {
                consumed -= iovs[index].iov_len;
                ++index;
            } else {
                iovs[index].iov_base =
                    static_cast<char*>(iovs[index].iov_base) + consumed;
                iovs[index].iov_len -= consumed;
                consumed = 0;
            }
        }
        if (transferred >= total) return {};

        while (index < iovs.size() && iovs[index].iov_len == 0) ++index;
        if (index == iovs.size() ||
            iovs.size() - index >
                static_cast<size_t>(std::numeric_limits<int>::max())) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const auto count = static_cast<int>(iovs.size() - index);
        const auto position = offset + static_cast<int64_t>(transferred);
        auto result =
            write ? adapter.WriteAt(fd, iovs.data() + index, count, position)
                  : adapter.ReadAt(fd, iovs.data() + index, count, position);
        if (!result) return tl::make_unexpected(result.error());
        if (*result == 0 || *result > total - transferred) {
            return tl::make_unexpected(write ? ErrorCode::FILE_WRITE_FAIL
                                             : ErrorCode::FILE_READ_FAIL);
        }
        consumed = *result;
        transferred += *result;
    }
}

tl::expected<uint64_t, ErrorCode> CalculateSliceBytes(
    std::span<const Slice> slices) {
    uint64_t total = 0;
    for (const auto& slice : slices) {
        if ((slice.ptr == nullptr && slice.size != 0) ||
            slice.size > std::numeric_limits<uint64_t>::max() - total) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total += slice.size;
    }
    return total;
}

std::vector<bool> ShareableReadDestinations(
    const std::vector<DfsReadRequest>& requests, const std::vector<bool>& valid,
    bool* aliased) {
    std::vector<bool> shareable(requests.size(), false);
    size_t range_count = 0;
    for (size_t i = 0; i < requests.size(); ++i) {
        if (!valid[i]) continue;
        shareable[i] = requests[i].source_replica_id != 0;
        range_count += requests[i].slices.size();
    }
    if (!aliased && std::none_of(shareable.begin(), shareable.end(),
                                 [](bool value) { return value; }))
        return shareable;
    struct Range {
        uintptr_t begin;
        uintptr_t end;
        size_t owner;
    };
    std::vector<Range> ranges;
    ranges.reserve(range_count);
    for (size_t i = 0; i < requests.size(); ++i) {
        if (!valid[i]) continue;
        for (const auto& slice : requests[i].slices) {
            const auto begin = reinterpret_cast<uintptr_t>(slice.ptr);
            if (slice.size > std::numeric_limits<uintptr_t>::max() - begin) {
                shareable[i] = false;
                if (aliased) *aliased = true;
                continue;
            }
            ranges.push_back({begin, begin + slice.size, i});
        }
    }
    std::sort(ranges.begin(), ranges.end(),
              [](const Range& a, const Range& b) { return a.begin < b.begin; });
    // Every member of a connected overlapping group has an alias. Include
    // unshared requests too: a later raw read could overwrite a leader before
    // its bytes are retained for other consumers.
    size_t first = 0;
    while (first < ranges.size()) {
        size_t next = first + 1;
        uintptr_t end = ranges[first].end;
        while (next < ranges.size() && ranges[next].begin < end) {
            end = std::max(end, ranges[next].end);
            ++next;
        }
        if (next - first > 1) {
            if (aliased) *aliased = true;
            for (size_t i = first; i < next; ++i)
                shareable[ranges[i].owner] = false;
        }
        first = next;
    }
    return shareable;
}

}  // namespace

DistributedStorageBackend::DistributedStorageBackend(
    const FileStorageConfig& file_storage_config,
    const DistributedStorageConfig& distributed_config,
    std::unique_ptr<FileSystemAdapter> fs_adapter)
    : DistributedStorageBackend(file_storage_config, distributed_config,
                                std::move(fs_adapter), nullptr) {}

DistributedStorageBackend::DistributedStorageBackend(
    const FileStorageConfig& file_storage_config,
    const DistributedStorageConfig& distributed_config,
    std::unique_ptr<FileSystemAdapter> fs_adapter,
    std::unique_ptr<ObjectStorageAdapter> object_storage_adapter)
    : StorageBackendInterface(file_storage_config),
      fs_adapter_(std::move(fs_adapter)),
      object_storage_adapter_(std::move(object_storage_adapter)),
      distributed_config_(distributed_config),
      root_dir_(distributed_config.fsdir) {
    CHECK((fs_adapter_ != nullptr) != (object_storage_adapter_ != nullptr))
        << "DistributedStorageBackend: exactly one I/O adapter is required";
    if (object_storage_adapter_) {
        storage_mode_ = DistributedStorageMode::kObjectStorage;
    }
}

DistributedStorageBackend::~DistributedStorageBackend() {
    for (auto& [_, shard] : shard_files_) {
        if (shard && shard->fd >= 0 && fs_adapter_) {
            fs_adapter_->CloseFile(shard->fd);
            shard->fd = -1;
        }
    }
    if (fs_adapter_) fs_adapter_->Shutdown();
}

bool DistributedStorageBackend::SupportsArbitraryHostReadBuffers() const {
    return !UsesObjectStorage() && fs_adapter_ &&
           fs_adapter_->SupportsArbitraryHostReadBuffers();
}

tl::expected<void, ErrorCode> DistributedStorageBackend::Init() {
    if (initialized_) {
        LOG(WARNING) << "DistributedStorageBackend is already initialized";
        return {};
    }

    if (UsesObjectStorage()) {
        auto init_result = object_storage_adapter_->Init();
        if (!init_result) return init_result;
        if (distributed_config_.enable_health_check) {
            auto health_result = object_storage_adapter_->CheckHealth();
            if (!health_result) {
                LOG(ERROR) << "Object storage health check failed, adapter="
                           << object_storage_adapter_->GetName() << ", error="
                           << static_cast<int>(health_result.error());
                return health_result;
            }
        }
        initialized_ = true;
        LOG(INFO) << "DistributedStorageBackend initialized, object adapter="
                  << object_storage_adapter_->GetName();
        return {};
    }

    std::error_code ec;
    std::filesystem::create_directories(root_dir_, ec);
    if (ec) {
        LOG(ERROR) << "Failed to create DFS root directory " << root_dir_
                   << ": " << ec.message();
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    auto init_result = fs_adapter_->Init(root_dir_);
    if (!init_result) return init_result;

    // Only descriptors returned by the master identify published shards.
    // Opening files from the configured count or a directory scan can retain
    // handles to staged shards that a failed expansion subsequently unlinks.

    // Extra BatchRead workers for adapters without batch I/O (today: POSIX).
    // Adapters with SupportsBatchIo() (hf3fs) keep their batched path.
    constexpr int kMaxDfsReadThreads = 128;
    const bool posix_adapter = distributed_config_.fs_adapter_type == "posix";
    const int default_read_threads = posix_adapter ? 16 : 1;
    dfs_read_threads_ = Environ::ReadOr(
        DistributedStorageEnvironmentVariables::MOONCAKE_DFS_READ_THREADS,
        default_read_threads);
    if (dfs_read_threads_ > kMaxDfsReadThreads) {
        LOG(WARNING) << "MOONCAKE_DFS_READ_THREADS=" << dfs_read_threads_
                     << " exceeds the limit, using " << kMaxDfsReadThreads;
        dfs_read_threads_ = kMaxDfsReadThreads;
    }
    if (dfs_read_threads_ > 1 && !fs_adapter_->SupportsBatchIo()) {
        dfs_read_pool_ = std::make_unique<ThreadPool>(
            static_cast<size_t>(dfs_read_threads_));
        LOG(INFO) << "DFS BatchRead parallelism enabled, extra worker threads="
                  << dfs_read_threads_ << " (plus the calling thread), adapter="
                  << distributed_config_.fs_adapter_type;
    } else {
        dfs_read_threads_ = 1;
    }

    initialized_ = true;
    return {};
}

tl::expected<DistributedStorageBackend::ShardFile*, ErrorCode>
DistributedStorageBackend::GetOrOpenShard(
    const DistributedFSDescriptor& descriptor) {
    if (descriptor.shard_idx < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const uint64_t adapter_epoch = fs_adapter_->RecoveryEpoch();
    ShardFile* shard = nullptr;
    {
        std::lock_guard cache_lock(shard_files_mutex_);
        auto existing = shard_files_.find(descriptor.shard_idx);
        if (existing != shard_files_.end()) shard = existing->second.get();
    }
    if (shard) {
        std::lock_guard admission(shard->admission_mutex);
        std::shared_lock shard_lock(shard->mutex);
        // Only the exact path validated when this fd was opened (under the
        // current adapter recovery epoch) can bypass normalization. Aliases,
        // changed descriptors, and post-remount epochs take the full path.
        if (shard->fd >= 0 && shard->path == descriptor.file_path &&
            shard->opened_recovery_epoch == adapter_epoch) {
            return shard;
        }
    }

    const auto path =
        std::filesystem::path(descriptor.file_path).lexically_normal();
    auto root = std::filesystem::path(root_dir_).lexically_normal();
    if (root.filename().empty()) root = root.parent_path();
    auto parent = path.parent_path();
    if (parent.empty()) parent = ".";
    const auto index = ParseShardFileName(path.filename().string());
    if (!index || *index != descriptor.shard_idx || parent != root) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (!shard) {
        std::lock_guard cache_lock(shard_files_mutex_);
        auto existing = shard_files_.find(descriptor.shard_idx);
        if (existing == shard_files_.end()) {
            existing = shard_files_
                           .emplace(descriptor.shard_idx,
                                    std::make_unique<ShardFile>())
                           .first;
        }
        shard = existing->second.get();
    }

    // File validation and opening may block. Serialize them only with this
    // shard's initialization and non-batched I/O, leaving other cached shards
    // available.
    std::lock_guard admission(shard->admission_mutex);
    std::lock_guard shard_lock(shard->mutex);
    auto file_path = path.string();
    const uint64_t locked_epoch = fs_adapter_->RecoveryEpoch();
    if (shard->fd >= 0 && shard->opened_recovery_epoch != locked_epoch) {
        (void)fs_adapter_->CloseFile(shard->fd);
        shard->fd = -1;
    }
    if (shard->fd >= 0) {
        if (shard->path != file_path) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        return shard;
    }

    auto fd = ValidateAndOpenShardFile(file_path);
    if (!fd) return tl::make_unexpected(fd.error());
    // Failed attempts keep fd == -1 so a later request can retry
    // initialization.
    shard->path = std::move(file_path);
    shard->fd = *fd;
    shard->opened_recovery_epoch = locked_epoch;
    return shard;
}

tl::expected<int, ErrorCode>
DistributedStorageBackend::ValidateAndOpenShardFile(
    const std::string& file_path) {
    // The master prepares new shards before publishing their descriptors.
    // OpenFile may create a file, so reject missing/unprepared shards first.
    auto file_size = fs_adapter_->GetFileSize(file_path);
    if (!file_size) return tl::make_unexpected(file_size.error());
    if (*file_size != distributed_config_.shard_capacity) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto root = std::filesystem::path(root_dir_).lexically_normal();
    if (root.filename().empty()) root = root.parent_path();
    const auto path = std::filesystem::path(file_path);
    std::error_code ec;
    const auto canonical_root = std::filesystem::canonical(root, ec);
    if (ec) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    const auto canonical_path = std::filesystem::canonical(path, ec);
    if (ec) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    if (canonical_path.parent_path() != canonical_root ||
        canonical_path.filename() != path.filename()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return fs_adapter_->OpenFile(file_path);
}

tl::expected<void, ErrorCode> DistributedStorageBackend::ReopenShardLocked(
    ShardFile& shard) {
    if (shard.path.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Drop the stale descriptor first. The caller holds shard.mutex
    // exclusively, so no reader or writer can use the old fd while we close it.
    if (shard.fd >= 0) {
        (void)fs_adapter_->CloseFile(shard.fd);
        shard.fd = -1;
    }
    const uint64_t locked_epoch = fs_adapter_->RecoveryEpoch();
    auto fd = ValidateAndOpenShardFile(shard.path);
    if (!fd) return tl::make_unexpected(fd.error());
    shard.fd = *fd;
    shard.opened_recovery_epoch = locked_epoch;
    return {};
}

bool DistributedStorageBackend::UsesBucketAllocator() const {
    return distributed_config_.allocator_type == "bucket";
}

tl::expected<int, ErrorCode> DistributedStorageBackend::OpenBucket(
    const DistributedFSDescriptor& descriptor) {
    const auto path =
        std::filesystem::path(descriptor.file_path).lexically_normal();
    auto root = std::filesystem::path(root_dir_).lexically_normal();
    if (root.filename().empty()) root = root.parent_path();
    auto parent = path.parent_path();
    if (parent.empty()) parent = ".";
    const auto bucket_id = ParseBucketFileName(path.filename().string());
    if (!bucket_id || *bucket_id != descriptor.shard_idx || parent != root) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const std::string file_path = path.string();
    auto file_size = fs_adapter_->GetFileSize(file_path);
    if (!file_size) return tl::make_unexpected(file_size.error());
    if (*file_size != distributed_config_.bucket_capacity) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::error_code error;
    const auto canonical_root = std::filesystem::canonical(root, error);
    if (error) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    const auto canonical_path = std::filesystem::canonical(path, error);
    if (error) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    if (canonical_path.parent_path() != canonical_root ||
        canonical_path.filename() != path.filename()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return fs_adapter_->OpenExistingFile(file_path);
}

bool DistributedStorageBackend::ReadIdentity::operator==(
    const ReadIdentity& other) const {
    return key == other.key && source.file_path == other.source.file_path &&
           source.offset == other.source.offset &&
           source.object_size == other.source.object_size &&
           source.aligned_size == other.source.aligned_size &&
           source.shard_idx == other.source.shard_idx &&
           window_offset == other.window_offset &&
           window_size == other.window_size && replica_id == other.replica_id;
}

size_t DistributedStorageBackend::ReadIdentityHash::operator()(
    const ReadIdentity& identity) const {
    size_t hash = 0;
    boost::hash_combine(hash, identity.key);
    boost::hash_combine(hash, identity.source.file_path);
    boost::hash_combine(hash, identity.source.offset);
    boost::hash_combine(hash, identity.source.object_size);
    boost::hash_combine(hash, identity.source.aligned_size);
    boost::hash_combine(hash, identity.source.shard_idx);
    boost::hash_combine(hash, identity.window_offset);
    boost::hash_combine(hash, identity.window_size);
    boost::hash_combine(hash, identity.replica_id);
    return hash;
}

// Retire reads both before a mutation and on every exit, including exceptions.
// Existing readers retain their result, while later reads cannot join them.
struct DistributedStorageBackend::ReadInvalidation {
    ReadFlights& flights;
    std::unordered_set<std::string> keys;

    ReadInvalidation(DistributedStorageBackend& backend,
                     std::vector<std::string> logical_keys)
        : flights(backend.read_flights_),
          keys(logical_keys.begin(), logical_keys.end()) {
        Invalidate();
    }
    ~ReadInvalidation() { Invalidate(); }
    void Invalidate() {
        if (!keys.empty()) {
            flights.InvalidateIf([this](const ReadIdentity& read) {
                return keys.contains(read.key);
            });
        }
    }
};

tl::expected<int64_t, ErrorCode> DistributedStorageBackend::BatchOffload(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    std::function<ErrorCode(const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas)>
        complete_handler,
    EvictionHandler eviction_handler) {
    if (!UsesObjectStorage()) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (!initialized_) {
        LOG(ERROR) << "DistributedStorageBackend is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (eviction_handler) {
        LOG_FIRST_N(WARNING, 1)
            << "DistributedStorageBackend does not support eviction, "
               "eviction_handler ignored";
    }

    std::vector<std::string> mutation_keys;
    for (const auto& [key, _] : batch_object) mutation_keys.push_back(key);
    ReadInvalidation mutation(*this, std::move(mutation_keys));
    std::vector<std::string> success_keys;
    std::vector<StorageObjectMetadata> success_metas;
    std::vector<ObjectPutRequest> requests;
    // Own descriptors through PutBatch; each request only borrows an array.
    std::vector<std::vector<iovec>> iov_storage;
    std::vector<size_t> request_sizes;
    requests.reserve(batch_object.size());
    iov_storage.reserve(batch_object.size());
    request_sizes.reserve(batch_object.size());
    for (const auto& [key, slices] : batch_object) {
        if (slices.size() >
            static_cast<size_t>(std::numeric_limits<int>::max())) {
            LOG(WARNING) << "Failed to offload key " << key
                         << ": slice count exceeds INT_MAX";
            continue;
        }
        std::vector<iovec> iovs;
        iovs.reserve(slices.size());
        size_t total_size = 0;
        bool total_size_overflow = false;
        for (const auto& slice : slices) {
            if (slice.size > std::numeric_limits<size_t>::max() - total_size) {
                total_size_overflow = true;
                break;
            }
            iovs.push_back({slice.ptr, slice.size});
            total_size += slice.size;
        }
        if (total_size_overflow) {
            LOG(WARNING) << "Failed to offload key " << key
                         << ": total slice size overflows size_t";
            continue;
        }

        iov_storage.push_back(std::move(iovs));
        const auto& stored_iovs = iov_storage.back();
        requests.push_back(
            {key, stored_iovs.data(), static_cast<int>(stored_iovs.size())});
        request_sizes.push_back(total_size);
    }

    auto results = object_storage_adapter_->PutBatch(requests);
    if (results.size() != requests.size()) {
        LOG(ERROR)
            << "Object storage returned an invalid PUT batch result count";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            LOG(WARNING) << "Failed to offload key " << requests[i].logical_key
                         << ": " << static_cast<int>(results[i].error());
            continue;
        }
        success_keys.push_back(requests[i].logical_key);
        success_metas.emplace_back(
            -1, 0, static_cast<int64_t>(requests[i].logical_key.size()),
            static_cast<int64_t>(request_sizes[i]), "");
    }

    if (complete_handler && !success_keys.empty()) {
        auto err = complete_handler(success_keys, success_metas);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }
    return static_cast<int64_t>(success_keys.size());
}

struct DistributedStorageBackend::DfsIoOp {
    size_t index;     // Position in this execution's result vector.
    size_t sequence;  // Position in the caller's original request batch.
    const std::string& key;
    const DistributedFSDescriptor& descriptor;
    std::vector<iovec> iovs;
    uint64_t size;
    int64_t file_offset = 0;
};

tl::expected<void, ErrorCode> DistributedStorageBackend::ExecuteSingleIo(
    DfsIoOp& op, bool write) {
    if (UsesBucketAllocator()) {
        auto fd = OpenBucket(op.descriptor);
        if (!fd) return tl::make_unexpected(fd.error());
        auto result = TransferAll(*fs_adapter_, *fd, std::move(op.iovs),
                                  op.file_offset, op.size, 0, write);
        auto close_result = fs_adapter_->CloseFile(*fd);
        if (!result) return result;
        return close_result;
    }

    auto shard = GetOrOpenShard(op.descriptor);
    if (!shard) {
        LOG(ERROR) << "Failed to open DFS shard for key " << op.key << ": "
                   << shard.error();
        return tl::make_unexpected(shard.error());
    }
    std::unique_lock admission((*shard)->admission_mutex);
    std::unique_lock lock((*shard)->mutex, std::defer_lock);
    std::shared_lock read_lock((*shard)->mutex, std::defer_lock);
    if (!write && fs_adapter_->SupportsConcurrentReadAt()) {
        read_lock.lock();
    } else {
        lock.lock();
    }
    admission.unlock();
    if ((*shard)->fd < 0) {
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    const auto count = static_cast<int>(op.iovs.size());
    const auto offset = op.file_offset;
    auto result =
        write
            ? fs_adapter_->WriteAt((*shard)->fd, op.iovs.data(), count, offset)
            : fs_adapter_->ReadAt((*shard)->fd, op.iovs.data(), count, offset);
    const char* op_name = write ? "write" : "read";
    if (!result && fs_adapter_->SupportsFdReopen()) {
        // A cached descriptor can go stale (fd invalidated, shard file
        // rotated). Reopen once under the shard lock and retry before
        // surfacing the failure. A short transfer below is treated as genuine
        // corruption and not retried. Readers must leave shared mode before
        // closing the fd, and the exclusive lock waits for every other reader.
        // Only fd-recoverable adapters opt in via SupportsFdReopen.
        if (read_lock.owns_lock()) {
            read_lock.unlock();
            admission.lock();
            lock.lock();
            admission.unlock();
        }
        LOG(WARNING) << "DFS " << op_name << " failed for key " << op.key
                     << ", error=" << result.error() << ", reopening shard "
                     << op.descriptor.shard_idx;
        auto reopen = ReopenShardLocked(**shard);
        if (reopen) {
            result = write ? fs_adapter_->WriteAt((*shard)->fd, op.iovs.data(),
                                                  count, offset)
                           : fs_adapter_->ReadAt((*shard)->fd, op.iovs.data(),
                                                 count, offset);
        } else {
            LOG(ERROR) << "DFS shard " << op.descriptor.shard_idx
                       << " reopen failed for key " << op.key
                       << ", error=" << reopen.error();
        }
    }
    if (!result) {
        LOG(WARNING) << "DFS " << op_name << " failed for key " << op.key
                     << ", error=" << result.error();
        return tl::make_unexpected(result.error());
    }
    if (*result != op.size) {
        LOG(WARNING) << "DFS short " << op_name << " for key " << op.key
                     << ", expected=" << op.size << ", actual=" << *result;
        return tl::make_unexpected(write ? ErrorCode::FILE_WRITE_FAIL
                                         : ErrorCode::FILE_READ_FAIL);
    }
    return {};
}

void DistributedStorageBackend::ExecuteShardBatchIo(
    std::vector<DfsIoOp>& ops,
    std::vector<tl::expected<void, ErrorCode>>& results, bool write) {
    // Hold shared locks on all shards referenced by this batch across
    // SubmitBatchIo so a post-remount recovery reopen (which acquires
    // exclusive shard->mutex in GetOrOpenShard) never closes an fd while
    // another batch is using it. Unique shards are locked in ascending
    // shard_idx order (std::map) to guarantee deadlock-free lock ordering.
    constexpr int kMaxEpochRetries = 2;
    for (int attempt = 0; attempt < kMaxEpochRetries; ++attempt) {
        std::vector<std::pair<DfsIoOp*, ShardFile*>> resolved;
        resolved.reserve(ops.size());
        std::map<int, ShardFile*> unique_shards;
        std::vector<tl::expected<void, ErrorCode>> open_errors(ops.size());
        for (size_t i = 0; i < ops.size(); ++i) {
            auto& op = ops[i];
            auto shard = GetOrOpenShard(op.descriptor);
            if (!shard) {
                LOG(ERROR) << "Failed to open DFS shard for key " << op.key
                           << ": " << shard.error();
                open_errors[i] = tl::make_unexpected(shard.error());
                continue;
            }
            resolved.emplace_back(&op, *shard);
            unique_shards.emplace(op.descriptor.shard_idx, *shard);
        }

        std::vector<std::shared_lock<std::shared_mutex>> shard_locks;
        shard_locks.reserve(unique_shards.size());
        for (auto& [_, shard] : unique_shards) {
            std::lock_guard admission(shard->admission_mutex);
            shard_locks.emplace_back(shard->mutex);
        }

        const uint64_t current_epoch = fs_adapter_->RecoveryEpoch();
        bool needs_reopen = false;
        for (const auto& [_, shard] : unique_shards) {
            if (shard->fd < 0 ||
                shard->opened_recovery_epoch != current_epoch) {
                needs_reopen = true;
                break;
            }
        }
        if (needs_reopen && attempt + 1 < kMaxEpochRetries) {
            continue;
        }

        for (size_t i = 0; i < ops.size(); ++i) {
            if (!open_errors[i]) {
                results[ops[i].index] = open_errors[i];
            }
        }

        std::vector<FdIoRequest> io_requests;
        std::vector<DfsIoOp*> io_ops;
        io_requests.reserve(resolved.size());
        io_ops.reserve(resolved.size());
        for (auto& [op, shard] : resolved) {
            if (shard->fd < 0) {
                results[op->index] =
                    tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
                continue;
            }
            io_requests.push_back({shard->fd, op->iovs.data(),
                                   static_cast<int>(op->iovs.size()),
                                   op->file_offset});
            io_ops.push_back(op);
        }
        // Shard I/O fails short transfers.
        SubmitBatchIo(io_requests, io_ops, results, write, false);
        return;
    }
}

void DistributedStorageBackend::ExecuteBucketBatchIo(
    std::vector<DfsIoOp>& ops,
    std::vector<tl::expected<void, ErrorCode>>& results, bool write) {
    if (!fs_adapter_->SupportsBatchIo()) {
        // Scalar adapters keep request order, including short-I/O completion.
        // Reuse an fd only for consecutive reads of the same immutable bucket;
        // an unlinked bucket can finish through this fd. The next call opens
        // again rather than retaining a handle across requests.
        auto first = ops.begin();
        while (first != ops.end()) {
            auto fd = OpenBucket(first->descriptor);
            if (!fd) {
                results[first->index] = tl::make_unexpected(fd.error());
                ++first;
                continue;
            }
            auto last = std::next(first);
            while (last != ops.end() &&
                   last->sequence == std::prev(last)->sequence + 1 &&
                   last->descriptor.file_path == first->descriptor.file_path &&
                   last->descriptor.shard_idx == first->descriptor.shard_idx) {
                ++last;
            }
            for (auto it = first; it != last; ++it) {
                results[it->index] =
                    TransferAll(*fs_adapter_, *fd, std::move(it->iovs),
                                it->file_offset, it->size, 0, write);
            }
            auto closed = fs_adapter_->CloseFile(*fd);
            if (!closed) {
                for (auto it = first; it != last; ++it) {
                    if (results[it->index]) {
                        results[it->index] =
                            tl::make_unexpected(closed.error());
                    }
                }
            }
            first = last;
        }
        return;
    }

    // Group ops by the full descriptor identity OpenBucket validates, so each
    // bucket is opened once per batch.
    std::map<std::pair<std::string, int>, std::vector<DfsIoOp*>> buckets;
    for (auto& op : ops) {
        buckets[{op.descriptor.file_path, op.descriptor.shard_idx}].push_back(
            &op);
    }

    auto next = buckets.begin();
    while (next != buckets.end()) {
        std::vector<std::pair<int, const std::vector<DfsIoOp*>*>> opened;
        std::vector<FdIoRequest> io_requests;
        std::vector<DfsIoOp*> io_ops;
        for (; next != buckets.end() && opened.size() < kMaxOpenBucketsPerBatch;
             ++next) {
            const auto& bucket_ops = next->second;
            auto fd = OpenBucket(bucket_ops.front()->descriptor);
            if (!fd) {
                LOG(ERROR) << "Failed to open DFS bucket " << next->first.first
                           << ": " << fd.error();
                for (auto* op : bucket_ops) {
                    results[op->index] = tl::make_unexpected(fd.error());
                }
                continue;
            }
            opened.emplace_back(*fd, &bucket_ops);
            for (auto* op : bucket_ops) {
                io_requests.push_back({*fd, op->iovs.data(),
                                       static_cast<int>(op->iovs.size()),
                                       op->file_offset});
                io_ops.push_back(op);
            }
        }

        // Bucket I/O completes short transfers.
        SubmitBatchIo(io_requests, io_ops, results, write, true);

        // A failed close fails the bucket's otherwise successful requests.
        for (const auto& [fd, bucket_ops] : opened) {
            auto close_result = fs_adapter_->CloseFile(fd);
            if (close_result) continue;
            for (auto* op : *bucket_ops) {
                auto& result = results[op->index];
                if (result) result = tl::make_unexpected(close_result.error());
            }
        }
    }
}

void DistributedStorageBackend::SubmitBatchIo(
    const std::vector<FdIoRequest>& io_requests,
    const std::vector<DfsIoOp*>& io_ops,
    std::vector<tl::expected<void, ErrorCode>>& results, bool write,
    bool complete_short_io) {
    if (io_requests.empty()) return;
    const char* op_name = write ? "write" : "read";
    auto io_results = write ? fs_adapter_->BatchWriteAt(io_requests)
                            : fs_adapter_->BatchReadAt(io_requests);
    if (io_results.size() != io_requests.size()) {
        LOG(ERROR) << "Filesystem adapter returned an invalid batch " << op_name
                   << " result count";
        for (auto* op : io_ops) {
            results[op->index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return;
    }
    for (size_t i = 0; i < io_results.size(); ++i) {
        auto& op = *io_ops[i];
        const auto& result = io_results[i];
        if (!result) {
            LOG(WARNING) << "DFS " << op_name << " failed for key " << op.key
                         << ", error=" << result.error();
            results[op.index] = tl::make_unexpected(result.error());
        } else if (*result == op.size) {
            continue;
        } else if (complete_short_io && *result != 0 && *result < op.size) {
            auto rest =
                TransferAll(*fs_adapter_, io_requests[i].fd, std::move(op.iovs),
                            io_requests[i].offset, op.size, *result, write);
            if (!rest) results[op.index] = tl::make_unexpected(rest.error());
        } else {
            LOG(WARNING) << "DFS short " << op_name << " for key " << op.key
                         << ", expected=" << op.size << ", actual=" << *result;
            results[op.index] = tl::make_unexpected(
                write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL);
        }
    }
}

std::vector<tl::expected<void, ErrorCode>>
DistributedStorageBackend::BatchWrite(
    const std::vector<DfsWriteRequest>& requests) {
    std::vector<tl::expected<void, ErrorCode>> results(requests.size());

    if (!initialized_) {
        LOG(ERROR) << "DistributedStorageBackend is not initialized";
        results.assign(requests.size(),
                       tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        return results;
    }

    std::vector<std::string> mutation_keys;
    for (const auto& request : requests) mutation_keys.push_back(request.key);
    ReadInvalidation mutation(*this, std::move(mutation_keys));

    if (UsesObjectStorage()) {
        std::vector<ObjectPutRequest> object_requests;
        std::vector<std::vector<iovec>> iov_storage;
        std::vector<size_t> request_indices;
        object_requests.reserve(requests.size());
        iov_storage.reserve(requests.size());
        request_indices.reserve(requests.size());
        for (size_t index = 0; index < requests.size(); ++index) {
            const auto& request = requests[index];
            const auto& desc = request.descriptor;
            auto total_size = CalculateSliceBytes(request.slices);
            if (request.slices.empty() || !total_size ||
                request.slices.size() >
                    static_cast<size_t>(std::numeric_limits<int>::max()) ||
                desc.object_size == 0 || *total_size != desc.object_size) {
                results[index] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            auto& iovs = iov_storage.emplace_back();
            iovs.reserve(request.slices.size());
            for (const auto& slice : request.slices)
                iovs.push_back({slice.ptr, slice.size});
            object_requests.push_back(
                {request.key, iovs.data(), static_cast<int>(iovs.size())});
            request_indices.push_back(index);
        }

        auto object_results =
            object_storage_adapter_->PutBatch(object_requests);
        if (object_results.size() != object_requests.size()) {
            for (size_t index : request_indices) {
                results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            return results;
        }
        for (size_t index = 0; index < object_results.size(); ++index) {
            results[request_indices[index]] = std::move(object_results[index]);
        }
        return results;
    }

    // Storage layout: bucket I/O uses temporary fds and completes short writes;
    // shard I/O reuses cached fds and fails short writes.
    const bool bucket_mode = UsesBucketAllocator();
    // Execution mode: adapters that opt in (currently 3FS) collect validated
    // writes for submission after the loop. Other adapters (including POSIX)
    // execute each write in the loop, preserving per-request bucket handles
    // and shard I/O locking.
    const bool batch_io = fs_adapter_->SupportsBatchIo();
    std::vector<DfsIoOp> ops;
    if (batch_io) ops.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        const auto& desc = request.descriptor;
        const bool range_valid =
            bucket_mode
                ? IsBucketDescriptorRangeValid(desc, distributed_config_)
                : IsDfsDescriptorRangeValid(desc, distributed_config_);
        if (!range_valid) {
            LOG(ERROR) << "Invalid DFS descriptor range for key " << request.key
                       << ", offset=" << desc.offset
                       << ", object_size=" << desc.object_size
                       << ", aligned_size=" << desc.aligned_size
                       << ", capacity="
                       << (bucket_mode ? distributed_config_.bucket_capacity
                                       : distributed_config_.shard_capacity);
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }

        if (request.slices.size() >
            static_cast<size_t>(std::numeric_limits<int>::max())) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        std::vector<iovec> iovs;
        iovs.reserve(request.slices.size());
        uint64_t total_size = 0;
        bool invalid = false;
        for (const auto& slice : request.slices) {
            if ((!slice.ptr && slice.size > 0) ||
                slice.size >
                    std::numeric_limits<uint64_t>::max() - total_size) {
                invalid = true;
                break;
            }
            total_size += slice.size;
            iovs.push_back({slice.ptr, slice.size});
        }
        if (invalid || total_size != desc.object_size) {
            LOG(WARNING) << "Invalid DFS write request for key " << request.key
                         << ", expected=" << desc.object_size
                         << ", actual=" << total_size;
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        DfsIoOp op{i,
                   i,
                   request.key,
                   desc,
                   std::move(iovs),
                   total_size,
                   static_cast<int64_t>(desc.offset)};
        if (batch_io) {
            ops.push_back(std::move(op));
        } else {
            results[i] = ExecuteSingleIo(op, true);
        }
    }

    if (!batch_io) return results;
    if (bucket_mode) {
        ExecuteBucketBatchIo(ops, results, true);
    } else {
        ExecuteShardBatchIo(ops, results, true);
    }
    return results;
}

tl::expected<DfsReadRequest, ErrorCode>
DistributedStorageBackend::ValidateReadRequest(
    const DfsReadRequest& request) const {
    const auto& desc = request.descriptor;
    if (desc.object_size == 0 ||
        desc.object_size > std::numeric_limits<size_t>::max()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    uint64_t value_offset = 0;
    uint64_t io_bytes = desc.object_size;
    if (UsesObjectStorage()) {
        auto capacity = CalculateSliceBytes(request.slices);
        if (request.slices.empty() || !capacity || *capacity < io_bytes)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    } else {
        const bool range_valid =
            UsesBucketAllocator()
                ? IsBucketDescriptorRangeValid(desc, distributed_config_)
                : IsDfsDescriptorRangeValid(desc, distributed_config_);
        if (!range_valid ||
            request.slices.size() >
                static_cast<size_t>(std::numeric_limits<int>::max()))
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        if (request.range_read) {
            value_offset = request.value_offset;
            auto capacity = CalculateSliceBytes(request.slices);
            if (!capacity || value_offset > desc.object_size ||
                *capacity > desc.object_size - value_offset)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            io_bytes = *capacity;
        }
    }
    if (!UsesObjectStorage() &&
        (desc.offset > std::numeric_limits<uint64_t>::max() - value_offset ||
         desc.offset + value_offset >
             static_cast<uint64_t>(std::numeric_limits<int64_t>::max())))
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    DfsReadRequest validated = request;
    validated.value_offset = value_offset;
    validated.slices.clear();
    uint64_t remaining = io_bytes;
    for (const auto& slice : request.slices) {
        if (!slice.ptr && slice.size != 0)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        const size_t size =
            static_cast<size_t>(std::min<uint64_t>(slice.size, remaining));
        if (size != 0) validated.slices.push_back({slice.ptr, size});
        remaining -= size;
    }
    if (remaining != 0) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    if (!UsesObjectStorage() && request.range_read) {
        // Validate each consumer against a truncated value before sharing its
        // window, without fetching the tail of the value.
        auto file_size = fs_adapter_->GetFileSize(desc.file_path);
        if (!file_size) return tl::make_unexpected(file_size.error());
        if (static_cast<uint64_t>(*file_size) < desc.offset + desc.object_size)
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return validated;
}

std::vector<tl::expected<void, ErrorCode>> DistributedStorageBackend::BatchRead(
    const std::vector<DfsReadRequest>& requests) {
    std::vector<tl::expected<void, ErrorCode>> results(requests.size());
    if (!initialized_) {
        results.assign(requests.size(),
                       tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        return results;
    }
    std::vector<DfsReadRequest> validated(requests.size());
    std::vector<bool> valid(requests.size(), false);
    for (size_t i = 0; i < requests.size(); ++i) {
        auto request = ValidateReadRequest(requests[i]);
        if (!request) {
            results[i] = tl::make_unexpected(request.error());
            continue;
        }
        validated[i] = std::move(*request);
        valid[i] = true;
    }
    bool aliased_destinations = false;
    const auto shareable = ShareableReadDestinations(
        validated, valid,
        UsesObjectStorage() ? &aliased_destinations : nullptr);
    std::vector<std::optional<ReadFlights::Ticket>> tickets(requests.size());
    std::vector<DfsReadRequest> leaders;
    std::vector<size_t> leader_indices;
    for (size_t i = 0; i < requests.size(); ++i) {
        if (!valid[i]) continue;
        if (shareable[i]) {
            auto bytes = CalculateSliceBytes(validated[i].slices);
            const ReadIdentity identity{validated[i].key,
                                        validated[i].descriptor,
                                        validated[i].value_offset, *bytes,
                                        validated[i].source_replica_id};
            tickets[i].emplace(read_flights_.Acquire(identity));
            if (!tickets[i]->IsLeader()) continue;
        }
        leaders.push_back(std::move(validated[i]));
        leader_indices.push_back(i);
    }

    std::vector<bool> finished(leaders.size(), false);
    auto publish = [&](size_t j, const tl::expected<void, ErrorCode>& read) {
        if (j >= leaders.size() || finished[j]) return;
        finished[j] = true;
        const size_t i = leader_indices[j];
        results[i] = read;
        if (!tickets[i]) return;
        const bool joined = tickets[i]->Retire();
        SharedRead shared = std::shared_ptr<const std::vector<char>>{};
        if (!read) {
            shared = tl::make_unexpected(read.error());
        } else if (joined) {
            try {
                auto bytes = CalculateSliceBytes(leaders[j].slices);
                auto snapshot = std::make_shared<std::vector<char>>(
                    static_cast<size_t>(*bytes));
                size_t offset = 0;
                for (const auto& slice : leaders[j].slices) {
                    std::memcpy(snapshot->data() + offset, slice.ptr,
                                slice.size);
                    offset += slice.size;
                }
                shared = std::move(snapshot);
            } catch (...) {
                // The producer's direct read remains successful if retaining
                // bytes for other consumers fails.
                shared = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        }
        tickets[i]->Publish(std::move(shared));
        tickets[i].reset();
    };
    // Register every leader before any I/O or follower wait. The adapter can
    // complete independent sub-batches without holding unrelated joined reads.
    auto reads =
        BatchReadOnce(leaders, publish, !aliased_destinations, leader_indices);
    if (reads.size() != leaders.size())
        reads.assign(leaders.size(),
                     tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
    for (size_t j = 0; j < leaders.size(); ++j)
        if (!finished[j]) publish(j, reads[j]);
    for (size_t i = 0; i < requests.size(); ++i) {
        if (!tickets[i]) continue;
        try {
            const auto& shared = tickets[i]->Result().get();
            if (!shared) {
                results[i] = tl::make_unexpected(shared.error());
            } else if (!*shared) {
                results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            } else {
                size_t offset = 0;
                for (const auto& slice : validated[i].slices) {
                    std::memcpy(slice.ptr, (*shared)->data() + offset,
                                slice.size);
                    offset += slice.size;
                }
            }
        } catch (const std::future_error&) {
            results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
DistributedStorageBackend::BatchReadOnce(
    const std::vector<DfsReadRequest>& requests,
    const ReadCompletion& completed, bool allow_early_completion,
    std::span<const size_t> request_indices) {
    std::vector<tl::expected<void, ErrorCode>> results(requests.size());
    if (requests.empty()) return results;
    if (UsesObjectStorage()) {
        std::vector<ObjectGetRequest> object_requests;
        std::vector<std::vector<char>> staging_buffers(requests.size());
        object_requests.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& request = requests[i];
            void* buffer =
                request.slices.empty() ? nullptr : request.slices.front().ptr;
            if (request.slices.size() > 1) {
                staging_buffers[i].resize(
                    static_cast<size_t>(request.descriptor.object_size));
                buffer = staging_buffers[i].data();
            }
            object_requests.push_back(
                {request.key, buffer,
                 static_cast<size_t>(request.descriptor.object_size)});
        }
        std::vector<bool> finished(requests.size(), false);
        auto complete_object =
            [&](size_t i, const tl::expected<size_t, ErrorCode>& read) {
                if (i >= requests.size() || finished[i]) return;
                if (!read) {
                    results[i] = tl::make_unexpected(read.error());
                } else if (*read != object_requests[i].size) {
                    results[i] = tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                } else if (!staging_buffers[i].empty()) {
                    size_t offset = 0;
                    for (const auto& slice : requests[i].slices) {
                        std::memcpy(slice.ptr,
                                    staging_buffers[i].data() + offset,
                                    slice.size);
                        offset += slice.size;
                    }
                }
                finished[i] = true;
                if (completed) completed(i, results[i]);
            };
        // Staging hides scatter aliases from the provider. For such batches,
        // finish all provider writes before copying back in original order.
        auto object_results =
            allow_early_completion
                ? object_storage_adapter_->GetBatchWithCompletion(
                      object_requests, complete_object)
                : object_storage_adapter_->GetBatch(object_requests);
        if (object_results.size() != requests.size())
            object_results.assign(
                requests.size(),
                tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        for (size_t i = 0; i < requests.size(); ++i)
            if (!finished[i]) complete_object(i, object_results[i]);
        return results;
    }
    // Storage layout: bucket I/O uses temporary fds and completes short reads;
    // shard I/O reuses cached fds and fails short reads.
    const bool bucket_mode = UsesBucketAllocator();
    // Only collect scalar bucket reads when adjacent requests can share an fd;
    // single-item and fully interleaved batches retain their original path.
    // Native batching and shard locking keep their existing selection.
    const bool native_batch_io = fs_adapter_->SupportsBatchIo();
    bool reuse_bucket_fd = false;
    if (!native_batch_io && bucket_mode) {
        for (size_t i = 1; i < requests.size(); ++i) {
            if (request_indices[i] == request_indices[i - 1] + 1 &&
                requests[i].descriptor.file_path ==
                    requests[i - 1].descriptor.file_path &&
                requests[i].descriptor.shard_idx ==
                    requests[i - 1].descriptor.shard_idx) {
                reuse_bucket_fd = true;
                break;
            }
        }
    }
    // A batch is submitted as one batch by adapters that opt in, and by
    // scalar bucket reads whose adjacent requests can share an fd. The rest
    // execute one read at a time through ExecuteSingleIo, preserving
    // per-request bucket handles and shard I/O locking, optionally fanned out
    // over dfs_read_pool_.
    const bool batch_io = native_batch_io || reuse_bucket_fd;
    std::vector<DfsIoOp> ops;
    ops.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        std::vector<iovec> iovs;
        iovs.reserve(request.slices.size());
        for (const auto& slice : request.slices)
            iovs.push_back({slice.ptr, slice.size});
        const auto bytes = CalculateSliceBytes(request.slices);
        // Ops are collected for every request, not only for the batched
        // path: the fan-out below drains them from a shared cursor.
        ops.push_back(DfsIoOp{i, request_indices[i], request.key,
                              request.descriptor, std::move(iovs), *bytes,
                              static_cast<int64_t>(request.descriptor.offset +
                                                   request.value_offset)});
    }

    if (batch_io) {
        if (bucket_mode) {
            ExecuteBucketBatchIo(ops, results, false);
        } else {
            ExecuteShardBatchIo(ops, results, false);
        }
        return results;
    }

    const size_t n = ops.size();
    if (n == 0) return results;

    // The caller and up to dfs_read_threads_ pool workers claim ops from a
    // shared cursor. The caller always participates, so concurrent callers are
    // never capped by the pool size, and with no workers this is the serial
    // loop. The shared state is heap-owned because a worker may run after this
    // frame returns; it then only sees next_index >= total and never touches
    // ops or results.
    struct ReadFanout {
        std::atomic<size_t> next_index{0};
        std::atomic<size_t> remaining{0};
        std::mutex done_mutex;
        std::condition_variable done_cv;
        size_t total = 0;
    };
    auto state = std::make_shared<ReadFanout>();
    state->total = n;
    state->remaining.store(n, std::memory_order_relaxed);

    auto* ops_ptr = &ops;
    auto* results_ptr = &results;

    // Nothing may escape drain: a throw on a pool worker terminates the
    // process, and on the caller it would destroy results while workers still
    // write to it. Every claimed op must also decrement remaining.
    auto drain = [this, state, ops_ptr, results_ptr]() {
        size_t i;
        while ((i = state->next_index.fetch_add(1, std::memory_order_relaxed)) <
               state->total) {
            auto& op = (*ops_ptr)[i];
            try {
                (*results_ptr)[op.index] = ExecuteSingleIo(op, false);
            } catch (...) {
                (*results_ptr)[op.index] =
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                try {
                    LOG(ERROR) << "DFS read threw for key " << op.key
                               << ", failing the request";
                } catch (...) {
                }
            }
            if (state->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                std::lock_guard<std::mutex> lock(state->done_mutex);
                state->done_cv.notify_one();
            }
        }
    };

    // Each bucket read holds its own fd, so bucket layout keeps the caller plus
    // workers within kMaxOpenBucketsPerBatch.
    size_t pool_workers =
        dfs_read_pool_ ? std::min(static_cast<size_t>(dfs_read_threads_), n - 1)
                       : 0;
    if (bucket_mode) {
        pool_workers = std::min(pool_workers, kMaxOpenBucketsPerBatch - 1);
    }
    // Reads whose destinations overlap cannot run concurrently: only the serial
    // loop orders them. BatchRead keeps such requests out of read coalescing,
    // so every one of them arrives here as a leader, and two workers writing
    // one buffer is a data race. The caller alone drains the cursor then.
    bool aliased = false;
    ShareableReadDestinations(
        requests, std::vector<bool>(requests.size(), true), &aliased);
    if (aliased) pool_workers = 0;
    // Helper jobs waiting in the pool queue are bounded across calls, and a
    // job frees its slot as soon as a worker picks it up. The bound is a
    // safeguard rather than a scheduling knob: once it is reached, later calls
    // get no helpers and their tail latency rises, so it is set high enough
    // (kQueuedJobsPerThread times dfs_read_threads_) that up to that many
    // concurrent calls can each queue a full set of helpers. A job may still
    // start after this call returns, but busy workers cannot accumulate jobs
    // without limit. Without a free slot, or once the pool is stopped and
    // enqueue() throws, the caller reads the rest itself.
    constexpr size_t kQueuedJobsPerThread = 64;
    const auto job_limit =
        kQueuedJobsPerThread * static_cast<size_t>(dfs_read_threads_);
    for (size_t t = 0; t < pool_workers; ++t) {
        size_t jobs = dfs_read_jobs_.load(std::memory_order_relaxed);
        while (jobs < job_limit &&
               !dfs_read_jobs_.compare_exchange_weak(
                   jobs, jobs + 1, std::memory_order_relaxed)) {
        }
        if (jobs >= job_limit) break;
        try {
            dfs_read_pool_->enqueue([this, drain]() {
                dfs_read_jobs_.fetch_sub(1, std::memory_order_relaxed);
                drain();
            });
        } catch (...) {
            dfs_read_jobs_.fetch_sub(1, std::memory_order_relaxed);
            break;
        }
    }

    drain();

    std::unique_lock<std::mutex> lock(state->done_mutex);
    state->done_cv.wait(lock, [&state] {
        return state->remaining.load(std::memory_order_acquire) == 0;
    });
    return results;
}

ObjectStorageIoResults DistributedStorageBackend::BatchDeleteObjects(
    std::span<const std::string> logical_keys) {
    if (!initialized_ || !UsesObjectStorage() || !object_storage_adapter_) {
        return ObjectStorageIoResults(
            logical_keys.size(),
            tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE));
    }
    ReadInvalidation mutation(
        *this,
        std::vector<std::string>(logical_keys.begin(), logical_keys.end()));
    return object_storage_adapter_->DeleteBatch(logical_keys);
}

tl::expected<void, ErrorCode> DistributedStorageBackend::BatchLoad(
    std::unordered_map<std::string, Slice>& batched_slices) {
    if (!UsesObjectStorage()) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (!initialized_) {
        LOG(ERROR) << "DistributedStorageBackend is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::vector<ObjectGetRequest> requests;
    requests.reserve(batched_slices.size());
    for (auto& [key, slice] : batched_slices) {
        requests.push_back({key, slice.ptr, slice.size});
    }
    auto results = object_storage_adapter_->GetBatch(requests);
    if (results.size() != requests.size()) {
        LOG(ERROR)
            << "Object storage returned an invalid GET batch result count";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            return tl::make_unexpected(results[i].error());
        }
        if (*results[i] != requests[i].size) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
    }
    return {};
}

tl::expected<bool, ErrorCode> DistributedStorageBackend::IsExist(
    const std::string& key) {
    if (!UsesObjectStorage()) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (!initialized_) {
        LOG(ERROR) << "DistributedStorageBackend is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return object_storage_adapter_->Exists(key);
}

tl::expected<bool, ErrorCode> DistributedStorageBackend::IsEnableOffloading() {
    return UsesObjectStorage();
}

tl::expected<void, ErrorCode> DistributedStorageBackend::ScanMeta(
    const std::function<
        ErrorCode(const std::vector<std::string>& keys,
                  std::vector<StorageObjectMetadata>& metadatas)>& handler) {
    if (!UsesObjectStorage()) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (!initialized_) {
        LOG(ERROR) << "DistributedStorageBackend is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::vector<std::string> batch_keys;
    std::vector<StorageObjectMetadata> batch_metas;
    const size_t batch_limit = static_cast<size_t>(std::max<int64_t>(
        1, file_storage_config_.scanmeta_iterator_keys_limit));

    auto key_infos = object_storage_adapter_->ListKeys();
    if (!key_infos) {
        LOG(ERROR) << "Failed to list keys from object storage adapter: "
                   << static_cast<int>(key_infos.error());
        return tl::make_unexpected(key_infos.error());
    }

    for (const auto& info : *key_infos) {
        batch_keys.push_back(info.logical_key);
        batch_metas.emplace_back(-1, 0,
                                 static_cast<int64_t>(info.logical_key.size()),
                                 static_cast<int64_t>(info.size), "");
        if (batch_keys.size() >= batch_limit) {
            auto err = handler(batch_keys, batch_metas);
            if (err != ErrorCode::OK) return tl::make_unexpected(err);
            batch_keys.clear();
            batch_metas.clear();
        }
    }
    if (!batch_keys.empty()) {
        auto err = handler(batch_keys, batch_metas);
        if (err != ErrorCode::OK) return tl::make_unexpected(err);
    }
    return {};
}

}  // namespace mooncake
