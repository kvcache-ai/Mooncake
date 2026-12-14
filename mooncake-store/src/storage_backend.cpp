#include "serializer.h"
#include "storage_backend.h"

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <errno.h>
#include <climits>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <limits>
#include <future>

#include <array>
#include <cctype>
#include <optional>
#include <regex>
#include <string>
#include <thread>
#include <vector>
#include <algorithm>
#include <chrono>
#include <unordered_set>

#include <ylt/struct_pb.hpp>

#include "mutex.h"
#include "nvme_kv/backend.h"
#include "common/timestamp.h"
#include "common/file_util.h"
#include "crc32c.h"
#include "environ.h"
#include "environment_variables.h"
#ifdef STORE_USE_GDS
#include "gds_file.h"
#endif

#include <ylt/util/tl/expected.hpp>

namespace {
struct FdGuard {
    int fd = -1;
    explicit FdGuard(int f) : fd(f) {}
    ~FdGuard() {
        if (fd >= 0) close(fd);
    }
    FdGuard(const FdGuard&) = delete;
    FdGuard& operator=(const FdGuard&) = delete;
    int get() const { return fd; }
    int release() {
        int r = fd;
        fd = -1;
        return r;
    }
};

// ", errno=<n> (<strerror>)" for a failed syscall, empty for a logical
// failure (errno 0).
std::string ErrnoSuffix(int err) {
    if (err == 0) return "";
    return ", errno=" + std::to_string(err) + " (" + strerror(err) + ")";
}
}  // namespace

#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "storage/distributed/posix_fs_adapter.h"
#ifdef HAVE_OSS_ADAPTER
#include "storage/distributed/oss_adapter.h"
#endif
#ifdef HAVE_S3_ADAPTER
#include "storage/distributed/s3_adapter.h"
#endif
#ifdef USE_3FS
#include "storage/distributed/hf3fs_adapter.h"
#endif

namespace mooncake {

namespace {

// True when `other` is `base` itself or lives underneath it. Compares path
// components so that "/data/d1" is not treated as nested inside "/data/d".
bool PathContainsOrEquals(const std::string& base, const std::string& other) {
    std::filesystem::path base_path(base);
    std::filesystem::path other_path(other);
    auto base_it = base_path.begin();
    auto other_it = other_path.begin();
    for (; base_it != base_path.end(); ++base_it, ++other_it) {
        if (other_it == other_path.end() || *other_it != *base_it) {
            return false;
        }
    }
    return true;
}

bool StreamCompletionUnknown(ErrorCode code) {
    return code == ErrorCode::RPC_FAIL || code == ErrorCode::RPC_TIMEOUT;
}

// Use a buffered descriptor for format prefixes and the streaming callback.
tl::expected<size_t, ErrorCode> WriteStreamFile(
    StorageFile& file, const std::vector<iovec>& iovs, uint64_t offset,
    const StorageBackendInterface::StreamWriter& writer,
    const StorageBackendInterface::DiskErrorObserver& observer = {}) {
    auto fail = [&](ErrorCode code, int err, const char* op) {
        if (observer) observer(err, op);
        return tl::make_unexpected(code);
    };
    FdGuard fd(open(file.filename().c_str(), O_RDWR));
    if (fd.get() < 0) return fail(ErrorCode::FILE_OPEN_FAIL, errno, "open");
    uint64_t cursor = offset;
    for (const auto& io : iovs) {
        if (!io.iov_base) {
            auto result = writer(fd.get(), cursor, io.iov_len);
            if (!result) return tl::make_unexpected(result.error());
        } else {
            size_t done = 0;
            while (done < io.iov_len) {
                ssize_t n = pwrite(fd.get(),
                                   static_cast<const char*>(io.iov_base) + done,
                                   io.iov_len - done, cursor + done);
                if (n < 0 && errno == EINTR) continue;
                if (n <= 0) {
                    return fail(ErrorCode::FILE_WRITE_FAIL,
                                n == 0 ? EIO : errno, "pwrite");
                }
                done += n;
            }
        }
        cursor += io.iov_len;
    }
    if (fdatasync(fd.get()) != 0) {
        return fail(ErrorCode::FILE_WRITE_FAIL, errno, "fdatasync");
    }
    return cursor - offset;
}
}  // namespace

std::string StorageBackend::GetActualFsdir() const {
    std::string actual_fsdir = fsdir_;
    if (actual_fsdir.rfind("moon_", 0) == 0) {
        actual_fsdir = actual_fsdir.substr(5);
    }
    return actual_fsdir;
}

void StorageBackend::RecalculateAvailableSpace() {
    if (total_space_ >= used_space_) {
        available_space_ = total_space_ - used_space_;
    } else {
        available_space_ = 0;
    }
}

bool StorageBackend::IsEvictionEnabled() const { return enable_eviction_; }

Mutex& StorageBackend::GetFilePathMutex(const std::string& path) {
    return file_path_mutexes_[std::hash<std::string>{}(path) %
                              kFilePathLockCount];
}

bool StorageBackend::IsFilePendingEviction(const std::string& path) const {
    std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
    return pending_eviction_paths_.find(path) != pending_eviction_paths_.end();
}

tl::expected<void, ErrorCode> StorageBackend::Init(uint64_t quota_bytes = 0) {
    if (initialized_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "StorageBackend is already initialized. Skipping.";
        return {};
    }

    namespace fs = std::filesystem;
    std::string actual_fsdir = GetActualFsdir();
    fs::path storage_root = fs::path(root_dir_) / actual_fsdir;

    std::error_code ec;
    if (!fs::exists(storage_root)) {
        fs::create_directories(storage_root, ec);
        if (ec) {
            LOG(ERROR) << "Failed to create storage root directory: "
                       << storage_root;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    // Incomplete streams live outside the key fanout and are never recovered.
    fs::remove_all(storage_root / ".streaming", ec);
    if (ec) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    if (!IsEvictionEnabled()) {
        initialized_.store(true, std::memory_order_release);
        return {};
    }
    const auto space_info = fs::space(storage_root, ec);
    if (ec) {
        LOG(ERROR) << "Init: Failed to get disk space info: " << ec.message();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    LOG(INFO) << "Reconstructing storage state from disk at: " << storage_root;
    std::vector<fs::directory_entry> existing_files;
    try {
        for (const auto& entry :
             fs::recursive_directory_iterator(storage_root)) {
            if (entry.is_regular_file(ec) && !ec) {
                existing_files.push_back(entry);
            }
        }
    } catch (const fs::filesystem_error& e) {
        LOG(ERROR) << "Error during disk scan for state reconstruction: "
                   << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    FileUtil::SortByCreationTime(existing_files);
    bool eviction_needed = false;
    {
        std::unique_lock<std::shared_mutex> space_lock(space_mutex_);
        std::unique_lock<std::shared_mutex> queue_lock(file_queue_mutex_);
        used_space_ = 0;

        for (const auto& entry : existing_files) {
            uint64_t file_size = entry.file_size(ec);
            if (!ec) {
                const std::string& path_str = entry.path().string();
                file_write_queue_.push_back({path_str, file_size, ""});
                file_queue_map_[path_str] = std::prev(file_write_queue_.end());
                used_space_ += file_size;
            } else {
                LOG(WARNING) << "Could not get size of existing file "
                             << entry.path() << ", skipping.";
            }
        }
        if (quota_bytes > 0) {
            total_space_ = quota_bytes;
        } else {
            constexpr double kDefaultQuotaPercentage = 0.9;
            total_space_ = static_cast<uint64_t>(space_info.capacity *
                                                 kDefaultQuotaPercentage);
        }
        if (total_space_ >= used_space_) {
            RecalculateAvailableSpace();
        } else {
            // Only enable eviction for local storage
            if (IsEvictionEnabled()) {
                eviction_needed = true;
                available_space_ = -1;
                LOG(WARNING)
                    << "Existing used space (" << used_space_
                    << ") exceeds the new quota (" << total_space_
                    << "). Eviction will be triggered after initial setup.";
            } else {
                // Eviction disabled, just log a warning but don't trigger
                // eviction
                LOG(WARNING) << "Existing used space (" << used_space_
                             << ") exceeds the new quota (" << total_space_
                             << "). Eviction is disabled.";
                RecalculateAvailableSpace();  // Still calculate available space
            }
        }
    }
    if (eviction_needed) {
        if (!InitQuotaEvict()) {
            LOG(ERROR) << "Initialization failed due to failure in enforcing "
                          "storage quota.";
            initialized_.store(false, std::memory_order_release);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    {
        std::unique_lock<std::shared_mutex> lock(space_mutex_);
        RecalculateAvailableSpace();

        LOG(INFO) << "Init: "
                  << "Quota: " << total_space_ << ", Used: " << used_space_
                  << ", Available: " << available_space_;
    }

    initialized_.store(true, std::memory_order_release);
    return {};
}

bool StorageBackend::InitQuotaEvict() {
    size_t initial_queue_size;
    {
        std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
        initial_queue_size = file_write_queue_.size();
    }

    const size_t kMaxEvictionAttempts = initial_queue_size + 100;
    size_t eviction_attempts = 0;

    while (eviction_attempts < kMaxEvictionAttempts) {
        if (used_space_ <= total_space_) {
            break;
        }

        FileRecord evicted = EvictFile();
        if (evicted.path.empty()) {
            LOG(ERROR) << "Failed to evict file to meet quota. "
                       << "The queue might be empty or a file is unremovable.";
            return false;
        }
        eviction_attempts++;
    }

    if (used_space_ > total_space_) {
        LOG(ERROR) << "Could not bring storage usage under quota after "
                   << eviction_attempts << " eviction attempts.";
        return false;
    }

    // Recalculate available_space_ after eviction
    {
        std::unique_lock<std::shared_mutex> lock(space_mutex_);
        RecalculateAvailableSpace();
    }

    return true;
}

tl::expected<std::vector<std::string>, ErrorCode> StorageBackend::StoreObject(
    const std::string& path, const std::vector<Slice>& slices,
    const std::string& key,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    size_t total_size = 0;
    for (const auto& slice : slices) {
        total_size += slice.size;
    }

    // For eviction-enabled mode, check space and reserve
    std::vector<std::string> evicted_keys;
    uint64_t reserved_size = 0;
    if (IsEvictionEnabled()) {
        if (!initialized_.load(std::memory_order_acquire)) {
            LOG(ERROR)
                << "StorageBackend is not initialized. Call Init() before "
                   "storing objects.";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        auto space_result = EnsureDiskSpace(total_size, eviction_handler);
        if (!space_result) {
            return tl::make_unexpected(space_result.error());
        }
        evicted_keys = std::move(space_result.value());
        reserved_size = total_size;
    }

    MutexLocker path_locker(&GetFilePathMutex(path));
    if (IsEvictionEnabled() && IsFilePendingEviction(path)) {
        ReleaseSpace(reserved_size);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    // Create file and write data (common logic for both modes)
    auto file_result = CreateFileForWriting(path, reserved_size);
    if (!file_result) {
        return tl::make_unexpected(file_result.error());
    }

    auto write_result =
        WriteSlicesToFile(file_result.value(), path, slices, reserved_size);
    if (!write_result) {
        return tl::make_unexpected(write_result.error());
    }

    // For eviction-enabled mode, add file to tracking queue
    if (IsEvictionEnabled()) {
        AddFileToWriteQueue(path, total_size, key);
    }

    return evicted_keys;
}

tl::expected<std::vector<std::string>, ErrorCode> StorageBackend::StoreObject(
    const std::string& path, const std::string& str, const std::string& key,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    return StoreObject(path, std::span<const char>(str.data(), str.size()), key,
                       eviction_handler);
}

tl::expected<std::vector<std::string>, ErrorCode> StorageBackend::StoreObject(
    const std::string& path, std::span<const char> data, const std::string& key,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    size_t file_total_size = data.size();

    // For eviction-enabled mode, check space and reserve
    std::vector<std::string> evicted_keys;
    uint64_t reserved_size = 0;
    if (IsEvictionEnabled()) {
        if (!initialized_.load(std::memory_order_acquire)) {
            LOG(ERROR)
                << "StorageBackend is not initialized. Call Init() before "
                   "storing objects.";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        auto space_result = EnsureDiskSpace(file_total_size, eviction_handler);
        if (!space_result) {
            return tl::make_unexpected(space_result.error());
        }
        evicted_keys = std::move(space_result.value());
        reserved_size = file_total_size;
    }

    MutexLocker path_locker(&GetFilePathMutex(path));
    if (IsEvictionEnabled() && IsFilePendingEviction(path)) {
        ReleaseSpace(reserved_size);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    // Create file and write data (common logic for both modes)
    auto file_result = CreateFileForWriting(path, reserved_size);
    if (!file_result) {
        return tl::make_unexpected(file_result.error());
    }

    auto write_result =
        WriteDataToFile(file_result.value(), path, data, reserved_size);
    if (!write_result) {
        return tl::make_unexpected(write_result.error());
    }

    // For eviction-enabled mode, add file to tracking queue
    if (IsEvictionEnabled()) {
        AddFileToWriteQueue(path, file_total_size, key);
    }

    return evicted_keys;
}

tl::expected<int64_t, ErrorCode> StorageBackendInterface::OffloadStream(
    const std::string&, uint64_t, const StreamWriter&, CompleteHandler,
    EvictionHandler) {
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

tl::expected<std::vector<std::string>, ErrorCode>
StorageBackend::StoreObjectStream(
    const std::string& path, const std::string& prefix, uint64_t size,
    const std::string& key, const StorageBackendInterface::StreamWriter& writer,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    const uint64_t total = prefix.size() + size;
    std::vector<std::string> evicted;
    uint64_t reserved = 0;
    if (IsEvictionEnabled()) {
        auto result = EnsureDiskSpace(total, eviction_handler);
        if (!result) return tl::make_unexpected(result.error());
        evicted = std::move(*result);
        reserved = total;
    }
    MutexLocker lock(&GetFilePathMutex(path));
    if (IsEvictionEnabled() && IsFilePendingEviction(path)) {
        ReleaseSpace(reserved);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    // A failed/cancelled stream has no recoverable key file.
    auto temporary =
        (std::filesystem::path(root_dir_) / GetActualFsdir() / ".streaming" /
         std::to_string(std::hash<std::string>{}(path)))
            .string();
    ResolvePath(path);
    auto created = CreateFileForWriting(temporary, reserved);
    if (!created) return tl::make_unexpected(created.error());
    std::vector<iovec> iovs{{const_cast<char*>(prefix.data()), prefix.size()},
                            {nullptr, static_cast<size_t>(size)}};
    auto result = WriteStreamFile(**created, iovs, 0, writer);
    if (!result || rename(temporary.c_str(), path.c_str()) != 0) {
        created->reset();
        unlink(temporary.c_str());
        ReleaseSpace(reserved);
        return tl::make_unexpected(result ? ErrorCode::FILE_WRITE_FAIL
                                          : result.error());
    }
    if (IsEvictionEnabled()) AddFileToWriteQueue(path, total, key);
    return evicted;
}

tl::expected<void, ErrorCode> StorageBackendInterface::BatchLoadSpans(
    std::unordered_map<std::string, StorageValueSpan>& spans) {
    bool partial = false;
    std::unordered_map<std::string, Slice> full;
    full.reserve(spans.size());
    for (const auto& [key, span] : spans) {
        if (span.offset != 0 ||
            (span.object_size != 0 && span.object_size != span.slice.size)) {
            partial = true;
            break;
        }
        full.emplace(key, span.slice);
    }
    if (!partial) {
        auto loaded = BatchLoad(full);
        if (!loaded) return loaded;
        for (auto& [key, slice] : full) {
            spans.at(key).slice.ptr = slice.ptr;
        }
        return {};
    }

    // Backends without a seek override still return the requested window.
    // They read the whole value first; bucket and offset-allocator overrides
    // avoid that.
    for (auto& [key, span] : spans) {
        if (span.slice.ptr == nullptr || span.object_size == 0 ||
            span.offset > span.object_size ||
            span.slice.size > span.object_size - span.offset) {
            LOG(ERROR) << "Invalid value span for key: " << key;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        std::vector<char> object(static_cast<size_t>(span.object_size));
        std::unordered_map<std::string, Slice> one{
            {key, Slice{object.data(), object.size()}}};
        auto loaded = BatchLoad(one);
        if (!loaded) return loaded;
        std::memcpy(span.slice.ptr,
                    static_cast<const char*>(one.at(key).ptr) + span.offset,
                    span.slice.size);
    }
    return {};
}

tl::expected<void, ErrorCode> StorageBackend::LoadObject(
    const std::string& path, std::vector<Slice>& slices, int64_t length,
    int64_t file_offset) {
    if (file_offset < 0) {
        LOG(ERROR) << "Negative file offset for: " << path;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    ResolvePath(path);
    auto file = create_file(path, FileMode::Read);
    if (!file) {
        LOG(ERROR) << "Failed to open file for reading: " << path;
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    off_t current_offset = static_cast<off_t>(file_offset);
    int64_t total_bytes_processed = 0;

    std::vector<iovec> iovs_chunk;
    off_t chunk_start_offset = 0;
    int64_t chunk_length = 0;

    auto process_chunk = [&]() -> tl::expected<void, ErrorCode> {
        if (iovs_chunk.empty()) {
            return {};
        }

        auto read_result = file->vector_read(
            iovs_chunk.data(), static_cast<int>(iovs_chunk.size()),
            chunk_start_offset);
        if (!read_result) {
            LOG(ERROR) << "vector_read failed for chunk at offset "
                       << chunk_start_offset << " for path: " << path
                       << ", error: " << read_result.error();
            return tl::make_unexpected(read_result.error());
        }
        if (*read_result != static_cast<size_t>(chunk_length)) {
            LOG(ERROR) << "Read size mismatch for chunk in path: " << path
                       << ", expected: " << chunk_length
                       << ", got: " << *read_result;
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }

        total_bytes_processed += chunk_length;

        iovs_chunk.clear();
        chunk_length = 0;

        return {};
    };

    for (const auto& slice : slices) {
        if (slice.ptr != nullptr) {
            if (iovs_chunk.empty()) {
                chunk_start_offset = current_offset;
            }
            iovs_chunk.push_back({slice.ptr, slice.size});
            chunk_length += slice.size;
        } else {
            auto result = process_chunk();
            if (!result) {
                return result;
            }

            total_bytes_processed += slice.size;
        }

        current_offset += slice.size;
    }

    auto result = process_chunk();
    if (!result) {
        return result;
    }

    if (total_bytes_processed != length) {
        LOG(ERROR) << "Total read size mismatch for: " << path
                   << ", expected: " << length
                   << ", got: " << total_bytes_processed;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    return {};
}

tl::expected<void, ErrorCode> StorageBackend::LoadObject(
    const std::string& path, std::string& str, int64_t length) {
    ResolvePath(path);
    auto file = create_file(path, FileMode::Read);
    if (!file) {
        LOG(ERROR) << "Failed to open file for reading: " << path;
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    auto read_result = file->read(str, length);
    if (!read_result) {
        LOG(ERROR) << "read failed for: " << path
                   << ", error: " << read_result.error();
        return tl::make_unexpected(read_result.error());
    }
    if (*read_result != static_cast<size_t>(length)) {
        LOG(ERROR) << "Read size mismatch for: " << path
                   << ", expected: " << length << ", got: " << *read_result;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    return {};
}

tl::expected<void, ErrorCode> StorageBackend::RemoveFile(
    const std::string& path) {
    namespace fs = std::filesystem;
    // StoreObject holds the same striped path lock across file creation, write,
    // and queue insertion. Acquiring it here serializes deletion with those
    // operations without relying on a timing delay.
    MutexLocker path_locker(&GetFilePathMutex(path));

    // Eviction disabled, use simple delete (no queue tracking)
    if (!IsEvictionEnabled()) {
        std::error_code ec;
        fs::remove(path, ec);
        if (ec && ec != std::errc::no_such_file_or_directory) {
            LOG(ERROR) << "Failed to delete file: " << path
                       << ", error: " << ec.message();
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return {};
    }

    // Eviction-enabled logic (local mode)
    uint64_t file_size = 0;
    std::error_code ec;
    {
        std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
        auto map_it = file_queue_map_.find(path);
        if (map_it != file_queue_map_.end()) {
            file_size = map_it->second->size;
        } else {
            lock.unlock();
            LOG(WARNING) << "File not found in tracking queue, assuming it's "
                            "already removed or untracked: "
                         << path;
            if (fs::exists(path, ec) || ec)
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            return {};
        }
    }

    if (fs::remove(path, ec)) {
        LOG(INFO) << "Successfully removed file: " << path;
    } else {
        if (ec && ec != std::errc::no_such_file_or_directory) {
            LOG(ERROR) << "Failed to remove file: " << path
                       << ", Error: " << ec.message();
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
    }

    RemoveFileFromWriteQueue(path);

    ReleaseSpace(file_size);
    return {};
}

void StorageBackend::RemoveByRegex(const std::string& regex_pattern) {
    namespace fs = std::filesystem;
    std::regex pattern;
    try {
        pattern = std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern for storage removal: "
                   << regex_pattern << ", error: " << e.what();
        return;
    }

    // Eviction disabled, use simple delete (no queue tracking)
    if (!IsEvictionEnabled()) {
        fs::path storage_root = fs::path(root_dir_) / fsdir_;
        if (!fs::exists(storage_root) || !fs::is_directory(storage_root)) {
            LOG(WARNING) << "Storage root directory does not exist: "
                         << storage_root;
            return;
        }

        std::vector<fs::path> paths_to_remove;

        for (const auto& entry :
             fs::recursive_directory_iterator(storage_root)) {
            if (fs::is_regular_file(entry.status())) {
                std::string filename = entry.path().filename().string();

                if (std::regex_search(filename, pattern)) {
                    paths_to_remove.push_back(entry.path());
                }
            }
        }

        for (const auto& path : paths_to_remove) {
            RemoveFile(path.string());
        }

        return;
    }

    // Eviction-enabled logic (local mode)
    std::vector<std::string> paths_to_remove;
    {
        std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
        for (const auto& record : file_write_queue_) {
            std::string filename = fs::path(record.path).filename().string();
            if (std::regex_search(filename, pattern)) {
                paths_to_remove.push_back(record.path);
            }
        }
    }

    for (const auto& path : paths_to_remove) {
        RemoveFile(path);
    }
}

void StorageBackend::RemoveAll() {
    namespace fs = std::filesystem;

    // Eviction disabled, use simple delete (no queue tracking)
    if (!IsEvictionEnabled()) {
        std::vector<std::string> paths_to_remove;
        // Iterate through the root directory and remove all files
        for (const auto& entry : fs::directory_iterator(root_dir_)) {
            if (fs::is_regular_file(entry.status())) {
                paths_to_remove.push_back(entry.path().string());
            }
        }
        for (const auto& path : paths_to_remove) {
            RemoveFile(path);
        }
        return;
    }

    // Eviction-enabled logic (local mode)
    try {
        std::vector<std::string> paths_to_remove;
        {
            std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
            paths_to_remove.reserve(file_write_queue_.size());
            for (const auto& record : file_write_queue_) {
                paths_to_remove.push_back(record.path);
            }
        }

        for (const auto& path : paths_to_remove) {
            RemoveFile(path);
        }
    } catch (const fs::filesystem_error& e) {
        LOG(ERROR) << "Filesystem error when removing all files: " << e.what();
    }
}

void StorageBackend::ResolvePath(const std::string& path) const {
    // Safely construct path using std::filesystem
    namespace fs = std::filesystem;
    fs::path full_path = path;

    // Create all parent directories if they don't exist
    std::error_code ec;
    fs::path parent_path = full_path.parent_path();
    if (!parent_path.empty() && !fs::exists(parent_path)) {
        if (!fs::create_directories(parent_path, ec) && ec) {
            LOG(ERROR) << "Failed to create directories: " << parent_path
                       << ", error: " << ec.message();
        }
    }
}

tl::expected<std::unique_ptr<StorageFile>, ErrorCode>
StorageBackend::CreateFileForWriting(const std::string& path,
                                     uint64_t reserved_size) {
    ResolvePath(path);
    auto file = create_file(path, FileMode::Write);
    if (!file) {
        LOG(ERROR) << "Failed to open file for writing: " << path;
        if (reserved_size > 0) {
            ReleaseSpace(reserved_size);
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return file;
}

tl::expected<size_t, ErrorCode> StorageBackend::WriteSlicesToFile(
    std::unique_ptr<StorageFile>& file, const std::string& path,
    const std::vector<Slice>& slices, uint64_t reserved_size) {
    std::vector<iovec> iovs;
    iovs.reserve(slices.size());
    size_t slices_total_size = 0;
    for (const auto& slice : slices) {
        iovec io{slice.ptr, slice.size};
        iovs.push_back(io);
        slices_total_size += slice.size;
    }

    auto write_result =
        file->vector_write(iovs.data(), static_cast<int>(iovs.size()), 0);
    if (!write_result) {
        LOG(ERROR) << "vector_write failed for: " << path
                   << ", error: " << write_result.error();
        if (reserved_size > 0) {
            ReleaseSpace(reserved_size);
        }
        return tl::make_unexpected(write_result.error());
    }

    if (*write_result != slices_total_size) {
        LOG(ERROR) << "Write size mismatch for: " << path
                   << ", expected: " << slices_total_size
                   << ", got: " << *write_result;
        if (reserved_size > 0) {
            ReleaseSpace(reserved_size);
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    return slices_total_size;
}

tl::expected<size_t, ErrorCode> StorageBackend::WriteDataToFile(
    std::unique_ptr<StorageFile>& file, const std::string& path,
    std::span<const char> data, uint64_t reserved_size) {
    size_t file_total_size = data.size();
    auto write_result = file->write(data, file_total_size);

    if (!write_result) {
        LOG(ERROR) << "Write failed for: " << path
                   << ", error: " << write_result.error();
        if (reserved_size > 0) {
            ReleaseSpace(reserved_size);
        }
        return tl::make_unexpected(write_result.error());
    }
    if (*write_result != file_total_size) {
        LOG(ERROR) << "Write size mismatch for: " << path
                   << ", expected: " << file_total_size
                   << ", got: " << *write_result;
        if (reserved_size > 0) {
            ReleaseSpace(reserved_size);
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    return file_total_size;
}

std::unique_ptr<StorageFile> StorageBackend::create_file(
    const std::string& path, FileMode mode) const {
    int flags = O_CLOEXEC;
    int access_mode = 0;
    switch (mode) {
        case FileMode::Read:
            access_mode = O_RDONLY;
            break;
        case FileMode::Write:
            access_mode = O_WRONLY | O_CREAT | O_TRUNC;
            break;
    }

#ifdef USE_URING
    // Use O_DIRECT only for reads: write latency is not sensitive in this
    // scenario, and O_DIRECT writes require 4096-byte alignment padding which
    // corrupts meta file parsing and wastes disk space on data files.
    if (use_uring_ && mode == FileMode::Read) {
        flags |= O_DIRECT;
    }
#endif

    int fd = open(path.c_str(), flags | access_mode, 0644);
    if (fd < 0) {
        return nullptr;
    }

#ifdef USE_URING
    if (use_uring_) {
        // use_direct_io mirrors the O_DIRECT flag: true for reads, false for
        // writes. This avoids unnecessary bounce-buffer allocation on the write
        // path while keeping correct alignment enforcement on the read path.
        bool use_direct_io = (mode == FileMode::Read);
        return std::make_unique<UringFile>(path, fd, 32, use_direct_io);
    }
#endif
    return std::make_unique<PosixFile>(path, fd);
}

bool StorageBackend::CheckDiskSpace(size_t required_size) {
    std::unique_lock<std::shared_mutex> lock(space_mutex_);

    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "CheckDiskSpace called before StorageBackend::Init was "
                      "completed.";
        return false;
    }

    bool has_enough_space = available_space_ >= required_size;

    if (has_enough_space) {
        // Also check actual disk space to handle multiple instances
        // sharing the same filesystem with independent quotas.
        namespace fs = std::filesystem;
        fs::path storage_root = fs::path(root_dir_) / GetActualFsdir();
        std::error_code ec;
        auto space_info = fs::space(storage_root, ec);
        if (!ec) {
            uint64_t actual_available = space_info.available;
            constexpr uint64_t kMinFreeSpace = 256 * kMB;
            if (actual_available < required_size + kMinFreeSpace) {
                VLOG(1) << "Actual disk space low: available="
                        << actual_available << ", required=" << required_size
                        << ". Triggering eviction.";
                has_enough_space = false;
            }
        } else {
            LOG(WARNING) << "Failed to get disk space info for " << storage_root
                         << ": " << ec.message();
        }
    }

    if (has_enough_space) {
        used_space_ += required_size;
        available_space_ -= required_size;
        VLOG(2) << "Reserved space. New available: " << available_space_
                << ", New used (this session): " << used_space_;
    }

    return has_enough_space;
}

FileRecord StorageBackend::EvictFile() {
    // Eviction is only enabled for local storage
    if (!IsEvictionEnabled()) {
        LOG(WARNING) << "Eviction is disabled. Cannot evict files.";
        return {};
    }

    // Use FIFO based strategy (earliest written first out)
    FileRecord record_to_evict = PopFileToEvictByFIFO();

    if (record_to_evict.path.empty()) {
        LOG(WARNING) << "No file selected for eviction";
        return {};
    }

    auto delete_result = DeleteEvictedFile(record_to_evict);
    if (delete_result) {
        return record_to_evict;
    }
    RestoreFileToWriteQueueFront(record_to_evict);
    return {};
}

void StorageBackend::AddFileToWriteQueue(const std::string& path, uint64_t size,
                                         const std::string& key) {
    uint64_t replaced_size = 0;
    {
        std::unique_lock<std::shared_mutex> lock(file_queue_mutex_);

        auto it = file_queue_map_.find(path);
        if (it != file_queue_map_.end()) {
            replaced_size = it->second->size;
            file_write_queue_.erase(it->second);
            file_queue_map_.erase(it);
        }

        file_write_queue_.push_back({path, size, key});
        file_queue_map_[path] = std::prev(file_write_queue_.end());
    }

    ReleaseSpace(replaced_size);
}

void StorageBackend::RemoveFileFromWriteQueue(const std::string& path) {
    std::unique_lock<std::shared_mutex> lock(file_queue_mutex_);

    auto it = file_queue_map_.find(path);
    if (it != file_queue_map_.end()) {
        file_write_queue_.erase(it->second);
        file_queue_map_.erase(it);
        VLOG(2) << "Removed file from eviction queue: " << path
                << ". New queue size: " << file_write_queue_.size();
    }
}

FileRecord StorageBackend::PopFileToEvictByFIFO() {
    while (true) {
        std::string candidate_path;
        {
            std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
            if (file_write_queue_.empty()) {
                LOG(WARNING) << "Queue is empty, cannot select file to evict";
                return {};
            }
            candidate_path = file_write_queue_.front().path;
        }

        MutexLocker path_locker(&GetFilePathMutex(candidate_path));
        std::unique_lock<std::shared_mutex> lock(file_queue_mutex_);
        if (file_write_queue_.empty() ||
            file_write_queue_.front().path != candidate_path) {
            continue;
        }

        auto map_it = file_queue_map_.find(candidate_path);
        if (map_it == file_queue_map_.end() ||
            map_it->second != file_write_queue_.begin()) {
            continue;
        }

        FileRecord record = file_write_queue_.front();
        file_queue_map_.erase(map_it);
        file_write_queue_.pop_front();
        pending_eviction_paths_.insert(record.path);
        return record;
    }
}

void StorageBackend::RestoreFileToWriteQueueFront(const FileRecord& record) {
    RestoreFileToWriteQueue(record, true);
}

void StorageBackend::RestoreFileToWriteQueue(const FileRecord& record,
                                             bool to_front) {
    if (record.path.empty()) {
        return;
    }

    bool was_replaced = false;
    {
        MutexLocker path_locker(&GetFilePathMutex(record.path));
        std::unique_lock<std::shared_mutex> lock(file_queue_mutex_);
        pending_eviction_paths_.erase(record.path);
        if (file_queue_map_.find(record.path) != file_queue_map_.end()) {
            was_replaced = true;
        } else {
            const auto position =
                to_front ? file_write_queue_.begin() : file_write_queue_.end();
            file_queue_map_[record.path] =
                file_write_queue_.insert(position, record);
        }
    }

    if (was_replaced) {
        LOG(ERROR) << "Cannot restore evicted record because the path was "
                      "replaced: "
                   << record.path;
        ReleaseSpace(record.size);
    }
}

tl::expected<void, ErrorCode> StorageBackend::DeleteEvictedFile(
    const FileRecord& record) {
    namespace fs = std::filesystem;
    MutexLocker path_locker(&GetFilePathMutex(record.path));

    bool was_replaced = false;
    {
        std::unique_lock<std::shared_mutex> queue_lock(file_queue_mutex_);
        if (file_queue_map_.find(record.path) != file_queue_map_.end()) {
            // A newer StoreObject completed after this record was selected.
            // The old file contents were replaced in place, so release the old
            // accounting without deleting the new file.
            was_replaced = true;
            pending_eviction_paths_.erase(record.path);
        }
    }
    if (was_replaced) {
        ReleaseSpace(record.size);
        return {};
    }

    std::error_code ec;

    if (fs::remove(record.path, ec) || !ec ||
        ec == std::errc::no_such_file_or_directory) {
        {
            std::unique_lock<std::shared_mutex> queue_lock(file_queue_mutex_);
            pending_eviction_paths_.erase(record.path);
        }
        ReleaseSpace(record.size);
        return {};
    }

    LOG(ERROR) << "Failed to evict file: " << record.path
               << ", error: " << ec.message();
    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
}

tl::expected<std::vector<std::string>, ErrorCode>
StorageBackend::EnsureDiskSpace(
    size_t required_size,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    std::vector<std::string> evicted_keys;
    // If eviction is disabled, skip space checking and eviction
    if (!IsEvictionEnabled()) {
        return evicted_keys;
    }

    const size_t kMaxEvictionAttempts = 1000;
    size_t attempts = 0;

    bool space_reserved = CheckDiskSpace(required_size);
    if (space_reserved) {
        return evicted_keys;
    }

    uint64_t projected_available_space = 0;
    {
        std::shared_lock<std::shared_mutex> lock(space_mutex_);
        projected_available_space = available_space_;
    }

    std::vector<FileRecord> pending_evictions;
    while (projected_available_space < required_size &&
           attempts < kMaxEvictionAttempts) {
        FileRecord pending = PopFileToEvictByFIFO();
        if (pending.path.empty()) {
            LOG(ERROR) << "Failed to evict file to make space.";
            for (auto it = pending_evictions.rbegin();
                 it != pending_evictions.rend(); ++it) {
                RestoreFileToWriteQueueFront(*it);
            }
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (!pending.key.empty()) {
            evicted_keys.push_back(pending.key);
        }
        projected_available_space += pending.size;
        pending_evictions.push_back(std::move(pending));
        attempts++;
    }

    if (projected_available_space < required_size) {
        for (auto it = pending_evictions.rbegin();
             it != pending_evictions.rend(); ++it) {
            RestoreFileToWriteQueueFront(*it);
        }
        LOG(ERROR) << "Still insufficient disk space after selecting files for "
                      "eviction.";
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    if (eviction_handler && !evicted_keys.empty()) {
        auto notify_result = eviction_handler(evicted_keys);
        if (!notify_result) {
            for (auto it = pending_evictions.rbegin();
                 it != pending_evictions.rend(); ++it) {
                RestoreFileToWriteQueueFront(*it);
            }
            return tl::make_unexpected(notify_result.error());
        }
    }

    bool deletion_failed = false;
    for (auto& pending : pending_evictions) {
        auto delete_result = DeleteEvictedFile(pending);
        if (!delete_result) {
            deletion_failed = true;
            pending.key.clear();
            RestoreFileToWriteQueueFront(pending);
        }
    }
    if (deletion_failed) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    space_reserved = CheckDiskSpace(required_size);
    if (!space_reserved) {
        LOG(ERROR) << "Still insufficient disk space after evicting files.";
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    return evicted_keys;
}

tl::expected<std::vector<std::string>, ErrorCode>
StorageBackend::EvictAboveDiskWatermark(
    double high_watermark_ratio, double low_watermark_ratio,
    StorageBackendInterface::EvictionHandler eviction_handler) {
    std::vector<std::string> evicted_keys;
    if (!IsEvictionEnabled()) {
        return evicted_keys;
    }
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "EvictAboveDiskWatermark called before StorageBackend::Init "
               "was completed.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    uint64_t used_space = 0;
    uint64_t total_space = 0;
    {
        std::shared_lock<std::shared_mutex> lock(space_mutex_);
        used_space = used_space_;
        total_space = total_space_;
    }
    if (total_space == 0) {
        return evicted_keys;
    }

    const uint64_t high_watermark_bytes =
        static_cast<uint64_t>(total_space * high_watermark_ratio);
    if (used_space <= high_watermark_bytes) {
        return evicted_keys;
    }

    const uint64_t target_used_bytes =
        static_cast<uint64_t>(total_space * low_watermark_ratio);
    size_t queue_size = 0;
    {
        std::shared_lock<std::shared_mutex> lock(file_queue_mutex_);
        queue_size = file_write_queue_.size();
    }

    const size_t max_eviction_attempts = queue_size + 100;
    size_t attempts = 0;
    uint64_t projected_used_space = used_space;
    std::vector<FileRecord> pending_evictions;
    while (projected_used_space > target_used_bytes &&
           attempts < max_eviction_attempts) {
        FileRecord pending = PopFileToEvictByFIFO();
        if (pending.path.empty()) {
            LOG(WARNING) << "Disk watermark eviction could not select a file "
                         << "for eviction; used=" << projected_used_space
                         << ", target=" << target_used_bytes;
            break;
        }
        if (!pending.key.empty()) {
            evicted_keys.push_back(pending.key);
        }
        projected_used_space = pending.size >= projected_used_space
                                   ? 0
                                   : projected_used_space - pending.size;
        pending_evictions.push_back(std::move(pending));
        attempts++;
    }

    if (eviction_handler && !evicted_keys.empty()) {
        auto notify_result = eviction_handler(evicted_keys);
        if (!notify_result) {
            auto restore_all = [&] {
                for (auto it = pending_evictions.rbegin();
                     it != pending_evictions.rend(); ++it) {
                    RestoreFileToWriteQueueFront(*it);
                }
            };
            if (notify_result.error() !=
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                restore_all();
                return tl::make_unexpected(notify_result.error());
            }

            // A protected file must not pin unrelated orphan files. Retry
            // authorization per physical file only after an explicit refusal.
            // Keep all records pending until every retry finishes so an RPC
            // failure can still roll back the entire physical deletion batch.
            std::vector<FileRecord> approved;
            std::vector<FileRecord> retained;
            evicted_keys.clear();
            for (const auto& pending : pending_evictions) {
                if (pending.key.empty()) {
                    retained.push_back(pending);
                    continue;
                }
                auto result = eviction_handler({pending.key});
                if (result) {
                    approved.push_back(pending);
                    evicted_keys.push_back(pending.key);
                } else if (result.error() ==
                           ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                    retained.push_back(pending);
                } else {
                    restore_all();
                    return tl::make_unexpected(result.error());
                }
            }
            for (auto it = retained.rbegin(); it != retained.rend(); ++it) {
                if (it->key.empty()) RestoreFileToWriteQueueFront(*it);
            }
            // Rotate confirmed protected files so later heartbeat batches
            // can reach ordinary files behind a protected FIFO prefix.
            for (const auto& record : retained) {
                if (!record.key.empty()) {
                    RestoreFileToWriteQueue(record, false);
                }
            }
            pending_evictions = std::move(approved);
            if (pending_evictions.empty()) {
                return tl::make_unexpected(notify_result.error());
            }
        }
    }

    bool deletion_failed = false;
    for (auto& pending : pending_evictions) {
        auto delete_result = DeleteEvictedFile(pending);
        if (!delete_result) {
            deletion_failed = true;
            pending.key.clear();
            RestoreFileToWriteQueueFront(pending);
        }
    }

    {
        std::shared_lock<std::shared_mutex> lock(space_mutex_);
        used_space = used_space_;
    }

    if (used_space > target_used_bytes) {
        LOG(WARNING) << "Disk watermark eviction stopped above target: used="
                     << used_space << ", target=" << target_used_bytes
                     << ", attempts=" << attempts;
    }
    if (deletion_failed) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return evicted_keys;
}

void StorageBackend::UpdateFileRecordKey(const std::string& path,
                                         const std::string& key) {
    std::unique_lock<std::shared_mutex> lock(file_queue_mutex_);
    auto it = file_queue_map_.find(path);
    if (it == file_queue_map_.end()) {
        return;
    }
    it->second->key = key;
}

void StorageBackend::ReleaseSpace(uint64_t size_to_release) {
    if (size_to_release == 0) {
        return;
    }

    try {
        std::unique_lock<std::shared_mutex> lock(space_mutex_);
        if (size_to_release <= used_space_) {
            used_space_ -= size_to_release;
            available_space_ += size_to_release;
        } else {
            available_space_ += used_space_;
            used_space_ = 0;
        }

    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to acquire lock while updating space tracking: "
                   << e.what();
    }
}

StorageBackendAdaptor::StorageBackendAdaptor(
    const FileStorageConfig& file_storage_config,
    const FilePerKeyConfig& file_per_key_config)
    : StorageBackendInterface(file_storage_config),
      file_per_key_config_(file_per_key_config),
      total_keys(0),
      total_size(0) {}

tl::expected<void, ErrorCode> StorageBackendAdaptor::Init() {
    namespace fs = std::filesystem;
    // Validate obviously invalid configuration up front. A missing root
    // directory is fine: StorageBackend::Init() creates it on demand.
    std::error_code ec;
    const auto root_status =
        fs::status(file_storage_config_.storage_filepath, ec);
    if (!ec && fs::exists(root_status) && !fs::is_directory(root_status)) {
        LOG(ERROR) << "Storage path exists but is not a directory: "
                   << file_storage_config_.storage_filepath;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (file_per_key_config_.fsdir.empty()) {
        LOG(ERROR) << "FSDIR cannot be empty";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::string storage_root =
        file_storage_config_.storage_filepath + file_per_key_config_.fsdir;

    storage_backend_ = std::make_unique<StorageBackend>(
        file_storage_config_.storage_filepath, file_per_key_config_.fsdir,
        file_per_key_config_.enable_eviction);
    storage_backend_->use_uring_ = file_storage_config_.use_uring;
    auto init_result = storage_backend_->Init();
    if (!init_result) {
        LOG(ERROR) << "Failed to init storage backend";
        return init_result;
    }
    return {};
}

std::string StorageBackendAdaptor::ConcatSlicesToString(
    const std::vector<Slice>& slices) {
    size_t total = 0;
    for (const auto& s : slices) {
        if (s.size == 0) continue;
        total += s.size;
    }

    std::string out;
    out.reserve(total);

    for (const auto& s : slices) {
        if (s.size == 0) continue;
        out.append(reinterpret_cast<const char*>(s.ptr), s.size);
    }
    return out;
}

tl::expected<int64_t, ErrorCode> StorageBackendAdaptor::BatchOffload(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    std::function<ErrorCode(const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas)>
        complete_handler,
    EvictionHandler eviction_handler) {
    return BatchOffloadImpl(batch_object, std::move(complete_handler),
                            std::move(eviction_handler), nullptr);
}

tl::expected<int64_t, ErrorCode> StorageBackendAdaptor::OffloadStream(
    const std::string& key, uint64_t size, const StreamWriter& writer,
    CompleteHandler complete_handler, EvictionHandler eviction_handler) {
    if (!writer || size == 0 ||
        size > static_cast<uint64_t>(INT64_MAX) - key.size() || key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto exists = IsExist(key);
    if (!exists) return tl::make_unexpected(exists.error());
    if (*exists) return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    return BatchOffloadImpl({{key, {{nullptr, static_cast<size_t>(size)}}}},
                            std::move(complete_handler),
                            std::move(eviction_handler), &writer);
}

tl::expected<int64_t, ErrorCode> StorageBackendAdaptor::BatchOffloadImpl(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    CompleteHandler complete_handler, EvictionHandler eviction_handler,
    const StreamWriter* writer) {
    if (batch_object.empty()) {
        LOG(ERROR) << "batch object is empty";
        return tl::make_unexpected(ErrorCode::INVALID_KEY);
    }

    auto enable_offloading_res = IsEnableOffloading();
    if (!enable_offloading_res) {
        return tl::make_unexpected(enable_offloading_res.error());
    }
    std::vector<StorageObjectMetadata> metadatas;
    std::vector<std::string> keys;
    metadatas.reserve(batch_object.size());
    keys.reserve(batch_object.size());

    // Process each key; continue on individual failures to support partial
    // success
    for (auto& object : batch_object) {
        KVEntry kv;
        kv.key = object.first;
        auto value = object.second;

        // Test-only: Check if this key should fail (deterministic failure
        // injection)
        if (test_failure_predicate_ && test_failure_predicate_(kv.key)) {
            LOG(INFO) << "[TEST] Injecting failure for key: " << kv.key
                      << " (test failure predicate)";
            continue;  // Simulate StoreObject failure
        }

        auto path = FileUtil::ResolvePathFromKey(
            kv.key, file_storage_config_.storage_filepath,
            file_per_key_config_.fsdir);
        std::string kv_buf;
        uint64_t value_size = 0;
        for (const auto& slice : value) value_size += slice.size;
        if (writer) {
            // Emit the existing protobuf wire format without materializing
            // value.
            auto varint = [&](uint64_t n) {
                while (n >= 128) {
                    kv_buf.push_back(static_cast<char>((n & 127) | 128));
                    n >>= 7;
                }
                kv_buf.push_back(static_cast<char>(n));
            };
            kv_buf.push_back(10);
            varint(kv.key.size());
            kv_buf.append(kv.key);
            kv_buf.push_back(18);
            varint(value_size);
        } else {
            kv.value = ConcatSlicesToString(value);
            struct_pb::to_pb(kv, kv_buf);
        }
        auto store_result = writer
                                ? storage_backend_->StoreObjectStream(
                                      path, kv_buf, value_size, kv.key, *writer,
                                      eviction_handler)
                                : storage_backend_->StoreObject(
                                      path, kv_buf, kv.key, eviction_handler);
        if (!store_result) {
            if (writer) return tl::make_unexpected(store_result.error());
            LOG(ERROR) << "Failed to store object for key: " << kv.key
                       << ", error: " << store_result.error()
                       << " - continuing with remaining keys";
            continue;  // Continue processing other keys
        }

        {
            MutexLocker lock(&mutex_);
            total_keys++;
            total_size += kv_buf.size() + (writer ? value_size : 0);
        }

        metadatas.emplace_back(
            StorageObjectMetadata{-1, 0, static_cast<int64_t>(kv.key.size()),
                                  static_cast<int64_t>(value_size), ""});
        keys.emplace_back(kv.key);
    }

    // Only report successful keys to master
    if (complete_handler != nullptr && !keys.empty()) {
        auto error_code = complete_handler(keys, metadatas);
        if (error_code != ErrorCode::OK) {
            if (writer && !StreamCompletionUnknown(error_code)) {
                for (const auto& key : keys) {
                    auto path = FileUtil::ResolvePathFromKey(
                        key, file_storage_config_.storage_filepath,
                        file_per_key_config_.fsdir);
                    std::error_code ec;
                    auto bytes = std::filesystem::file_size(path, ec);
                    auto removed = storage_backend_->RemoveFile(path);
                    if (!removed) continue;
                    MutexLocker lock(&mutex_);
                    --total_keys;
                    if (!ec) total_size -= bytes;
                }
                return tl::make_unexpected(error_code);
            }

            LOG(ERROR)
                << "Complete handler failed: " << error_code << " - "
                << keys.size()
                << " keys were successfully written to disk but master was not "
                   "notified. "
                << "Master will learn about them via ScanMeta on next restart.";
            return tl::make_unexpected(error_code);
        }
    }

    return static_cast<int64_t>(keys.size());
}

tl::expected<std::vector<std::string>, ErrorCode>
StorageBackendAdaptor::EvictAboveDiskWatermark(
    double high_watermark_ratio, double low_watermark_ratio,
    EvictionHandler eviction_handler) {
    auto eviction_result = storage_backend_->EvictAboveDiskWatermark(
        high_watermark_ratio, low_watermark_ratio, eviction_handler);
    if (!eviction_result) {
        return tl::make_unexpected(eviction_result.error());
    }
    return eviction_result;
}

tl::expected<bool, ErrorCode> StorageBackendAdaptor::IsExist(
    const std::string& key) {
    auto path = FileUtil::ResolvePathFromKey(
        key, file_storage_config_.storage_filepath, file_per_key_config_.fsdir);
    namespace fs = std::filesystem;
    return fs::exists(path);
}

tl::expected<void, ErrorCode> StorageBackendAdaptor::BatchLoad(
    std::unordered_map<std::string, Slice>& batched_slices) {
    for (const auto& [key, slice] : batched_slices) {
        KVEntry kv;
        kv.key = key;
        auto path = FileUtil::ResolvePathFromKey(
            kv.key, file_storage_config_.storage_filepath,
            file_per_key_config_.fsdir);

        kv.value.resize(slice.size);

        std::string kv_buf;
        struct_pb::to_pb(kv, kv_buf);

        auto r = storage_backend_->LoadObject(path, kv_buf, kv_buf.size());
        if (!r) {
            LOG(ERROR) << "Failed to load from file";
            return tl::make_unexpected(r.error());
        }

        struct_pb::from_pb(kv, kv_buf);

        if (!kv.value.empty()) {
            std::memcpy(slice.ptr, kv.value.data(), kv.value.size());
        }
    }
    return {};
}

tl::expected<bool, ErrorCode> StorageBackendAdaptor::IsEnableOffloading() {
    if (storage_backend_->enable_eviction_) {
        return true;
    }

    if (!meta_scanned_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "Metadata has not been loaded yet";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    MutexLocker lock(&mutex_);

    auto is_enable_offloading =
        total_keys <= file_storage_config_.total_keys_limit &&
        total_size <= file_storage_config_.total_size_limit;

    return is_enable_offloading;
}

tl::expected<void, ErrorCode> StorageBackendAdaptor::ScanMeta(
    const std::function<
        ErrorCode(const std::vector<std::string>& keys,
                  std::vector<StorageObjectMetadata>& metadatas)>& handler) {
    namespace fs = std::filesystem;

    fs::path root = fs::path(file_storage_config_.storage_filepath) /
                    file_per_key_config_.fsdir;
    if (!fs::exists(root)) {
        meta_scanned_.store(true, std::memory_order_release);
        return {};
    }

    std::vector<std::string> keys;
    std::vector<StorageObjectMetadata> metas;

    auto flush = [&]() -> tl::expected<void, ErrorCode> {
        if (keys.empty()) return {};
        auto ec = handler(keys, metas);
        if (ec != ErrorCode::OK) return tl::make_unexpected(ec);
        keys.clear();
        metas.clear();
        return {};
    };

    MutexLocker lock(&mutex_);

    std::error_code ec_root;
    for (auto it1 = fs::directory_iterator(root, ec_root);
         !ec_root && it1 != fs::directory_iterator(); it1.increment(ec_root)) {
        if (ec_root) break;
        if (!it1->is_directory(ec_root) || ec_root) continue;

        const auto& d1 = it1->path();

        std::error_code ec_d1;
        for (auto it2 = fs::directory_iterator(d1, ec_d1);
             !ec_d1 && it2 != fs::directory_iterator(); it2.increment(ec_d1)) {
            if (ec_d1) break;
            if (!it2->is_directory(ec_d1) || ec_d1) continue;

            const auto& leaf = it2->path();

            std::error_code ec_leaf;
            for (auto it = fs::directory_iterator(leaf, ec_leaf);
                 !ec_leaf && it != fs::directory_iterator();
                 it.increment(ec_leaf)) {
                if (ec_leaf) break;
                const auto& p = it->path();
                if (!it->is_regular_file(ec_leaf) || ec_leaf) continue;

                uintmax_t sz = fs::file_size(p, ec_leaf);
                if (ec_leaf) continue;

                std::string buf;
                auto r =
                    storage_backend_->LoadObject(p.string(), buf, (int64_t)sz);
                if (!r) continue;

                KVEntry kv;
                struct_pb::from_pb(kv, buf);
                storage_backend_->UpdateFileRecordKey(p.string(), kv.key);

                total_keys++;
                total_size += buf.size();

                keys.emplace_back(std::move(kv.key));
                metas.emplace_back(StorageObjectMetadata{
                    -1, 0, (int64_t)keys.back().size(),
                    static_cast<int64_t>(kv.value.size()), ""});

                if ((int64_t)keys.size() >=
                    file_storage_config_.scanmeta_iterator_keys_limit) {
                    auto fr = flush();
                    if (!fr) return fr;
                }
            }

            auto fr = flush();
            if (!fr) return fr;
        }
    }

    meta_scanned_.store(true, std::memory_order_release);
    return {};
}

void StorageBackendAdaptor::RemoveAll() {
    if (storage_backend_) {
        storage_backend_->RemoveAll();
    }
    // Reset adaptor-level counters so IsEnableOffloading() reflects the empty
    // disk. Without this, total_keys/total_size keep their pre-cleanup values
    // and the node stays unable to offload until a restart (which rescans
    // metadata and rebuilds them). Applies to the kFilePerKey path; the
    // OffsetAllocator backend resets its own atomics internally.
    MutexLocker lock(&mutex_);
    total_keys = 0;
    total_size = 0;
}

BucketIdGenerator::BucketIdGenerator(int64_t start) {
    if (start <= 0) {
        auto cur_time_stamp = time_gen();
        // Salt with pid so two clients starting in the same second do not
        // share an identical id sequence (Mooncake #3528).
        const int64_t salt = static_cast<int64_t>(::getpid()) & SEQUENCE_MASK;
        current_id_ = (cur_time_stamp << TIMESTAMP_SHIFT) | salt;
    } else {
        current_id_ = start;
    }
}

int64_t BucketIdGenerator::NextId() {
    return current_id_.fetch_add(1, std::memory_order_relaxed) + 1;
}

int64_t BucketIdGenerator::CurrentId() {
    return current_id_.load(std::memory_order_relaxed);
}

BucketStorageBackend::BucketStorageBackend(
    const FileStorageConfig& file_storage_config_,
    const BucketBackendConfig& bucket_backend_config_)
    : StorageBackendInterface(file_storage_config_),
      bucket_backend_config_(bucket_backend_config_) {
    // Derive the disk list from storage_filepath rather than from the
    // storage_paths cache: storage_filepath is the authoritative field that
    // every caller sets, including those that overwrite it after
    // FromEnvironment() populated storage_paths, which would leave the cache
    // pointing at the wrong roots.
    disk_paths_ =
        ResolveOffloadDiskPaths(file_storage_config_.storage_filepath);
    const auto& per_disk = bucket_backend_config_.max_total_size_per_disk;
    disks_.resize(disk_paths_.size());
    // Init() rejects a per-disk list of the wrong length; guard the indexing
    // here so construction itself stays safe.
    const bool use_per_disk = per_disk.size() == disks_.size();
    for (size_t i = 0; i < disks_.size(); ++i) {
        disks_[i].max_total_size =
            use_per_disk ? per_disk[i] : bucket_backend_config_.max_total_size;
    }
}

BucketStorageBackend::~BucketStorageBackend() {
    // Clear file cache to release UringFile instances before destruction
    // This ensures orderly cleanup of io_uring resources
    ClearFileCache();
    ReleaseDiskOwnerLocks();
}

tl::expected<void, ErrorCode> BucketStorageBackend::AcquireDiskOwnerLocks() {
    namespace fs = std::filesystem;
    for (const auto& disk_path : disk_paths_) {
        std::error_code create_ec;
        fs::create_directories(disk_path, create_ec);
        const auto lock_path =
            (fs::path(disk_path) / ".mooncake_local_disk.lock").string();
        const int fd =
            ::open(lock_path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0644);
        if (fd < 0) {
            LOG(ERROR) << "Failed to open storage_path lock: " << lock_path
                       << ", errno=" << errno;
            ReleaseDiskOwnerLocks();
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
            LOG(ERROR) << "storage_path already held by another live client: "
                       << disk_path
                       << ". LOCAL_DISK requires one client per storage_path "
                          "(use standalone store or per-client directories).";
            ::close(fd);
            ReleaseDiskOwnerLocks();
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        owner_lock_fds_.push_back(fd);
    }
    return {};
}

void BucketStorageBackend::ReleaseDiskOwnerLocks() {
    for (const int fd : owner_lock_fds_) {
        ::flock(fd, LOCK_UN);
        ::close(fd);
    }
    owner_lock_fds_.clear();
}

tl::expected<int64_t, ErrorCode> BucketStorageBackend::BatchOffload(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    std::function<ErrorCode(const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas)>
        complete_handler,
    EvictionHandler eviction_handler) {
    return BatchOffloadImpl(batch_object, std::move(complete_handler),
                            std::move(eviction_handler), nullptr);
}

tl::expected<int64_t, ErrorCode> BucketStorageBackend::OffloadStream(
    const std::string& key, uint64_t size, const StreamWriter& writer,
    CompleteHandler complete_handler, EvictionHandler eviction_handler) {
    if (!writer || size == 0 ||
        size > static_cast<uint64_t>(INT64_MAX) - key.size() || key.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto exists = IsExist(key);
    if (!exists) return tl::make_unexpected(exists.error());
    if (*exists) return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    return BatchOffloadImpl({{key, {{nullptr, static_cast<size_t>(size)}}}},
                            std::move(complete_handler),
                            std::move(eviction_handler), &writer);
}

tl::expected<int64_t, ErrorCode> BucketStorageBackend::BatchOffloadImpl(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    CompleteHandler complete_handler, EvictionHandler eviction_handler,
    const StreamWriter* writer) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "Storage backend is not initialized. Call Init() before use.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (batch_object.empty()) {
        LOG(ERROR) << "batch object is empty";
        return tl::make_unexpected(ErrorCode::INVALID_KEY);
    }

    auto enable_offloading_res = IsEnableOffloading();
    if (writer &&
        bucket_backend_config_.eviction_policy == BucketEvictionPolicy::NONE) {
        auto metadata = GetStoreMetadata();
        if (!metadata) return tl::make_unexpected(metadata.error());
        const auto& object = *batch_object.begin();
        enable_offloading_res =
            metadata->total_keys + 1 <= file_storage_config_.total_keys_limit &&
            metadata->total_size +
                    static_cast<int64_t>(object.first.size() +
                                         object.second.front().size) <=
                file_storage_config_.total_size_limit;
    }
    if (!enable_offloading_res) {
        return tl::make_unexpected(enable_offloading_res.error());
    }
    if (!enable_offloading_res.value()) {
        return tl::make_unexpected(ErrorCode::KEYS_ULTRA_LIMIT);
    }
    auto bucket_id = bucket_id_generator_->NextId();
    std::vector<iovec> iovs;
    std::vector<StorageObjectMetadata> metadatas;
    auto build_bucket_result = BuildBucket(bucket_id, batch_object, iovs,
                                           metadatas, writer != nullptr);
    if (!build_bucket_result) {
        LOG(ERROR) << "Failed to build bucket with id: " << bucket_id;
        return tl::make_unexpected(build_bucket_result.error());
    }
    auto bucket = build_bucket_result.value();
    // The .meta file is part of the bucket's footprint: encode it now so that
    // admission below reserves its real size, and write these same bytes.
    // meta_size is not serialized, so setting it leaves the encoding as is.
    std::string serialized_meta;
    struct_pb::to_pb(*bucket, serialized_meta);
    bucket->meta_size = static_cast<int64_t>(serialized_meta.size());

    // Phase 1: eviction — remove oldest buckets from metadata maps to make
    // room. Must notify master BEFORE deleting files (Phase 2).
    // An aligned direct bucket file also holds its padding, which the
    // logical data_size leaves out.
    int64_t file_bytes = bucket->data_size;
    if (bucket_backend_config_.aligned_direct_write) {
        file_bytes = 0;
        for (const auto& iov : iovs) {
            file_bytes += static_cast<int64_t>(iov.iov_len);
        }
    }
    const int64_t required_size = file_bytes + bucket->meta_size;
    auto prepare_result = PrepareEviction(required_size, bucket->keys);
    if (!prepare_result) {
        return tl::make_unexpected(prepare_result.error());
    }
    PendingEviction pending = std::move(prepare_result.value());
    const int disk_index = pending.disk_index;
    bucket->disk_index = disk_index;

    // Notify master about evicted keys BEFORE touching the files.
    if (eviction_handler && !pending.keys.empty()) {
        auto notify_result = eviction_handler(pending.keys);
        if (!notify_result) {
            RestorePreparedEviction(std::move(pending));
            return tl::make_unexpected(notify_result.error());
        }
    }
    CommitPreparedEviction(pending);

    // Phase 2: delete evicted files NOW, before writing the new bucket, so
    // that the freed disk space is available for the incoming write.
    auto finalize_result = FinalizeEviction(pending);
    if (!finalize_result) {
        LOG(ERROR)
            << "FinalizeEviction failed after master committed eviction; "
               "continuing BatchOffload: "
            << finalize_result.error();
    }

    auto write_bucket_result = WriteBucket(bucket_id, bucket, iovs, disk_index,
                                           serialized_meta, writer);
    if (!write_bucket_result) {
        LOG(ERROR) << "Failed to write bucket with id: " << bucket_id;
        // Not every failed write removes what it left on disk: the packed
        // io_uring path (UringFile::write_aligned) keeps a partial data
        // file. No index entry points at it, so eviction would never reclaim
        // it. Nothing else uses this bucket id, and the files are gone
        // before the reservation that covers them is released.
        CleanupOrphanedBucket(bucket_id, disk_index);
        ReleasePreparedWrite(pending);
        return tl::make_unexpected(write_bucket_result.error());
    }
    VLOG(1) << "Written bucket with id: " << bucket_id;
    // Save a copy of bucket->keys before std::move(bucket) into buckets_
    // consumes the shared_ptr. Needed for complete_handler and rollback.
    const auto bucket_keys = bucket->keys;
    // Keys/metadatas actually committed below (duplicates skipped). The
    // complete handler and the rollback path must only see these.
    std::vector<std::string> committed_keys;
    std::vector<StorageObjectMetadata> committed_metadatas;

    // Commit to metadata maps under exclusive lock FIRST.
    // This ensures any concurrent BatchLoad arriving after Master redirects
    // reads to this node can find the key in object_bucket_map_.
    // Even if complete_handler fails later, the read path is correct —
    // RollbackCommittedBucket will undo the commit safely.
    {
        SharedMutexLocker lock(&mutex_);

        ReleasePreparedWriteLocked(pending);

        // Duplicate safety net under mutex_: skip keys that PrepareEviction
        // flagged as already persisted or in flight, plus anything that got
        // committed since (defense in depth). GroupOffloadingKeysByBucket
        // filters persisted keys under offloading_mutex_, but a key can
        // still be committed by a concurrent BatchOffload between that
        // check and this one. Re-offloading an already persisted key is an
        // idempotent no-op (same as Put), not an error.
        const std::unordered_set<std::string> skipped_keys(
            pending.skipped_keys.begin(), pending.skipped_keys.end());
        std::vector<size_t> committed_indices;
        for (size_t i = 0; i < bucket_keys.size(); ++i) {
            if (skipped_keys.find(bucket_keys[i]) != skipped_keys.end() &&
                object_bucket_map_.find(bucket_keys[i]) != nullptr) {
                continue;  // Still persisted elsewhere: idempotent skip.
            }
            if (object_bucket_map_.find(bucket_keys[i]) == nullptr) {
                committed_indices.push_back(i);
            } else {
                VLOG(1) << "Key already committed by a concurrent offload, "
                           "skipping: "
                        << bucket_keys[i];
            }
        }

        if (committed_indices.empty()) {
            // Every key was already persisted: nothing new to commit or
            // notify, the written bucket file is redundant.
            lock.unlock();
            CleanupOrphanedBucket(bucket_id, disk_index);
            return bucket_id;
        }

        int64_t committed_data_size = bucket->meta_size;
        for (size_t i : committed_indices) {
            const bool inserted =
                object_bucket_map_.insert(bucket_keys[i], metadatas[i]);
            CHECK(inserted)
                << "Reserved key became duplicated: " << bucket_keys[i];
            committed_data_size +=
                metadatas[i].data_size + metadatas[i].key_size;
            committed_keys.push_back(bucket_keys[i]);
            committed_metadatas.push_back(metadatas[i]);
        }
        auto& disk = disks_[disk_index];
        disk.total_size += committed_data_size;
        auto ts = 0LL;
        // Update LRU timestamp for in case of eviction.
        if (bucket_backend_config_.eviction_policy ==
            BucketEvictionPolicy::LRU) {
            ts = std::chrono::steady_clock::now().time_since_epoch().count();
            bucket->last_access_ns_.store(ts, std::memory_order_relaxed);
        }
        bucket->offload_notification_pending_ = complete_handler != nullptr;
        buckets_.emplace(bucket_id, std::move(bucket));
        disk.fifo_index.insert(bucket_id);
        disk.lru_index.emplace(ts, bucket_id);
    }
    // Lock released. From this point forward, concurrent BatchLoad
    // can find the keys and read from the committed bucket files.

    // Notify Master AFTER local index is committed.
    // metadatas[i].transport_endpoint is empty here (it gets populated by
    // complete_handler before the RPC); int64_t fields carry the metadata
    // from BuildBucket unchanged.
    if (complete_handler != nullptr) {
        ErrorCode error_code = ErrorCode::INTERNAL_ERROR;
        try {
            error_code = complete_handler(committed_keys, committed_metadatas);
        } catch (const std::exception& error) {
            LOG(ERROR) << "Offload complete handler threw: " << error.what();
        } catch (...) {
            LOG(ERROR) << "Offload complete handler threw an unknown exception";
        }
        if (error_code != ErrorCode::OK) {
            LOG(ERROR) << "Complete handler failed: " << error_code
                       << ", Key count: " << committed_keys.size()
                       << ", Bucket id: " << bucket_id;
            // Master was NOT notified. The local index has entries that
            // Master doesn't know about — a "client can read but Master
            // doesn't know" ghost replica. Rollback the local commit
            // (removes index entries + waits for inflight reads + deletes
            // on-disk files).
            if (writer && StreamCompletionUnknown(error_code)) {
                return tl::make_unexpected(error_code);
            }
            RollbackCommittedBucket(bucket_id, committed_keys, disk_index);
            return tl::make_unexpected(error_code);
        }
    }

    if (complete_handler != nullptr) {
        SharedMutexLocker lock(&mutex_);
        auto it = buckets_.find(bucket_id);
        if (it != buckets_.end()) {
            it->second->offload_notification_pending_ = false;
        }
    }
    return bucket_id;
}

tl::expected<void, ErrorCode> BucketStorageBackend::BatchQuery(
    const std::vector<std::string>& keys,
    std::unordered_map<std::string, StorageObjectMetadata>&
        batch_object_metadata) {
    SharedMutexLocker lock(&mutex_, shared_lock);
    for (const auto& key : keys) {
        auto object_metadata_it = object_bucket_map_.find(key);
        if (object_metadata_it != nullptr) {
            batch_object_metadata.emplace(key, *object_metadata_it);
        } else {
            LOG(ERROR) << "Key " << key << " does not exist";
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
    }
    return {};
}

tl::expected<void, ErrorCode> BucketStorageBackend::BatchLoad(
    std::unordered_map<std::string, Slice>& batch_object) {
    std::unordered_map<std::string, StorageValueSpan> spans;
    spans.reserve(batch_object.size());
    for (const auto& [key, slice] : batch_object) {
        spans.emplace(key, StorageValueSpan{0, slice.size, slice});
    }
    auto loaded = ReadBucketValues(spans, true);
    if (!loaded) return loaded;
    for (const auto& [key, span] : spans) {
        batch_object.at(key).ptr = span.slice.ptr;
    }
    return {};
}

tl::expected<void, ErrorCode> BucketStorageBackend::BatchLoadSpans(
    std::unordered_map<std::string, StorageValueSpan>& spans) {
    return ReadBucketValues(spans, false);
}

tl::expected<void, ErrorCode> BucketStorageBackend::ReadBucketValues(
    std::unordered_map<std::string, StorageValueSpan>& spans,
    bool require_exact_size) {
    // Step 1: Build read plan by copying metadata under lock
    // BucketReadGuard increments inflight_reads_ to prevent deletion during IO.
    // When the guard goes out of scope, it decrements the counter.
    struct ReadPlan {
        std::string key;
        int64_t bucket_id;
        int64_t offset;
        int64_t key_size;
        int64_t data_size;
        int64_t value_offset;
        Slice dest_slice;
        int disk_index;
    };

    // Group by bucket for efficient file access
    // BucketReadGuard tracks inflight reads - one guard per bucket being read
    std::unordered_map<int64_t, std::vector<ReadPlan>> bucket_read_plans;
    std::vector<BucketReadGuard> bucket_guards;  // RAII guards for all buckets

    {
        SharedMutexLocker lock(&mutex_, shared_lock);
        for (const auto& [key, span] : spans) {
            const Slice& dest_slice = span.slice;
            // Lookup key -> metadata and bucket. A key whose eviction the
            // master has not answered yet is still served: until it answers,
            // the master may direct readers to this replica.
            const StorageObjectMetadata* object_meta =
                object_bucket_map_.find(key);
            const std::shared_ptr<BucketMetadata>* bucket_ptr = nullptr;
            if (object_meta != nullptr) {
                if (auto it = buckets_.find(object_meta->bucket_id);
                    it != buckets_.end()) {
                    bucket_ptr = &it->second;
                }
            } else if (auto it = evicting_objects_.find(key);
                       it != evicting_objects_.end()) {
                object_meta = &it->second.metadata;
                bucket_ptr = &it->second.bucket;
            }
            if (object_meta == nullptr) {
                LOG(ERROR) << "Key not found: " << key;
                return tl::make_unexpected(ErrorCode::INVALID_KEY);
            }
            const auto& metadata = *object_meta;
            if (bucket_ptr == nullptr) {
                LOG(ERROR) << "Bucket not found for key: " << key
                           << ", bucket_id=" << metadata.bucket_id;
                return tl::make_unexpected(ErrorCode::BUCKET_NOT_FOUND);
            }
            const std::shared_ptr<BucketMetadata>& bucket = *bucket_ptr;

            if (span.offset > static_cast<uint64_t>(
                                  std::numeric_limits<int64_t>::max()) ||
                metadata.data_size < 0) {
                LOG(ERROR) << "Invalid span for key: " << key;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            const auto value_offset = static_cast<int64_t>(span.offset);
            // A full BatchLoad still requires the destination to be the whole
            // value. A span read may be any window inside it.
            if (require_exact_size) {
                if (value_offset != 0 ||
                    metadata.data_size !=
                        static_cast<int64_t>(dest_slice.size)) {
                    LOG(ERROR) << "Size mismatch for key: " << key
                               << ", expected: " << metadata.data_size
                               << ", got: " << dest_slice.size;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
            } else if (value_offset > metadata.data_size ||
                       static_cast<int64_t>(dest_slice.size) >
                           metadata.data_size - value_offset) {
                LOG(ERROR) << "Span out of range for key: " << key
                           << ", offset=" << value_offset
                           << ", length=" << dest_slice.size
                           << ", data_size=" << metadata.data_size;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }

            // Create guard for this bucket if not already guarded
            // (one guard per bucket is sufficient - increments refcount once)
            if (bucket_read_plans.find(metadata.bucket_id) ==
                bucket_read_plans.end()) {
                bucket_guards.emplace_back(bucket);

                // Update LRU timestamp for this bucket.
                if (bucket_backend_config_.eviction_policy ==
                    BucketEvictionPolicy::LRU) {
                    auto now = std::chrono::steady_clock::now()
                                   .time_since_epoch()
                                   .count();
                    bucket->last_access_ns_.store(now,
                                                  std::memory_order_relaxed);
                }
            }

            // Copy metadata into read plan
            bucket_read_plans[metadata.bucket_id].push_back(
                ReadPlan{key, metadata.bucket_id, metadata.offset,
                         metadata.key_size, metadata.data_size, value_offset,
                         dest_slice, bucket->disk_index});
        }
    }
    // Lock released here - bucket files protected by BucketReadGuards
    // which remain alive until this function returns (~line bucket_guards
    // destructor), keeping inflight_reads_ > 0 throughout the I/O phase.

    // Step 2: Perform IO without holding any locks
    for (auto& [bucket_id, read_plans] : bucket_read_plans) {
        // Open file for this bucket (cheap syscall, no lock needed).
        // Every plan in a bucket came from that bucket's metadata, so they all
        // carry the same disk. The vector is never empty: entries are only
        // created by the push_back above.
        auto filepath_res =
            GetBucketDataPath(bucket_id, read_plans.front().disk_index);
        if (!filepath_res) {
            LOG(ERROR) << "Failed to get bucket data path, bucket_id="
                       << bucket_id;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        auto file_res = OpenFile(filepath_res.value(), FileMode::Read);
        if (!file_res) {
            LOG(ERROR) << "Failed to open bucket file: "
                       << filepath_res.value();
            return tl::make_unexpected(file_res.error());
        }
        auto& file = file_res.value();

#ifdef USE_URING
        UringFile* uring_file = dynamic_cast<UringFile*>(file.get());
        if (uring_file != nullptr) {
            struct BatchReadPlan {
                const ReadPlan* plan;
                size_t offset_in_buffer;
                size_t min_required;
            };

            std::vector<UringFile::ReadDesc> read_descs;
            std::vector<BatchReadPlan> batch_read_plans;
            read_descs.reserve(read_plans.size());
            batch_read_plans.reserve(read_plans.size());

            for (const auto& plan : read_plans) {
                int64_t actual_offset =
                    plan.offset + plan.key_size + plan.value_offset;
                int64_t aligned_offset =
                    align_down(actual_offset, kDirectIOAlignment);
                int64_t data_end =
                    actual_offset + static_cast<int64_t>(plan.dest_slice.size);
                int64_t aligned_end = static_cast<int64_t>(align_up(
                    static_cast<size_t>(data_end), kDirectIOAlignment));
                size_t aligned_size =
                    static_cast<size_t>(aligned_end - aligned_offset);
                size_t offset_in_buffer =
                    static_cast<size_t>(actual_offset - aligned_offset);

                read_descs.push_back(UringFile::ReadDesc{
                    plan.dest_slice.ptr, aligned_size, aligned_offset});
                batch_read_plans.push_back(
                    BatchReadPlan{&plan, offset_in_buffer,
                                  offset_in_buffer + plan.dest_slice.size});
            }

            auto batch_read_result = uring_file->batch_read(
                read_descs.data(), static_cast<int>(read_descs.size()));
            if (!batch_read_result) {
                NotifyDiskError(uring_file->sys_errno(), "read");
                for (size_t i = 0; i < read_descs.size(); ++i) {
                    if (read_descs[i].error == ErrorCode::OK) continue;
                    LOG(ERROR)
                        << "batch_read failed for key: "
                        << batch_read_plans[i].plan->key
                        << ", bucket_id=" << batch_read_plans[i].plan->bucket_id
                        << ", error=" << read_descs[i].error
                        << ErrnoSuffix(uring_file->sys_errno());
                }
                return tl::make_unexpected(batch_read_result.error());
            }

            for (size_t i = 0; i < read_descs.size(); ++i) {
                const auto& desc = read_descs[i];
                const auto& batch_plan = batch_read_plans[i];
                const auto& plan = *batch_plan.plan;
                if (!desc.completed) {
                    LOG(ERROR)
                        << "batch_read did not complete for key: " << plan.key
                        << ", bucket_id=" << plan.bucket_id;
                    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                }
                if (desc.bytes_read < batch_plan.min_required) {
                    LOG(ERROR)
                        << "batch_read short read for key: " << plan.key
                        << ", bucket_id=" << plan.bucket_id
                        << ", expected at least: " << batch_plan.min_required
                        << " (aligned_size=" << desc.len
                        << ", data_size=" << plan.dest_slice.size
                        << "), got: " << desc.bytes_read;
                    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                }
                spans.at(plan.key).slice.ptr =
                    static_cast<char*>(plan.dest_slice.ptr) +
                    batch_plan.offset_in_buffer;
            }
            continue;
        }
#endif

        for (const auto& plan : read_plans) {
            int64_t actual_offset =
                plan.offset + plan.key_size + plan.value_offset;
            iovec iov{plan.dest_slice.ptr, plan.dest_slice.size};
            auto read_result = file->vector_read(&iov, 1, actual_offset);
            if (!read_result) {
                NotifyDiskError(file->sys_errno(), "preadv");
                LOG(ERROR) << "vector_read failed for key: " << plan.key
                           << ", bucket_id=" << plan.bucket_id
                           << ", error: " << read_result.error()
                           << ErrnoSuffix(file->sys_errno());
                return tl::make_unexpected(read_result.error());
            }
            if (read_result.value() != plan.dest_slice.size) {
                LOG(ERROR) << "Read size mismatch for key: " << plan.key
                           << ", expected: " << plan.dest_slice.size
                           << ", got: " << read_result.value();
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
        }
    }

    // bucket_guards go out of scope here, decrementing inflight_reads_
    return {};
}

tl::expected<void, ErrorCode> BucketStorageBackend::GetBucketKeys(
    int64_t bucket_id, std::vector<std::string>& bucket_keys) {
    SharedMutexLocker locker(&mutex_, shared_lock);
    auto bucket_it = buckets_.find(bucket_id);
    if (bucket_it == buckets_.end()) {
        return tl::make_unexpected(ErrorCode::BUCKET_NOT_FOUND);
    }
    for (const auto& key : bucket_it->second->keys) {
        bucket_keys.emplace_back(key);
    }
    return {};
}

namespace {
// Shared selector for bucket direct-write implementations: returns whether
// the packed layout is selected. Unknown values fail instead of silently
// falling back to buffered writes.
tl::expected<bool, ErrorCode> ReadPackedBucketDirectWrite() {
    const auto setting = Environ::ReadOr(
        BucketBackendEnvironmentVariables::MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE,
        std::string{"0"});
    if (setting == "0" || setting == "false") return false;
    if (setting == "packed" || setting == "true" || setting == "1") return true;
    // BucketBackendConfig::FromEnvironment() turns aligned into
    // aligned_direct_write.
    if (setting == "aligned") return false;
    LOG(ERROR) << "Invalid MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE='" << setting
               << "'; expected 0/false, packed/true/1 or aligned";
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}
}  // namespace

tl::expected<void, ErrorCode> BucketStorageBackend::Init() {
    namespace fs = std::filesystem;
    try {
        if (initialized_.load(std::memory_order_acquire)) {
            LOG(ERROR) << "Storage backend already initialized";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        const auto direct_write = ReadPackedBucketDirectWrite();
        if (!direct_write) return tl::make_unexpected(direct_write.error());
        if (direct_write.value() &&
            bucket_backend_config_.aligned_direct_write) {
            LOG(ERROR) << "aligned_direct_write is set, but "
                          "MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE selects packed";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (direct_write.value()) {
#ifdef USE_URING
            if (!file_storage_config_.use_uring) {
                LOG(WARNING)
                    << "Packed bucket direct writes require "
                       "MOONCAKE_OFFLOAD_USE_URING=true; using buffered bucket "
                       "writes";
            }
#else
            LOG(WARNING) << "Packed bucket direct writes require a build with "
                            "liburing; using buffered bucket writes";
#endif
        }

        SharedMutexLocker lock(&mutex_);
        object_bucket_map_.clear();
        buckets_.clear();
        for (auto& disk : disks_) {
            disk.total_size = 0;
            disk.pending_write_size = 0;
            disk.pending_eviction_size = 0;
            disk.fifo_index.clear();
            disk.lru_index.clear();
            disk.cached_disk_bytes = -1;
        }
        int64_t max_bucket_id = BucketIdGenerator::INIT_NEW_START_ID;

        // Every entry names one disk, so skipping an empty one would silently
        // run on fewer disks than the list has entries.
        for (size_t i = 0; i < disk_paths_.size(); ++i) {
            if (disk_paths_[i].empty()) {
                LOG(ERROR) << "storage_filepath='"
                           << file_storage_config_.storage_filepath
                           << "' has an empty entry at position " << i;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }

        // The per-disk quota list is matched to the disks by position, so a
        // length mismatch cannot be resolved without guessing which disk an
        // entry was meant for.
        const auto& per_disk = bucket_backend_config_.max_total_size_per_disk;
        if (!per_disk.empty() && per_disk.size() != disk_paths_.size()) {
            LOG(ERROR) << "max_total_size_per_disk has " << per_disk.size()
                       << " entries but " << disk_paths_.size()
                       << " disks are configured; the list needs exactly one "
                          "entry per disk.";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Create and normalise the roots before scanning anything. Two entries
        // that resolve to the same directory, or one nested inside another,
        // would let both disks claim the same files: the accounting would
        // double-count them and the orphan pass below would delete a live
        // bucket's data while its metadata stays in the index. Refuse to start
        // instead of corrupting the cache.
        for (auto& disk_path : disk_paths_) {
            std::error_code create_ec;
            fs::create_directories(disk_path, create_ec);
            if (create_ec && !fs::is_directory(disk_path)) {
                LOG(ERROR) << "Failed to create storage directory " << disk_path
                           << ": " << create_ec.message();
                return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
            }
            std::error_code canonical_ec;
            auto canonical = fs::weakly_canonical(disk_path, canonical_ec);
            if (!canonical_ec) {
                disk_path = canonical.string();
            }
        }
        for (size_t i = 0; i < disk_paths_.size(); ++i) {
            for (size_t j = i + 1; j < disk_paths_.size(); ++j) {
                if (PathContainsOrEquals(disk_paths_[i], disk_paths_[j]) ||
                    PathContainsOrEquals(disk_paths_[j], disk_paths_[i])) {
                    LOG(ERROR) << "Storage roots overlap: " << disk_paths_[i]
                               << " and " << disk_paths_[j]
                               << ". Each disk needs its own directory tree.";
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
            }
        }

        // One live client per storage_path (standalone contract). Fail fast
        // instead of silently colliding on bucket ids (#3528). Taken after the
        // overlap check: the same directory listed twice would otherwise fail
        // here against its own lock and hide the real configuration error.
        if (owner_lock_fds_.empty()) {
            auto lock_result = AcquireDiskOwnerLocks();
            if (!lock_result) {
                return lock_result;
            }
        }

        for (int disk_index = 0; disk_index < static_cast<int>(disks_.size());
             ++disk_index) {
            auto& disk = disks_[disk_index];
            const std::string& disk_path = disk_paths_[disk_index];
            // Bucket paths are relative to this directory, whose lock we
            // hold. Subdirectories may belong to other clients; do not
            // recover them.
            for (const auto& entry : fs::directory_iterator(disk_path)) {
                if (!entry.is_regular_file() ||
                    entry.path().extension() != BUCKET_METADATA_FILE_SUFFIX) {
                    continue;
                }
                const auto& bucket_id_str = entry.path().stem();
                int64_t bucket_id = 0;
                try {
                    bucket_id = std::stoll(bucket_id_str);
                } catch (const std::exception& e) {
                    LOG(WARNING)
                        << "Skipping metadata file with a non-numeric "
                           "bucket id: "
                        << entry.path().string() << " (" << e.what() << ")";
                    continue;
                }
                // Bucket ids are unique within a disk (they are the file
                // name), so a collision here means the same id exists on two
                // disks. Keep the copy found first and drop the other rather
                // than refusing to start, since one of them is a leftover from
                // a crash or a reconfiguration.
                if (buckets_.contains(bucket_id)) {
                    LOG(WARNING) << "Duplicate bucket id " << bucket_id
                                 << " also present on disk " << disk_path
                                 << "; removing this copy.";
                    CleanupOrphanedBucket(bucket_id, disk_index);
                    continue;
                }

                auto metadata = std::make_shared<BucketMetadata>();
                metadata->disk_index = disk_index;

                auto load_bucket_metadata_result =
                    LoadBucketMetadata(bucket_id, metadata, disk_index);
                if (!load_bucket_metadata_result) {
                    LOG(ERROR)
                        << "Failed to load metadata for bucket: "
                        << bucket_id_str << " on disk " << disk_path
                        << ", will delete the bucket's data and metadata";
                    CleanupOrphanedBucket(bucket_id, disk_index);
                    continue;
                }
                auto bucket_data_path_res =
                    GetBucketDataPath(bucket_id, disk_index);
                if (!bucket_data_path_res) {
                    LOG(ERROR) << "Failed to get data path for bucket: "
                               << bucket_id_str;
                    return tl::make_unexpected(bucket_data_path_res.error());
                }

                std::error_code bucket_data_ec;
                const auto bucket_data_status =
                    fs::status(bucket_data_path_res.value(), bucket_data_ec);
                if (bucket_data_ec &&
                    bucket_data_ec != std::errc::no_such_file_or_directory) {
                    LOG(ERROR) << "Failed to inspect bucket data file: "
                               << bucket_data_path_res.value()
                               << ", error: " << bucket_data_ec.message();
                    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                }
                if (bucket_data_ec == std::errc::no_such_file_or_directory ||
                    !fs::is_regular_file(bucket_data_status)) {
                    LOG(ERROR) << "Bucket metadata has no valid data file: "
                               << entry.path().string()
                               << ", will delete the bucket's remaining files";
                    CleanupOrphanedBucket(bucket_id, disk_index);
                    continue;
                }
                const auto& meta = *metadata;
                if (meta.data_size == 0 || meta.meta_size == 0 ||
                    meta.metadatas.empty() || meta.keys.empty()) {
                    LOG(ERROR) << "Metadata validation failed for bucket: "
                               << bucket_id_str << " on disk " << disk_path
                               << ", will delete the bucket's data and "
                                  "metadata. Detailed values:";
                    LOG(ERROR) << "  data_size: " << meta.data_size
                               << " (should not be 0)";
                    LOG(ERROR) << "  meta_size: " << meta.meta_size
                               << " (should not be 0)";
                    LOG(ERROR)
                        << "  object_metadata.size(): " << meta.metadatas.size()
                        << " (empty: "
                        << (meta.metadatas.empty() ? "true" : "false") << ")";

                    LOG(ERROR)
                        << "  keys.size(): " << meta.keys.size()
                        << " (empty: " << (meta.keys.empty() ? "true" : "false")
                        << ")";
                    CleanupOrphanedBucket(bucket_id, disk_index);
                    continue;
                }
                if (bucket_id > max_bucket_id) {
                    max_bucket_id = bucket_id;
                }
                disk.total_size += meta.data_size + meta.meta_size;
                disk.fifo_index.insert(bucket_id);
                disk.lru_index.emplace(0LL, bucket_id);
                for (size_t i = 0; i < meta.keys.size(); i++) {
                    const StorageObjectMetadata object_metadata{
                        bucket_id, meta.metadatas[i].offset,
                        meta.metadatas[i].key_size, meta.metadatas[i].data_size,
                        ""};
                    if (!object_bucket_map_.insert(meta.keys[i],
                                                   object_metadata) &&
                        object_bucket_map_.find(meta.keys[i])->bucket_id <
                            bucket_id) {
                        object_bucket_map_.insert_or_assign(meta.keys[i],
                                                            object_metadata);
                    }
                }
                buckets_.emplace(bucket_id, std::move(metadata));
            }
        }

        // Clean up orphaned bucket files (.bucket files without corresponding
        // .meta files) in the owned directory only. This handles the crash
        // consistency case where data write succeeded but metadata write
        // failed.
        uint64_t orphaned_files_count = 0;
        uint64_t orphaned_space_freed = 0;

        for (const auto& disk_path : disk_paths_) {
            for (const auto& entry : fs::directory_iterator(disk_path)) {
                if (!entry.is_regular_file()) {
                    continue;
                }

                std::string extension = entry.path().extension().string();

                // Only process .bucket files
                if (extension != BUCKET_DATA_FILE_SUFFIX) {
                    continue;
                }

                // Extract bucket ID from filename (e.g., "12345.bucket" ->
                // "12345")
                auto bucket_id_str = entry.path().stem();
                int64_t bucket_id = 0;
                try {
                    bucket_id = std::stoll(bucket_id_str);
                } catch (const std::exception& e) {
                    LOG(WARNING)
                        << "Skipping orphan-scan file with a non-numeric "
                           "bucket id: "
                        << entry.path().string() << " (" << e.what() << ")";
                    continue;
                }

                // Skip only the exact file that backs a recovered bucket.
                // Matching on the id alone would spare a stale copy sitting in
                // a subdirectory or on another disk; deriving the disk from the
                // loop index would point at the wrong file. Compare the
                // resolved path instead.
                auto recovered = buckets_.find(bucket_id);
                if (recovered != buckets_.end()) {
                    auto live_path = GetBucketDataPath(
                        bucket_id, recovered->second->disk_index);
                    if (live_path &&
                        fs::path(live_path.value()) == entry.path()) {
                        continue;
                    }
                }

                // This is an orphaned .bucket file without metadata
                std::error_code cleanup_ec;
                uint64_t file_size = entry.file_size(cleanup_ec);
                if (!cleanup_ec && fs::remove(entry.path(), cleanup_ec)) {
                    orphaned_files_count++;
                    orphaned_space_freed += file_size;
                    LOG(WARNING)
                        << "Removed orphaned bucket file (no metadata): "
                        << entry.path().string() << " (size: " << file_size
                        << " bytes, "
                        << "bucket_id: " << bucket_id << ")";
                } else if (cleanup_ec) {
                    LOG(ERROR) << "Failed to remove orphaned bucket file: "
                               << entry.path().string()
                               << ", error: " << cleanup_ec.message();
                }
            }
        }

        if (orphaned_files_count > 0) {
            LOG(INFO) << "Orphan cleanup completed: removed "
                      << orphaned_files_count
                      << " orphaned bucket file(s), freed "
                      << orphaned_space_freed << " bytes";
        }

        // When a disk's quota is not explicitly set (<= 0), default to 90% of
        // that disk's physical capacity to match FilePerKey backend behavior.
        //
        // Only when eviction is enabled. Without eviction the quota is a hard
        // admission limit, so synthesising one here would start rejecting
        // writes at 90% of the device for deployments that never configured a
        // quota at all, which used to run up to total_size_limit.
        constexpr double kDefaultQuotaPercentage = 0.9;
        const bool eviction_enabled = bucket_backend_config_.eviction_policy !=
                                      BucketEvictionPolicy::NONE;
        if (eviction_enabled) {
            for (size_t i = 0; i < disks_.size(); ++i) {
                if (disks_[i].max_total_size > 0) {
                    continue;
                }
                const auto space_info = fs::space(disk_paths_[i]);
                disks_[i].max_total_size = static_cast<int64_t>(
                    space_info.capacity * kDefaultQuotaPercentage);
                LOG(INFO) << "Bucket backend max_total_size not set for "
                          << disk_paths_[i] << "; using "
                          << kDefaultQuotaPercentage * 100
                          << "% of disk capacity: " << disks_[i].max_total_size
                          << " bytes";
            }
        }
        // Keep the scalar config in sync for the code that still consults it
        // as a "was a quota configured at all?" flag.
        if (bucket_backend_config_.max_total_size <= 0 && !disks_.empty()) {
            bucket_backend_config_.max_total_size = disks_[0].max_total_size;
        }

        // Warn, but do not refuse to start, when a disk's quota is smaller
        // than the largest bucket it could ever be asked to hold:
        // bucket_size_limit is an upper bound, not the typical bucket size,
        // and SelectDiskForWrite admits a disk on the incoming bucket's real
        // size — so such a disk still serves every smaller bucket.
        if (eviction_enabled) {
            for (size_t i = 0; i < disks_.size(); ++i) {
                if (disks_[i].max_total_size > 0 &&
                    disks_[i].max_total_size <
                        bucket_backend_config_.bucket_size_limit) {
                    LOG(WARNING)
                        << "disk " << disk_paths_[i] << " quota "
                        << disks_[i].max_total_size << " < bucket_size_limit "
                        << bucket_backend_config_.bucket_size_limit
                        << "; buckets larger than the quota are rejected with "
                           "NO_AVAILABLE_DISK.";
                }
            }
        }

        // Positional configuration must be checkable in the startup log.
        for (size_t i = 0; i < disks_.size(); ++i) {
            LOG(INFO) << "[Offload] disk " << i << ": path=" << disk_paths_[i]
                      << " quota=" << disks_[i].max_total_size
                      << " recovered_bytes=" << disks_[i].total_size;
        }

        // total_size_limit is a separate knob from the per-disk quotas, and
        // it is what the client reports to the master as this node's SSD
        // capacity (FileStorage::Init -> ReportSsdCapacity). Nothing ties the
        // two together, so on a multi-disk node they silently disagree unless
        // the operator scaled total_size_limit when adding disks. Too low and
        // the master under-uses disks that are physically there; too high and
        // it hands out work these disks cannot accept.
        if (file_storage_config_.total_size_limit > 0 && disks_.size() > 1) {
            int64_t quota_sum = 0;
            for (const auto& disk : disks_) {
                quota_sum += disk.max_total_size;
            }
            const int64_t limit = file_storage_config_.total_size_limit;
            // Ignore small differences; operators legitimately leave headroom.
            constexpr int64_t kCapacityMismatchTolerancePercent = 10;
            const int64_t tolerance =
                quota_sum / 100 * kCapacityMismatchTolerancePercent;
            if (limit + tolerance < quota_sum ||
                limit > quota_sum + tolerance) {
                LOG(WARNING)
                    << "[Capacity] total_size_limit (" << limit
                    << ") disagrees with the sum of per-disk quotas ("
                    << quota_sum << ") across " << disks_.size()
                    << " disks. total_size_limit is what the master is told "
                       "this node can hold, so "
                    << (limit < quota_sum
                            ? "the master will under-use these disks."
                            : "the master will send more than these disks can "
                              "accept.")
                    << " Set MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES to match "
                       "the per-disk quotas.";
            }
        }

        bucket_id_generator_.emplace(max_bucket_id);
        if (max_bucket_id == BucketIdGenerator::INIT_NEW_START_ID) {
            LOG(INFO) << "Initialized BucketIdGenerator with fresh start. "
                         "No existing buckets found; starting from ID: "
                      << bucket_id_generator_->CurrentId();
        } else {
            LOG(INFO) << "Initialized BucketIdGenerator from existing state. "
                      << "Last used bucket ID was " << max_bucket_id;
        }
        initialized_.store(true, std::memory_order_release);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Bucket storage backend initialize error: " << e.what()
                   << std::endl;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return {};
}

tl::expected<bool, ErrorCode> BucketStorageBackend::IsExist(
    const std::string& key) {
    SharedMutexLocker lock(&mutex_, shared_lock);
    auto it = object_bucket_map_.find(key);
    if (it == nullptr) {
        return false;
    }
    // The index alone cannot see an externally wiped bucket file: writes
    // commit file-then-index, so an index hit with no file behind it means
    // the backing data is gone and the answer must be false, not "present".
    auto bucket_it = buckets_.find(it->bucket_id);
    if (bucket_it == buckets_.end()) {
        return false;
    }
    auto path = GetBucketDataPath(it->bucket_id, bucket_it->second->disk_index);
    if (!path) {
        return tl::make_unexpected(path.error());
    }
    namespace fs = std::filesystem;
    std::error_code ec;
    const bool on_disk = fs::exists(*path, ec);
    if (ec) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return on_disk;
}

std::optional<int64_t> BucketStorageBackend::GetObjectDataSize(
    const std::string& key) const {
    SharedMutexLocker lock(&mutex_, shared_lock);
    auto it = object_bucket_map_.find(key);
    if (it == nullptr || it->data_size <= 0) {
        return std::nullopt;
    }
    return it->data_size;
}

tl::expected<bool, ErrorCode> BucketStorageBackend::IsEnableOffloading() {
    // When eviction is enabled, always allow offloading since PrepareEviction
    // will manage capacity by evicting old buckets as needed.
    if (bucket_backend_config_.eviction_policy != BucketEvictionPolicy::NONE &&
        bucket_backend_config_.max_total_size > 0) {
        return true;
    }

    auto store_metadata_result = GetStoreMetadata();
    if (!store_metadata_result) {
        LOG(ERROR) << "Failed to get store metadata: "
                   << store_metadata_result.error();
        return tl::make_unexpected(store_metadata_result.error());
    }
    const auto& store_metadata = store_metadata_result.value();
    auto enable_offloading =
        store_metadata.total_keys + bucket_backend_config_.bucket_keys_limit <=
            file_storage_config_.total_keys_limit &&
        store_metadata.total_size + bucket_backend_config_.bucket_size_limit <=
            file_storage_config_.total_size_limit;
    return enable_offloading;
}

tl::expected<void, ErrorCode> BucketStorageBackend::ScanMeta(
    const std::function<
        ErrorCode(const std::vector<std::string>& keys,
                  std::vector<StorageObjectMetadata>& metadatas)>& handler) {
    int64_t skipped_not_owned = 0;
    while (true) {
        auto has_next_res = HasNext();
        if (!has_next_res) {
            LOG(ERROR) << "Failed to check for next bucket: "
                       << has_next_res.error();
            return tl::make_unexpected(has_next_res.error());
        }
        if (!has_next_res.value()) {
            break;
        }
        auto add_all_object_res = HandleNext(handler, &skipped_not_owned);
        if (!add_all_object_res) {
            LOG(ERROR) << "Failed to add all object to master: "
                       << add_all_object_res.error();
            return add_all_object_res;
        }
    }
    if (skipped_not_owned > 0) {
        LOG(INFO) << "[ScanMeta] skipped " << skipped_not_owned
                  << " key(s) listed by a bucket that does not own them";
    }
    return {};
}

tl::expected<int64_t, ErrorCode> BucketStorageBackend::BucketScan(
    int64_t bucket_id, std::vector<std::string>& keys,
    std::vector<StorageObjectMetadata>& metadatas,
    std::vector<int64_t>& buckets, int64_t limit,
    std::vector<BucketScanPin>* pins, int64_t* skipped_not_owned) {
    SharedMutexLocker lock(&mutex_, shared_lock);
    const auto first_it = buckets_.lower_bound(bucket_id);
    // The limit bounds the keys the visited buckets list, owned or not, so a
    // run of buckets that own few or none of their keys is still split across
    // calls. The first bucket is always visited so that the scan advances.
    int64_t listed_total = 0;
    for (auto bucket_it = first_it; bucket_it != buckets_.end(); ++bucket_it) {
        const auto listed =
            static_cast<int64_t>(bucket_it->second->keys.size());
        if (bucket_it != first_it && listed_total + listed > limit) {
            return bucket_it->first;
        }
        listed_total += listed;
        std::vector<size_t> mapped;
        for (size_t i = 0; i < bucket_it->second->keys.size(); i++) {
            const auto* object =
                object_bucket_map_.find(bucket_it->second->keys[i]);
            if (object != nullptr && object->bucket_id == bucket_it->first) {
                mapped.push_back(i);
            }
        }
        if (static_cast<int64_t>(mapped.size()) > limit) {
            LOG(ERROR) << "Bucket key count exceeds limit: "
                       << "bucket_id=" << bucket_it->first
                       << ", current_size=" << mapped.size()
                       << ", limit=" << limit;
            return tl::make_unexpected(ErrorCode::KEYS_EXCEED_BUCKET_LIMIT);
        }
        const auto not_owned = listed - static_cast<int64_t>(mapped.size());
        if (not_owned > 0) {
            VLOG(1) << "[ScanMeta] bucket " << bucket_it->first << ": skipped "
                    << not_owned << " key(s) it does not own";
            if (skipped_not_owned != nullptr) {
                *skipped_not_owned += not_owned;
            }
        }
        if (mapped.empty()) {
            // Nothing to register, so nothing to hold back from eviction.
            continue;
        }
        buckets.emplace_back(bucket_it->first);
        if (pins != nullptr) {
            // Pin inside this shared-lock section, together with the copy
            // below: an eviction that ran after the copy but before the pin
            // would still be able to delete the bucket before the caller
            // registers its keys with the master.
            pins->emplace_back(bucket_it->second);
        }
        for (size_t i : mapped) {
            keys.emplace_back(bucket_it->second->keys[i]);
            metadatas.emplace_back(StorageObjectMetadata{
                bucket_it->first, bucket_it->second->metadatas[i].offset,
                bucket_it->second->metadatas[i].key_size,
                bucket_it->second->metadatas[i].data_size, ""});
        }
    }
    return 0;
}

tl::expected<OffloadMetadata, ErrorCode>
BucketStorageBackend::GetStoreMetadata() {
    SharedMutexLocker lock(&mutex_, shared_lock);
    int64_t total_size = 0;
    for (const auto& disk : disks_) {
        total_size += disk.total_size;
    }
    OffloadMetadata metadata(object_bucket_map_.size(), total_size);
    return metadata;
}

tl::expected<void, ErrorCode> BucketStorageBackend::AllocateOffloadingBuckets(
    const std::unordered_map<std::string, int64_t>& offloading_objects,
    std::vector<std::vector<std::string>>& buckets_keys,
    std::vector<std::string>* deferred_keys,
    const std::vector<std::string>* key_order) {
    return GroupOffloadingKeysByBucket(offloading_objects, buckets_keys,
                                       deferred_keys, key_order);
}

void BucketStorageBackend::ClearUngroupedOffloadingObjects() {
    MutexLocker locker(&offloading_mutex_);
    ungrouped_offloading_objects_.clear();
}

bool BucketStorageBackend::RemoveUngroupedOffloadingObject(
    const std::string& key) {
    MutexLocker locker(&offloading_mutex_);
    return ungrouped_offloading_objects_.erase(key) > 0;
}

size_t BucketStorageBackend::UngroupedOffloadingObjectsSize() const {
    MutexLocker locker(&offloading_mutex_);
    return ungrouped_offloading_objects_.size();
}

tl::expected<void, ErrorCode> BucketStorageBackend::GroupOffloadingKeysByBucket(
    const std::unordered_map<std::string, int64_t>& offloading_objects,
    std::vector<std::vector<std::string>>& buckets_keys,
    std::vector<std::string>* deferred_keys,
    const std::vector<std::string>* key_order) {
    MutexLocker offloading_locker(&offloading_mutex_);
    if (offloading_objects.empty()) {
        return {};
    }
    auto& ungrouped_offloading_objects = ungrouped_offloading_objects_;
    auto carryover_objects = std::move(ungrouped_offloading_objects);
    const bool replaying_complete_carryover =
        !carryover_objects.empty() &&
        offloading_objects.size() == carryover_objects.size() &&
        std::all_of(offloading_objects.begin(), offloading_objects.end(),
                    [&carryover_objects](const auto& item) {
                        return carryover_objects.contains(item.first);
                    });
    if (replaying_complete_carryover) {
        std::vector<std::string> replayed_keys;
        replayed_keys.reserve(carryover_objects.size());
        for (const auto& [key, size] : carryover_objects) {
            static_cast<void>(size);
            replayed_keys.push_back(key);
        }
        buckets_keys.push_back(std::move(replayed_keys));
        return {};
    }
    bool carryover_loaded = false;
    // Packing order: key_order (FileStorage passes the order in which the
    // master delivered the tasks), then the objects it does not list, in the
    // map's iteration order. Consecutive entries share a bucket. key_order
    // entries that are not in offloading_objects, and repeated ones, are
    // skipped.
    using Entry = std::pair<const std::string, int64_t>;
    std::vector<const Entry*> entries;
    entries.reserve(offloading_objects.size());
    std::unordered_set<const Entry*> listed;
    if (key_order != nullptr) {
        listed.reserve(offloading_objects.size());
        for (const auto& key : *key_order) {
            auto found = offloading_objects.find(key);
            if (found != offloading_objects.end() &&
                listed.insert(&*found).second) {
                entries.push_back(&*found);
            }
        }
    }
    if (entries.size() < offloading_objects.size()) {
        for (const auto& entry : offloading_objects) {
            if (!listed.contains(&entry)) entries.push_back(&entry);
        }
    }
    auto it = entries.cbegin();
    int64_t residue_count = static_cast<int64_t>(offloading_objects.size() +
                                                 carryover_objects.size());
    int64_t total_count = residue_count;

    auto is_exist_func =
        [this](const std::string& key) -> tl::expected<bool, ErrorCode> {
        return IsExist(key);
    };

    while (it != entries.cend()) {
        std::vector<std::string> bucket_keys;
        std::unordered_map<std::string, int64_t> bucket_objects;
        int64_t bucket_data_size = 0;

        if (!carryover_loaded) {
            for (const auto& ungrouped_it : carryover_objects) {
                bucket_data_size += ungrouped_it.second;
                bucket_keys.push_back(ungrouped_it.first);
                bucket_objects.emplace(ungrouped_it.first, ungrouped_it.second);
            }
            VLOG(1) << "Ungrouped offloading objects have been processed and "
                       "cleared; count="
                    << carryover_objects.size();
            carryover_loaded = true;
        }

        while (static_cast<int64_t>(bucket_keys.size()) <
               bucket_backend_config_.bucket_keys_limit) {
            if (it == entries.cend()) {
                if (bucket_backend_config_.flush_partial_buckets) {
                    // Keep these keys in the current cycle, while FileStorage
                    // still has their tasks and source replicas are pinned.
                    if (!bucket_keys.empty()) {
                        buckets_keys.push_back(std::move(bucket_keys));
                    }
                    return {};
                }
                for (const auto& bucket_object : bucket_objects) {
                    ungrouped_offloading_objects.emplace(bucket_object.first,
                                                         bucket_object.second);
                    // Report the deferral so the caller can keep these keys'
                    // offload tasks alive until a later call re-emits them in
                    // a bucket (upstream #3006: without this the tasks are
                    // NACKed at deferral and the keys are silently dropped on
                    // re-emission).
                    if (deferred_keys != nullptr) {
                        deferred_keys->push_back(bucket_object.first);
                    }
                }
                VLOG(1) << "Add offloading objects to ungrouped pool. "
                        << "Total ungrouped count: "
                        << ungrouped_offloading_objects.size();
                return {};
            }

            const auto& [key, size] = **it;
            if (carryover_objects.find(key) != carryover_objects.end()) {
                ++it;
                continue;
            }

            if (size > bucket_backend_config_.bucket_size_limit) {
                VLOG(1) << "Object size exceeds bucket size limit: "
                        << "key=" << key << ", object_size=" << size
                        << ", limit="
                        << bucket_backend_config_.bucket_size_limit;
                ++it;
                continue;
            }

            auto is_exist_result = is_exist_func(key);
            if (!is_exist_result) {
                LOG(ERROR) << "Failed to check existence in storage backend: "
                           << "key=" << key
                           << ", error=" << is_exist_result.error();
            }
            if (is_exist_result && is_exist_result.value()) {
                VLOG(1) << "Key already exists in storage backend, skipping: "
                        << "key=" << key;
                ++it;
                continue;
            }

            if (bucket_data_size + size >
                bucket_backend_config_.bucket_size_limit) {
                break;
            }

            bucket_data_size += size;
            bucket_keys.push_back(key);
            bucket_objects.emplace(key, size);
            ++it;

            if (bucket_data_size == bucket_backend_config_.bucket_size_limit) {
                break;
            }
        }

        auto bucket_keys_count = static_cast<int64_t>(bucket_keys.size());
        residue_count -= bucket_keys_count;
        buckets_keys.push_back(std::move(bucket_keys));
        VLOG(1) << "Group objects with total object count: " << total_count
                << ", current bucket object count: " << bucket_keys_count
                << ", current bucket data size: " << bucket_data_size
                << ", grouped bucket count: " << buckets_keys.size()
                << ", residue object count: " << residue_count;
    }

    return {};
}

tl::expected<std::shared_ptr<BucketMetadata>, ErrorCode>
BucketStorageBackend::BuildBucket(
    int64_t bucket_id,
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    std::vector<iovec>& iovs, std::vector<StorageObjectMetadata>& metadatas,
    bool streaming) {
    if (bucket_backend_config_.aligned_direct_write && !streaming) {
        return BuildAlignedDirectBucket(bucket_id, batch_object, iovs,
                                        metadatas);
    }
    auto bucket = std::make_shared<BucketMetadata>();
    int64_t storage_offset = 0;
    for (const auto& object : batch_object) {
        if (object.second.empty()) {
            LOG(ERROR) << "Failed to create bucket, object is empty";
            return tl::make_unexpected(ErrorCode::INVALID_KEY);
        }
        int64_t object_total_size = 0;
        iovs.emplace_back(
            iovec{const_cast<char*>(object.first.data()), object.first.size()});
        for (const auto& slice : object.second) {
            object_total_size += slice.size;
            iovs.emplace_back(iovec{slice.ptr, slice.size});
        }
        bucket->data_size += object_total_size + object.first.size();
        bucket->metadatas.emplace_back(BucketObjectMetadata{
            storage_offset, static_cast<int64_t>(object.first.size()),
            object_total_size});
        metadatas.emplace_back(StorageObjectMetadata{
            bucket_id, storage_offset,
            static_cast<int64_t>(object.first.size()), object_total_size, ""});
        bucket->keys.push_back(object.first);
        storage_offset += object_total_size + object.first.size();
    }
    return bucket;
}

namespace {

// A value's slices can go to O_DIRECT as they are when each one starts on an
// alignment boundary and each one but the last is a multiple of alignment.
bool SlicesAreDirectAligned(const std::vector<Slice>& slices,
                            size_t alignment) {
    for (size_t i = 0; i < slices.size(); ++i) {
        if (reinterpret_cast<uintptr_t>(slices[i].ptr) % alignment != 0) {
            return false;
        }
        if (i + 1 < slices.size() && slices[i].size % alignment != 0) {
            return false;
        }
    }
    return true;
}

// Aligned direct writes need the file's direct I/O alignment to be at most
// alignment. A reported alignment of 0 means the file does not support
// direct I/O (ext4 still accepts F_SETFL O_DIRECT there and falls back to
// buffered writes). Builds or kernels that do not report the alignment are
// left to fcntl(F_SETFL, O_DIRECT) to accept or refuse.
bool DirectIOAlignmentFits(int fd, size_t alignment) {
#ifdef STATX_DIOALIGN
    struct statx stx{};
    if (statx(fd, "", AT_EMPTY_PATH, STATX_DIOALIGN, &stx) == 0 &&
        (stx.stx_mask & STATX_DIOALIGN) != 0) {
        return stx.stx_dio_offset_align != 0 &&
               stx.stx_dio_offset_align <= alignment &&
               stx.stx_dio_mem_align <= alignment;
    }
#endif
    return true;
}

// The bytes an aligned direct bucket copies, reused by the next bucket built
// on the same thread. It grows to the largest such bucket and is freed when
// the thread exits.
struct AlignedCopyBuffer {
    struct Free {
        void operator()(char* p) const { std::free(p); }
    };
    std::unique_ptr<char, Free> data;
    size_t capacity = 0;
};

}  // namespace

// Each object takes whole 4 KiB blocks: zeros and then the key, so that the
// value starts on a block boundary, then the value padded with zeros to a
// block boundary. The metadata offset is the key's, as in the packed layout,
// so readers find the value at offset + key_size either way. Aligned value
// slices go into iovs as they are. The per-thread copy buffer holds the key
// blocks, the last partial block of each value, and the values whose slices
// are not aligned.
tl::expected<std::shared_ptr<BucketMetadata>, ErrorCode>
BucketStorageBackend::BuildAlignedDirectBucket(
    int64_t bucket_id,
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    std::vector<iovec>& iovs, std::vector<StorageObjectMetadata>& metadatas) {
    constexpr size_t kBlock = kDirectIOAlignment;
    size_t scratch_size = 0;
    for (const auto& [key, slices] : batch_object) {
        if (slices.empty()) {
            LOG(ERROR) << "Failed to create bucket, object is empty";
            return tl::make_unexpected(ErrorCode::INVALID_KEY);
        }
        size_t value_size = 0;
        for (const auto& slice : slices) value_size += slice.size;
        scratch_size += align_up(key.size(), kBlock);
        if (!SlicesAreDirectAligned(slices, kBlock)) {
            scratch_size += align_up(value_size, kBlock);
        } else if (value_size % kBlock != 0) {
            scratch_size += kBlock;
        }
    }
    thread_local AlignedCopyBuffer copy_buffer;
    if (scratch_size > copy_buffer.capacity) {
        void* buf = nullptr;
        int ret = posix_memalign(&buf, kBlock, scratch_size);
        if (ret != 0) {
            LOG(ERROR) << "Failed to allocate " << scratch_size
                       << " bytes for an aligned direct bucket: "
                       << strerror(ret);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        copy_buffer.data.reset(static_cast<char*>(buf));
        copy_buffer.capacity = scratch_size;
    }
    last_aligned_copy_bytes_.store(scratch_size, std::memory_order_relaxed);

    char* next = copy_buffer.data.get();
    auto bucket = std::make_shared<BucketMetadata>();
    int64_t storage_offset = 0;
    for (const auto& [key, slices] : batch_object) {
        const size_t key_block = align_up(key.size(), kBlock);
        if (key_block > 0) {
            memset(next, 0, key_block - key.size());
            memcpy(next + key_block - key.size(), key.data(), key.size());
            iovs.emplace_back(iovec{next, key_block});
            next += key_block;
        }

        size_t value_size = 0;
        for (const auto& slice : slices) value_size += slice.size;
        const size_t value_block = align_up(value_size, kBlock);
        if (SlicesAreDirectAligned(slices, kBlock)) {
            for (size_t i = 0; i + 1 < slices.size(); ++i) {
                if (slices[i].size > 0) {
                    iovs.emplace_back(iovec{slices[i].ptr, slices[i].size});
                }
            }
            const Slice& last = slices.back();
            const size_t whole = last.size & ~(kBlock - 1);
            if (whole > 0) {
                iovs.emplace_back(iovec{last.ptr, whole});
            }
            if (whole < last.size) {
                const size_t tail = last.size - whole;
                memcpy(next, static_cast<const char*>(last.ptr) + whole, tail);
                memset(next + tail, 0, kBlock - tail);
                iovs.emplace_back(iovec{next, kBlock});
                next += kBlock;
            }
        } else if (value_block > 0) {
            size_t copied = 0;
            for (const auto& slice : slices) {
                if (slice.size > 0) {
                    memcpy(next + copied, slice.ptr, slice.size);
                    copied += slice.size;
                }
            }
            memset(next + copied, 0, value_block - copied);
            iovs.emplace_back(iovec{next, value_block});
            next += value_block;
        }

        const int64_t key_size = static_cast<int64_t>(key.size());
        const int64_t key_offset =
            storage_offset + static_cast<int64_t>(key_block) - key_size;
        const int64_t object_total_size = static_cast<int64_t>(value_size);
        bucket->data_size += object_total_size + key_size;
        bucket->metadatas.emplace_back(
            BucketObjectMetadata{key_offset, key_size, object_total_size});
        metadatas.emplace_back(StorageObjectMetadata{
            bucket_id, key_offset, key_size, object_total_size, ""});
        bucket->keys.push_back(key);
        storage_offset += static_cast<int64_t>(key_block + value_block);
    }
    return bucket;
}

tl::expected<void, ErrorCode> BucketStorageBackend::WriteBucket(
    int64_t bucket_id, std::shared_ptr<BucketMetadata> bucket_metadata,
    std::vector<iovec>& iovs, int disk_index,
    const std::string& serialized_meta, const StreamWriter* writer) {
    namespace fs = std::filesystem;
    auto bucket_data_path_res = GetBucketDataPath(bucket_id, disk_index);
    if (!bucket_data_path_res) {
        LOG(ERROR) << "Failed to get bucket data path, bucket_id=" << bucket_id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto bucket_data_path = bucket_data_path_res.value();
    const bool direct_write =
        bucket_backend_config_.aligned_direct_write && !writer;
    auto open_file_result =
        OpenFile(bucket_data_path, FileMode::Write, direct_write);
    if (!open_file_result) {
        LOG(ERROR) << "Failed to open file for bucket writing: "
                   << bucket_data_path;
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    auto file = std::move(open_file_result.value());

    if (writer) {
        auto result = WriteStreamFile(
            *file, iovs, 0, *writer,
            [this](int err, const char* op) { NotifyDiskError(err, op); });
        if (!result) {
            CleanupOrphanedBucket(bucket_id, disk_index);
            return tl::make_unexpected(result.error());
        }
    }
    // The UringFile branch below packs data_size bytes; it must not see the
    // padded iovecs of an aligned direct bucket.
    else if (direct_write) {
        // One pwritev takes at most IOV_MAX iovecs.
        off_t offset = 0;
        for (size_t i = 0; i < iovs.size(); i += IOV_MAX) {
            const int count =
                static_cast<int>(std::min<size_t>(IOV_MAX, iovs.size() - i));
            auto write_result =
                file->vector_write(iovs.data() + i, count, offset);
            if (!write_result) {
                const int write_errno = errno;
                LOG(ERROR) << "vector_write failed for: " << bucket_id
                           << ", error: " << write_result.error() << " ("
                           << strerror(write_errno) << ")";
                return tl::make_unexpected(write_result.error());
            }
            offset += static_cast<off_t>(write_result.value());
        }
    }
#ifdef USE_URING
    // Try to use write_aligned for O_DIRECT I/O if file is UringFile
    else if (UringFile* uring_file = dynamic_cast<UringFile*>(file.get())) {
        size_t total_size = static_cast<size_t>(bucket_metadata->data_size);
        size_t aligned_size = align_up(total_size, kDirectIOAlignment);

        // One buffer per writing thread: reuse faulted pages across buckets,
        // and avoid sharing scratch memory between concurrent writers.
        struct WriteBuffer {
            std::unique_ptr<void, void (*)(void*)> data{nullptr, free};
            size_t capacity = 0;
        };
        thread_local WriteBuffer scratch;
        if (scratch.capacity < aligned_size) {
            void* buf = nullptr;
            const int ret =
                posix_memalign(&buf, kDirectIOAlignment, aligned_size);
            if (ret != 0) {
                LOG(ERROR) << "Cannot allocate bucket write buffer: "
                           << strerror(ret);
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            scratch.data.reset(buf);
            scratch.capacity = aligned_size;
        }
        void* write_buffer = scratch.data.get();

        // Copy disjoint byte ranges without changing the persisted layout.
        // Parallel packing is opt-in; small buckets stay on the caller thread.
        const unsigned copy_threads =
            total_size < 16 * 1024 * 1024
                ? 1
                : static_cast<unsigned>(std::clamp(
                      Environ::ReadOr(BucketBackendEnvironmentVariables::
                                          MOONCAKE_OFFLOAD_BUCKET_COPY_THREADS,
                                      1),
                      1, 8));
        const size_t range_size = align_up(
            (total_size + copy_threads - 1) / copy_threads, kDirectIOAlignment);
        const auto copy_range = [&](unsigned worker) {
            const size_t begin = worker * range_size;
            const size_t end = std::min(total_size, begin + range_size);
            size_t offset = 0;
            for (const auto& iov : iovs) {
                const size_t first = std::max(begin, offset);
                const size_t last = std::min(end, offset + iov.iov_len);
                if (first < last) {
                    memcpy(
                        static_cast<char*>(write_buffer) + first,
                        static_cast<const char*>(iov.iov_base) + first - offset,
                        last - first);
                }
                offset += iov.iov_len;
                if (offset >= end) break;
            }
        };
        std::vector<std::future<void>> copies;
        try {
            copies.reserve(copy_threads - 1);
            for (unsigned worker = 1; worker < copy_threads; ++worker) {
                copies.emplace_back(
                    std::async(std::launch::async, copy_range, worker));
            }
            copy_range(0);
            for (auto& copy : copies) copy.get();
        } catch (const std::exception& error) {
            // If thread creation fails, first finish every in-flight copy,
            // then fill the entire buffer synchronously before submitting I/O.
            for (auto& copy : copies)
                if (copy.valid()) copy.wait();
            LOG(WARNING) << "Parallel bucket packing unavailable: "
                         << error.what();
            char* dest = static_cast<char*>(write_buffer);
            for (const auto& iov : iovs) {
                memcpy(dest, iov.iov_base, iov.iov_len);
                dest += iov.iov_len;
            }
        }
        char* dst = static_cast<char*>(write_buffer) + total_size;

        // Zero-pad the remaining bytes
        if (aligned_size > total_size) {
            memset(dst, 0, aligned_size - total_size);
        }

        // Write using write_aligned
        auto write_result =
            uring_file->write_aligned(write_buffer, aligned_size, 0);
        if (!write_result) {
            NotifyDiskError(uring_file->sys_errno(), "write");
            LOG(ERROR) << "write_aligned failed for: " << bucket_id
                       << ", error: " << write_result.error()
                       << ErrnoSuffix(uring_file->sys_errno());
            return tl::make_unexpected(write_result.error());
        }
        if (write_result.value() != aligned_size) {
            LOG(ERROR) << "Write size mismatch for: " << bucket_data_path
                       << ", expected: " << aligned_size
                       << ", got: " << write_result.value();
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
    }
#endif
    else {
        // Fallback to vector_write for non-UringFile
        auto write_result = file->vector_write(iovs.data(), iovs.size(), 0);
        if (!write_result) {
            NotifyDiskError(file->sys_errno(), "pwritev");
            LOG(ERROR) << "vector_write failed for: " << bucket_id
                       << ", error: " << write_result.error()
                       << ErrnoSuffix(file->sys_errno());
            return tl::make_unexpected(write_result.error());
        }
        if (static_cast<int64_t>(write_result.value()) !=
            bucket_metadata->data_size) {
            LOG(ERROR) << "Write size mismatch for: " << bucket_data_path
                       << ", expected: " << bucket_metadata->data_size
                       << ", got: " << write_result.value();
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
    }

    // Flush bucket data to stable storage before writing metadata.
    // This prevents a crash from leaving valid metadata pointing at
    // incomplete data (write-ordering durability guarantee).
    // StorageFile declares a virtual datasync() overridden by both PosixFile
    // (fdatasync) and UringFile, so a single call covers both write paths and
    // the branches above only keep their own write logic.
    auto sync_result = file->datasync();
    // Test-only: override sync result to exercise the same !sync_result
    // cleanup path as a real fdatasync() failure.
    if (test_datasync_failure_.load(std::memory_order_relaxed)) {
        sync_result = tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    if (!sync_result) {
        NotifyDiskError(file->sys_errno(), "fdatasync");
        LOG(ERROR) << "datasync failed for bucket: " << bucket_id;
        CleanupOrphanedBucket(bucket_id, disk_index);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    // Invalidate cache for this file since content changed
    {
        MutexLocker cache_locker(&file_cache_mutex_);
        file_cache_.erase(bucket_data_path);
    }

    auto store_bucket_metadata_result =
        StoreBucketMetadata(bucket_id, disk_index, serialized_meta);
    if (!store_bucket_metadata_result) {
        LOG(ERROR) << "Failed to store bucket metadata, error: "
                   << store_bucket_metadata_result.error();

        // Clean up the bucket file to prevent orphans
        std::error_code ec;
        if (fs::remove(bucket_data_path, ec)) {
            LOG(WARNING) << "Cleaned up orphaned bucket file after metadata "
                            "write failure: "
                         << bucket_data_path;
        } else if (ec) {
            LOG(ERROR) << "Failed to clean up bucket file after metadata write "
                          "failure: "
                       << bucket_data_path << ", error: " << ec.message();
        }

        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

void BucketStorageBackend::CleanupOrphanedBucket(int64_t bucket_id,
                                                 int disk_index) {
    namespace fs = std::filesystem;
    std::error_code ec;

    auto data_path_res = GetBucketDataPath(bucket_id, disk_index);
    if (data_path_res) {
        // Evict the cached file handle before deleting the file, matching
        // the pattern in FinalizeEviction. Without this, a subsequent open
        // on the same path (e.g. after bucket_id reuse) may return a stale
        // handle pointing to the now-deleted file.
        {
            MutexLocker cache_locker(&file_cache_mutex_);
            file_cache_.erase(data_path_res.value());
        }
        if (fs::remove(data_path_res.value(), ec)) {
            LOG(INFO) << "Cleaned up orphaned bucket data file: "
                      << data_path_res.value();
        } else if (ec && ec != std::errc::no_such_file_or_directory) {
            LOG(WARNING) << "Failed to cleanup bucket data file: "
                         << data_path_res.value()
                         << ", error: " << ec.message();
        }
    }

    auto meta_path_res = GetBucketMetadataPath(bucket_id, disk_index);
    if (meta_path_res) {
        ec.clear();
        if (fs::remove(meta_path_res.value(), ec)) {
            LOG(INFO) << "Cleaned up orphaned bucket metadata file: "
                      << meta_path_res.value();
        } else if (ec && ec != std::errc::no_such_file_or_directory) {
            LOG(WARNING) << "Failed to cleanup bucket metadata file: "
                         << meta_path_res.value()
                         << ", error: " << ec.message();
        }
    }
}

void BucketStorageBackend::RollbackCommittedBucket(
    int64_t bucket_id, const std::vector<std::string>& keys, int disk_index) {
    std::shared_ptr<BucketMetadata> bucket_meta;

    // Phase 1: Remove from metadata maps under exclusive lock.
    // This prevents new readers from finding the keys.
    {
        SharedMutexLocker lock(&mutex_);

        auto bucket_it = buckets_.find(bucket_id);
        if (bucket_it == buckets_.end()) {
            LOG(WARNING) << "RollbackCommittedBucket: bucket " << bucket_id
                         << " not found in buckets_ — already removed?";
            // Still clean up disk files in case they are orphaned
            CleanupOrphanedBucket(bucket_id, disk_index);
            return;
        }

        // Save a reference for inflight-read waiting
        bucket_meta = bucket_it->second;
        auto& disk = disks_[bucket_meta->disk_index];

        // Remove all keys from object_bucket_map_
        for (const auto& key : keys) {
            object_bucket_map_.erase_if(key, [&](const auto& metadata) {
                if (metadata.bucket_id != bucket_id) return false;
                disk.total_size -= metadata.data_size + metadata.key_size;
                return true;
            });
        }

        // Remove bucket metadata
        disk.total_size -= bucket_meta->meta_size;
        disk.fifo_index.erase(bucket_id);
        disk.lru_index.erase(
            {bucket_meta->last_access_ns_.load(std::memory_order_relaxed),
             bucket_id});
        buckets_.erase(bucket_it);
    }

    // Phase 2: Wait for inflight reads to drain.
    // Readers that found the key before we removed it from the map
    // hold a BucketReadGuard that keeps inflight_reads_ > 0.
    // In practice this should never block: the bucket was committed and
    // rolled back within microseconds — no reader had time to acquire a
    // guard. But guard against the edge case anyway.
    //
    // Uses the same spin-then-sleep pattern as DeleteBucket and
    // FinalizeEviction.
    {
        constexpr int kMaxSpinIterations = 1000;
        constexpr auto kSleepDuration = std::chrono::microseconds(100);
        constexpr auto kMaxWaitTime = std::chrono::seconds(10);
        int spin_count = 0;
        auto wait_start = std::chrono::steady_clock::now();
        while (bucket_meta->inflight_reads_.load(std::memory_order_acquire) >
               0) {
            if (++spin_count > kMaxSpinIterations) {
                std::this_thread::sleep_for(kSleepDuration);
                spin_count = 0;
                if (std::chrono::steady_clock::now() - wait_start >
                    kMaxWaitTime) {
                    LOG(ERROR)
                        << "RollbackCommittedBucket: timed out waiting "
                        << "for inflight reads on bucket " << bucket_id
                        << " (inflight="
                        << bucket_meta->inflight_reads_.load(
                               std::memory_order_relaxed)
                        << "). Leaving orphaned files on disk; they will "
                        << "be cleaned up by Init() on next restart.";
                    // Return WITHOUT deleting files. A reader is still
                    // holding a guard, so deleting the files could cause
                    // I/O errors on the read path. This matches
                    // DeleteBucket's behavior (returns INTERNAL_ERROR
                    // instead of deleting). The orphan will be recovered
                    // by Init()'s orphan scan.
                    return;
                }
            } else {
                PAUSE();
            }
        }
    }

    // Phase 3: Delete on-disk files now that no readers remain.
    CleanupOrphanedBucket(bucket_id, disk_index);

    LOG(INFO) << "RollbackCommittedBucket: rolled back bucket " << bucket_id
              << " with " << keys.size() << " keys";
}

std::map<int64_t, std::shared_ptr<BucketMetadata>>::iterator
BucketStorageBackend::SelectEvictionCandidate(int disk_index) {
    // Must be called with mutex_ held (exclusive).
    //
    // Only picks the candidate; the caller removes it from fifo_index and
    // lru_index once it has decided to evict it.
    auto& disk = disks_[disk_index];
    switch (bucket_backend_config_.eviction_policy) {
        case BucketEvictionPolicy::FIFO: {
            // fifo_index holds this disk's bucket ids, and bucket ids increase
            // monotonically, so the front is the oldest bucket on this disk.
            // buckets_.begin() cannot be used any more: it may well point at a
            // bucket on a different disk.
            // Pop-and-retry rather than a single lookup: a stale id would
            // otherwise make this return buckets_.end() forever, which the
            // caller reads as "nothing to evict" and turns into a permanent
            // write rejection for this disk. LRU below self-heals the same way.
            auto pos = disk.fifo_index.begin();
            while (pos != disk.fifo_index.end()) {
                auto bucket_it = buckets_.find(*pos);
                if (bucket_it == buckets_.end()) {
                    pos = disk.fifo_index.erase(pos);
                    continue;
                }
                // A bucket is not evictable while its offload notification is
                // pending, or while a scan batch has copied it but not yet
                // registered its keys with the master (scan_pins_).
                if (bucket_it->second->offload_notification_pending_) {
                    ++pos;
                    continue;
                }
                if (bucket_it->second->scan_pins_.load(
                        std::memory_order_relaxed) > 0) {
                    VLOG(1) << "SelectEvictionCandidate: skipping scan-pinned "
                            << "bucket_id=" << bucket_it->first;
                    ++pos;
                    continue;
                }
                return bucket_it;
            }
            return buckets_.end();
        }

        case BucketEvictionPolicy::LRU: {
            // Use lru_index (a std::set ordered by {last_access_ns_,
            // bucket_id}) for O(log N) candidate selection.
            //
            // The index may be stale: BatchLoad updates last_access_ns_
            // atomically under a shared lock without touching lru_index.
            // We repair lazily here (called under exclusive lock):
            //   - If the top entry's timestamp matches the actual
            //     last_access_ns_, it is the true LRU candidate.
            //   - If stale, re-insert with the correct timestamp and retry.
            //   - If the bucket no longer exists, discard the entry.
            //   - If the bucket is scan-pinned, skip it without repairing;
            //     it stays in the index and becomes a candidate again once
            //     the scan batch's registration finishes.
            auto& lru_index = disk.lru_index;
            auto it = lru_index.begin();
            while (it != lru_index.end()) {
                auto [ts, id] = *it;
                auto bucket_it = buckets_.find(id);
                if (bucket_it == buckets_.end()) {
                    it = lru_index.erase(it);
                    continue;
                }
                if (bucket_it->second->offload_notification_pending_) {
                    ++it;
                    continue;
                }
                if (bucket_it->second->scan_pins_.load(
                        std::memory_order_relaxed) > 0) {
                    VLOG(1) << "SelectEvictionCandidate: skipping scan-pinned "
                            << "bucket_id=" << id;
                    ++it;
                    continue;
                }
                int64_t actual_ts = bucket_it->second->last_access_ns_.load(
                    std::memory_order_relaxed);
                if (actual_ts == ts) {
                    return bucket_it;
                }
                // Stale: repair and restart from the front to find the true
                // minimum (the corrected entry may sort before this position).
                it = lru_index.erase(it);
                lru_index.emplace(actual_ts, id);
                it = lru_index.begin();
            }
            return buckets_.end();
        }

        default:
            return buckets_.end();
    }
}

tl::expected<int, ErrorCode> BucketStorageBackend::SelectDiskForWrite(
    int64_t required_size) {
    // Must be called with mutex_ held (exclusive).
    const int disk_count = static_cast<int>(disks_.size());
    if (disk_count == 0) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_DISK);
    }

    const bool eviction_enabled =
        bucket_backend_config_.eviction_policy != BucketEvictionPolicy::NONE;

    for (int step = 0; step < disk_count; ++step) {
        const int index = (rr_cursor_ + step) % disk_count;
        const auto& disk = disks_[index];
        // A disk whose whole quota cannot hold the bucket never qualifies, no
        // matter how much eviction would free.
        if (disk.max_total_size > 0 && disk.max_total_size < required_size) {
            continue;
        }
        // Without eviction nothing is ever reclaimed, so the disk must already
        // have the room. With eviction, PrepareEviction makes room afterwards,
        // so a large enough quota is sufficient.
        if (!eviction_enabled && disk.max_total_size > 0 &&
            disk.max_total_size - disk.total_size - disk.pending_write_size <
                required_size) {
            continue;
        }
        rr_cursor_ = (index + 1) % disk_count;
        return index;
    }
    return tl::make_unexpected(ErrorCode::NO_AVAILABLE_DISK);
}

int64_t BucketStorageBackend::ActualDiskBytesUsedLocked(int disk_index) const {
    namespace fs = std::filesystem;
    auto& disk = disks_[disk_index];
    const std::string& disk_path = disk_paths_[disk_index];
    auto now = std::chrono::steady_clock::now();
    if (disk.cached_disk_bytes >= 0 &&
        now - disk.cached_disk_bytes_at <
            std::chrono::milliseconds(
                bucket_backend_config_.disk_scan_cache_ms)) {
        return disk.cached_disk_bytes;
    }
    int64_t total = 0;
    std::error_code ec;
    // Physical usage includes the whole subtree (du/kubelet accounting), even
    // though recovery and eviction only manage buckets in this directory.
    fs::recursive_directory_iterator it(disk_path, ec), end;
    if (ec) {
        // Cannot even open the disk root. This is a hard safety cap, so fail
        // CLOSED: report the cap as reached so eviction/rejection engages
        // instead of letting the disk overflow, and do NOT cache the result
        // (next call re-scans once the directory is readable again).
        LOG(WARNING) << "[Bucket] physcap disk scan could not open "
                     << disk_path << ": " << ec.message() << ", failing closed";
        return bucket_backend_config_.max_physical_bytes;
    }
    for (; it != end; it.increment(ec)) {
        if (ec) {
            // Iteration errored partway. Returning the partial total would
            // under-count and silently open the cap; fail closed and skip
            // caching so the next call re-scans.
            LOG(WARNING) << "[Bucket] physcap disk scan error under "
                         << disk_path << ": " << ec.message()
                         << ", failing closed";
            return bucket_backend_config_.max_physical_bytes;
        }
        struct stat st;
        // st_blocks counts 512-byte blocks actually allocated on disk — the
        // same basis as du / kubelet's emptyDir accounting (handles block
        // rounding; ignores apparent size). A per-entry stat failure (e.g. a
        // file concurrently deleted during eviction) is skipped best-effort:
        // that only under-counts by ~one file and avoids spurious fail-closed.
        if (::stat(it->path().c_str(), &st) == 0) {
            total += static_cast<int64_t>(st.st_blocks) * 512;
        }
    }
    disk.cached_disk_bytes = total;
    disk.cached_disk_bytes_at = now;
    return total;
}

tl::expected<BucketStorageBackend::PendingEviction, ErrorCode>
BucketStorageBackend::PrepareEviction(
    int64_t required_size, const std::vector<std::string>& write_keys,
    int disk_hint) {
    PendingEviction result;
    SharedMutexLocker lock(&mutex_);

    // Pick the disk first: the quota, the drain target and the free-space
    // check that follow are all properties of one specific disk. Doing it
    // under the same lock that reserves the write means a concurrent writer
    // cannot pick the same disk based on free space this call is about to
    // consume.
    int disk_index = disk_hint;
    if (disk_index >= static_cast<int>(disks_.size())) {
        LOG(ERROR) << "PrepareEviction called with out-of-range disk hint "
                   << disk_hint;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (disk_index < 0) {
        auto disk_result = SelectDiskForWrite(required_size);
        if (!disk_result) {
            LOG(ERROR) << "No disk can hold an incoming bucket of "
                       << required_size << " bytes";
            return tl::make_unexpected(disk_result.error());
        }
        disk_index = disk_result.value();
    }
    result.disk_index = disk_index;
    auto& disk = disks_[disk_index];

    if (!write_keys.empty()) {
        for (const auto& key : write_keys) {
            if (object_bucket_map_.find(key) != nullptr ||
                pending_write_keys_.find(key) != pending_write_keys_.end()) {
                // Already persisted, or being persisted by a concurrent
                // offload: re-offloading is an idempotent no-op (Put
                // semantics), skip it instead of failing the whole batch.
                result.skipped_keys.push_back(key);
                continue;
            }
            if (pending_eviction_keys_.find(key) !=
                pending_eviction_keys_.end()) {
                // About to be evicted: the old copy is on its way out, so a
                // skip could lose the only replica. Fail loudly here.
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            result.write_keys.push_back(key);
        }
        if (!result.write_keys.empty()) {
            result.write_size = required_size;
            disk.pending_write_size += required_size;
            pending_write_keys_.insert(result.write_keys.begin(),
                                       result.write_keys.end());
        }
    }

    if (bucket_backend_config_.eviction_policy == BucketEvictionPolicy::NONE) {
        return result;
    }

    // Check actual disk space once before the loop. PrepareEviction only
    // removes metadata -- files are deleted later in FinalizeEviction -- so
    // re-checking disk space inside the loop would yield the same result
    // every iteration and is unnecessary.
    //
    // When disk is full, we calculate the space deficit and accumulate
    // the estimated freed space (data_size + meta_size) per evicted
    // bucket. Due to block alignment, actual disk usage >= data_size +
    // meta_size, so this is a safe lower bound -- we will not under-evict.
    bool initial_disk_full = false;
    uint64_t deficit = 0;
    {
        namespace fs = std::filesystem;
        std::error_code ec;
        auto space_info = fs::space(disk_paths_[disk_index], ec);
        if (!ec) {
            uint64_t actual_available = space_info.available;
            constexpr uint64_t kMinFreeSpace = 256 * kMB;
            // Watermark eviction passes a synthetic required_size to drive
            // quota-based cleanup. It is not a real incoming write, so it
            // should not be counted as physical disk free-space demand.
            uint64_t req_sz = (!result.write_keys.empty() && required_size > 0)
                                  ? static_cast<uint64_t>(required_size)
                                  : 0;
            initial_disk_full = actual_available < req_sz + kMinFreeSpace;
            if (initial_disk_full) {
                deficit = req_sz + kMinFreeSpace - actual_available;
                LOG(WARNING) << "[Evict] Actual disk space too low: available="
                             << actual_available << ", required=" << req_sz
                             << ", deficit=" << deficit
                             << ". Will evict buckets to free space.";
            }
        } else {
            LOG(WARNING) << "[Evict] Failed to get disk space info for "
                         << disk_paths_[disk_index] << ": " << ec.message();
        }
    }

    size_t evict_count = 0;
    constexpr size_t kMaxEvictionBuckets = 1000;
    uint64_t accumulated_freed_space = 0;
    const int64_t synthetic_required_size =
        write_keys.empty() ? required_size : 0;
    // On-disk footprint of the incoming write (~required_size); 0 for
    // watermark-driven eviction, which has no incoming write. Added to the
    // physical check below so we free enough room for THIS write, not merely
    // enough to bring current usage back under the cap.
    const int64_t incoming_physical_size =
        write_keys.empty() ? 0 : required_size;

    // Ground-truth physical usage of the offload directory (cached),
    // snapshotted once. As buckets are selected for eviction their files get
    // deleted in the later FinalizeEviction, so (physical_used_start -
    // accumulated_freed_space) projects the physical bytes that will remain
    // after this round.
    const int64_t physical_used_start =
        bucket_backend_config_.max_physical_bytes > 0
            ? ActualDiskBytesUsedLocked(disk_index)
            : 0;
    // True when the projected physical usage after this round — real disk usage
    // minus what we free here, plus the incoming write — would still exceed the
    // physical cap. Shared by the in-loop "keep evicting" test and the
    // post-loop "reject the write" test.
    const auto phys_over_cap = [&](uint64_t freed) {
        return bucket_backend_config_.max_physical_bytes > 0 &&
               physical_used_start + incoming_physical_size -
                       static_cast<int64_t>(freed) >
                   bucket_backend_config_.max_physical_bytes;
    };

    const int64_t quota_limit = disk.max_total_size;

    while (!buckets_.empty() && evict_count < kMaxEvictionBuckets) {
        bool quota_exceeded = disk.total_size + disk.pending_eviction_size +
                                  disk.pending_write_size +
                                  synthetic_required_size >
                              quota_limit;

        bool disk_still_full =
            initial_disk_full && (accumulated_freed_space < deficit);

        // Physical hard cap on real on-disk usage (not total_size_, which
        // under-counts lingering bucket files, and not fs::space(), which is
        // blind to cgroup/emptyDir quotas).
        bool phys_exceeded = phys_over_cap(accumulated_freed_space);

        if (!quota_exceeded && !disk_still_full && !phys_exceeded) break;

        if (evict_count == 0) {
            LOG(INFO) << "[Evict] triggered on " << disk_paths_[disk_index]
                      << ": total=" << disk.total_size << "/" << quota_limit
                      << " physical=" << physical_used_start << "/"
                      << bucket_backend_config_.max_physical_bytes
                      << " required=" << required_size
                      << " disk_full=" << initial_disk_full;
        }

        auto evict_it = SelectEvictionCandidate(disk_index);
        if (evict_it == buckets_.end()) break;

        int64_t evict_id = evict_it->first;
        std::shared_ptr<BucketMetadata> evict_meta =
            std::move(evict_it->second);
        buckets_.erase(evict_it);
        disk.fifo_index.erase(evict_id);
        disk.lru_index.erase(
            {evict_meta->last_access_ns_.load(std::memory_order_relaxed),
             evict_id});

        int64_t evicted_size = evict_meta->meta_size;
        // Remove all keys belonging to this bucket from the object map, and
        // report ONLY those to the master: a key skipped as a duplicate at
        // commit time keeps pointing at its authoritative bucket, so
        // reporting it here would make the master drop a live replica.
        for (const auto& key : evict_meta->keys) {
            StorageObjectMetadata evicted_object;
            if (object_bucket_map_.erase_if(key, [&](const auto& metadata) {
                    if (metadata.bucket_id != evict_id) return false;
                    const int64_t object_size =
                        metadata.data_size + metadata.key_size;
                    disk.total_size -= object_size;
                    evicted_size += object_size;
                    evicted_object = metadata;
                    return true;
                })) {
                // Still readable until the master has answered.
                evicting_objects_.insert_or_assign(
                    key, EvictingObject{std::move(evicted_object), evict_meta});
                pending_eviction_keys_.insert(key);
                result.keys.push_back(key);
            }
        }
        disk.total_size -= evict_meta->meta_size;
        result.evicted_size += evicted_size;

        accumulated_freed_space +=
            static_cast<uint64_t>(evict_meta->data_size) +
            static_cast<uint64_t>(evict_meta->meta_size);
        result.buckets.emplace_back(evict_id, std::move(evict_meta));
        evict_count++;
    }

    const bool quota_exceeded = disk.total_size + disk.pending_eviction_size +
                                    disk.pending_write_size +
                                    synthetic_required_size >
                                quota_limit;
    // Physical cap still exceeded after evicting up to kMaxEvictionBuckets:
    // reject the write (FILE_WRITE_FAIL, handled as an offload miss upstream)
    // rather than overrun the disk quota and get OOM-evicted.
    const bool phys_exceeded = phys_over_cap(accumulated_freed_space);
    disk.pending_eviction_size += result.evicted_size;
    if (!result.write_keys.empty() && (quota_exceeded || phys_exceeded)) {
        RestorePreparedEvictionLocked(std::move(result));
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    if (!result.buckets.empty()) {
        LOG(INFO) << "[Evict] prepared on " << disk_paths_[disk_index]
                  << ": buckets=" << result.buckets.size()
                  << " keys=" << result.keys.size()
                  << " total_after=" << disk.total_size;
    }

    return result;
}

void BucketStorageBackend::RestorePreparedEviction(PendingEviction&& pending) {
    SharedMutexLocker lock(&mutex_);
    RestorePreparedEvictionLocked(std::move(pending));
}

void BucketStorageBackend::RestorePreparedEvictionLocked(
    PendingEviction&& pending) {
    ReleasePreparedWriteLocked(pending);

    if (pending.evicted_size == 0 && pending.buckets.empty()) {
        return;
    }
    // Back in object_bucket_map_ and buckets_ below. Before the loop, which
    // moves the buckets out of `pending`.
    DropEvictingLocked(pending);
    auto& disk = disks_[pending.disk_index];
    CHECK_GE(disk.pending_eviction_size, pending.evicted_size);
    disk.pending_eviction_size -= pending.evicted_size;
    for (const auto& key : pending.keys) {
        pending_eviction_keys_.erase(key);
    }
    const std::unordered_set<std::string> restore_keys(pending.keys.begin(),
                                                       pending.keys.end());
    for (auto& [bucket_id, bucket_meta] : pending.buckets) {
        if (!bucket_meta || buckets_.find(bucket_id) != buckets_.end()) {
            continue;
        }

        for (size_t i = 0; i < bucket_meta->keys.size(); ++i) {
            const auto& key = bucket_meta->keys[i];
            if (restore_keys.find(key) == restore_keys.end()) {
                // matched-only mirror of the prepare phase: skipped duplicates
                // stay pointed at their authoritative bucket, never re-pointed
                continue;
            }
            const auto& object_meta = bucket_meta->metadatas[i];
            object_bucket_map_.insert_or_assign(
                key, StorageObjectMetadata{bucket_id, object_meta.offset,
                                           object_meta.key_size,
                                           object_meta.data_size, ""});
            disk.total_size += object_meta.data_size + object_meta.key_size;
        }
        disk.total_size += bucket_meta->meta_size;
        // Both indexes must be restored. Forgetting fifo_index would leave the
        // bucket invisible to FIFO eviction for the rest of the process's life,
        // permanently holding quota that can never be reclaimed.
        disk.fifo_index.insert(bucket_id);
        disk.lru_index.emplace(
            bucket_meta->last_access_ns_.load(std::memory_order_relaxed),
            bucket_id);
        buckets_.emplace(bucket_id, std::move(bucket_meta));
    }
}

void BucketStorageBackend::CommitPreparedEviction(
    const PendingEviction& pending) {
    if (pending.evicted_size == 0 && pending.buckets.empty()) {
        return;
    }

    SharedMutexLocker lock(&mutex_);
    // The master has dropped these replicas, so no new reader comes for them.
    // Readers already in flight hold a BucketReadGuard, which FinalizeEviction
    // waits for before it deletes the files.
    DropEvictingLocked(pending);
    auto& disk = disks_[pending.disk_index];
    CHECK_GE(disk.pending_eviction_size, pending.evicted_size);
    disk.pending_eviction_size -= pending.evicted_size;
    for (const auto& key : pending.keys) {
        pending_eviction_keys_.erase(key);
    }
}

void BucketStorageBackend::DropEvictingLocked(const PendingEviction& pending) {
    for (const auto& [bucket_id, bucket_meta] : pending.buckets) {
        if (!bucket_meta) continue;
        // Only the entries this eviction added: if a key was offloaded again
        // meanwhile, a later eviction may have replaced its entry.
        for (const auto& key : bucket_meta->keys) {
            auto it = evicting_objects_.find(key);
            if (it != evicting_objects_.end() &&
                it->second.metadata.bucket_id == bucket_id) {
                evicting_objects_.erase(it);
            }
        }
    }
}

void BucketStorageBackend::ReleasePreparedWrite(
    const PendingEviction& pending) {
    if (pending.write_size == 0) {
        return;
    }

    SharedMutexLocker lock(&mutex_);
    ReleasePreparedWriteLocked(pending);
}

void BucketStorageBackend::ReleasePreparedWriteLocked(
    const PendingEviction& pending) {
    if (pending.write_size == 0) {
        return;
    }
    auto& disk = disks_[pending.disk_index];
    CHECK_GE(disk.pending_write_size, pending.write_size);
    disk.pending_write_size -= pending.write_size;
    for (const auto& key : pending.write_keys) {
        pending_write_keys_.erase(key);
    }
}

tl::expected<void, ErrorCode> BucketStorageBackend::FinalizeEviction(
    const PendingEviction& pending) {
    namespace fs = std::filesystem;

    constexpr int kMaxSpinIterations = 1000;
    constexpr auto kSleepDuration = std::chrono::microseconds(100);
    constexpr auto kMaxWaitTime = std::chrono::seconds(10);
    size_t cleanup_failed_count = 0;

    for (const auto& [bucket_id, bucket_meta] : pending.buckets) {
        bool bucket_cleanup_failed = false;

        // The master has already committed the replica removal. Attempt to
        // remove persisted metadata before waiting for readers. When this
        // succeeds, a later timeout or data-file deletion failure leaves an
        // orphan data file instead of a bucket that Init() could recover.
        std::error_code ec;
        // The bucket carries the disk it was written to; pending.disk_index
        // agrees, but reading it from the bucket keeps this loop correct even
        // if a future caller batches buckets from several disks.
        const int bucket_disk = bucket_meta->disk_index;
        auto meta_path = GetBucketMetadataPath(bucket_id, bucket_disk);
        if (meta_path) {
            fs::remove(meta_path.value(), ec);
            if (ec && ec != std::errc::no_such_file_or_directory) {
                LOG(ERROR)
                    << "FinalizeEviction: failed to remove metadata file: "
                    << meta_path.value() << ", error: " << ec.message();
                bucket_cleanup_failed = true;
            }
        }

        // Wait for in-flight reads that started before the bucket left the
        // read path: PrepareEviction took it out of buckets_, and
        // CommitPreparedEviction dropped its keys from evicting_objects_.
        // Spin briefly, then sleep, as DeleteBucket does: a reader that got
        // in just before the commit may still be reading.
        bool timed_out = false;
        int spin_count = 0;
        auto wait_start = std::chrono::steady_clock::now();
        while (bucket_meta->inflight_reads_.load(std::memory_order_acquire) >
               0) {
            if (++spin_count > kMaxSpinIterations) {
                std::this_thread::sleep_for(kSleepDuration);
                spin_count = 0;
                if (std::chrono::steady_clock::now() - wait_start >
                    kMaxWaitTime) {
                    LOG(ERROR)
                        << "FinalizeEviction: timed out waiting for in-flight "
                           "reads, bucket_id="
                        << bucket_id << ", inflight_reads="
                        << bucket_meta->inflight_reads_.load(
                               std::memory_order_relaxed);
                    timed_out = true;
                    break;
                }
            } else {
                PAUSE();
            }
        }
        if (timed_out) {
            cleanup_failed_count++;
            continue;
        }

        ec.clear();
        auto data_path = GetBucketDataPath(bucket_id, bucket_disk);
        if (data_path) {
            // Evict the cached file handle before deleting the file to prevent
            // stale handles from accumulating in the cache.
            {
                MutexLocker cache_locker(&file_cache_mutex_);
                file_cache_.erase(data_path.value());
            }
            fs::remove(data_path.value(), ec);
            if (ec && ec != std::errc::no_such_file_or_directory) {
                // File remains on disk as an orphan; disk space is not freed.
                // WriteBucket may then fail with ENOSPC. Orphan will be cleaned
                // up on service restart.
                LOG(ERROR) << "FinalizeEviction: failed to remove data file: "
                           << data_path.value() << ", error: " << ec.message();
                bucket_cleanup_failed = true;
            }
        }
        if (bucket_cleanup_failed) {
            cleanup_failed_count++;
        }
        VLOG(1) << "Evicted bucket with id: " << bucket_id
                << ", policy: " << bucket_backend_config_.eviction_policy;
    }
    if (!pending.buckets.empty()) {
        LOG(INFO) << "[Evict] finalized: attempted=" << pending.buckets.size()
                  << " cleanup_failed=" << cleanup_failed_count;
        // Files were just deleted; force the next physical-usage query to
        // rescan rather than return the now-stale (higher) cached value.
        {
            SharedMutexLocker lock(&mutex_);
            for (const auto& [bucket_id, bucket_meta] : pending.buckets) {
                disks_[bucket_meta->disk_index].cached_disk_bytes = -1;
            }
        }
    }
    if (cleanup_failed_count != 0) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

tl::expected<std::vector<std::string>, ErrorCode>
BucketStorageBackend::EvictAboveDiskWatermark(
    double high_watermark_ratio, double low_watermark_ratio,
    EvictionHandler eviction_handler) {
    std::vector<std::string> evicted_keys;
    if (bucket_backend_config_.eviction_policy == BucketEvictionPolicy::NONE ||
        bucket_backend_config_.max_total_size <= 0) {
        return evicted_keys;
    }
    if (!initialized_.load(std::memory_order_acquire)) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    // Each disk has its own quota and therefore its own watermark. Drive them
    // one at a time and run the full notify/commit/finalize sequence per disk,
    // so a disk's files are only deleted after the master has acknowledged
    // that disk's keys. Merging the disks into one notification would make a
    // partial failure unrollable.
    size_t disk_count = 0;
    {
        SharedMutexLocker lock(&mutex_, shared_lock);
        disk_count = disks_.size();
    }

    for (size_t index = 0; index < disk_count; ++index) {
        int64_t total_size = 0;
        int64_t max_total_size = 0;
        {
            SharedMutexLocker lock(&mutex_, shared_lock);
            total_size = disks_[index].total_size;
            max_total_size = disks_[index].max_total_size;
        }
        if (max_total_size <= 0) {
            continue;
        }

        const auto high_watermark_bytes =
            static_cast<int64_t>(max_total_size * high_watermark_ratio);
        if (total_size <= high_watermark_bytes) {
            continue;
        }

        const auto target_total_size =
            static_cast<int64_t>(max_total_size * low_watermark_ratio);
        const auto synthetic_required_size = max_total_size - target_total_size;
        auto prepare_result =
            PrepareEviction(synthetic_required_size, /*write_keys=*/{},
                            /*disk_hint=*/static_cast<int>(index));
        if (!prepare_result) {
            return tl::make_unexpected(prepare_result.error());
        }
        PendingEviction pending = std::move(prepare_result.value());
        evicted_keys.insert(evicted_keys.end(), pending.keys.begin(),
                            pending.keys.end());

        if (eviction_handler && !pending.keys.empty()) {
            auto notify_result = eviction_handler(pending.keys);
            if (!notify_result) {
                RestorePreparedEviction(std::move(pending));
                return tl::make_unexpected(notify_result.error());
            }
        }
        CommitPreparedEviction(pending);
        auto finalize_result = FinalizeEviction(pending);
        if (!finalize_result) {
            LOG(ERROR)
                << "FinalizeEviction failed after master committed eviction; "
                   "returning evicted keys: "
                << finalize_result.error();
        }
    }
    return evicted_keys;
}

tl::expected<void, ErrorCode> BucketStorageBackend::DeleteBucket(
    int64_t bucket_id) {
    namespace fs = std::filesystem;
    std::shared_ptr<BucketMetadata> bucket_metadata;
    std::vector<std::string> keys_to_remove;

    // Step 1: Remove bucket from metadata maps under exclusive lock
    {
        SharedMutexLocker lock(&mutex_);

        auto bucket_it = buckets_.find(bucket_id);
        if (bucket_it == buckets_.end()) {
            LOG(WARNING) << "DeleteBucket: bucket not found, bucket_id="
                         << bucket_id;
            return tl::make_unexpected(ErrorCode::BUCKET_NOT_FOUND);
        }

        // Move the shared_ptr out - we now own it
        bucket_metadata = std::move(bucket_it->second);
        auto& disk = disks_[bucket_metadata->disk_index];
        disk.fifo_index.erase(bucket_id);
        disk.lru_index.erase(
            {bucket_metadata->last_access_ns_.load(std::memory_order_relaxed),
             bucket_id});
        buckets_.erase(bucket_it);

        // Collect keys to remove (they reference this bucket)
        keys_to_remove = bucket_metadata->keys;
        for (const auto& key : keys_to_remove) {
            object_bucket_map_.erase_if(key, [&](const auto& metadata) {
                if (metadata.bucket_id != bucket_id) return false;
                disk.total_size -= metadata.data_size + metadata.key_size;
                return true;
            });
        }

        // Subtract metadata size
        disk.total_size -= bucket_metadata->meta_size;
    }
    // Lock released - new readers can't find this bucket anymore

    // Step 2: Wait for in-flight reads to complete
    // Readers that started before we removed from buckets_ still hold guards
    constexpr int kMaxSpinIterations = 1000;
    constexpr auto kSleepDuration = std::chrono::microseconds(100);
    constexpr auto kMaxWaitTime = std::chrono::seconds(10);

    int spin_count = 0;
    auto wait_start = std::chrono::steady_clock::now();
    while (bucket_metadata->inflight_reads_.load(std::memory_order_acquire) >
           0) {
        if (++spin_count > kMaxSpinIterations) {
            // After spinning, sleep briefly and check timeout
            std::this_thread::sleep_for(kSleepDuration);
            spin_count = 0;  // Reset and continue waiting

            auto elapsed = std::chrono::steady_clock::now() - wait_start;
            if (elapsed > kMaxWaitTime) {
                LOG(ERROR)
                    << "DeleteBucket: timed out waiting for in-flight reads"
                    << ", bucket_id=" << bucket_id << ", inflight_reads="
                    << bucket_metadata->inflight_reads_.load(
                           std::memory_order_relaxed);
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        } else {
            PAUSE();
        }
    }

    // Step 3: Safe to delete files now - no readers are using them
    std::error_code ec;
    const int delete_disk = bucket_metadata->disk_index;

    auto data_path_res = GetBucketDataPath(bucket_id, delete_disk);
    if (data_path_res) {
        fs::remove(data_path_res.value(), ec);
        if (ec && ec != std::errc::no_such_file_or_directory) {
            LOG(WARNING) << "DeleteBucket: failed to remove data file: "
                         << data_path_res.value()
                         << ", error: " << ec.message();
        }
    }

    auto meta_path_res = GetBucketMetadataPath(bucket_id, delete_disk);
    if (meta_path_res) {
        ec.clear();
        fs::remove(meta_path_res.value(), ec);
        if (ec && ec != std::errc::no_such_file_or_directory) {
            LOG(WARNING) << "DeleteBucket: failed to remove metadata file: "
                         << meta_path_res.value()
                         << ", error: " << ec.message();
        }
    }

    LOG(INFO) << "DeleteBucket: successfully deleted bucket_id=" << bucket_id
              << ", keys_removed=" << keys_to_remove.size();
    return {};
}

std::vector<std::pair<int64_t, std::vector<std::string>>>
BucketStorageBackend::GetReclaimCandidates(int64_t after_bucket_id,
                                           size_t max_keys) const {
    std::vector<std::pair<int64_t, std::vector<std::string>>> candidates;
    SharedMutexLocker lock(&mutex_, shared_lock);
    auto it = buckets_.upper_bound(after_bucket_id);
    size_t num_keys = 0;
    for (size_t n = 0; n < buckets_.size() && num_keys < max_keys; ++n, ++it) {
        if (it == buckets_.end()) {
            it = buckets_.begin();
        }
        const auto& [bucket_id, bucket] = *it;
        std::vector<std::string> mapped_keys;
        for (const auto& key : bucket->keys) {
            const auto* mapped = object_bucket_map_.find(key);
            if (mapped != nullptr && mapped->bucket_id == bucket_id) {
                mapped_keys.push_back(key);
            }
        }
        num_keys += mapped_keys.size();
        candidates.emplace_back(bucket_id, std::move(mapped_keys));
    }
    return candidates;
}

std::vector<std::pair<int64_t, std::string>>
BucketStorageBackend::GetMappedBuckets(
    const std::unordered_map<std::string, int64_t>& keys) const {
    std::vector<std::pair<int64_t, std::string>> mapped;
    SharedMutexLocker lock(&mutex_, shared_lock);
    for (const auto& [key, size] : keys) {
        if (const auto* object = object_bucket_map_.find(key)) {
            mapped.emplace_back(object->bucket_id, key);
        }
    }
    return mapped;
}

size_t BucketStorageBackend::RemoveDeadBuckets(
    const std::unordered_map<int64_t, std::vector<std::string>>&
        dead_keys_by_bucket) {
    std::vector<int64_t> dead_buckets;
    {
        SharedMutexLocker lock(&mutex_, shared_lock);
        for (const auto& [bucket_id, dead_keys] : dead_keys_by_bucket) {
            auto bucket_it = buckets_.find(bucket_id);
            if (bucket_it == buckets_.end()) {
                continue;
            }
            const std::unordered_set<std::string> dead(dead_keys.begin(),
                                                       dead_keys.end());
            const auto& keys = bucket_it->second->keys;
            if (std::all_of(keys.begin(), keys.end(), [&](const auto& key) {
                    const auto* mapped = object_bucket_map_.find(key);
                    return mapped == nullptr ||
                           mapped->bucket_id != bucket_id || dead.contains(key);
                })) {
                dead_buckets.push_back(bucket_id);
            }
        }
    }
    size_t deleted = 0;
    for (int64_t bucket_id : dead_buckets) {
        if (auto result = DeleteBucket(bucket_id)) {
            ++deleted;
        } else {
            LOG(WARNING) << "RemoveDeadBuckets: failed to delete bucket "
                         << bucket_id << ": " << result.error()
                         << "; its files stay until the next start";
        }
    }
    if (deleted != 0) {
        LOG(INFO) << "RemoveDeadBuckets: deleted_buckets=" << deleted;
        SharedMutexLocker lock(&mutex_);
        for (auto& disk : disks_) {
            disk.cached_disk_bytes = -1;
        }
    }
    return deleted;
}

void BucketStorageBackend::UnmapKeys(
    const std::unordered_map<int64_t, std::vector<std::string>>&
        keys_by_bucket) {
    SharedMutexLocker lock(&mutex_);
    for (const auto& [bucket_id, keys] : keys_by_bucket) {
        auto bucket_it = buckets_.find(bucket_id);
        if (bucket_it == buckets_.end()) {
            continue;
        }
        auto& disk = disks_[bucket_it->second->disk_index];
        for (const auto& key : keys) {
            object_bucket_map_.erase_if(key, [&](const auto& mapped) {
                if (mapped.bucket_id != bucket_id) return false;
                disk.total_size -= mapped.data_size + mapped.key_size;
                return true;
            });
        }
    }
}

void BucketStorageBackend::RemoveAll() {
    namespace fs = std::filesystem;

    // Collect all bucket IDs under exclusive lock, then release.
    std::vector<int64_t> bucket_ids;
    {
        SharedMutexLocker lock(&mutex_);
        bucket_ids.reserve(buckets_.size());
        for (const auto& [id, _] : buckets_) {
            bucket_ids.push_back(id);
        }
    }

    for (int64_t id : bucket_ids) {
        auto result = DeleteBucket(id);
        if (!result) {
            LOG(WARNING) << "RemoveAll: DeleteBucket failed for bucket_id="
                         << id << ", error=" << toString(result.error());
        }
    }

    LOG(INFO) << "RemoveAll: removed " << bucket_ids.size() << " bucket(s)";
}

tl::expected<void, ErrorCode> BucketStorageBackend::StoreBucketMetadata(
    int64_t id, int disk_index, const std::string& serialized_meta) {
    auto meta_path_res = GetBucketMetadataPath(id, disk_index);
    if (!meta_path_res) {
        LOG(ERROR) << "Failed to get bucket metadata path, bucket_id=" << id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto meta_path = meta_path_res.value();
    auto open_file_result = OpenFile(meta_path, FileMode::Write);
    if (!open_file_result) {
        LOG(ERROR) << "Failed to open file for bucket writing: " << meta_path;
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    auto file = std::move(open_file_result.value());
    auto write_result = file->write(serialized_meta, serialized_meta.size());
    if (!write_result) {
        NotifyDiskError(file->sys_errno(), "write");
        LOG(ERROR) << "Write failed for: " << meta_path
                   << ", error: " << write_result.error();
        return tl::make_unexpected(write_result.error());
    }
    if (write_result.value() != serialized_meta.size()) {
        LOG(ERROR) << "Write size mismatch for: " << meta_path
                   << ", expected: " << serialized_meta.size()
                   << ", got: " << write_result.value();
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

tl::expected<void, ErrorCode> BucketStorageBackend::LoadBucketMetadata(
    int64_t id, std::shared_ptr<BucketMetadata> metadata, int disk_index) {
    auto meta_path_res = GetBucketMetadataPath(id, disk_index);
    if (!meta_path_res) {
        LOG(ERROR) << "Failed to get bucket metadata path, bucket_id=" << id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto meta_path = meta_path_res.value();
    auto open_file_result = OpenFile(meta_path, FileMode::Read);
    if (!open_file_result) {
        LOG(ERROR) << "Failed to open file for reading: " << meta_path;
        return tl::make_unexpected(open_file_result.error());
    }
    auto file = std::move(open_file_result.value());
    std::string str;
    int64_t size = std::filesystem::file_size(meta_path);
    auto read_result = file->read(str, size);
    if (!read_result) {
        NotifyDiskError(file->sys_errno(), "read");
        LOG(ERROR) << "read failed for: " << meta_path
                   << ", error: " << read_result.error();
        return tl::make_unexpected(read_result.error());
    }
    if (static_cast<int64_t>(read_result.value()) != size) {
        LOG(ERROR) << "Read size mismatch for: " << meta_path
                   << ", expected: " << size
                   << ", got: " << read_result.value();
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    try {
        struct_pb::from_pb(*metadata, str);
        metadata->meta_size = size;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Metadata parsing failed with exception: " << e.what();
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    } catch (...) {
        LOG(ERROR) << "Metadata parsing failed with unknown exception";
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return {};
}

tl::expected<std::string, ErrorCode> BucketStorageBackend::GetBucketDataPath(
    int64_t bucket_id, int disk_index) const {
    if (disk_index < 0 || disk_index >= static_cast<int>(disk_paths_.size())) {
        LOG(ERROR) << "Invalid disk index " << disk_index << " for bucket "
                   << bucket_id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    const std::string& root = disk_paths_[disk_index];
    std::string sep = root.empty() || root.back() == '/' ? "" : "/";
    return root + sep + std::to_string(bucket_id) + BUCKET_DATA_FILE_SUFFIX;
}

tl::expected<std::string, ErrorCode>
BucketStorageBackend::GetBucketMetadataPath(int64_t bucket_id,
                                            int disk_index) const {
    if (disk_index < 0 || disk_index >= static_cast<int>(disk_paths_.size())) {
        LOG(ERROR) << "Invalid disk index " << disk_index << " for bucket "
                   << bucket_id;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    const std::string& root = disk_paths_[disk_index];
    std::string sep = root.empty() || root.back() == '/' ? "" : "/";
    return root + sep + std::to_string(bucket_id) + BUCKET_METADATA_FILE_SUFFIX;
}

tl::expected<std::unique_ptr<StorageFile>, ErrorCode>
BucketStorageBackend::OpenFile(const std::string& path, FileMode mode,
                               bool direct_write) const {
    int flags = O_CLOEXEC;
    int access_mode = 0;
    switch (mode) {
        case FileMode::Read:
            access_mode = O_RDONLY;
            break;
        case FileMode::Write:
            // New path: exclusive create so a colliding bucket id cannot
            // silently O_TRUNC another client's file (#3528). Existing path:
            // in-place rewrite (same client).
            if (::access(path.c_str(), F_OK) == 0) {
                access_mode = O_WRONLY | O_TRUNC;
            } else {
                access_mode = O_WRONLY | O_CREAT | O_EXCL;
            }
            break;
    }

#ifdef USE_URING
    // Reads use O_DIRECT when io_uring is on. Packed direct buckets open
    // their data files with O_DIRECT for the aligned io_uring write path.
    // The data files of aligned direct buckets are switched to O_DIRECT
    // below. Keep protobuf metadata buffered: padding .meta changes its
    // encoding. Opt in explicitly so deployments can roll back by
    // configuration.
    bool packed_write = false;
    if (mode == FileMode::Write && path.ends_with(BUCKET_DATA_FILE_SUFFIX)) {
        const auto packed = ReadPackedBucketDirectWrite();
        if (!packed) return tl::make_unexpected(packed.error());
        packed_write = packed.value();
    }
    const bool use_direct = file_storage_config_.use_uring &&
                            (mode == FileMode::Read || packed_write);
    if (use_direct) {
        flags |= O_DIRECT;
    }
#endif

    int fd = open(path.c_str(), flags | access_mode, 0644);
    if (fd < 0) {
        const int err = errno;
        LOG(ERROR) << "Failed to open file: " << path << ", errno=" << err
                   << " (" << strerror(err) << ")";
        NotifyDiskError(err, "open");
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    if (mode == FileMode::Write && direct_write) {
        // The writes are 4 KiB aligned, so they also work through the page
        // cache where O_DIRECT is refused or needs a larger alignment.
        int direct_error = 0;
        if (test_direct_io_unavailable_.load(std::memory_order_relaxed) ||
            !DirectIOAlignmentFits(fd, kDirectIOAlignment)) {
            direct_error = EINVAL;
        } else {
            const int file_flags = fcntl(fd, F_GETFL);
            if (file_flags < 0 ||
                fcntl(fd, F_SETFL, file_flags | O_DIRECT) != 0) {
                direct_error = errno;
            }
        }
        if (direct_error != 0) {
            LOG_FIRST_N(WARNING, 1)
                << "O_DIRECT is not available for " << path << " ("
                << strerror(direct_error)
                << "), aligned direct bucket writes go through the page cache";
        } else {
            LOG_FIRST_N(INFO, 1) << "Aligned direct bucket writes use O_DIRECT";
        }
    }
#ifdef USE_URING
    if (use_direct) {
        return std::make_unique<UringFile>(path, fd, 32, true);
    }
#endif
    return std::make_unique<PosixFile>(path, fd);
}

tl::expected<std::shared_ptr<StorageFile>, ErrorCode>
BucketStorageBackend::GetOrOpenFile(const std::string& path,
                                    FileMode mode) const {
    // Only cache read-mode files (write mode needs O_TRUNC which invalidates
    // cache)
    if (mode == FileMode::Read) {
        MutexLocker locker(&file_cache_mutex_);
        auto it = file_cache_.find(path);
        if (it != file_cache_.end()) {
            return it->second;
        }
    }

    // Open new file
    auto result = OpenFile(path, mode);
    if (!result) {
        return tl::make_unexpected(result.error());
    }

    auto file = std::shared_ptr<StorageFile>(std::move(result.value()));

    // Cache read-mode files
    if (mode == FileMode::Read) {
        MutexLocker locker(&file_cache_mutex_);
        file_cache_[path] = file;
    }

    return file;
}

void BucketStorageBackend::ClearFileCache() {
    MutexLocker locker(&file_cache_mutex_);
    file_cache_.clear();
}

tl::expected<void, ErrorCode> BucketStorageBackend::HandleNext(
    const std::function<
        ErrorCode(const std::vector<std::string>& keys,
                  std::vector<StorageObjectMetadata>& metadatas)>& handler,
    int64_t* skipped_not_owned) {
    MutexLocker locker(&iterator_mutex_);
    std::vector<std::string> keys;
    std::vector<StorageObjectMetadata> metadatas;
    std::vector<int64_t> buckets;
    // Keep the scanned buckets pinned until the handler has finished
    // registering the batch with the master. If the handler fails, the pins
    // are released on this return path and eviction may proceed again.
    std::vector<BucketScanPin> pins;
    auto key_iterator_result =
        BucketScan(next_bucket_, keys, metadatas, buckets,
                   file_storage_config_.scanmeta_iterator_keys_limit, &pins,
                   skipped_not_owned);
    if (!key_iterator_result) {
        LOG(ERROR) << "Bucket scan failed, error : "
                   << key_iterator_result.error();
        return tl::make_unexpected(key_iterator_result.error());
    }
    auto handle_result = handler(keys, metadatas);
    if (handle_result != ErrorCode::OK) {
        LOG(ERROR) << "Key iterator failed, error : " << handle_result;
        return tl::make_unexpected(handle_result);
    }
    next_bucket_ = key_iterator_result.value();
    return {};
}

tl::expected<bool, ErrorCode> BucketStorageBackend::HasNext() {
    MutexLocker locker(&iterator_mutex_);
    return next_bucket_ != 0;
}

tl::expected<std::shared_ptr<StorageFile>, ErrorCode>
BucketStorageBackend::GetFileInstance() const {
    // Create a temporary file to get access to the file instance
    // This is used for external buffer registration with UringFile
    namespace fs = std::filesystem;

    std::string temp_path =
        (fs::path(disk_paths_.front()) / "temp_for_registration").string();
    std::error_code temp_ec;
    fs::remove(temp_path, temp_ec);

    auto open_result = OpenFile(temp_path, FileMode::Write);
    if (!open_result) {
        LOG(ERROR) << "Failed to open temporary file for GetFileInstance: "
                   << temp_path;
        return tl::make_unexpected(open_result.error());
    }

    auto file = std::move(open_result.value());

    // Remove the temporary file from disk now that the fd is open.
    // The fd remains valid (Unix semantics) until the StorageFile is destroyed.
    fs::remove(temp_path);

    // Convert unique_ptr to shared_ptr
    return std::shared_ptr<StorageFile>(std::move(file));
}

// ============================================================================
// OffsetAllocatorStorageBackend Implementation
// ============================================================================

OffsetAllocatorStorageBackend::OffsetAllocatorStorageBackend(
    const FileStorageConfig& file_storage_config_,
    const OffsetAllocatorBackendConfig& offset_backend_config)
    : StorageBackendInterface(file_storage_config_),
      storage_path_(file_storage_config_.storage_filepath),
      cfg_(offset_backend_config) {
    capacity_ = file_storage_config_.total_size_limit;
}

OffsetAllocatorStorageBackend::~OffsetAllocatorStorageBackend() {
    try {
        if (cfg_.persist_mode == OffsetPersistMode::kDisabled) return;
        if (!initialized_.load(std::memory_order_acquire)) return;
        if (!data_file_) return;
        if (test_skip_final_checkpoint_.load(std::memory_order_relaxed)) {
            // Test hook: simulate an abrupt crash (no final checkpoint).
            return;
        }

        if (!metadata_dirty_.load(std::memory_order_relaxed)) {
            // Nothing to persist.
            return;
        }

        // Best-effort final checkpoint on graceful shutdown.
        auto sync_res = data_file_->datasync();
        if (!sync_res) {
            LOG(ERROR) << "Final checkpoint datasync failed: "
                       << static_cast<int>(sync_res.error());
            return;
        }

        auto save_res = SaveMetadata(all_evicted_this_batch_);
        if (!save_res) {
            LOG(ERROR) << "Final checkpoint SaveMetadata failed: "
                       << static_cast<int>(save_res.error());
            return;
        }

        all_evicted_this_batch_.clear();
        LOG(INFO) << "Final persistence checkpoint completed on shutdown";
    } catch (const std::exception& e) {
        LOG(ERROR) << "Final checkpoint threw: " << e.what();
    } catch (...) {
        LOG(ERROR) << "Final checkpoint threw unknown exception";
    }
}

std::string OffsetAllocatorStorageBackend::GetDataFilePath() const {
    return (std::filesystem::path(storage_path_) / "kv_cache.data").string();
}

OffsetAllocatorStorageBackend::BackingHandles
OffsetAllocatorStorageBackend::GetBackingHandles() const {
    std::lock_guard<std::mutex> lock(handles_mutex_);
    return BackingHandles{data_file_, gds_file_,
                          backing_generation_.load(std::memory_order_relaxed)};
}

OffsetAllocatorStorageBackend::BackingHandles
OffsetAllocatorStorageBackend::ResetBackingHandles(
    std::shared_ptr<StorageFile> data_file, std::shared_ptr<GdsFile> gds_file) {
    BackingHandles old;
    std::lock_guard<std::mutex> lock(handles_mutex_);
    backing_generation_.fetch_add(1, std::memory_order_relaxed);
    if (data_file != nullptr) {
        old.data_file = std::move(data_file_);
        old.gds_file = std::move(gds_file_);
        data_file_ = std::move(data_file);
        gds_file_ = std::move(gds_file);
    }
    return old;
}

uint64_t OffsetAllocatorStorageBackend::AllocSizeForRecord(
    uint64_t record_size) const {
#ifdef STORE_USE_GDS
    if (file_storage_config_.enable_gds) {
        return (record_size + kDirectIoAlignment - 1) / kDirectIoAlignment *
               kDirectIoAlignment;
    }
#endif
    return record_size;
}

OffsetAllocatorStorageBackend::BackingHandles
OffsetAllocatorStorageBackend::SetBackingHandles(
    std::shared_ptr<StorageFile> data_file, std::shared_ptr<GdsFile> gds_file) {
    BackingHandles old;
    {
        std::lock_guard<std::mutex> lock(handles_mutex_);
        old.data_file = std::move(data_file_);
        old.gds_file = std::move(gds_file_);
        data_file_ = std::move(data_file);
        gds_file_ = std::move(gds_file);
    }
    return old;
}

bool OffsetAllocatorStorageBackend::IsGdsEnabled() const {
#ifdef STORE_USE_GDS
    return GetBackingHandles().gds_file != nullptr;
#else
    return false;
#endif
}

bool OffsetAllocatorStorageBackend::CanOffloadDeviceSlice(
    const Slice& slice) const {
#ifdef STORE_USE_GDS
    auto handles = GetBackingHandles();
    return handles.gds_file != nullptr && slice.ptr != nullptr &&
           slice.size > 0 &&
           (reinterpret_cast<uintptr_t>(slice.ptr) % GdsFile::kAlignment) ==
               0 &&
           (slice.size % GdsFile::kAlignment) == 0 &&
           GdsFile::ClassifyPointer(slice.ptr) == GdsFile::PointerKind::kDevice;
#else
    (void)slice;
    return false;
#endif
}

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::RegisterGdsBuffer(
    void* dev_ptr, size_t size) {
#ifdef STORE_USE_GDS
    if (GetBackingHandles().gds_file == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return GdsFile::RegisterGpuBuffer(dev_ptr, size);
#else
    (void)dev_ptr;
    (void)size;
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#endif
}

tl::expected<void, ErrorCode>
OffsetAllocatorStorageBackend::DeregisterGdsBuffer(void* dev_ptr) {
#ifdef STORE_USE_GDS
    // Gated on the config, not the handle: registrations are process-wide and
    // must stay releasable after RemoveAll().
    if (!file_storage_config_.enable_gds) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return GdsFile::DeregisterGpuBuffer(dev_ptr);
#else
    (void)dev_ptr;
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#endif
}

#ifdef STORE_USE_GDS
std::shared_ptr<GdsFile> OffsetAllocatorStorageBackend::OpenGdsFileForPath(
    const std::string& open_path, const std::string& logical_path) const {
    if (!file_storage_config_.enable_gds || open_path.empty()) {
        return nullptr;
    }
    const int gds_fd =
        ::open(open_path.c_str(), O_CLOEXEC | O_RDWR | O_DIRECT, 0644);
    if (gds_fd < 0) {
        LOG(WARNING) << "OffsetAllocatorStorageBackend: failed to open "
                        "O_DIRECT fd for cuFile GDS on "
                     << open_path << ": " << strerror(errno)
                     << "; falling back to host I/O";
        return nullptr;
    }
    auto res = GdsFile::Open(logical_path, gds_fd);
    if (!res) {
        LOG(WARNING) << "OffsetAllocatorStorageBackend: failed to initialize "
                        "cuFile GDS on "
                     << open_path << " (error=" << res.error()
                     << "); falling back to host I/O";
        return nullptr;
    }
    LOG(INFO) << "OffsetAllocatorStorageBackend: cuFile GDS enabled on "
              << logical_path;
    return std::move(*res);
}
#endif

std::string OffsetAllocatorStorageBackend::GetMetaFilePath() const {
    return (std::filesystem::path(storage_path_) / "kv_cache.meta").string();
}

//-----------------------------------------------------------------------------

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::Init() {
    namespace fs = std::filesystem;
    try {
        if (initialized_.load(std::memory_order_acquire)) {
            LOG(ERROR) << "Storage backend already initialized";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        // Validate capacity - allocator requires positive capacity
        if (capacity_ == 0) {
            LOG(ERROR) << "Invalid capacity for OffsetAllocatorStorageBackend: "
                       << capacity_ << ". Capacity must be > 0";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

#ifdef USE_URING
        // O_DIRECT vector I/O rounds writes up to 4 KiB. An unaligned capacity
        // can let an end-of-file write grow the data file past capacity_, after
        // which recovery's exact size check rejects the file.
        if (file_storage_config_.use_uring &&
            (capacity_ % kDirectIoAlignment) != 0) {
            LOG(ERROR)
                << "Invalid capacity for OffsetAllocatorStorageBackend with "
                   "uring/O_DIRECT: "
                << capacity_ << ". Capacity must be a multiple of "
                << kDirectIoAlignment;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
#endif

        // Ensure storage path exists
        {
            std::error_code ec;
            fs::create_directories(storage_path_, ec);
            if (ec) {
                LOG(ERROR) << "Failed to create storage directory: "
                           << storage_path_;
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        }

        // ---- Resolve watermarks ----
        high_watermark_bytes_ =
            cfg_.high_watermark_bytes > 0
                ? cfg_.high_watermark_bytes
                : static_cast<int64_t>(capacity_ * cfg_.high_ratio);
        low_watermark_bytes_ =
            cfg_.low_watermark_bytes > 0
                ? cfg_.low_watermark_bytes
                : static_cast<int64_t>(capacity_ * cfg_.low_ratio);
        high_watermark_keys_ =
            cfg_.high_watermark_keys > 0
                ? cfg_.high_watermark_keys
                : static_cast<int64_t>(file_storage_config_.total_keys_limit *
                                       cfg_.keys_high_ratio);
        low_watermark_keys_ =
            cfg_.low_watermark_keys > 0
                ? cfg_.low_watermark_keys
                : static_cast<int64_t>(file_storage_config_.total_keys_limit *
                                       cfg_.keys_low_ratio);

        // Auto-nudge ratio-derived low watermarks when integer
        // truncation collapses them to the same value as high
        if (cfg_.low_watermark_bytes == 0 && high_watermark_bytes_ > 0 &&
            low_watermark_bytes_ >= high_watermark_bytes_) {
            low_watermark_bytes_ =
                std::max<int64_t>(1, high_watermark_bytes_ - 1);
        }
        if (cfg_.low_watermark_keys == 0 && high_watermark_keys_ > 0 &&
            low_watermark_keys_ >= high_watermark_keys_) {
            low_watermark_keys_ =
                std::max<int64_t>(1, high_watermark_keys_ - 1);
        }

        // Validate watermarks
        if (low_watermark_bytes_ >= high_watermark_bytes_) {
            LOG(ERROR) << "Invalid watermark: low_bytes="
                       << low_watermark_bytes_
                       << " >= high_bytes=" << high_watermark_bytes_;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (low_watermark_keys_ >= high_watermark_keys_) {
            LOG(ERROR) << "Invalid watermark: low_keys=" << low_watermark_keys_
                       << " >= high_keys=" << high_watermark_keys_;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Clamp watermarks to not exceed capacity / total_keys_limit
        if (high_watermark_bytes_ > static_cast<int64_t>(capacity_)) {
            LOG(WARNING) << "high_watermark_bytes clamped from "
                         << high_watermark_bytes_
                         << " to capacity=" << capacity_;
            high_watermark_bytes_ = static_cast<int64_t>(capacity_);
            low_watermark_bytes_ =
                std::min(low_watermark_bytes_, high_watermark_bytes_ - 1);
        }
        if (high_watermark_keys_ > file_storage_config_.total_keys_limit) {
            LOG(WARNING) << "high_watermark_keys clamped from "
                         << high_watermark_keys_ << " to total_keys_limit="
                         << file_storage_config_.total_keys_limit;
            high_watermark_keys_ = file_storage_config_.total_keys_limit;
            low_watermark_keys_ =
                std::min(low_watermark_keys_, high_watermark_keys_ - 1);
        }

        // Guard against zero low-watermark on very small capacity
        if (low_watermark_bytes_ <= 0 && high_watermark_bytes_ > 0) {
            low_watermark_bytes_ =
                std::max<int64_t>(1, high_watermark_bytes_ / 2);
        }
        if (low_watermark_keys_ <= 0 && high_watermark_keys_ > 0) {
            low_watermark_keys_ =
                std::max<int64_t>(1, high_watermark_keys_ / 2);
        }

        // ---- Recovery path ----
        if (cfg_.persist_mode != OffsetPersistMode::kDisabled) {
            const RecoveryResult recovery = TryRecoverFromMetadata();
            if (recovery == RecoveryResult::kTransientError) {
                // A momentary resource error (fd exhaustion, OOM, I/O
                // error) must not wipe a recoverable cache: fail Init
                // and let the operator retry instead of falling through
                // to the fresh-start path below.
                LOG(ERROR) << "Transient error during recovery; failing "
                              "Init to protect persisted data";
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (recovery == RecoveryResult::kRecovered) {
                last_persist_time_us_.store(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now().time_since_epoch())
                        .count(),
                    std::memory_order_relaxed);
                initialized_.store(true, std::memory_order_release);
                LOG(INFO) << "OffsetAllocatorStorageBackend recovered: "
                          << total_keys_.load() << " keys, "
                          << total_size_.load() << " bytes";
                return {};
            }
            // kNoMeta / kCorrupt: fall through to a fresh start.
        }

        // ---- Fresh start path ----
        LOG(INFO) << "Fresh start path";

        // Close any recovery fd and clean up stale metadata
        SetBackingHandles(nullptr, nullptr);
        {
            std::error_code ec;
            fs::remove(GetMetaFilePath(), ec);
            fs::remove(GetMetaFilePath() + ".tmp", ec);
        }

        // Clear in-memory maps (V1: no persistence, start fresh)
        {
            std::vector<std::unique_ptr<SharedMutexLocker>> shard_locks;
            shard_locks.reserve(kNumShards);
            for (size_t i = 0; i < kNumShards; ++i) {
                shard_locks.emplace_back(
                    std::make_unique<SharedMutexLocker>(&shards_[i].mutex));
                shards_[i].map.clear();
            }
            total_size_.store(0, std::memory_order_relaxed);
            total_keys_.store(0, std::memory_order_relaxed);
        }

        // Get data file path
        data_file_path_ = GetDataFilePath();
        // A crash inside RemoveAll() can leave its replacement file behind.
        (void)::unlink((data_file_path_ + ".reset").c_str());

        // Open/truncate data file in read-write mode
        int flags = O_CLOEXEC | O_RDWR | O_CREAT | O_TRUNC;
#ifdef USE_URING
        if (file_storage_config_.use_uring) {
            flags |= O_DIRECT;
        }
#endif
        int raw_fd = open(data_file_path_.c_str(), flags, 0644);
        if (raw_fd < 0) {
            LOG(ERROR) << "Failed to open data file: " << data_file_path_;
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        FdGuard fd_guard(raw_fd);

        // Use fallocate if available, otherwise ftruncate
        if (fallocate(fd_guard.get(), 0, 0, capacity_) != 0) {
            // Fallback to ftruncate
            if (ftruncate(fd_guard.get(), capacity_) != 0) {
                LOG(ERROR) << "Failed to preallocate file: " << data_file_path_
                           << ", capacity: " << capacity_
                           << ", error: " << strerror(errno);
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            }
        }

        // Release fd to StorageFile (takes ownership and will close it)
        std::shared_ptr<StorageFile> new_data_file;
#ifdef USE_URING
        if (file_storage_config_.use_uring) {
            new_data_file = std::make_shared<UringFile>(
                data_file_path_, fd_guard.release(), 32, true);
        } else
#endif
        {
            new_data_file = std::make_shared<PosixFile>(data_file_path_,
                                                        fd_guard.release());
        }
        if (cfg_.persist_mode != OffsetPersistMode::kDisabled) {
            new_data_file->SetDeleteOnWriteFail(false);
        }
        std::shared_ptr<GdsFile> new_gds_file;
#ifdef STORE_USE_GDS
        new_gds_file = OpenGdsFileForPath(data_file_path_, data_file_path_);
#endif
        SetBackingHandles(std::move(new_data_file), std::move(new_gds_file));

        // Create allocator with tuned node capacity
        constexpr int64_t kMinObjectSize = 256;
        constexpr int64_t kMaxNodeRamBytes =
            512LL * 1024 * 1024;  // 512MB node RAM budget
        constexpr uint32_t kRamBasedMaxNodes =
            static_cast<uint32_t>(kMaxNodeRamBytes / 56);
        constexpr uint32_t kAbsoluteMaxNodes =
            std::min<uint32_t>(kRamBasedMaxNodes, 32U << 20);

        uint32_t max_nodes = (1U << 20);  // default 1M nodes
        if (cfg_.max_capacity_nodes > 0) {
            if (cfg_.max_capacity_nodes > kAbsoluteMaxNodes) {
                LOG(WARNING)
                    << "max_capacity_nodes " << cfg_.max_capacity_nodes
                    << " exceeds RAM budget; clamped to " << kAbsoluteMaxNodes;
                max_nodes = kAbsoluteMaxNodes;
            } else {
                max_nodes = static_cast<uint32_t>(cfg_.max_capacity_nodes);
            }
        } else {
            int64_t auto_nodes = std::max<int64_t>(
                1LL << 20, std::min<int64_t>(capacity_ / kMinObjectSize,
                                             kAbsoluteMaxNodes));
            max_nodes = static_cast<uint32_t>(auto_nodes);
        }
        uint32_t init_nodes = std::min<uint32_t>(128U * 1024, max_nodes);
        allocator_ = offset_allocator::OffsetAllocator::create(
            0, capacity_, init_nodes, max_nodes);
        if (!allocator_) {
            LOG(ERROR) << "Failed to create OffsetAllocator";
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }

        // Initialize eviction index
        {
            MutexLocker ev(&eviction_mutex_);
            fifo_index_.clear();
            insert_seq_.store(0, std::memory_order_relaxed);
        }

        // Initialize persist timestamp (avoid immediate checkpoint
        // on first write)
        last_persist_time_us_.store(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count(),
            std::memory_order_relaxed);

        initialized_.store(true, std::memory_order_release);
        LOG(INFO) << "OffsetAllocatorStorageBackend initialized, capacity: "
                  << capacity_
                  << " bytes, high_watermark: " << high_watermark_bytes_
                  << " bytes, " << high_watermark_keys_ << " keys"
                  << ", data file: " << data_file_path_;
    } catch (const std::exception& e) {
        LOG(ERROR) << "OffsetAllocatorStorageBackend initialize error: "
                   << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return {};
}

// EvictToMakeRoom
//-----------------------------------------------------------------------------

//-----------------------------------------------------------------------------
// ShouldPersistNow
//-----------------------------------------------------------------------------

bool OffsetAllocatorStorageBackend::ShouldPersistNow() const {
    if (cfg_.persist_mode == OffsetPersistMode::kDisabled) return false;
    if (cfg_.persist_mode == OffsetPersistMode::kStrict) return true;
    using TimePointUs = std::chrono::time_point<std::chrono::steady_clock,
                                                std::chrono::microseconds>;
    auto last_tp = TimePointUs(std::chrono::microseconds(
        last_persist_time_us_.load(std::memory_order_relaxed)));
    return (std::chrono::steady_clock::now() - last_tp) >=
           std::chrono::seconds(cfg_.persist_interval_seconds);
}

//-----------------------------------------------------------------------------
// SaveMetadata
//-----------------------------------------------------------------------------

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::SaveMetadata(
    const std::unordered_set<std::string>& evicted_keys_this_batch) {
    namespace fs = std::filesystem;

    if (!metadata_dirty_.exchange(false, std::memory_order_relaxed) &&
        evicted_keys_this_batch.empty()) {
        return {};
    }

    int step = test_metadata_write_failure_step_.exchange(
        0, std::memory_order_relaxed);
    try {
        struct DirtyGuard {
            std::atomic<bool>& dirty;
            std::atomic<int64_t>& failures;
            bool active = true;
            DirtyGuard(std::atomic<bool>& d, std::atomic<int64_t>& f)
                : dirty(d), failures(f) {}
            ~DirtyGuard() {
                if (active) {
                    dirty.store(true, std::memory_order_relaxed);
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
            }
            void disarm() { active = false; }
        } dirty_guard(metadata_dirty_, metadata_save_failures_);

        auto t_start = std::chrono::steady_clock::now();

        // 1. Serialize allocator
        std::vector<SerializedByte> alloc_buf;
        ErrorCode ec = serialize_to(*allocator_, alloc_buf);
        if (ec != ErrorCode::OK || alloc_buf.empty()) {
            return tl::make_unexpected(
                ec != ErrorCode::OK ? ec : ErrorCode::INTERNAL_ERROR);
        }
        if (step == 1) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);

        // 2. Build metadata struct
        OffsetAllocatorPersistedMetadata meta;
        meta.version = kOffsetAllocatorPersistVersion;
        meta.allocator_state.assign(
            reinterpret_cast<const char*>(alloc_buf.data()), alloc_buf.size());
        meta.evicted_keys_this_batch.assign(evicted_keys_this_batch.begin(),
                                            evicted_keys_this_batch.end());

        {
            MutexLocker ev(&eviction_mutex_);
            meta.insert_seq = insert_seq_.load(std::memory_order_relaxed);
            meta.fifo_entries.reserve(fifo_index_.size());
            for (const auto& [seq, key] : fifo_index_) {
                meta.fifo_entries.push_back({seq, key});
            }
        }

        // 3. Serialize metadata
        std::string buf;
        try {
            struct_pb::to_pb(meta, buf);
        } catch (const std::exception& e) {
            LOG(ERROR) << "struct_pb::to_pb failed in SaveMetadata: "
                       << e.what();
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (buf.empty()) {
            LOG(ERROR) << "struct_pb produced empty metadata buffer";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        // 4. Atomic write via tmp + rename
        std::string meta_path = GetMetaFilePath();
        std::string tmp_path = meta_path + ".tmp";

        int fd = open(tmp_path.c_str(),
                      O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
        if (fd < 0) {
            LOG(ERROR) << "Failed to create " << tmp_path << ": "
                       << strerror(errno);
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }

        const char* ptr = buf.data();
        size_t remaining = buf.size();
        while (remaining > 0) {
            ssize_t n = write(fd, ptr, remaining);
            if (n <= 0) {
                if (n < 0 && errno == EINTR) continue;
                LOG(ERROR) << "write failed on " << tmp_path << ": "
                           << (n < 0 ? strerror(errno) : "returned 0");
                close(fd);
                unlink(tmp_path.c_str());
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            }
            ptr += n;
            remaining -= n;
        }
        if (step == 2) {
            close(fd);
            unlink(tmp_path.c_str());
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }

        // Use fsync (not fdatasync) for the metadata file: metadata is
        // small and we need inode metadata (file size) durable as well.
        if (fsync(fd) != 0) {
            LOG(ERROR) << "fsync failed on " << tmp_path;
            close(fd);
            unlink(tmp_path.c_str());
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        close(fd);

        if (rename(tmp_path.c_str(), meta_path.c_str()) != 0) {
            LOG(ERROR) << "rename " << tmp_path << " -> " << meta_path
                       << " failed: " << strerror(errno);
            unlink(tmp_path.c_str());
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (step == 3) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);

        // fsync parent directory
        fs::path parent = fs::path(meta_path).parent_path();
        if (parent.empty()) parent = ".";
        int dir_fd = open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (dir_fd < 0) {
            LOG(ERROR) << "open parent dir failed: " << strerror(errno);
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        FdGuard dir_guard(dir_fd);
        if (fsync(dir_fd) != 0) {
            LOG(ERROR) << "fsync parent dir failed: " << strerror(errno);
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }

        dirty_guard.disarm();

        last_save_metadata_cost_us_.store(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t_start)
                .count(),
            std::memory_order_relaxed);

        return {};
    } catch (const std::exception& e) {
        // std::bad_alloc or other exception during serialization.
        // DirtyGuard restores metadata_dirty_ on scope exit.
        LOG(ERROR) << "SaveMetadata failed with exception: " << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

//-----------------------------------------------------------------------------
// LoadMetadata
//-----------------------------------------------------------------------------

tl::expected<OffsetAllocatorPersistedMetadata, ErrorCode>
OffsetAllocatorStorageBackend::LoadMetadata() {
    std::string meta_path = GetMetaFilePath();

    int fd = open(meta_path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        LOG(ERROR) << "Failed to open " << meta_path << ": " << strerror(errno);
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    FdGuard closer(fd);

    struct stat st;
    if (fstat(fd, &st) != 0) {
        LOG(ERROR) << "fstat failed on " << meta_path << ": "
                   << strerror(errno);
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    if (st.st_size == 0) {
        LOG(ERROR) << "Metadata file is empty: " << meta_path;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    std::string buf(static_cast<size_t>(st.st_size), '\0');
    size_t read_bytes = 0;
    char* ptr = buf.data();
    while (read_bytes < static_cast<size_t>(st.st_size)) {
        ssize_t n = pread(fd, ptr, static_cast<size_t>(st.st_size) - read_bytes,
                          static_cast<off_t>(read_bytes));
        if (n < 0) {
            if (errno == EINTR) continue;
            LOG(ERROR) << "Read failed from " << meta_path << ": "
                       << strerror(errno);
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        if (n == 0) {
            LOG(ERROR) << "Unexpected EOF from " << meta_path;
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        read_bytes += static_cast<size_t>(n);
        ptr += n;
    }

    OffsetAllocatorPersistedMetadata meta;
    try {
        struct_pb::from_pb(meta, buf);
    } catch (const std::exception& e) {
        LOG(ERROR) << "struct_pb::from_pb failed for " << meta_path << ": "
                   << e.what();
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    if (meta.version != kOffsetAllocatorPersistVersion) {
        LOG(ERROR) << "Unsupported metadata version " << meta.version << " in "
                   << meta_path << " (expected "
                   << kOffsetAllocatorPersistVersion << ")";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (meta.allocator_state.empty()) {
        LOG(ERROR) << "Empty allocator_state in " << meta_path;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    return meta;
}

//-----------------------------------------------------------------------------
// RebuildShardMapsFromAllocator
//-----------------------------------------------------------------------------

void OffsetAllocatorStorageBackend::RebuildShardMapsFromAllocator(
    uint64_t checkpoint_insert_seq) {
    int64_t rebuilt = 0;
    int64_t skipped = 0;

    // Lock all shards during rebuild (Init is single-threaded, but
    // locking documents the invariant).
    std::vector<std::unique_ptr<SharedMutexLocker>> shard_locks;
    shard_locks.reserve(kNumShards);
    for (size_t i = 0; i < kNumShards; ++i) {
        shard_locks.emplace_back(
            std::make_unique<SharedMutexLocker>(&shards_[i].mutex));
    }
    total_size_.store(0, std::memory_order_relaxed);
    total_keys_.store(0, std::memory_order_relaxed);

    // Reused across records for CRC streaming (avoids a fresh 1MB
    // allocation per record).
    std::vector<char> chunk_buf;

    allocator_->visit_used_nodes([&](uint64_t real_offset, uint64_t alloc_size,
                                     uint32_t node_index) {
        // Helper: free a corrupt/unrecoverable node via RAII.  The
        // temporary handle goes out of scope immediately, returning the
        // extent to the allocator.  requested_size keeps the
        // m_allocated_size metric consistent with the serialized state:
        // when the header parsed, the exact record_size is known (it
        // equals the requested size passed to allocate()); otherwise the
        // node's bin size is the best available estimate.
        auto free_leaked_node = [&](uint64_t requested_size) {
            auto h = allocator_->createHandleAtNode(node_index, real_offset,
                                                    requested_size);
        };

        if (real_offset + RecordHeader::SIZE >
            static_cast<uint64_t>(capacity_)) {
            LOG(ERROR) << "[Recover] offset " << real_offset
                       << " + header exceeds capacity " << capacity_;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }

        char hdr_buf[RecordHeader::SIZE];
        iovec hdr_iov = {hdr_buf, sizeof(hdr_buf)};
        auto hdr_res = data_file_->vector_read(&hdr_iov, 1, real_offset);
        if (!hdr_res || hdr_res.value() != RecordHeader::SIZE) {
            LOG(ERROR) << "[Recover] Failed to read header at " << real_offset;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }
        RecordHeader header = RecordHeader::ReadFrom(hdr_buf);

        // Writes refuse empty keys, so key_len == 0 is a zeroed (e.g. sparse
        // replacement-file) header, never a record.
        if (header.key_len == 0 || header.key_len > kMaxKeyLen) {
            LOG(ERROR) << "[Recover] Invalid key_len " << header.key_len
                       << " at " << real_offset;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }

        // Records carrying flag bits this build does not understand were
        // written by a newer format; refuse them rather than guess.
        if ((header.flags & ~RecordHeader::kKnownFlags) != 0) {
            LOG(ERROR) << "[Recover] Unknown flags " << header.flags << " at "
                       << real_offset;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }

        uint64_t record_size =
            RecordHeader::RecordSize(header.key_len, header.value_len);
        if (record_size > alloc_size) {
            LOG(ERROR) << "[Recover] record_size " << record_size
                       << " > alloc_size " << alloc_size << " at "
                       << real_offset;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }
        if (record_size >
            static_cast<uint64_t>(std::numeric_limits<uint32_t>::max())) {
            LOG(ERROR) << "[Recover] record_size " << record_size
                       << " exceeds uint32_t at " << real_offset;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }
        if (real_offset + record_size > static_cast<uint64_t>(capacity_)) {
            LOG(ERROR) << "[Recover] record past capacity at " << real_offset;
            free_leaked_node(alloc_size);
            ++skipped;
            return;
        }

        // Account the record as BatchOffload did; never beyond its node.
        const uint64_t accounted_size =
            std::min<uint64_t>(AllocSizeForRecord(record_size), alloc_size);

        // Post-checkpoint write guard: a record stamped at or after the
        // checkpoint's insert_seq was written after the checkpoint fired.
        // Its extent may hold a torn write (the crash hit mid-pwritev), or
        // it may belong to a different key whose space was freed and reused
        // after the checkpoint.  Either way the checkpoint cannot vouch for
        // it, so the node is dropped and freed.
        if (header.seq >= checkpoint_insert_seq) {
            LOG(INFO) << "[Recover] record seq " << header.seq
                      << " >= checkpoint insert_seq " << checkpoint_insert_seq
                      << " at " << real_offset
                      << " -- post-checkpoint write, dropping";
            free_leaked_node(accounted_size);
            ++skipped;
            return;
        }

        std::string key(header.key_len, '\0');
        iovec key_iov = {key.data(), static_cast<size_t>(header.key_len)};
        auto key_res = data_file_->vector_read(
            &key_iov, 1, real_offset + RecordHeader::SIZE);
        if (!key_res ||
            key_res.value() != static_cast<size_t>(header.key_len)) {
            LOG(ERROR) << "[Recover] Failed to read key at " << real_offset;
            free_leaked_node(accounted_size);
            ++skipped;
            return;
        }

        // Integrity check, only for checksummed records: stream the value
        // in chunks and verify the CRC-32C over header-prefix + key +
        // value.  This rejects torn writes whose header survived the
        // crash but whose tail is stale or zero-filled.  Unchecksummed
        // records (kFlagHasCrc clear, e.g. written with CRC disabled or
        // by a DMA writer) skip the value scan entirely: they are trusted
        // via the checkpoint's seq guard alone, and recovery stays
        // O(header + key) for them.
        if (header.HasCrc()) {
            Crc32c crc;
            crc.Extend(hdr_buf, RecordHeader::PREFIX_SIZE);
            crc.Extend(key.data(), key.size());
            {
                constexpr size_t kCrcChunkSize = 1 << 20;  // 1MB
                chunk_buf.resize(
                    std::min<uint64_t>(header.value_len, kCrcChunkSize));
                uint64_t remaining = header.value_len;
                uint64_t value_offset =
                    real_offset +
                    RecordHeader::ValueOffsetInRecord(header.key_len);
                bool read_failed = false;
                while (remaining > 0) {
                    const size_t chunk =
                        std::min<uint64_t>(remaining, chunk_buf.size());
                    iovec value_iov = {chunk_buf.data(), chunk};
                    auto value_res =
                        data_file_->vector_read(&value_iov, 1, value_offset);
                    if (!value_res || value_res.value() != chunk) {
                        LOG(ERROR) << "[Recover] Failed to read value at "
                                   << real_offset;
                        read_failed = true;
                        break;
                    }
                    crc.Extend(chunk_buf.data(), chunk);
                    value_offset += chunk;
                    remaining -= chunk;
                }
                if (read_failed) {
                    free_leaked_node(accounted_size);
                    ++skipped;
                    return;
                }
            }
            if (crc.Final() != header.crc32) {
                LOG(ERROR) << "[Recover] CRC mismatch at " << real_offset
                           << " (stored " << header.crc32 << ", computed "
                           << crc.Final() << ") -- torn or stale record";
                free_leaked_node(accounted_size);
                ++skipped;
                return;
            }
        }

        // Duplicate resolution BEFORE constructing any handle: a failed
        // emplace would have moved allocation_ptr into a discarded
        // temporary, freeing the very extent we might need to keep.
        // Note: ObjectEntry.fifo_seq temporarily carries the record's seq
        // for this comparison; RestoreAndRepairFifoIndex overwrites it
        // with the persisted (or repaired) FIFO seq later.
        size_t shard_idx = ShardForKey(key);
        auto& shard_map = shards_[shard_idx].map;
        auto existing = shard_map.find(key);
        if (existing != shard_map.end() &&
            header.seq <= existing->second.fifo_seq) {
            // Duplicate key (two extents were both marked used at the
            // checkpoint, e.g. an overwrite whose old extent was pinned
            // by a reader) and the already-inserted record is the newer
            // version.  Free this older extent via RAII.
            LOG(INFO) << "[Recover] Duplicate key " << key << " at "
                      << real_offset << " (seq " << header.seq
                      << ") is older than existing record at "
                      << existing->second.offset << " (seq "
                      << existing->second.fifo_seq
                      << ") -- kept existing, freed duplicate (RAII)";
            free_leaked_node(accounted_size);
            ++skipped;
            return;
        }

        auto handle = allocator_->createHandleAtNode(node_index, real_offset,
                                                     accounted_size);
        if (!handle.has_value()) {
            LOG(ERROR) << "[Recover] createHandleAtNode failed for " << key
                       << " at " << real_offset;
            free_leaked_node(accounted_size);
            ++skipped;
            return;
        }

        auto allocation_ptr = std::make_shared<RefCountedAllocationHandle>(
            std::move(handle.value()));

        if (existing != shard_map.end()) {
            // The new record is the newer version: replace the entry.
            // The replaced handle frees the older extent via RAII with
            // its own exact requested size.
            LOG(INFO) << "[Recover] Duplicate key " << key << " at "
                      << real_offset << " (seq " << header.seq
                      << ") replaces older record at "
                      << existing->second.offset << " (seq "
                      << existing->second.fifo_seq << ")";
            const int64_t size_delta =
                static_cast<int64_t>(accounted_size) -
                static_cast<int64_t>(existing->second.total_size);
            existing->second =
                ObjectEntry(real_offset, static_cast<uint32_t>(accounted_size),
                            header.value_len, std::move(allocation_ptr),
                            /*fifo_seq=*/header.seq);
            total_size_.fetch_add(size_delta, std::memory_order_relaxed);
            ++rebuilt;
            return;
        }

        shard_map.emplace(
            key, ObjectEntry(real_offset, static_cast<uint32_t>(accounted_size),
                             header.value_len, std::move(allocation_ptr),
                             /*fifo_seq=*/header.seq));

        total_size_.fetch_add(static_cast<int64_t>(accounted_size),
                              std::memory_order_relaxed);
        total_keys_.fetch_add(1, std::memory_order_relaxed);
        ++rebuilt;
    });

    LOG(INFO) << "[Recover] RebuildShardMaps: " << rebuilt << " keys rebuilt, "
              << skipped << " skipped (corrupt)";
    if (rebuilt == 0) {
        LOG(WARNING) << "[Recover] No records recovered -- data file "
                        "may be empty or corrupt";
    }
}

//-----------------------------------------------------------------------------
// RestoreAndRepairFifoIndex
//-----------------------------------------------------------------------------

void OffsetAllocatorStorageBackend::RestoreAndRepairFifoIndex(
    const OffsetAllocatorPersistedMetadata& meta) {
    uint64_t max_seq = meta.insert_seq;
    for (const auto& [seq, _] : meta.fifo_entries) {
        max_seq = std::max(max_seq, seq);
    }
    insert_seq_.store(max_seq + 1, std::memory_order_relaxed);

    {
        MutexLocker ev(&eviction_mutex_);
        fifo_index_.clear();
        std::unordered_set<std::string> fifo_keys;

        // Phase A: restore from persisted entries
        for (const auto& [seq, key] : meta.fifo_entries) {
            if (seq >= meta.insert_seq) {
                LOG(WARNING) << "[Recover] seq " << seq << " >= insert_seq "
                             << meta.insert_seq << " -- skipping";
                continue;
            }
            size_t shard_idx = ShardForKey(key);
            SharedMutexLocker lk(&shards_[shard_idx].mutex);
            auto it = shards_[shard_idx].map.find(key);
            if (it == shards_[shard_idx].map.end()) {
                LOG(WARNING) << "[Recover] key " << key
                             << " not in shard map -- skipping";
                continue;
            }
            if (fifo_index_.count(seq)) {
                LOG(WARNING) << "[Recover] Duplicate seq " << seq
                             << " -- deferred to Phase B";
                continue;
            }
            fifo_index_[seq] = key;
            fifo_keys.insert(key);
            it->second.fifo_seq = seq;
        }

        // Phase B: repair -- assign new seq to any shard-map entry
        // not yet in the FIFO index
        for (size_t s = 0; s < kNumShards; ++s) {
            SharedMutexLocker lk(&shards_[s].mutex);
            for (auto& [key, entry] : shards_[s].map) {
                if (!fifo_keys.count(key)) {
                    uint64_t new_seq =
                        insert_seq_.fetch_add(1, std::memory_order_relaxed);
                    entry.fifo_seq = new_seq;
                    fifo_index_[new_seq] = key;
                    fifo_keys.insert(key);
                }
            }
        }

        // Phase C: delete evicted keys that were resurrected
        for (const auto& key : meta.evicted_keys_this_batch) {
            size_t shard_idx = ShardForKey(key);
            SharedMutexLocker lk(&shards_[shard_idx].mutex);
            auto it = shards_[shard_idx].map.find(key);
            if (it != shards_[shard_idx].map.end()) {
                total_size_.fetch_sub(
                    static_cast<int64_t>(it->second.total_size),
                    std::memory_order_relaxed);
                total_keys_.fetch_sub(1, std::memory_order_relaxed);
                fifo_index_.erase(it->second.fifo_seq);
                shards_[shard_idx].map.erase(it);
            }
        }
    }

    LOG(INFO) << "[Recover] FIFO index restored: " << fifo_index_.size()
              << " entries";
}

//-----------------------------------------------------------------------------
// TryRecoverFromMetadata
//-----------------------------------------------------------------------------

OffsetAllocatorStorageBackend::RecoveryResult
OffsetAllocatorStorageBackend::TryRecoverFromMetadata() {
    try {
        namespace fs = std::filesystem;

        struct FallbackGuard {
            std::atomic<int64_t>& ctr;
            bool disarmed = false;
            FallbackGuard(std::atomic<int64_t>& c) : ctr(c) {}
            ~FallbackGuard() {
                if (!disarmed) ctr.fetch_add(1, std::memory_order_relaxed);
            }
            void disarm() { disarmed = true; }
        } fallback_guard(metadata_load_fallbacks_);

        std::string meta_path = GetMetaFilePath();
        std::string tmp_path = meta_path + ".tmp";
        std::error_code ec_tmp, ec_meta;

        // Clean up stale tmp
        if (fs::exists(tmp_path, ec_tmp)) {
            if (!fs::exists(meta_path, ec_meta)) {
                fs::remove(tmp_path, ec_tmp);
                LOG(INFO) << "Orphaned .meta.tmp cleaned up";
                fallback_guard.disarm();
                return RecoveryResult::kNoMeta;
            }
            fs::remove(tmp_path, ec_tmp);
        }

        if (!fs::exists(meta_path, ec_meta)) {
            fallback_guard.disarm();
            return RecoveryResult::kNoMeta;
        }

        LOG(INFO) << "Recovery path: " << meta_path << " found";

        // Load metadata.  An open failure here (e.g. fd exhaustion,
        // permission change) is transient: the meta file exists and may
        // be perfectly fine, so it must not trigger a cache-wiping fresh
        // start.  Parse/validation failures mean the meta is unusable.
        auto meta_result = LoadMetadata();
        if (!meta_result) {
            if (meta_result.error() == ErrorCode::FILE_OPEN_FAIL) {
                LOG(ERROR) << "LoadMetadata could not open " << meta_path
                           << " -- transient error, keeping persisted data";
                fallback_guard.disarm();
                return RecoveryResult::kTransientError;
            }
            LOG(ERROR) << "LoadMetadata failed, falling back to fresh start";
            return RecoveryResult::kCorrupt;
        }
        OffsetAllocatorPersistedMetadata meta = std::move(meta_result.value());

        // Deserialize allocator into local shared_ptr; only move to
        // member on full success
        std::shared_ptr<offset_allocator::OffsetAllocator> alloc;
        try {
            const auto* data = reinterpret_cast<const SerializedByte*>(
                meta.allocator_state.data());
            std::vector<SerializedByte> alloc_buf(
                data, data + meta.allocator_state.size());
            alloc =
                deserialize_from<offset_allocator::OffsetAllocator>(alloc_buf);
        } catch (const std::bad_alloc& e) {
            LOG(ERROR) << "Allocator deserialization OOM: " << e.what()
                       << " -- transient error, keeping persisted data";
            fallback_guard.disarm();
            return RecoveryResult::kTransientError;
        } catch (const std::exception& e) {
            LOG(ERROR) << "Allocator deserialization threw: " << e.what()
                       << " -- fresh start";
            return RecoveryResult::kCorrupt;
        }
        if (!alloc) {
            LOG(ERROR) << "Allocator deserialization returned null"
                          " -- fresh start";
            return RecoveryResult::kCorrupt;
        }

        // Verify capacity match
        {
            auto metrics = alloc->get_metrics();
            if (static_cast<uint64_t>(metrics.capacity) != capacity_) {
                LOG(WARNING) << "Allocator capacity mismatch: serialized "
                             << metrics.capacity << " vs current " << capacity_
                             << ". total_size_limit may have changed; "
                                "falling back to fresh start.";
                return RecoveryResult::kCorrupt;
            }
        }

        // Open data file without truncation
        data_file_path_ = GetDataFilePath();
        (void)::unlink((data_file_path_ + ".reset").c_str());
        int flags = O_CLOEXEC | O_RDWR;
#ifdef USE_URING
        if (file_storage_config_.use_uring) {
            flags |= O_DIRECT;
        }
#endif
        int raw_fd = open(data_file_path_.c_str(), flags, 0644);
        if (raw_fd < 0) {
            const int open_errno = errno;
            LOG(ERROR) << "Failed to open data file: " << data_file_path_
                       << ": " << strerror(open_errno);
            // The meta references data that is genuinely gone: nothing
            // recoverable remains, so a fresh start is appropriate.
            if (open_errno == ENOENT) {
                return RecoveryResult::kCorrupt;
            }
            // Anything else (fd exhaustion, permissions, I/O error) may
            // be transient -- do not wipe the persisted cache for it.
            fallback_guard.disarm();
            return RecoveryResult::kTransientError;
        }
        FdGuard fd_guard(raw_fd);

        // Verify data file size matches capacity_
        struct stat st;
        if (fstat(fd_guard.get(), &st) != 0) {
            LOG(ERROR) << "fstat failed on data file: " << strerror(errno);
            fallback_guard.disarm();
            return RecoveryResult::kTransientError;
        }
        if (static_cast<uint64_t>(st.st_size) != capacity_) {
            LOG(WARNING) << "data file size mismatch: expected " << capacity_
                         << ", got " << st.st_size
                         << " -- falling back to fresh start";
            return RecoveryResult::kCorrupt;
        }

        std::shared_ptr<StorageFile> recovered_data_file;
#ifdef USE_URING
        if (file_storage_config_.use_uring) {
            recovered_data_file = std::make_shared<UringFile>(
                data_file_path_, fd_guard.release(), 32, true);
        } else
#endif
        {
            recovered_data_file = std::make_shared<PosixFile>(
                data_file_path_, fd_guard.release());
        }
        recovered_data_file->SetDeleteOnWriteFail(false);
        std::shared_ptr<GdsFile> recovered_gds_file;
#ifdef STORE_USE_GDS
        recovered_gds_file =
            OpenGdsFileForPath(data_file_path_, data_file_path_);
#endif
        SetBackingHandles(std::move(recovered_data_file),
                          std::move(recovered_gds_file));

        // Move allocator to member only after all checks pass
        allocator_ = std::move(alloc);

        // Clear and rebuild shard maps
        {
            std::vector<std::unique_ptr<SharedMutexLocker>> locks;
            locks.reserve(kNumShards);
            for (size_t i = 0; i < kNumShards; ++i) {
                locks.emplace_back(
                    std::make_unique<SharedMutexLocker>(&shards_[i].mutex));
                shards_[i].map.clear();
            }
        }
        total_size_.store(0, std::memory_order_relaxed);
        total_keys_.store(0, std::memory_order_relaxed);

        RebuildShardMapsFromAllocator(meta.insert_seq);
        RestoreAndRepairFifoIndex(meta);

        fallback_guard.disarm();

        LOG(INFO) << "OffsetAllocatorStorageBackend recovered: "
                  << total_keys_.load() << " keys, " << total_size_.load()
                  << " bytes";
        return RecoveryResult::kRecovered;
    } catch (const std::bad_alloc& e) {
        LOG(ERROR) << "Recovery OOM: " << e.what()
                   << " -- transient error, keeping persisted data";
        return RecoveryResult::kTransientError;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Recovery failed with exception: " << e.what();
        return RecoveryResult::kCorrupt;
    } catch (...) {
        LOG(ERROR) << "Recovery failed with unknown exception";
        return RecoveryResult::kCorrupt;
    }
}

void OffsetAllocatorStorageBackend::EvictToMakeRoom(
    int64_t required_bytes, size_t min_victims,
    const std::unordered_set<std::string>& batch_keys,
    PendingEviction& out_pending, int64_t pending_keys) {
    if (cfg_.eviction_policy == OffsetEvictionPolicy::NONE) return;

    MutexLocker ev(&eviction_mutex_);
    size_t n = 0;

    while (n < cfg_.max_evict_per_offload) {
        int64_t cur_size = total_size_.load(std::memory_order_relaxed);
        int64_t cur_keys = total_keys_.load(std::memory_order_relaxed);
        bool below_bytes = (cur_size + required_bytes <= low_watermark_bytes_);
        bool below_keys = (cur_keys + pending_keys <= low_watermark_keys_);
        // Stop when both byte and key-count watermarks are satisfied
        // and we have met the minimum victim count.
        if (below_bytes && below_keys && n >= min_victims) break;

        if (fifo_index_.empty()) break;

        auto oldest = fifo_index_.begin();
        uint64_t vseq = oldest->first;
        std::string vkey = oldest->second;

        // Skip batch_keys prefix — keys being written in this batch.
        // Do NOT erase their FIFO slots (they may fail allocate() and
        // need the slot to remain in the index for future eviction).
        // Worst-case comparison cost: O(|batch_keys_prefix|), bounded.
        while (oldest != fifo_index_.end() &&
               batch_keys.count(oldest->second)) {
            ++oldest;
        }
        if (oldest == fifo_index_.end()) break;  // all are batch_keys
        vkey = oldest->second;
        vseq = oldest->first;

        size_t shard_idx = ShardForKey(vkey);
        auto& shard = shards_[shard_idx];
        {
            SharedMutexLocker lk(&shard.mutex);
            auto it = shard.map.find(vkey);
            if (it == shard.map.end() || it->second.fifo_seq != vseq) {
                // Orphan slot in fifo_index_: the key is no longer in
                // shard.map, or its fifo_seq was replaced by a newer
                // overwrite.  Overwrites are cleaned up in BatchOffload
                // Step-4 (fifo_index_.erase(old_seq) under the lock),
                // so today this branch is only reachable if a future
                // per-key delete path neglects to also erase from
                // fifo_index_.  Keep the lazy-repair as a defense.
                fifo_index_.erase(oldest);
                metadata_dirty_.store(true, std::memory_order_relaxed);
                ++n;  // counted toward scan budget
                continue;
            }
            // Defensive assertions against double-evict underflow.
            // Precondition: single heartbeat_thread_ serialises offload;
            // if concurrent offload is added, these must be re-evaluated.
            DCHECK_GE(total_size_.load(std::memory_order_relaxed),
                      it->second.total_size);
            DCHECK_GE(total_keys_.load(std::memory_order_relaxed), 1);
            out_pending.objects.emplace_back(vkey, it->second);
            total_size_.fetch_sub(it->second.total_size,
                                  std::memory_order_relaxed);
            total_keys_.fetch_sub(1, std::memory_order_relaxed);
            shard.map.erase(it);
            // NOTE: no eviction tombstone is recorded here.  The
            // eviction only becomes final when the master accepts the
            // notification; if it fails, RestorePreparedEviction rolls
            // the entry back and a tombstone would wrongly delete the
            // still-valid key on recovery.  Tombstones are recorded at
            // commit time in NotifyAndCommitPreparedEviction.
            metadata_dirty_.store(true, std::memory_order_relaxed);
        }
        fifo_index_.erase(oldest);
        ++n;
    }
}

//-----------------------------------------------------------------------------

void OffsetAllocatorStorageBackend::RestorePreparedEviction(
    PendingEviction&& pending) {
    MutexLocker ev(&eviction_mutex_);

    for (auto& [key, entry] : pending.objects) {
        const uint32_t restored_size = entry.total_size;
        const uint64_t restored_seq = entry.fifo_seq;
        auto& shard = shards_[ShardForKey(key)];
        SharedMutexLocker lk(&shard.mutex);

        // BatchOffload's single-writer precondition guarantees that no writer
        // can recreate this key or consume its FIFO sequence while the
        // eviction notification is in flight. Readers do not mutate either
        // index, so both entries must still be absent here.
        const bool map_inserted =
            shard.map.emplace(key, std::move(entry)).second;
        CHECK(map_inserted) << "Failed to restore evicted key: " << key;
        const bool fifo_inserted =
            fifo_index_.emplace(restored_seq, key).second;
        CHECK(fifo_inserted)
            << "Failed to restore FIFO entry for evicted key: " << key;
        total_size_.fetch_add(restored_size, std::memory_order_relaxed);
        total_keys_.fetch_add(1, std::memory_order_relaxed);
    }
    pending.objects.clear();
}

//-----------------------------------------------------------------------------

// Records restart-persistence tombstones for evictions that have become
// final (master notified, or no master to notify).  Must NOT be called
// for evictions that may still be rolled back.
void OffsetAllocatorStorageBackend::RecordEvictionTombstones(
    const PendingEviction& pending) {
    if (cfg_.persist_mode == OffsetPersistMode::kDisabled) return;
    for (const auto& [key, _] : pending.objects) {
        all_evicted_this_batch_.insert(key);
    }
    metadata_dirty_.store(true, std::memory_order_relaxed);
}

tl::expected<void, ErrorCode>
OffsetAllocatorStorageBackend::NotifyAndCommitPreparedEviction(
    const EvictionHandler& eviction_handler, PendingEviction& pending) {
    if (pending.objects.empty()) return {};
    if (!eviction_handler) {
        // No master to notify: dropping the handles commits the eviction
        // locally, so the keys still need tombstones to stay dead across
        // a restart.
        RecordEvictionTombstones(pending);
        pending.objects.clear();
        return {};
    }

    std::vector<std::string> evicted_keys;
    evicted_keys.reserve(pending.objects.size());
    for (const auto& [key, _] : pending.objects) {
        evicted_keys.push_back(key);
    }

    auto notify_result = eviction_handler(evicted_keys);
    if (!notify_result) {
        const ErrorCode error = notify_result.error();
        RestorePreparedEviction(std::move(pending));
        return tl::make_unexpected(error);
    }

    // The master accepted the removal: the eviction is now final, so
    // record the tombstones before dropping the handles.
    RecordEvictionTombstones(pending);
    // Dropping the final metadata references commits the eviction and makes
    // unpinned extents available to the allocator.
    pending.objects.clear();
    return {};
}

//-----------------------------------------------------------------------------

tl::expected<int64_t, ErrorCode> OffsetAllocatorStorageBackend::BatchOffload(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    std::function<ErrorCode(const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas)>
        complete_handler,
    EvictionHandler eviction_handler) {
    return BatchOffloadImpl(batch_object, std::move(complete_handler),
                            std::move(eviction_handler), nullptr);
}

tl::expected<int64_t, ErrorCode> OffsetAllocatorStorageBackend::OffloadStream(
    const std::string& key, uint64_t size, const StreamWriter& writer,
    CompleteHandler complete_handler, EvictionHandler eviction_handler) {
    if (!writer || size == 0 || key.empty() || key.size() > kMaxKeyLen ||
        size > UINT32_MAX - RecordHeader::ValueOffsetInRecord(key.size())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto exists = IsExist(key);
    if (!exists) return tl::make_unexpected(exists.error());
    if (*exists) return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    bool completion_unknown = false;
    CompleteHandler guarded_complete;
    if (complete_handler) {
        guarded_complete = [&](const auto& keys, auto& metadatas) {
            auto code = complete_handler(keys, metadatas);
            completion_unknown = StreamCompletionUnknown(code);
            return code;
        };
    }
    auto result = BatchOffloadImpl(
        {{key, {{nullptr, static_cast<size_t>(size)}}}},
        std::move(guarded_complete), std::move(eviction_handler), &writer);
    if (result && *result != 1)
        result = tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    if (!result && !completion_unknown) {
        auto rollback = RollbackStreamWrite(key);
        if (!rollback) return tl::make_unexpected(rollback.error());
    }
    return result;
}

tl::expected<void, ErrorCode>
OffsetAllocatorStorageBackend::RollbackStreamWrite(const std::string& key) {
    {
        MutexLocker ev_lock(&eviction_mutex_);
        auto& shard = shards_[ShardForKey(key)];
        SharedMutexLocker lock(&shard.mutex);
        auto it = shard.map.find(key);
        if (it == shard.map.end()) return {};
        // Invalidate the durable record before releasing its extent.
        // Even an older checkpoint then rejects this cancelled write.
        FdGuard fd(open(data_file_path_.c_str(), O_RDWR));
        const uint32_t invalid_key_len = UINT32_MAX;
        if (pwrite(fd.get(), &invalid_key_len, sizeof(invalid_key_len),
                   it->second.offset) != sizeof(invalid_key_len) ||
            fdatasync(fd.get()) != 0) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        total_size_.fetch_sub(it->second.total_size, std::memory_order_relaxed);
        total_keys_.fetch_sub(1, std::memory_order_relaxed);
        fifo_index_.erase(it->second.fifo_seq);
        shard.map.erase(it);
        all_evicted_this_batch_.insert(key);
        metadata_dirty_.store(true, std::memory_order_relaxed);
    }
    if (cfg_.persist_mode == OffsetPersistMode::kRelaxed ||
        cfg_.persist_mode == OffsetPersistMode::kStrict) {
        auto saved = SaveMetadata(all_evicted_this_batch_);
        if (!saved) return tl::make_unexpected(saved.error());
    }
    return {};
}

tl::expected<int64_t, ErrorCode>
OffsetAllocatorStorageBackend::BatchOffloadImpl(
    const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
    CompleteHandler complete_handler, EvictionHandler eviction_handler,
    const StreamWriter* writer) {
    // ================================================================
    // SINGLE-WRITER PRECONDITION
    //
    // BatchOffload, EvictToMakeRoom, and the watermark accounting on
    // total_size_ / total_keys_ assume only ONE thread calls
    // BatchOffload at a time (currently guaranteed by FileStorage's
    // single heartbeat_thread_).  The atomics make individual loads
    // and stores atomic, but the read-modify-write sequences are NOT
    // atomic across threads.  If concurrent offload is added, the
    // DCHECK_GE guards in EvictToMakeRoom must also be re-evaluated.
    // ================================================================

    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "Storage backend is not initialized. Call Init() before use.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (batch_object.empty()) {
        LOG(ERROR) << "BatchOffload called with empty batch";
        return tl::make_unexpected(ErrorCode::INVALID_KEY);
    }

    auto enable_offloading_res = IsEnableOffloading();
    if (!enable_offloading_res) {
        return tl::make_unexpected(enable_offloading_res.error());
    }
    if (!enable_offloading_res.value()) {
        return tl::make_unexpected(ErrorCode::KEYS_ULTRA_LIMIT);
    }

    const bool eviction_on =
        (cfg_.eviction_policy != OffsetEvictionPolicy::NONE) &&
        (eviction_handler != nullptr);

    if (cfg_.eviction_policy != OffsetEvictionPolicy::NONE &&
        eviction_handler == nullptr) {
        LOG_FIRST_N(WARNING, 1)
            << "Eviction policy is " << static_cast<int>(cfg_.eviction_policy)
            << " but eviction_handler is null; eviction is disabled. "
               "IsEnableOffloading() will still return true.";
    }

    // Build the set of keys being offloaded in this batch so that
    // EvictToMakeRoom does not evict them.
    std::unordered_set<std::string> batch_keys;
    if (eviction_on) {
        for (const auto& [k, _] : batch_object) batch_keys.insert(k);
    }

    std::vector<std::string> keys;
    std::vector<StorageObjectMetadata> metadatas;
    keys.reserve(batch_object.size());
    metadatas.reserve(batch_object.size());

    // Pin (data_file_, gds_file_) for the whole batch so RemoveAll() cannot
    // split or close them mid-write.
    auto handles = GetBackingHandles();
    auto data_file = std::move(handles.data_file);
    const uint64_t pinned_generation = handles.generation;
    int64_t pending_gds_bytes = 0;
    int64_t pending_gds_keys = 0;
#ifdef STORE_USE_GDS
    auto gds_file = std::move(handles.gds_file);
    struct PendingGdsWrite {
        std::string key;
        uint64_t offset;
        uint64_t alloc_size;
        uint32_t key_len;
        uint32_t value_size;
        uint64_t seq;
        offset_allocator::OffsetAllocationHandle allocation;
        size_t first_io_idx;
        size_t io_count;
    };
    std::vector<PendingGdsWrite> pending_gds_writes;
    std::vector<GdsFile::IoDesc> gds_writes;
#endif

    // Prepared victims are held here until the master accepts their removal.
    // Their allocation handles prevent reuse before notification succeeds.
    PendingEviction pending_eviction;
    std::optional<ErrorCode> stream_error;

    for (const auto& [key, slices] : batch_object) {
        if (slices.empty()) continue;

        if (test_failure_predicate_ && test_failure_predicate_(key)) {
            LOG(INFO) << "[TEST] Injecting failure for key: " << key
                      << " (test failure predicate)";
            continue;
        }

        if (key.size() > kMaxKeyLen) {
            // Recovery rejects key_len above kMaxKeyLen; refuse such keys
            // at write time so they cannot silently vanish on restart.
            LOG(ERROR) << "Key too large for SSD offload: " << key.size()
                       << " bytes (max " << kMaxKeyLen << ")";
            continue;
        }

        uint64_t total_value_size = 0;
        for (const auto& slice : slices) {
            total_value_size += slice.size;
        }
        if (total_value_size > UINT32_MAX) {
            LOG(ERROR) << "Object too large for SSD offload for key: " << key
                       << ", size: " << total_value_size;
            continue;
        }
        uint32_t value_size = static_cast<uint32_t>(total_value_size);

        bool is_gpu_write = false;
#ifdef STORE_USE_GDS
        if (!writer) {
            bool has_device_slice = false;
            bool ptr_classify_error = false;
            for (const auto& slice : slices) {
                const auto kind = GdsFile::ClassifyPointer(slice.ptr);
                // Classified even without GDS so a device slice never reaches
                // the CPU CRC or pwritev.
                // kError never means host: missing GPUs/drivers are kHost.
                if (kind == GdsFile::PointerKind::kError) {
                    ptr_classify_error = true;
                    break;
                }
                if (kind == GdsFile::PointerKind::kDevice) {
                    has_device_slice = true;
                }
            }
            if (ptr_classify_error) {
                LOG(ERROR) << "Failed to classify slice pointer for key: "
                           << key;
                continue;
            }
            if (has_device_slice) {
                // GDS configured but no handle (e.g. RemoveAll() failed to
                // reopen it): stage through host memory below.
                if (gds_file == nullptr && !file_storage_config_.enable_gds) {
                    LOG(ERROR) << "Cannot offload device slices without GDS "
                                  "for key: "
                               << key;
                    continue;
                }
                bool valid_gpu_slices = true;
                for (const auto& slice : slices) {
                    if (slice.ptr == nullptr || slice.size == 0 ||
                        (reinterpret_cast<uintptr_t>(slice.ptr) %
                         GdsFile::kAlignment) != 0 ||
                        (slice.size % GdsFile::kAlignment) != 0 ||
                        GdsFile::ClassifyPointer(slice.ptr) !=
                            GdsFile::PointerKind::kDevice) {
                        valid_gpu_slices = false;
                        break;
                    }
                }
                if (!valid_gpu_slices) {
                    LOG(ERROR) << "GDS GPU write requires 4 KiB-aligned "
                                  "non-empty CUDA device slices for key: "
                               << key;
                    continue;
                }
                is_gpu_write = true;
            }
        }
#endif

        // Stamp every write with a fresh insert_seq_ value: recovery
        // rejects any record stamped at/after the checkpoint's insert_seq
        // (its extent may hold a torn write), so every record must carry
        // one regardless of the eviction mode.  A failed write simply
        // burns a seq; gaps in the sequence are harmless.
        const uint64_t record_seq =
            insert_seq_.fetch_add(1, std::memory_order_relaxed);

        // GPU values skip CPU CRC-32C so the host never reads device memory.
        const bool compute_crc = cfg_.enable_record_crc && !is_gpu_write;
        if (cfg_.enable_record_crc && is_gpu_write) {
            LOG_FIRST_N(WARNING, 1)
                << "OffsetAllocatorStorageBackend: enable_record_crc does not "
                   "cover GPU-sourced GDS records; they carry no CRC-32C and "
                   "recovery does not check their value bytes";
        }
        RecordHeader header{
            .key_len = static_cast<uint32_t>(key.size()),
            .value_len = value_size,
            .seq = record_seq,
            .flags = compute_crc ? RecordHeader::kFlagHasCrc : 0u,
            .crc32 = 0};

        // Aligned layout: header + key + zero padding + value.
        const uint32_t value_padding =
            RecordHeader::ValuePadding(header.key_len);
        uint64_t record_size =
            RecordHeader::RecordSize(header.key_len, header.value_len);

        const uint64_t alloc_size = AllocSizeForRecord(record_size);
        if (alloc_size > UINT32_MAX) {
            LOG(ERROR) << "Record too large for key: " << key
                       << ", record_size=" << record_size;
            continue;
        }

        // Serialize the header; when enabled, the CRC covers the header
        // prefix, the key and the value, and lets recovery detect
        // torn/stale records.
        char hdr_buf[RecordHeader::SIZE];
        header.WritePrefixTo(hdr_buf);
        if (header.HasCrc() && !writer) {
            Crc32c crc;
            crc.Extend(hdr_buf, RecordHeader::PREFIX_SIZE);
            crc.Extend(key.data(), key.size());
            for (const auto& slice : slices) {
                crc.Extend(slice.ptr, slice.size);
            }
            header.crc32 = crc.Final();
        }
        header.WriteTo(hdr_buf);

        // ---- (A) Proactive eviction (watermark-driven) ----
        if (eviction_on) {
            int64_t cur_size = total_size_.load(std::memory_order_relaxed);
            int64_t cur_keys = total_keys_.load(std::memory_order_relaxed);
            bool over_bytes = (cur_size + pending_gds_bytes +
                                   static_cast<int64_t>(alloc_size) >
                               high_watermark_bytes_);
            bool over_keys =
                (cur_keys + pending_gds_keys > high_watermark_keys_);
            if (over_bytes || over_keys) {
                size_t min_v = over_keys ? cfg_.fallback_evict_batch : 0;
                EvictToMakeRoom(
                    pending_gds_bytes + static_cast<int64_t>(alloc_size), min_v,
                    batch_keys, pending_eviction, pending_gds_keys);
            }
        }

        // ---- (B) Notify master of evicted keys BEFORE allocating ----
        // Layer-1 (byte safety): BatchLoad pins extents via shared_ptr,
        // so the allocator cannot re-issue a still-read offset.  Layer-2
        // (master metadata): the master must be told the key's local-disk
        // replica is gone before we reuse its space for a new key.
        // Persistence tombstones for the victims are recorded inside
        // NotifyAndCommitPreparedEviction once the notification succeeds.
        if (eviction_on && !pending_eviction.objects.empty()) {
            auto notify_result = NotifyAndCommitPreparedEviction(
                eviction_handler, pending_eviction);
            if (!notify_result) {
                return tl::make_unexpected(notify_result.error());
            }
        }

        // ---- (C) Allocate ----

        auto allocate_for_write =
            [&]() -> std::optional<offset_allocator::OffsetAllocationHandle> {
            if (!is_gpu_write) {
                return allocator_->allocate(alloc_size);
            }
            constexpr size_t kMaxUnalignedSkips = 16;
            std::vector<offset_allocator::OffsetAllocationHandle> skipped;
            skipped.reserve(kMaxUnalignedSkips);
            std::optional<offset_allocator::OffsetAllocationHandle> first_cand;
            for (size_t attempt = 0; attempt <= kMaxUnalignedSkips; ++attempt) {
                auto cand = allocator_->allocate(alloc_size);
                if (!cand.has_value()) {
                    break;
                }
                if ((cand->address() % kDirectIoAlignment) == 0) {
                    return cand;
                }
                if (!first_cand.has_value()) {
                    first_cand = std::move(cand);
                } else {
                    skipped.push_back(std::move(*cand));
                }
            }
            // No aligned extent (e.g. pool fragmented by pre-GDS records): take
            // an unaligned one and stage through host below.
            return first_cand;
        };

        auto allocation = allocate_for_write();

        // ---- (D) Fallback eviction (nullopt retry loop) ----
        if (!allocation.has_value() && eviction_on) {
            uint64_t prev_largest =
                allocator_->get_metrics().largest_free_region_;
            size_t fallback_total_evicted = 0;
            const size_t kMaxFallbackEvicted = cfg_.max_evict_per_offload;

            while (!allocation.has_value() &&
                   fallback_total_evicted < kMaxFallbackEvicted) {
                EvictToMakeRoom(
                    pending_gds_bytes + static_cast<int64_t>(alloc_size),
                    cfg_.fallback_evict_batch, batch_keys, pending_eviction,
                    pending_gds_keys);
                size_t evicted_this_turn = pending_eviction.objects.size();
                fallback_total_evicted += evicted_this_turn;

                // Notify master of fallback victims before retrying.
                if (!pending_eviction.objects.empty()) {
                    auto notify_result = NotifyAndCommitPreparedEviction(
                        eviction_handler, pending_eviction);
                    if (!notify_result) {
                        return tl::make_unexpected(notify_result.error());
                    }
                }

                uint64_t now_largest =
                    allocator_->get_metrics().largest_free_region_;
                if (evicted_this_turn == 0) break;  // no victims at all
                // Stop if the largest free region did not grow at all.
                // Using `prev_largest` (rather than `prev_largest +
                // record_size / 2`) allows gradual coalescence when
                // many small victims must be evicted for one large
                // allocation.  The `fallback_total_evicted` cap still
                // bounds total eviction per key.
                if (now_largest <= prev_largest) break;
                prev_largest = now_largest;
                allocation = allocate_for_write();
            }
        }

        if (!allocation.has_value()) {
            if (eviction_on) {
                eviction_skips_.fetch_add(1, std::memory_order_relaxed);
                LOG(WARNING) << "Skipping key after eviction attempts: " << key;
                continue;
            } else {
                LOG(ERROR) << "Failed to allocate " << record_size
                           << " bytes for key: " << key
                           << " - stopping processing";
                break;
            }
        }

        uint64_t offset = allocation->address();

        // ---- (E) Disk write ----
        // Shared zero page backing the padding iov: the value region must
        // start at a kValueAlignment boundary within the record, and the
        // gap between key and value is zero-filled.
        static constexpr std::array<char, RecordHeader::kValueAlignment>
            kZeroPadding{};

        std::vector<iovec> iovs;
        iovs.reserve(3 + slices.size());

        iovs.push_back({hdr_buf, static_cast<size_t>(RecordHeader::SIZE)});

        iovs.push_back({const_cast<char*>(key.data()),
                        static_cast<size_t>(header.key_len)});

        if (value_padding > 0) {
            iovs.push_back({const_cast<char*>(kZeroPadding.data()),
                            static_cast<size_t>(value_padding)});
        }

#ifdef STORE_USE_GDS
        std::vector<char> gpu_host_fallback;
        if (is_gpu_write) {
            const uint64_t prefix_len =
                RecordHeader::ValueOffsetInRecord(header.key_len);
            if (gds_file != nullptr && (offset % GdsFile::kAlignment) == 0) {
                // Aligned extent: write the prefix on host and batch the GPU
                // value with cuFile.
                auto hdr_write =
                    data_file->vector_write(iovs.data(), iovs.size(), offset);
                if (!hdr_write || hdr_write.value() != prefix_len) {
                    LOG(ERROR)
                        << "Failed to write GDS record header for key: " << key;
                    continue;
                }
                const size_t first_io_idx = gds_writes.size();
                uint64_t cur_off = offset + prefix_len;
                for (const auto& slice : slices) {
                    gds_writes.push_back(GdsFile::IoDesc{
                        .dev_ptr = slice.ptr,
                        .len = slice.size,
                        .file_offset = static_cast<off_t>(cur_off)});
                    cur_off += slice.size;
                }
                pending_gds_writes.push_back(
                    PendingGdsWrite{.key = key,
                                    .offset = offset,
                                    .alloc_size = alloc_size,
                                    .key_len = header.key_len,
                                    .value_size = value_size,
                                    .seq = record_seq,
                                    .allocation = std::move(allocation.value()),
                                    .first_io_idx = first_io_idx,
                                    .io_count = slices.size()});
                pending_gds_bytes += static_cast<int64_t>(alloc_size);
                pending_gds_keys += 1;
                continue;
            }
            // Unaligned extent: stage GPU slices through host memory.
            LOG_FIRST_N(WARNING, 1)
                << "OffsetAllocatorStorageBackend: unaligned extent offset="
                << offset << " for GPU key " << key
                << "; falling back to host-staged write";
            gpu_host_fallback.resize(value_size);
            size_t dst_off = 0;
            bool copy_ok = true;
            for (const auto& slice : slices) {
                if (!GdsFile::CopyDeviceToHost(
                        gpu_host_fallback.data() + dst_off, slice.ptr,
                        slice.size)) {
                    copy_ok = false;
                    break;
                }
                dst_off += slice.size;
            }
            if (!copy_ok) {
                continue;
            }
            if (cfg_.enable_record_crc) {
                header.flags |= RecordHeader::kFlagHasCrc;
                header.WritePrefixTo(hdr_buf);
                Crc32c crc;
                crc.Extend(hdr_buf, RecordHeader::PREFIX_SIZE);
                crc.Extend(key.data(), key.size());
                crc.Extend(gpu_host_fallback.data(), value_size);
                header.crc32 = crc.Final();
                header.WriteTo(hdr_buf);
            }
            iovs.push_back({gpu_host_fallback.data(), value_size});
        } else
#endif
        {
            for (const auto& slice : slices) {
                iovs.push_back({slice.ptr, slice.size});
            }
        }

        auto write_result =
            writer ? WriteStreamFile(*data_file, iovs, offset, *writer)
                   : data_file->vector_write(iovs.data(), iovs.size(), offset);
        if (write_result && writer && header.HasCrc()) {
            // The fix-up reopens the file by path; hold off RemoveAll() and
            // skip it if the path no longer names the pinned file.
            std::lock_guard<std::mutex> reset_guard(remove_all_mutex_);
            if (backing_generation_.load(std::memory_order_relaxed) !=
                pinned_generation) {
                stream_error = ErrorCode::FILE_WRITE_FAIL;
                break;
            }
            FdGuard crc_fd(open(data_file_path_.c_str(), O_RDWR));
            Crc32c crc;
            crc.Extend(hdr_buf, RecordHeader::PREFIX_SIZE);
            crc.Extend(key.data(), key.size());
            std::array<char, 64 * 1024> buffer;
            uint64_t read_offset =
                offset + RecordHeader::ValueOffsetInRecord(header.key_len);
            uint64_t remaining = value_size;
            while (remaining) {
                size_t n = std::min<uint64_t>(buffer.size(), remaining);
                ssize_t read =
                    pread(crc_fd.get(), buffer.data(), n, read_offset);
                if (read != static_cast<ssize_t>(n)) {
                    write_result =
                        tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                    break;
                }
                crc.Extend(buffer.data(), n);
                remaining -= n;
                read_offset += n;
            }
            if (write_result) {
                header.crc32 = crc.Final();
                header.WriteTo(hdr_buf);
                auto written =
                    pwrite(crc_fd.get(), hdr_buf, sizeof(hdr_buf), offset);
                if (written != sizeof(hdr_buf)) {
                    write_result =
                        tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                }
            }
        }
        if (write_result && writer) {
            auto sync = data_file->datasync();
            if (!sync) write_result = tl::make_unexpected(sync.error());
        }
        if (!write_result) {
            if (writer) {
                stream_error = write_result.error();
                break;
            }
            LOG(ERROR) << "Failed to write record for key: " << key
                       << ", error: " << write_result.error();
            continue;
        }
        if (write_result.value() != record_size) {
            LOG(ERROR) << "Write size mismatch for key: " << key
                       << ", expected: " << record_size
                       << ", got: " << write_result.value();
            continue;
        }

        // ---- (F) Metadata update with FIFO index maintenance ----
        {
            auto allocation_ptr = std::make_shared<RefCountedAllocationHandle>(
                std::move(allocation.value()));
            size_t shard_idx = ShardForKey(key);
            auto& shard = shards_[shard_idx];

            std::optional<MutexLocker> ev_lock;
            if (eviction_on) ev_lock.emplace(&eviction_mutex_);
            SharedMutexLocker shard_lock(&shard.mutex);
            if (backing_generation_.load(std::memory_order_relaxed) !=
                pinned_generation) {
                LOG(WARNING)
                    << "Dropping key written across RemoveAll(): " << key;
                continue;
            }

            auto it = shard.map.find(key);
            int64_t size_delta = static_cast<int64_t>(alloc_size);
            bool is_new_key = (it == shard.map.end());
            // Stamped before the disk write; the record on disk carries
            // the same seq so recovery can order writes against the
            // checkpoint's insert_seq.
            const uint64_t seq = record_seq;

            if (!is_new_key) {
                size_delta -= static_cast<int64_t>(it->second.total_size);
                if (eviction_on) fifo_index_.erase(it->second.fifo_seq);
            }

            shard.map.insert_or_assign(
                key, ObjectEntry(offset, static_cast<uint32_t>(alloc_size),
                                 value_size, std::move(allocation_ptr), seq));
            metadata_dirty_.store(true, std::memory_order_relaxed);
            if (eviction_on) fifo_index_.emplace(seq, key);

            total_size_.fetch_add(size_delta, std::memory_order_relaxed);
            if (is_new_key) {
                total_keys_.fetch_add(1, std::memory_order_relaxed);
            }
        }

        keys.push_back(key);
        metadatas.push_back(
            StorageObjectMetadata{0, static_cast<int64_t>(offset),
                                  static_cast<int64_t>(header.key_len),
                                  static_cast<int64_t>(value_size), ""});
    }

#ifdef STORE_USE_GDS
    // A kStrict DataSync failure drops the GDS keys but still runs the
    // eviction notification and persistence below, like stream_error.
    std::optional<ErrorCode> gds_sync_error;
    if (!pending_gds_writes.empty() && gds_file != nullptr) {
        // No pre-sync needed: GPU values start on a 4 KiB boundary, away from
        // buffered prefixes, and O_DIRECT flushes overlapping dirty pages.
        bool publish_gds = true;
        {
            auto batch_res = gds_file->BatchWrite(gds_writes);
            if (!batch_res) {
                LOG(ERROR) << "GDS BatchWrite failed for "
                           << pending_gds_writes.size()
                           << " object(s), error: " << batch_res.error();
            }
            // Only an O_DIRECT UringFile bypasses the page cache.
            bool host_file_cached = true;
#ifdef USE_URING
            host_file_cached =
                dynamic_cast<UringFile*>(data_file.get()) == nullptr;
#endif
            if (host_file_cached) {
                for (const auto& desc : gds_writes) {
                    if (desc.error == ErrorCode::OK && desc.bytes_done > 0) {
                        gds_file->InvalidatePageCache(desc.file_offset,
                                                      desc.bytes_done);
                    }
                }
            }
            const bool any_gds_written = std::any_of(
                gds_writes.begin(), gds_writes.end(),
                [](const GdsFile::IoDesc& d) { return d.bytes_done > 0; });
            if (any_gds_written &&
                cfg_.persist_mode == OffsetPersistMode::kStrict) {
                auto sync_res = gds_file->DataSync();
                if (!sync_res) {
                    LOG(ERROR)
                        << "GDS DataSync failed after BatchWrite, error: "
                        << sync_res.error();
                    publish_gds = false;
                    gds_sync_error = sync_res.error();
                }
            }
        }
        if (!publish_gds) {
            for (const auto& pw : pending_gds_writes) {
                LOG(ERROR) << "Dropping GDS key after datasync failure: "
                           << pw.key;
            }
        }
        if (publish_gds) {
            for (auto& pw : pending_gds_writes) {
                bool key_ok = true;
                for (size_t i = 0; i < pw.io_count; ++i) {
                    const auto& desc = gds_writes[pw.first_io_idx + i];
                    if (desc.error != ErrorCode::OK ||
                        desc.bytes_done != desc.len) {
                        key_ok = false;
                        break;
                    }
                }
                if (!key_ok) {
                    LOG(ERROR) << "Skipping unpublished GDS key after partial "
                                  "or failed write: "
                               << pw.key;
                    continue;
                }
                {
                    auto allocation_ptr =
                        std::make_shared<RefCountedAllocationHandle>(
                            std::move(pw.allocation));
                    size_t shard_idx = ShardForKey(pw.key);
                    auto& shard = shards_[shard_idx];

                    std::optional<MutexLocker> ev_lock;
                    if (eviction_on) ev_lock.emplace(&eviction_mutex_);
                    SharedMutexLocker shard_lock(&shard.mutex);
                    if (backing_generation_.load(std::memory_order_relaxed) !=
                        pinned_generation) {
                        LOG(WARNING)
                            << "Dropping GDS key written across RemoveAll(): "
                            << pw.key;
                        continue;
                    }

                    auto it = shard.map.find(pw.key);
                    int64_t size_delta = static_cast<int64_t>(pw.alloc_size);
                    bool is_new_key = (it == shard.map.end());
                    if (!is_new_key) {
                        size_delta -=
                            static_cast<int64_t>(it->second.total_size);
                        if (eviction_on) fifo_index_.erase(it->second.fifo_seq);
                    }
                    shard.map.insert_or_assign(
                        pw.key,
                        ObjectEntry(
                            pw.offset, static_cast<uint32_t>(pw.alloc_size),
                            pw.value_size, std::move(allocation_ptr), pw.seq));
                    metadata_dirty_.store(true, std::memory_order_relaxed);
                    if (eviction_on) fifo_index_.emplace(pw.seq, pw.key);

                    total_size_.fetch_add(size_delta,
                                          std::memory_order_relaxed);
                    if (is_new_key) {
                        total_keys_.fetch_add(1, std::memory_order_relaxed);
                    }
                }
                keys.push_back(pw.key);
                metadatas.push_back(StorageObjectMetadata{
                    0, static_cast<int64_t>(pw.offset),
                    static_cast<int64_t>(pw.key_len),
                    static_cast<int64_t>(pw.value_size), ""});
            }
        }
    }
    // Release failed GDS extents before the persistence barrier so they never
    // reach a checkpoint.
    pending_gds_writes.clear();
#endif

    // ---- Post-loop flush: notify master of any evicted keys that
    // were accumulated by the last (possibly allocate-failing) key.
    // This runs BEFORE the persistence barrier so that the trailing
    // victims' tombstones and freed extents are included in this
    // batch's checkpoint; in kStrict mode that keeps the whole batch
    // (writes AND evictions) durable, and avoids serializing victim
    // extents as used only for them to be freed right after.
    if (eviction_on && !pending_eviction.objects.empty()) {
        auto notify_result =
            NotifyAndCommitPreparedEviction(eviction_handler, pending_eviction);
        if (!notify_result) {
            // The eviction was rolled back.  The batch is not
            // checkpointed here (metadata_dirty_ stays set and a later
            // batch will persist it), which is consistent with
            // reporting failure to the caller.
            return tl::make_unexpected(notify_result.error());
        }
    }

    // ---- Persistence barrier (kRelaxed / kStrict) ----
    // Reconstruct set of keys successfully written in this batch
    std::unordered_set<std::string> successfully_written_keys_set(keys.begin(),
                                                                  keys.end());

    const bool persist_enabled =
        (cfg_.persist_mode == OffsetPersistMode::kRelaxed ||
         cfg_.persist_mode == OffsetPersistMode::kStrict);

    // Filter stale tombstones on EVERY persist-enabled batch,
    // regardless of whether a checkpoint is triggered.  If we only
    // filter inside ShouldPersistNow(), a key evicted in batch N
    // and re-written in batch M (when no checkpoint fires) keeps
    // its tombstone in all_evicted_this_batch_.  The NEXT checkpoint
    // would then write the stale tombstone to meta, causing Phase C
    // to delete the valid re-written key on recovery.
    if (persist_enabled && !all_evicted_this_batch_.empty() &&
        !successfully_written_keys_set.empty()) {
        size_t removed = 0;
        for (const auto& k : successfully_written_keys_set) {
            removed += all_evicted_this_batch_.erase(k);
        }
        if (removed > 0) {
            LOG(INFO) << "Cleared " << removed << " stale eviction tombstones";
        }
    }

    if (persist_enabled && metadata_dirty_.load(std::memory_order_relaxed) &&
        ShouldPersistNow()) {
        // data fsync (REQUIRED: ensures metadata points to
        // durable data)
        auto sync_res = data_file->datasync();
        if (!sync_res) {
            auto fails = metadata_consecutive_failures_.fetch_add(
                             1, std::memory_order_relaxed) +
                         1;
            LOG(ERROR) << "datasync failed: "
                       << static_cast<int>(sync_res.error());
            if (fails % 10 == 0) {
                LOG(WARNING) << "Checkpoint datasync " << fails
                             << " consecutive failures (mode="
                             << static_cast<int>(cfg_.persist_mode) << ")";
            }
            if (cfg_.persist_mode == OffsetPersistMode::kStrict) {
                return tl::make_unexpected(sync_res.error());
            }
            // kRelaxed: skip this checkpoint, retry next interval
        } else {
            auto save_res = SaveMetadata(all_evicted_this_batch_);
            if (!save_res) {
                auto fails = metadata_consecutive_failures_.fetch_add(
                                 1, std::memory_order_relaxed) +
                             1;
                // Log every 10th consecutive failure (LOG_FIRST_N
                // counts by call-site, not by content — use LOG(WARNING)).
                if (fails % 10 == 0) {
                    LOG(WARNING) << "Checkpoint " << fails
                                 << " consecutive failures (mode="
                                 << static_cast<int>(cfg_.persist_mode)
                                 << "): " << static_cast<int>(save_res.error());
                }
                if (cfg_.persist_mode == OffsetPersistMode::kStrict) {
                    return tl::make_unexpected(save_res.error());
                }
                // kRelaxed: keep metadata_dirty_=true (DirtyGuard
                // restores it), retry next interval
            } else {
                metadata_consecutive_failures_.store(0,
                                                     std::memory_order_relaxed);
                all_evicted_this_batch_.clear();
                last_persist_time_us_.store(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now().time_since_epoch())
                        .count(),
                    std::memory_order_relaxed);
            }
        }
    }

    // A failed stream can still have committed evictions to checkpoint above.
    if (stream_error) return tl::make_unexpected(*stream_error);
#ifdef STORE_USE_GDS
    if (gds_sync_error) return tl::make_unexpected(*gds_sync_error);
#endif

    // ---- Complete handler ----
    if (complete_handler != nullptr && !keys.empty()) {
        auto error_code = complete_handler(keys, metadatas);
        if (error_code != ErrorCode::OK) {
            if (writer) return tl::make_unexpected(error_code);
            LOG(ERROR) << "Complete handler failed: " << error_code << " - "
                       << keys.size()
                       << " keys were successfully written to disk but "
                          "master was not notified. "
                       << "Master will learn about them via ScanMeta on "
                          "next restart.";
            return tl::make_unexpected(error_code);
        }
    }

    return static_cast<int64_t>(keys.size());
}

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::BatchLoad(
    std::unordered_map<std::string, Slice>& batched_slices) {
    std::unordered_map<std::string, StorageValueSpan> spans;
    spans.reserve(batched_slices.size());
    for (const auto& [key, slice] : batched_slices) {
        spans.emplace(key, StorageValueSpan{0, slice.size, slice});
    }
    auto loaded = ReadOffsetValues(spans, true);
    if (!loaded) return loaded;
    // An O_DIRECT read may have moved the start of a value in its buffer.
    for (const auto& [key, span] : spans) {
        batched_slices.at(key).ptr = span.slice.ptr;
    }
    return {};
}

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::BatchLoadSpans(
    std::unordered_map<std::string, StorageValueSpan>& spans) {
    return ReadOffsetValues(spans, false);
}

struct OffsetAllocatorStorageBackend::ReadPlan {
    std::string key;
    uint64_t offset;           // where the record starts in the data file
    uint32_t value_size;       // size of the whole value
    uint64_t value_offset;     // first value byte wanted
    AllocationPtr allocation;  // Refcounted handle keeps allocation alive
    // Where the wanted bytes go. An O_DIRECT read moves ptr to the first of
    // them.
    Slice dest_slice;
    // Pin (data_file_, gds_file_) so RemoveAll() cannot split or close them
    // during phase 2.
    std::shared_ptr<StorageFile> data_file;
    std::shared_ptr<GdsFile> gds_file;
};

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::CheckRecordHead(
    const ReadPlan& plan, const char* head) {
    const RecordHeader header = RecordHeader::ReadFrom(head);
    if (!header.ValidateAgainstMetadata(plan.value_size)) {
        LOG(ERROR) << "Stored value_len mismatch for key: " << plan.key
                   << ", metadata: " << plan.value_size
                   << ", header: " << header.value_len;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    // As many key bytes were read as the wanted key has. A record whose key
    // has another length fails the length check.
    return header.ValidateKey(
        plan.key, std::string_view(head + RecordHeader::SIZE, plan.key.size()));
}

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::ReadRecord(
    const ReadPlan& plan, std::string& head) {
    const Slice& dest = plan.dest_slice;
    const uint64_t value_start = RecordHeader::ValueOffsetInRecord(
        static_cast<uint32_t>(plan.key.size()));

    if (plan.value_offset == 0) {
        // Header, key, padding and the wanted value bytes are one range of
        // the file.
        head.resize(value_start);
        const iovec iov[2] = {{head.data(), head.size()},
                              {dest.ptr, dest.size}};
        auto read = plan.data_file->vector_read(iov, dest.size > 0 ? 2 : 1,
                                                plan.offset);
        if (!read) {
            LOG(ERROR) << "Failed to read record for key: " << plan.key
                       << ", error: " << read.error();
            return tl::make_unexpected(read.error());
        }
        if (read.value() != head.size() + dest.size) {
            LOG(ERROR) << "Record read size mismatch for key: " << plan.key
                       << ", expected: " << head.size() + dest.size
                       << ", got: " << read.value();
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        return CheckRecordHead(plan, head.data());
    }

    // A window inside the value: it is not next to the header and key.
    head.resize(RecordHeader::SIZE + plan.key.size());
    const iovec head_iov = {head.data(), head.size()};
    auto head_read = plan.data_file->vector_read(&head_iov, 1, plan.offset);
    if (!head_read) {
        LOG(ERROR) << "Failed to read header for key: " << plan.key
                   << ", error: " << head_read.error();
        return tl::make_unexpected(head_read.error());
    }
    if (head_read.value() != head.size()) {
        LOG(ERROR) << "Header read size mismatch for key: " << plan.key;
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    auto checked = CheckRecordHead(plan, head.data());
    if (!checked) return checked;

    const iovec value_iov = {dest.ptr, dest.size};
    auto value_read = plan.data_file->vector_read(
        &value_iov, 1, plan.offset + value_start + plan.value_offset);
    if (!value_read) {
        LOG(ERROR) << "Failed to read value for key: " << plan.key
                   << ", error: " << value_read.error();
        return tl::make_unexpected(value_read.error());
    }
    if (value_read.value() != dest.size) {
        LOG(ERROR) << "Value read size mismatch for key: " << plan.key
                   << ", expected: " << dest.size
                   << ", got: " << value_read.value();
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return {};
}

#ifdef USE_URING
tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::ReadRecordsDirect(
    UringFile& file, const std::vector<ReadPlan*>& plans) {
    // O_DIRECT wants the buffer, the length and the file offset of a read on
    // page boundaries, so whole pages are read, straight into the
    // destination, whose pointer then moves to the first wanted byte. The
    // destination has room for the value rounded up to pages and one page
    // more.
    //
    // That room takes the whole record, header and key included, when the
    // record starts on a page boundary and its key is short, the usual
    // case: one read per record. Otherwise the record is read as two
    // ranges of pages: the pages its header and key are in, into scratch
    // memory, and the pages the wanted bytes are in, into the destination.
    // A record does not always start on a page boundary: the allocator
    // rounds an extent to its own size classes, which are multiples of
    // 4 KiB only from 32 KiB up. When the key then ends in the page the
    // value starts in, that page is read twice, once into each buffer.
    constexpr uint64_t kPage = kDirectIoAlignment;
    const auto round_up = [](uint64_t n) {
        return (n + kPage - 1) / kPage * kPage;
    };

    struct RecordReads {
        // One read brings the whole record into the destination.
        bool whole_record;
        // The read the header and key are in, and where the record starts
        // in its buffer.
        size_t head_read;
        size_t head_shift;
        // The read the wanted value bytes are in, and where the first of
        // them is in its buffer. An empty value has no such read.
        std::optional<size_t> value_read;
        size_t value_shift;
    };

    std::vector<UringFile::ReadDesc> reads;
    std::vector<RecordReads> records;
    reads.reserve(plans.size() * 2);
    records.reserve(plans.size());

    // First the reads into the destinations. A record that also needs a
    // read into scratch memory gets it below, once its size is known.
    size_t scratch_size = 0;
    for (const ReadPlan* plan : plans) {
        const size_t size = plan->dest_slice.size;
        const uint64_t page_shift = plan->offset % kPage;
        const uint64_t head_end =
            page_shift + RecordHeader::SIZE + plan->key.size();
        const uint64_t value_start = RecordHeader::ValueOffsetInRecord(
            static_cast<uint32_t>(plan->key.size()));

        RecordReads record{};
        record.head_shift = page_shift;
        if (size > 0 && plan->value_offset == 0 &&
            round_up(page_shift + value_start + size) <=
                round_up(size) + kPage) {
            record.whole_record = true;
            record.head_read = reads.size();
            record.value_read = reads.size();
            record.value_shift = page_shift + value_start;
            reads.push_back(UringFile::ReadDesc{
                plan->dest_slice.ptr, round_up(record.value_shift + size),
                static_cast<off_t>(plan->offset - page_shift)});
        } else {
            scratch_size += round_up(head_end);
            if (size > 0) {
                const uint64_t value_pos =
                    plan->offset + value_start + plan->value_offset;
                record.value_shift = value_pos % kPage;
                record.value_read = reads.size();
                reads.push_back(UringFile::ReadDesc{
                    plan->dest_slice.ptr, round_up(record.value_shift + size),
                    static_cast<off_t>(value_pos - record.value_shift)});
            }
        }
        records.push_back(record);
    }

    std::unique_ptr<void, decltype(&std::free)> scratch(nullptr, &std::free);
    if (scratch_size > 0) {
        void* raw = nullptr;
        if (int ret = posix_memalign(&raw, kPage, scratch_size); ret != 0) {
            LOG(ERROR) << "Failed to allocate " << scratch_size
                       << " bytes to read record headers: " << strerror(ret);
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        scratch.reset(raw);

        char* head_buffer = static_cast<char*>(raw);
        for (size_t i = 0; i < plans.size(); ++i) {
            RecordReads& record = records[i];
            if (record.whole_record) continue;
            const size_t head_pages = round_up(
                record.head_shift + RecordHeader::SIZE + plans[i]->key.size());
            record.head_read = reads.size();
            reads.push_back(UringFile::ReadDesc{
                head_buffer, head_pages,
                static_cast<off_t>(plans[i]->offset - record.head_shift)});
            head_buffer += head_pages;
        }
    }

    auto read = file.batch_read(reads.data(), static_cast<int>(reads.size()));
    if (!read) {
        LOG(ERROR) << "Failed to read " << plans.size()
                   << " records, error: " << read.error();
        return tl::make_unexpected(read.error());
    }

    for (size_t i = 0; i < plans.size(); ++i) {
        ReadPlan& plan = *plans[i];
        const RecordReads& record = records[i];

        // A read that reaches the end of the file returns fewer bytes than
        // the pages asked for; the record's own bytes must all be there.
        const auto& head = reads[record.head_read];
        if (!head.completed || head.bytes_read < record.head_shift +
                                                     RecordHeader::SIZE +
                                                     plan.key.size()) {
            LOG(ERROR) << "Header read size mismatch for key: " << plan.key;
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        auto checked = CheckRecordHead(
            plan, static_cast<const char*>(head.buf) + record.head_shift);
        if (!checked) return checked;

        if (!record.value_read.has_value()) continue;
        const auto& value = reads[*record.value_read];
        if (!value.completed ||
            value.bytes_read < record.value_shift + plan.dest_slice.size) {
            LOG(ERROR) << "Value read size mismatch for key: " << plan.key
                       << ", expected at least: "
                       << record.value_shift + plan.dest_slice.size
                       << ", got: " << value.bytes_read;
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        plan.dest_slice.ptr =
            static_cast<char*>(plan.dest_slice.ptr) + record.value_shift;
    }
    return {};
}
#endif

#ifdef STORE_USE_GDS
tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::ReadRecordsGds(
    GdsFile& gds_file, const std::vector<ReadPlan*>& plans) {
    std::vector<GdsFile::IoDesc> gds_reads;
    gds_reads.reserve(plans.size());

    // Check headers and keys on host, batched under io_uring, before the GDS
    // batch.
    constexpr uint64_t kPage = kDirectIoAlignment;
    const auto round_up = [](uint64_t n) {
        return (n + kPage - 1) / kPage * kPage;
    };

#ifdef USE_URING
    std::unordered_map<UringFile*, std::vector<size_t>> uring_headers;
    std::vector<bool> header_checked(plans.size(), false);
    for (size_t i = 0; i < plans.size(); ++i) {
        if (auto* uf = dynamic_cast<UringFile*>(plans[i]->data_file.get())) {
            uring_headers[uf].push_back(i);
        }
    }
    for (const auto& [uf, indices] : uring_headers) {
        size_t total_scratch = 0;
        std::vector<size_t> shifts(indices.size());
        std::vector<size_t> page_lens(indices.size());
        for (size_t j = 0; j < indices.size(); ++j) {
            const ReadPlan* plan = plans[indices[j]];
            shifts[j] = plan->offset % kPage;
            page_lens[j] =
                round_up(shifts[j] + RecordHeader::SIZE + plan->key.size());
            total_scratch += page_lens[j];
        }
        std::unique_ptr<void, decltype(&std::free)> scratch(nullptr,
                                                            &std::free);
        void* raw = nullptr;
        if (posix_memalign(&raw, kPage, total_scratch) != 0) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        scratch.reset(raw);
        std::vector<UringFile::ReadDesc> hdr_descs;
        hdr_descs.reserve(indices.size());
        auto* buf = static_cast<char*>(scratch.get());
        for (size_t j = 0; j < indices.size(); ++j) {
            const ReadPlan* plan = plans[indices[j]];
            hdr_descs.push_back(UringFile::ReadDesc{
                buf, page_lens[j],
                static_cast<off_t>(plan->offset - shifts[j])});
            buf += page_lens[j];
        }
        auto hr = uf->batch_read(hdr_descs.data(),
                                 static_cast<int>(hdr_descs.size()));
        if (!hr) {
            return hr;
        }
        for (size_t j = 0; j < indices.size(); ++j) {
            const ReadPlan* plan = plans[indices[j]];
            const auto& d = hdr_descs[j];
            if (!d.completed || d.bytes_read < shifts[j] + RecordHeader::SIZE +
                                                   plan->key.size()) {
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            auto check = CheckRecordHead(
                *plan, static_cast<const char*>(d.buf) + shifts[j]);
            if (!check) {
                return check;
            }
            header_checked[indices[j]] = true;
        }
    }
#endif

    std::string head;
    for (size_t i = 0; i < plans.size(); ++i) {
        const ReadPlan* plan = plans[i];
#ifdef USE_URING
        if (!header_checked[i])
#endif
        {
            const size_t head_len = RecordHeader::SIZE + plan->key.size();
            head.resize(head_len);
            iovec hdr_iov{head.data(), head_len};
            auto hdr_res =
                plan->data_file->vector_read(&hdr_iov, 1, plan->offset);
            if (!hdr_res || hdr_res.value() != head_len) {
                LOG(ERROR)
                    << "GDS ReadRecordsGds failed to read header for key: "
                    << plan->key;
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            auto check = CheckRecordHead(*plan, head.data());
            if (!check) {
                return check;
            }
        }
        if (plan->dest_slice.size == 0) {
            continue;
        }
        const uint64_t value_start = RecordHeader::ValueOffsetInRecord(
            static_cast<uint32_t>(plan->key.size()));
        const uint64_t value_file_off =
            plan->offset + value_start + plan->value_offset;
        if ((value_file_off % GdsFile::kAlignment) != 0 ||
            (plan->dest_slice.size % GdsFile::kAlignment) != 0 ||
            (reinterpret_cast<uintptr_t>(plan->dest_slice.ptr) %
             GdsFile::kAlignment) != 0) {
            // Unaligned records or spans: read into host memory and copy H2D.
            std::vector<char> host_buf(plan->dest_slice.size);
            iovec val_iov{host_buf.data(), host_buf.size()};
            auto val_res =
                plan->data_file->vector_read(&val_iov, 1, value_file_off);
            if (!val_res || val_res.value() != host_buf.size()) {
                LOG(ERROR) << "GDS fallback host read failed for key: "
                           << plan->key;
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            auto copy_res = GdsFile::CopyHostToDevice(
                plan->dest_slice.ptr, host_buf.data(), host_buf.size());
            if (!copy_res) {
                return copy_res;
            }
            continue;
        }
        gds_reads.push_back(
            GdsFile::IoDesc{.dev_ptr = plan->dest_slice.ptr,
                            .len = plan->dest_slice.size,
                            .file_offset = static_cast<off_t>(value_file_off)});
    }

    if (gds_reads.empty()) {
        return {};
    }
    return gds_file.BatchRead(gds_reads);
}
#endif

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::ReadOffsetValues(
    std::unordered_map<std::string, StorageValueSpan>& spans,
    bool require_exact_size) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "Storage backend is not initialized. Call Init() before use.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    // Step 1: Build read plan by copying metadata under shard locks
    // No locks held during actual disk I/O
    std::vector<ReadPlan> read_plans;
    read_plans.reserve(spans.size());

    for (const auto& [key, span] : spans) {
        const Slice& dest_slice = span.slice;
        size_t shard_idx = ShardForKey(key);
        auto& shard = shards_[shard_idx];
        SharedMutexLocker lock(&shard.mutex, /*shared_mode=*/shared_lock);

        // Lookup entry in shard's map
        auto it = shard.map.find(key);
        if (it == shard.map.end()) {
            LOG(ERROR) << "Key not found: " << key;
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }

        const auto& entry = it->second;

        if (span.offset > entry.value_size ||
            dest_slice.size > entry.value_size - span.offset) {
            LOG(ERROR) << "Span out of range for key: " << key
                       << ", offset=" << span.offset
                       << ", length=" << dest_slice.size
                       << ", value_size=" << entry.value_size;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (require_exact_size &&
            (span.offset != 0 || dest_slice.size != entry.value_size)) {
            LOG(ERROR) << "Size mismatch for key: " << key
                       << ", expected: " << entry.value_size
                       << ", got: " << dest_slice.size;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Copy metadata and increment refcount on allocation.
        // This keeps the physical extent alive even if key is evicted.
        // Also pin (data_file_, gds_file_) until phase-2 I/O completes.
        auto handles = GetBackingHandles();
        read_plans.push_back(
            ReadPlan{key, entry.offset, entry.value_size, span.offset,
                     entry.allocation,  // shared_ptr copy, increments refcount
                     dest_slice, std::move(handles.data_file),
                     std::move(handles.gds_file)});

        // Lock released here; allocation + data_file stay alive via shared_ptr
    }

    // Step 2: Perform disk I/O without holding any locks
    // Allocations and data file are kept alive by shared_ptr refs in read_plans
    //
    // Where the bytes of a record are is known before any of them is read.
    // The index gives the record offset and the value size, and a record
    // that passes the checks has the wanted key, so the key length, and
    // with it the position of the value, follow from the request. The
    // header and key are therefore read along with the value and checked
    // afterwards, so a span read still cannot return bytes of another
    // record.
    //
    // The CRC is NOT verified here: records are CRC-validated once during
    // recovery, and during normal operation a key only becomes visible
    // after its write completed, so the hot read path stays checksum-free.
    std::vector<ReadPlan*> host_plans;
    host_plans.reserve(read_plans.size());
#ifdef STORE_USE_GDS
    std::unordered_map<GdsFile*, std::vector<ReadPlan*>> gds_direct;
    std::vector<ReadPlan*> host_staged;
    for (auto& plan : read_plans) {
        const auto kind = GdsFile::ClassifyPointer(plan.dest_slice.ptr);
        // Classified even without GDS so a host read never targets device
        // memory.
        if (kind == GdsFile::PointerKind::kError) {
            LOG(ERROR) << "Failed to classify destination pointer for key: "
                       << plan.key;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        if (kind == GdsFile::PointerKind::kDevice) {
            if (plan.gds_file != nullptr) {
                gds_direct[plan.gds_file.get()].push_back(&plan);
            } else if (file_storage_config_.enable_gds) {
                // GDS configured but no handle (e.g. RemoveAll() failed to
                // reopen it): mirror BatchStore and stage through host memory.
                host_staged.push_back(&plan);
            } else {
                LOG(ERROR) << "Cannot load into CUDA device buffer without "
                              "GDS for key: "
                           << plan.key;
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            }
        } else {
            host_plans.push_back(&plan);
        }
    }
    for (const auto& [gds_file, plans] : gds_direct) {
        auto read = ReadRecordsGds(*gds_file, plans);
        if (!read) return read;
    }
    {
        std::string staged_head;
        std::vector<char> host_buf;
        for (const ReadPlan* plan : host_staged) {
            // Same plan, so the pinned backing file and header check are kept.
            ReadPlan staged = *plan;
            host_buf.resize(plan->dest_slice.size);
            staged.dest_slice.ptr = host_buf.data();
            auto read = ReadRecord(staged, staged_head);
            if (!read) return read;
            auto copy = GdsFile::CopyHostToDevice(
                plan->dest_slice.ptr, host_buf.data(), host_buf.size());
            if (!copy) {
                LOG(ERROR) << "Host-staged H2D copy failed for key: "
                           << plan->key;
                return copy;
            }
        }
    }
#else
    for (auto& plan : read_plans) host_plans.push_back(&plan);
#endif

    std::vector<ReadPlan*> one_by_one;
#ifdef USE_URING
    // Records in an io_uring file go out together, per file: a concurrent
    // RemoveAll() can leave the plans of one call on two files.
    std::unordered_map<UringFile*, std::vector<ReadPlan*>> direct;
    for (ReadPlan* plan : host_plans) {
        auto* uring_file = dynamic_cast<UringFile*>(plan->data_file.get());
        const bool page_aligned =
            reinterpret_cast<uintptr_t>(plan->dest_slice.ptr) %
                kDirectIoAlignment ==
            0;
        if (uring_file != nullptr && page_aligned) {
            direct[uring_file].push_back(plan);
        } else {
            one_by_one.push_back(plan);
        }
    }
    for (const auto& [uring_file, plans] : direct) {
        auto read = ReadRecordsDirect(*uring_file, plans);
        if (!read) return read;
    }
#else
    one_by_one = std::move(host_plans);
#endif

    std::string head;
    for (const ReadPlan* plan : one_by_one) {
        auto read = ReadRecord(*plan, head);
        if (!read) return read;
    }

    for (const auto& plan : read_plans) {
        spans.at(plan.key).slice.ptr = plan.dest_slice.ptr;
    }

    // read_plans destructor releases all AllocationPtr references
    // Physical extents freed only when last reference drops

    return {};
}

//-----------------------------------------------------------------------------

tl::expected<bool, ErrorCode> OffsetAllocatorStorageBackend::IsExist(
    const std::string& key) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "Storage backend is not initialized. Call Init() before use.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    size_t shard_idx = ShardForKey(key);
    auto& shard = shards_[shard_idx];
    SharedMutexLocker lock(&shard.mutex, /*shared_mode=*/shared_lock);
    return shard.map.find(key) != shard.map.end();
}

//-----------------------------------------------------------------------------

tl::expected<bool, ErrorCode>
OffsetAllocatorStorageBackend::IsEnableOffloading() {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "Storage backend is not initialized. Call Init() before use.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    // When eviction is enabled, BatchOffload's EvictToMakeRoom is
    // responsible for making room — do not block offload here.
    if (cfg_.eviction_policy != OffsetEvictionPolicy::NONE) {
        return true;
    }

    // Eviction disabled: keep the original quota-check behavior.
    bool within_size_limit = total_size_.load(std::memory_order_relaxed) <
                             file_storage_config_.total_size_limit;
    bool within_keys_limit = total_keys_.load(std::memory_order_relaxed) <
                             file_storage_config_.total_keys_limit;
    return within_size_limit && within_keys_limit;
}

//-----------------------------------------------------------------------------

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::ScanMeta(
    const std::function<
        ErrorCode(const std::vector<std::string>& keys,
                  std::vector<StorageObjectMetadata>& metadatas)>& handler) {
    if (!initialized_.load(std::memory_order_acquire)) {
        LOG(ERROR)
            << "Storage backend is not initialized. Call Init() before use.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    // V1: Scan only in-memory maps (no disk scanning)
    // Lock all shards to get consistent cross-shard snapshot
    std::vector<std::string> keys;
    std::vector<StorageObjectMetadata> metadatas;

    // Helper function: sends accumulated keys/metadatas to handler and clears
    // buffers Called when batch size reaches scanmeta_iterator_keys_limit to
    // avoid sending all keys at once.
    auto flush = [&]() -> tl::expected<void, ErrorCode> {
        if (keys.empty()) return {};
        auto error_code = handler(keys, metadatas);
        if (error_code != ErrorCode::OK) {
            LOG(ERROR) << "ScanMeta handler failed: " << error_code;
            return tl::make_unexpected(error_code);
        }
        keys.clear();
        metadatas.clear();
        return {};
    };

    {
        std::vector<std::unique_ptr<SharedMutexLocker>> shard_locks;
        shard_locks.reserve(kNumShards);

        // Lock all shards and estimate total size
        size_t estimated_total = 0;
        for (size_t i = 0; i < kNumShards; ++i) {
            shard_locks.emplace_back(std::make_unique<SharedMutexLocker>(
                &shards_[i].mutex, shared_lock));  // Acquire shared (read) lock
            estimated_total += shards_[i].map.size();
        }

        keys.reserve(
            std::min(estimated_total,
                     static_cast<size_t>(
                         file_storage_config_.scanmeta_iterator_keys_limit)));
        metadatas.reserve(
            std::min(estimated_total,
                     static_cast<size_t>(
                         file_storage_config_.scanmeta_iterator_keys_limit)));

        // Scan all shards, calling handler when limit is reached
        for (size_t i = 0; i < kNumShards; ++i) {
            for (const auto& [key, entry] : shards_[i].map) {
                keys.push_back(key);
                metadatas.push_back(StorageObjectMetadata{
                    0,  // bucket_id not used
                    static_cast<int64_t>(entry.offset),
                    // key_size comes from the key itself: total_size also
                    // contains header and alignment padding, so it cannot
                    // be derived arithmetically.
                    static_cast<int64_t>(key.size()),
                    static_cast<int64_t>(entry.value_size), ""});

                // Call handler when batch limit is reached
                if (static_cast<int64_t>(keys.size()) >=
                    file_storage_config_.scanmeta_iterator_keys_limit) {
                    auto flush_result = flush();
                    if (!flush_result) {
                        return flush_result;
                    }
                }
            }
        }
    }  // Release all shard locks

    // Flush remaining keys
    auto flush_result = flush();
    if (!flush_result) {
        return flush_result;
    }

    return {};
}

void OffsetAllocatorStorageBackend::RemoveAll() {
    std::lock_guard<std::mutex> remove_guard(remove_all_mutex_);

    // Build the new inode and GDS handle outside the shard locks so no blocking
    // call runs under them.
    std::shared_ptr<StorageFile> new_data_file;
    std::shared_ptr<GdsFile> new_gds_file;
    std::string tmp_path;
    if (!data_file_path_.empty()) {
        tmp_path = data_file_path_ + ".reset";
        int flags = O_CLOEXEC | O_RDWR | O_CREAT | O_TRUNC;
#ifdef USE_URING
        if (file_storage_config_.use_uring) {
            flags |= O_DIRECT;
        }
#endif
        FdGuard fd_guard(open(tmp_path.c_str(), flags, 0644));
        // Sized to capacity_ like Init(), but sparse: the old file may stay
        // pinned by readers, so do not reserve a second capacity_ of blocks.
        if (fd_guard.get() >= 0 && capacity_ > 0 &&
            ftruncate(fd_guard.get(), capacity_) != 0) {
            LOG(ERROR) << "RemoveAll: failed to size " << tmp_path << ": "
                       << strerror(errno);
            ::close(fd_guard.release());
            (void)::unlink(tmp_path.c_str());
        }
        if (fd_guard.get() >= 0) {
#ifdef USE_URING
            if (file_storage_config_.use_uring) {
                new_data_file = std::make_shared<UringFile>(
                    data_file_path_, fd_guard.release(), 32, true);
            } else
#endif
            {
                new_data_file = std::make_shared<PosixFile>(data_file_path_,
                                                            fd_guard.release());
            }
            if (cfg_.persist_mode != OffsetPersistMode::kDisabled) {
                new_data_file->SetDeleteOnWriteFail(false);
            }
#ifdef STORE_USE_GDS
            if (file_storage_config_.enable_gds) {
                new_gds_file = OpenGdsFileForPath(tmp_path, data_file_path_);
            }
#endif
        } else {
            LOG(ERROR) << "RemoveAll: failed to create replacement data file: "
                       << tmp_path;
        }
    }

    // Swap the inode before taking the shard locks; pinned handles keep reading
    // the old inode.
    bool replaced = data_file_path_.empty();
    if (new_data_file != nullptr) {
        // The new file is sized like the old one, so the old checkpoint would
        // pass recovery's size check against it. Drop the checkpoint first:
        // a restart then starts fresh, and the next checkpoint recreates it.
        if (cfg_.persist_mode != OffsetPersistMode::kDisabled &&
            ::unlink(GetMetaFilePath().c_str()) != 0 && errno != ENOENT) {
            LOG(ERROR) << "RemoveAll: failed to remove checkpoint "
                       << GetMetaFilePath() << ": " << strerror(errno);
        }
        if (::rename(tmp_path.c_str(), data_file_path_.c_str()) == 0) {
            replaced = true;
        } else {
            LOG(ERROR) << "RemoveAll: failed to replace data file "
                       << data_file_path_ << ": " << strerror(errno);
            (void)::unlink(tmp_path.c_str());
            new_gds_file.reset();
            new_data_file.reset();
        }
    }

    // Acquire exclusive locks on all shards to safely clear the maps and
    // reset counters. The single-arg SharedMutexLocker constructor takes
    // exclusive mode (see mutex.h), so map.clear() is safe.
    //
    // If the old inode stays and a checkpoint may vouch for its records, move
    // the entries out instead: their allocations keep the extents from being
    // reissued until the records are invalidated below, outside the locks.
    const bool invalidate_old_records =
        !replaced && cfg_.persist_mode != OffsetPersistMode::kDisabled;
    std::vector<std::unordered_map<std::string, ObjectEntry>> removed_maps;
    if (invalidate_old_records) {
        removed_maps.reserve(kNumShards);
    }
    //
    // Clear fifo_index_ too: stale slots would otherwise use up the eviction
    // scan budget (max_evict_per_offload) once the store refills, and every
    // checkpoint would keep persisting them. insert_seq_ stays monotonic so
    // the recovery seq guard still rejects records older than a checkpoint.
    // eviction_mutex_ goes before the shard mutexes (see storage_backend.h).
    std::optional<MutexLocker> ev_lock(std::in_place, &eviction_mutex_);
    fifo_index_.clear();
    std::vector<std::unique_ptr<SharedMutexLocker>> shard_locks;
    shard_locks.reserve(kNumShards);
    for (size_t i = 0; i < kNumShards; ++i) {
        shard_locks.emplace_back(
            std::make_unique<SharedMutexLocker>(&shards_[i].mutex));
        if (invalidate_old_records) {
            removed_maps.push_back(std::move(shards_[i].map));
        }
        shards_[i].map.clear();
    }
    total_size_.store(0, std::memory_order_relaxed);
    total_keys_.store(0, std::memory_order_relaxed);

    BackingHandles old_handles =
        ResetBackingHandles(std::move(new_data_file), std::move(new_gds_file));
    // The path now names the new file; the old handle must not unlink it.
    if (old_handles.data_file != nullptr) {
        old_handles.data_file->SetDeleteOnWriteFail(false);
    }
    // Without a fresh inode, keep the allocator: extents still pinned by
    // in-flight readers of the old file must not be reissued.
    if (replaced && capacity_ > 0) {
        allocator_ = offset_allocator::OffsetAllocator::create(0, capacity_);
    }

    shard_locks.clear();
    ev_lock.reset();

    if (invalidate_old_records) {
        // Same invalidation as a cancelled write: an unchanged checkpoint
        // then rejects these records on recovery instead of restoring them.
        const uint32_t invalid_key_len = UINT32_MAX;
        FdGuard fd(open(data_file_path_.c_str(), O_RDWR | O_CLOEXEC));
        bool invalidated = fd.get() >= 0;
        for (const auto& map : removed_maps) {
            for (const auto& [key, entry] : map) {
                (void)key;
                if (!invalidated) break;
                invalidated =
                    pwrite(fd.get(), &invalid_key_len, sizeof(invalid_key_len),
                           static_cast<off_t>(entry.offset)) ==
                    static_cast<ssize_t>(sizeof(invalid_key_len));
            }
        }
        if (invalidated && fdatasync(fd.get()) != 0) {
            invalidated = false;
        }
        if (!invalidated) {
            LOG(ERROR) << "RemoveAll: failed to invalidate records in "
                       << data_file_path_ << ": " << strerror(errno)
                       << "; removed keys may reappear after restart";
        }
        removed_maps.clear();
    }
    if (cfg_.persist_mode != OffsetPersistMode::kDisabled) {
        // Checkpoint the now-empty index at the next opportunity.
        metadata_dirty_.store(true, std::memory_order_relaxed);
    }

    old_handles.gds_file.reset();
    old_handles.data_file.reset();
    new_gds_file.reset();
    new_data_file.reset();

    LOG(INFO) << "OffsetAllocatorStorageBackend::RemoveAll: cleared all data";
}

//-----------------------------------------------------------------------------

tl::expected<std::shared_ptr<StorageBackendInterface>, ErrorCode>
CreateStorageBackend(const FileStorageConfig& config) {
    switch (config.storage_backend_type) {
        case StorageBackendType::kBucket: {
            auto bucket_backend_config = BucketBackendConfig::FromEnvironment();
            if (!bucket_backend_config) {
                return tl::make_unexpected(bucket_backend_config.error());
            }
            if (!bucket_backend_config->Validate()) {
                throw std::invalid_argument(
                    "Invalid StorageBackend configuration");
            }
            return std::make_shared<BucketStorageBackend>(
                config, *bucket_backend_config);
        }
        case StorageBackendType::kFilePerKey: {
            auto file_per_key_backend_config =
                FilePerKeyConfig::FromEnvironment();
            if (!file_per_key_backend_config.Validate()) {
                throw std::invalid_argument(
                    "Invalid StorageBackend configuration");
            }
            return std::make_shared<StorageBackendAdaptor>(
                config, file_per_key_backend_config);
        }
        case StorageBackendType::kOffsetAllocator: {
            auto offset_backend_config =
                OffsetAllocatorBackendConfig::FromEnvironment();
            if (!offset_backend_config.Validate()) {
                throw std::invalid_argument(
                    "Invalid OffsetAllocatorBackendConfig");
            }
            return std::make_shared<OffsetAllocatorStorageBackend>(
                config, offset_backend_config);
        }
        case StorageBackendType::kNvmeKv:
            return std::make_shared<NvmeKvStorageBackend>(config);

        case StorageBackendType::kDistributed: {
            auto distributed_config =
                DistributedStorageConfig::FromEnvironment();
            if (!distributed_config.Validate()) {
                throw std::invalid_argument(
                    "Invalid DistributedStorage configuration");
            }
            std::unique_ptr<FileSystemAdapter> fs_adapter;
            std::unique_ptr<ObjectStorageAdapter> object_storage_adapter;
            if (distributed_config.fs_adapter_type == "posix") {
                fs_adapter = std::make_unique<PosixFsAdapter>();
            } else if (distributed_config.fs_adapter_type == "hf3fs") {
#ifdef USE_3FS
                fs_adapter = std::make_unique<Hf3fsAdapter>();
#else
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
#endif
            } else if (distributed_config.fs_adapter_type == "oss") {
#ifdef HAVE_OSS_ADAPTER
                object_storage_adapter =
                    std::make_unique<OssObjectStorageAdapter>(
                        distributed_config.fsdir);
#else
                LOG(ERROR) << "OSS adapter requires libcurl and OpenSSL";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
#endif
            } else if (distributed_config.fs_adapter_type == "s3") {
#ifdef HAVE_S3_ADAPTER
                object_storage_adapter =
                    std::make_unique<S3ObjectStorageAdapter>(
                        distributed_config.fsdir);
#else
                LOG(ERROR) << "S3 adapter requires libcurl and OpenSSL";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
#endif
            } else if (distributed_config.UsesKvcs()) {
                object_storage_adapter =
                    std::make_unique<KvcsObjectStorageAdapter>(
                        distributed_config.object_storage_config_path);
            } else {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return std::make_shared<DistributedStorageBackend>(
                config, distributed_config, std::move(fs_adapter),
                std::move(object_storage_adapter));
        }
        default: {
            LOG(ERROR) << "Unsupported backend type: "
                       << static_cast<int>(config.storage_backend_type);
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
}

}  // namespace mooncake
