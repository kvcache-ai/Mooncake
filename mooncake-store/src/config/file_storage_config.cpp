#include "storage_backend.h"

#include <charconv>
#include <cmath>
#include <filesystem>
#include <limits>
#include <locale>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>

#include "ascii_string.h"
#include "bool_parser.h"
#include "config.h"
#include "config/distributed_storage_config.h"
#include "environ.h"
#include "environment_variables.h"

namespace mooncake {

namespace {

double ParseDiskEvictionRatioOr(const std::string& raw_value,
                                double default_value) {
    if (raw_value.empty()) {
        return default_value;
    }

    std::istringstream stream(raw_value);
    stream.imbue(std::locale::classic());

    double value = 0.0;
    stream >> value;
    if (stream.fail()) {
        return default_value;
    }
    if (!stream.eof() || !std::isfinite(value) || value <= 0.0 || value > 1.0) {
        return default_value;
    }
    return value;
}

// FabricMem host allocations must be 1GiB-aligned. Zero and negative sizes
// are left alone. A positive size that is already a multiple of 1GiB stays
// unchanged; any other positive size rounds up to the next boundary.
int64_t AlignUpToOneGiB(int64_t size) {
    constexpr int64_t kOneGiB = static_cast<int64_t>(kGB);
    if (size <= 0) return size;
    const int64_t remainder = size % kOneGiB;
    if (remainder == 0) return size;
    const int64_t padding = kOneGiB - remainder;
    if (size > std::numeric_limits<int64_t>::max() - padding) return size;
    return size + padding;
}

bool ParseStrictBoolOr(const std::string& raw_value, bool default_value) {
    return TryParseBool(raw_value, {.token_set = BoolTokenSet::kTrueFalse,
                                    .trim_ascii_whitespace = false})
        .value_or(default_value);
}

// MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE is off when unset; an unparsable value
// is ignored with a warning, like MC_STORE_MADV_HUGEPAGE.
bool ParseStagingUseHugepage(const std::string& value) {
    if (value.empty()) return false;
    const std::optional<bool> parsed = TryParseBool(value);
    if (!parsed.has_value()) {
        LOG(WARNING)
            << "Ignoring invalid MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE='"
            << value << "'; accepted values: 1/0, true/false, yes/no, on/off";
        return false;
    }
    return *parsed;
}

}  // namespace

FileStorageConfig FileStorageConfig::FromEnvironment() {
    FileStorageConfig config;
    using Variables = FileStorageEnvironmentVariables;

    const auto storage_backend_descriptor =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR,
                        std::string{"bucket_storage_backend"});

    if (storage_backend_descriptor == "bucket_storage_backend") {
        config.storage_backend_type = StorageBackendType::kBucket;
    } else if (storage_backend_descriptor == "file_per_key_storage_backend") {
        config.storage_backend_type = StorageBackendType::kFilePerKey;
    } else if (storage_backend_descriptor ==
               "offset_allocator_storage_backend") {
        config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    } else if (storage_backend_descriptor == "distributed_storage_backend") {
        config.storage_backend_type = StorageBackendType::kDistributed;
    } else if (storage_backend_descriptor == "nvme_kv_storage_backend") {
        config.storage_backend_type = StorageBackendType::kNvmeKv;
    } else {
        LOG(ERROR) << "Unknown storage backend.";
    }

    config.storage_filepath = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_FILE_STORAGE_PATH, config.storage_filepath);

    config.storage_paths = ResolveOffloadDiskPaths(config.storage_filepath);

    config.local_buffer_size =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES,
                        config.local_buffer_size);
    // FabricMem host allocations must be 1GiB-aligned. Round the resolved
    // size up to that boundary. An aligned size stays unchanged.
    if (globalConfig().ascend_use_fabric_mem) {
        config.local_buffer_size = AlignUpToOneGiB(config.local_buffer_size);
    }
    config.staging_use_hugepage = ParseStagingUseHugepage(Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE, std::string{}));

    config.pinned_restore_arena_size =
        Environ::ReadOr(Variables::MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES,
                        config.pinned_restore_arena_size);

    const auto legacy_scanmeta_iterator_keys_limit =
        Environ::ReadOr(Variables::MOONCAKE_SCANMETA_ITERATOR_KEYS_LIMIT,
                        config.scanmeta_iterator_keys_limit);
    config.scanmeta_iterator_keys_limit = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT,
        legacy_scanmeta_iterator_keys_limit);

    config.total_keys_limit = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT, config.total_keys_limit);

    config.total_size_limit =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES,
                        config.total_size_limit);

    config.heartbeat_interval_seconds =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS,
                        config.heartbeat_interval_seconds);
    const auto busy_poll_interval_ms =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS,
                        config.heartbeat_busy_poll_interval_ms);
    if (busy_poll_interval_ms == 0) {
        LOG(WARNING) << "MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS must > 0; "
                        "using default 100";
    } else {
        config.heartbeat_busy_poll_interval_ms = busy_poll_interval_ms;
    }
    config.reclaim_interval_seconds =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_RECLAIM_INTERVAL_SECONDS,
                        config.reclaim_interval_seconds);
    config.reclaim_cycle_seconds =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_RECLAIM_CYCLE_SECONDS,
                        config.reclaim_cycle_seconds);
    config.client_buffer_gc_interval_seconds = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS,
        config.client_buffer_gc_interval_seconds);

    config.client_buffer_gc_ttl_ms =
        Environ::ReadOr(Variables::MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS,
                        config.client_buffer_gc_ttl_ms);

    const auto enable_disk_watermark_eviction = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION,
        std::string{config.enable_disk_watermark_eviction ? "true" : "false"});
    config.enable_disk_watermark_eviction = ParseStrictBoolOr(
        enable_disk_watermark_eviction, config.enable_disk_watermark_eviction);

    const auto high_watermark_ratio = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO,
        std::string{});
    const auto high_watermark_ratio_or_alias =
        high_watermark_ratio.empty()
            ? Environ::ReadOr(
                  Variables::MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO,
                  std::string{})
            : high_watermark_ratio;
    config.disk_eviction_high_watermark_ratio =
        ParseDiskEvictionRatioOr(high_watermark_ratio_or_alias,
                                 config.disk_eviction_high_watermark_ratio);

    const auto low_watermark_ratio = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO,
        std::string{});
    const auto low_watermark_ratio_or_alias =
        low_watermark_ratio.empty()
            ? Environ::ReadOr(
                  Variables::MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO,
                  std::string{})
            : low_watermark_ratio;
    config.disk_eviction_low_watermark_ratio = ParseDiskEvictionRatioOr(
        low_watermark_ratio_or_alias, config.disk_eviction_low_watermark_ratio);

    const auto legacy_use_uring =
        Environ::ReadOr(Variables::MOONCAKE_USE_URING, std::string{"false"});
    const auto use_uring = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_USE_URING, legacy_use_uring);
    config.use_uring = ParseStrictBoolOr(use_uring, false);

    const auto workers = Environ::ReadOr(
        Variables::MOONCAKE_OFFLOAD_WRITE_WORKERS, std::string{"1"});
    const auto [end, error] =
        std::from_chars(workers.data(), workers.data() + workers.size(),
                        config.offload_write_workers);
    if (error != std::errc{} || end != workers.data() + workers.size()) {
        config.offload_write_workers =
            0;  // Validate() rejects malformed input.
    }

    auto& stream = config.streaming_read;
    const auto& proc_env = Environ::Process();
    if (proc_env.Get(Variables::MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ.name)
            .has_value()) {
        auto parsed_enabled =
            proc_env.GetTyped(Variables::MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ);
        if (parsed_enabled.has_value()) {
            stream.enabled = *parsed_enabled;
        } else {
            LOG(ERROR) << "Invalid MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ; "
                          "disabling local streaming read";
            stream.enabled = false;
        }
    }
    bool invalid_stream_env = false;
    auto read_stream_var = [&]<typename T>(const EnvironmentVariable<T>& var,
                                           T default_value) -> T {
        if (!proc_env.Get(var.name).has_value()) {
            return default_value;
        }
        auto parsed = proc_env.GetTyped(var);
        if (!parsed.has_value()) {
            invalid_stream_env = true;
            return default_value;
        }
        return *parsed;
    };
    const uint64_t slot_bytes =
        read_stream_var(Variables::MOONCAKE_OFFLOAD_STREAM_SLOT_BYTES,
                        uint64_t(stream.slot_bytes));
    if (slot_bytes > std::numeric_limits<size_t>::max()) {
        invalid_stream_env = true;
        stream.slot_bytes = std::numeric_limits<size_t>::max();
    } else {
        stream.slot_bytes = size_t(slot_bytes);
    }
    stream.slots = read_stream_var(Variables::MOONCAKE_OFFLOAD_STREAM_SLOTS,
                                   uint32_t(stream.slots));
    stream.read_workers =
        read_stream_var(Variables::MOONCAKE_OFFLOAD_STREAM_READ_THREADS,
                        uint32_t(stream.read_workers));
    stream.max_outstanding =
        read_stream_var(Variables::MOONCAKE_OFFLOAD_STREAM_MAX_OUTSTANDING,
                        uint32_t(stream.max_outstanding));
    if (stream.enabled &&
        (invalid_stream_env ||
         (config.storage_backend_type == StorageBackendType::kBucket &&
          (config.local_buffer_size <= 0 ||
           !stream.Validate(
               static_cast<uint64_t>(config.local_buffer_size)))))) {
        LOG(ERROR) << "Invalid local streaming read environment configuration; "
                      "disabling MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ";
        stream.enabled = false;
    }

    return config;
}

bool FileStorageConfig::ValidatePath(std::string path) const {
    if (path.empty()) {
        LOG(ERROR) << "FileStorageConfig: storage_filepath is invalid";
        return false;
    }
    namespace fs = std::filesystem;
    // 1. Must be an absolute path
    if (!fs::path(path).is_absolute()) {
        LOG(ERROR)
            << "FileStorageConfig: storage_filepath must be an absolute path: "
            << path;
        return false;
    }

    // 2. Check if the path contains ".." components that could lead to path
    // traversal (static check)
    fs::path p(path);
    for (const auto& component : p) {
        if (component == "..") {
            LOG(ERROR) << "FileStorageConfig: path traversal is not allowed: "
                       << path;
            return false;
        }
    }

    struct stat stat_buf;

    // 3. Use stat() to check if the path exists
    if (::stat(path.c_str(), &stat_buf) != 0) {
        LOG(ERROR) << "FileStorageConfig: storage_filepath does not exist: "
                   << path;
        return false;
    }
    // Path exists — check if it is a directory
    if (!S_ISDIR(stat_buf.st_mode)) {
        LOG(ERROR) << "FileStorageConfig: storage_filepath is not a directory: "
                   << path;
        return false;
    }

    // (Optional) Check write permission
    if (::access(path.c_str(), W_OK) != 0) {
        LOG(ERROR) << "FileStorageConfig: no write permission on directory: "
                   << path;
        return false;
    }

    // 4. Additional security: prevent symlink bypass (optional)
    // Use lstat to avoid automatic dereferencing of symbolic links
    struct stat lstat_buf;
    if (::lstat(path.c_str(), &lstat_buf) == 0) {
        if (S_ISLNK(lstat_buf.st_mode)) {
            LOG(ERROR) << "FileStorageConfig: symbolic link is not allowed: "
                       << path;
            return false;
        }
    }

    return true;
}

bool FileStorageConfig::Validate() const {
    if (offload_write_workers < 1 || offload_write_workers > 16) {
        LOG(ERROR) << "MOONCAKE_OFFLOAD_WRITE_WORKERS must be in [1,16]";
        return false;
    }
    if (offload_write_workers > 1 &&
        (enable_dfs || storage_backend_type != StorageBackendType::kBucket)) {
        LOG(ERROR) << "Parallel offload requires local bucket storage with DFS "
                      "disabled";
        return false;
    }
    if (streaming_read.enabled &&
        storage_backend_type == StorageBackendType::kBucket) {
        if (local_buffer_size <= 0 ||
            !streaming_read.Validate(
                static_cast<uint64_t>(local_buffer_size))) {
            LOG(ERROR) << "Invalid SSD streaming limits or staging arena size";
            return false;
        }
    }
    // storage_filepath may be a comma-separated multi-disk list. ValidatePath
    // stats a single path and would reject the raw list string (stat of
    // "/d0,/d1" is ENOENT), so validate each root on its own. Distributed
    // storage on kvcs resolves its paths through the distributed backend, so
    // keep skipping the local-directory checks there.
    const bool uses_kvcs =
        storage_backend_type == StorageBackendType::kDistributed &&
        DistributedStorageConfig::FromEnvironment().UsesKvcs();
    if (!uses_kvcs) {
        if (TrimAsciiWhitespace(storage_filepath).empty()) {
            LOG(ERROR) << "FileStorageConfig: storage_filepath must not be "
                          "empty";
            return false;
        }
        // Every entry names one disk, so dropping an empty one would silently
        // run on fewer disks than the list has entries.
        const auto paths =
            SplitAsciiList(storage_filepath, ',', /*keep_empty=*/true);
        for (size_t i = 0; i < paths.size(); ++i) {
            if (paths[i].empty()) {
                LOG(ERROR) << "FileStorageConfig: storage_filepath='"
                           << storage_filepath << "' has an empty entry at "
                           << "position " << i;
                return false;
            }
            if (!ValidatePath(std::string(paths[i]))) {
                return false;
            }
        }
    }
    if (total_keys_limit <= 0) {
        LOG(ERROR) << "FileStorageConfig: total_keys_limit must > 0";
        return false;
    }
    if (total_size_limit == 0) {
        LOG(ERROR) << "FileStorageConfig: total_size_limit should not be zero";
        return false;
    }
    if (pinned_restore_arena_size < 0) {
        LOG(ERROR) << "FileStorageConfig: pinned_restore_arena_size must be "
                      "non-negative";
        return false;
    }
    if (heartbeat_interval_seconds <= 0) {
        LOG(ERROR) << "FileStorageConfig: heartbeat_interval_seconds must > 0";
        return false;
    }
    if (heartbeat_busy_poll_interval_ms == 0) {
        LOG(ERROR)
            << "FileStorageConfig: heartbeat_busy_poll_interval_ms must > 0";
        return false;
    }
    if (disk_eviction_low_watermark_ratio <= 0.0 ||
        disk_eviction_low_watermark_ratio > 1.0) {
        LOG(ERROR) << "FileStorageConfig: "
                   << "disk_eviction_low_watermark_ratio must be in (0, 1]";
        return false;
    }
    if (disk_eviction_high_watermark_ratio <= 0.0 ||
        disk_eviction_high_watermark_ratio > 1.0) {
        LOG(ERROR) << "FileStorageConfig: "
                   << "disk_eviction_high_watermark_ratio must be in (0, 1]";
        return false;
    }
    if (disk_eviction_low_watermark_ratio >=
        disk_eviction_high_watermark_ratio) {
        LOG(ERROR) << "FileStorageConfig: "
                   << "disk_eviction_low_watermark_ratio must be lower than "
                   << "disk_eviction_high_watermark_ratio";
        return false;
    }
    return true;
}

}  // namespace mooncake
