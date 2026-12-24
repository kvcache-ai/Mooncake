#include "config/distributed_storage_config.h"

#include <glog/logging.h>
#include <chrono>
#include <filesystem>
#include <limits>
#include <sstream>
#include <string_view>

#include "environ.h"
#include "environment_variables.h"
#include "storage/distributed/dfs_allocator_interface.h"
#include "storage/distributed/hf3fs_kvcache/hf3fs_kvcache_driver.h"

namespace mooncake {
namespace {

bool ValidateEvictionSettings(const DistributedStorageConfig& config) {
    if (config.eviction_low_watermark < 0.0 ||
        config.eviction_low_watermark > 1.0 ||
        config.eviction_high_watermark < 0.0 ||
        config.eviction_high_watermark > 1.0 ||
        config.eviction_low_watermark >= config.eviction_high_watermark) {
        LOG(ERROR) << "DistributedStorageConfig: eviction watermarks must "
                      "satisfy 0 <= low < high <= 1, low="
                   << config.eviction_low_watermark
                   << ", high=" << config.eviction_high_watermark;
        return false;
    }
    if (config.deferred_free_duration.count() < 0) {
        LOG(ERROR) << "DistributedStorageConfig: deferred_free_duration must "
                      "be non-negative, seconds="
                   << config.deferred_free_duration.count();
        return false;
    }
    if (config.eviction_enabled &&
        config.eviction_check_interval.count() <= 0) {
        LOG(ERROR) << "DistributedStorageConfig: eviction_check_interval must "
                      "be positive when eviction is enabled, seconds="
                   << config.eviction_check_interval.count();
        return false;
    }
    return true;
}

}  // namespace

std::optional<DfsAllocatorType> ParseDfsAllocatorType(std::string_view name) {
    if (name == "shard") return DfsAllocatorType::SHARD;
    if (name == "bucket") return DfsAllocatorType::BUCKET;
    return std::nullopt;
}

const char* ToString(DfsAllocatorType type) {
    switch (type) {
        case DfsAllocatorType::SHARD:
            return "shard";
        case DfsAllocatorType::BUCKET:
            return "bucket";
    }
    return "unknown";
}

bool DistributedStorageConfig::Validate() const {
    if (UsesKvcs()) {
        if (!single_tenant) {
            LOG(ERROR) << "DistributedStorageConfig: KVCS currently requires "
                          "single_tenant=true";
            return false;
        }
        if (eviction_check_interval.count() <= 0) {
            LOG(ERROR) << "DistributedStorageConfig: KVCS capacity check "
                          "interval must be positive, seconds="
                       << eviction_check_interval.count();
            return false;
        }
        return ValidateEvictionSettings(*this);
    }
    if (UsesHf3fsKvCache()) {
        if (!single_tenant) {
            LOG(ERROR) << "DistributedStorageConfig: 3FS KVCache currently "
                          "requires single_tenant=true";
            return false;
        }
        if (hf3fs_kvcache_launcher.empty() ||
            !std::filesystem::path(hf3fs_kvcache_launcher).is_absolute()) {
            LOG(ERROR) << "DistributedStorageConfig: 3FS KVCache launcher "
                          "must be an absolute path";
            return false;
        }
        if (!IsValidHf3fsKvCacheTable(hf3fs_kvcache_table)) {
            LOG(ERROR) << "DistributedStorageConfig: 3FS KVCache table name "
                          "must be 1 to 16 bytes and must not contain ':'";
            return false;
        }
        if (hf3fs_kvcache_buffer_bytes == 0 ||
            hf3fs_kvcache_buffer_bytes % 4096 != 0 ||
            hf3fs_kvcache_buffers <= 0) {
            LOG(ERROR) << "DistributedStorageConfig: 3FS KVCache buffers must "
                          "be non-zero and 4096-byte aligned";
            return false;
        }
        if (hf3fs_kvcache_ec_data == 0 ||
            hf3fs_kvcache_ec_data > std::numeric_limits<uint32_t>::max() ||
            hf3fs_kvcache_ec_parity > std::numeric_limits<uint32_t>::max()) {
            LOG(ERROR) << "DistributedStorageConfig: invalid 3FS KVCache EC "
                          "parameters, data="
                       << hf3fs_kvcache_ec_data
                       << ", parity=" << hf3fs_kvcache_ec_parity;
            return false;
        }
        return true;
    }
    if (fsdir.empty()) {
        LOG(ERROR) << "DistributedStorageConfig: fsdir is empty";
        return false;
    }
    if (!std::filesystem::path(fsdir).is_absolute()) {
        LOG(ERROR)
            << "DistributedStorageConfig: fsdir must be an absolute path: "
            << fsdir;
        return false;
    }
    if (fs_adapter_type != "hf3fs" && fs_adapter_type != "posix" &&
        !UsesObjectStorage()) {
        LOG(ERROR) << "DistributedStorageConfig: unsupported fs_adapter_type: "
                   << fs_adapter_type;
        return false;
    }
    if (UsesObjectStorage()) {
        return true;
    }
    const auto parsed_allocator = ParseDfsAllocatorType(allocator_type);
    if (!parsed_allocator) {
        LOG(ERROR) << "DistributedStorageConfig: unsupported allocator_type: "
                   << allocator_type;
        return false;
    }
    // alignment is shared by both allocators.
    if (alignment == 0 || (alignment & (alignment - 1)) != 0) {
        LOG(ERROR) << "DistributedStorageConfig: alignment must be power of 2";
        return false;
    }
    if (*parsed_allocator == DfsAllocatorType::SHARD) {
        if (shard_count <= 0) {
            LOG(ERROR) << "DistributedStorageConfig: shard_count must > 0";
            return false;
        }
        if (shard_capacity == 0) {
            LOG(ERROR) << "DistributedStorageConfig: shard_capacity must > 0";
            return false;
        }
        if (shard_capacity % alignment != 0) {
            LOG(ERROR) << "DistributedStorageConfig: shard_capacity must align";
            return false;
        }
    }
    if (*parsed_allocator == DfsAllocatorType::BUCKET &&
        (bucket_capacity == 0 || bucket_capacity % alignment != 0 ||
         bucket_capacity >
             static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
         max_bucket_count <= 0 ||
         bucket_capacity > std::numeric_limits<uint64_t>::max() /
                               static_cast<uint64_t>(max_bucket_count))) {
        LOG(ERROR) << "DistributedStorageConfig: invalid bucket capacity/count";
        return false;
    }
    if (!single_tenant) {
        LOG(ERROR) << "DistributedStorageConfig: Currently, DFS requires "
                      "single_tenant=true";
        return false;
    }
    return true;
}

bool DistributedStorageConfig::ValidateForAllocator() const {
    if (!Validate()) return false;
    if (UsesObjectStorage()) {
        LOG(ERROR) << "DistributedStorageConfig: DFS allocator requires a "
                      "filesystem adapter";
        return false;
    }

    return ValidateEvictionSettings(*this);
}

DistributedStorageConfig DistributedStorageConfig::FromEnvironment() {
    DistributedStorageConfig config;
    using Variables = DistributedStorageEnvironmentVariables;

    const auto legacy_root_dir =
        Environ::ReadOr(Variables::MOONCAKE_DISTRIBUTED_ROOT_DIR, config.fsdir);
    config.fsdir =
        Environ::ReadOr(Variables::MOONCAKE_DFS_ROOT_DIR, legacy_root_dir);
    if (!std::filesystem::path(config.fsdir).is_absolute()) {
        config.fsdir = std::filesystem::absolute(config.fsdir).string();
    }

    const auto legacy_fs_adapter = Environ::ReadOr(
        Variables::MOONCAKE_DISTRIBUTED_FS_TYPE, config.fs_adapter_type);
    config.fs_adapter_type =
        Environ::ReadOr(Variables::MOONCAKE_DFS_FS_ADAPTER, legacy_fs_adapter);
    config.allocator_type = Environ::ReadOr(Variables::MOONCAKE_DFS_ALLOCATOR,
                                            config.allocator_type);
    config.object_storage_config_path = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_EFC_CONFIG, config.object_storage_config_path);
    config.enable_health_check =
        Environ::ReadOr(Variables::MOONCAKE_DISTRIBUTED_HEALTH_CHECK,
                        config.enable_health_check);
    config.shard_count = Environ::ReadOr(Variables::MOONCAKE_DFS_SHARD_COUNT,
                                         config.shard_count);
    config.shard_capacity = Environ::ReadOr(
        Variables::MOONCAKE_DFS_SHARD_CAPACITY, config.shard_capacity);
    config.bucket_capacity = Environ::ReadOr(
        Variables::MOONCAKE_DFS_BUCKET_CAPACITY, config.bucket_capacity);
    config.max_bucket_count = Environ::ReadOr(
        Variables::MOONCAKE_DFS_MAX_BUCKET_COUNT, config.max_bucket_count);
    config.alignment =
        Environ::ReadOr(Variables::MOONCAKE_DFS_ALIGNMENT, config.alignment);
    config.single_tenant = Environ::ReadOr(
        Variables::MOONCAKE_DFS_SINGLE_TENANT, config.single_tenant);
    config.eviction_enabled = Environ::ReadOr(
        Variables::MOONCAKE_DFS_EVICTION_ENABLED, config.eviction_enabled);

    // GetDouble silently falls back for an empty value; ReadOr<double> emits a
    // warning. Keep the existing diagnostics while this refactor is
    // behavior-preserving.
    config.eviction_high_watermark =
        Environ::GetDouble(Variables::MOONCAKE_DFS_EVICTION_HIGH_WATERMARK.name,
                           config.eviction_high_watermark);
    config.eviction_low_watermark =
        Environ::GetDouble(Variables::MOONCAKE_DFS_EVICTION_LOW_WATERMARK.name,
                           config.eviction_low_watermark);
    config.deferred_free_duration = std::chrono::seconds(Environ::ReadOr(
        Variables::MOONCAKE_DFS_DEFERRED_FREE_SECONDS,
        static_cast<int>(config.deferred_free_duration.count())));
    config.eviction_check_interval = std::chrono::seconds(Environ::ReadOr(
        Variables::MOONCAKE_DFS_EVICTION_CHECK_INTERVAL,
        static_cast<int>(config.eviction_check_interval.count())));
    config.hf3fs_kvcache_launcher =
        Environ::ReadOr(Variables::MOONCAKE_HF3FS_KVCACHE_LAUNCHER,
                        config.hf3fs_kvcache_launcher);
    config.hf3fs_kvcache_table = Environ::ReadOr(
        Variables::MOONCAKE_HF3FS_KVCACHE_TABLE, config.hf3fs_kvcache_table);
    config.hf3fs_kvcache_timeout_us =
        Environ::ReadOr(Variables::MOONCAKE_HF3FS_KVCACHE_TIMEOUT_US,
                        config.hf3fs_kvcache_timeout_us);
    config.hf3fs_kvcache_buffer_bytes =
        Environ::ReadOr(Variables::MOONCAKE_HF3FS_KVCACHE_BUFFER_BYTES,
                        config.hf3fs_kvcache_buffer_bytes);
    config.hf3fs_kvcache_buffers =
        Environ::ReadOr(Variables::MOONCAKE_HF3FS_KVCACHE_BUFFERS,
                        config.hf3fs_kvcache_buffers);
    config.hf3fs_kvcache_ec_data =
        Environ::ReadOr(Variables::MOONCAKE_HF3FS_KVCACHE_EC_DATA,
                        config.hf3fs_kvcache_ec_data);
    config.hf3fs_kvcache_ec_parity =
        Environ::ReadOr(Variables::MOONCAKE_HF3FS_KVCACHE_EC_PARITY,
                        config.hf3fs_kvcache_ec_parity);
    return config;
}

std::string DistributedStorageConfig::FormatStr() const {
    std::ostringstream oss;
    oss << "fsdir=" << fsdir << ", fs_adapter_type=" << fs_adapter_type
        << ", allocator_type=" << allocator_type
        << ", enable_health_check=" << enable_health_check
        << ", shard_count=" << shard_count
        << ", shard_capacity=" << shard_capacity
        << ", bucket_capacity=" << bucket_capacity
        << ", max_bucket_count=" << max_bucket_count
        << ", alignment=" << alignment << ", single_tenant=" << single_tenant
        << ", eviction_enabled=" << eviction_enabled
        << ", eviction_high_watermark=" << eviction_high_watermark
        << ", eviction_low_watermark=" << eviction_low_watermark
        << ", deferred_free_seconds=" << deferred_free_duration.count()
        << ", eviction_check_interval_seconds="
        << eviction_check_interval.count()
        << ", object_storage_config_path=" << object_storage_config_path
        << ", hf3fs_kvcache_launcher=" << hf3fs_kvcache_launcher
        << ", hf3fs_kvcache_table=" << hf3fs_kvcache_table
        << ", hf3fs_kvcache_timeout_us=" << hf3fs_kvcache_timeout_us
        << ", hf3fs_kvcache_buffer_bytes=" << hf3fs_kvcache_buffer_bytes
        << ", hf3fs_kvcache_buffers=" << hf3fs_kvcache_buffers
        << ", hf3fs_kvcache_ec_data=" << hf3fs_kvcache_ec_data
        << ", hf3fs_kvcache_ec_parity=" << hf3fs_kvcache_ec_parity;
    return oss.str();
}

}  // namespace mooncake
