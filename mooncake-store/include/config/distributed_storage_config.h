#pragma once

#include <chrono>
#include <cstdint>
#include <string>

namespace mooncake {

struct DistributedStorageConfig {
    std::string fsdir = "/mnt/3fs/mooncake";
    std::string fs_adapter_type = "hf3fs";
    std::string allocator_type = "shard";
    bool enable_health_check = false;
    int shard_count = 64;
    uint64_t shard_capacity = 4ULL * 1024 * 1024 * 1024;
    uint64_t bucket_capacity = 1ULL * 1024 * 1024 * 1024;
    int64_t max_bucket_count = 64;
    uint64_t alignment = 4096;
    bool single_tenant = true;
    bool eviction_enabled = true;
    double eviction_high_watermark = 0.9;
    double eviction_low_watermark = 0.7;
    std::chrono::seconds deferred_free_duration{30};
    std::chrono::seconds eviction_check_interval{5};
    std::string object_storage_config_path;
    std::string hf3fs_kvcache_launcher;
    std::string hf3fs_kvcache_table;
    uint64_t hf3fs_kvcache_timeout_us = 30000000;
    uint64_t hf3fs_kvcache_buffer_bytes = 64ULL << 20;
    int hf3fs_kvcache_buffers = 4;
    uint64_t hf3fs_kvcache_ec_data = 2;
    uint64_t hf3fs_kvcache_ec_parity = 1;

    bool UsesObjectStorage() const {
        return fs_adapter_type == "oss" || fs_adapter_type == "s3" ||
               fs_adapter_type == "kvcs-lowlevel" ||
               fs_adapter_type == "hf3fs-kvcache";
    }
    bool UsesKvcs() const { return fs_adapter_type == "kvcs-lowlevel"; }
    bool UsesHf3fsKvCache() const {
        return fs_adapter_type == "hf3fs-kvcache";
    }
    bool UsesKeyNativeObjectStorage() const {
        return UsesKvcs() || UsesHf3fsKvCache();
    }

    bool Validate() const;
    bool ValidateForAllocator() const;
    static DistributedStorageConfig FromEnvironment();
    std::string FormatStr() const;
};

}  // namespace mooncake
