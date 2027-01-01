#pragma once

#include <chrono>
#include <cstdint>
#include <string>

namespace mooncake {

// MOONCAKE_DFS_POSIX_O_DIRECT: the posix DFS adapter opens files O_DIRECT.
bool PosixDfsODirectRequested();

// Object alignment of the posix DFS adapter when MOONCAKE_DFS_ALIGNMENT is not
// set, and the unit of its direct I/O. Some filesystems need page-aligned
// direct I/O, so O_DIRECT uses the page size (64 KiB on some arm64 kernels).
// Buffered I/O keeps 4096. Master and clients must agree: set
// MOONCAKE_DFS_ALIGNMENT explicitly when their page sizes differ.
uint64_t DefaultPosixDfsAlignment();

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

    bool UsesObjectStorage() const {
        return fs_adapter_type == "oss" || fs_adapter_type == "s3" ||
               fs_adapter_type == "kvcs-lowlevel";
    }
    bool UsesKvcs() const { return fs_adapter_type == "kvcs-lowlevel"; }

    bool Validate() const;
    bool ValidateForAllocator() const;
    static DistributedStorageConfig FromEnvironment();
    std::string FormatStr() const;
};

}  // namespace mooncake
