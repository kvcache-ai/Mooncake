// mooncake-store/include/oplog_store_factory.h
#pragma once

#include <algorithm>
#include <memory>
#include <string>

#include "ha/oplog/oplog_store.h"
#include "ha/oplog/redis_oplog_limits.h"

namespace mooncake {

enum class OpLogStoreRole {
    WRITER,  // Primary: enable batch_write + batch_update
    READER,  // Standby: read-only
};

enum class OpLogStoreType {
    ETCD,
    LOCAL_FS,
    REDIS,
};

#ifdef STORE_USE_ETCD
static constexpr OpLogStoreType DEFAULT_OP_LOG_STORE_TYPE =
    OpLogStoreType::ETCD;
#else
static constexpr OpLogStoreType DEFAULT_OP_LOG_STORE_TYPE =
    OpLogStoreType::LOCAL_FS;
#endif

// Parse string to OpLogStoreType (case-insensitive).
// Parse string to OpLogStoreType (case-insensitive).
// Returns kDefaultOpLogStoreType for unrecognized strings.
inline OpLogStoreType ParseOpLogStoreType(const std::string& type_str) {
    std::string lower = type_str;
    std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
    if (lower == "localfs" || lower == "local_fs") {
        return OpLogStoreType::LOCAL_FS;
    }
    if (lower == "etcd") {
        return OpLogStoreType::ETCD;
    }
    if (lower == "redis") {
        return OpLogStoreType::REDIS;
    }
    return DEFAULT_OP_LOG_STORE_TYPE;
}

inline std::string OpLogStoreTypeToString(OpLogStoreType type) {
    switch (type) {
        case OpLogStoreType::LOCAL_FS:
            return "localfs";
        case OpLogStoreType::REDIS:
            return "redis";
        case OpLogStoreType::ETCD:
        default:
            return "etcd";
    }
}

// Default configuration values for LocalFS OpLog store
static constexpr const char* DEFAULT_OP_LOG_ROOT_DIR = "/tmp/mooncake_oplog";
static constexpr int DEFAULT_OP_LOG_POLL_INTERVAL_MS = 1000;

class OpLogStoreFactory {
   public:
    /**
     * @brief Create and initialize an OpLogStore instance.
     *
     * The returned instance is fully initialized (Init() has already been
     * called internally). Callers must NOT call Init() again.
     * Returns nullptr if the requested backend is unavailable or
     * initialization fails.
     */
    static std::unique_ptr<OpLogStore> create(
        OpLogStoreType type, const std::string& cluster_id, OpLogStoreRole role,
        const std::string& oplog_root_dir = DEFAULT_OP_LOG_ROOT_DIR,
        int poll_interval_ms = DEFAULT_OP_LOG_POLL_INTERVAL_MS,
        const std::string& password = "", const std::string& username = "",
        int db_index = 0, size_t async_queue_max_entries = 100000,
        const std::string& async_queue_overflow_mode = "reject",
        size_t best_effort_max_retries = 3,
        size_t async_write_batch_size = DEFAULT_REDIS_OP_LOG_WRITE_BATCH_SIZE);
};

}  // namespace mooncake
