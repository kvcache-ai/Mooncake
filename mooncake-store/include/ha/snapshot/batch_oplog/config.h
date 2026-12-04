#pragma once

#include <optional>
#include <string>

#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "master_config.h"

namespace mooncake {

inline std::optional<std::string> ValidateBatchOpLogSnapshotConfig(
    const MasterConfig& config) {
    if (!config.oplog.enable_snapshot) {
        return std::nullopt;
    }
    if (!config.oplog.enable_oplog) {
        return "enable_oplog_snapshot requires enable_oplog=true";
    }
    if (!config.ha.enable_ha || config.ha.backend_type != "etcd") {
        return "enable_oplog_snapshot requires HA with ha_backend_type=etcd";
    }
    if (config.oplog.snapshot_chunk_object_count == 0) {
        return "snapshot_chunk_object_count must be greater than 0";
    }
    if (config.oplog.prune_chunk_batch_count == 0) {
        return "oplog_prune_chunk_batch_count must be greater than 0";
    }
    if (config.oplog.prune_max_batches_per_second == 0) {
        return "oplog_prune_max_batches_per_second must be greater than 0";
    }
    if (ha::BuildBatchOpLogSnapshotRoot(config.ha.cluster_id).empty()) {
        return "enable_oplog_snapshot requires a valid cluster_id";
    }
    try {
        ParseSnapshotObjectStoreType(config.oplog.snapshot_object_store_type);
    } catch (const std::exception& error) {
        return error.what();
    }
    return std::nullopt;
}

}  // namespace mooncake
