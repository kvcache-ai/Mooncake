#pragma once

#include <optional>
#include <string>

#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "master_config.h"

namespace mooncake {

inline std::optional<std::string> ValidateBatchOpLogSnapshotConfig(
    const MasterConfig& config) {
    if (!config.enable_oplog_snapshot) {
        return std::nullopt;
    }
    if (!config.enable_oplog) {
        return "enable_oplog_snapshot requires enable_oplog=true";
    }
    if (!config.enable_ha || config.ha_backend_type != "etcd") {
        return "enable_oplog_snapshot requires HA with ha_backend_type=etcd";
    }
    if (config.snapshot_chunk_object_count == 0) {
        return "snapshot_chunk_object_count must be greater than 0";
    }
    if (config.oplog_prune_chunk_batch_count == 0) {
        return "oplog_prune_chunk_batch_count must be greater than 0";
    }
    if (config.oplog_prune_max_batches_per_second == 0) {
        return "oplog_prune_max_batches_per_second must be greater than 0";
    }
    if (ha::BuildBatchOpLogSnapshotRoot(config.cluster_id).empty()) {
        return "enable_oplog_snapshot requires a valid cluster_id";
    }
    try {
        ParseSnapshotObjectStoreType(config.snapshot_object_store_type);
    } catch (const std::exception& error) {
        return error.what();
    }
    return std::nullopt;
}

inline std::optional<std::string> ValidateOpLogExternalBodyConfig(
    const MasterConfig& config) {
    if (!config.enable_oplog_external_body) {
        return std::nullopt;
    }
    if (!config.enable_oplog) {
        return "enable_oplog_external_body requires enable_oplog=true";
    }
    if (!config.enable_ha) {
        return "enable_oplog_external_body requires enable_ha=true";
    }
    if (!ValidateOpLogBatchClusterId(config.cluster_id)) {
        return "enable_oplog_external_body requires a valid cluster_id";
    }
    try {
        ParseSnapshotObjectStoreType(config.snapshot_object_store_type);
    } catch (const std::exception& error) {
        return std::string(
                   "enable_oplog_external_body requires valid "
                   "snapshot_object_store_type: ") +
               error.what();
    }
    return std::nullopt;
}

}  // namespace mooncake
