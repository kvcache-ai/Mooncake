// mooncake-store/include/oplog_store.h
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "ha/oplog/oplog_change_notifier.h"
#include "ha/oplog/oplog_manager.h"
#include "common/types.h"

namespace mooncake {

struct OpLogReadProgress {
    uint64_t last_scanned_sequence_id{0};
};

inline std::vector<uint64_t> FindMissingSequenceIds(
    uint64_t start_sequence_id, const std::vector<OpLogEntry>& entries,
    uint64_t last_scanned_sequence_id) {
    std::vector<uint64_t> missing_sequence_ids;
    uint64_t expected_sequence_id = start_sequence_id + 1;
    for (const auto& entry : entries) {
        while (expected_sequence_id < entry.sequence_id) {
            missing_sequence_ids.push_back(expected_sequence_id++);
        }
        expected_sequence_id = entry.sequence_id + 1;
    }
    while (expected_sequence_id <= last_scanned_sequence_id) {
        missing_sequence_ids.push_back(expected_sequence_id++);
    }
    return missing_sequence_ids;
}

// Validate cluster_id for OpLog key prefix construction.
// Returns true if valid or empty; empty is later replaced by
// DEFAULT_CLUSTER_ID.
inline bool NormalizeAndValidateClusterId(std::string& cluster_id) {
    return cluster_id.empty() || IsValidClusterIdComponent(cluster_id);
}

// Abstract interface for OpLog persistent storage.
// Implementations: EtcdOpLogStore, (future) HdfsOpLogStore, etc.
class OpLogStore {
   public:
    virtual ~OpLogStore() = default;
    virtual ErrorCode init() = 0;

    // Write
    virtual ErrorCode write_op_log(const OpLogEntry& entry,
                                   bool sync = true) = 0;

    // Close write admission and wake waiters without waiting for workers.
    // Backends without an async stop keep their existing shutdown behavior.
    virtual void request_stop_writing() {}

    // Request cancellation, clean up pending writes, and wait for workers.
    // Must complete before exporting a demotion handoff or destroying the
    // store.
    virtual void stop_writing() {}

    // Best-effort wait for already admitted async writes to commit.
    virtual OpLogDrainResult drain_writing(uint32_t timeout_ms) {
        (void)timeout_ms;
        return {};
    }

    // Read
    virtual ErrorCode read_op_log(uint64_t sequence_id, OpLogEntry& entry) = 0;
    virtual ErrorCode read_op_log_since(uint64_t start_sequence_id,
                                        size_t limit,
                                        std::vector<OpLogEntry>& entries) = 0;
    virtual ErrorCode read_op_log_since_with_progress(
        uint64_t start_sequence_id, size_t limit,
        std::vector<OpLogEntry>& entries, OpLogReadProgress& progress) {
        progress.last_scanned_sequence_id = start_sequence_id;
        ErrorCode err = read_op_log_since(start_sequence_id, limit, entries);
        if (err == ErrorCode::OK && !entries.empty()) {
            progress.last_scanned_sequence_id = entries.back().sequence_id;
        }
        return err;
    }

    // Sequence ID management
    virtual ErrorCode get_latest_sequence_id(uint64_t& sequence_id) = 0;
    // Return the latest sequence this store instance has locally confirmed as
    // committed. For single-writer/local backends this is equivalent to latest;
    // shared backends may override it to avoid observing another writer's
    // later progress.
    virtual ErrorCode get_local_committed_sequence_id(uint64_t& sequence_id) {
        return get_latest_sequence_id(sequence_id);
    }
    virtual ErrorCode get_max_sequence_id(uint64_t& sequence_id) = 0;
    virtual ErrorCode get_trimmed_sequence_id(uint64_t& sequence_id) {
        sequence_id = 0;
        return ErrorCode::OK;
    }
    virtual ErrorCode update_latest_sequence_id(uint64_t sequence_id) = 0;

    // Advance a writer's local checkpoint after promotion. Backends with a
    // persisted latest watermark may keep it unchanged and advance only their
    // local state, then allow intentional holes up to this checkpoint.
    virtual ErrorCode set_local_committed_sequence_id(uint64_t sequence_id) {
        (void)sequence_id;
        return ErrorCode::OK;
    }

    // Snapshot
    virtual ErrorCode record_snapshot_sequence_id(
        const std::string& snapshot_id, uint64_t sequence_id) = 0;
    virtual ErrorCode get_snapshot_sequence_id(const std::string& snapshot_id,
                                               uint64_t& sequence_id) = 0;

    // Cleanup
    virtual ErrorCode cleanup_op_log_before(uint64_t before_sequence_id) = 0;

    // Create a change notifier for this store.
    // Each backend provides its own notifier (e.g., etcd watch, polling).
    // Returns nullptr if the backend does not support change notification.
    virtual std::unique_ptr<OpLogChangeNotifier> create_change_notifier(
        const std::string& cluster_id, size_t poll_batch_size = 1000) {
        (void)cluster_id;
        (void)poll_batch_size;
        return nullptr;
    }
};

}  // namespace mooncake
