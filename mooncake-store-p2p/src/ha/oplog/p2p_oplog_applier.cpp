#include "ha/oplog/p2p_oplog_applier.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>

#include "ha/oplog/oplog_manager.h"
#include "ha/oplog/oplog_store.h"
#include "ha/ha_metric_manager.h"
#include "ha/ha_status.h"
#include "common/types.h"

namespace mooncake {

P2POpLogApplier::P2POpLogApplier(P2PStandbyMetadataStore* p2p_store,
                                 const std::string& cluster_id,
                                 OpLogStore* oplog_store,
                                 size_t max_pending_entries)
    : cluster_id_(cluster_id),
      oplog_store_(oplog_store),
      max_pending_entries_(max_pending_entries),
      p2p_store_(p2p_store) {
    CHECK_GT(max_pending_entries_, 0);
    HAMetricManager::instance().set_standby_degraded(false);
    if (!NormalizeAndValidateClusterId(cluster_id_)) {
        LOG(FATAL) << "Invalid cluster_id for OpLogApplier: '" << cluster_id_
                   << "'. Allowed chars: [A-Za-z0-9_.-/], max_len=128.";
    }

    if (p2p_store_ == nullptr) {
        LOG(FATAL) << "P2POpLogApplier: p2p_store cannot be null";
    }
}

bool P2POpLogApplier::apply_op_log_entry_internal_(const OpLogEntry& entry) {
    if (entry.op_type == OP_TYPE_PUBLISH_ROUTE) {
        return apply_publish_route_(entry);
    } else if (entry.op_type == OP_TYPE_WITHDRAW_ROUTE) {
        return apply_withdraw_route_(entry);
    } else if (entry.op_type == OP_TYPE_MOUNT_SEGMENT) {
        return apply_mount_segment_(entry);
    } else if (entry.op_type == OP_TYPE_UNMOUNT_SEGMENT) {
        return apply_unmount_segment_(entry);
    } else if (entry.op_type == OP_TYPE_REGISTER_CLIENT) {
        return apply_register_client_(entry);
    } else if (entry.op_type == OP_TYPE_UNREGISTER_CLIENT) {
        return apply_unregister_client_(entry);
    } else if (entry.op_type == OP_TYPE_NOOP) {
        return true;
    }
    LOG(ERROR) << "P2POpLogApplier: unsupported operation"
               << ", op_type=" << static_cast<int>(entry.op_type)
               << ", sequence_id=" << entry.sequence_id;
    return false;
}

bool P2POpLogApplier::is_best_effort_op_log_entry_(
    const OpLogEntry& entry) const {
    return IsBestEffortP2POpLog(entry.op_type);
}

bool P2POpLogApplier::is_late_skipped_delete_like_op_log_entry_(
    const OpLogEntry& entry) const {
    // TODO(P2P HA): Add per-replica/segment/client sequence guards so a stale
    // late delete cannot remove newer same-target state after a re-add.
    return entry.op_type == OP_TYPE_WITHDRAW_ROUTE ||
           entry.op_type == OP_TYPE_UNMOUNT_SEGMENT ||
           entry.op_type == OP_TYPE_UNREGISTER_CLIENT;
}

bool P2POpLogApplier::apply_publish_route_(const OpLogEntry& entry) {
    PublishRoutePayload payload;
    if (!DeserializeP2PPayload(entry.payload, payload)) {
        LOG(ERROR)
            << "P2POpLogApplier: failed to deserialize PublishRoutePayload"
            << ", sequence_id=" << entry.sequence_id
            << ", key=" << entry.object_key;
        return false;
    }

    return p2p_store_->publish_route(
        payload.object_key,
        P2PRouteLocation{.client_id = payload.client_id,
                         .segment_id = payload.segment_id},
        payload.size, entry.sequence_id);
}

bool P2POpLogApplier::apply_withdraw_route_(const OpLogEntry& entry) {
    WithdrawRoutePayload payload;
    if (!DeserializeP2PPayload(entry.payload, payload)) {
        LOG(ERROR)
            << "P2POpLogApplier: failed to deserialize WithdrawRoutePayload"
            << ", sequence_id=" << entry.sequence_id
            << ", key=" << entry.object_key;
        return false;
    }

    p2p_store_->withdraw_route(
        payload.object_key, P2PRouteLocation{.client_id = payload.client_id,
                                             .segment_id = payload.segment_id});
    return true;
}

bool P2POpLogApplier::apply_mount_segment_(const OpLogEntry& entry) {
    MountSegmentPayload payload;
    if (!DeserializeP2PPayload(entry.payload, payload)) {
        LOG(ERROR)
            << "P2POpLogApplier: failed to deserialize MountSegmentPayload"
            << ", sequence_id=" << entry.sequence_id
            << ", key=" << entry.object_key;
        return false;
    }

    p2p_store_->mount_segment(payload.client_id, payload.segment);
    return true;
}

bool P2POpLogApplier::apply_unmount_segment_(const OpLogEntry& entry) {
    UnmountSegmentPayload payload;
    if (!DeserializeP2PPayload(entry.payload, payload)) {
        LOG(ERROR)
            << "P2POpLogApplier: failed to deserialize UnmountSegmentPayload"
            << ", sequence_id=" << entry.sequence_id
            << ", key=" << entry.object_key;
        return false;
    }

    p2p_store_->unmount_segment(P2PRouteLocation{
        .client_id = payload.client_id, .segment_id = payload.segment_id});
    return true;
}

bool P2POpLogApplier::apply_register_client_(const OpLogEntry& entry) {
    RegisterClientPayload payload;
    if (!DeserializeP2PPayload(entry.payload, payload)) {
        LOG(ERROR)
            << "P2POpLogApplier: failed to deserialize RegisterClientPayload"
            << ", sequence_id=" << entry.sequence_id
            << ", key=" << entry.object_key;
        return false;
    }

    p2p_store_->register_client(payload.client_id, payload.ip_address,
                                payload.rpc_port, payload.segments);
    return true;
}

bool P2POpLogApplier::apply_unregister_client_(const OpLogEntry& entry) {
    UnregisterClientPayload payload;
    if (!DeserializeP2PPayload(entry.payload, payload)) {
        LOG(ERROR)
            << "P2POpLogApplier: failed to deserialize UnregisterClientPayload"
            << ", sequence_id=" << entry.sequence_id
            << ", key=" << entry.object_key;
        return false;
    }

    p2p_store_->unregister_client(payload.client_id);
    return true;
}

bool P2POpLogApplier::apply_op_log_entry(const OpLogEntry& entry) {
    if (!healthy_.load()) {
        return false;
    }

    // Basic DoS protection: validate key/payload sizes before parsing/applying.
    std::string size_reason;
    if (!OpLogManager::validate_entry_size(entry, &size_reason)) {
        LOG(ERROR) << "OpLogApplier: entry size rejected, sequence_id="
                   << entry.sequence_id << ", key=" << entry.object_key
                   << ", reason=" << size_reason;
        return handle_apply_failure_(entry, "entry size rejected");
    }

    // Verify checksum to detect data corruption or tampering.
    if (!OpLogManager::verify_checksum(entry)) {
        LOG(ERROR)
            << "OpLogApplier: checksum mismatch, sequence_id="
            << entry.sequence_id << ", key=" << entry.object_key
            << ". Possible data corruption or tampering. Discarding entry.";
        HAMetricManager::instance().inc_oplog_checksum_failures();
        return handle_apply_failure_(entry, "checksum mismatch");
    }

    // Global ordering only.
    //
    // IMPORTANT:
    // - Watch callbacks / retries may deliver duplicate or already-applied
    // entries.
    // - Those must be treated as no-op, not as "out-of-order pending",
    // otherwise
    //   pending_entries_ can grow and the applier may appear stuck.
    const uint64_t expected = expected_sequence_id_.load();
    if (IsSequenceOlder(entry.sequence_id, expected)) {
        // Late arrival of a previously-skipped gap entry: apply only if it
        // cannot resurrect old state.
        bool was_skipped = false;
        {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            auto it = skipped_sequence_ids_.find(entry.sequence_id);
            if (it != skipped_sequence_ids_.end()) {
                was_skipped = true;
                skipped_sequence_ids_.erase(it);
            }
        }
        if (was_skipped) {
            if (is_late_skipped_delete_like_op_log_entry_(entry)) {
                if (!apply_op_log_entry_internal_(entry)) {
                    LOG(ERROR)
                        << "OpLogApplier: failed to apply late skipped "
                           "delete-like entry"
                        << ", op_type=" << static_cast<int>(entry.op_type)
                        << ", sequence_id=" << entry.sequence_id
                        << ", key=" << entry.object_key;
                    return handle_apply_failure_(
                        entry, "late skipped delete-like apply failed");
                }
                return true;
            }
            // Publish entries: discard to avoid resurrecting stale state.
            VLOG(2) << "OpLogApplier: discard late skipped entry, op_type="
                    << static_cast<int>(entry.op_type)
                    << ", sequence_id=" << entry.sequence_id
                    << ", key=" << entry.object_key;
            return true;
        }

        VLOG(2) << "OpLogApplier: skip already-applied entry, sequence_id="
                << entry.sequence_id << ", expected=" << expected
                << ", key=" << entry.object_key;
        return true;  // consumed (no-op)
    }
    if (IsSequenceNewer(entry.sequence_id, expected)) {
        // Future entry - store into pending, wait for the gap to be filled.
        std::lock_guard<std::mutex> lock(pending_mutex_);

        if (pending_entries_.size() >= max_pending_entries_) {
            HAStatusManager::instance().record_op_log_pending_rejection(
                entry.sequence_id, expected, pending_entries_.size(),
                max_pending_entries_);
            LOG_EVERY_N(WARNING, 100)
                << "OpLogApplier: pending full, rejected entry sequence_id="
                << entry.sequence_id << ", expected_sequence_id=" << expected
                << ", pending=" << pending_entries_.size()
                << ", capacity=" << max_pending_entries_
                << ", sample_every_n=100";
            return false;
        }

        pending_entries_[entry.sequence_id] = entry;
        HAMetricManager::instance().set_oplog_pending_entries(
            static_cast<int64_t>(pending_entries_.size()));
        VLOG(2) << "OpLogApplier: future entry buffered, sequence_id="
                << entry.sequence_id << ", expected=" << expected
                << ", key=" << entry.object_key
                << ", pending_entries=" << pending_entries_.size();
        return false;
    }

    if (!apply_op_log_entry_internal_(entry)) {
        LOG(ERROR) << "OpLogApplier: unsupported or failed op_type="
                   << static_cast<int>(entry.op_type)
                   << ", sequence_id=" << entry.sequence_id
                   << ", key=" << entry.object_key;
        return handle_apply_failure_(entry, "operation apply failed");
    }

    // Update expected sequence ID
    expected_sequence_id_.store(entry.sequence_id + 1);

    // Update metrics
    if (entry.op_type == OP_TYPE_NOOP) {
        HAMetricManager::instance().inc_oplog_applied_noop_entries();
    } else {
        HAMetricManager::instance().inc_oplog_applied_entries();
    }
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(entry.sequence_id));

    // Try to process pending entries
    process_pending_entries();

    return true;
}

std::string P2POpLogApplier::get_failure_reason() const {
    std::lock_guard<std::mutex> lock(failure_mutex_);
    return failure_reason_;
}

bool P2POpLogApplier::handle_apply_failure_(const OpLogEntry& entry,
                                            const char* reason) {
    if (is_best_effort_op_log_entry_(entry)) {
        HAMetricManager::instance().inc_oplog_best_effort_apply_skipped();
        LOG(ERROR) << "OpLogApplier: skipping best-effort entry after apply "
                      "failure"
                   << ", sequence_id=" << entry.sequence_id
                   << ", op_type=" << static_cast<int>(entry.op_type)
                   << ", reason=" << reason;
        const uint64_t expected = expected_sequence_id_.load();
        if (IsSequenceNewer(entry.sequence_id, expected)) {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            confirmed_missing_sequence_ids_.insert(entry.sequence_id);
            return false;
        }
        if (IsSequenceOlder(entry.sequence_id, expected)) {
            return true;
        }
        expected_sequence_id_.store(entry.sequence_id + 1);
        process_pending_entries();
        return true;
    }

    {
        std::lock_guard<std::mutex> lock(failure_mutex_);
        failure_reason_ = reason;
    }
    failed_op_type_.store(static_cast<int>(entry.op_type));
    failed_sequence_id_.store(entry.sequence_id);
    healthy_.store(false);
    HAMetricManager::instance().inc_oplog_apply_failures();
    HAMetricManager::instance().set_standby_degraded(true);
    LOG(ERROR) << "OpLogApplier: critical apply failure"
               << ", sequence_id=" << entry.sequence_id
               << ", op_type=" << static_cast<int>(entry.op_type)
               << ", reason=" << reason;
    return false;
}

size_t P2POpLogApplier::apply_op_log_entries(
    const std::vector<OpLogEntry>& entries) {
    size_t applied_count = 0;
    for (const auto& entry : entries) {
        if (apply_op_log_entry(entry) && entry.op_type != OP_TYPE_NOOP) {
            applied_count++;
        }
    }
    return applied_count;
}

uint64_t P2POpLogApplier::get_expected_sequence_id() const {
    return expected_sequence_id_.load();
}

void P2POpLogApplier::recover(uint64_t last_applied_sequence_id) {
    expected_sequence_id_.store(last_applied_sequence_id + 1);
    LOG(INFO) << "OpLogApplier: recovered from sequence_id="
              << last_applied_sequence_id << ", expected_sequence_id set to="
              << expected_sequence_id_.load();
}

void P2POpLogApplier::confirm_missing_sequence_ids(
    const std::vector<uint64_t>& missing_sequence_ids) {
    std::lock_guard<std::mutex> lock(pending_mutex_);
    const uint64_t expected = expected_sequence_id_.load();
    for (uint64_t sequence_id : missing_sequence_ids) {
        if (!IsSequenceOlder(sequence_id, expected)) {
            confirmed_missing_sequence_ids_.insert(sequence_id);
        }
    }
}

size_t P2POpLogApplier::process_pending_entries() {
    if (!healthy_.load()) {
        return 0;
    }
    // Check for missing sequence IDs, possibly skip after timeout, and/or
    // request them.
    uint64_t missing_seq_to_request = 0;
    uint64_t skipped_count = 0;
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        auto now = std::chrono::steady_clock::now();
        for (;;) {
            const uint64_t expected = expected_sequence_id_.load();
            auto confirmed_it = confirmed_missing_sequence_ids_.find(expected);
            if (confirmed_it != confirmed_missing_sequence_ids_.end()) {
                confirmed_missing_sequence_ids_.erase(confirmed_it);
                skipped_sequence_ids_[expected] = now;
                missing_sequence_ids_.erase(expected);
                expected_sequence_id_.store(expected + 1);
                skipped_count++;
                HAMetricManager::instance().inc_oplog_skipped_entries();
                VLOG(2) << "OpLogApplier: skipped confirmed missing entry "
                           "seq="
                        << expected;
                continue;
            }

            if (pending_entries_.empty()) {
                break;
            }
            const uint64_t first_pending_seq = pending_entries_.begin()->first;
            if (IsSequenceOlderOrEqual(first_pending_seq, expected)) {
                break;
            }

            // There's a gap: expected is missing.
            const uint64_t missing_seq = expected;
            auto it = missing_sequence_ids_.find(missing_seq);
            if (it == missing_sequence_ids_.end()) {
                missing_sequence_ids_[missing_seq] = now;
                VLOG(2) << "OpLogApplier: scheduling wait for missing "
                           "sequence_id="
                        << missing_seq << ", will request after "
                        << MISSING_ENTRY_REQUEST_SECONDS << " seconds";
                break;
            }

            const auto waited =
                std::chrono::duration_cast<std::chrono::seconds>(now -
                                                                 it->second);

            // Skip after timeout to avoid global stall (user requested
            // behavior).
            if (waited.count() >= MISSING_ENTRY_SKIP_SECONDS) {
                skipped_sequence_ids_[missing_seq] = now;
                missing_sequence_ids_.erase(missing_seq);
                expected_sequence_id_.store(missing_seq + 1);
                skipped_count++;
                HAMetricManager::instance().inc_oplog_skipped_entries();
                VLOG(2) << "OpLogApplier: skipped missing entry seq="
                        << missing_seq << " after " << waited.count()
                        << "s timeout";
                continue;  // may skip multiple consecutive gaps
            }

            // Best-effort request from etcd (before skip triggers).
            if (waited.count() >= MISSING_ENTRY_REQUEST_SECONDS) {
                missing_seq_to_request = missing_seq;
                break;
            }
            break;
        }
    }

    // Request missing OpLog if needed (outside the lock to avoid deadlock)
    bool retrieved_missing = false;
    if (missing_seq_to_request > 0) {
        retrieved_missing = request_missing_op_log_(missing_seq_to_request);
        if (retrieved_missing) {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            missing_sequence_ids_.erase(missing_seq_to_request);
        }
    }

    size_t processed_count = 0;
    for (;;) {
        OpLogEntry entry_copy;
        bool has_entry = false;

        {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            if (pending_entries_.empty()) {
                break;
            }

            auto it = pending_entries_.begin();
            const uint64_t expected = expected_sequence_id_.load();
            if (!IsSequenceEqual(it->first, expected)) {
                break;  // still waiting for earlier sequence_id
            }

            entry_copy = it->second;
            pending_entries_.erase(it);
            has_entry = true;
        }

        if (!has_entry) {
            break;
        }

        // Apply outside lock.
        if (!apply_op_log_entry_internal_(entry_copy)) {
            if (is_best_effort_op_log_entry_(entry_copy)) {
                HAMetricManager::instance()
                    .inc_oplog_best_effort_apply_skipped();
                LOG(ERROR)
                    << "OpLogApplier: skipping failed best-effort pending entry"
                    << ", sequence_id=" << entry_copy.sequence_id
                    << ", op_type=" << static_cast<int>(entry_copy.op_type);
                expected_sequence_id_.store(entry_copy.sequence_id + 1);
                processed_count++;
                continue;
            }
            LOG(ERROR) << "OpLogApplier: failed to apply pending entry"
                       << ", sequence_id=" << entry_copy.sequence_id
                       << ", op_type=" << static_cast<int>(entry_copy.op_type);
            handle_apply_failure_(entry_copy, "pending operation apply failed");
            std::lock_guard<std::mutex> lock(pending_mutex_);
            pending_entries_.emplace(entry_copy.sequence_id,
                                     std::move(entry_copy));
            break;
        }

        expected_sequence_id_.store(entry_copy.sequence_id + 1);
        if (entry_copy.op_type == OP_TYPE_NOOP) {
            HAMetricManager::instance().inc_oplog_applied_noop_entries();
        } else {
            HAMetricManager::instance().inc_oplog_applied_entries();
        }
        HAMetricManager::instance().set_oplog_applied_sequence_id(
            static_cast<int64_t>(entry_copy.sequence_id));

        {
            std::lock_guard<std::mutex> lock(pending_mutex_);
            missing_sequence_ids_.erase(entry_copy.sequence_id);
        }

        processed_count++;
    }

    // Clean up old missing sequence IDs (older than 1 minute)
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        auto now = std::chrono::steady_clock::now();
        for (auto it = missing_sequence_ids_.begin();
             it != missing_sequence_ids_.end();) {
            auto age = std::chrono::duration_cast<std::chrono::seconds>(
                now - it->second);
            if (age.count() > 60) {
                VLOG(2) << "OpLogApplier: giving up on missing sequence_id="
                        << it->first << " after " << age.count() << " seconds";
                it = missing_sequence_ids_.erase(it);
            } else {
                ++it;
            }
        }

        // Clean up old skipped sequence IDs too (avoid unbounded growth).
        for (auto it = skipped_sequence_ids_.begin();
             it != skipped_sequence_ids_.end();) {
            auto age = std::chrono::duration_cast<std::chrono::seconds>(
                now - it->second);
            if (age.count() > 60) {
                it = skipped_sequence_ids_.erase(it);
            } else {
                ++it;
            }
        }
    }

    if (skipped_count > 0) {
        LOG_EVERY_N(WARNING, 50) << "OpLogApplier: skipped " << skipped_count
                                 << " missing sequence_id(s), "
                                    "expected_sequence_id now="
                                 << expected_sequence_id_.load();
    }

    if (processed_count > 0) {
        VLOG(1) << "OpLogApplier: processed " << processed_count
                << " pending entries, expected_sequence_id now="
                << expected_sequence_id_.load();
    }

    // Update pending entries metric
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        HAMetricManager::instance().set_oplog_pending_entries(
            static_cast<int64_t>(pending_entries_.size()));
    }

    return processed_count;
}

P2POpLogApplier::GapResolveResult
P2POpLogApplier::try_resolve_gaps_once_for_promotion(size_t max_ids) {
    GapResolveResult r;
    if (oplog_store_ == nullptr) {
        return r;
    }

    std::vector<uint64_t> gap_ids;
    gap_ids.reserve(max_ids);
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        for (const auto& kv : missing_sequence_ids_) {
            if (gap_ids.size() >= max_ids) break;
            gap_ids.push_back(kv.first);
        }
        for (const auto& kv : skipped_sequence_ids_) {
            if (gap_ids.size() >= max_ids) break;
            gap_ids.push_back(kv.first);
        }
    }

    if (gap_ids.empty()) {
        return r;
    }

    std::sort(gap_ids.begin(), gap_ids.end());
    gap_ids.erase(std::unique(gap_ids.begin(), gap_ids.end()), gap_ids.end());

    r.attempted = gap_ids.size();
    std::vector<uint64_t> successfully_processed;
    for (uint64_t seq : gap_ids) {
        OpLogEntry e;
        ErrorCode err = oplog_store_->read_op_log(seq, e);
        if (err != ErrorCode::OK) {
            // Log failed gap for monitoring, but don't clear it so it can be
            // retried later.
            LOG(WARNING) << "Promotion gap resolve: failed to fetch seq=" << seq
                         << ", err=" << static_cast<int>(err);
            continue;
        }
        r.fetched++;

        // Apply policy: only delete-like entries; drop publish ops.
        if (is_late_skipped_delete_like_op_log_entry_(e)) {
            if (!apply_op_log_entry_internal_(e)) {
                LOG(ERROR) << "Promotion gap resolve: failed to apply "
                              "delete-like seq="
                           << seq
                           << ", op_type=" << static_cast<int>(e.op_type);
                (void)handle_apply_failure_(
                    e, "promotion gap delete-like apply failed");
                continue;
            }
            r.applied_deletes++;
            successfully_processed.push_back(seq);
        } else {
            // Publish entries: mark as processed (dropped) so we
            // don't retry.
            successfully_processed.push_back(seq);
        }
    }

    // Only clear gaps we successfully fetched and processed.
    // Failed gaps remain in missing_sequence_ids_/skipped_sequence_ids_ for
    // potential retry or monitoring.
    if (!successfully_processed.empty()) {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        for (uint64_t seq : successfully_processed) {
            missing_sequence_ids_.erase(seq);
            skipped_sequence_ids_.erase(seq);
        }
    }
    return r;
}

bool P2POpLogApplier::request_missing_op_log_(uint64_t missing_seq_id) {
    HAMetricManager::instance().inc_oplog_gap_resolve_attempts();

    if (oplog_store_ == nullptr) {
        LOG(WARNING)
            << "OpLogApplier: cannot request missing OpLog, no store set";
        return false;
    }

    OpLogEntry entry;
    ErrorCode err = oplog_store_->read_op_log(missing_seq_id, entry);
    if (err == ErrorCode::OPLOG_ENTRY_NOT_FOUND) {
        VLOG(2) << "OpLogApplier: missing OpLog entry not found in store, "
                   "sequence_id="
                << missing_seq_id;
        return false;
    }
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "OpLogApplier: failed to read missing OpLog from store, "
                      "sequence_id="
                   << missing_seq_id << ", error=" << static_cast<int>(err);
        return false;
    }

    std::string size_reason;
    if (!OpLogManager::validate_entry_size(entry, &size_reason)) {
        LOG(ERROR) << "OpLogApplier: missing entry size rejected, sequence_id="
                   << missing_seq_id << ", key=" << entry.object_key
                   << ", reason=" << size_reason;
        return false;
    }

    // Verify checksum before adding to pending entries.
    if (!OpLogManager::verify_checksum(entry)) {
        LOG(ERROR) << "OpLogApplier: checksum mismatch for retrieved missing "
                      "entry, sequence_id="
                   << missing_seq_id << ", key=" << entry.object_key
                   << ". Possible data corruption. Discarding entry.";
        HAMetricManager::instance().inc_oplog_checksum_failures();
        return false;
    }

    // Successfully retrieved the missing OpLog entry
    VLOG(2) << "OpLogApplier: retrieved missing OpLog entry, sequence_id="
            << missing_seq_id << ", op_type=" << static_cast<int>(entry.op_type)
            << ", key=" << entry.object_key;
    HAMetricManager::instance().inc_oplog_gap_resolve_success();

    // Add to pending entries
    {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        pending_entries_[entry.sequence_id] = entry;
    }

    return true;
}

}  // namespace mooncake
