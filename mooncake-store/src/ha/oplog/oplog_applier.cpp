#include "ha/oplog/oplog_applier.h"

#include <algorithm>
#include <limits>
#include <thread>
#include <utility>

#include <glog/logging.h>

#include "ha/oplog/oplog_types.h"
#include "ha_metric_manager.h"
#include "metadata_store.h"
#include "thread_pool.h"

namespace mooncake {
namespace {

bool SameImmutableWeightReference(const WeightRevisionMetadata& lhs,
                                  const WeightRevisionMetadata& rhs) {
    if (lhs.identity != rhs.identity ||
        lhs.created_at_ms != rhs.created_at_ms ||
        lhs.affinity_count != rhs.affinity_count ||
        lhs.affinity_digest != rhs.affinity_digest) {
        return false;
    }
    if (lhs.availability == WeightAvailabilityState::IMPORTING) {
        return lhs.manifest.payload_group_id == rhs.manifest.payload_group_id &&
               lhs.manifest.payload_count == rhs.manifest.payload_count &&
               lhs.manifest.logical_bytes == rhs.manifest.logical_bytes &&
               lhs.policy == rhs.policy;
    }
    return lhs.manifest == rhs.manifest;
}

bool MatchesWeightTenantAndKey(const OpLogEntry& entry,
                               const WeightRevisionIdentity& identity) {
    return NormalizeTenantId(entry.tenant_id) == identity.tenant_id &&
           entry.object_key == MakeWeightRevisionMetadataKey(identity);
}

constexpr size_t kMinParallelApplyRun = 64;
constexpr size_t kMaxApplyWorkers = 16;

bool IsKeyScopedOp(OpType op_type) noexcept {
    return op_type == OpType::PUT_END || op_type == OpType::PUT_REVOKE ||
           op_type == OpType::REMOVE;
}

size_t FindContiguousKeyScopedRunEnd(const std::vector<OpLogEntry>& entries,
                                     size_t start, uint64_t max_seq) {
    size_t run_end = start + 1;
    uint64_t prev_seq = entries[start].sequence_id;
    while (run_end < entries.size() &&
           prev_seq != std::numeric_limits<uint64_t>::max()) {
        const auto& next = entries[run_end];
        if (next.sequence_id > max_seq || next.sequence_id != prev_seq + 1 ||
            !IsKeyScopedOp(next.op_type)) {
            break;
        }
        prev_seq = next.sequence_id;
        ++run_end;
    }
    return run_end;
}

struct PutEndDecodeStatus {
    enum class Kind : uint8_t {
        kOk = 0,
        kEmptyPayload,
        kDeserializeFailed,
    };
    Kind kind{Kind::kOk};
    int error_code{0};
};

PutEndDecodeStatus DecodePutEndPayload(const OpLogEntry& entry,
                                       StandbyObjectMetadata& metadata) {
    if (entry.payload.empty()) {
        return {.kind = PutEndDecodeStatus::Kind::kEmptyPayload};
    }
    MetadataPayload payload;
    const auto result = struct_pack::deserialize_to(payload, entry.payload);
    if (result != struct_pack::errc::ok) {
        return {.kind = PutEndDecodeStatus::Kind::kDeserializeFailed,
                .error_code = static_cast<int>(result)};
    }
    metadata = std::move(payload).ToStandbyMetadata();
    return {};
}

void LogPutEndDecodeIssue(const OpLogEntry& entry,
                          const PutEndDecodeStatus& status) {
    if (status.kind == PutEndDecodeStatus::Kind::kEmptyPayload) {
        LOG(WARNING) << "OpLogApplier: PUT_END without payload, key="
                     << entry.object_key
                     << ", sequence_id=" << entry.sequence_id;
    } else if (status.kind == PutEndDecodeStatus::Kind::kDeserializeFailed) {
        LOG(ERROR) << "OpLogApplier: failed to deserialize payload for key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id
                   << ", payload_size=" << entry.payload.size()
                   << ", error_code=" << status.error_code;
    }
}

void LogRemoveMissed(const OpLogEntry& entry) {
    if (entry.op_type == OpType::PUT_REVOKE) {
        LOG(WARNING) << "OpLogApplier: failed to Remove key="
                     << entry.object_key
                     << " in PUT_REVOKE, sequence_id=" << entry.sequence_id
                     << " (key may not exist)";
    } else {
        LOG(WARNING) << "OpLogApplier: failed to Remove key="
                     << entry.object_key
                     << ", sequence_id=" << entry.sequence_id
                     << " (key may not exist)";
    }
}

}  // namespace

OpLogApplier::OpLogApplier(MetadataStore* metadata_store,
                           const std::string& cluster_id)
    : metadata_store_(metadata_store),
      cluster_id_(cluster_id),
      expected_sequence_id_(1) {
    if (metadata_store_ == nullptr) {
        LOG(FATAL) << "OpLogApplier: metadata_store cannot be null";
    }
    if (!NormalizeAndValidateClusterId(cluster_id_)) {
        LOG(FATAL) << "Invalid cluster_id for OpLogApplier: '" << cluster_id_
                   << "'. Allowed chars: [A-Za-z0-9_.-], max_len=128.";
    }
}

OpLogApplier::~OpLogApplier() = default;

ThreadPool& OpLogApplier::EnsureWorkerPool() {
    if (!worker_pool_) {
        const size_t hw =
            std::max<size_t>(1, std::thread::hardware_concurrency());
        const size_t total_workers =
            std::clamp<size_t>(hw, 2, kMaxApplyWorkers);
        // Caller runs lane 0, so spawn `total_workers - 1` background threads.
        worker_pool_ = std::make_unique<ThreadPool>(total_workers - 1);
    }
    return *worker_pool_;
}

bool OpLogApplier::ApplyOpLogEntry(const OpLogEntry& entry) {
    // Basic DoS protection: validate key/payload sizes before parsing/applying.
    std::string size_reason;
    if (!ValidateOpLogEntrySize(entry, &size_reason)) {
        LOG(ERROR) << "OpLogApplier: entry size rejected, sequence_id="
                   << entry.sequence_id << ", key=" << entry.object_key
                   << ", reason=" << size_reason;
        return false;
    }

    // Verify checksum to detect data corruption or tampering.
    if (!VerifyOpLogChecksum(entry)) {
        LOG(ERROR)
            << "OpLogApplier: checksum mismatch, sequence_id="
            << entry.sequence_id << ", key=" << entry.object_key
            << ". Possible data corruption or tampering. Discarding entry.";
        HAMetricManager::instance().inc_oplog_checksum_failures();
        return false;
    }

    // Global ordering only.
    //
    // Retries may deliver duplicate or already-applied entries.
    const uint64_t expected = expected_sequence_id_.load();
    if (IsSequenceOlder(entry.sequence_id, expected)) {
        VLOG(2) << "OpLogApplier: skip already-applied entry, sequence_id="
                << entry.sequence_id << ", expected=" << expected
                << ", key=" << entry.object_key;
        return true;
    }
    if (IsSequenceNewer(entry.sequence_id, expected)) {
        LOG(ERROR) << "OpLogApplier: future entry rejected, sequence_id="
                   << entry.sequence_id << ", expected=" << expected
                   << ", key=" << entry.object_key;
        return false;
    }

    bool applied = true;
    switch (entry.op_type) {
        case OpType::OBJECT_STORAGE_MUTATION: {
            ObjectReplicaMutation mutation;
            if (struct_pack::deserialize_to(mutation, entry.payload) !=
                struct_pack::errc::ok) {
                return false;
            }
            applied = metadata_store_->ApplyObjectReplicaMutation(
                entry.tenant_id, entry.object_key, mutation);
            break;
        }
        case OpType::PUT_END:
            ApplyPutEnd(entry);
            break;
        case OpType::PUT_REVOKE:
            ApplyPutRevoke(entry);
            break;
        case OpType::REMOVE:
            ApplyRemove(entry);
            break;
        case OpType::SEGMENT_MOUNT:
            ApplySegmentMount(entry);
            break;
        case OpType::SEGMENT_UNMOUNT:
            ApplySegmentUnmount(entry);
            break;
        case OpType::SEGMENT_UPDATE:
            ApplySegmentUpdate(entry);
            break;
        case OpType::WEIGHT_METADATA_UPSERT:
            applied = ApplyWeightMetadataUpsert(entry);
            break;
        case OpType::WEIGHT_METADATA_DELETE:
            applied = ApplyWeightMetadataDelete(entry);
            break;
        case OpType::WEIGHT_LEASE_UPSERT:
            applied = ApplyWeightLeaseUpsert(entry);
            break;
        case OpType::WEIGHT_LEASE_DELETE:
            applied = ApplyWeightLeaseDelete(entry);
            break;
        default:
            LOG(ERROR) << "OpLogApplier: unsupported op_type="
                       << static_cast<int>(entry.op_type)
                       << ", sequence_id=" << entry.sequence_id
                       << ", key=" << entry.object_key;
            return false;
    }
    if (!applied) {
        return false;
    }

    AdvanceAppliedSequence(entry.sequence_id, 1);
    return true;
}

void OpLogApplier::AdvanceAppliedSequence(uint64_t last_seq, size_t count) {
    expected_sequence_id_.store(last_seq + 1);
    HAMetricManager::instance().inc_oplog_applied_entries(
        static_cast<int64_t>(count));
    HAMetricManager::instance().set_oplog_applied_sequence_id(
        static_cast<int64_t>(last_seq));
}

bool OpLogApplier::ApplySerialRange(const std::vector<OpLogEntry>& entries,
                                    size_t begin, size_t end,
                                    size_t& applied_entries) {
    for (size_t i = begin; i < end; ++i) {
        if (!ApplyOpLogEntry(entries[i])) {
            return false;
        }
        ++applied_entries;
    }
    return true;
}

bool OpLogApplier::ApplyKeyScopedRun(const std::vector<OpLogEntry>& entries,
                                     size_t begin, size_t end,
                                     size_t& applied_entries) {
    const size_t run_len = end - begin;
    if (!metadata_store_->SupportsConcurrentShardApply() ||
        run_len < kMinParallelApplyRun) {
        return ApplySerialRange(entries, begin, end, applied_entries);
    }

    auto& pool = EnsureWorkerPool();
    const size_t workers =
        std::max<size_t>(1, std::min(pool.size() + 1, run_len / 32));

    std::vector<MetadataStore::BatchKeyMutation> mutations(run_len);
    std::vector<uint8_t> buckets(run_len, 0);
    std::vector<PutEndDecodeStatus> decode_status(run_len);
    std::atomic<size_t> first_error{run_len};

    // Phase 1: validate size/checksum, decode payload, and map shard bucket.
    pool.parallelFor(workers, [&](size_t w) {
        const size_t slice_begin = (run_len * w) / workers;
        const size_t slice_end = (run_len * (w + 1)) / workers;
        for (size_t k = slice_begin; k < slice_end; ++k) {
            if (k >= first_error.load(std::memory_order_relaxed)) {
                break;
            }
            const auto& entry = entries[begin + k];
            std::string size_reason;
            if (!ValidateOpLogEntrySize(entry, &size_reason) ||
                !VerifyOpLogChecksum(entry)) {
                size_t observed = first_error.load(std::memory_order_relaxed);
                while (k < observed &&
                       !first_error.compare_exchange_weak(
                           observed, k, std::memory_order_release,
                           std::memory_order_relaxed)) {
                }
                break;
            }
            auto& mut = mutations[k];
            mut.tenant_id = &entry.tenant_id;
            mut.key = &entry.object_key;
            mut.is_put = (entry.op_type == OpType::PUT_END);
            buckets[k] = static_cast<uint8_t>(
                metadata_store_->ShardIndexForKey(entry.object_key) % workers);
            if (mut.is_put) {
                decode_status[k] = DecodePutEndPayload(entry, mut.metadata);
            }
        }
    });

    const size_t err_offset = first_error.load(std::memory_order_acquire);
    if (err_offset < run_len) {
        // Replay up to the first failing entry serially to preserve exact
        // prefix semantics, error logs, and checksum metrics.
        ApplySerialRange(entries, begin, begin + err_offset + 1,
                         applied_entries);
        return false;
    }

    // Phase 2: scatter into per-worker disjoint-shard buckets in sequence
    // order and emit any decode warnings in deterministic order.
    std::vector<std::vector<size_t>> worker_indices(workers);
    const size_t reserve_hint = run_len / workers + 32;
    for (auto& slice : worker_indices) {
        slice.reserve(reserve_hint);
    }
    for (size_t k = 0; k < run_len; ++k) {
        if (decode_status[k].kind != PutEndDecodeStatus::Kind::kOk) {
            LogPutEndDecodeIssue(entries[begin + k], decode_status[k]);
        }
        worker_indices[buckets[k]].push_back(k);
    }

    // Phase 3: apply disjoint shard slices with zero cross-worker contention.
    pool.parallelFor(workers, [&](size_t w) {
        const auto& slice = worker_indices[w];
        if (slice.empty()) {
            return;
        }
        metadata_store_->ApplyBatchKeyMutations(mutations.data(), slice.data(),
                                                slice.size());
        for (size_t k : slice) {
            if (mutations[k].remove_missed) {
                LogRemoveMissed(entries[begin + k]);
            }
        }
    });

    AdvanceAppliedSequence(entries[end - 1].sequence_id, run_len);
    applied_entries += run_len;
    return true;
}

bool OpLogApplier::ApplyOpLogEntries(const std::vector<OpLogEntry>& entries,
                                     uint64_t max_seq,
                                     size_t* applied_entries) {
    size_t applied = 0;
    size_t idx = 0;
    while (idx < entries.size()) {
        const auto& head = entries[idx];
        if (head.sequence_id > max_seq) {
            break;
        }
        const uint64_t expected =
            expected_sequence_id_.load(std::memory_order_relaxed);
        if (IsSequenceOlder(head.sequence_id, expected)) {
            ++idx;
            continue;
        }
        if (IsSequenceNewer(head.sequence_id, expected) ||
            !IsKeyScopedOp(head.op_type)) {
            if (!ApplyOpLogEntry(head)) {
                if (applied_entries != nullptr) {
                    *applied_entries = applied;
                }
                return false;
            }
            ++applied;
            ++idx;
            continue;
        }

        const size_t run_end =
            FindContiguousKeyScopedRunEnd(entries, idx, max_seq);
        if (!ApplyKeyScopedRun(entries, idx, run_end, applied)) {
            if (applied_entries != nullptr) {
                *applied_entries = applied;
            }
            return false;
        }
        idx = run_end;
    }
    if (applied_entries != nullptr) {
        *applied_entries = applied;
    }
    return true;
}

uint64_t OpLogApplier::GetExpectedSequenceId() const {
    return expected_sequence_id_.load();
}

void OpLogApplier::Recover(uint64_t last_applied_sequence_id) {
    expected_sequence_id_.store(last_applied_sequence_id + 1);
    LOG(INFO) << "OpLogApplier: recovered from sequence_id="
              << last_applied_sequence_id << ", expected_sequence_id set to="
              << expected_sequence_id_.load();
}

void OpLogApplier::ApplyPutEnd(const OpLogEntry& entry) {
    // Deserialize payload immediately and store structured metadata so Standby
    // can serve requests immediately after promotion. Empty or malformed
    // payloads fall back to empty metadata for legacy compatibility.
    StandbyObjectMetadata metadata;
    const auto status = DecodePutEndPayload(entry, metadata);
    if (status.kind != PutEndDecodeStatus::Kind::kOk) {
        LogPutEndDecodeIssue(entry, status);
    }

    const size_t replica_count = metadata.replicas.size();
    const size_t object_size = metadata.size;
    if (!metadata_store_->PutMetadata(entry.tenant_id, entry.object_key,
                                      std::move(metadata))) {
        LOG(ERROR) << "OpLogApplier: failed to PutMetadata key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
    } else if (status.kind == PutEndDecodeStatus::Kind::kOk) {
        VLOG(1) << "OpLogApplier: applied PUT_END, key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id
                << ", replicas=" << replica_count << ", size=" << object_size;
    }
}

void OpLogApplier::ApplyPutRevoke(const OpLogEntry& entry) {
    // PUT_REVOKE means the object should be removed from metadata store
    // (but the key itself may still exist if there are other replicas).
    // Current implementation removes the entire key; if we later support
    // partial replica revocation this logic will need to be refined.
    if (!metadata_store_->Remove(entry.tenant_id, entry.object_key)) {
        LogRemoveMissed(entry);
    } else {
        VLOG(1) << "OpLogApplier: applied PUT_REVOKE, key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id;
    }
}

void OpLogApplier::ApplyRemove(const OpLogEntry& entry) {
    if (!metadata_store_->Remove(entry.tenant_id, entry.object_key)) {
        LogRemoveMissed(entry);
    } else {
        VLOG(1) << "OpLogApplier: applied REMOVE, key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id;
    }
}

bool OpLogApplier::ApplyWeightMetadataUpsert(const OpLogEntry& entry) {
    static_assert(struct_pack::get_type_code<WeightMetadataUpsertOp>() !=
                  struct_pack::get_type_code<WeightRevisionMetadata>());
    WeightMetadataUpsertOp upsert;
    const bool decoded = struct_pack::deserialize_to(upsert, entry.payload) ==
                         struct_pack::errc::ok;
    if (!decoded || !ValidateWeightRevisionMetadata(upsert.metadata).ok() ||
        !MatchesWeightTenantAndKey(entry, upsert.metadata.identity)) {
        LOG(ERROR) << "OpLogApplier: invalid weight metadata upsert, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    const auto& next = upsert.metadata;
    if ((next.operation_id.has_value() &&
         (!upsert.operation.has_value() ||
          upsert.operation->identity != next.identity ||
          upsert.operation->operation_id != *next.operation_id ||
          upsert.operation->fenced_metadata_generation !=
              next.metadata_generation ||
          !IsValidWeightOperationShape(*upsert.operation))) ||
        (!next.operation_id.has_value() && upsert.operation.has_value() &&
         (upsert.operation->identity != next.identity ||
          !IsWeightOperationTerminal(upsert.operation->message) ||
          upsert.operation->fenced_metadata_generation >=
              next.metadata_generation ||
          (upsert.operation->message == kWeightOperationCompletedMessage &&
           upsert.operation->target_residency != next.residency) ||
          (upsert.operation->message == kWeightOperationCancelledMessage &&
           next.availability != WeightAvailabilityState::DELETING)))) {
        LOG(ERROR) << "OpLogApplier: inconsistent weight operation payload, "
                      "key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    auto publish = [&]() {
        return metadata_store_->PutWeightMetadataAndOperation(next,
                                                              upsert.operation);
    };
    const auto tombstone =
        metadata_store_->GetWeightMetadataTombstoneGeneration(next.identity);
    if (tombstone.has_value()) {
        LOG(ERROR) << "OpLogApplier: weight metadata is fenced by tombstone, "
                   << "key=" << entry.object_key
                   << ", sequence_id=" << entry.sequence_id;
        return false;
    }

    const auto current = metadata_store_->GetWeightMetadata(next.identity);
    if (!current.has_value()) {
        if (upsert.operation.has_value() &&
            upsert.operation->message == kWeightOperationCancelledMessage) {
            LOG(ERROR) << "OpLogApplier: cancellation has no current metadata, "
                       << "key=" << entry.object_key
                       << ", sequence_id=" << entry.sequence_id
                       << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
        if (next.metadata_generation != 1) {
            LOG(ERROR) << "OpLogApplier: initial weight metadata generation "
                          "must be one, key="
                       << entry.object_key
                       << ", generation=" << next.metadata_generation;
            return false;
        }
        return publish();
    }
    if (*current == next) {
        if (upsert.operation.has_value() &&
            upsert.operation->message == kWeightOperationCancelledMessage) {
            if (metadata_store_->GetWeightOperation(
                    upsert.operation->operation_id) != upsert.operation) {
                LOG(ERROR) << "OpLogApplier: cancellation duplicate operation "
                              "mismatch, "
                           << "key=" << entry.object_key
                           << ", sequence_id=" << entry.sequence_id
                           << ", operation_id="
                           << upsert.operation->operation_id;
                return false;
            }
            return true;
        }
        return !upsert.operation.has_value() ||
               metadata_store_->GetWeightOperation(
                   upsert.operation->operation_id) == upsert.operation ||
               publish();
    }
    if (upsert.operation.has_value() &&
        upsert.operation->message == kWeightOperationCancelledMessage) {
        const auto previous =
            metadata_store_->GetWeightOperation(upsert.operation->operation_id);
        if (!previous ||
            current->operation_id != upsert.operation->operation_id ||
            current->metadata_generation !=
                previous->fenced_metadata_generation ||
            IsWeightOperationTerminal(previous->message) ||
            upsert.operation->updated_at_ms < previous->updated_at_ms) {
            LOG(ERROR) << "OpLogApplier: cancellation prior lineage mismatch, "
                       << "key=" << entry.object_key
                       << ", sequence_id=" << entry.sequence_id
                       << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
        // Cancellation changes only the terminal message and update time.
        // Preserve the exact operation lineage, target and progress on replay.
        auto unchanged = *upsert.operation;
        unchanged.message = previous->message;
        unchanged.updated_at_ms = previous->updated_at_ms;
        if (unchanged != *previous) {
            LOG(ERROR)
                << "OpLogApplier: cancellation changes operation fields, "
                << "key=" << entry.object_key
                << ", sequence_id=" << entry.sequence_id
                << ", operation_id=" << upsert.operation->operation_id;
            return false;
        }
    }
    if (!CanAdvanceWeightMetadataGeneration(current->metadata_generation) ||
        next.metadata_generation != current->metadata_generation + 1 ||
        next.updated_at_ms < current->updated_at_ms ||
        !SameImmutableWeightReference(*current, next) ||
        (current->availability != next.availability &&
         !IsValidWeightAvailabilityTransition(current->availability,
                                              next.availability))) {
        LOG(ERROR) << "OpLogApplier: stale or conflicting weight metadata, "
                   << "key=" << entry.object_key
                   << ", current_generation=" << current->metadata_generation
                   << ", incoming_generation=" << next.metadata_generation;
        return false;
    }
    return publish();
}

bool OpLogApplier::ApplyWeightMetadataDelete(const OpLogEntry& entry) {
    WeightMetadataDeleteOp deletion;
    if (struct_pack::deserialize_to(deletion, entry.payload) !=
            struct_pack::errc::ok ||
        !ValidateWeightRevisionIdentity(deletion.identity).ok() ||
        deletion.metadata_generation == 0 ||
        !MatchesWeightTenantAndKey(entry, deletion.identity)) {
        LOG(ERROR) << "OpLogApplier: invalid weight metadata delete, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }

    const auto current = metadata_store_->GetWeightMetadata(deletion.identity);
    if (!current.has_value()) {
        const auto tombstone =
            metadata_store_->GetWeightMetadataTombstoneGeneration(
                deletion.identity);
        return tombstone.has_value() &&
               *tombstone == deletion.metadata_generation;
    }
    if (current->metadata_generation != deletion.metadata_generation) {
        LOG(ERROR) << "OpLogApplier: stale weight metadata delete, key="
                   << entry.object_key
                   << ", current_generation=" << current->metadata_generation
                   << ", delete_generation=" << deletion.metadata_generation;
        return false;
    }
    return metadata_store_->RemoveWeightMetadata(deletion.identity,
                                                 deletion.metadata_generation);
}

bool OpLogApplier::ApplyWeightLeaseUpsert(const OpLogEntry& entry) {
    WeightRevisionLease next;
    if (struct_pack::deserialize_to(next, entry.payload) !=
            struct_pack::errc::ok ||
        next.lease_id == 0 ||
        !ValidateWeightRevisionIdentity(next.identity).ok() ||
        !IsValidWeightComponent(next.holder) || next.expires_at_ms == 0 ||
        next.fenced_metadata_generation == 0 ||
        NormalizeTenantId(entry.tenant_id) != next.identity.tenant_id ||
        entry.object_key != MakeWeightLeaseMetadataKey(next.lease_id)) {
        LOG(ERROR) << "OpLogApplier: invalid weight lease upsert, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    if (metadata_store_->GetWeightLeaseTombstone(next.lease_id).has_value()) {
        LOG(ERROR) << "OpLogApplier: weight lease is fenced by tombstone, id="
                   << next.lease_id;
        return false;
    }
    const auto current = metadata_store_->GetWeightLease(next.lease_id);
    if (!current.has_value()) {
        const auto revision = metadata_store_->GetWeightMetadata(next.identity);
        if (!revision.has_value() ||
            revision->metadata_generation != next.fenced_metadata_generation) {
            LOG(ERROR)
                << "OpLogApplier: new weight lease references stale revision, "
                << "id=" << next.lease_id;
            return false;
        }
        return metadata_store_->PutWeightLease(next);
    }
    if (*current == next) {
        return true;
    }
    if (current->identity != next.identity || current->holder != next.holder ||
        current->fenced_metadata_generation !=
            next.fenced_metadata_generation ||
        next.expires_at_ms < current->expires_at_ms) {
        LOG(ERROR) << "OpLogApplier: conflicting weight lease upsert, id="
                   << next.lease_id;
        return false;
    }
    const auto revision = metadata_store_->GetWeightMetadata(next.identity);
    if (!revision.has_value() ||
        revision->metadata_generation < next.fenced_metadata_generation) {
        LOG(ERROR) << "OpLogApplier: renewed weight lease references missing "
                      "revision, id="
                   << next.lease_id;
        return false;
    }
    return metadata_store_->PutWeightLease(next);
}

bool OpLogApplier::ApplyWeightLeaseDelete(const OpLogEntry& entry) {
    WeightLeaseDeleteOp deletion;
    if (struct_pack::deserialize_to(deletion, entry.payload) !=
            struct_pack::errc::ok ||
        deletion.lease_id == 0 ||
        !ValidateWeightRevisionIdentity(deletion.identity).ok() ||
        deletion.fenced_metadata_generation == 0 ||
        NormalizeTenantId(entry.tenant_id) != deletion.identity.tenant_id ||
        entry.object_key != MakeWeightLeaseMetadataKey(deletion.lease_id)) {
        LOG(ERROR) << "OpLogApplier: invalid weight lease delete, key="
                   << entry.object_key << ", sequence_id=" << entry.sequence_id;
        return false;
    }
    const auto current = metadata_store_->GetWeightLease(deletion.lease_id);
    if (!current.has_value()) {
        const auto tombstone =
            metadata_store_->GetWeightLeaseTombstone(deletion.lease_id);
        return tombstone.has_value() &&
               tombstone->identity == deletion.identity &&
               tombstone->fenced_metadata_generation ==
                   deletion.fenced_metadata_generation;
    }
    if (current->identity != deletion.identity ||
        current->fenced_metadata_generation !=
            deletion.fenced_metadata_generation) {
        LOG(ERROR) << "OpLogApplier: stale weight lease delete, id="
                   << deletion.lease_id;
        return false;
    }
    return metadata_store_->RemoveWeightLease(
        deletion.lease_id, deletion.identity,
        deletion.fenced_metadata_generation);
}

const StandbySegmentRegistry& OpLogApplier::GetSegmentRegistry() const {
    return segment_registry_;
}

void OpLogApplier::LoadSegmentRegistry(
    const std::vector<StandbySegmentInfo>& segments) {
    segment_registry_.Clear();
    for (const auto& seg : segments) {
        segment_registry_.OnSegmentMount(seg);
    }
}

void OpLogApplier::ApplySegmentMount(const OpLogEntry& entry) {
    SegmentMountOp op;
    if (struct_pack::deserialize_to(op, entry.payload) !=
        struct_pack::errc::ok) {
        LOG(ERROR) << "Failed to deserialize SEGMENT_MOUNT payload for key "
                   << entry.object_key;
        return;
    }
    StandbySegmentInfo info;
    info.segment_name = op.segment_name;
    info.transport_endpoint = op.transport_endpoint;
    info.capacity = op.capacity;
    info.is_memory_segment = op.is_memory_segment;
    info.file_path = op.file_path;
    segment_registry_.OnSegmentMount(info);
}

void OpLogApplier::ApplySegmentUnmount(const OpLogEntry& entry) {
    SegmentUnmountOp op;
    if (struct_pack::deserialize_to(op, entry.payload) !=
        struct_pack::errc::ok) {
        LOG(ERROR) << "Failed to deserialize SEGMENT_UNMOUNT payload for key "
                   << entry.object_key;
        return;
    }
    segment_registry_.OnSegmentUnmount(op.transport_endpoint);
}

void OpLogApplier::ApplySegmentUpdate(const OpLogEntry& entry) {
    SegmentUpdateOp op;
    if (struct_pack::deserialize_to(op, entry.payload) !=
        struct_pack::errc::ok) {
        LOG(ERROR) << "Failed to deserialize SEGMENT_UPDATE payload for key "
                   << entry.object_key;
        return;
    }
    StandbySegmentInfo info;
    info.segment_name = op.segment_name;
    info.transport_endpoint = op.transport_endpoint;
    info.capacity = op.capacity;
    info.is_memory_segment = op.is_memory_segment;
    info.file_path = op.file_path;
    segment_registry_.OnSegmentUpdate(info);
}

}  // namespace mooncake
