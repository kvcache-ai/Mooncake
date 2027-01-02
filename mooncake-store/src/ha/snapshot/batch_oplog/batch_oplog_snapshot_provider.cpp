#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <set>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "crc32c.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"

#include "ha_metric_manager.h"

namespace mooncake {
namespace {

enum class AttemptDisposition { kSuccess, kInvalid, kInfrastructure };

struct AttemptResult {
    AttemptDisposition disposition{AttemptDisposition::kInvalid};
    ErrorCode error{ErrorCode::DESERIALIZE_FAIL};
    BatchOpLogSnapshotRestoreResult value;
};

AttemptResult Invalid(ErrorCode error = ErrorCode::DESERIALIZE_FAIL) {
    return {AttemptDisposition::kInvalid, error, {}};
}

AttemptResult Infrastructure(
    ErrorCode error = ErrorCode::ETCD_OPERATION_ERROR) {
    return {AttemptDisposition::kInfrastructure, error, {}};
}

bool IsRetryableBackendError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED;
}

bool SameIdentity(const ha::BatchOpLogSnapshotDescriptor& descriptor,
                  const ha::BatchOpLogSnapshotManifest& manifest) {
    return descriptor.schema_version == manifest.schema_version &&
           descriptor.snapshot_format == manifest.snapshot_format &&
           descriptor.snapshot_id == manifest.snapshot_id &&
           descriptor.last_included_seq == manifest.last_included_seq &&
           descriptor.last_included_batch_id ==
               manifest.last_included_batch_id &&
           descriptor.producer_view_version == manifest.producer_view_version;
}

AttemptResult ReadVerifiedObject(SnapshotObjectStore& object_store,
                                 const std::string& key, uint64_t expected_size,
                                 uint32_t expected_crc,
                                 std::vector<uint8_t>& bytes) {
    auto inspection = object_store.InspectObject(key);
    if (!inspection) {
        return object_store.IsNotFoundError(inspection.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (inspection->stored_size != expected_size || expected_size == 0) {
        return Invalid();
    }
    if (inspection->crc32c && *inspection->crc32c != expected_crc) {
        return Invalid();
    }

    auto download = object_store.DownloadBuffer(key, bytes);
    if (!download) {
        return object_store.IsNotFoundError(download.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (bytes.size() != expected_size ||
        Crc32cValue(bytes.data(), bytes.size()) != expected_crc) {
        return Invalid();
    }
    return {AttemptDisposition::kSuccess, ErrorCode::OK, {}};
}

AttemptResult ReadDescriptorObject(SnapshotObjectStore& object_store,
                                   const std::string& key,
                                   std::string_view pointer_bytes) {
    std::vector<uint8_t> bytes;
    auto inspection = object_store.InspectObject(key);
    if (!inspection) {
        return object_store.IsNotFoundError(inspection.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (inspection->stored_size != pointer_bytes.size()) {
        return Invalid();
    }
    auto download = object_store.DownloadBuffer(key, bytes);
    if (!download) {
        return object_store.IsNotFoundError(download.error())
                   ? Invalid()
                   : Infrastructure();
    }
    if (bytes.size() != pointer_bytes.size() ||
        !std::equal(bytes.begin(), bytes.end(), pointer_bytes.begin(),
                    pointer_bytes.end())) {
        return Invalid();
    }
    return {AttemptDisposition::kSuccess, ErrorCode::OK, {}};
}

bool ValidateSegments(const std::vector<StandbySegmentInfo>& segments,
                      const SegmentGenerationHistory& history) {
    std::unordered_map<std::string, bool> chunked;
    std::unordered_set<uint64_t> generations;
    std::set<UUID> ids;
    for (const auto& segment : segments) {
        const auto generation = segment.segment_generation.value_or(0);
        const auto [it, inserted] = chunked.emplace(
            segment.transport_endpoint, segment.segment_id.has_value());
        if (segment.transport_endpoint.empty() ||
            (!inserted && (!it->second || !segment.segment_id)) ||
            (generation && (!generations.insert(generation).second ||
                            history.IsRetired(generation))) ||
            (segment.segment_id && (!generation || !segment.base ||
                                    !ids.insert(*segment.segment_id).second))) {
            return false;
        }
    }
    return true;
}

void CopyRegistry(const StandbySegmentRegistry& source,
                  StandbySegmentRegistry& destination) {
    SegmentGenerationHistory history;
    auto segments = source.GetAllSegments(&history);
    destination.Clear(history);
    for (const auto& segment : segments) {
        destination.OnSegmentMount(segment);
    }
}

bool WaitForCancellation(
    std::chrono::milliseconds delay, const std::function<bool()>& cancelled,
    const BatchOpLogSnapshotProvider::CancellationWait& wait_cancelled) {
    if (wait_cancelled) return wait_cancelled(delay);
    if (!cancelled) {
        std::this_thread::sleep_for(delay);
        return false;
    }
    const auto deadline = std::chrono::steady_clock::now() + delay;
    while (!cancelled()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) return false;
        std::this_thread::sleep_until(
            std::min(deadline, now + std::chrono::milliseconds(100)));
    }
    return true;
}

AttemptResult ReplaySuffix(
    const std::string& cluster_id, HaKvBackend& backend, OpLogApplier& applier,
    const DurablePrefix* baseline, size_t max_batches_per_poll,
    std::chrono::milliseconds poll_interval,
    std::chrono::milliseconds no_progress_timeout,
    const std::function<bool()>& cancelled,
    const BatchOpLogSnapshotProvider::CancellationWait& wait_cancelled) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Replay);
    OpLogBatchStandbyReader reader(cluster_id, backend, applier);
    const DurablePrefix start =
        baseline == nullptr ? DurablePrefix{} : *baseline;
    if (reader.SetBaselineCursor(start) != ErrorCode::OK) {
        return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    }

    HAMetricManager::instance().update_snapshot_runtime(
        [](auto& metrics) { metrics.suffix_batches = 0; });
    // Partial progress and full pages do not resolve a pending suffix wait.
    // Preserve its age so strong revalidation can finish across pages.
    std::optional<std::chrono::steady_clock::time_point> suffix_wait_since;
    for (;;) {
        if (cancelled && cancelled()) {
            return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
        }
        const auto poll_started = std::chrono::steady_clock::now();
        const auto read_mode =
            suffix_wait_since &&
                    poll_started - *suffix_wait_since >= no_progress_timeout
                ? OpLogBatchStandbyReadMode::LINEARIZABLE
                : OpLogBatchStandbyReadMode::SERIALIZABLE;
        auto poll = reader.PollOnce(max_batches_per_poll, read_mode);
        if (cancelled && cancelled()) {
            return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
        }
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.suffix_batches += poll.applied_batches;
            if (poll.durable_prefix_present)
                metrics.durable_batch = std::max(metrics.durable_batch,
                                                 poll.durable_prefix.batch_id);
            metrics.compaction_floor =
                std::max(metrics.compaction_floor, poll.compaction_floor);
        });
        if (poll.error != ErrorCode::OK) {
            return IsRetryableBackendError(poll.error)
                       ? Infrastructure(poll.error)
                       : Invalid(poll.error);
        }
        if (!poll.durable_prefix_present) {
            // A missing prefix cannot prove complete history, even for an
            // empty cluster.
            return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        }
        const uint64_t applied = applier.GetExpectedSequenceId() - 1;
        if (applied == poll.durable_prefix.last_seq) {
            const auto cursor = reader.GetLastAppliedDurablePrefix();
            if (!cursor || *cursor != poll.durable_prefix) {
                return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
            }
            metric_timer.error = 0;
            return {AttemptDisposition::kSuccess,
                    ErrorCode::OK,
                    {.last_included_seq = cursor->last_seq,
                     .last_included_batch_id = cursor->batch_id}};
        }
        if (poll.disposition ==
            OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX) {
            if (!suffix_wait_since) {
                suffix_wait_since = std::chrono::steady_clock::now();
            }
            auto delay = poll_interval;
            if (no_progress_timeout > std::chrono::milliseconds::zero()) {
                const auto elapsed =
                    std::chrono::steady_clock::now() - *suffix_wait_since;
                const auto remaining =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        no_progress_timeout - elapsed);
                delay = std::min(
                    delay,
                    std::max(remaining, std::chrono::milliseconds::zero()));
            }
            if (delay > std::chrono::milliseconds::zero() &&
                WaitForCancellation(delay, cancelled, wait_cancelled)) {
                return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
            }
            continue;
        }
        if (poll.error == ErrorCode::OK && !poll.has_more_pages) {
            suffix_wait_since.reset();
        }
        if (poll.applied_entries == 0) {
            return Invalid(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
        }
    }
}

AttemptResult RestorePointer(
    const std::string& cluster_id, HaKvBackend& backend,
    SnapshotObjectStore& object_store, const std::string& snapshot_root,
    std::string_view pointer_bytes, StandbyMetadataStore& metadata,
    StandbySegmentRegistry& registry, OpLogApplier* supplied_applier,
    size_t max_batches_per_poll, std::chrono::milliseconds poll_interval,
    std::chrono::milliseconds no_progress_timeout,
    const std::function<bool()>& cancelled,
    const BatchOpLogSnapshotProvider::CancellationWait& wait_cancelled) {
    if (cancelled && cancelled()) return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
    auto decoded_descriptor =
        ha::DecodeBatchOpLogSnapshotDescriptor(pointer_bytes);
    if (!decoded_descriptor) {
        return Invalid();
    }
    const auto& descriptor = *decoded_descriptor;
    const std::string expected_manifest_key =
        ha::BuildBatchOpLogSnapshotManifestKey(snapshot_root,
                                               descriptor.snapshot_id);
    if (descriptor.manifest_key != expected_manifest_key) {
        return Invalid();
    }
    const std::string descriptor_key = ha::BuildBatchOpLogSnapshotDescriptorKey(
        snapshot_root, descriptor.snapshot_id);
    if (descriptor_key.empty()) {
        return Invalid();
    }

    auto read_descriptor =
        ReadDescriptorObject(object_store, descriptor_key, pointer_bytes);
    if (read_descriptor.disposition != AttemptDisposition::kSuccess) {
        return read_descriptor;
    }

    std::vector<uint8_t> manifest_bytes;
    auto read_manifest = ReadVerifiedObject(
        object_store, descriptor.manifest_key, descriptor.manifest_size,
        descriptor.manifest_crc32c, manifest_bytes);
    if (read_manifest.disposition != AttemptDisposition::kSuccess) {
        return read_manifest;
    }
    auto decoded_manifest = ha::DecodeBatchOpLogSnapshotManifest(
        std::string_view(reinterpret_cast<const char*>(manifest_bytes.data()),
                         manifest_bytes.size()));
    std::vector<uint8_t>().swap(manifest_bytes);
    if (!decoded_manifest || !SameIdentity(descriptor, *decoded_manifest)) {
        return Invalid();
    }
    const auto& manifest = *decoded_manifest;
    const std::string expected_segments_key =
        ha::BuildBatchOpLogSnapshotSegmentsKey(snapshot_root,
                                               descriptor.snapshot_id);
    if (descriptor.manifest_key != expected_manifest_key ||
        manifest.segments.key != expected_segments_key) {
        return Invalid();
    }

    std::vector<uint8_t> segments_bytes;
    auto read_segments = ReadVerifiedObject(
        object_store, manifest.segments.key, manifest.segments.stored_size,
        manifest.segments.crc32c, segments_bytes);
    if (read_segments.disposition != AttemptDisposition::kSuccess) {
        return read_segments;
    }
    auto decoded_segments = DecodeBatchOpLogSnapshotSegments(segments_bytes);
    std::vector<uint8_t>().swap(segments_bytes);
    if (!decoded_segments ||
        !ValidateSegments(*decoded_segments, manifest.segment_history)) {
        return Invalid();
    }

    if (manifest.object_storage) {
        const auto& objects = *manifest.object_storage;
        if (objects.key != ha::BuildBatchOpLogSnapshotObjectStorageKey(
                               snapshot_root, descriptor.snapshot_id))
            return Invalid();
        std::vector<uint8_t> bytes;
        auto read =
            ReadVerifiedObject(object_store, objects.key, objects.stored_size,
                               objects.crc32c, bytes);
        if (read.disposition != AttemptDisposition::kSuccess) return read;
        ObjectReplicaSnapshot restored;
        if (struct_pack::deserialize_to(restored, bytes) !=
                struct_pack::errc::ok ||
            !metadata.RestoreObjectReplicas(restored))
            return Invalid(ErrorCode::DESERIALIZE_FAIL);
    }
    if (manifest.weight_metadata) {
        const auto& weights = *manifest.weight_metadata;
        if (weights.key != ha::BuildBatchOpLogSnapshotWeightMetadataKey(
                               snapshot_root, descriptor.snapshot_id)) {
            return Invalid();
        }
        std::vector<uint8_t> weight_bytes;
        auto read_weights =
            ReadVerifiedObject(object_store, weights.key, weights.stored_size,
                               weights.crc32c, weight_bytes);
        if (read_weights.disposition != AttemptDisposition::kSuccess) {
            return read_weights;
        }
        auto decoded_weights =
            DecodeBatchOpLogSnapshotWeightMetadata(weight_bytes);
        if (!decoded_weights ||
            !metadata.RestoreWeightMetadata(*decoded_weights)) {
            return Invalid(ErrorCode::DESERIALIZE_FAIL);
        }
    }

    std::unique_ptr<OpLogApplier> owned_applier;
    OpLogApplier* applier = supplied_applier;
    if (applier == nullptr) {
        owned_applier = std::make_unique<OpLogApplier>(&metadata, cluster_id);
        applier = owned_applier.get();
    }
    applier->LoadSegmentRegistry(*decoded_segments, manifest.segment_history);
    const DurablePrefix baseline{.batch_id = descriptor.last_included_batch_id,
                                 .last_seq = descriptor.last_included_seq};
    applier->Recover(baseline.last_seq);

    for (size_t i = 0; i < manifest.object_chunks.size(); ++i) {
        if (cancelled && cancelled()) {
            return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
        }
        const auto& chunk = manifest.object_chunks[i];
        const std::string expected_key =
            ha::BuildBatchOpLogSnapshotObjectChunkKey(
                snapshot_root, descriptor.snapshot_id, i);
        if (chunk.chunk_index != i || chunk.key != expected_key) {
            return Invalid();
        }
        std::vector<uint8_t> chunk_bytes;
        auto read_chunk =
            ReadVerifiedObject(object_store, chunk.key, chunk.stored_size,
                               chunk.crc32c, chunk_bytes);
        if (read_chunk.disposition != AttemptDisposition::kSuccess) {
            return read_chunk;
        }
        auto decoded_chunk = DecodeBatchOpLogSnapshotObjectChunk(
            chunk_bytes, i, chunk.object_count);
        if (!decoded_chunk) {
            return Invalid();
        }
        for (const auto& entry : decoded_chunk->objects) {
            if (cancelled && cancelled()) {
                return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
            }
            if (entry.key.empty() || !TenantId(entry.tenant_id).IsValid()) {
                return Invalid();
            }
            std::unordered_set<ReplicaID> object_ids;
            for (const auto& replica : entry.metadata.replicas) {
                if (replica.id == 0 || !object_ids.insert(replica.id).second) {
                    return Invalid();
                }
            }
            if (!metadata.RestoreMetadata(entry.tenant_id, entry.key,
                                          entry.metadata)) {
                return Invalid();
            }
        }
    }

    auto suffix = ReplaySuffix(cluster_id, backend, *applier, &baseline,
                               max_batches_per_poll, poll_interval,
                               no_progress_timeout, cancelled, wait_cancelled);
    if (suffix.disposition != AttemptDisposition::kSuccess) {
        return suffix;
    }
    ReplicaID live_max_replica_id = 0;
    if (!metadata.ValidateReplicaIds(live_max_replica_id)) {
        return Invalid(ErrorCode::DESERIALIZE_FAIL);
    }
    CopyRegistry(applier->GetSegmentRegistry(), registry);
    uint64_t chunk_bytes = 0;
    for (const auto& chunk : manifest.object_chunks)
        chunk_bytes += chunk.stored_size;
    HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
        metrics.chunk_count = manifest.object_chunks.size();
        metrics.chunk_bytes = chunk_bytes;
        metrics.snapshot_bytes =
            metrics.chunk_bytes + manifest.segments.stored_size +
            (manifest.weight_metadata ? manifest.weight_metadata->stored_size
                                      : 0) +
            (manifest.object_storage ? manifest.object_storage->stored_size
                                     : 0) +
            descriptor.manifest_size + pointer_bytes.size();
    });
    return {AttemptDisposition::kSuccess,
            ErrorCode::OK,
            {.last_included_seq = descriptor.last_included_seq,
             .last_included_batch_id = descriptor.last_included_batch_id,
             .last_applied_seq = suffix.value.last_included_seq,
             .last_applied_batch_id = suffix.value.last_included_batch_id,
             .producer_view_version = descriptor.producer_view_version,
             .max_replica_id = live_max_replica_id}};
}

AttemptResult RestoreCompleteOpLog(
    const std::string& cluster_id, HaKvBackend& backend,
    StandbyMetadataStore& metadata, StandbySegmentRegistry& registry,
    OpLogApplier* supplied_applier, size_t max_batches_per_poll,
    std::chrono::milliseconds poll_interval,
    std::chrono::milliseconds no_progress_timeout,
    const std::function<bool()>& cancelled,
    const BatchOpLogSnapshotProvider::CancellationWait& wait_cancelled) {
    if (cancelled && cancelled()) return Invalid(ErrorCode::ETCD_CTX_CANCELLED);
    std::unique_ptr<OpLogApplier> owned_applier;
    OpLogApplier* applier = supplied_applier;
    if (applier == nullptr) {
        owned_applier = std::make_unique<OpLogApplier>(&metadata, cluster_id);
        applier = owned_applier.get();
    }
    applier->Recover(0);
    applier->LoadSegmentRegistry({});
    OpLogBatchStorage storage(cluster_id, backend);
    DurablePrefix durable_prefix;
    const ErrorCode init_error = storage.InitDurablePrefix(durable_prefix);
    if (init_error != ErrorCode::OK) {
        return IsRetryableBackendError(init_error) ? Infrastructure(init_error)
                                                   : Invalid(init_error);
    }
    auto replay = ReplaySuffix(cluster_id, backend, *applier, nullptr,
                               max_batches_per_poll, poll_interval,
                               no_progress_timeout, cancelled, wait_cancelled);
    if (replay.disposition != AttemptDisposition::kSuccess) {
        return replay;
    }
    ReplicaID max_replica_id = 0;
    if (!metadata.ValidateReplicaIds(max_replica_id)) {
        return Invalid(ErrorCode::DESERIALIZE_FAIL);
    }
    CopyRegistry(applier->GetSegmentRegistry(), registry);
    replay.value.max_replica_id = max_replica_id;
    replay.value.last_applied_seq = replay.value.last_included_seq;
    replay.value.last_applied_batch_id = replay.value.last_included_batch_id;
    return replay;
}

}  // namespace

BatchOpLogSnapshotProvider::BatchOpLogSnapshotProvider(
    std::string cluster_id, HaKvBackend& backend,
    SnapshotObjectStore& object_store, std::string snapshot_root,
    size_t max_batches_per_poll, std::chrono::milliseconds poll_interval,
    std::chrono::milliseconds no_progress_timeout)
    : cluster_id_(std::move(cluster_id)),
      backend_(backend),
      object_store_(object_store),
      snapshot_root_(std::move(snapshot_root)),
      max_batches_per_poll_(max_batches_per_poll),
      poll_interval_(poll_interval),
      no_progress_timeout_(no_progress_timeout) {}

tl::expected<BatchOpLogSnapshotRestoreResult, ErrorCode>
BatchOpLogSnapshotProvider::RestoreBaseline(StandbyMetadataStore& metadata,
                                            StandbySegmentRegistry& registry,
                                            OpLogApplier* applier,
                                            uint64_t minimum_snapshot_batch,
                                            std::function<bool()> cancelled,
                                            CancellationWait wait_cancelled) {
    HAMetricManager::SnapshotOperationTimer metric_timer(
        HAMetricManager::SnapshotOperation::Bootstrap);
    metadata.Clear();
    registry.Clear();
    if (!NormalizeAndValidateClusterId(cluster_id_) || cluster_id_.empty() ||
        snapshot_root_.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    OpLogBatchStorage storage(cluster_id_, backend_);
    uint64_t floor = 0;
    const auto floor_error = storage.ReadCompactionFloor(floor);
    if (floor_error != ErrorCode::OK &&
        floor_error != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return tl::make_unexpected(floor_error);
    }
    if (floor_error == ErrorCode::OK) {
        minimum_snapshot_batch = std::max(minimum_snapshot_batch, floor);
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            metrics.compaction_floor =
                std::max(metrics.compaction_floor, floor);
        });
    }

    for (const std::string& pointer_key :
         {ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
          ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_)}) {
        if (cancelled && cancelled())
            return tl::make_unexpected(ErrorCode::ETCD_CTX_CANCELLED);
        std::string pointer_bytes;
        const ErrorCode pointer_error =
            backend_.Get(pointer_key, pointer_bytes);
        const bool latest =
            pointer_key == ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_);
        if (pointer_error == ErrorCode::ETCD_KEY_NOT_EXIST) {
            HAMetricManager::instance().update_snapshot_runtime(
                [&](auto& metrics) {
                    (latest ? metrics.latest_created_at_ms
                            : metrics.fallback_created_at_ms) = std::nullopt;
                    (latest ? metrics.latest_batch : metrics.fallback_batch) =
                        0;
                });
            continue;
        }
        if (pointer_error != ErrorCode::OK) {
            return tl::make_unexpected(pointer_error);
        }

        auto descriptor = ha::DecodeBatchOpLogSnapshotDescriptor(pointer_bytes);
        HAMetricManager::instance().update_snapshot_runtime([&](auto& metrics) {
            (latest ? metrics.latest_created_at_ms
                    : metrics.fallback_created_at_ms) =
                descriptor ? std::optional<int64_t>(descriptor->created_at_ms)
                           : std::nullopt;
            (latest ? metrics.latest_batch : metrics.fallback_batch) =
                descriptor ? descriptor->last_included_batch_id : 0;
        });
        if (!descriptor ||
            descriptor->last_included_batch_id < minimum_snapshot_batch) {
            continue;
        }
        auto attempt = RestorePointer(
            cluster_id_, backend_, object_store_, snapshot_root_, pointer_bytes,
            metadata, registry, applier, max_batches_per_poll_, poll_interval_,
            no_progress_timeout_, cancelled, wait_cancelled);
        if (cancelled && cancelled()) {
            attempt = Invalid(ErrorCode::ETCD_CTX_CANCELLED);
        }
        if (attempt.disposition == AttemptDisposition::kSuccess) {
            return metric_timer.Success(attempt.value);
        }
        metadata.Clear();
        registry.Clear();
        if (applier != nullptr) {
            applier->Recover(0);
            applier->LoadSegmentRegistry({});
        }
        if (attempt.disposition == AttemptDisposition::kInfrastructure ||
            attempt.error == ErrorCode::ETCD_CTX_CANCELLED) {
            return tl::make_unexpected(attempt.error);
        }
    }

    if (minimum_snapshot_batch != 0) {
        return tl::make_unexpected(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP);
    }
    auto full_replay =
        RestoreCompleteOpLog(cluster_id_, backend_, metadata, registry, applier,
                             max_batches_per_poll_, poll_interval_,
                             no_progress_timeout_, cancelled, wait_cancelled);
    if (cancelled && cancelled()) {
        full_replay = Invalid(ErrorCode::ETCD_CTX_CANCELLED);
    }
    if (full_replay.disposition != AttemptDisposition::kSuccess) {
        metadata.Clear();
        registry.Clear();
        return tl::make_unexpected(full_replay.error);
    }
    return metric_timer.Success(full_replay.value);
}

}  // namespace mooncake
