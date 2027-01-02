#include "ha/snapshot/batch_oplog/writer.h"

#include <utility>
#include <vector>

#include <glog/logging.h>

#include "crc32c.h"
#include "ha/snapshot/batch_oplog/codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha_metric_manager.h"

namespace mooncake {

namespace {

tl::expected<void, std::string> VerifyObject(SnapshotObjectStore& object_store,
                                             const std::string& key,
                                             uint64_t expected_size,
                                             uint32_t expected_crc32c) {
    auto inspection = object_store.InspectObject(key);
    if (!inspection) {
        return tl::make_unexpected("Failed to inspect snapshot object " + key +
                                   ": " + inspection.error());
    }
    if (inspection->stored_size != expected_size) {
        return tl::make_unexpected("Snapshot object size mismatch: " + key);
    }
    if (inspection->crc32c) {
        if (*inspection->crc32c != expected_crc32c) {
            return tl::make_unexpected("Snapshot object CRC32C mismatch: " +
                                       key);
        }
        return {};
    }

    std::vector<uint8_t> downloaded;
    auto download = object_store.DownloadBuffer(key, downloaded);
    if (!download) {
        return tl::make_unexpected("Failed to read back snapshot object " +
                                   key + ": " + download.error());
    }
    if (downloaded.size() != expected_size ||
        Crc32cValue(downloaded.data(), downloaded.size()) != expected_crc32c) {
        return tl::make_unexpected("Snapshot object readback mismatch: " + key);
    }
    return {};
}

void CleanupCandidatePrefix(SnapshotObjectStore& object_store,
                            const std::string& prefix) {
    auto cleanup = object_store.DeleteObjectsWithPrefix(prefix);
    if (!cleanup) {
        LOG(WARNING) << "Failed to clean snapshot candidate " << prefix << ": "
                     << cleanup.error();
    }
}

}  // namespace

tl::expected<StagedBatchOpLogSnapshot, BatchOpLogStageError>
BatchOpLogSnapshotWriter::Stage(const BatchOpLogSnapshotSource& source,
                                const std::string& snapshot_root,
                                const std::string& snapshot_id,
                                size_t chunk_object_count,
                                int64_t created_at_ms,
                                const BatchOpLogStageOptions& options) {
    const auto started_at = std::chrono::steady_clock::now();
    bool candidate_touched = false;
    bool was_cancelled = false;
    bool succeeded = false;
    const std::string prefix =
        ha::BuildBatchOpLogSnapshotArtifactPrefix(snapshot_root, snapshot_id);

    auto is_cancelled = [&options] {
        return options.is_cancelled && options.is_cancelled();
    };
    struct StageCleanupGuard {
        SnapshotObjectStore& store;
        const std::string& prefix;
        bool& candidate_touched;
        bool& was_cancelled;
        bool& succeeded;
        bool cleanup_on_failure;
        std::chrono::steady_clock::time_point started_at;

        ~StageCleanupGuard() {
            if (succeeded) {
                return;
            }
            if (candidate_touched && cleanup_on_failure && !prefix.empty()) {
                CleanupCandidatePrefix(store, prefix);
            }
            if (!was_cancelled) {
                HAMetricManager::instance().record_snapshot_operation(
                    HAMetricManager::SnapshotOperation::Upload, -1, started_at);
            }
        }
    } stage_guard{object_store_, prefix,    candidate_touched,
                  was_cancelled, succeeded, options.cleanup_on_failure,
                  started_at};

    auto fail = [&](std::string error, bool cancelled)
        -> tl::expected<StagedBatchOpLogSnapshot, BatchOpLogStageError> {
        was_cancelled = cancelled;
        return tl::make_unexpected(BatchOpLogStageError{
            .message = std::move(error),
            .cancelled = cancelled,
            .candidate_touched = candidate_touched,
        });
    };

    const std::string expected_id_prefix =
        std::to_string(source.cursor.batch_id) + "-";
    if (prefix.empty() || !snapshot_id.starts_with(expected_id_prefix) ||
        (source.cursor.last_seq == 0) != (source.cursor.batch_id == 0) ||
        source.producer_view_version < 0 || chunk_object_count == 0 ||
        created_at_ms < 0) {
        return fail("Invalid batch OpLog snapshot writer arguments", false);
    }

    if (is_cancelled()) {
        return fail("Batch OpLog snapshot stage was cancelled", true);
    }

    std::vector<std::string> existing;
    auto list = object_store_.ListObjectsWithPrefix(prefix, existing);
    if (!list) {
        return fail(
            "Failed to check snapshot candidate prefix: " + list.error(),
            false);
    }
    if (!existing.empty()) {
        return fail("Snapshot candidate prefix already exists: " + prefix,
                    false);
    }

    const WeightMetadataSnapshot weight_metadata =
        source.metadata_store.SnapshotWeightMetadata();
    const ObjectReplicaSnapshot object_storage =
        source.metadata_store.SnapshotObjectReplicas();

    ha::BatchOpLogSnapshotManifest manifest;
    const auto& weights = weight_metadata;
    const bool has_weight_state =
        !weights.metadata.empty() || !weights.leases.empty() ||
        !weights.operations.empty() || weights.next_lease_id != 1 ||
        weights.next_operation_id != 1 ||
        (weights.lineages.has_value() && !weights.lineages->empty()) ||
        object_storage.target.has_value();
    if (has_weight_state) {
        manifest.schema_version = ha::kBatchOpLogWeightSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogWeightSnapshotFormat;
    }
    if (object_storage.target) {
        manifest.schema_version = ha::kBatchOpLogObjectSnapshotSchemaVersion;
        manifest.snapshot_format = ha::kBatchOpLogObjectSnapshotFormat;
    }
    manifest.snapshot_id = snapshot_id;
    manifest.segment_history = source.segment_history;
    manifest.last_included_seq = source.cursor.last_seq;
    manifest.last_included_batch_id = source.cursor.batch_id;
    manifest.producer_view_version = source.producer_view_version;

    if (is_cancelled()) {
        return fail("Batch OpLog snapshot stage was cancelled", true);
    }

    const std::string segments_key =
        ha::BuildBatchOpLogSnapshotSegmentsKey(snapshot_root, snapshot_id);
    auto segments = EncodeBatchOpLogSnapshotSegments(source.segments);
    manifest.segments = {
        .key = segments_key,
        .stored_size = segments.size(),
        .crc32c = Crc32cValue(segments.data(), segments.size()),
    };
    candidate_touched = true;
    auto upload = object_store_.UploadBuffer(segments_key, segments);
    if (!upload) {
        return fail("Failed to upload snapshot segments: " + upload.error(),
                    false);
    }
    std::vector<uint8_t>().swap(segments);

    if (has_weight_state) {
        if (is_cancelled()) {
            return fail("Batch OpLog snapshot stage was cancelled", true);
        }
        const std::string weights_key =
            ha::BuildBatchOpLogSnapshotWeightMetadataKey(snapshot_root,
                                                         snapshot_id);
        auto weights = EncodeBatchOpLogSnapshotWeightMetadata(weight_metadata);
        manifest.weight_metadata = ha::BatchOpLogSnapshotObjectDescriptor{
            .key = weights_key,
            .stored_size = weights.size(),
            .crc32c = Crc32cValue(weights.data(), weights.size()),
        };
        upload = object_store_.UploadBuffer(weights_key, weights);
        if (!upload) {
            return fail(
                "Failed to upload snapshot weight metadata: " + upload.error(),
                false);
        }
        std::vector<uint8_t>().swap(weights);
    }

    if (object_storage.target) {
        if (is_cancelled()) {
            return fail("Batch OpLog snapshot stage was cancelled", true);
        }
        auto bytes =
            struct_pack::serialize<std::vector<uint8_t>>(object_storage);
        const auto key = ha::BuildBatchOpLogSnapshotObjectStorageKey(
            snapshot_root, snapshot_id);
        manifest.object_storage = ha::BatchOpLogSnapshotObjectDescriptor{
            .key = key,
            .stored_size = bytes.size(),
            .crc32c = Crc32cValue(bytes.data(), bytes.size()),
        };
        upload = object_store_.UploadBuffer(key, bytes);
        if (!upload) {
            return fail(
                "Failed to upload object storage state: " + upload.error(),
                false);
        }
    }

    auto cursor = source.metadata_store.BeginSnapshotTraversal();
    uint64_t chunk_index = 0;
    while (!cursor.done()) {
        if (is_cancelled()) {
            return fail("Batch OpLog snapshot stage was cancelled", true);
        }
        std::vector<StandbyObjectEntry> objects;
        if (!source.metadata_store.CopyNextSnapshotChunk(chunk_object_count,
                                                         cursor, objects)) {
            return fail("Batch OpLog snapshot traversal failed", false);
        }
        if (objects.empty()) {
            return fail("Batch OpLog snapshot returned an empty chunk", false);
        }

        const size_t object_count = objects.size();
        auto encoded = EncodeBatchOpLogSnapshotObjectChunk(chunk_index,
                                                           std::move(objects));
        const std::string key = ha::BuildBatchOpLogSnapshotObjectChunkKey(
            snapshot_root, snapshot_id, chunk_index);
        ha::BatchOpLogSnapshotChunkDescriptor descriptor{
            .chunk_index = chunk_index,
            .key = key,
            .object_count = object_count,
            .stored_size = encoded.size(),
            .crc32c = Crc32cValue(encoded.data(), encoded.size()),
        };
        upload = object_store_.UploadBuffer(key, encoded);
        if (!upload) {
            return fail(
                "Failed to upload snapshot object chunk: " + upload.error(),
                false);
        }
        manifest.object_chunks.push_back(std::move(descriptor));
        ++chunk_index;
    }

    if (is_cancelled()) {
        return fail("Batch OpLog snapshot stage was cancelled", true);
    }

    succeeded = true;
    return StagedBatchOpLogSnapshot{
        .snapshot_root = snapshot_root,
        .snapshot_id = snapshot_id,
        .artifact_prefix = prefix,
        .created_at_ms = created_at_ms,
        .started_at = started_at,
        .manifest = std::move(manifest),
    };
}

tl::expected<std::string, std::string> BatchOpLogSnapshotWriter::Commit(
    const StagedBatchOpLogSnapshot& staged) {
    struct CommitGuard {
        SnapshotObjectStore& store;
        const std::string& prefix;
        std::chrono::steady_clock::time_point started_at;
        int64_t error{-1};
        ~CommitGuard() {
            if (error != 0 && !prefix.empty()) {
                CleanupCandidatePrefix(store, prefix);
            }
            HAMetricManager::instance().record_snapshot_operation(
                HAMetricManager::SnapshotOperation::Upload, error, started_at);
        }
    } metric_guard{object_store_, staged.artifact_prefix, staged.started_at};
    auto fail =
        [&](std::string error) -> tl::expected<std::string, std::string> {
        return tl::make_unexpected(std::move(error));
    };

    const auto& manifest = staged.manifest;
    auto verify =
        VerifyObject(object_store_, manifest.segments.key,
                     manifest.segments.stored_size, manifest.segments.crc32c);
    if (!verify) {
        return fail(std::move(verify.error()));
    }
    if (manifest.object_storage) {
        const auto& objects = *manifest.object_storage;
        verify = VerifyObject(object_store_, objects.key, objects.stored_size,
                              objects.crc32c);
        if (!verify) return fail(std::move(verify.error()));
    }
    if (manifest.weight_metadata) {
        verify = VerifyObject(object_store_, manifest.weight_metadata->key,
                              manifest.weight_metadata->stored_size,
                              manifest.weight_metadata->crc32c);
        if (!verify) {
            return fail(std::move(verify.error()));
        }
    }
    for (const auto& chunk : manifest.object_chunks) {
        verify = VerifyObject(object_store_, chunk.key, chunk.stored_size,
                              chunk.crc32c);
        if (!verify) {
            return fail(std::move(verify.error()));
        }
    }

    const std::string manifest_key = ha::BuildBatchOpLogSnapshotManifestKey(
        staged.snapshot_root, staged.snapshot_id);
    const std::string manifest_json =
        ha::EncodeBatchOpLogSnapshotManifest(manifest);
    const uint32_t manifest_crc32c =
        Crc32cValue(manifest_json.data(), manifest_json.size());
    auto upload = object_store_.UploadString(manifest_key, manifest_json);
    if (!upload) {
        return fail("Failed to upload snapshot manifest: " + upload.error());
    }
    verify = VerifyObject(object_store_, manifest_key, manifest_json.size(),
                          manifest_crc32c);
    if (!verify) {
        return fail(std::move(verify.error()));
    }

    ha::BatchOpLogSnapshotDescriptor descriptor;
    descriptor.schema_version = manifest.schema_version;
    descriptor.snapshot_format = manifest.snapshot_format;
    descriptor.snapshot_id = staged.snapshot_id;
    descriptor.last_included_seq = manifest.last_included_seq;
    descriptor.last_included_batch_id = manifest.last_included_batch_id;
    descriptor.producer_view_version = manifest.producer_view_version;
    descriptor.manifest_key = manifest_key;
    descriptor.manifest_size = manifest_json.size();
    descriptor.manifest_crc32c = manifest_crc32c;
    descriptor.created_at_ms = staged.created_at_ms;

    const std::string descriptor_json =
        ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
    const std::string descriptor_key = ha::BuildBatchOpLogSnapshotDescriptorKey(
        staged.snapshot_root, staged.snapshot_id);
    upload = object_store_.UploadString(descriptor_key, descriptor_json);
    if (!upload) {
        return fail("Failed to upload snapshot descriptor: " + upload.error());
    }
    verify = VerifyObject(
        object_store_, descriptor_key, descriptor_json.size(),
        Crc32cValue(descriptor_json.data(), descriptor_json.size()));
    if (!verify) {
        return fail(std::move(verify.error()));
    }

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
            manifest_json.size() + descriptor_json.size();
    });
    metric_guard.error = 0;
    return descriptor_json;
}

tl::expected<std::string, std::string> BatchOpLogSnapshotWriter::Write(
    const BatchOpLogSnapshotSource& source, const std::string& snapshot_root,
    const std::string& snapshot_id, size_t chunk_object_count,
    int64_t created_at_ms) {
    auto staged = Stage(source, snapshot_root, snapshot_id, chunk_object_count,
                        created_at_ms);
    if (!staged) {
        return tl::make_unexpected(std::move(staged.error().message));
    }
    return Commit(*staged);
}

}  // namespace mooncake
