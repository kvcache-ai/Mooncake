#include "ha/persistence/metadata_persistence_store.h"

#include <chrono>
#include <utility>

#include <glog/logging.h>

namespace mooncake {
namespace ha {
namespace persistence {

namespace {

uint64_t NowEpochMs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

}  // namespace

MetadataPersistenceStore::MetadataPersistenceStore(
    std::shared_ptr<PersistenceKvDriver> driver,
    MetadataPersistenceStoreOptions options,
    std::shared_ptr<MetadataCodec> codec)
    : driver_(std::move(driver)),
      codec_(codec ? std::move(codec)
                   : CreateProtobufMetadataCodec(options.envelope_options)),
      options_(options) {
    CHECK(driver_ != nullptr) << "PersistenceKvDriver must not be null";
    CHECK(codec_ != nullptr) << "MetadataCodec must not be null";
}

std::optional<SchemaMeta> MetadataPersistenceStore::ActiveSchemaMeta() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return active_schema_;
}

ErrorCode MetadataPersistenceStore::OpenAndFence(uint64_t epoch) {
    if (epoch == 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!driver_->Capabilities().server_side_epoch_fence &&
        !options_.allow_client_side_fencing_only) {
        LOG(ERROR) << "Persistence driver does not support server-side epoch "
                      "fencing and allow_client_side_fencing_only is false";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
    }

    const ErrorCode fence_err = driver_->FenceEpoch(epoch);
    if (fence_err != ErrorCode::OK) {
        return fence_err;
    }

    auto existing = driver_->GetSchemaMeta();
    if (!existing) {
        return existing.error();
    }

    SchemaMeta resolved;
    if (!existing->has_value()) {
        resolved.schema_version = options_.supported_schema_version;
        resolved.min_reader_version = 1;
        resolved.write_format_version = options_.supported_schema_version;
        resolved.updated_epoch = epoch;
        resolved.updated_at_ms = NowEpochMs();

        auto encoded = codec_->EncodeSchemaMeta(resolved);
        if (!encoded) {
            return encoded.error();
        }
        const ErrorCode put_err = driver_->PutSchemaMeta(epoch, *encoded);
        if (put_err != ErrorCode::OK) {
            return put_err;
        }
    } else {
        auto decoded = codec_->DecodeSchemaMeta(**existing);
        if (!decoded) {
            LOG(ERROR) << "Failed to decode persisted SchemaMetaRecord: "
                       << toString(decoded.error());
            return decoded.error();
        }
        if (decoded->min_reader_version > options_.supported_schema_version ||
            decoded->write_format_version > options_.supported_schema_version) {
            LOG(ERROR) << "Persisted schema incompatible: min_reader_version="
                       << decoded->min_reader_version
                       << ", write_format_version="
                       << decoded->write_format_version
                       << ", supported_schema_version="
                       << options_.supported_schema_version;
            return ErrorCode::SCHEMA_INCOMPATIBLE;
        }
        resolved = std::move(*decoded);
    }

    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        active_schema_ = std::move(resolved);
    }
    active_epoch_.store(epoch, std::memory_order_release);
    return ErrorCode::OK;
}

tl::expected<std::vector<std::optional<PersistedObject>>, ErrorCode>
MetadataPersistenceStore::BatchGetObjects(std::span<const ObjectKeyRef> keys) {
    if (keys.empty()) {
        return std::vector<std::optional<PersistedObject>>{};
    }

    auto raw_blobs = driver_->BatchGetObjects(keys);
    if (!raw_blobs) {
        return tl::make_unexpected(raw_blobs.error());
    }
    if (raw_blobs->size() != keys.size()) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::vector<std::optional<PersistedObject>> results;
    results.reserve(raw_blobs->size());
    for (const auto& maybe_blob : *raw_blobs) {
        if (!maybe_blob.has_value()) {
            results.emplace_back(std::nullopt);
            continue;
        }
        auto decoded = codec_->DecodeObject(*maybe_blob);
        if (!decoded) {
            return tl::make_unexpected(decoded.error());
        }
        results.emplace_back(std::move(*decoded));
    }
    return results;
}

ErrorCode MetadataPersistenceStore::BatchPutObjects(
    std::span<const ObjectPutMutation> puts) {
    if (puts.empty()) {
        return ErrorCode::OK;
    }
    const uint64_t epoch = ActiveEpoch();
    if (epoch == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    std::vector<EncodedObjectPut> encoded_puts;
    encoded_puts.reserve(puts.size());
    for (const auto& put : puts) {
        PersistedObject obj = put.object;
        if (obj.write_epoch == 0) {
            obj.write_epoch = epoch;
        }
        auto obj_blob = codec_->EncodeObject(obj);
        if (!obj_blob) {
            return obj_blob.error();
        }
        EncodedObjectPut encoded;
        encoded.tenant_id = put.tenant_id;
        encoded.key = put.key;
        encoded.object_blob = std::move(*obj_blob);
        encoded.allocs.reserve(put.allocs.size());
        for (const auto& [seg_id, alloc] : put.allocs) {
            auto alloc_blob = codec_->EncodeSegmentAlloc(alloc);
            if (!alloc_blob) {
                return alloc_blob.error();
            }
            encoded.allocs.push_back(EncodedSegmentAlloc{
                .seg_id = seg_id,
                .offset = alloc.offset,
                .blob = std::move(*alloc_blob),
            });
        }
        encoded_puts.push_back(std::move(encoded));
    }

    return driver_->BatchPutObjects(epoch, encoded_puts);
}

ErrorCode MetadataPersistenceStore::BatchDeleteObjects(
    std::span<const ObjectDeleteMutation> dels) {
    if (dels.empty()) {
        return ErrorCode::OK;
    }
    const uint64_t epoch = ActiveEpoch();
    if (epoch == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    std::vector<EncodedObjectDelete> encoded_dels;
    encoded_dels.reserve(dels.size());
    for (const auto& del : dels) {
        EncodedObjectDelete encoded;
        encoded.tenant_id = del.tenant_id;
        encoded.key = del.key;
        encoded.removed_allocs = del.removed_allocs;
        if (del.updated_object.has_value()) {
            PersistedObject updated = *del.updated_object;
            if (updated.write_epoch == 0) {
                updated.write_epoch = epoch;
            }
            auto blob = codec_->EncodeObject(updated);
            if (!blob) {
                return blob.error();
            }
            encoded.updated_object_blob = std::move(*blob);
        }
        encoded_dels.push_back(std::move(encoded));
    }

    return driver_->BatchDeleteObjects(epoch, encoded_dels);
}

ErrorCode MetadataPersistenceStore::ScanSegmentAllocations(
    std::string_view seg_id, std::function<bool(PersistedSegmentAlloc&&)> cb) {
    if (!cb) {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode decode_error = ErrorCode::OK;
    const ErrorCode scan_err = driver_->ScanSegmentAllocations(
        seg_id, [&](uint64_t offset, std::string_view blob) -> bool {
            auto decoded = codec_->DecodeSegmentAlloc(offset, blob);
            if (!decoded) {
                decode_error = decoded.error();
                return false;
            }
            return cb(std::move(*decoded));
        });
    if (decode_error != ErrorCode::OK) {
        return decode_error;
    }
    return scan_err;
}

ErrorCode MetadataPersistenceStore::DeleteSegmentAllocations(
    std::string_view seg_id) {
    const uint64_t epoch = ActiveEpoch();
    if (epoch == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    return driver_->DeleteSegmentAllocations(epoch, seg_id);
}

tl::expected<std::vector<std::pair<std::string, PersistedSegment>>, ErrorCode>
MetadataPersistenceStore::LoadAllSegments() {
    auto raw_entries = driver_->CtrlLoadAll(CtrlTable::kSegment);
    if (!raw_entries) {
        return tl::make_unexpected(raw_entries.error());
    }
    std::vector<std::pair<std::string, PersistedSegment>> segments;
    segments.reserve(raw_entries->size());
    for (const auto& [key, raw_blob] : *raw_entries) {
        auto decoded = codec_->DecodeSegment(raw_blob);
        if (!decoded) {
            return tl::make_unexpected(decoded.error());
        }
        segments.emplace_back(key, std::move(*decoded));
    }
    return segments;
}

ErrorCode MetadataPersistenceStore::UpsertSegments(
    std::span<const std::pair<std::string, PersistedSegment>> segments) {
    if (segments.empty()) {
        return ErrorCode::OK;
    }
    const uint64_t epoch = ActiveEpoch();
    if (epoch == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    std::vector<EncodedCtrlOp> ops;
    ops.reserve(segments.size());
    for (const auto& [key, seg] : segments) {
        auto blob = codec_->EncodeSegment(seg);
        if (!blob) {
            return blob.error();
        }
        ops.push_back(EncodedCtrlOp{
            .table = CtrlTable::kSegment,
            .key = key,
            .blob = std::move(*blob),
        });
    }
    return driver_->CtrlMutate(epoch, ops);
}

ErrorCode MetadataPersistenceStore::DeleteSegments(
    std::span<const std::string_view> segment_keys) {
    if (segment_keys.empty()) {
        return ErrorCode::OK;
    }
    const uint64_t epoch = ActiveEpoch();
    if (epoch == 0) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    std::vector<EncodedCtrlOp> ops;
    ops.reserve(segment_keys.size());
    for (std::string_view key : segment_keys) {
        ops.push_back(EncodedCtrlOp{
            .table = CtrlTable::kSegment,
            .key = std::string(key),
            .blob = std::nullopt,
        });
    }
    return driver_->CtrlMutate(epoch, ops);
}

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
