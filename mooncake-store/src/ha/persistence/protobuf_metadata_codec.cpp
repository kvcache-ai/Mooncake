#include "ha/persistence/metadata_codec.h"

#include <utility>

#include <google/protobuf/unknown_field_set.h>

#include "persist/common.pb.h"
#include "persist/object.pb.h"
#include "persist/segment.pb.h"

namespace mooncake {
namespace ha {
namespace persistence {

namespace {

namespace pb = ::mooncake::store::persist;

// Preserves Protobuf UnknownFieldSet as standard wire-format bytes using only
// public Protobuf APIs so older binaries preserve newer fields across RMW.
template <typename ProtoMsg>
bool ExportUnknownFields(const ProtoMsg& msg, std::string& out) {
    const auto& ufs = msg.GetReflection()->GetUnknownFields(msg);
    if (ufs.empty()) {
        out.clear();
        return true;
    }
    ProtoMsg unknown_only;
    unknown_only.GetReflection()
        ->MutableUnknownFields(&unknown_only)
        ->MergeFrom(ufs);
    return unknown_only.SerializeToString(&out);
}

template <typename ProtoMsg>
bool ImportUnknownFields(std::string_view wire_bytes, ProtoMsg& msg) {
    if (wire_bytes.empty()) {
        return true;
    }
    ProtoMsg parsed;
    if (!parsed.ParsePartialFromArray(wire_bytes.data(),
                                      static_cast<int>(wire_bytes.size()))) {
        return false;
    }
    const auto& ufs = parsed.GetReflection()->GetUnknownFields(parsed);
    if (!ufs.empty()) {
        msg.GetReflection()->MutableUnknownFields(&msg)->MergeFrom(ufs);
    }
    return true;
}

void ToProtoUuid(const UUID& uuid, pb::Uuid* out) {
    out->set_first(uuid.first);
    out->set_second(uuid.second);
}

UUID FromProtoUuid(const pb::Uuid& in) { return UUID{in.first(), in.second()}; }

pb::DataType ToProtoDataType(ObjectDataType type) {
    switch (type) {
        case ObjectDataType::UNKNOWN:
            return pb::DATA_TYPE_UNKNOWN;
        case ObjectDataType::KVCACHE:
            return pb::DATA_TYPE_KVCACHE;
        case ObjectDataType::TENSOR:
            return pb::DATA_TYPE_TENSOR;
        case ObjectDataType::WEIGHT:
            return pb::DATA_TYPE_WEIGHT;
        case ObjectDataType::SAMPLE:
            return pb::DATA_TYPE_SAMPLE;
        case ObjectDataType::ACTIVATION:
            return pb::DATA_TYPE_ACTIVATION;
        case ObjectDataType::GRADIENT:
            return pb::DATA_TYPE_GRADIENT;
        case ObjectDataType::OPTIMIZER_STATE:
            return pb::DATA_TYPE_OPTIMIZER_STATE;
        case ObjectDataType::METADATA:
            return pb::DATA_TYPE_METADATA;
        case ObjectDataType::GENERAL:
            return pb::DATA_TYPE_GENERAL;
    }
    return pb::DATA_TYPE_UNKNOWN;
}

ObjectDataType FromProtoDataType(pb::DataType type) {
    switch (type) {
        case pb::DATA_TYPE_UNKNOWN:
            return ObjectDataType::UNKNOWN;
        case pb::DATA_TYPE_KVCACHE:
            return ObjectDataType::KVCACHE;
        case pb::DATA_TYPE_TENSOR:
            return ObjectDataType::TENSOR;
        case pb::DATA_TYPE_WEIGHT:
            return ObjectDataType::WEIGHT;
        case pb::DATA_TYPE_SAMPLE:
            return ObjectDataType::SAMPLE;
        case pb::DATA_TYPE_ACTIVATION:
            return ObjectDataType::ACTIVATION;
        case pb::DATA_TYPE_GRADIENT:
            return ObjectDataType::GRADIENT;
        case pb::DATA_TYPE_OPTIMIZER_STATE:
            return ObjectDataType::OPTIMIZER_STATE;
        case pb::DATA_TYPE_METADATA:
            return ObjectDataType::METADATA;
        case pb::DATA_TYPE_GENERAL:
            return ObjectDataType::GENERAL;
        default:
            return ObjectDataType::UNKNOWN;
    }
}

pb::KvCacheKind ToProtoKvCacheKind(KVCacheKind kind) {
    switch (kind) {
        case KVCacheKind::UNSPECIFIED:
            return pb::KV_CACHE_KIND_UNSPECIFIED;
        case KVCacheKind::FULL:
            return pb::KV_CACHE_KIND_FULL;
        case KVCacheKind::SWA:
            return pb::KV_CACHE_KIND_SWA;
        case KVCacheKind::DSA:
            return pb::KV_CACHE_KIND_DSA;
        case KVCacheKind::INDEXER:
            return pb::KV_CACHE_KIND_INDEXER;
        case KVCacheKind::MLA:
            return pb::KV_CACHE_KIND_MLA;
        case KVCacheKind::MAMBA:
            return pb::KV_CACHE_KIND_MAMBA;
        case KVCacheKind::LINEAR:
            return pb::KV_CACHE_KIND_LINEAR;
    }
    return pb::KV_CACHE_KIND_UNSPECIFIED;
}

KVCacheKind FromProtoKvCacheKind(pb::KvCacheKind kind) {
    switch (kind) {
        case pb::KV_CACHE_KIND_UNSPECIFIED:
            return KVCacheKind::UNSPECIFIED;
        case pb::KV_CACHE_KIND_FULL:
            return KVCacheKind::FULL;
        case pb::KV_CACHE_KIND_SWA:
            return KVCacheKind::SWA;
        case pb::KV_CACHE_KIND_DSA:
            return KVCacheKind::DSA;
        case pb::KV_CACHE_KIND_INDEXER:
            return KVCacheKind::INDEXER;
        case pb::KV_CACHE_KIND_MLA:
            return KVCacheKind::MLA;
        case pb::KV_CACHE_KIND_MAMBA:
            return KVCacheKind::MAMBA;
        case pb::KV_CACHE_KIND_LINEAR:
            return KVCacheKind::LINEAR;
        default:
            return KVCacheKind::UNSPECIFIED;
    }
}

pb::ReplicaStatus ToProtoReplicaStatus(ReplicaStatus status) {
    switch (status) {
        case ReplicaStatus::UNDEFINED:
            return pb::REPLICA_STATUS_UNDEFINED;
        case ReplicaStatus::INITIALIZED:
            return pb::REPLICA_STATUS_INITIALIZED;
        case ReplicaStatus::PROCESSING:
            return pb::REPLICA_STATUS_PROCESSING;
        case ReplicaStatus::COMPLETE:
            return pb::REPLICA_STATUS_COMPLETE;
        case ReplicaStatus::REMOVED:
            return pb::REPLICA_STATUS_REMOVED;
        case ReplicaStatus::FAILED:
            return pb::REPLICA_STATUS_FAILED;
    }
    return pb::REPLICA_STATUS_UNDEFINED;
}

ReplicaStatus FromProtoReplicaStatus(pb::ReplicaStatus status) {
    switch (status) {
        case pb::REPLICA_STATUS_UNDEFINED:
            return ReplicaStatus::UNDEFINED;
        case pb::REPLICA_STATUS_INITIALIZED:
            return ReplicaStatus::INITIALIZED;
        case pb::REPLICA_STATUS_PROCESSING:
            return ReplicaStatus::PROCESSING;
        case pb::REPLICA_STATUS_COMPLETE:
            return ReplicaStatus::COMPLETE;
        case pb::REPLICA_STATUS_REMOVED:
            return ReplicaStatus::REMOVED;
        case pb::REPLICA_STATUS_FAILED:
            return ReplicaStatus::FAILED;
        default:
            return ReplicaStatus::UNDEFINED;
    }
}

void FillBufferProto(const PersistedBufferLocation& src,
                     pb::Replica::Buffer* dst) {
    dst->set_size(src.size);
    dst->set_address(src.address);
    dst->set_protocol(src.protocol);
    dst->set_endpoint(src.endpoint);
}

void ReadBufferProto(const pb::Replica::Buffer& src,
                     PersistedBufferLocation& dst) {
    dst.size = src.size();
    dst.address = src.address();
    dst.protocol = src.protocol();
    dst.endpoint = src.endpoint();
}

class ProtobufMetadataCodec final : public MetadataCodec {
   public:
    explicit ProtobufMetadataCodec(EnvelopeEncodeOptions envelope_options)
        : envelope_options_(envelope_options) {}

    tl::expected<std::string, ErrorCode> EncodeSchemaMeta(
        const SchemaMeta& meta) const override {
        pb::SchemaMetaRecord proto;
        proto.set_schema_version(meta.schema_version);
        proto.set_min_reader_version(meta.min_reader_version);
        proto.set_write_format_version(meta.write_format_version);
        proto.set_updated_epoch(meta.updated_epoch);
        proto.set_updated_at_ms(meta.updated_at_ms);
        for (const auto& [k, v] : meta.feature_flags) {
            (*proto.mutable_feature_flags())[k] = v;
        }

        std::string payload;
        if (!proto.SerializeToString(&payload)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }
        return RecordEnvelopeCodec::Encode(RecordType::kSchema, payload,
                                           envelope_options_);
    }

    tl::expected<SchemaMeta, ErrorCode> DecodeSchemaMeta(
        std::string_view raw) const override {
        auto env = RecordEnvelopeCodec::Decode(raw, RecordType::kSchema);
        if (!env) {
            return tl::make_unexpected(env.error());
        }
        pb::SchemaMetaRecord proto;
        if (!proto.ParseFromArray(env->payload.data(),
                                  static_cast<int>(env->payload.size()))) {
            return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
        }
        SchemaMeta out;
        out.schema_version = proto.schema_version();
        out.min_reader_version = proto.min_reader_version();
        out.write_format_version = proto.write_format_version();
        out.updated_epoch = proto.updated_epoch();
        out.updated_at_ms = proto.updated_at_ms();
        for (const auto& [k, v] : proto.feature_flags()) {
            out.feature_flags.emplace(k, v);
        }
        return out;
    }

    tl::expected<std::string, ErrorCode> EncodeObject(
        const PersistedObject& obj) const override {
        pb::ObjectRecord proto;
        ToProtoUuid(obj.owner_client, proto.mutable_owner_client());
        proto.set_size(obj.size);
        proto.set_write_epoch(obj.write_epoch);
        proto.set_created_at_ms(obj.created_at_ms);

        if (!ImportUnknownFields(obj.unknown_fields, proto)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }

        auto* meta = proto.mutable_meta();
        meta->set_data_type(ToProtoDataType(obj.meta.data_type));
        meta->set_kv_cache_kind(ToProtoKvCacheKind(obj.meta.kv_cache_kind));
        meta->set_hard_pinned(obj.meta.hard_pinned);
        if (obj.meta.checksum.has_value()) {
            meta->set_checksum(*obj.meta.checksum);
        }
        if (!obj.meta.group_id.empty()) {
            meta->set_group_id(obj.meta.group_id);
        }
        if (!obj.meta.session_id.empty()) {
            meta->set_session_id(obj.meta.session_id);
        }
        if (!obj.meta.residency_affinity_id.empty()) {
            meta->set_residency_affinity_id(obj.meta.residency_affinity_id);
        }
        for (const auto& [k, v] : obj.meta.extensions) {
            (*meta->mutable_extensions())[k] = v;
        }
        if (!ImportUnknownFields(obj.meta.unknown_fields, *meta)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }

        for (const auto& rep : obj.replicas) {
            auto* rep_pb = proto.add_replicas();
            rep_pb->set_id(rep.id);
            rep_pb->set_status(ToProtoReplicaStatus(rep.status));
            if (const auto* mem =
                    std::get_if<PersistedMemoryLocation>(&rep.location)) {
                FillBufferProto(*mem, rep_pb->mutable_memory());
            } else if (const auto* nof =
                           std::get_if<PersistedNofLocation>(&rep.location)) {
                FillBufferProto(*nof, rep_pb->mutable_nof());
            } else if (const auto* disk =
                           std::get_if<PersistedDiskLocation>(&rep.location)) {
                auto* d = rep_pb->mutable_disk();
                d->set_path(disk->path);
                d->set_size(disk->size);
            } else if (const auto* ldisk =
                           std::get_if<PersistedLocalDiskLocation>(
                               &rep.location)) {
                auto* ld = rep_pb->mutable_local_disk();
                ToProtoUuid(ldisk->client_id, ld->mutable_client_id());
                ld->set_size(ldisk->size);
                ld->set_endpoint(ldisk->endpoint);
            } else if (const auto* dfs =
                           std::get_if<PersistedDfsLocation>(&rep.location)) {
                auto* d = rep_pb->mutable_dfs();
                d->set_path(dfs->path);
                d->set_offset(dfs->offset);
                d->set_size(dfs->size);
                d->set_aligned_size(dfs->aligned_size);
                d->set_shard_idx(dfs->shard_idx);
            } else if (const auto* skv = std::get_if<PersistedSharedKvLocation>(
                           &rep.location)) {
                auto* s = rep_pb->mutable_shared_kv();
                s->set_size(skv->size);
                s->set_allocation_id(skv->allocation_id);
            }
            if (!ImportUnknownFields(rep.unknown_fields, *rep_pb)) {
                return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
            }
        }

        std::string payload;
        if (!proto.SerializeToString(&payload)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }
        return RecordEnvelopeCodec::Encode(RecordType::kObject, payload,
                                           envelope_options_);
    }

    tl::expected<PersistedObject, ErrorCode> DecodeObject(
        std::string_view raw) const override {
        auto env = RecordEnvelopeCodec::Decode(raw, RecordType::kObject);
        if (!env) {
            return tl::make_unexpected(env.error());
        }
        pb::ObjectRecord proto;
        if (!proto.ParseFromArray(env->payload.data(),
                                  static_cast<int>(env->payload.size()))) {
            return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
        }

        PersistedObject out;
        if (proto.has_owner_client()) {
            out.owner_client = FromProtoUuid(proto.owner_client());
        }
        out.size = proto.size();
        out.write_epoch = proto.write_epoch();
        out.created_at_ms = proto.created_at_ms();
        if (!ExportUnknownFields(proto, out.unknown_fields)) {
            return tl::make_unexpected(ErrorCode::DESERIALIZE_FAIL);
        }

        if (proto.has_meta()) {
            const auto& m = proto.meta();
            out.meta.data_type = FromProtoDataType(m.data_type());
            out.meta.kv_cache_kind = FromProtoKvCacheKind(m.kv_cache_kind());
            out.meta.hard_pinned = m.hard_pinned();
            if (m.has_checksum()) {
                out.meta.checksum = m.checksum();
            }
            out.meta.group_id = m.group_id();
            out.meta.session_id = m.session_id();
            out.meta.residency_affinity_id = m.residency_affinity_id();
            for (const auto& [k, v] : m.extensions()) {
                out.meta.extensions.emplace(k, v);
            }
            if (!ExportUnknownFields(m, out.meta.unknown_fields)) {
                return tl::make_unexpected(ErrorCode::DESERIALIZE_FAIL);
            }
        }

        out.replicas.reserve(static_cast<size_t>(proto.replicas_size()));
        for (const auto& rep_pb : proto.replicas()) {
            PersistedReplica rep;
            rep.id = rep_pb.id();
            rep.status = FromProtoReplicaStatus(rep_pb.status());
            switch (rep_pb.location_case()) {
                case pb::Replica::kMemory: {
                    PersistedMemoryLocation loc;
                    ReadBufferProto(rep_pb.memory(), loc);
                    rep.location = std::move(loc);
                    break;
                }
                case pb::Replica::kNof: {
                    PersistedNofLocation loc;
                    ReadBufferProto(rep_pb.nof(), loc);
                    rep.location = std::move(loc);
                    break;
                }
                case pb::Replica::kDisk: {
                    rep.location = PersistedDiskLocation{
                        .path = rep_pb.disk().path(),
                        .size = rep_pb.disk().size(),
                    };
                    break;
                }
                case pb::Replica::kLocalDisk: {
                    rep.location = PersistedLocalDiskLocation{
                        .client_id =
                            rep_pb.local_disk().has_client_id()
                                ? FromProtoUuid(rep_pb.local_disk().client_id())
                                : UUID{0, 0},
                        .size = rep_pb.local_disk().size(),
                        .endpoint = rep_pb.local_disk().endpoint(),
                    };
                    break;
                }
                case pb::Replica::kDfs: {
                    rep.location = PersistedDfsLocation{
                        .path = rep_pb.dfs().path(),
                        .offset = rep_pb.dfs().offset(),
                        .size = rep_pb.dfs().size(),
                        .aligned_size = rep_pb.dfs().aligned_size(),
                        .shard_idx = rep_pb.dfs().shard_idx(),
                    };
                    break;
                }
                case pb::Replica::kSharedKv: {
                    rep.location = PersistedSharedKvLocation{
                        .size = rep_pb.shared_kv().size(),
                        .allocation_id = rep_pb.shared_kv().allocation_id(),
                    };
                    break;
                }
                case pb::Replica::LOCATION_NOT_SET:
                default:
                    rep.location = std::monostate{};
                    break;
            }
            if (!ExportUnknownFields(rep_pb, rep.unknown_fields)) {
                return tl::make_unexpected(ErrorCode::DESERIALIZE_FAIL);
            }
            out.replicas.push_back(std::move(rep));
        }
        return out;
    }

    tl::expected<std::string, ErrorCode> EncodeSegmentAlloc(
        const PersistedSegmentAlloc& alloc) const override {
        pb::SegmentAllocRecord proto;
        proto.set_size(alloc.size);
        proto.set_replica_id(alloc.replica_id);
        proto.set_tenant_id(alloc.tenant_id);
        proto.set_key(alloc.key);
        proto.set_hard_pinned(alloc.hard_pinned);
        proto.set_multi_replica(alloc.multi_replica);
        if (!ImportUnknownFields(alloc.unknown_fields, proto)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }

        std::string payload;
        if (!proto.SerializeToString(&payload)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }
        return RecordEnvelopeCodec::Encode(RecordType::kSegmentAlloc, payload,
                                           envelope_options_);
    }

    tl::expected<PersistedSegmentAlloc, ErrorCode> DecodeSegmentAlloc(
        uint64_t offset, std::string_view raw) const override {
        auto env = RecordEnvelopeCodec::Decode(raw, RecordType::kSegmentAlloc);
        if (!env) {
            return tl::make_unexpected(env.error());
        }
        pb::SegmentAllocRecord proto;
        if (!proto.ParseFromArray(env->payload.data(),
                                  static_cast<int>(env->payload.size()))) {
            return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
        }

        PersistedSegmentAlloc out;
        out.offset = offset;
        out.size = proto.size();
        out.replica_id = proto.replica_id();
        out.tenant_id = proto.tenant_id();
        out.key = proto.key();
        out.hard_pinned = proto.hard_pinned();
        out.multi_replica = proto.multi_replica();
        if (!ExportUnknownFields(proto, out.unknown_fields)) {
            return tl::make_unexpected(ErrorCode::DESERIALIZE_FAIL);
        }
        return out;
    }

    tl::expected<std::string, ErrorCode> EncodeSegment(
        const PersistedSegment& seg) const override {
        pb::SegmentRecord proto;
        ToProtoUuid(seg.segment_id, proto.mutable_segment_id());
        proto.set_name(seg.name);
        proto.set_base(seg.base);
        proto.set_size(seg.size);
        proto.set_te_endpoint(seg.te_endpoint);
        proto.set_protocol(seg.protocol);
        proto.set_host_id(seg.host_id);
        ToProtoUuid(seg.owner_client, proto.mutable_owner_client());
        proto.set_mounted_epoch(seg.mounted_epoch);
        proto.set_mounted_at_ms(seg.mounted_at_ms);
        if (!ImportUnknownFields(seg.unknown_fields, proto)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }

        std::string payload;
        if (!proto.SerializeToString(&payload)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }
        return RecordEnvelopeCodec::Encode(RecordType::kSegment, payload,
                                           envelope_options_);
    }

    tl::expected<PersistedSegment, ErrorCode> DecodeSegment(
        std::string_view raw) const override {
        auto env = RecordEnvelopeCodec::Decode(raw, RecordType::kSegment);
        if (!env) {
            return tl::make_unexpected(env.error());
        }
        pb::SegmentRecord proto;
        if (!proto.ParseFromArray(env->payload.data(),
                                  static_cast<int>(env->payload.size()))) {
            return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
        }

        PersistedSegment out;
        if (proto.has_segment_id()) {
            out.segment_id = FromProtoUuid(proto.segment_id());
        }
        out.name = proto.name();
        out.base = proto.base();
        out.size = proto.size();
        out.te_endpoint = proto.te_endpoint();
        out.protocol = proto.protocol();
        out.host_id = proto.host_id();
        if (proto.has_owner_client()) {
            out.owner_client = FromProtoUuid(proto.owner_client());
        }
        out.mounted_epoch = proto.mounted_epoch();
        out.mounted_at_ms = proto.mounted_at_ms();
        if (!ExportUnknownFields(proto, out.unknown_fields)) {
            return tl::make_unexpected(ErrorCode::DESERIALIZE_FAIL);
        }
        return out;
    }

   private:
    const EnvelopeEncodeOptions envelope_options_;
};

}  // namespace

std::shared_ptr<MetadataCodec> CreateProtobufMetadataCodec(
    EnvelopeEncodeOptions envelope_options) {
    return std::make_shared<ProtobufMetadataCodec>(envelope_options);
}

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
