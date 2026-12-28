#include "ha/persistence/metadata_codec.h"

#include <limits>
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

// Lock 1:1 numeric parity with proto3 enums so unknown future enum values
// survive rolling-rollback read-modify-write intact.
static_assert(int(ObjectDataType::UNKNOWN) == pb::DATA_TYPE_UNKNOWN);
static_assert(int(ObjectDataType::KVCACHE) == pb::DATA_TYPE_KVCACHE);
static_assert(int(ObjectDataType::TENSOR) == pb::DATA_TYPE_TENSOR);
static_assert(int(ObjectDataType::WEIGHT) == pb::DATA_TYPE_WEIGHT);
static_assert(int(ObjectDataType::SAMPLE) == pb::DATA_TYPE_SAMPLE);
static_assert(int(ObjectDataType::ACTIVATION) == pb::DATA_TYPE_ACTIVATION);
static_assert(int(ObjectDataType::GRADIENT) == pb::DATA_TYPE_GRADIENT);
static_assert(int(ObjectDataType::OPTIMIZER_STATE) ==
              pb::DATA_TYPE_OPTIMIZER_STATE);
static_assert(int(ObjectDataType::METADATA) == pb::DATA_TYPE_METADATA);
static_assert(int(ObjectDataType::GENERAL) == pb::DATA_TYPE_GENERAL);

static_assert(int(KVCacheKind::UNSPECIFIED) == pb::KV_CACHE_KIND_UNSPECIFIED);
static_assert(int(KVCacheKind::FULL) == pb::KV_CACHE_KIND_FULL);
static_assert(int(KVCacheKind::SWA) == pb::KV_CACHE_KIND_SWA);
static_assert(int(KVCacheKind::DSA) == pb::KV_CACHE_KIND_DSA);
static_assert(int(KVCacheKind::INDEXER) == pb::KV_CACHE_KIND_INDEXER);
static_assert(int(KVCacheKind::MLA) == pb::KV_CACHE_KIND_MLA);
static_assert(int(KVCacheKind::MAMBA) == pb::KV_CACHE_KIND_MAMBA);
static_assert(int(KVCacheKind::LINEAR) == pb::KV_CACHE_KIND_LINEAR);

static_assert(int(ReplicaStatus::UNDEFINED) == pb::REPLICA_STATUS_UNDEFINED);
static_assert(int(ReplicaStatus::INITIALIZED) ==
              pb::REPLICA_STATUS_INITIALIZED);
static_assert(int(ReplicaStatus::PROCESSING) == pb::REPLICA_STATUS_PROCESSING);
static_assert(int(ReplicaStatus::COMPLETE) == pb::REPLICA_STATUS_COMPLETE);
static_assert(int(ReplicaStatus::REMOVED) == pb::REPLICA_STATUS_REMOVED);
static_assert(int(ReplicaStatus::FAILED) == pb::REPLICA_STATUS_FAILED);

// Preserves Protobuf UnknownFieldSet as wire bytes using only public 3.15+
// APIs. Consumes `msg`'s unknown fields via Swap to avoid copying on decode.
template <typename ProtoMsg>
bool ExportUnknownFields(ProtoMsg& msg, std::string& out) {
    auto* ufs = msg.GetReflection()->MutableUnknownFields(&msg);
    if (ufs->empty()) {
        out.clear();
        return true;
    }
    ProtoMsg unknown_only;
    unknown_only.GetReflection()
        ->MutableUnknownFields(&unknown_only)
        ->Swap(ufs);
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
    auto* ufs = parsed.GetReflection()->MutableUnknownFields(&parsed);
    if (!ufs->empty()) {
        msg.GetReflection()->MutableUnknownFields(&msg)->Swap(ufs);
    }
    return true;
}

template <typename ProtoMsg>
ErrorCode DecodeProtoEnvelope(std::string_view raw, RecordType expected_type,
                              ProtoMsg& proto) {
    auto env = DecodeRecordEnvelope(raw, expected_type);
    if (!env) {
        return env.error();
    }
    if (!proto.ParseFromArray(env->payload.data(),
                              static_cast<int>(env->payload.size()))) {
        return ErrorCode::CORRUPTED_DATA;
    }
    return ErrorCode::OK;
}

void ToProtoUuid(const UUID& uuid, pb::Uuid* out) {
    out->set_first(uuid.first);
    out->set_second(uuid.second);
}

UUID FromProtoUuid(const pb::Uuid& in) { return UUID{in.first(), in.second()}; }

ObjectDataType FromProtoDataType(pb::DataType type) {
    const int raw = static_cast<int>(type);
    return (raw >= 0 && raw <= std::numeric_limits<uint8_t>::max())
               ? static_cast<ObjectDataType>(static_cast<uint8_t>(raw))
               : ObjectDataType::UNKNOWN;
}

KVCacheKind FromProtoKvCacheKind(pb::KvCacheKind kind) {
    const int raw = static_cast<int>(kind);
    return (raw >= 0 && raw <= std::numeric_limits<uint8_t>::max())
               ? static_cast<KVCacheKind>(static_cast<uint8_t>(raw))
               : KVCacheKind::UNSPECIFIED;
}

template <typename BufferLoc>
void FillBufferProto(const BufferLoc& src, pb::Replica::Buffer* dst) {
    dst->set_size(src.size);
    dst->set_address(src.address);
    dst->set_protocol(src.protocol);
    dst->set_endpoint(src.endpoint);
}

template <typename BufferLoc>
void ReadBufferProto(const pb::Replica::Buffer& src, BufferLoc& dst) {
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
        return EncodeProtoEnvelope(RecordType::kSchema, proto);
    }

    tl::expected<SchemaMeta, ErrorCode> DecodeSchemaMeta(
        std::string_view raw) const override {
        pb::SchemaMetaRecord proto;
        if (ErrorCode err =
                DecodeProtoEnvelope(raw, RecordType::kSchema, proto);
            err != ErrorCode::OK) {
            return tl::make_unexpected(err);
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
        if (obj.owner_client != UUID{0, 0}) {
            ToProtoUuid(obj.owner_client, proto.mutable_owner_client());
        }
        proto.set_size(obj.size);
        proto.set_write_epoch(obj.write_epoch);
        proto.set_created_at_ms(obj.created_at_ms);
        if (!ImportUnknownFields(obj.unknown_fields, proto)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }

        if (obj.meta != PersistedObjectMeta{}) {
            auto* meta = proto.mutable_meta();
            meta->set_data_type(static_cast<pb::DataType>(
                static_cast<uint8_t>(obj.meta.data_type)));
            meta->set_kv_cache_kind(static_cast<pb::KvCacheKind>(
                static_cast<uint8_t>(obj.meta.kv_cache_kind)));
            meta->set_hard_pinned(obj.meta.hard_pinned);
            if (obj.meta.checksum.has_value()) {
                meta->set_checksum(*obj.meta.checksum);
            }
            meta->set_group_id(obj.meta.group_id);
            meta->set_session_id(obj.meta.session_id);
            meta->set_residency_affinity_id(obj.meta.residency_affinity_id);
            for (const auto& [k, v] : obj.meta.extensions) {
                (*meta->mutable_extensions())[k] = v;
            }
            if (!ImportUnknownFields(obj.meta.unknown_fields, *meta)) {
                return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
            }
        }

        for (const auto& rep : obj.replicas) {
            auto* rep_pb = proto.add_replicas();
            rep_pb->set_id(rep.id);
            rep_pb->set_status(
                static_cast<pb::ReplicaStatus>(static_cast<int>(rep.status)));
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
                if (ldisk->client_id != UUID{0, 0}) {
                    ToProtoUuid(ldisk->client_id, ld->mutable_client_id());
                }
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
        return EncodeProtoEnvelope(RecordType::kObject, proto);
    }

    tl::expected<PersistedObject, ErrorCode> DecodeObject(
        std::string_view raw) const override {
        pb::ObjectRecord proto;
        if (ErrorCode err =
                DecodeProtoEnvelope(raw, RecordType::kObject, proto);
            err != ErrorCode::OK) {
            return tl::make_unexpected(err);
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
            auto* m = proto.mutable_meta();
            out.meta.data_type = FromProtoDataType(m->data_type());
            out.meta.kv_cache_kind = FromProtoKvCacheKind(m->kv_cache_kind());
            out.meta.hard_pinned = m->hard_pinned();
            if (m->has_checksum()) {
                out.meta.checksum = m->checksum();
            }
            out.meta.group_id = m->group_id();
            out.meta.session_id = m->session_id();
            out.meta.residency_affinity_id = m->residency_affinity_id();
            for (const auto& [k, v] : m->extensions()) {
                out.meta.extensions.emplace(k, v);
            }
            if (!ExportUnknownFields(*m, out.meta.unknown_fields)) {
                return tl::make_unexpected(ErrorCode::DESERIALIZE_FAIL);
            }
        }

        out.replicas.reserve(static_cast<size_t>(proto.replicas_size()));
        for (auto& rep_pb : *proto.mutable_replicas()) {
            PersistedReplica rep;
            rep.id = rep_pb.id();
            rep.status =
                static_cast<ReplicaStatus>(static_cast<int>(rep_pb.status()));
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
                case pb::Replica::kDisk:
                    rep.location = PersistedDiskLocation{
                        .path = rep_pb.disk().path(),
                        .size = rep_pb.disk().size(),
                    };
                    break;
                case pb::Replica::kLocalDisk:
                    rep.location = PersistedLocalDiskLocation{
                        .client_id =
                            rep_pb.local_disk().has_client_id()
                                ? FromProtoUuid(rep_pb.local_disk().client_id())
                                : UUID{0, 0},
                        .size = rep_pb.local_disk().size(),
                        .endpoint = rep_pb.local_disk().endpoint(),
                    };
                    break;
                case pb::Replica::kDfs:
                    rep.location = PersistedDfsLocation{
                        .path = rep_pb.dfs().path(),
                        .offset = rep_pb.dfs().offset(),
                        .size = rep_pb.dfs().size(),
                        .aligned_size = rep_pb.dfs().aligned_size(),
                        .shard_idx = rep_pb.dfs().shard_idx(),
                    };
                    break;
                case pb::Replica::kSharedKv:
                    rep.location = PersistedSharedKvLocation{
                        .size = rep_pb.shared_kv().size(),
                        .allocation_id = rep_pb.shared_kv().allocation_id(),
                    };
                    break;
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
        return EncodeProtoEnvelope(RecordType::kSegmentAlloc, proto);
    }

    tl::expected<PersistedSegmentAlloc, ErrorCode> DecodeSegmentAlloc(
        uint64_t offset, std::string_view raw) const override {
        pb::SegmentAllocRecord proto;
        if (ErrorCode err =
                DecodeProtoEnvelope(raw, RecordType::kSegmentAlloc, proto);
            err != ErrorCode::OK) {
            return tl::make_unexpected(err);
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
        if (seg.segment_id != UUID{0, 0}) {
            ToProtoUuid(seg.segment_id, proto.mutable_segment_id());
        }
        proto.set_name(seg.name);
        proto.set_base(seg.base);
        proto.set_size(seg.size);
        proto.set_te_endpoint(seg.te_endpoint);
        proto.set_protocol(seg.protocol);
        proto.set_host_id(seg.host_id);
        if (seg.owner_client != UUID{0, 0}) {
            ToProtoUuid(seg.owner_client, proto.mutable_owner_client());
        }
        proto.set_mounted_epoch(seg.mounted_epoch);
        proto.set_mounted_at_ms(seg.mounted_at_ms);
        if (!ImportUnknownFields(seg.unknown_fields, proto)) {
            return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
        }
        return EncodeProtoEnvelope(RecordType::kSegment, proto);
    }

    tl::expected<PersistedSegment, ErrorCode> DecodeSegment(
        std::string_view raw) const override {
        pb::SegmentRecord proto;
        if (ErrorCode err =
                DecodeProtoEnvelope(raw, RecordType::kSegment, proto);
            err != ErrorCode::OK) {
            return tl::make_unexpected(err);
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
    template <typename ProtoMsg>
    tl::expected<std::string, ErrorCode> EncodeProtoEnvelope(
        RecordType type, const ProtoMsg& proto) const {
        const size_t byte_size = proto.ByteSizeLong();
        return EncodeRecordEnvelopeWith(
            type, byte_size,
            [&proto, byte_size](char* dst) noexcept {
                auto* begin = reinterpret_cast<uint8_t*>(dst);
                return proto.SerializeWithCachedSizesToArray(begin) ==
                       begin + byte_size;
            },
            envelope_options_);
    }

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
