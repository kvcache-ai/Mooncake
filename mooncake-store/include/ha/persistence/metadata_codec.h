#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include <ylt/util/tl/expected.hpp>

#include "ha/persistence/persistence_types.h"
#include "ha/persistence/record_envelope.h"
#include "types.h"

namespace mooncake {
namespace ha {
namespace persistence {

// Stateless serialization boundary between persistence DTOs and framed wire
// blobs. Injected into MetadataPersistenceStore so the storage layer stays
// decoupled from any specific wire format (Protobuf or custom codecs).
class MetadataCodec {
   public:
    virtual ~MetadataCodec() = default;

    virtual tl::expected<std::string, ErrorCode> EncodeSchemaMeta(
        const SchemaMeta& meta) const = 0;
    virtual tl::expected<SchemaMeta, ErrorCode> DecodeSchemaMeta(
        std::string_view raw) const = 0;

    virtual tl::expected<std::string, ErrorCode> EncodeObject(
        const PersistedObject& obj) const = 0;
    virtual tl::expected<PersistedObject, ErrorCode> DecodeObject(
        std::string_view raw) const = 0;

    virtual tl::expected<std::string, ErrorCode> EncodeSegmentAlloc(
        const PersistedSegmentAlloc& alloc) const = 0;
    virtual tl::expected<PersistedSegmentAlloc, ErrorCode> DecodeSegmentAlloc(
        uint64_t offset, std::string_view raw) const = 0;

    virtual tl::expected<std::string, ErrorCode> EncodeSegment(
        const PersistedSegment& seg) const = 0;
    virtual tl::expected<PersistedSegment, ErrorCode> DecodeSegment(
        std::string_view raw) const = 0;
};

// Creates the built-in Protobuf + RecordEnvelope codec. Generated *.pb.h
// headers remain private to the implementation translation unit.
std::shared_ptr<MetadataCodec> CreateProtobufMetadataCodec(
    EnvelopeEncodeOptions envelope_options = {});

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
