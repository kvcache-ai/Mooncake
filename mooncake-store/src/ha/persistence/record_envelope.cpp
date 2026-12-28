#include "ha/persistence/record_envelope.h"

#include <cstring>

#include "crc32c.h"

namespace mooncake {
namespace ha {
namespace persistence {

namespace {

bool IsKnownRecordType(uint8_t raw_type) noexcept {
    switch (static_cast<RecordType>(raw_type)) {
        case RecordType::kSchema:
        case RecordType::kObject:
        case RecordType::kSegmentAlloc:
        case RecordType::kSegment:
            return true;
    }
    return false;
}

void AppendLe32(std::string& out, uint32_t value) {
    out.push_back(static_cast<char>(value & 0xFFu));
    out.push_back(static_cast<char>((value >> 8) & 0xFFu));
    out.push_back(static_cast<char>((value >> 16) & 0xFFu));
    out.push_back(static_cast<char>((value >> 24) & 0xFFu));
}

uint32_t ReadLe32(const char* ptr) noexcept {
    const auto* b = reinterpret_cast<const uint8_t*>(ptr);
    return static_cast<uint32_t>(b[0]) | (static_cast<uint32_t>(b[1]) << 8) |
           (static_cast<uint32_t>(b[2]) << 16) |
           (static_cast<uint32_t>(b[3]) << 24);
}

}  // namespace

std::string RecordEnvelopeCodec::Encode(RecordType type,
                                        std::string_view payload,
                                        EnvelopeEncodeOptions options) {
    std::string out;
    EncodeTo(type, payload, out, options);
    return out;
}

void RecordEnvelopeCodec::EncodeTo(RecordType type, std::string_view payload,
                                   std::string& out,
                                   EnvelopeEncodeOptions options) {
    const size_t total_size =
        kEnvelopeHeaderSize + payload.size() +
        (options.enable_checksum ? kEnvelopeChecksumSize : 0);
    out.clear();
    out.reserve(total_size);

    const uint8_t flags = static_cast<uint8_t>(
        kEnvelopeCodecProtobuf3 | kEnvelopeCompressNone |
        (options.enable_checksum ? kEnvelopeFlagHasChecksum : 0));

    out.push_back(static_cast<char>(kEnvelopeMagic));
    out.push_back(static_cast<char>(kEnvelopeVersionV1));
    out.push_back(static_cast<char>(static_cast<uint8_t>(type)));
    out.push_back(static_cast<char>(flags));
    out.append(payload.data(), payload.size());

    if (options.enable_checksum) {
        const uint32_t crc = Crc32cValue(out.data(), out.size());
        AppendLe32(out, crc);
    }
}

tl::expected<DecodedEnvelope, ErrorCode> RecordEnvelopeCodec::Decode(
    std::string_view raw, std::optional<RecordType> expected_type) {
    if (raw.size() < kEnvelopeHeaderSize) {
        return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
    }

    const uint8_t magic = static_cast<uint8_t>(raw[0]);
    const uint8_t version = static_cast<uint8_t>(raw[1]);
    const uint8_t raw_type = static_cast<uint8_t>(raw[2]);
    const uint8_t flags = static_cast<uint8_t>(raw[3]);

    if (magic != kEnvelopeMagic) {
        return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
    }

    const uint8_t compat_version = static_cast<uint8_t>(version >> 4);
    if (compat_version != kEnvelopeCompatVersion) {
        return tl::make_unexpected(ErrorCode::SCHEMA_INCOMPATIBLE);
    }

    if (!IsKnownRecordType(raw_type)) {
        return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
    }
    const auto type = static_cast<RecordType>(raw_type);
    if (expected_type.has_value() && type != *expected_type) {
        return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
    }

    if ((flags & kEnvelopeCodecMask) != kEnvelopeCodecProtobuf3 ||
        (flags & kEnvelopeCompressMask) != kEnvelopeCompressNone ||
        (flags & kEnvelopeFlagHasExtension) != 0 ||
        (flags & kEnvelopeFlagReservedMask) != 0) {
        return tl::make_unexpected(ErrorCode::SCHEMA_INCOMPATIBLE);
    }

    const bool has_checksum = (flags & kEnvelopeFlagHasChecksum) != 0;
    size_t payload_end = raw.size();
    if (has_checksum) {
        if (raw.size() < kEnvelopeHeaderSize + kEnvelopeChecksumSize) {
            return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
        }
        payload_end = raw.size() - kEnvelopeChecksumSize;
        const uint32_t expected_crc = ReadLe32(raw.data() + payload_end);
        const uint32_t actual_crc = Crc32cValue(raw.data(), payload_end);
        if (actual_crc != expected_crc) {
            return tl::make_unexpected(ErrorCode::CHECKSUM_MISMATCH);
        }
    }

    DecodedEnvelope decoded;
    decoded.type = type;
    decoded.version = version;
    decoded.flags = flags;
    decoded.payload =
        raw.substr(kEnvelopeHeaderSize, payload_end - kEnvelopeHeaderSize);
    return decoded;
}

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
