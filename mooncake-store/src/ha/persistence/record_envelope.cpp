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

uint32_t ReadLe32(const char* ptr) noexcept {
    const auto* b = reinterpret_cast<const uint8_t*>(ptr);
    return static_cast<uint32_t>(b[0]) | (static_cast<uint32_t>(b[1]) << 8) |
           (static_cast<uint32_t>(b[2]) << 16) |
           (static_cast<uint32_t>(b[3]) << 24);
}

}  // namespace

namespace detail {

void WriteEnvelopeHeader(char* dst, RecordType type,
                         EnvelopeEncodeOptions options) noexcept {
    const uint8_t flags = static_cast<uint8_t>(
        kEnvelopeCodecProtobuf3 | kEnvelopeCompressNone |
        (options.enable_checksum ? kEnvelopeFlagHasChecksum : 0));
    dst[0] = static_cast<char>(kEnvelopeMagic);
    dst[1] = static_cast<char>(kEnvelopeVersionV1);
    dst[2] = static_cast<char>(static_cast<uint8_t>(type));
    dst[3] = static_cast<char>(flags);
}

void FinalizeEnvelopeChecksum(std::string& frame) noexcept {
    const size_t payload_end = frame.size() - kEnvelopeChecksumSize;
    const uint32_t crc = Crc32cValue(frame.data(), payload_end);
    char* dst = frame.data() + payload_end;
    dst[0] = static_cast<char>(crc & 0xFFu);
    dst[1] = static_cast<char>((crc >> 8) & 0xFFu);
    dst[2] = static_cast<char>((crc >> 16) & 0xFFu);
    dst[3] = static_cast<char>((crc >> 24) & 0xFFu);
}

}  // namespace detail

std::string EncodeRecordEnvelope(RecordType type, std::string_view payload,
                                 EnvelopeEncodeOptions options) {
    const size_t trailer = options.enable_checksum ? kEnvelopeChecksumSize : 0;
    std::string out(kEnvelopeHeaderSize + payload.size() + trailer, '\0');
    detail::WriteEnvelopeHeader(out.data(), type, options);
    if (!payload.empty()) {
        std::memcpy(out.data() + kEnvelopeHeaderSize, payload.data(),
                    payload.size());
    }
    if (options.enable_checksum) {
        detail::FinalizeEnvelopeChecksum(out);
    }
    return out;
}

tl::expected<DecodedEnvelope, ErrorCode> DecodeRecordEnvelope(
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
    if (static_cast<uint8_t>(version >> 4) != kEnvelopeCompatVersion) {
        return tl::make_unexpected(ErrorCode::SCHEMA_INCOMPATIBLE);
    }

    size_t payload_end = raw.size();
    if ((flags & kEnvelopeFlagHasChecksum) != 0) {
        if (raw.size() < kEnvelopeHeaderSize + kEnvelopeChecksumSize) {
            return tl::make_unexpected(ErrorCode::CORRUPTED_DATA);
        }
        payload_end = raw.size() - kEnvelopeChecksumSize;
        if (Crc32cValue(raw.data(), payload_end) !=
            ReadLe32(raw.data() + payload_end)) {
            return tl::make_unexpected(ErrorCode::CHECKSUM_MISMATCH);
        }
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

    return DecodedEnvelope{
        .type = type,
        .version = version,
        .flags = flags,
        .payload =
            raw.substr(kEnvelopeHeaderSize, payload_end - kEnvelopeHeaderSize),
    };
}

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
