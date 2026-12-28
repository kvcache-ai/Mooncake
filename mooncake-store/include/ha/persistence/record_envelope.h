#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {
namespace ha {
namespace persistence {

// Fixed binary framing for all persisted metadata records:
//   Byte 0: Magic (0x4D = 'M')
//   Byte 1: EnvelopeVersion (hi4 = compat version, lo4 = writer minor version)
//   Byte 2: RecordType
//   Byte 3: Flags
//           bit 0..1: Codec (0 = Protobuf3)
//           bit 2..3: Compression (0 = None)
//           bit 4:    HAS_CHECKSUM (4-byte little-endian CRC32C trailer)
//           bit 5:    HAS_EXTENSION (reserved; must be 0 currently)
//           bit 6..7: reserved (must be 0)
//   Payload: Protobuf serialized bytes
//   Optional Trailer (when HAS_CHECKSUM=1): 4-byte LE CRC32C over header +
//   payload.
enum class RecordType : uint8_t {
    kSchema = 0x01,
    kObject = 0x02,
    kSegmentAlloc = 0x03,
    kSegment = 0x04,
};

inline constexpr uint8_t kEnvelopeMagic = 0x4D;
inline constexpr uint8_t kEnvelopeCompatVersion = 1;
inline constexpr uint8_t kEnvelopeMinorVersion = 1;
inline constexpr uint8_t kEnvelopeVersionV1 =
    static_cast<uint8_t>((kEnvelopeCompatVersion << 4) | kEnvelopeMinorVersion);
inline constexpr size_t kEnvelopeHeaderSize = 4;
inline constexpr size_t kEnvelopeChecksumSize = 4;

inline constexpr uint8_t kEnvelopeCodecMask = 0x03;
inline constexpr uint8_t kEnvelopeCodecProtobuf3 = 0x00;
inline constexpr uint8_t kEnvelopeCompressMask = 0x0C;
inline constexpr uint8_t kEnvelopeCompressNone = 0x00;
inline constexpr uint8_t kEnvelopeFlagHasChecksum = 0x10;
inline constexpr uint8_t kEnvelopeFlagHasExtension = 0x20;
inline constexpr uint8_t kEnvelopeFlagReservedMask = 0xC0;

struct EnvelopeEncodeOptions {
    // Disabled by default to save 4 bytes/record at 500M+ scale; readers
    // verify the trailer transparently whenever HAS_CHECKSUM is set.
    bool enable_checksum = false;
};

struct DecodedEnvelope {
    RecordType type = RecordType::kSchema;
    uint8_t version = 0;
    uint8_t flags = 0;
    // Slice referencing the input buffer; does not own memory.
    std::string_view payload;

    bool has_checksum() const noexcept {
        return (flags & kEnvelopeFlagHasChecksum) != 0;
    }
};

namespace detail {

void WriteEnvelopeHeader(char* dst, RecordType type,
                         EnvelopeEncodeOptions options) noexcept;
void FinalizeEnvelopeChecksum(std::string& frame) noexcept;

}  // namespace detail

template <typename Writer>
tl::expected<std::string, ErrorCode> EncodeRecordEnvelopeWith(
    RecordType type, size_t payload_size, Writer&& writer,
    EnvelopeEncodeOptions options = {}) {
    const size_t trailer = options.enable_checksum ? kEnvelopeChecksumSize : 0;
    std::string out(kEnvelopeHeaderSize + payload_size + trailer, '\0');
    detail::WriteEnvelopeHeader(out.data(), type, options);
    if (!std::forward<Writer>(writer)(out.data() + kEnvelopeHeaderSize)) {
        return tl::make_unexpected(ErrorCode::SERIALIZE_FAIL);
    }
    if (options.enable_checksum) {
        detail::FinalizeEnvelopeChecksum(out);
    }
    return out;
}

std::string EncodeRecordEnvelope(RecordType type, std::string_view payload,
                                 EnvelopeEncodeOptions options = {});

tl::expected<DecodedEnvelope, ErrorCode> DecodeRecordEnvelope(
    std::string_view raw,
    std::optional<RecordType> expected_type = std::nullopt);

}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
