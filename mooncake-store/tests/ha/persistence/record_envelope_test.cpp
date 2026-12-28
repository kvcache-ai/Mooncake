#include "ha/persistence/record_envelope.h"

#include <gtest/gtest.h>

#include <string>

namespace mooncake {
namespace ha {
namespace persistence {
namespace {

TEST(RecordEnvelopeTest, DefaultAndChecksumRoundTrip) {
    const std::string payload = "hello-persistence-payload";

    // Default encoding omits CRC32C and decodes as a zero-copy slice.
    const std::string plain =
        EncodeRecordEnvelope(RecordType::kObject, payload);
    EXPECT_EQ(plain.size(), kEnvelopeHeaderSize + payload.size());
    auto plain_dec = DecodeRecordEnvelope(plain, RecordType::kObject);
    ASSERT_TRUE(plain_dec.has_value());
    EXPECT_FALSE(plain_dec->has_checksum());
    EXPECT_EQ(plain_dec->payload, payload);
    EXPECT_EQ(plain_dec->payload.data(), plain.data() + kEnvelopeHeaderSize);

    // Optional CRC32C detects corruption across header bytes 1..3, payload,
    // and trailer.
    const std::string checked = EncodeRecordEnvelope(
        RecordType::kSegmentAlloc, payload, {.enable_checksum = true});
    EXPECT_EQ(checked.size(),
              kEnvelopeHeaderSize + payload.size() + kEnvelopeChecksumSize);
    auto checked_dec = DecodeRecordEnvelope(checked, RecordType::kSegmentAlloc);
    ASSERT_TRUE(checked_dec.has_value());
    EXPECT_TRUE(checked_dec->has_checksum());
    EXPECT_EQ(checked_dec->payload, payload);

    for (size_t idx : {size_t{1}, size_t{2}, size_t{3}, kEnvelopeHeaderSize,
                       checked.size() - 1}) {
        std::string corrupted = checked;
        corrupted[idx] ^= 0x01;
        auto res = DecodeRecordEnvelope(corrupted);
        ASSERT_FALSE(res.has_value());
        EXPECT_EQ(res.error(), ErrorCode::CHECKSUM_MISMATCH);
    }

    // Empty payloads work with both checksum settings.
    for (bool crc : {false, true}) {
        const std::string empty = EncodeRecordEnvelope(
            RecordType::kSchema, "", {.enable_checksum = crc});
        auto dec = DecodeRecordEnvelope(empty, RecordType::kSchema);
        ASSERT_TRUE(dec.has_value());
        EXPECT_TRUE(dec->payload.empty());
        EXPECT_EQ(dec->has_checksum(), crc);
    }
}

TEST(RecordEnvelopeTest, RejectsInvalidHeaderFlagsAndTypeMismatch) {
    EXPECT_EQ(DecodeRecordEnvelope("M\x11").error(), ErrorCode::CORRUPTED_DATA);

    std::string raw = EncodeRecordEnvelope(RecordType::kObject, "abc");
    auto mutate = [&](size_t idx, uint8_t value) {
        std::string copy = raw;
        copy[idx] = static_cast<char>(value);
        return copy;
    };

    // Bad magic, unknown type, expected type mismatch.
    EXPECT_EQ(DecodeRecordEnvelope(mutate(0, 'X')).error(),
              ErrorCode::CORRUPTED_DATA);
    EXPECT_EQ(DecodeRecordEnvelope(mutate(2, 0x7F)).error(),
              ErrorCode::CORRUPTED_DATA);
    EXPECT_EQ(DecodeRecordEnvelope(raw, RecordType::kSegment).error(),
              ErrorCode::CORRUPTED_DATA);

    // Major compat mismatch fails fast; newer minor writer stays readable.
    EXPECT_EQ(DecodeRecordEnvelope(mutate(1, 0x21)).error(),
              ErrorCode::SCHEMA_INCOMPATIBLE);
    auto newer_minor = DecodeRecordEnvelope(mutate(1, 0x12));
    ASSERT_TRUE(newer_minor.has_value());
    EXPECT_EQ(newer_minor->payload, "abc");

    // Unknown codec/compression/extension/reserved flag bits fail fast.
    for (uint8_t bad_flag :
         {uint8_t{0x01}, uint8_t{0x04}, kEnvelopeFlagHasExtension,
          uint8_t{0x40}, uint8_t{0x80}}) {
        EXPECT_EQ(DecodeRecordEnvelope(mutate(3, bad_flag)).error(),
                  ErrorCode::SCHEMA_INCOMPATIBLE);
    }

    // Checksum flag set without 4-byte trailer fails as corrupted.
    EXPECT_EQ(DecodeRecordEnvelope(mutate(3, kEnvelopeFlagHasChecksum)).error(),
              ErrorCode::CORRUPTED_DATA);
}

}  // namespace
}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
