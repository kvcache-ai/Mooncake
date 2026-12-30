#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

namespace mooncake::test {

namespace {

OpLogEntry MakeEntry(uint64_t seq, OpType type = OpType::PUT_END,
                     std::string key = "key", std::string payload = "value") {
    OpLogEntry entry;
    entry.sequence_id = seq;
    entry.timestamp_ms = 1234567890;
    entry.op_type = type;
    entry.tenant_id = "tenant";
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

OpLogBatchRecord MakeBatch(uint64_t batch_id, std::vector<OpLogEntry> entries) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.entries = std::move(entries);
    batch.first_seq = batch.entries.front().sequence_id;
    batch.last_seq = batch.entries.back().sequence_id;
    return batch;
}

Json::Value ParseJson(const std::string& value) {
    Json::Value root;
    Json::CharReaderBuilder builder;
    std::string errors;
    std::istringstream stream(value);
    EXPECT_TRUE(Json::parseFromStream(builder, stream, &root, &errors))
        << errors;
    return root;
}

std::string WriteJson(const Json::Value& root) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    return Json::writeString(builder, root);
}

}  // namespace

TEST(OpLogBatchTypesTest, RejectsEmptyEntries) {
    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    batch.last_seq = 1;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsFirstSeqMismatch) {
    auto batch = MakeBatch(1, {MakeEntry(2)});
    batch.first_seq = 1;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsLastSeqMismatch) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.last_seq = 2;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsNonContiguousEntrySequence) {
    auto batch = MakeBatch(1, {MakeEntry(1), MakeEntry(3)});
    batch.last_seq = 3;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, RejectsZeroSchemaVersion) {
    auto batch = MakeBatch(1, {MakeEntry(1)});
    batch.schema_version = 0;

    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchTypesTest, AcceptsValidContiguousBatch) {
    auto batch = MakeBatch(1, {MakeEntry(1), MakeEntry(2), MakeEntry(3)});

    std::string reason;
    EXPECT_TRUE(ValidateOpLogBatchRecordShape(batch, &reason));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchKeyLayoutTest, BuildsPaddedBatchRecordKey) {
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000001",
              BuildBatchRecordKey("clusterA", 1));
}

TEST(OpLogBatchKeyLayoutTest, BuildsDurablePrefixKey) {
    EXPECT_EQ("/oplog/clusterA/durable_prefix",
              BuildDurablePrefixKey("clusterA"));
}

TEST(OpLogBatchKeyLayoutTest, BuildsProducerViewKey) {
    EXPECT_EQ("/oplog/clusterA/producer_view",
              BuildProducerViewKey("clusterA"));
}

TEST(OpLogBatchKeyLayoutTest, BuildsBatchRangeBounds) {
    auto bounds = BuildBatchRecordRange("clusterA", 7);
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000008", bounds.begin_key);
    EXPECT_EQ("/oplog/clusterA/batches0", bounds.end_key);
}

TEST(OpLogBatchKeyLayoutTest, MaxBatchRangeIsEmpty) {
    auto bounds = BuildBatchRecordRange("clusterA", UINT64_MAX);
    EXPECT_EQ(bounds.begin_key, bounds.end_key);
}

TEST(OpLogBatchKeyLayoutTest, RejectsInvalidClusterId) {
    std::string reason;
    EXPECT_FALSE(ValidateOpLogBatchClusterId("bad/cluster", &reason));
    EXPECT_FALSE(reason.empty());
    EXPECT_TRUE(BuildBatchRecordKey("bad/cluster", 1).empty());
    EXPECT_TRUE(BuildDurablePrefixKey("bad/cluster").empty());
    EXPECT_TRUE(BuildProducerViewKey("bad/cluster").empty());
    auto bounds = BuildBatchRecordRange("bad/cluster", 1);
    EXPECT_TRUE(bounds.begin_key.empty());
    EXPECT_TRUE(bounds.end_key.empty());
}

TEST(OpLogBatchKeyLayoutTest, NormalizesTrailingSlashClusterId) {
    EXPECT_EQ("/oplog/clusterA/batches/00000000000000000001",
              BuildBatchRecordKey("clusterA/", 1));
}

TEST(OpLogDurablePrefixCodecTest, RoundTripsZeroPrefix) {
    DurablePrefix in;
    auto encoded = EncodeDurablePrefix(in);

    DurablePrefix out;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.last_seq, out.last_seq);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RoundTripsNonZeroPrefix) {
    DurablePrefix in{.batch_id = 9, .last_seq = 1024};
    auto encoded = EncodeDurablePrefix(in);

    DurablePrefix out;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.last_seq, out.last_seq);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, PreservesCanonicalEncoding) {
    const std::string encoded =
        R"({"batch_id":9,"last_seq":1024,"schema_version":1})";

    DurablePrefix prefix;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &prefix, &reason));
    EXPECT_EQ(encoded, EncodeDurablePrefix(prefix));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, IgnoresDetachedProducerViewField) {
    const std::string with_view =
        R"({"batch_id":9,"last_seq":1024,"producer_view_version":7,"schema_version":1})";
    const std::string canonical =
        R"({"batch_id":9,"last_seq":1024,"schema_version":1})";

    DurablePrefix prefix;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(with_view, &prefix, &reason));
    EXPECT_EQ(canonical, EncodeDurablePrefix(prefix));
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, IgnoresUnknownFields) {
    DurablePrefix prefix;
    std::string reason;
    ASSERT_TRUE(DecodeDurablePrefix(
        R"({"batch_id":9,"last_seq":1024,"producer_view_version":7,"schema_version":1,"unknown":"ignored"})",
        &prefix, &reason));
    EXPECT_EQ(9u, prefix.batch_id);
    EXPECT_EQ(1024u, prefix.last_seq);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, InvalidLastSeqLeavesOutputUnchanged) {
    DurablePrefix prefix{.batch_id = 11, .last_seq = 22};
    std::string reason;
    EXPECT_FALSE(DecodeDurablePrefix(
        R"({"batch_id":9,"last_seq":"invalid","schema_version":1})", &prefix,
        &reason));
    EXPECT_EQ(11u, prefix.batch_id);
    EXPECT_EQ(22u, prefix.last_seq);
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RejectsMalformedPayload) {
    DurablePrefix out;
    std::string reason;
    EXPECT_FALSE(DecodeDurablePrefix("{", &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RejectsMalformedTypedFieldsWithoutThrowing) {
    DurablePrefix out;
    std::string reason;
    EXPECT_NO_THROW(EXPECT_FALSE(DecodeDurablePrefix(
        R"({"schema_version":"x","batch_id":"x","last_seq":"x"})", &out,
        &reason)));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogDurablePrefixCodecTest, RejectsUnsupportedSchemaVersion) {
    DurablePrefix out;
    std::string reason;
    EXPECT_FALSE(DecodeDurablePrefix(
        R"({"schema_version":2,"batch_id":1,"last_seq":1})", &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RoundTripsSingleEntryBatch) {
    auto in = MakeBatch(3, {MakeEntry(10)});
    auto encoded = EncodeOpLogBatchRecord(in);

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.first_seq, out.first_seq);
    EXPECT_EQ(in.last_seq, out.last_seq);
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(in.entries[0].sequence_id, out.entries[0].sequence_id);
    EXPECT_EQ(in.entries[0].payload, out.entries[0].payload);
    EXPECT_TRUE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, EncodesCompactArraySchemaInJsonV1) {
    const auto encoded = EncodeOpLogBatchRecord(
        MakeBatch(3, {MakeEntry(10, OpType::PUT_END, "key",
                                std::string("\0binary", 7))}),
        OpLogBatchEncoding::kJsonV1);
    const auto root = ParseJson(encoded);

    ASSERT_TRUE(root.isArray());
    ASSERT_EQ(6u, root.size());
    EXPECT_EQ(kOpLogBatchRecordSchemaVersion, root[0].asUInt());
    EXPECT_EQ(3u, root[1].asUInt64());
    EXPECT_EQ(10u, root[2].asUInt64());
    EXPECT_EQ(10u, root[3].asUInt64());
    ASSERT_TRUE(root[4].isArray());
    ASSERT_EQ(1u, root[4].size());
    ASSERT_TRUE(root[4][0].isArray());
    EXPECT_EQ(4u, root[4][0].size());
    EXPECT_EQ(static_cast<uint8_t>(OpType::PUT_END), root[4][0][0].asUInt());
    EXPECT_EQ("tenant", root[4][0][1].asString());
    EXPECT_EQ("key", root[4][0][2].asString());
    EXPECT_EQ("AGJpbmFyeQ==", root[4][0][3].asString());
    EXPECT_EQ(std::string::npos, encoded.find("timestamp_ms"));
    EXPECT_EQ(std::string::npos, encoded.find("prefix_hash"));
    EXPECT_EQ(std::string::npos, encoded.find("sequence_id"));

    // Decoder still reads legacy v1 JSON records seamlessly.
    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason));
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(std::string("\0binary", 7), out.entries[0].payload);
}

TEST(OpLogBatchRecordCodecTest, EncodesBinaryV2Frame) {
    const std::string raw_payload("\0binary\xFF\x01payload", 16);
    const auto batch =
        MakeBatch(3, {MakeEntry(10, OpType::PUT_END, "key", raw_payload)});
    // Default encoding remains legacy json_v1 for backward compatibility.
    const auto default_encoded = EncodeOpLogBatchRecord(batch);
    ASSERT_FALSE(default_encoded.empty());
    EXPECT_EQ('[', default_encoded.front());

    const auto encoded =
        EncodeOpLogBatchRecord(batch, OpLogBatchEncoding::kBinaryV2);

    ASSERT_GE(encoded.size(), 14u);
    EXPECT_EQ("MCOB", encoded.substr(0, 4));
    EXPECT_EQ(2, static_cast<uint8_t>(encoded[4]));
    EXPECT_EQ(0, static_cast<uint8_t>(encoded[5]));
    // Binary format stores raw payload bytes without base64 inflation.
    EXPECT_NE(std::string::npos, encoded.find(raw_payload));

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason));
    EXPECT_EQ(3u, out.batch_id);
    EXPECT_EQ(10u, out.first_seq);
    EXPECT_EQ(10u, out.last_seq);
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(raw_payload, out.entries[0].payload);
    EXPECT_TRUE(VerifyOpLogChecksum(out.entries[0]));
}

TEST(OpLogBatchRecordCodecTest, RebuildsNonPersistedEntryFields) {
    auto in = MakeBatch(3, {MakeEntry(10)});
    ASSERT_NE(0u, in.entries[0].timestamp_ms);
    ASSERT_NE(0u, in.entries[0].prefix_hash);

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(
        DecodeOpLogBatchRecord(EncodeOpLogBatchRecord(in), &out, &reason));
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(0u, out.entries[0].timestamp_ms);
    EXPECT_EQ(0u, out.entries[0].prefix_hash);
    EXPECT_TRUE(VerifyOpLogChecksum(out.entries[0]));
}

TEST(OpLogBatchRecordCodecTest, RoundTripsMultiEntryBatch) {
    auto in = MakeBatch(
        3, {MakeEntry(10), MakeEntry(11, OpType::REMOVE, "dead-key", "")});
    auto encoded = EncodeOpLogBatchRecord(in);

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason));
    EXPECT_EQ(in.batch_id, out.batch_id);
    EXPECT_EQ(in.first_seq, out.first_seq);
    EXPECT_EQ(in.last_seq, out.last_seq);
    ASSERT_EQ(2u, out.entries.size());
    EXPECT_EQ(in.entries[1].op_type, out.entries[1].op_type);
    EXPECT_EQ(in.entries[1].object_key, out.entries[1].object_key);
    EXPECT_EQ(in.entries[1].payload, out.entries[1].payload);
}

TEST(OpLogBatchRecordCodecTest, RejectsCorruptedBinaryV2ChecksumAndHeader) {
    auto encoded = EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)}),
                                          OpLogBatchEncoding::kBinaryV2);

    // Flip a payload byte without updating checksum.
    auto bad_payload = encoded;
    bad_payload[bad_payload.size() - 5] ^= 0x01;
    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(bad_payload, &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("checksum"));

    // Unsupported format version.
    auto bad_ver = encoded;
    bad_ver[4] = 3;
    EXPECT_FALSE(DecodeOpLogBatchRecord(bad_ver, &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("version"));

    // Unsupported non-zero flags.
    auto bad_flags = encoded;
    bad_flags[5] = 1;
    EXPECT_FALSE(DecodeOpLogBatchRecord(bad_flags, &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("flags"));

    // Truncated frame and zero batch_id.
    EXPECT_FALSE(DecodeOpLogBatchRecord(encoded.substr(0, 12), &out, &reason));
    auto zero_id = encoded;
    zero_id.replace(12, 8, 8, '\0');
    const uint32_t csum = XXH32(zero_id.data(), zero_id.size() - 4, 0);
    for (int i = 0; i < 4; ++i)
        zero_id[zero_id.size() - 4 + i] =
            static_cast<char>((csum >> (i * 8)) & 0xFFu);
    EXPECT_FALSE(DecodeOpLogBatchRecord(zero_id, &out, &reason));

    // Crafted frame with valid checksum whose entry_count exceeds the body size
    // must fail cleanly without reserving gigabytes.
    std::string oversized(44, '\0');
    oversized[0] = 'M';
    oversized[1] = 'C';
    oversized[2] = 'O';
    oversized[3] = 'B';
    oversized[4] = 2;
    oversized[5] = 0;
    oversized[6] = 30;   // body_len = 30
    oversized[10] = 30;  // header_len = 30
    oversized[12] = 1;   // batch_id = 1
    oversized[20] = 1;   // first_seq = 1
    // last_seq = 0xFFFFFFFF (matches entry_count = 0xFFFFFFFF)
    oversized[28] = static_cast<char>(0xFF);
    oversized[29] = static_cast<char>(0xFF);
    oversized[30] = static_cast<char>(0xFF);
    oversized[31] = static_cast<char>(0xFF);
    oversized[36] = static_cast<char>(0xFF);
    oversized[37] = static_cast<char>(0xFF);
    oversized[38] = static_cast<char>(0xFF);
    oversized[39] = static_cast<char>(0xFF);
    const uint32_t oversized_csum =
        static_cast<uint32_t>(XXH32(oversized.data(), 40, 0));
    for (int i = 0; i < 4; ++i) {
        oversized[40 + i] =
            static_cast<char>((oversized_csum >> (i * 8)) & 0xFFu);
    }
    EXPECT_NO_THROW(
        EXPECT_FALSE(DecodeOpLogBatchRecord(oversized, &out, &reason)));
    EXPECT_NE(std::string::npos, reason.find("entry_count"));
}

TEST(OpLogBatchRecordCodecTest,
     BinaryV2SkipsOptionalTlvAndRejectsCriticalTlvExtensions) {
    auto base = EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)}),
                                       OpLogBatchEncoding::kBinaryV2);
    // Strip 4-byte checksum trailer so we can append a TLV extension into the
    // batch header (offset 10 is header_len = 30, body starts at 10).
    auto build_with_header_tlv = [&](uint8_t tag, std::string ext_val) {
        std::string frame = base.substr(0, base.size() - 4);
        const size_t tlv_bytes = 5 + ext_val.size();
        std::string tlv(tlv_bytes, '\0');
        tlv[0] = static_cast<char>(tag);
        const uint32_t vlen = static_cast<uint32_t>(ext_val.size());
        tlv[1] = static_cast<char>(vlen & 0xFFu);
        tlv[2] = static_cast<char>((vlen >> 8) & 0xFFu);
        tlv[3] = static_cast<char>((vlen >> 16) & 0xFFu);
        tlv[4] = static_cast<char>((vlen >> 24) & 0xFFu);
        std::copy(ext_val.begin(), ext_val.end(), tlv.begin() + 5);

        // Insert TLV right after the 30-byte batch header (offset 10 + 30 =
        // 40).
        frame.insert(40, tlv);
        // Bump outer body_len (offset 6..9) and header_len (offset 10..11).
        const uint32_t new_body_len = static_cast<uint32_t>(frame.size() - 10);
        frame[6] = static_cast<char>(new_body_len & 0xFFu);
        frame[7] = static_cast<char>((new_body_len >> 8) & 0xFFu);
        frame[8] = static_cast<char>((new_body_len >> 16) & 0xFFu);
        frame[9] = static_cast<char>((new_body_len >> 24) & 0xFFu);
        const uint16_t new_hdr_len = static_cast<uint16_t>(30 + tlv_bytes);
        frame[10] = static_cast<char>(new_hdr_len & 0xFFu);
        frame[11] = static_cast<char>((new_hdr_len >> 8) & 0xFFu);
        const uint32_t csum =
            static_cast<uint32_t>(XXH32(frame.data(), frame.size(), 0));
        frame.push_back(static_cast<char>(csum & 0xFFu));
        frame.push_back(static_cast<char>((csum >> 8) & 0xFFu));
        frame.push_back(static_cast<char>((csum >> 16) & 0xFFu));
        frame.push_back(static_cast<char>((csum >> 24) & 0xFFu));
        return frame;
    };

    OpLogBatchRecord out;
    std::string reason;
    // Optional tag (bit7 = 0) must be skipped safely.
    ASSERT_TRUE(DecodeOpLogBatchRecord(build_with_header_tlv(0x01, "future"),
                                       &out, &reason))
        << reason;
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ("value", out.entries[0].payload);

    // Critical tag (bit7 = 1) must fail closed.
    EXPECT_FALSE(DecodeOpLogBatchRecord(build_with_header_tlv(0x81, "must"),
                                        &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("critical"));
}

TEST(OpLogBatchRecordCodecTest, DecodesImmutableV1AndV2GoldenVectors) {
    // Frozen wire vectors (do NOT mutate): verify both v1 JSON and v2 binary
    // wire stability and cross-implementation spec conformance.
    static constexpr const char* kGoldenV1Json =
        R"([1,1,1,1,[[1,"t","k","AP8="]],821890367])";
    static constexpr unsigned char kGoldenV2Bytes[] = {
        0x4D, 0x43, 0x4F, 0x42, 0x02, 0x00, 0x32, 0x00, 0x00, 0x00, 0x1E,
        0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00,
        0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
        0x00, 0x74, 0x6B, 0x00, 0xFF, 0xCE, 0x45, 0x82, 0x78};
    const std::string golden_v2(reinterpret_cast<const char*>(kGoldenV2Bytes),
                                sizeof(kGoldenV2Bytes));

    OpLogEntry expected_entry;
    expected_entry.sequence_id = 1;
    expected_entry.op_type = OpType::PUT_END;
    expected_entry.tenant_id = "t";
    expected_entry.object_key = "k";
    expected_entry.payload = std::string("\x00\xFF", 2);
    const auto batch = MakeBatch(1, {expected_entry});

    EXPECT_EQ(kGoldenV1Json,
              EncodeOpLogBatchRecord(batch, OpLogBatchEncoding::kJsonV1));
    EXPECT_EQ(golden_v2,
              EncodeOpLogBatchRecord(batch, OpLogBatchEncoding::kBinaryV2));

    for (const std::string& wire : {std::string(kGoldenV1Json), golden_v2}) {
        OpLogBatchRecord out;
        std::string reason;
        ASSERT_TRUE(DecodeOpLogBatchRecord(wire, &out, &reason)) << reason;
        EXPECT_EQ(1u, out.batch_id);
        EXPECT_EQ(1u, out.first_seq);
        EXPECT_EQ(1u, out.last_seq);
        ASSERT_EQ(1u, out.entries.size());
        EXPECT_EQ(OpType::PUT_END, out.entries[0].op_type);
        EXPECT_EQ("t", out.entries[0].tenant_id);
        EXPECT_EQ("k", out.entries[0].object_key);
        EXPECT_EQ(expected_entry.payload, out.entries[0].payload);
    }

    // Every strict prefix truncation of v2 must fail cleanly without throwing.
    for (size_t cut = 0; cut < golden_v2.size(); ++cut) {
        OpLogBatchRecord out;
        std::string reason;
        EXPECT_NO_THROW(EXPECT_FALSE(
            DecodeOpLogBatchRecord(golden_v2.substr(0, cut), &out, &reason)));
    }
}

TEST(OpLogBatchRecordCodecTest, RejectsCorruptedChecksum) {
    auto root = ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)}),
                                                 OpLogBatchEncoding::kJsonV1));
    ASSERT_TRUE(root.isArray());
    ASSERT_EQ(6u, root.size());
    root[5] = root[5].asUInt() + 1;

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsMalformedTypedFieldsWithoutThrowing) {
    OpLogBatchRecord out;
    std::string reason;
    EXPECT_NO_THROW(EXPECT_FALSE(
        DecodeOpLogBatchRecord(R"(["x","x","x","x",[],"x"])", &out, &reason)));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsWrongElementCount) {
    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(R"([1,3,10,10,[]])", &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsCorruptedSequenceContinuity) {
    auto in = MakeBatch(3, {MakeEntry(10), MakeEntry(11)});
    auto root =
        ParseJson(EncodeOpLogBatchRecord(in, OpLogBatchEncoding::kJsonV1));
    ASSERT_TRUE(root.isArray());
    root[3] = Json::UInt64(12);

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsUnsupportedSchemaVersion) {
    auto root = ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)}),
                                                 OpLogBatchEncoding::kJsonV1));
    ASSERT_TRUE(root.isArray());
    root[0] = kOpLogBatchRecordSchemaVersion + 1;

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsInvalidBase64Payload) {
    auto root = ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)}),
                                                 OpLogBatchEncoding::kJsonV1));
    ASSERT_TRUE(root.isArray());
    root[4][0][3] = "%%%";
    Json::Value checksum_payload(Json::arrayValue);
    for (Json::ArrayIndex i = 0; i < 5; ++i) {
        checksum_payload.append(root[i]);
    }
    const auto serialized = WriteJson(checksum_payload);
    root[5] =
        static_cast<Json::UInt>(XXH32(serialized.data(), serialized.size(), 0));

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("base64"));
}

TEST(OpLogBatchPointerCodecTest, DecodesImmutableGoldenVectorAndTruncations) {
    static constexpr unsigned char kGoldenPointerBytes[] = {
        0x4D, 0x43, 0x4F, 0x50, 0x01, 0x00, 0x3A, 0x00, 0x00, 0x00, 0x24, 0x00,
        0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0A, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x19, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x10, 0x00, 0x00, 0x78, 0x56, 0x34, 0x12, 0x16, 0x00, 0x63, 0x2F,
        0x6F, 0x70, 0x6C, 0x6F, 0x67, 0x5F, 0x62, 0x61, 0x74, 0x63, 0x68, 0x65,
        0x73, 0x2F, 0x37, 0x2E, 0x6D, 0x63, 0x6F, 0x62, 0x0B, 0x4F, 0xD8, 0x1E};
    const std::string golden(reinterpret_cast<const char*>(kGoldenPointerBytes),
                             sizeof(kGoldenPointerBytes));

    const OpLogBatchPointer expected{
        .batch_id = 7,
        .first_seq = 10,
        .last_seq = 25,
        .body_size = 4096,
        .body_checksum = 0x12345678u,
        .body_key = "c/oplog_batches/7.mcob",
    };
    const std::string encoded = EncodeOpLogBatchPointer(expected);
    EXPECT_EQ(golden, encoded);
    EXPECT_TRUE(IsOpLogBatchPointer(encoded));
    EXPECT_FALSE(IsOpLogBatchPointer(
        EncodeOpLogBatchRecord(MakeBatch(1, {MakeEntry(1)}))));

    OpLogBatchPointer decoded;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchPointer(encoded, &decoded, &reason)) << reason;
    EXPECT_EQ(expected, decoded);

    for (size_t cut = 0; cut < golden.size(); ++cut) {
        OpLogBatchPointer out;
        EXPECT_NO_THROW(EXPECT_FALSE(
            DecodeOpLogBatchPointer(golden.substr(0, cut), &out, &reason)));
    }
}

TEST(OpLogBatchPointerCodecTest, RejectsCorruptionAndHandlesTlvExtensions) {
    const OpLogBatchPointer ptr{
        .batch_id = 42,
        .first_seq = 100,
        .last_seq = 200,
        .body_size = 8192,
        .body_checksum = 0xCAFEBABEu,
        .body_key = "clusterA/oplog_batches/00000000000000000042-deadbeef.mcob",
    };
    const std::string base = EncodeOpLogBatchPointer(ptr);

    OpLogBatchPointer out;
    std::string reason;

    auto bad_csum = base;
    bad_csum[bad_csum.size() - 5] ^= 0x01;
    EXPECT_FALSE(DecodeOpLogBatchPointer(bad_csum, &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("checksum"));

    auto bad_ver = base;
    bad_ver[4] = 2;
    EXPECT_FALSE(DecodeOpLogBatchPointer(bad_ver, &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("version"));

    auto bad_flags = base;
    bad_flags[5] = 1;
    EXPECT_FALSE(DecodeOpLogBatchPointer(bad_flags, &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("flags"));

    auto build_with_trailing_tlv = [&](uint8_t tag, std::string val) {
        std::string frame = base.substr(0, base.size() - 4);
        frame.push_back(static_cast<char>(tag));
        const uint32_t vlen = static_cast<uint32_t>(val.size());
        frame.push_back(static_cast<char>(vlen & 0xFFu));
        frame.push_back(static_cast<char>((vlen >> 8) & 0xFFu));
        frame.push_back(static_cast<char>((vlen >> 16) & 0xFFu));
        frame.push_back(static_cast<char>((vlen >> 24) & 0xFFu));
        frame.append(val);
        const uint32_t new_body_len = static_cast<uint32_t>(frame.size() - 10);
        frame[6] = static_cast<char>(new_body_len & 0xFFu);
        frame[7] = static_cast<char>((new_body_len >> 8) & 0xFFu);
        frame[8] = static_cast<char>((new_body_len >> 16) & 0xFFu);
        frame[9] = static_cast<char>((new_body_len >> 24) & 0xFFu);
        const uint32_t csum =
            static_cast<uint32_t>(XXH32(frame.data(), frame.size(), 0));
        frame.push_back(static_cast<char>(csum & 0xFFu));
        frame.push_back(static_cast<char>((csum >> 8) & 0xFFu));
        frame.push_back(static_cast<char>((csum >> 16) & 0xFFu));
        frame.push_back(static_cast<char>((csum >> 24) & 0xFFu));
        return frame;
    };

    ASSERT_TRUE(DecodeOpLogBatchPointer(
        build_with_trailing_tlv(0x02, "optional-meta"), &out, &reason))
        << reason;
    EXPECT_EQ(ptr, out);

    EXPECT_FALSE(DecodeOpLogBatchPointer(
        build_with_trailing_tlv(0x82, "critical-meta"), &out, &reason));
    EXPECT_NE(std::string::npos, reason.find("critical"));
}

TEST(OpLogBatchRecordCodecTest, ParsesAndFormatsBatchEncoding) {
    for (const char* v1 : {"json_v1", "JSON_V1", "v1", "V1"})
        EXPECT_EQ(ParseOpLogBatchEncoding(v1), OpLogBatchEncoding::kJsonV1);
    for (const char* v2 : {"binary_v2", "Binary_V2", "v2", "V2"})
        EXPECT_EQ(ParseOpLogBatchEncoding(v2), OpLogBatchEncoding::kBinaryV2);
    for (const char* bad : {"", "v3", "json", "binary"})
        EXPECT_FALSE(ParseOpLogBatchEncoding(bad).has_value());
    EXPECT_EQ(ToString(OpLogBatchEncoding::kJsonV1), "json_v1");
    EXPECT_EQ(ToString(OpLogBatchEncoding::kBinaryV2), "binary_v2");
}

}  // namespace mooncake::test
