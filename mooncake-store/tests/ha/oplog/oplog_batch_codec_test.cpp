#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <array>
#include <cstdint>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "common/base64.h"
#include "random.h"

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

uint32_t ReferenceChecksum(const Json::Value& root) {
    const std::string serialized = WriteJson(root);
    return static_cast<uint32_t>(
        XXH32(serialized.data(), serialized.size(), 0));
}

std::string ReferenceEncode(const OpLogBatchRecord& batch) {
    Json::Value root(Json::arrayValue);
    root.append(static_cast<Json::UInt>(kOpLogBatchRecordSchemaVersion));
    root.append(static_cast<Json::UInt64>(batch.batch_id));
    root.append(static_cast<Json::UInt64>(batch.first_seq));
    root.append(static_cast<Json::UInt64>(batch.last_seq));
    Json::Value entries(Json::arrayValue);
    for (const auto& entry : batch.entries) {
        Json::Value entry_root(Json::arrayValue);
        entry_root.append(static_cast<Json::UInt>(entry.op_type));
        entry_root.append(entry.tenant_id);
        entry_root.append(entry.object_key);
        entry_root.append(base64::Encode(entry.payload));
        entries.append(entry_root);
    }
    root.append(std::move(entries));
    root.append(ReferenceChecksum(root));
    return WriteJson(root);
}

void ExpectDecodedMatchesInput(const OpLogBatchRecord& input,
                               const OpLogBatchRecord& decoded) {
    EXPECT_EQ(kOpLogBatchRecordSchemaVersion, decoded.schema_version);
    EXPECT_EQ(input.batch_id, decoded.batch_id);
    EXPECT_EQ(input.first_seq, decoded.first_seq);
    EXPECT_EQ(input.last_seq, decoded.last_seq);
    ASSERT_EQ(input.entries.size(), decoded.entries.size());
    for (size_t i = 0; i < input.entries.size(); ++i) {
        const auto& a = input.entries[i];
        const auto& b = decoded.entries[i];
        EXPECT_EQ(input.first_seq + i, b.sequence_id);
        EXPECT_EQ(0u, b.timestamp_ms);
        EXPECT_EQ(a.op_type, b.op_type);
        EXPECT_EQ(a.tenant_id, b.tenant_id);
        EXPECT_EQ(a.object_key, b.object_key);
        EXPECT_EQ(a.payload, b.payload);
        EXPECT_EQ(ComputeOpLogChecksum(a.payload), b.checksum);
        EXPECT_EQ(0u, b.prefix_hash);
    }
}

std::string WithPayload(const std::string& encoded_payload) {
    Json::Value root(Json::arrayValue);
    root.append(kOpLogBatchRecordSchemaVersion);
    root.append(Json::UInt64(1));
    root.append(Json::UInt64(1));
    root.append(Json::UInt64(1));
    Json::Value entries(Json::arrayValue);
    Json::Value entry(Json::arrayValue);
    entry.append(static_cast<Json::UInt>(OpType::PUT_END));
    entry.append("tenant");
    entry.append("key");
    entry.append(encoded_payload);
    entries.append(entry);
    root.append(std::move(entries));
    root.append(ReferenceChecksum(root));
    return WriteJson(root);
}

void ExpectInvalidPayload(const std::string& encoded_payload) {
    auto output = MakeBatch(99, {MakeEntry(99, OpType::REMOVE, "sentinel")});
    const auto expected = ReferenceEncode(output);
    std::string reason;
    EXPECT_FALSE(
        DecodeOpLogBatchRecord(WithPayload(encoded_payload), &output, &reason))
        << encoded_payload;
    EXPECT_EQ("oplog entry payload is not canonical base64", reason);
    EXPECT_EQ(expected, ReferenceEncode(output));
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

TEST(OpLogBatchRecordCodecTest, EncodesCompactArraySchema) {
    const auto encoded = EncodeOpLogBatchRecord(MakeBatch(
        3,
        {MakeEntry(10, OpType::PUT_END, "key", std::string("\0binary", 7))}));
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

TEST(OpLogBatchRecordCodecTest, RejectsCorruptedChecksum) {
    auto root =
        ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)})));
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
    auto root = ParseJson(EncodeOpLogBatchRecord(in));
    ASSERT_TRUE(root.isArray());
    root[3] = Json::UInt64(12);

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsUnsupportedSchemaVersion) {
    auto root =
        ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)})));
    ASSERT_TRUE(root.isArray());
    root[0] = kOpLogBatchRecordSchemaVersion + 1;

    OpLogBatchRecord out;
    std::string reason;
    EXPECT_FALSE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason));
    EXPECT_FALSE(reason.empty());
}

TEST(OpLogBatchRecordCodecTest, RejectsInvalidBase64Payload) {
    auto root =
        ParseJson(EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)})));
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

TEST(OpLogBatchRecordCodecTest, FixedBaselineGoldenVectors) {
    const std::vector<std::string> goldens = {
        R"golden([1,18446744073709551615,18446744073709551614,18446744073709551615,[[1,"tenant","key","AAH/"],[3,"tenant","",""]],2744289556])golden",
        R"golden([1,7,1,1,[[1,"tenant","\"\\/\b\f\n\r\t\u0000\u0001\u001f\u00a2\u20ac\ud800\udc00\uffff\udbff\udfff\ufffd\u03ed\ufffd\ufffd\ufffd","AP8="]],1521701964])golden",
        R"golden([1,9,1,1,[[1,"tenant","key","AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6e3x9fn+AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq+wsbKztLW2t7i5uru8vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t/g4eLj5OXm5+jp6uvs7e7v8PHy8/T19vf4+fr7/P3+/w=="]],3820927456])golden",
    };
    for (const auto& expected : goldens) {
        OpLogBatchRecord decoded;
        std::string reason;
        ASSERT_TRUE(DecodeOpLogBatchRecord(expected, &decoded, &reason))
            << reason;
        EXPECT_EQ(expected, ReferenceEncode(decoded));
        EXPECT_EQ(expected, EncodeOpLogBatchRecord(decoded));
    }
}

TEST(OpLogBatchRecordCodecTest,
     ReferenceDifferentialStringAndPayloadBoundaries) {
    std::string all_bytes(256, '\0');
    for (size_t i = 0; i < all_bytes.size(); ++i) {
        all_bytes[i] = static_cast<char>(i);
    }
    std::string complex_key = "\"\\/\b\f\n\r\t";
    complex_key.append(std::string("\0\x01\x1f\x7f", 4));
    complex_key.append("\xc2\xa2\xe2\x82\xac\xf0\x90\x80\x80");
    complex_key.append("\xef\xbf\xbf\xf4\x8f\xbf\xbf");
    complex_key.append(std::string("\x80\xc0\xaf\xed\xa0\x80\xf0\x9f", 8));

    std::vector<OpLogBatchRecord> batches;
    batches.push_back(MakeBatch(
        UINT64_MAX,
        {MakeEntry(UINT64_MAX - 1, OpType::PUT_END, complex_key, all_bytes),
         MakeEntry(UINT64_MAX, OpType::REMOVE, "", "")}));
    for (uint32_t op_type = 1;
         op_type < static_cast<uint32_t>(OpType::OP_TYPE_MAX); ++op_type) {
        batches.push_back(MakeBatch(
            op_type, {MakeEntry(1, static_cast<OpType>(op_type), "key",
                                std::string("\0\x01\xff", 3))}));
    }
    for (const size_t size :
         {0, 1, 2, 3, 4, 255, 256, 3071, 3072, 3073, 4096}) {
        std::string payload(size, '\0');
        for (size_t i = 0; i < size; ++i) {
            payload[i] = static_cast<char>((i * 131 + 17) & 0xff);
        }
        batches.push_back(MakeBatch(
            size + 1, {MakeEntry(1, OpType::PUT_END, complex_key, payload)}));
    }
    for (const auto& batch : batches) {
        const std::string expected = ReferenceEncode(batch);
        const std::string encoded = EncodeOpLogBatchRecord(batch);
        EXPECT_EQ(expected, encoded);
        OpLogBatchRecord decoded;
        std::string reason;
        ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &decoded, &reason))
            << reason;
        EXPECT_EQ(expected, EncodeOpLogBatchRecord(decoded));
    }
}

TEST(OpLogBatchRecordCodecTest, DecodesNonCanonicalJsonEquivalents) {
    const auto batch = MakeBatch(
        3, {MakeEntry(10, OpType::PUT_END, "key", std::string("\xfb\xff", 2))});
    const std::string canonical = ReferenceEncode(batch);
    ASSERT_NE(std::string::npos, canonical.find("+/8="));

    Json::StreamWriterBuilder pretty_builder;
    pretty_builder["indentation"] = "  ";
    std::vector<std::string> valid_inputs = {
        Json::writeString(pretty_builder, ParseJson(canonical)),
        " \n\t" + canonical + " \r\n",
        std::string("\xef\xbb\xbf", 3) + canonical,
    };
    std::string escaped = canonical;
    escaped.replace(escaped.find("\"key\""), 5, "\"k\\u0065y\"");
    valid_inputs.push_back(escaped);
    std::string escaped_slash = canonical;
    escaped_slash.replace(escaped_slash.find("+/8="), 4, "+\\/8=");
    valid_inputs.push_back(escaped_slash);

    for (const auto& input : valid_inputs) {
        OpLogBatchRecord actual;
        std::string reason;
        ASSERT_TRUE(DecodeOpLogBatchRecord(input, &actual, &reason))
            << reason << "\n"
            << input;
        ExpectDecodedMatchesInput(batch, actual);
    }
}

TEST(OpLogBatchRecordCodecTest, DeterministicPropertyDifferential) {
    RandomEngine engine(0x4f504c4f474a534fULL);
    for (size_t iteration = 0; iteration < 2000; ++iteration) {
        const size_t count = randomUniform<size_t>(1, 4, engine);
        std::vector<OpLogEntry> entries;
        for (size_t i = 0; i < count; ++i) {
            std::string key(randomUniform<size_t>(0, 24, engine), '\0');
            for (char& c : key) {
                c = static_cast<char>(randomUniform<unsigned>(0, 255, engine));
            }
            std::string payload(randomUniform<size_t>(0, 64, engine), '\0');
            for (char& c : payload) {
                c = static_cast<char>(randomUniform<unsigned>(0, 255, engine));
            }
            entries.push_back(MakeEntry(
                i + 1, iteration % 2 == 0 ? OpType::PUT_END : OpType::REMOVE,
                std::move(key), std::move(payload)));
        }
        auto batch = MakeBatch(iteration + 1, std::move(entries));
        const std::string reference = ReferenceEncode(batch);
        const std::string candidate = EncodeOpLogBatchRecord(batch);
        ASSERT_EQ(reference, candidate) << "iteration " << iteration;
        ASSERT_EQ(std::string::npos,
                  candidate.find("\n", candidate.size() - 1));

        OpLogBatchRecord decoded;
        std::string reason;
        ASSERT_TRUE(DecodeOpLogBatchRecord(candidate, &decoded, &reason))
            << reason << " iteration " << iteration;
        EXPECT_EQ(reference, EncodeOpLogBatchRecord(decoded));
    }
}

TEST(OpLogBatchRecordCodecTest, StrictCanonicalBase64Validation) {
    for (unsigned value = 0; value <= 0xff; ++value) {
        for (const std::string& payload : {
                 std::string(1, static_cast<char>(value)),
                 std::string{static_cast<char>(value),
                             static_cast<char>(value ^ 0xa5)},
             }) {
            OpLogBatchRecord output;
            std::string reason;
            ASSERT_TRUE(DecodeOpLogBatchRecord(
                WithPayload(base64::Encode(payload)), &output, &reason))
                << value << ": " << reason;
            ASSERT_EQ(1u, output.entries.size());
            EXPECT_EQ(payload, output.entries[0].payload);
        }
    }

    constexpr char kAlphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (unsigned high = 0; high < 4; ++high) {
        for (unsigned low = 1; low < 16; ++low) {
            ExpectInvalidPayload(
                std::string{'A', kAlphabet[(high << 4) | low], '=', '='});
        }
    }
    for (unsigned high = 0; high < 16; ++high) {
        for (unsigned low = 1; low < 4; ++low) {
            ExpectInvalidPayload(
                std::string{'A', 'A', kAlphabet[(high << 2) | low], '='});
        }
    }

    const std::vector<std::string> invalid = {
        "A",       "AA",       "AAA",    "AAAAA", "=AAA",  "A=AA", "AA=A",
        "AAA==",   "AA===",    "====",   "A A=",  "AA\n=", "AA-_", "AA*",
        "AA\x80=", "AA==AA==", "AA==\n", "A/==",  "AAB=",  "AB==", "ABC=",
    };
    for (const auto& encoded : invalid) {
        ExpectInvalidPayload(encoded);
    }

    auto output = MakeBatch(1, {MakeEntry(1)});
    std::string reason;
    EXPECT_TRUE(DecodeOpLogBatchRecord(WithPayload(""), &output, &reason));
    EXPECT_TRUE(output.entries[0].payload.empty());
}

}  // namespace mooncake::test
