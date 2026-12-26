#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "common/base64.h"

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

TEST(OpLogBatchRecordCodecTest, EncodesCompactArraySchema) {
    const auto encoded = EncodeOpLogBatchRecord(MakeBatch(
        3,
        {MakeEntry(10, OpType::PUT_END, "key", std::string("\0binary", 7))}));
    const auto root = ParseJson(encoded);

    ASSERT_TRUE(root.isArray());
    ASSERT_EQ(6u, root.size());
    EXPECT_EQ(kOpLogBatchRecordSchemaVersionLegacy, root[0].asUInt());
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

TEST(OpLogBatchRecordCodecTest, PreservesBinaryObjectKey) {
    // JSON strings cannot carry arbitrary bytes: JsonCpp replaces invalid UTF-8
    // with U+FFFD. A binary key must survive the encode/decode round trip.
    const std::string key(
        "\x61\x05\xd6\xcc\x76\xaf\x40\x03\x25\xe9\x4d\x58\x8c\xe5\x11\xbe"
        "\x5b\xfd\xbb\x73\xb4\x37\xdc\x51\xec\xa4\x39\x17\xd7\xa4\x3e\x3d",
        32);
    auto in = MakeBatch(3, {MakeEntry(10, OpType::PUT_END, key)});

    const auto encoded = EncodeOpLogBatchRecord(in);
    const auto root = ParseJson(encoded);
    ASSERT_TRUE(root.isArray());
    EXPECT_EQ(kOpLogBatchRecordSchemaVersion, root[0].asUInt());

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(encoded, &out, &reason)) << reason;
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(key, out.entries[0].object_key);
}

TEST(OpLogBatchRecordCodecTest, PreservesBinaryTenantId) {
    const std::string tenant("\x80tenant\xff", 8);
    auto entry = MakeEntry(10);
    entry.tenant_id = tenant;
    auto in = MakeBatch(3, {entry});

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(
        DecodeOpLogBatchRecord(EncodeOpLogBatchRecord(in), &out, &reason))
        << reason;
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ(tenant, out.entries[0].tenant_id);
    EXPECT_EQ(entry.object_key, out.entries[0].object_key);
}

TEST(OpLogBatchRecordCodecTest, KeepsVersionOneForUtf8Fields) {
    // Batches without binary fields keep the version 1 wire format so that an
    // older standby can still follow a rolling upgrade.
    const auto encoded = EncodeOpLogBatchRecord(MakeBatch(3, {MakeEntry(10)}));
    const auto root = ParseJson(encoded);
    ASSERT_TRUE(root.isArray());
    EXPECT_EQ(kOpLogBatchRecordSchemaVersionLegacy, root[0].asUInt());
    EXPECT_EQ("tenant", root[4][0][1].asString());
    EXPECT_EQ("key", root[4][0][2].asString());
}

TEST(OpLogBatchRecordCodecTest, DecodesVersionOneBatch) {
    Json::Value root(Json::arrayValue);
    root.append(static_cast<Json::UInt>(1));
    root.append(static_cast<Json::UInt64>(3));
    root.append(static_cast<Json::UInt64>(10));
    root.append(static_cast<Json::UInt64>(10));
    Json::Value entry(Json::arrayValue);
    entry.append(static_cast<Json::UInt>(1));
    entry.append("tenant");
    entry.append("legacy-key");
    entry.append(base64::Encode("value"));
    Json::Value entries(Json::arrayValue);
    entries.append(entry);
    root.append(entries);
    Json::Value checksum_payload(Json::arrayValue);
    for (Json::ArrayIndex i = 0; i < 5; ++i) {
        checksum_payload.append(root[i]);
    }
    const auto serialized = WriteJson(checksum_payload);
    root.append(static_cast<Json::UInt>(
        XXH32(serialized.data(), serialized.size(), 0)));

    OpLogBatchRecord out;
    std::string reason;
    ASSERT_TRUE(DecodeOpLogBatchRecord(WriteJson(root), &out, &reason))
        << reason;
    ASSERT_EQ(1u, out.entries.size());
    EXPECT_EQ("legacy-key", out.entries[0].object_key);
    EXPECT_EQ("tenant", out.entries[0].tenant_id);
}

TEST(OpLogBatchRecordCodecTest, RejectsNonCanonicalBase64Key) {
    const std::string key("\x80\x81", 2);
    auto root = ParseJson(EncodeOpLogBatchRecord(
        MakeBatch(3, {MakeEntry(10, OpType::PUT_END, key)})));
    ASSERT_TRUE(root.isArray());
    ASSERT_EQ(6u, root.size());
    root[4][0][2] = "%%%";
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

}  // namespace mooncake::test
