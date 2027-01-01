#include "ha/snapshot/batch_oplog/codec.h"

#include <gtest/gtest.h>

#include <string>
#include <utility>
#include <vector>

namespace mooncake::test {

namespace {

struct LegacyStandbyObjectMetadata {
    UUID client_id{0, 0};
    uint64_t size{0};
    std::vector<Replica::Descriptor> replicas;
    std::string group_id;
    ObjectDataType data_type{ObjectDataType::UNKNOWN};

    YLT_REFL(LegacyStandbyObjectMetadata, client_id, size, replicas, group_id,
             data_type);
};

struct LegacyStandbyObjectEntry {
    std::string tenant_id{"default"};
    std::string key;
    LegacyStandbyObjectMetadata metadata;

    YLT_REFL(LegacyStandbyObjectEntry, tenant_id, key, metadata);
};

struct LegacyBatchOpLogSnapshotObjectChunk {
    uint64_t chunk_index{0};
    std::vector<LegacyStandbyObjectEntry> objects;

    YLT_REFL(LegacyBatchOpLogSnapshotObjectChunk, chunk_index, objects);
};

struct LegacyStandbySegmentInfo {
    std::string segment_name;
    std::string transport_endpoint;
    uint64_t capacity{0};
    bool is_memory_segment{false};
    std::string file_path;
    YLT_REFL(LegacyStandbySegmentInfo, segment_name, transport_endpoint,
             capacity, is_memory_segment, file_path);
};

}  // namespace

TEST(BatchOpLogSnapshotCodecTest, SegmentsRoundTrip) {
    std::vector<StandbySegmentInfo> segments{{
        .segment_name = "segment-1",
        .transport_endpoint = "127.0.0.1:12345",
        .capacity = 4096,
        .is_memory_segment = true,
        .file_path = "",
    }};

    auto decoded = DecodeBatchOpLogSnapshotSegments(
        EncodeBatchOpLogSnapshotSegments(segments));

    ASSERT_TRUE(decoded) << decoded.error();
    ASSERT_EQ(1u, decoded->size());
    EXPECT_EQ("segment-1", decoded->front().segment_name);
    EXPECT_EQ("127.0.0.1:12345", decoded->front().transport_endpoint);
    EXPECT_EQ(4096u, decoded->front().capacity);
    EXPECT_TRUE(decoded->front().is_memory_segment);
    EXPECT_EQ(0u, decoded->front().segment_generation.value_or(0));
}

TEST(BatchOpLogSnapshotCodecTest, SegmentsPreserveGenerationAndDecodeLegacy) {
    StandbySegmentInfo seg;
    seg.segment_name = "segment-gen";
    seg.transport_endpoint = "127.0.0.1:19999";
    seg.capacity = 8192;
    seg.is_memory_segment = true;
    seg.segment_generation = 7;

    auto decoded = DecodeBatchOpLogSnapshotSegments(
        EncodeBatchOpLogSnapshotSegments({seg}));
    ASSERT_TRUE(decoded) << decoded.error();
    ASSERT_EQ(1u, decoded->size());
    EXPECT_EQ(7u, decoded->front().segment_generation.value_or(0));

    std::vector<LegacyStandbySegmentInfo> legacy{{
        .segment_name = "legacy-seg",
        .transport_endpoint = "127.0.0.1:18888",
        .capacity = 4096,
        .is_memory_segment = true,
        .file_path = "",
    }};
    auto legacy_raw = struct_pack::serialize<std::vector<uint8_t>>(legacy);
    auto decoded_legacy = DecodeBatchOpLogSnapshotSegments(legacy_raw);
    ASSERT_TRUE(decoded_legacy) << decoded_legacy.error();
    ASSERT_EQ(1u, decoded_legacy->size());
    EXPECT_EQ("legacy-seg", decoded_legacy->front().segment_name);
    EXPECT_EQ("127.0.0.1:18888", decoded_legacy->front().transport_endpoint);
    EXPECT_FALSE(decoded_legacy->front().segment_generation.has_value());
    EXPECT_EQ(0u, decoded_legacy->front().segment_generation.value_or(0));
}

TEST(BatchOpLogSnapshotCodecTest, ObjectChunkRoundTripsAndChecksEnvelope) {
    StandbyObjectMetadata metadata;
    metadata.client_id = {1, 2};
    metadata.size = 8192;
    metadata.group_id = "group";
    metadata.hard_pinned = true;
    metadata.session_id = "session-snapshot";
    metadata.object_checksum = 0;
    metadata.residency_affinity_id = "snapshot-affinity";
    std::vector<StandbyObjectEntry> objects{
        {.tenant_id = "tenant", .key = "key", .metadata = metadata}};
    auto encoded = EncodeBatchOpLogSnapshotObjectChunk(7, std::move(objects));

    auto decoded = DecodeBatchOpLogSnapshotObjectChunk(encoded, 7, 1);

    ASSERT_TRUE(decoded) << decoded.error();
    EXPECT_EQ(7u, decoded->chunk_index);
    ASSERT_EQ(1u, decoded->objects.size());
    EXPECT_EQ("tenant", decoded->objects[0].tenant_id);
    EXPECT_EQ("key", decoded->objects[0].key);
    EXPECT_EQ(UUID(1, 2), decoded->objects[0].metadata.client_id);
    EXPECT_EQ(8192u, decoded->objects[0].metadata.size);
    EXPECT_EQ("group", decoded->objects[0].metadata.group_id);
    EXPECT_TRUE(decoded->objects[0].metadata.hard_pinned.value_or(false));
    EXPECT_EQ(decoded->objects[0].metadata.session_id.value_or(""),
              "session-snapshot");
    ASSERT_TRUE(decoded->objects[0].metadata.object_checksum.has_value());
    EXPECT_EQ(decoded->objects[0].metadata.object_checksum.value(), 0U);
    EXPECT_EQ(decoded->objects[0].metadata.residency_affinity_id.value_or(""),
              "snapshot-affinity");

    EXPECT_FALSE(DecodeBatchOpLogSnapshotObjectChunk(encoded, 8, 1));
    EXPECT_FALSE(DecodeBatchOpLogSnapshotObjectChunk(encoded, 7, 300000000));
}

TEST(BatchOpLogSnapshotCodecTest, OldObjectChunkDefaultsHardPinnedToFalse) {
    LegacyBatchOpLogSnapshotObjectChunk old_chunk{
        0, {{"tenant", "key", {{1, 2}, 8192, {}, "group", {}}}}};
    auto old_encoded = struct_pack::serialize(old_chunk);
    std::vector<uint8_t> encoded(old_encoded.begin(), old_encoded.end());

    auto decoded = DecodeBatchOpLogSnapshotObjectChunk(encoded, 0, 1);

    ASSERT_TRUE(decoded) << decoded.error();
    EXPECT_FALSE(decoded->objects[0].metadata.hard_pinned.value_or(false));
    EXPECT_FALSE(decoded->objects[0].metadata.session_id.has_value());
    EXPECT_FALSE(decoded->objects[0].metadata.object_checksum.has_value());
}

TEST(BatchOpLogSnapshotCodecTest, RejectsTruncatedArtifacts) {
    auto segments = EncodeBatchOpLogSnapshotSegments({});
    auto objects = EncodeBatchOpLogSnapshotObjectChunk(
        0, std::vector<StandbyObjectEntry>{
               {.tenant_id = "default", .key = "key", .metadata = {}}});
    segments.pop_back();
    objects.pop_back();

    EXPECT_FALSE(DecodeBatchOpLogSnapshotSegments(segments));
    EXPECT_FALSE(DecodeBatchOpLogSnapshotObjectChunk(objects, 0, 1));
}

}  // namespace mooncake::test
