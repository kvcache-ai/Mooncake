#include "ha/oplog/oplog_types.h"

#include <gtest/gtest.h>

#include "metadata_store.h"
#include "weight_management.h"

namespace mooncake::test {

TEST(OpLogTypesTest, ChecksumRoundTrips) {
    OpLogEntry entry;
    entry.payload = "payload";
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    EXPECT_TRUE(VerifyOpLogChecksum(entry));
}

TEST(OpLogTypesTest, RejectsOversizedEntry) {
    OpLogEntry entry;
    entry.object_key.assign(kMaxOpLogObjectKeySize + 1, 'x');
    EXPECT_FALSE(ValidateOpLogEntrySize(entry));
}

TEST(OpLogTypesTest, NormalizesTrailingClusterSlashes) {
    std::string cluster_id = "cluster///";
    EXPECT_TRUE(NormalizeAndValidateClusterId(cluster_id));
    EXPECT_EQ("cluster", cluster_id);
}

TEST(OpLogTypesTest, WeightOperationNumbersAppendWithoutRenumbering) {
    EXPECT_EQ(8, static_cast<int>(OpType::WEIGHT_METADATA_UPSERT));
    EXPECT_EQ(9, static_cast<int>(OpType::WEIGHT_METADATA_DELETE));
    EXPECT_EQ(10, static_cast<int>(OpType::WEIGHT_LEASE_UPSERT));
    EXPECT_EQ(11, static_cast<int>(OpType::WEIGHT_LEASE_DELETE));
    EXPECT_EQ(12, static_cast<int>(OpType::OBJECT_STORAGE_MUTATION));
    EXPECT_EQ(13, static_cast<int>(OpType::WEIGHT_LINEAGE_UPSERT));
}

TEST(OpLogTypesTest, WeightLineageUpsertRoundTrips) {
    const WeightLineageUpsertOp upsert{
        .lineage =
            WeightLineageMetadata{
                .identity =
                    WeightLineageIdentity{
                        .tenant_id = "tenant-a",
                        .name_space = "production",
                        .resource_id = "llama-70b",
                        .revision = "step-100",
                    },
                .lineage_metadata_generation = 1,
                .committed_weight_generation = 7,
            },
    };
    const auto bytes = struct_pack::serialize(upsert);
    WeightLineageUpsertOp decoded;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded, bytes));
    EXPECT_EQ(upsert, decoded);
}

TEST(OpLogTypesTest, WeightDeleteTombstonesRoundTrip) {
    WeightRevisionIdentity identity{
        .tenant_id = "tenant-a",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    WeightMetadataDeleteOp metadata_delete{
        .identity = identity,
        .metadata_generation = 9,
    };
    const auto metadata_bytes = struct_pack::serialize(metadata_delete);
    WeightMetadataDeleteOp decoded_metadata;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_metadata, metadata_bytes));
    EXPECT_EQ(metadata_delete, decoded_metadata);

    WeightLeaseDeleteOp lease_delete{
        .lease_id = 42,
        .identity = identity,
        .fenced_metadata_generation = 9,
    };
    const auto lease_bytes = struct_pack::serialize(lease_delete);
    WeightLeaseDeleteOp decoded_lease;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded_lease, lease_bytes));
    EXPECT_EQ(lease_delete, decoded_lease);
}

TEST(OpLogTypesTest, WeightLeaseAccessRoundTrips) {
    const WeightLeaseUpsertOp upsert{
        .lease =
            WeightRevisionLease{
                .lease_id = 42,
                .identity =
                    WeightRevisionIdentity{
                        .tenant_id = "tenant-a",
                        .name_space = "production",
                        .resource_id = "llama-70b",
                        .revision = "step-100",
                        .weight_generation = 7,
                    },
                .holder = "reader",
                .expires_at_ms = 1000,
                .fenced_metadata_generation = 9,
            },
        .last_accessed_at_ms = 500,
    };
    const auto bytes = struct_pack::serialize(upsert);
    WeightLeaseUpsertOp decoded;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded, bytes));
    EXPECT_EQ(upsert, decoded);
}

namespace {

struct LegacySegmentMountOp {
    std::string segment_name;
    std::string transport_endpoint;
    uint64_t capacity{0};
    bool is_memory_segment{false};
    std::string file_path;
    YLT_REFL(LegacySegmentMountOp, segment_name, transport_endpoint, capacity,
             is_memory_segment, file_path);
};

struct LegacySegmentUnmountOp {
    std::string transport_endpoint;
    YLT_REFL(LegacySegmentUnmountOp, transport_endpoint);
};

struct LegacySegmentUpdateOp {
    std::string segment_name;
    std::string transport_endpoint;
    uint64_t capacity{0};
    bool is_memory_segment{false};
    std::string file_path;
    YLT_REFL(LegacySegmentUpdateOp, segment_name, transport_endpoint, capacity,
             is_memory_segment, file_path);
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

TEST(OpLogTypesTest, SegmentOpsAndStandbySegmentInfoWireCompatibility) {
    EXPECT_EQ(struct_pack::get_type_code<SegmentMountOp>(),
              struct_pack::get_type_code<LegacySegmentMountOp>());
    EXPECT_EQ(struct_pack::get_type_code<SegmentUnmountOp>(),
              struct_pack::get_type_code<LegacySegmentUnmountOp>());
    EXPECT_EQ(struct_pack::get_type_code<SegmentUpdateOp>(),
              struct_pack::get_type_code<LegacySegmentUpdateOp>());
    EXPECT_EQ(struct_pack::get_type_code<StandbySegmentInfo>(),
              struct_pack::get_type_code<LegacyStandbySegmentInfo>());

    // Legacy -> Current reads absent segment_generation (value_or(0) == 0).
    LegacySegmentMountOp legacy_mount{"seg1", "10.0.0.1:10000", 4096, true, ""};
    SegmentMountOp decoded_mount;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(
                  decoded_mount, struct_pack::serialize(legacy_mount)));
    EXPECT_EQ("seg1", decoded_mount.segment_name);
    EXPECT_EQ("10.0.0.1:10000", decoded_mount.transport_endpoint);
    EXPECT_FALSE(decoded_mount.segment_generation.has_value());
    EXPECT_EQ(0u, decoded_mount.segment_generation.value_or(0));

    // Current -> Current preserves generation and Current -> Legacy succeeds.
    decoded_mount.segment_generation = 7;
    const auto mount_bytes = struct_pack::serialize(decoded_mount);
    SegmentMountOp roundtrip_mount;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(roundtrip_mount, mount_bytes));
    EXPECT_EQ(7u, roundtrip_mount.segment_generation.value_or(0));
    LegacySegmentMountOp old_mount_reader;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(old_mount_reader, mount_bytes));
    EXPECT_EQ("10.0.0.1:10000", old_mount_reader.transport_endpoint);

    LegacySegmentUnmountOp legacy_unmount{"10.0.0.1:10000"};
    SegmentUnmountOp decoded_unmount;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(
                  decoded_unmount, struct_pack::serialize(legacy_unmount)));
    EXPECT_EQ("10.0.0.1:10000", decoded_unmount.transport_endpoint);
    EXPECT_FALSE(decoded_unmount.segment_generation.has_value());

    decoded_unmount.segment_generation = 9;
    const auto unmount_bytes = struct_pack::serialize(decoded_unmount);
    SegmentUnmountOp roundtrip_unmount;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(roundtrip_unmount, unmount_bytes));
    EXPECT_EQ(9u, roundtrip_unmount.segment_generation.value_or(0));
    LegacySegmentUnmountOp old_unmount_reader;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(old_unmount_reader, unmount_bytes));
    EXPECT_EQ("10.0.0.1:10000", old_unmount_reader.transport_endpoint);

    SegmentUpdateOp update_op;
    update_op.segment_name = "seg1";
    update_op.transport_endpoint = "10.0.0.1:10000";
    update_op.capacity = 8192;
    update_op.is_memory_segment = true;
    update_op.segment_generation = 11;
    const auto update_bytes = struct_pack::serialize(update_op);
    SegmentUpdateOp roundtrip_update;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(roundtrip_update, update_bytes));
    EXPECT_EQ(11u, roundtrip_update.segment_generation.value_or(0));
    LegacySegmentUpdateOp old_update_reader;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(old_update_reader, update_bytes));
    EXPECT_EQ(8192u, old_update_reader.capacity);

    StandbySegmentInfo seg_info;
    seg_info.segment_name = "seg1";
    seg_info.transport_endpoint = "10.0.0.1:10000";
    seg_info.capacity = 4096;
    seg_info.is_memory_segment = true;
    seg_info.segment_generation = 13;
    const auto seg_bytes = struct_pack::serialize(seg_info);
    StandbySegmentInfo roundtrip_seg;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(roundtrip_seg, seg_bytes));
    EXPECT_EQ(13u, roundtrip_seg.segment_generation.value_or(0));
    LegacyStandbySegmentInfo old_seg_reader;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(old_seg_reader, seg_bytes));
    EXPECT_EQ("seg1", old_seg_reader.segment_name);
}

}  // namespace mooncake::test
