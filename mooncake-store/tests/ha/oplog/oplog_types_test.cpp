#include "ha/oplog/oplog_types.h"

#include <gtest/gtest.h>

#include "metadata_store.h"
#include "weight_management.h"

namespace mooncake::test {

TEST(OpLogTypesTest, GenerationAppendsAfterExistingNestedWireFields) {
    // Freeze the old nested shapes. Using today's Replica::Descriptor on both
    // sides would miss a collision with payload versions 1 through 5.
    struct OldMemory {
        AllocatedBuffer::Descriptor buffer;
        struct_pack::compatible<SegmentLocality, 1> locality;
    };
    struct OldReplica {
        ReplicaID id;
        std::variant<OldMemory, NoFDescriptor, DiskDescriptor,
                     LocalDiskDescriptor, DistributedFSDescriptor,
                     SharedKvDescriptor>
            data;
        ReplicaStatus status;
    };
    struct OldPayload {
        UUID client_id;
        uint64_t size;
        std::vector<OldReplica> replicas;
        struct_pack::compatible<std::string, 1> group;
        struct_pack::compatible<ObjectDataType, 1> type;
        struct_pack::compatible<bool, 1> pinned;
        struct_pack::compatible<std::string, 2> session;
        struct_pack::compatible<uint64_t, 3> checksum;
        struct_pack::compatible<std::string, 4> affinity;
        struct_pack::compatible<KVCacheKind, 5> kind;
    };
    OldMemory memory{{1024, 8192, "tcp", "ep"}, SegmentLocality{1, {"hca"}}};
    OldPayload old{{3, 4},
                   1024,
                   {{7, memory, ReplicaStatus::COMPLETE}},
                   "group",
                   ObjectDataType::KVCACHE,
                   true,
                   "session",
                   42,
                   "affinity",
                   KVCacheKind::SWA};
    auto current =
        struct_pack::deserialize<MetadataPayload>(struct_pack::serialize(old));
    ASSERT_TRUE(current);
    ASSERT_EQ(1u, current->replicas.size());
    auto& descriptor = current->replicas.front().get_memory_descriptor();
    EXPECT_FALSE(descriptor.segment_generation);
    descriptor.segment_generation = 17;
    auto reader =
        struct_pack::deserialize<OldPayload>(struct_pack::serialize(*current));
    ASSERT_TRUE(reader);
    EXPECT_EQ(struct_pack::serialize(old), struct_pack::serialize(*reader));

    StandbySnapshot snapshot;
    snapshot.objects.push_back(
        {"default", "key", current->ToStandbyMetadata()});
    snapshot.segment_history.emplace().Retire(16);
    auto restored = struct_pack::deserialize<StandbySnapshot>(
        struct_pack::serialize(snapshot));
    ASSERT_TRUE(restored);
    ASSERT_TRUE(restored->segment_history);
    EXPECT_TRUE(restored->segment_history->IsRetired(16));
    const auto& meta = restored->objects.at(0).metadata;
    EXPECT_EQ(meta.kv_cache_kind, KVCacheKind::SWA);
    EXPECT_EQ(meta.replicas.at(0).get_memory_descriptor().segment_generation,
              17u);
}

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

}  // namespace mooncake::test
