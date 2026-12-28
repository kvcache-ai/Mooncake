#include "ha/persistence/metadata_persistence_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "ha/persistence/in_memory_persistence_driver.h"

namespace mooncake {
namespace ha {
namespace persistence {
namespace {

void AppendProtoVarint(std::string& out, uint64_t value) {
    while (value >= 0x80) {
        out.push_back(static_cast<char>((value & 0x7Fu) | 0x80u));
        value >>= 7;
    }
    out.push_back(static_cast<char>(value));
}

void AppendUnknownStringField(std::string& out, uint32_t field_number,
                              std::string_view value) {
    AppendProtoVarint(out, (static_cast<uint64_t>(field_number) << 3) | 2u);
    AppendProtoVarint(out, value.size());
    out.append(value.data(), value.size());
}

void AppendUnknownVarintField(std::string& out, uint32_t field_number,
                              uint64_t value) {
    AppendProtoVarint(out, (static_cast<uint64_t>(field_number) << 3) | 0u);
    AppendProtoVarint(out, value);
}

PersistedObject MakeRichObject() {
    PersistedObject obj;
    obj.owner_client = UUID{111, 222};
    obj.size = 65536;
    obj.write_epoch = 7;
    obj.created_at_ms = 1700000000123ULL;

    obj.meta.data_type = ObjectDataType::KVCACHE;
    obj.meta.kv_cache_kind = KVCacheKind::MLA;
    obj.meta.hard_pinned = true;
    obj.meta.checksum = 0xDEADBEEFCAFEBABEULL;
    obj.meta.group_id = "grp-42";
    obj.meta.session_id = "sess-99";
    obj.meta.residency_affinity_id = "rack-a";
    obj.meta.extensions["custom_ext"] = std::string("\x01\x02\x03", 3);

    obj.replicas.push_back(PersistedReplica{
        .id = 1,
        .status = ReplicaStatus::COMPLETE,
        .location =
            PersistedMemoryLocation{
                .size = 65536,
                .address = 0x7F00100000ULL,
                .protocol = "rdma",
                .endpoint = "10.0.0.1:12345",
            },
        .unknown_fields = {},
    });
    obj.replicas.push_back(PersistedReplica{
        .id = 2,
        .status = ReplicaStatus::COMPLETE,
        .location =
            PersistedNofLocation{
                .size = 65536,
                .address = 0x400000ULL,
                .protocol = "nvmeof",
                .endpoint = "10.0.0.2:4420",
            },
        .unknown_fields = {},
    });
    obj.replicas.push_back(PersistedReplica{
        .id = 3,
        .status = ReplicaStatus::COMPLETE,
        .location =
            PersistedDiskLocation{.path = "/mnt/disk/obj3", .size = 65536},
        .unknown_fields = {},
    });
    obj.replicas.push_back(PersistedReplica{
        .id = 4,
        .status = ReplicaStatus::COMPLETE,
        .location =
            PersistedLocalDiskLocation{
                .client_id = UUID{333, 444},
                .size = 65536,
                .endpoint = "10.0.0.3:50001",
            },
        .unknown_fields = {},
    });
    obj.replicas.push_back(PersistedReplica{
        .id = 5,
        .status = ReplicaStatus::COMPLETE,
        .location =
            PersistedDfsLocation{
                .path = "/dfs/bucket/001",
                .offset = 4096,
                .size = 65536,
                .aligned_size = 65536,
                .shard_idx = 3,
            },
        .unknown_fields = {},
    });
    obj.replicas.push_back(PersistedReplica{
        .id = 6,
        .status = ReplicaStatus::COMPLETE,
        .location =
            PersistedSharedKvLocation{
                .size = 65536,
                .allocation_id = 987654321ULL,
            },
        .unknown_fields = {},
    });
    return obj;
}

TEST(MetadataPersistenceStoreTest, AllEntitiesRoundTripAndDelete) {
    auto driver = std::make_shared<InMemoryPersistenceDriver>();
    MetadataPersistenceStore store(driver);

    ASSERT_EQ(store.OpenAndFence(7), ErrorCode::OK);
    EXPECT_EQ(store.ActiveEpoch(), 7u);
    ASSERT_TRUE(store.ActiveSchemaMeta().has_value());
    EXPECT_EQ(store.ActiveSchemaMeta()->schema_version,
              kCurrentPersistenceSchemaVersion);

    PersistedObject rich = MakeRichObject();
    PersistedSegmentAlloc alloc{
        .offset = 0x10000,
        .size = 65536,
        .replica_id = 1,
        .tenant_id = "tenant-a",
        .key = "kv/block/1",
        .hard_pinned = true,
        .multi_replica = true,
        .unknown_fields = {},
    };
    std::vector<ObjectPutMutation> puts = {
        ObjectPutMutation{
            .tenant_id = "tenant-a",
            .key = "kv/block/1",
            .object = rich,
            .allocs = {SegmentAllocMutation{.seg_id = "seg-0", .alloc = alloc}},
        },
    };
    ASSERT_EQ(store.BatchPutObjects(puts), ErrorCode::OK);

    // Default envelope omits checksum.
    auto raw_blob = driver->GetRawObjectBlob("tenant-a", "kv/block/1");
    ASSERT_TRUE(raw_blob.has_value());
    auto env = DecodeRecordEnvelope(*raw_blob, RecordType::kObject);
    ASSERT_TRUE(env.has_value());
    EXPECT_FALSE(env->has_checksum());

    std::vector<ObjectKeyRef> get_keys = {
        {"tenant-a", "kv/block/1"},
        {"tenant-a", "missing"},
    };
    auto loaded = store.BatchGetObjects(get_keys);
    ASSERT_TRUE(loaded.has_value());
    ASSERT_EQ(loaded->size(), 2u);
    EXPECT_EQ(*(*loaded)[0], rich);
    EXPECT_FALSE((*loaded)[1].has_value());

    std::vector<PersistedSegmentAlloc> scanned;
    ASSERT_EQ(
        store.ScanSegmentAllocations("seg-0",
                                     [&](PersistedSegmentAlloc&& item) {
                                         scanned.push_back(std::move(item));
                                         return true;
                                     }),
        ErrorCode::OK);
    ASSERT_EQ(scanned.size(), 1u);
    EXPECT_EQ(scanned[0], alloc);

    // Full delete clears both object and segment allocation.
    std::vector<ObjectDeleteMutation> full_del = {
        ObjectDeleteMutation{
            .tenant_id = "tenant-a",
            .key = "kv/block/1",
            .updated_object = std::nullopt,
            .removed_allocs = {SegmentAllocKey{"seg-0", 0x10000}},
        },
    };
    ASSERT_EQ(store.BatchDeleteObjects(full_del), ErrorCode::OK);
    auto after_del = store.BatchGetObjects(get_keys);
    ASSERT_TRUE(after_del.has_value());
    EXPECT_FALSE((*after_del)[0].has_value());

    // Segment control-plane CRUD.
    PersistedSegment seg{
        .segment_id = UUID{10, 20},
        .name = "node-1:seg-0",
        .base = 0x100000000ULL,
        .size = 1ULL << 30,
        .te_endpoint = "10.0.0.1:12345",
        .protocol = "rdma",
        .host_id = "host-1",
        .owner_client = UUID{111, 222},
        .mounted_epoch = 7,
        .mounted_at_ms = 1700000000500ULL,
        .unknown_fields = {},
    };
    std::vector<std::pair<std::string, PersistedSegment>> segs = {
        {"seg-0", seg},
    };
    ASSERT_EQ(store.UpsertSegments(segs), ErrorCode::OK);
    auto loaded_segs = store.LoadAllSegments();
    ASSERT_TRUE(loaded_segs.has_value());
    ASSERT_EQ(loaded_segs->size(), 1u);
    EXPECT_EQ((*loaded_segs)[0].second, seg);

    std::vector<std::string_view> del_segs = {"seg-0"};
    ASSERT_EQ(store.DeleteSegments(del_segs), ErrorCode::OK);
    auto after_del_segs = store.LoadAllSegments();
    ASSERT_TRUE(after_del_segs.has_value());
    EXPECT_TRUE(after_del_segs->empty());
}

TEST(MetadataPersistenceStoreTest,
     RollbackUnknownFieldsPreservedAcrossReadModifyWrite) {
    auto driver = std::make_shared<InMemoryPersistenceDriver>();
    auto codec = CreateProtobufMetadataCodec();
    MetadataPersistenceStore store(driver, MetadataPersistenceStoreOptions{},
                                   codec);
    ASSERT_EQ(store.OpenAndFence(1), ErrorCode::OK);

    // Simulate a v2 writer with unknown Protobuf fields and a future enum.
    PersistedObject base = MakeRichObject();
    base.meta.data_type = static_cast<ObjectDataType>(42);
    base.meta.kv_cache_kind = static_cast<KVCacheKind>(42);
    auto v1_encoded = codec->EncodeObject(base);
    ASSERT_TRUE(v1_encoded.has_value());
    auto env = DecodeRecordEnvelope(*v1_encoded, RecordType::kObject);
    ASSERT_TRUE(env.has_value());

    std::string v2_payload(env->payload.data(), env->payload.size());
    AppendUnknownStringField(v2_payload, 99, "v2-rollback-safe-token");
    AppendUnknownVarintField(v2_payload, 98, 424242ULL);
    driver->PutRawObjectBlobForTest(
        "t1", "k-v2", EncodeRecordEnvelope(RecordType::kObject, v2_payload));

    std::vector<ObjectKeyRef> keys = {{"t1", "k-v2"}};
    auto fetched = store.BatchGetObjects(keys);
    ASSERT_TRUE(fetched.has_value());
    PersistedObject modified = *(*fetched)[0];
    EXPECT_FALSE(modified.unknown_fields.empty());

    // Partial replica update preserves unknown fields and open enum values.
    modified.size = 32768;
    modified.replicas.pop_back();
    std::vector<ObjectDeleteMutation> partial = {
        ObjectDeleteMutation{
            .tenant_id = "t1",
            .key = "k-v2",
            .updated_object = modified,
            .removed_allocs = {},
        },
    };
    ASSERT_EQ(store.BatchDeleteObjects(partial), ErrorCode::OK);

    auto rewritten_raw = driver->GetRawObjectBlob("t1", "k-v2");
    ASSERT_TRUE(rewritten_raw.has_value());
    auto rewritten_env =
        DecodeRecordEnvelope(*rewritten_raw, RecordType::kObject);
    ASSERT_TRUE(rewritten_env.has_value());
    EXPECT_NE(rewritten_env->payload.find("v2-rollback-safe-token"),
              std::string_view::npos);

    auto roundtrip = codec->DecodeObject(*rewritten_raw);
    ASSERT_TRUE(roundtrip.has_value());
    EXPECT_EQ(roundtrip->size, 32768u);
    EXPECT_EQ(roundtrip->replicas.size(), base.replicas.size() - 1);
    EXPECT_EQ(roundtrip->unknown_fields, modified.unknown_fields);
    EXPECT_EQ(static_cast<uint8_t>(roundtrip->meta.data_type), 42u);
    EXPECT_EQ(static_cast<uint8_t>(roundtrip->meta.kv_cache_kind), 42u);
}

TEST(MetadataPersistenceStoreTest,
     SchemaIncompatibilityAndEpochFencingEnforcement) {
    // 1. Incompatible older binary fails fast BEFORE fencing the backend epoch.
    auto schema_driver = std::make_shared<InMemoryPersistenceDriver>();
    auto codec = CreateProtobufMetadataCodec();
    MetadataPersistenceStore v2_store(
        schema_driver,
        MetadataPersistenceStoreOptions{.supported_schema_version = 2}, codec);
    ASSERT_EQ(schema_driver->FenceEpoch(1), ErrorCode::OK);
    SchemaMeta newer_schema{
        .schema_version = 2,
        .min_reader_version = 2,
        .write_format_version = 2,
        .updated_epoch = 1,
        .updated_at_ms = 123456,
        .feature_flags = {},
    };
    auto encoded = codec->EncodeSchemaMeta(newer_schema);
    ASSERT_TRUE(encoded.has_value());
    ASSERT_EQ(schema_driver->PutSchemaMeta(1, *encoded), ErrorCode::OK);

    MetadataPersistenceStore v1_store(
        schema_driver,
        MetadataPersistenceStoreOptions{.supported_schema_version = 1});
    EXPECT_EQ(v1_store.OpenAndFence(2), ErrorCode::SCHEMA_INCOMPATIBLE);
    EXPECT_EQ(v1_store.ActiveEpoch(), 0u);
    EXPECT_EQ(schema_driver->FencedEpochForTest(), 1u);
    EXPECT_EQ(v2_store.OpenAndFence(2), ErrorCode::OK);

    // 2. Unfenced driver requires explicit allow_client_side_fencing_only.
    auto unfenced = std::make_shared<InMemoryPersistenceDriver>(
        /*server_side_epoch_fence=*/false);
    MetadataPersistenceStore strict_store(unfenced);
    EXPECT_EQ(strict_store.OpenAndFence(1),
              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    MetadataPersistenceStore opted_in(
        unfenced, MetadataPersistenceStoreOptions{
                      .allow_client_side_fencing_only = true});
    EXPECT_EQ(opted_in.OpenAndFence(1), ErrorCode::OK);

    // 3. Superseded leader writes are fenced with STALE_EPOCH.
    auto shared_driver = std::make_shared<InMemoryPersistenceDriver>();
    MetadataPersistenceStore leader1(shared_driver);
    MetadataPersistenceStore leader2(shared_driver);
    ASSERT_EQ(leader1.OpenAndFence(10), ErrorCode::OK);
    ASSERT_EQ(leader2.OpenAndFence(11), ErrorCode::OK);

    std::vector<ObjectPutMutation> puts = {
        ObjectPutMutation{
            .tenant_id = "default",
            .key = "k1",
            .object = MakeRichObject(),
            .allocs = {},
        },
    };
    EXPECT_EQ(leader1.BatchPutObjects(puts), ErrorCode::STALE_EPOCH);
    EXPECT_EQ(leader1.DeleteSegmentAllocations("seg-0"),
              ErrorCode::STALE_EPOCH);
    EXPECT_EQ(leader2.BatchPutObjects(puts), ErrorCode::OK);
}

TEST(MetadataPersistenceStoreTest,
     OptionalChecksumAndCorruptedScanPropagation) {
    auto driver = std::make_shared<InMemoryPersistenceDriver>();
    MetadataPersistenceStore store(
        driver, MetadataPersistenceStoreOptions{
                    .envelope_options = {.enable_checksum = true}});
    ASSERT_EQ(store.OpenAndFence(1), ErrorCode::OK);

    std::vector<ObjectPutMutation> puts = {
        ObjectPutMutation{
            .tenant_id = "t",
            .key = "k-crc",
            .object = MakeRichObject(),
            .allocs = {},
        },
    };
    ASSERT_EQ(store.BatchPutObjects(puts), ErrorCode::OK);

    auto raw = driver->GetRawObjectBlob("t", "k-crc");
    ASSERT_TRUE(raw.has_value());
    (*raw)[kEnvelopeHeaderSize] ^= 0x40;
    driver->PutRawObjectBlobForTest("t", "k-crc", *raw);

    std::vector<ObjectKeyRef> keys = {{"t", "k-crc"}};
    auto res = store.BatchGetObjects(keys);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::CHECKSUM_MISMATCH);

    driver->PutRawSegmentAllocBlobForTest("seg-bad", 4096, "not-an-envelope");
    EXPECT_EQ(store.ScanSegmentAllocations(
                  "seg-bad", [](PersistedSegmentAlloc&&) { return true; }),
              ErrorCode::CORRUPTED_DATA);
}

TEST(PersistenceDriverRegistryTest, RegistersCreatesAndRejectsDuplicates) {
    static std::atomic<uint64_t> run_counter{0};
    auto& registry = PersistenceDriverRegistry::Instance();
    EXPECT_FALSE(registry.Register("", [](const DriverConfig&) {
        return std::make_unique<InMemoryPersistenceDriver>();
    }));
    EXPECT_FALSE(registry.Register("null_factory", nullptr));

    const std::string name =
        "test_custom_kv_driver_" +
        std::to_string(run_counter.fetch_add(1, std::memory_order_relaxed));
    ASSERT_TRUE(registry.Register(name, [](const DriverConfig&) {
        return std::make_unique<InMemoryPersistenceDriver>();
    }));
    EXPECT_FALSE(registry.Register(name, [](const DriverConfig&) {
        return std::make_unique<InMemoryPersistenceDriver>();
    }));
    EXPECT_TRUE(registry.Has(name));
    ASSERT_TRUE(registry.Create(name, DriverConfig{}).has_value());

    EXPECT_FALSE(registry.Has("does_not_exist"));
    EXPECT_EQ(registry.Create("does_not_exist", DriverConfig{}).error(),
              ErrorCode::INVALID_PARAMS);
}

}  // namespace
}  // namespace persistence
}  // namespace ha
}  // namespace mooncake
