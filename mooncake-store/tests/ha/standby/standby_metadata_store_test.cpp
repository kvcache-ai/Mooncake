#include "ha/standby_metadata_store.h"

#include <gtest/gtest.h>
#include <limits>

#include "ha/oplog/oplog_applier.h"
#include "ha/standby_controller.h"

#include <atomic>
#include <chrono>
#include <future>
#include <set>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace mooncake::test {
namespace {

StandbyObjectMetadata MakeMetadata(uint64_t size) {
    StandbyObjectMetadata metadata;
    metadata.size = size;
    return metadata;
}

}  // namespace

static_assert(
    std::is_move_constructible_v<StandbyMetadataStore::ScopedSnapshotReader>);
static_assert(
    !std::is_copy_constructible_v<StandbyMetadataStore::ScopedSnapshotReader>);

TEST(StandbyMetadataStoreTest, EmptySnapshotCompletesWithoutObjects) {
    StandbyMetadataStore store;
    auto reader = store.OpenSnapshotReader();
    std::vector<StandbyObjectEntry> chunk;

    ASSERT_TRUE(reader.NextChunk(2, chunk));
    EXPECT_TRUE(chunk.empty());
    EXPECT_TRUE(reader.done());
}

TEST(StandbyMetadataStoreTest, CopiesMultipleTenantsAcrossBoundedChunks) {
    StandbyMetadataStore store;
    store.PutObject("tenant-a", "a1", MakeMetadata(1));
    store.PutObject("tenant-a", "a2", MakeMetadata(2));
    store.PutObject("tenant-b", "b1", MakeMetadata(3));
    store.PutObject("tenant-b", "b2", MakeMetadata(4));
    store.PutObject("tenant-c", "c1", MakeMetadata(5));

    std::set<std::pair<std::string, std::string>> copied;
    {
        auto reader = store.OpenSnapshotReader();
        while (!reader.done()) {
            std::vector<StandbyObjectEntry> chunk;
            ASSERT_TRUE(reader.NextChunk(2, chunk));
            ASSERT_LE(chunk.size(), 2u);
            for (const auto& entry : chunk) {
                EXPECT_TRUE(copied.emplace(entry.tenant_id, entry.key).second);
            }
        }
    }

    EXPECT_EQ(5u, copied.size());
    EXPECT_EQ(5u, store.GetKeyCount());
}

TEST(StandbyMetadataStoreTest, RejectsZeroSizedChunkWithoutAdvancing) {
    StandbyMetadataStore store;
    store.PutObject("tenant", "key", MakeMetadata(1));
    auto reader = store.OpenSnapshotReader();
    std::vector<StandbyObjectEntry> chunk;

    EXPECT_FALSE(reader.NextChunk(0, chunk));
    EXPECT_TRUE(chunk.empty());
    EXPECT_FALSE(reader.done());
}

TEST(StandbyMetadataStoreTest,
     ScopedSnapshotReaderBlocksConcurrentMutationUntilRelease) {
    StandbyMetadataStore store;
    store.PutObject("tenant", "k1", MakeMetadata(10));
    store.PutObject("tenant", "k2", MakeMetadata(20));
    store.PutSegment({.segment_name = "seg-1",
                      .transport_endpoint = "127.0.0.1:9001",
                      .capacity = 1024,
                      .is_memory_segment = true,
                      .file_path = ""});

    std::promise<void> writer_started;
    std::promise<void> writer_finished;
    auto writer_finished_future = writer_finished.get_future();
    std::thread writer;
    struct ThreadJoinGuard {
        std::thread& thread;
        ~ThreadJoinGuard() {
            if (thread.joinable()) {
                thread.join();
            }
        }
    } writer_guard{writer};

    {
        auto reader = store.OpenSnapshotReader();
        writer = std::thread([&] {
            writer_started.set_value();
            store.PutObject("tenant", "k3", MakeMetadata(30));
            store.RemoveSegment("127.0.0.1:9001");
            writer_finished.set_value();
        });
        ASSERT_EQ(
            std::future_status::ready,
            writer_started.get_future().wait_for(std::chrono::seconds(5)));

        // Read complete snapshot while writer thread is waiting on the write
        // lock. The snapshot must remain frozen and never observe k3 or the
        // segment removal.
        const auto segments = reader.Segments();
        ASSERT_EQ(1u, segments.size());
        EXPECT_EQ("seg-1", segments[0].segment_name);

        std::set<std::string> seen_keys;
        while (!reader.done()) {
            std::vector<StandbyObjectEntry> chunk;
            ASSERT_TRUE(reader.NextChunk(1, chunk));
            for (const auto& entry : chunk) {
                seen_keys.insert(entry.key);
            }
        }
        EXPECT_EQ((std::set<std::string>{"k1", "k2"}), seen_keys);
        EXPECT_EQ(
            std::future_status::timeout,
            writer_finished_future.wait_for(std::chrono::milliseconds(10)));
    }

    ASSERT_EQ(std::future_status::ready,
              writer_finished_future.wait_for(std::chrono::seconds(5)));
    writer.join();
    EXPECT_TRUE(store.GetObject("tenant", "k3").has_value());
    EXPECT_TRUE(store.OpenSnapshotReader().Segments().empty());
}

TEST(StandbyMetadataStoreTest, RestoreSegmentsIsAtomicUnderConcurrentReads) {
    StandbyMetadataStore store;
    const std::vector<StandbySegmentInfo> set_a{
        {.segment_name = "a1",
         .transport_endpoint = "10.0.0.1:1001",
         .capacity = 1024,
         .is_memory_segment = true},
        {.segment_name = "a2",
         .transport_endpoint = "10.0.0.2:1002",
         .capacity = 1024,
         .is_memory_segment = true},
    };
    const std::vector<StandbySegmentInfo> set_b{
        {.segment_name = "b1",
         .transport_endpoint = "10.0.0.3:1003",
         .capacity = 2048,
         .is_memory_segment = true},
        {.segment_name = "b2",
         .transport_endpoint = "10.0.0.4:1004",
         .capacity = 2048,
         .is_memory_segment = true},
    };
    ASSERT_TRUE(store.Restore(set_a));

    std::atomic<bool> stop{false};
    std::atomic<bool> saw_torn{false};
    std::thread reader([&] {
        while (!stop.load(std::memory_order_acquire)) {
            const auto segments = store.OpenSnapshotReader().Segments();
            if (segments.size() != 2) {
                saw_torn.store(true, std::memory_order_release);
                break;
            }
            const bool all_a = (segments[0].segment_name[0] == 'a' &&
                                segments[1].segment_name[0] == 'a');
            const bool all_b = (segments[0].segment_name[0] == 'b' &&
                                segments[1].segment_name[0] == 'b');
            if (!all_a && !all_b) {
                saw_torn.store(true, std::memory_order_release);
                break;
            }
        }
    });
    struct ReaderGuard {
        std::atomic<bool>& stop_flag;
        std::thread& thread;
        ~ReaderGuard() {
            stop_flag.store(true, std::memory_order_release);
            if (thread.joinable()) {
                thread.join();
            }
        }
    } reader_guard{stop, reader};

    for (int i = 0; i < 200; ++i) {
        ASSERT_TRUE(store.Restore((i % 2 == 0) ? set_b : set_a));
    }
    stop.store(true, std::memory_order_release);
    reader.join();
    EXPECT_FALSE(saw_torn.load(std::memory_order_acquire));
}

TEST(StandbyMetadataStoreTest,
     RestoreSegmentsRejectsEmptyOrDuplicateEndpointsWithoutMutation) {
    StandbyMetadataStore store;
    const std::vector<StandbySegmentInfo> baseline{
        {.segment_name = "seg-1",
         .transport_endpoint = "10.0.0.1:1001",
         .capacity = 1024,
         .is_memory_segment = true},
    };
    ASSERT_TRUE(store.Restore(baseline));

    EXPECT_FALSE(store.Restore(std::vector<StandbySegmentInfo>{
        {.segment_name = "seg-good",
         .transport_endpoint = "10.0.0.2:1002",
         .capacity = 2048,
         .is_memory_segment = true},
        {.segment_name = "seg-empty-endpoint",
         .transport_endpoint = "",
         .capacity = 2048,
         .is_memory_segment = true},
    }));
    EXPECT_FALSE(store.Restore(std::vector<StandbySegmentInfo>{
        {.segment_name = "seg-dup-1",
         .transport_endpoint = "10.0.0.3:1003",
         .capacity = 2048,
         .is_memory_segment = true},
        {.segment_name = "seg-dup-2",
         .transport_endpoint = "10.0.0.3:1003",
         .capacity = 4096,
         .is_memory_segment = true},
    }));

    const auto current = store.OpenSnapshotReader().Segments();
    ASSERT_EQ(1u, current.size());
    EXPECT_EQ("seg-1", current[0].segment_name);
    EXPECT_EQ("10.0.0.1:1001", current[0].transport_endpoint);
}

TEST(StandbyMetadataStoreTest,
     RestoreObjectChunkRollsBackIntraAndCrossChunkDuplicates) {
    StandbyMetadataStore store;
    const std::vector<StandbyObjectEntry> initial{
        {"tenant", "key", MakeMetadata(1)}};
    ASSERT_TRUE(store.RestoreObjectChunk(initial));

    // Cross-chunk duplicate after inserting into both a new tenant and an
    // existing tenant must roll back completely (including the new tenant map).
    std::vector<StandbyObjectEntry> cross_dup{
        {"new-tenant", "orphan", MakeMetadata(5)},
        {"tenant", "fresh", MakeMetadata(3)},
        {"tenant", "key", MakeMetadata(2)},
    };
    EXPECT_FALSE(store.RestoreObjectChunk(std::move(cross_dup)));
    EXPECT_FALSE(store.GetObject("new-tenant", "orphan").has_value());
    EXPECT_FALSE(store.GetObject("tenant", "fresh").has_value());
    EXPECT_EQ(1u, store.GetKeyCount());

    // Intra-chunk duplicate (including normalized default tenant alias) via
    // copied input must also roll back atomically.
    const std::vector<StandbyObjectEntry> intra_dup{
        {"new-tenant", "k1", MakeMetadata(7)},
        {"", "same-key", MakeMetadata(8)},
        {"default", "same-key", MakeMetadata(9)},
    };
    EXPECT_FALSE(store.RestoreObjectChunk(intra_dup));
    EXPECT_FALSE(store.GetObject("new-tenant", "k1").has_value());
    EXPECT_FALSE(store.GetObject("default", "same-key").has_value());
    EXPECT_EQ(1u, store.GetKeyCount());

    // Verify no empty tenant map leaked into snapshot iteration.
    auto reader = store.OpenSnapshotReader();
    std::vector<StandbyObjectEntry> drained;
    ASSERT_TRUE(reader.NextChunk(10, drained));
    ASSERT_EQ(1u, drained.size());
    EXPECT_EQ("key", drained[0].key);
    EXPECT_EQ(1u, drained[0].metadata.size);
    EXPECT_TRUE(reader.done());
}

TEST(StandbyMetadataStoreTest, WeightMetadataSnapshotRoundTripsCompleteState) {
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    const WeightMetadataSnapshot snapshot{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest =
                WeightManifestReference{
                    .manifest_key =
                        "weights/production/llama-70b/step-100/7/manifest",
                    .manifest_sha256 = std::string(64, 'a'),
                    .payload_group_id = MakeWeightPayloadGroupId(identity),
                    .payload_keys_sha256 = std::string(64, 'b'),
                    .payload_count = 1,
                    .logical_bytes = 1024,
                },
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .operation_id = 3,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 4,
            .created_at_ms = 100,
            .updated_at_ms = 200,
            .last_accessed_at_ms = 150,
        }},
        .leases = {WeightRevisionLease{
            .lease_id = 5,
            .identity = identity,
            .holder = "worker-0",
            .expires_at_ms = 300,
            .fenced_metadata_generation = 2,
        }},
        .operations = {WeightResidencyOperation{
            .operation_id = 3,
            .identity = identity,
            .kind = WeightOperationKind::MIGRATING,
            .target_residency = WeightResidencyState::COLD,
            .fenced_metadata_generation = 4,
            .started_at_ms = 150,
            .updated_at_ms = 200,
            .processed_units = 0,
            .total_units = 1,
            .processed_bytes = 0,
            .total_bytes = 1024,
            .cursor = {},
            .message = {},
        }},
        .next_lease_id = 6,
        .next_operation_id = 4,
    };

    StandbyMetadataStore store;
    ASSERT_TRUE(store.Restore(snapshot));
    EXPECT_EQ(snapshot, store.OpenSnapshotReader().WeightMetadata());
}

TEST(StandbyMetadataStoreTest,
     RejectsInvalidWeightMetadataStoreWithoutMutation) {
    StandbyMetadataStore store;
    const WeightMetadataSnapshot empty;
    ASSERT_TRUE(store.Restore(empty));

    WeightMetadataSnapshot invalid;
    invalid.next_lease_id = 0;
    EXPECT_FALSE(store.Restore(invalid));
    EXPECT_EQ(empty, store.OpenSnapshotReader().WeightMetadata());
}

TEST(StandbyMetadataStoreTest, LineageSnapshotReplacementAndClear) {
    const WeightRevisionIdentity base{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto target = base;
    target.weight_generation = 8;
    WeightMetadataSnapshot snapshot;
    snapshot.lineages = std::vector<WeightLineageMetadata>{{
        .identity = ToWeightLineageIdentity(base),
        .lineage_metadata_generation = 1,
        .committed_weight_generation = 7,
        .latest_claim =
            WeightUpsertClaim{
                .request_id = "request-1",
                .base_identity = base,
                .target_identity = target,
                .mode = WeightUpsertMode::PUT_FIRST,
                .phase = WeightUpsertPhase::PREPARING_TARGET,
                .expected_base_metadata_generation = 2,
                .import =
                    WeightUpsertImportSummary{
                        .payload_group_id = MakeWeightPayloadGroupId(target),
                        .expected_payload_count = 1,
                        .expected_logical_bytes = 1024,
                        .policy =
                            WeightStoragePolicy{
                                .preferred_residency =
                                    WeightResidencyState::HOT,
                                .migration_mode = WeightMigrationMode::MANUAL},
                        .affinity_summary =
                            WeightAffinitySummary{
                                .affinity_count = 1,
                                .affinity_digest = std::string(64, 'c')}},
                .created_at_ms = 100,
                .updated_at_ms = 100},
    }};
    ASSERT_TRUE(ValidateWeightMetadataSnapshot(snapshot));
    StandbyMetadataStore store;
    ASSERT_TRUE(store.Restore(snapshot));
    EXPECT_EQ(snapshot, store.OpenSnapshotReader().WeightMetadata());

    auto invalid = snapshot;
    invalid.lineages.value().front().lineage_metadata_generation = 0;
    EXPECT_FALSE(store.Restore(invalid));
    EXPECT_EQ(snapshot, store.OpenSnapshotReader().WeightMetadata());

    const WeightMetadataSnapshot empty;
    ASSERT_TRUE(store.Restore(empty));
    EXPECT_EQ(empty, store.OpenSnapshotReader().WeightMetadata());
    ASSERT_TRUE(store.Restore(snapshot));
    store.Clear();
    EXPECT_EQ(empty, store.OpenSnapshotReader().WeightMetadata());
}

}  // namespace mooncake::test

namespace mooncake {
namespace {

ObjectReplicaTarget Target() {
    return {"s3", "http://localhost:9000", "objects", "us-east-1", "test/",
            true};
}

ObjectUploadRecord Upload() {
    return {Target(),
            "default",
            "key",
            {1, 2},
            7,
            {"attempt-7", 1024},
            ObjectUploadPhase::AUTHORIZED,
            0,
            false};
}

TEST(ObjectReplicaStateTest, CommitAndRetirementShareTheRecoveryAuthority) {
    StandbyMetadataStore store;
    auto record = Upload();
    ObjectReplicaMutation prepare{Target(), {record}, {}, {}, false};
    ASSERT_TRUE(store.Apply("", "key", prepare));
    EXPECT_FALSE(store.GetObject("default", "key").has_value());

    MetadataPayload payload;
    payload.client_id = record.writer;
    payload.size = record.object.object_size;
    Replica::Descriptor replica;
    replica.descriptor_variant = DiskDescriptor{"existing-disk", payload.size};
    payload.replicas = {replica};
    payload.replicas[0].id = record.replica_id;
    record.phase = ObjectUploadPhase::UPLOADED;
    record.upload_finished = true;
    ObjectReplicaMutation commit{Target(),
                                 {record},
                                 {},
                                 struct_pack::serialize<std::string>(payload),
                                 false};
    ASSERT_TRUE(store.Apply("default", "key", commit));
    const auto recovered = store.GetObject("default", "key");
    ASSERT_TRUE(recovered);
    EXPECT_TRUE(recovered->replicas[0].is_disk_replica());

    // The existing logical REMOVE must not erase upload/cleanup obligations.
    ASSERT_TRUE(store.RemoveObject("default", "key"));
    EXPECT_EQ(store.OpenSnapshotReader().ObjectReplicas().records.size(), 1);
    record.phase = ObjectUploadPhase::RETIRED;
    record.not_before_ms = 100;
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{Target(), {record}, {}, {}, false}));
    EXPECT_FALSE(store.GetObject("default", "key").has_value());
}

TEST(ObjectReplicaStateTest, RejectsInvalidRecordsWithoutChangingState) {
    StandbyMetadataStore store;
    const auto original = Upload();
    auto other = original;
    other.object.object_key = "second-name";
    EXPECT_FALSE(store.Apply(
        "default", "key",
        ObjectReplicaMutation{Target(), {original, other}, {}, {}, false}));
    EXPECT_FALSE(store.HasObjectReplicaState());
    ASSERT_TRUE(store.Apply(
        "default", "key",
        ObjectReplicaMutation{Target(), {original}, {}, {}, false}));
    auto wrong_size = original;
    wrong_size.object.object_size++;
    auto wrong_id = original;
    wrong_id.replica_id++;
    auto unfinished = original;
    unfinished.phase = ObjectUploadPhase::UPLOADED;
    for (const auto& invalid : {other, wrong_size, wrong_id, unfinished}) {
        EXPECT_FALSE(store.Apply(
            "default", "key",
            ObjectReplicaMutation{Target(), {invalid}, {}, {}, false}));
    }
    auto retired = original;
    retired.phase = ObjectUploadPhase::RETIRED;
    retired.not_before_ms = 100;
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{Target(), {retired}, {}, {}, false}));
    EXPECT_FALSE(store.Apply(
        "default", "key",
        ObjectReplicaMutation{Target(), {original}, {}, {}, false}));
    auto target = Target();
    target.bucket = "another-bucket";
    EXPECT_FALSE(store.Apply(
        "default", "key",
        ObjectReplicaMutation{target, {}, {"attempt-7"}, {}, false}));
    const auto snapshot = store.OpenSnapshotReader().ObjectReplicas();
    ASSERT_EQ(snapshot.records.size(), 1);
    EXPECT_EQ(snapshot.records.front().not_before_ms, 100);
    ReplicaID maximum = 0;
    ASSERT_TRUE(store.ValidateReplicaIds(maximum));
    EXPECT_EQ(maximum, original.replica_id);
    store.Clear();
    EXPECT_FALSE(store.HasObjectReplicaState());
    EXPECT_TRUE(store.OpenSnapshotReader().ObjectReplicas().records.empty());
}

TEST(ObjectReplicaStateTest, RejectsInvalidMetadataWithoutPartialApply) {
    StandbyMetadataStore store;
    auto record = Upload();
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{Target(), {record}, {}, {}, false}));
    MetadataPayload payload;
    payload.client_id = record.writer;
    payload.size = record.object.object_size;
    Replica::Descriptor replica;
    replica.descriptor_variant = DiskDescriptor{"existing-disk", payload.size};
    replica.id = record.replica_id;
    payload.replicas = {replica};
    store.PutObject("default", "key", payload.ToStandbyMetadata());
    const auto original_uploads = struct_pack::serialize<std::string>(
        store.OpenSnapshotReader().ObjectReplicas());
    const auto original_value =
        struct_pack::serialize<std::string>(*store.GetObject("default", "key"));
    record.phase = ObjectUploadPhase::UPLOADED;
    record.upload_finished = true;
    auto wrong_writer = payload;
    wrong_writer.client_id = {9, 9};
    auto zero_id = payload;
    zero_id.replicas.front().id = 0;
    auto reserved_id = payload;
    reserved_id.replicas.front().id = std::numeric_limits<ReplicaID>::max();
    auto duplicate_id = payload;
    duplicate_id.replicas.push_back(replica);
    ObjectReplicaMutation commit{Target(), {record}, {}, {}, false};
    for (const auto& invalid :
         {wrong_writer, zero_id, reserved_id, duplicate_id}) {
        commit.metadata_payload = struct_pack::serialize<std::string>(invalid);
        EXPECT_FALSE(store.Apply("default", "key", commit));
        EXPECT_EQ(original_uploads,
                  struct_pack::serialize<std::string>(
                      store.OpenSnapshotReader().ObjectReplicas()));
        const auto current = store.GetObject("default", "key");
        ASSERT_TRUE(current);
        EXPECT_EQ(original_value,
                  struct_pack::serialize<std::string>(*current));
    }
    commit.metadata_payload = struct_pack::serialize<std::string>(payload);
    ASSERT_TRUE(store.Apply("default", "key", commit));
    record.phase = ObjectUploadPhase::RETIRED;
    record.not_before_ms = 100;
    ObjectReplicaMutation remove{
        Target(), {record}, {"missing-name"}, {}, true};
    EXPECT_FALSE(store.Apply("default", "key", remove));
    EXPECT_TRUE(store.GetObject("default", "key").has_value());
    EXPECT_EQ(store.OpenSnapshotReader().ObjectReplicas().records.front().phase,
              ObjectUploadPhase::UPLOADED);
    remove.forget.clear();
    ASSERT_TRUE(store.Apply("default", "key", remove));
    EXPECT_FALSE(store.GetObject("default", "key").has_value());
    EXPECT_EQ(store.OpenSnapshotReader().ObjectReplicas().records.front().phase,
              ObjectUploadPhase::RETIRED);
}

TEST(ObjectReplicaStateTest, UncertainRetirementCannotBeForgotten) {
    StandbyMetadataStore store;
    auto record = Upload();
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{Target(), {record}, {}, {}, false}));
    record.phase = ObjectUploadPhase::RETIRED;
    record.not_before_ms = 100;
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{Target(), {record}, {}, {}, true}));
    EXPECT_FALSE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{
                        Target(), {}, {record.object.object_key}, {}, false}));
    auto snapshot = store.OpenSnapshotReader().ObjectReplicas();
    ASSERT_TRUE(store.Restore(snapshot));
    snapshot.records.push_back(record);
    EXPECT_FALSE(store.Restore(snapshot));
    EXPECT_EQ(store.OpenSnapshotReader().ObjectReplicas().records.size(), 1);
    EXPECT_FALSE(store.OpenSnapshotReader()
                     .ObjectReplicas()
                     .records.front()
                     .upload_finished);
    record.upload_finished = true;
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{Target(), {record}, {}, {}, false}));
    ASSERT_TRUE(
        store.Apply("default", "key",
                    ObjectReplicaMutation{
                        Target(), {}, {record.object.object_key}, {}, false}));
    EXPECT_TRUE(store.OpenSnapshotReader().ObjectReplicas().records.empty());
    EXPECT_TRUE(store.OpenSnapshotReader().ObjectReplicas().target);
}

OpLogEntry MutationEntry(uint64_t sequence,
                         const ObjectReplicaMutation& mutation) {
    OpLogEntry entry;
    entry.sequence_id = sequence;
    entry.tenant_id = "default";
    entry.object_key = "key";
    entry.op_type = OpType::OBJECT_STORAGE_MUTATION;
    entry.payload = struct_pack::serialize<std::string>(mutation);
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    return entry;
}

TEST(ObjectReplicaStateTest, OrderedReplayRejectsInvalidEntries) {
    StandbyMetadataStore store;
    OpLogApplier applier(&store);
    auto record = Upload();
    auto authorize = MutationEntry(1, {Target(), {record}, {}, {}, false});
    ASSERT_TRUE(applier.ApplyOpLogEntry(authorize));
    EXPECT_TRUE(applier.ApplyOpLogEntry(authorize));  // duplicate delivery
    record.phase = ObjectUploadPhase::RETIRED;
    record.not_before_ms = 100;
    auto retire = MutationEntry(2, {Target(), {record}, {}, {}, false});
    ASSERT_TRUE(applier.ApplyOpLogEntry(retire));
    auto invalid = MutationEntry(3, {Target(), {}, {"attempt-7"}, {}, false});
    EXPECT_FALSE(applier.ApplyOpLogEntry(invalid));
    EXPECT_EQ(applier.GetExpectedSequenceId(), 3);
    EXPECT_FALSE(store.OpenSnapshotReader()
                     .ObjectReplicas()
                     .records.front()
                     .upload_finished);
}

TEST(ObjectReplicaStateTest,
     PromotionDetectsObjectReplicaStateInMetadataStore) {
    ha::PromotionContext handoff;
    EXPECT_FALSE(handoff.HasObjectReplicaState());
    handoff.metadata_store = std::make_unique<StandbyMetadataStore>();
    EXPECT_FALSE(handoff.HasObjectReplicaState());
    ASSERT_TRUE(
        handoff.metadata_store->Restore(ObjectReplicaSnapshot{Target(), {}}));
    EXPECT_TRUE(handoff.HasObjectReplicaState());
}

}  // namespace
}  // namespace mooncake
