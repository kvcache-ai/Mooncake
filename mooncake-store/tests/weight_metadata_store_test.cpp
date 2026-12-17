#include <gtest/gtest.h>

#include <atomic>
#include <limits>
#include <thread>
#include <vector>

#include "weight_metadata_store.h"
#include "weight_residency_planner.h"
#include "tenant_id.h"

namespace mooncake {

struct LegacyWeightMetadataSnapshotV2 {
    uint32_t schema_version{2};
    std::vector<WeightRevisionMetadata> metadata;
    std::vector<WeightRevisionLease> leases;
    std::vector<WeightResidencyOperation> operations;
    uint64_t next_lease_id{1};
    uint64_t next_operation_id{1};
};
YLT_REFL(LegacyWeightMetadataSnapshotV2, schema_version, metadata, leases,
         operations, next_lease_id, next_operation_id);

namespace {

WeightRevisionIdentity Identity(std::string revision = "step-100",
                                uint64_t generation = 7) {
    return WeightRevisionIdentity{
        .tenant_id = "tenant-a",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = std::move(revision),
        .weight_generation = generation,
    };
}

BeginWeightImportRequest BeginRequest(
    const WeightRevisionIdentity& identity = Identity()) {
    return BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = MakeWeightPayloadGroupId(identity),
        .expected_payload_count = 3,
        .expected_logical_bytes = 4096,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .mixed_hot_ratio = 0.5,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 3,
                .affinity_digest = std::string(64, 'c'),
            },
    };
}

WeightManifestReference Manifest() {
    const auto identity = Identity();
    return WeightManifestReference{
        .manifest_key = MakeWeightManifestKey(identity),
        .manifest_sha256 = std::string(64, 'a'),
        .payload_group_id = MakeWeightPayloadGroupId(identity),
        .payload_keys_sha256 = std::string(64, 'b'),
        .payload_count = 3,
        .logical_bytes = 4096,
    };
}

WeightRevisionMetadata PublishBegin(WeightMetadataStore& metadata_store,
                                    const BeginWeightImportRequest& request,
                                    uint64_t now_ms = 100) {
    auto candidate = metadata_store.PrepareBeginImport(request, now_ms);
    EXPECT_TRUE(candidate.has_value());
    auto published = metadata_store.Publish(*candidate);
    EXPECT_TRUE(published.has_value());
    return *published;
}

WeightRevisionMetadata PublishReady(WeightMetadataStore& metadata_store) {
    auto importing = PublishBegin(metadata_store, BeginRequest());
    auto candidate = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = importing.identity,
            .expected_metadata_generation = importing.metadata_generation,
            .manifest = Manifest(),
        },
        200);
    EXPECT_TRUE(candidate.has_value());
    auto published = metadata_store.Publish(*candidate);
    EXPECT_TRUE(published.has_value());
    return *published;
}

BeginWeightUpsertRequest UpsertRequest(
    std::string request_id = "request-1",
    WeightUpsertMode mode = WeightUpsertMode::PUT_FIRST) {
    return BeginWeightUpsertRequest{
        .request_id = std::move(request_id),
        .mode = mode,
        .base_identity = Identity("step-100", 7),
        .expected_base_metadata_generation = 2,
        .target_identity = Identity("step-100", 8),
        .import = BeginRequest(Identity("step-100", 8)),
    };
}

TEST(WeightMetadataStoreTest,
     EmptyLineageRepresentationsExportCanonicalSnapshot) {
    const WeightMetadataSnapshot expected{
        .next_lease_id = 43,
        .next_operation_id = 10,
    };
    for (const bool explicit_empty : {false, true}) {
        auto snapshot = expected;
        if (explicit_empty) {
            snapshot.lineages = std::vector<WeightLineageMetadata>{};
        }
        WeightMetadataStore store;
        ASSERT_TRUE(store.RestoreSnapshot(snapshot));
        const auto exported = store.ExportSnapshot();
        EXPECT_FALSE(exported.lineages.has_value());
        EXPECT_EQ(43, exported.next_lease_id);
        EXPECT_EQ(10, exported.next_operation_id);
        EXPECT_EQ(expected, exported);
    }
}

TEST(WeightMetadataStoreTest, UpsertClaimRequiresExistingReadyBase) {
    WeightMetadataStore store;
    auto request = UpsertRequest();
    auto missing = store.PrepareBeginUpsert(request, 300);
    ASSERT_FALSE(missing);
    EXPECT_EQ(WeightManagementError::NOT_FOUND, missing.error());

    const auto importing = PublishBegin(store, BeginRequest());
    request.expected_base_metadata_generation = importing.metadata_generation;
    auto not_ready = store.PrepareBeginUpsert(request, 300);
    ASSERT_FALSE(not_ready);
    EXPECT_EQ(WeightManagementError::NOT_READY, not_ready.error());
    EXPECT_FALSE(
        store.GetLineage(ToWeightLineageIdentity(request.base_identity)));
}

TEST(WeightMetadataStoreTest, UpsertClaimRejectsIncorrectBaseGeneration) {
    WeightMetadataStore store;
    PublishReady(store);
    auto request = UpsertRequest();
    request.base_identity.weight_generation = 100;
    request.target_identity.weight_generation = 101;
    request.import = BeginRequest(request.target_identity);
    auto missing = store.PrepareBeginUpsert(request, 300);
    ASSERT_FALSE(missing);
    EXPECT_EQ(WeightManagementError::NOT_FOUND, missing.error());
    EXPECT_FALSE(
        store.GetLineage(ToWeightLineageIdentity(request.base_identity)));
}

TEST(WeightMetadataStoreTest, UpsertClaimRejectsStaleBaseMetadataGeneration) {
    WeightMetadataStore store;
    const auto ready = PublishReady(store);
    auto request = UpsertRequest();
    request.expected_base_metadata_generation = ready.metadata_generation + 1;
    auto stale = store.PrepareBeginUpsert(request, 300);
    ASSERT_FALSE(stale);
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale.error());
    EXPECT_FALSE(
        store.GetLineage(ToWeightLineageIdentity(request.base_identity)));
}

TEST(WeightMetadataStoreTest, UpsertPublicationRechecksBaseMetadataGeneration) {
    WeightMetadataStore store;
    const auto ready = PublishReady(store);
    const auto request = UpsertRequest();
    auto claim = store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(claim);
    auto policy = ready.policy;
    policy.preferred_residency = WeightResidencyState::COLD;
    auto update = store.PrepareUpdatePolicy(
        UpdateWeightPolicyRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .policy = policy,
        },
        301);
    ASSERT_TRUE(update);
    ASSERT_TRUE(store.Publish(*update));
    auto stale = store.Publish(*claim);
    ASSERT_FALSE(stale);
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale.error());
    EXPECT_FALSE(
        store.GetLineage(ToWeightLineageIdentity(request.base_identity)));
}

TEST(WeightMetadataStoreTest, UpsertPublicationRejectsDeletedBase) {
    WeightMetadataStore store;
    const auto ready = PublishReady(store);
    const auto request = UpsertRequest();
    auto claim = store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(claim);
    auto deletion = store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
        },
        301);
    ASSERT_TRUE(deletion);
    ASSERT_TRUE(store.Publish(*deletion));
    auto stale = store.Publish(*claim);
    ASSERT_FALSE(stale);
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale.error());
    EXPECT_FALSE(
        store.GetLineage(ToWeightLineageIdentity(request.base_identity)));
}

TEST(WeightMetadataStoreTest, UpsertClaimIsCasFencedAndIdempotent) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto request = UpsertRequest();
    auto prepared = metadata_store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(prepared.has_value());
    auto published = metadata_store.Publish(*prepared);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(1, published->lineage_metadata_generation);
    EXPECT_EQ(7, published->committed_weight_generation);

    auto retry = metadata_store.PrepareBeginUpsert(request, 301);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);

    auto competing =
        metadata_store.PrepareBeginUpsert(UpsertRequest("request-2"), 302);
    ASSERT_FALSE(competing.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, competing.error());
}

BeginWeightUpsertRequest UpsertWithLayout() {
    auto request = UpsertRequest();
    request.import.payload_layout = {
        {"a", 1024, "a"}, {"b", 1024, "b"}, {"c", 2048, "c"}};
    request.import.affinity_summary.affinity_digest =
        ComputeWeightAffinityMappingSha256(request.import.payload_layout);
    return request;
}

TEST(WeightMetadataStoreTest, UpsertLayoutSurvivesSnapshotAndFencesRetries) {
    WeightMetadataStore store;
    PublishReady(store);
    auto request = UpsertWithLayout();
    auto prepared = store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(prepared);
    ASSERT_TRUE(store.Publish(*prepared));
    const auto snapshot = store.ExportSnapshot();
    WeightMetadataStore restored;
    ASSERT_TRUE(restored.RestoreSnapshot(snapshot));
    const auto lineage =
        restored.GetLineage(ToWeightLineageIdentity(request.base_identity));
    ASSERT_TRUE(lineage);
    ASSERT_TRUE(lineage->latest_claim);
    EXPECT_EQ(request.import.payload_layout,
              lineage->latest_claim->import.payload_layout);
    auto retry = restored.PrepareBeginUpsert(request, 301);
    ASSERT_TRUE(retry);
    EXPECT_TRUE(retry->no_op);
    request.import.payload_layout.front().affinity_id = "swapped";
    EXPECT_FALSE(restored.PrepareBeginUpsert(request, 302));
    auto corrupted = snapshot;
    corrupted.lineages->front()
        .latest_claim->import.payload_layout.front()
        .size++;
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted));
}

TEST(WeightMetadataStoreTest, UpsertClaimRejectsNonIncreasingGeneration) {
    WeightMetadataStore metadata_store;
    auto request = UpsertRequest();
    request.target_identity.weight_generation =
        request.base_identity.weight_generation;
    request.import.identity = request.target_identity;
    auto prepared = metadata_store.PrepareBeginUpsert(request, 300);
    ASSERT_FALSE(prepared.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, prepared.error());
}

TEST(WeightMetadataStoreTest,
     LineageSnapshotRoundTripsAndRejectsEarlierSchemas) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto claim = metadata_store.PrepareBeginUpsert(UpsertRequest(), 300);
    ASSERT_TRUE(claim.has_value());
    ASSERT_TRUE(metadata_store.Publish(*claim).has_value());

    auto snapshot = metadata_store.ExportSnapshot();
    ASSERT_EQ(5, snapshot.schema_version);
    ASSERT_TRUE(snapshot.lineages.has_value());
    ASSERT_EQ(1, snapshot.lineages->size());
    WeightMetadataStore restored;
    ASSERT_TRUE(restored.RestoreSnapshot(snapshot).has_value());
    EXPECT_EQ(snapshot.lineages->front(),
              restored.GetLineage(snapshot.lineages->front().identity).value());

    for (const auto version : {2u, 3u, 4u}) {
        snapshot.schema_version = version;
        EXPECT_FALSE(restored.RestoreSnapshot(snapshot).has_value());
        EXPECT_EQ(1, restored.ExportSnapshot().lineages->size());
    }
}

TEST(WeightMetadataStoreTest, RejectsDeserializedLegacyV2SnapshotBytes) {
    const auto bytes = struct_pack::serialize(LegacyWeightMetadataSnapshotV2{});
    WeightMetadataSnapshot decoded;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(decoded, bytes));
    EXPECT_EQ(2, decoded.schema_version);
    EXPECT_FALSE(decoded.lineages.has_value());
    WeightMetadataStore restored;
    EXPECT_FALSE(restored.RestoreSnapshot(decoded).has_value());
}

TEST(WeightMetadataStoreTest, RejectsCorruptedLineageSnapshotRecords) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto claim = metadata_store.PrepareBeginUpsert(UpsertRequest(), 300);
    ASSERT_TRUE(claim.has_value());
    ASSERT_TRUE(metadata_store.Publish(*claim).has_value());
    const auto valid = metadata_store.ExportSnapshot();
    ASSERT_TRUE(valid.lineages.has_value());
    ASSERT_EQ(1, valid.lineages->size());

    auto corrupted = valid;
    corrupted.lineages->front().latest_claim->request_id.clear();
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->mode =
        static_cast<WeightUpsertMode>(255);
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->phase =
        WeightUpsertPhase::TARGET_IMPORTING;
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->phase =
        static_cast<WeightUpsertPhase>(255);
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front()
        .latest_claim->expected_base_metadata_generation = 0;
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->import.expected_payload_count = 0;
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->import.policy->migration_mode =
        static_cast<WeightMigrationMode>(255);
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->import.affinity_summary = {};
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().committed_weight_generation = 999;
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());

    corrupted = valid;
    corrupted.lineages->front().latest_claim->updated_at_ms = 299;
    EXPECT_FALSE(WeightMetadataStore{}.RestoreSnapshot(corrupted).has_value());
}

TEST(WeightMetadataStoreTest, NewClaimBaseMustMatchCommittedWatermark) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto first = UpsertWithLayout();
    auto claim = metadata_store.PrepareBeginUpsert(first, 300);
    ASSERT_TRUE(claim.has_value());
    ASSERT_TRUE(metadata_store.Publish(*claim).has_value());
    auto begin =
        metadata_store.PrepareBeginImport(first.import, 310, false, true);
    ASSERT_TRUE(begin);
    auto importing = metadata_store.Publish(*begin);
    ASSERT_TRUE(importing);
    auto manifest = Manifest();
    manifest.manifest_key = MakeWeightManifestKey(first.target_identity);
    manifest.payload_group_id = first.import.payload_group_id;
    auto committed = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = first.target_identity,
            .expected_metadata_generation = importing->metadata_generation,
            .manifest = manifest,
        },
        320);
    ASSERT_TRUE(committed.has_value());
    ASSERT_TRUE(metadata_store.Publish(*committed).has_value());
    auto retiring = metadata_store.PrepareCommitUpsert(
        CommitWeightUpsertRequest{
            .request_id = first.request_id,
            .base_identity = first.base_identity,
            .target_identity = first.target_identity,
        },
        290);
    ASSERT_TRUE(retiring.has_value());
    auto lineage = metadata_store.Publish(*retiring);
    ASSERT_TRUE(lineage.has_value());
    EXPECT_EQ(lineage->latest_claim->updated_at_ms, 300u);
    EXPECT_TRUE(lineage->latest_claim->import.payload_layout.empty());
    auto completed = metadata_store.PrepareAdvanceUpsert(
        lineage->identity, first.request_id, WeightUpsertPhase::COMPLETED, 280);
    ASSERT_TRUE(completed.has_value());
    ASSERT_TRUE(metadata_store.Publish(*completed).has_value());
    EXPECT_EQ(completed->next.latest_claim->updated_at_ms, 300u);
    auto retry = metadata_store.PrepareBeginUpsert(first, 350);
    ASSERT_TRUE(retry);
    EXPECT_TRUE(retry->no_op);
    auto stale = metadata_store.PrepareBeginImport(first.import, 350);
    ASSERT_FALSE(stale);
    EXPECT_EQ(stale.error(), WeightManagementError::STALE_GENERATION);

    auto stale_base = UpsertRequest("request-2");
    stale_base.target_identity.weight_generation = 9;
    stale_base.import.identity = stale_base.target_identity;
    stale_base.import.payload_group_id =
        MakeWeightPayloadGroupId(stale_base.target_identity);
    auto rejected = metadata_store.PrepareBeginUpsert(stale_base, 350);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, rejected.error());
}

TEST(WeightMetadataStoreTest, AbortedClaimCannotRestartTargetImport) {
    WeightMetadataStore store;
    PublishReady(store);
    auto request = UpsertWithLayout();
    auto claim = store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(claim);
    ASSERT_TRUE(store.Publish(*claim));
    auto abort = store.PrepareAbortUpsert(
        AbortWeightUpsertRequest{
            .request_id = request.request_id,
            .base_identity = request.base_identity,
            .target_identity = request.target_identity,
        },
        290);
    ASSERT_TRUE(abort);
    EXPECT_EQ(abort->next.latest_claim->updated_at_ms, 300u);
    EXPECT_TRUE(abort->next.latest_claim->import.payload_layout.empty());
    ASSERT_TRUE(store.Publish(*abort));
    auto retry = store.PrepareBeginUpsert(request, 310);
    ASSERT_FALSE(retry);
    EXPECT_EQ(retry.error(), WeightManagementError::CONFLICT);
}

TEST(WeightMetadataStoreTest, DeleteFirstInterruptedImportRemainsRetryable) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto request =
        UpsertRequest("delete-request", WeightUpsertMode::DELETE_FIRST);
    auto claim = metadata_store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(claim.has_value());
    auto lineage = metadata_store.Publish(*claim);
    ASSERT_TRUE(lineage.has_value());
    auto direct = metadata_store.PrepareBeginImport(request.import, 301);
    ASSERT_FALSE(direct);
    EXPECT_EQ(direct.error(), WeightManagementError::BUSY);
    auto deletion = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = request.base_identity,
            .expected_metadata_generation =
                request.expected_base_metadata_generation,
        },
        303, true);
    ASSERT_TRUE(deletion);
    auto deleting = metadata_store.Publish(*deletion);
    ASSERT_TRUE(deleting);
    auto late_abort = metadata_store.PrepareAbortUpsert(
        AbortWeightUpsertRequest{
            .request_id = request.request_id,
            .base_identity = request.base_identity,
            .target_identity = request.target_identity,
        },
        304);
    ASSERT_FALSE(late_abort);
    EXPECT_EQ(late_abort.error(), WeightManagementError::CONFLICT);
    auto finish = metadata_store.PrepareFinishDelete(
        request.base_identity, deleting->metadata_generation, 305);
    ASSERT_TRUE(finish);
    ASSERT_TRUE(metadata_store.Publish(*finish));
    auto importing = metadata_store.PrepareAdvanceUpsert(
        lineage->identity, request.request_id,
        WeightUpsertPhase::TARGET_IMPORTING, 310);
    ASSERT_TRUE(importing.has_value());
    ASSERT_TRUE(metadata_store.Publish(*importing).has_value());
    auto target =
        metadata_store.PrepareBeginImport(request.import, 320, false, true);
    ASSERT_TRUE(target.has_value());
    ASSERT_TRUE(metadata_store.Publish(*target).has_value());

    auto aborted = metadata_store.PrepareAbortUpsert(
        AbortWeightUpsertRequest{
            .request_id = request.request_id,
            .base_identity = request.base_identity,
            .target_identity = request.target_identity,
        },
        330);
    ASSERT_TRUE(aborted.has_value());
    auto after_abort = metadata_store.Publish(*aborted);
    ASSERT_TRUE(after_abort.has_value());
    ASSERT_TRUE(after_abort->latest_claim.has_value());
    EXPECT_EQ(WeightUpsertPhase::TARGET_IMPORTING,
              after_abort->latest_claim->phase);
    EXPECT_FALSE(after_abort->latest_claim->error.empty());

    auto retry = metadata_store.PrepareBeginUpsert(request, 340);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);
    EXPECT_TRUE(metadata_store.Publish(*retry));
    auto import_retry =
        metadata_store.PrepareBeginImport(request.import, 340, false, true);
    ASSERT_TRUE(import_retry.has_value());
    EXPECT_TRUE(import_retry->no_op);
}

TEST(WeightMetadataStoreTest, DeleteFirstCanRestartAbortedTargetGeneration) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto request =
        UpsertRequest("delete-restart", WeightUpsertMode::DELETE_FIRST);
    auto claim = metadata_store.PrepareBeginUpsert(request, 300);
    ASSERT_TRUE(claim.has_value());
    auto lineage = metadata_store.Publish(*claim);
    ASSERT_TRUE(lineage.has_value());
    auto importing_phase = metadata_store.PrepareAdvanceUpsert(
        lineage->identity, request.request_id,
        WeightUpsertPhase::TARGET_IMPORTING, 310);
    ASSERT_TRUE(importing_phase.has_value());
    ASSERT_TRUE(metadata_store.Publish(*importing_phase).has_value());
    auto begin =
        metadata_store.PrepareBeginImport(request.import, 320, false, true);
    ASSERT_TRUE(begin.has_value());
    auto importing = metadata_store.Publish(*begin);
    ASSERT_TRUE(importing.has_value());
    auto abort = metadata_store.PrepareAbortImport(
        AbortWeightImportRequest{
            .identity = request.target_identity,
            .expected_metadata_generation = importing->metadata_generation,
        },
        330);
    ASSERT_TRUE(abort.has_value());
    auto deleting = metadata_store.Publish(*abort);
    ASSERT_TRUE(deleting.has_value());
    auto finish = metadata_store.PrepareFinishDelete(
        request.target_identity, deleting->metadata_generation, 340);
    ASSERT_TRUE(finish.has_value());
    ASSERT_TRUE(metadata_store.Publish(*finish).has_value());

    auto changed = request.import;
    ++changed.expected_logical_bytes;
    auto invalid = metadata_store.PrepareBeginImport(changed, 350, true, true);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), WeightManagementError::CONFLICT);
    auto retry =
        metadata_store.PrepareBeginImport(request.import, 300, true, true);
    ASSERT_TRUE(retry.has_value());
    auto restarted = metadata_store.Publish(*retry);
    ASSERT_TRUE(restarted.has_value());
    EXPECT_EQ(WeightAvailabilityState::IMPORTING, restarted->availability);
    EXPECT_EQ(restarted->created_at_ms, 320u);
    EXPECT_EQ(restarted->updated_at_ms, 340u);
    EXPECT_EQ(restarted->last_accessed_at_ms, 320u);
    EXPECT_GT(restarted->metadata_generation, deleting->metadata_generation);

    auto competing = metadata_store.PrepareBeginUpsert(
        UpsertRequest("different-request", WeightUpsertMode::DELETE_FIRST),
        360);
    ASSERT_FALSE(competing.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, competing.error());
}

TEST(WeightMetadataStoreTest, ConcurrentUpsertClaimsPublishOnlyOneSuccessor) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    auto first =
        metadata_store.PrepareBeginUpsert(UpsertRequest("request-1"), 300);
    auto second =
        metadata_store.PrepareBeginUpsert(UpsertRequest("request-2"), 300);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());
    EXPECT_TRUE(metadata_store.Publish(*first).has_value());
    auto rejected = metadata_store.Publish(*second);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, rejected.error());
}

TEST(WeightMetadataStoreTest, DirectDeleteCannotBypassActiveUpsertClaim) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto claim = metadata_store.PrepareBeginUpsert(UpsertRequest(), 300);
    ASSERT_TRUE(claim.has_value());
    ASSERT_TRUE(metadata_store.Publish(*claim).has_value());
    auto deletion = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
        },
        301);
    ASSERT_FALSE(deletion.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, deletion.error());
}

TEST(WeightMetadataStoreTest, UpsertFenceRejectsColdRecoveryOfOldGeneration) {
    WeightMetadataStore store;
    const auto ready = PublishReady(store);
    auto snapshot = store.ExportSnapshot();
    snapshot.metadata.front().committed_cold_replicas.push_back(
        WeightColdReplicaToken{.key = "tensor-0",
                               .size = 1024,
                               .writer = {1, 2},
                               .original_owner = {3, 4},
                               .reservation = 9,
                               .checksum = std::nullopt,
                               .affinity_id = "tensor-0",
                               .current_owner = {3, 4}});
    ASSERT_TRUE(store.RestoreSnapshot(snapshot));
    ASSERT_TRUE(
        store.GetColdReplica(ready.manifest.payload_group_id, "tensor-0", 9));
    auto claim = store.PrepareBeginUpsert(
        UpsertRequest("delete-first", WeightUpsertMode::DELETE_FIRST), 300);
    ASSERT_TRUE(claim);
    ASSERT_TRUE(store.Publish(*claim));
    EXPECT_FALSE(
        store.GetColdReplica(ready.manifest.payload_group_id, "tensor-0", 9));
    EXPECT_FALSE(store.PrepareReattachColdReplica(ready.identity, 9, {3, 4},
                                                  {5, 6}, 301));
}

TEST(WeightMetadataStoreTest, ColdReattachPersistsOwnerAndRejectsStaleCas) {
    WeightMetadataStore store;
    PublishReady(store);
    auto snapshot = store.ExportSnapshot();
    auto& metadata = snapshot.metadata.front();
    metadata.committed_cold_replicas.push_back(WeightColdReplicaToken{
        .key = "tensor-0",
        .size = 1024,
        .writer = {1, 2},
        .original_owner = {3, 4},
        .reservation = 9,
        .checksum = 17,
        .affinity_id = "tensor-0",
        .current_owner = {3, 4},
    });
    ASSERT_TRUE(store.RestoreSnapshot(snapshot));
    auto recovery =
        store.GetColdReplica(metadata.manifest.payload_group_id, "tensor-0", 9);
    ASSERT_TRUE(recovery);
    EXPECT_EQ(metadata.identity, recovery->identity);
    EXPECT_EQ(metadata.committed_cold_replicas.front(), recovery->token);
    EXPECT_FALSE(recovery->has_operation);
    EXPECT_FALSE(store.GetColdReplica("other-group", "tensor-0", 9));
    EXPECT_FALSE(store.GetColdReplica(metadata.manifest.payload_group_id,
                                      "other-key", 9));
    EXPECT_FALSE(store.GetColdReplica(metadata.manifest.payload_group_id,
                                      "tensor-0", 10));
    auto mutation = store.PrepareReattachColdReplica(metadata.identity, 9,
                                                     {3, 4}, {5, 6}, 300);
    ASSERT_TRUE(mutation);
    auto published = store.Publish(*mutation);
    ASSERT_TRUE(published);
    EXPECT_EQ((std::pair<uint64_t, uint64_t>{3, 4}),
              published->committed_cold_replicas.front().original_owner);
    EXPECT_EQ((std::pair<uint64_t, uint64_t>{5, 6}),
              published->committed_cold_replicas.front().current_owner);
    EXPECT_FALSE(store.PrepareReattachColdReplica(metadata.identity, 9, {3, 4},
                                                  {7, 8}, 301));
    auto retry = store.PrepareReattachColdReplica(metadata.identity, 9, {5, 6},
                                                  {5, 6}, 301);
    ASSERT_TRUE(retry);
    EXPECT_TRUE(retry->no_op);
    WeightMetadataStore restored;
    ASSERT_TRUE(restored.RestoreSnapshot(store.ExportSnapshot()));
    EXPECT_EQ(*published, restored.Get(metadata.identity, 301)->metadata);
    auto operation = restored.PrepareStartOperation(
        {.identity = metadata.identity,
         .expected_metadata_generation = published->metadata_generation,
         .target_residency = WeightResidencyState::COLD},
        302);
    ASSERT_TRUE(operation);
    ASSERT_TRUE(restored.Publish(*operation));
    EXPECT_TRUE(
        restored
            .GetColdReplica(metadata.manifest.payload_group_id, "tensor-0", 9)
            ->has_operation);
    EXPECT_FALSE(restored.PrepareReattachColdReplica(metadata.identity, 9,
                                                     {5, 6}, {7, 8}, 303));

    auto deleting = store.PrepareDelete(
        {.identity = metadata.identity,
         .expected_metadata_generation = published->metadata_generation},
        302);
    ASSERT_TRUE(deleting);
    ASSERT_TRUE(store.Publish(*deleting));
    EXPECT_FALSE(store.PrepareReattachColdReplica(metadata.identity, 9, {5, 6},
                                                  {7, 8}, 303));
    auto deleted = store.PrepareFinishDelete(
        metadata.identity, deleting->next->metadata_generation, 304);
    ASSERT_TRUE(deleted);
    auto finished = store.Publish(*deleted);
    ASSERT_TRUE(finished);
    EXPECT_TRUE(finished->committed_cold_replicas.empty());
    EXPECT_FALSE(store.GetColdReplica(metadata.manifest.payload_group_id,
                                      "tensor-0", 9));
    EXPECT_FALSE(store.PrepareReattachColdReplica(metadata.identity, 9, {5, 6},
                                                  {7, 8}, 305));
}

TEST(WeightMetadataStoreTest, RejectsInvalidColdRecoveryProofInSnapshot) {
    WeightMetadataStore store;
    PublishReady(store);
    const auto ready = store.ExportSnapshot();
    auto snapshot = ready;
    auto& tokens = snapshot.metadata.front().committed_cold_replicas;
    tokens.push_back(WeightColdReplicaToken{.key = "tensor-0",
                                            .size = 1024,
                                            .writer = {1, 2},
                                            .original_owner = {3, 4},
                                            .reservation = 9,
                                            .affinity_id = "tensor-0",
                                            .current_owner = {3, 4}});
    EXPECT_TRUE(ValidateWeightMetadataSnapshot(snapshot));
    const auto valid = snapshot;
    tokens.front().reservation = 0;
    EXPECT_FALSE(ValidateWeightMetadataSnapshot(snapshot));
    snapshot = valid;
    snapshot.metadata.front().committed_cold_replicas.front().size = 4097;
    EXPECT_FALSE(ValidateWeightMetadataSnapshot(snapshot));
    snapshot = valid;
    snapshot.metadata.front().committed_cold_replicas.push_back(
        snapshot.metadata.front().committed_cold_replicas.front());
    EXPECT_FALSE(ValidateWeightMetadataSnapshot(snapshot));
    EXPECT_EQ(ready, store.ExportSnapshot());
}

TEST(WeightMetadataStoreTest, BeginIsIdempotent) {
    WeightMetadataStore metadata_store;
    auto first = PublishBegin(metadata_store, BeginRequest());
    EXPECT_EQ(WeightAvailabilityState::IMPORTING, first.availability);
    EXPECT_EQ(1, first.metadata_generation);

    auto retry = metadata_store.PrepareBeginImport(BeginRequest(), 150);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);
    auto retried = metadata_store.Publish(*retry);
    ASSERT_TRUE(retried.has_value());
    EXPECT_EQ(first, *retried);
}

TEST(WeightMetadataStoreTest, RejectsNonCanonicalWeightObjectNames) {
    WeightMetadataStore metadata_store;
    auto noncanonical_begin = BeginRequest();
    noncanonical_begin.payload_group_id = "valid-but-non-canonical-group";
    auto rejected = metadata_store.PrepareBeginImport(noncanonical_begin, 100);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, rejected.error());

    auto importing = PublishBegin(metadata_store, BeginRequest());
    auto noncanonical_manifest = Manifest();
    noncanonical_manifest.manifest_key = "valid-but-non-canonical-manifest";
    rejected = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = importing.identity,
            .expected_metadata_generation = importing.metadata_generation,
            .manifest = std::move(noncanonical_manifest),
        },
        200);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, rejected.error());

    auto ready = PublishReady(metadata_store);
    auto snapshot = metadata_store.ExportSnapshot();
    snapshot.metadata[0].manifest.payload_group_id =
        "valid-but-non-canonical-group";
    WeightMetadataStore restored;
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT,
              restored.RestoreSnapshot(snapshot).error());

    snapshot = metadata_store.ExportSnapshot();
    snapshot.metadata[0].manifest.manifest_key =
        "valid-but-non-canonical-manifest";
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT,
              restored.RestoreSnapshot(snapshot).error());
    EXPECT_EQ(ready, metadata_store.Get(ready.identity, 200)->metadata);
}

TEST(WeightMetadataStoreTest, CommitUsesCasAndIsRetryableAfterResponseLoss) {
    WeightMetadataStore metadata_store;
    auto importing = PublishBegin(metadata_store, BeginRequest());
    auto request = CommitWeightImportRequest{
        .identity = importing.identity,
        .expected_metadata_generation = importing.metadata_generation,
        .manifest = Manifest(),
    };
    auto candidate = metadata_store.PrepareCommitImport(request, 200);
    ASSERT_TRUE(candidate.has_value());

    auto stale = request;
    stale.expected_metadata_generation = importing.metadata_generation + 1;
    auto rejected = metadata_store.PrepareCommitImport(stale, 200);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, rejected.error());

    auto published = metadata_store.Publish(*candidate);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(WeightAvailabilityState::READY, published->availability);
    EXPECT_EQ(2, published->metadata_generation);

    auto response_lost_retry = metadata_store.PrepareCommitImport(request, 300);
    ASSERT_TRUE(response_lost_retry.has_value());
    EXPECT_TRUE(response_lost_retry->no_op);
    auto retry_result = metadata_store.Publish(*response_lost_retry);
    ASSERT_TRUE(retry_result.has_value());
    EXPECT_EQ(*published, *retry_result);

    auto unrelated_generation = request;
    unrelated_generation.expected_metadata_generation = 99;
    auto wrong_retry =
        metadata_store.PrepareCommitImport(unrelated_generation, 301);
    ASSERT_FALSE(wrong_retry.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, wrong_retry.error());
}

TEST(WeightMetadataStoreTest, AbortRetryRequiresAdjacentGeneration) {
    WeightMetadataStore metadata_store;
    auto importing = PublishBegin(metadata_store, BeginRequest());
    const AbortWeightImportRequest request{
        .identity = importing.identity,
        .expected_metadata_generation = importing.metadata_generation,
    };
    auto candidate = metadata_store.PrepareAbortImport(request, 200);
    ASSERT_TRUE(candidate.has_value());
    ASSERT_TRUE(metadata_store.Publish(*candidate).has_value());

    auto retry = metadata_store.PrepareAbortImport(request, 201);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);

    auto unrelated_generation = request;
    unrelated_generation.expected_metadata_generation = 99;
    auto rejected =
        metadata_store.PrepareAbortImport(unrelated_generation, 202);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, rejected.error());
}

TEST(WeightMetadataStoreTest, LookupAndPaginationAreExactAndDeterministic) {
    WeightMetadataStore metadata_store;
    for (const auto& [revision, generation] :
         std::vector<std::pair<std::string, uint64_t>>{
             {"step-20", 2}, {"step-10", 3}, {"step-10", 1}}) {
        auto request = BeginRequest(Identity(revision, generation));
        PublishBegin(metadata_store, request);
    }

    auto exact = metadata_store.Get(Identity("step-10", 3), 200);
    ASSERT_TRUE(exact.has_value());
    EXPECT_EQ(3, exact->metadata.identity.weight_generation);

    ListWeightRevisionsRequest request{
        .tenant_id = "tenant-a",
        .name_space = "production",
        .resource_id = "llama-70b",
        .page_token = {},
        .limit = 2,
    };
    auto first = metadata_store.List(request, 200);
    ASSERT_TRUE(first.has_value());
    ASSERT_EQ(2, first->revisions.size());
    EXPECT_EQ("step-10", first->revisions[0].metadata.identity.revision);
    EXPECT_EQ(1, first->revisions[0].metadata.identity.weight_generation);
    EXPECT_EQ("step-10", first->revisions[1].metadata.identity.revision);
    EXPECT_EQ(3, first->revisions[1].metadata.identity.weight_generation);
    ASSERT_FALSE(first->next_page_token.empty());

    request.page_token = first->next_page_token;
    auto second = metadata_store.List(request, 200);
    ASSERT_TRUE(second.has_value());
    ASSERT_EQ(1, second->revisions.size());
    EXPECT_EQ("step-20", second->revisions[0].metadata.identity.revision);
    EXPECT_TRUE(second->next_page_token.empty());
}

TEST(WeightMetadataStoreTest, LeaseExpiryIsGenerationFencedAndIdempotent) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto candidate = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 50,
        },
        300);
    ASSERT_TRUE(candidate.has_value());
    auto lease = metadata_store.Publish(*candidate);
    ASSERT_TRUE(lease.has_value());
    auto accessed = metadata_store.Get(ready.identity, 300);
    ASSERT_TRUE(accessed.has_value());
    EXPECT_EQ(300, accessed->metadata.last_accessed_at_ms);
    EXPECT_TRUE(metadata_store.HasActiveLease(ready.identity,
                                              ready.metadata_generation, 349));
    EXPECT_TRUE(metadata_store.HasActiveLease(
        ready.identity, ready.metadata_generation + 1, 349));

    auto expired = metadata_store.PrepareExpireLeases(350);
    ASSERT_EQ(1, expired.size());
    ASSERT_TRUE(metadata_store.Publish(expired.front()).has_value());
    EXPECT_FALSE(metadata_store.HasActiveLease(ready.identity,
                                               ready.metadata_generation, 350));
    EXPECT_TRUE(metadata_store.PrepareExpireLeases(350).empty());
}

TEST(WeightMetadataStoreTest, LeaseAccessTimeSurvivesClockRollback) {
    WeightMetadataStore store;
    const auto ready = PublishReady(store);
    auto acquire = store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker",
            .ttl_ms = 1000,
        },
        90);
    ASSERT_TRUE(acquire);
    EXPECT_EQ(acquire->last_accessed_at_ms, ready.last_accessed_at_ms);
    auto lease = store.Publish(*acquire);
    ASSERT_TRUE(lease);
    auto renew = store.PrepareRenewLease(
        RenewWeightRevisionLeaseRequest{
            .tenant_id = ready.identity.tenant_id,
            .lease_id = lease->lease_id,
            .ttl_ms = 2000,
        },
        80);
    ASSERT_TRUE(renew);
    EXPECT_EQ(renew->last_accessed_at_ms, ready.last_accessed_at_ms);
    EXPECT_TRUE(store.Publish(*renew));
}

TEST(WeightMetadataStoreTest, RenewalNeverShortensLeaseExpiry) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishReady(metadata_store);
    auto candidate = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        300);
    ASSERT_TRUE(candidate.has_value());
    auto lease = metadata_store.Publish(*candidate);
    ASSERT_TRUE(lease.has_value());

    for (const uint64_t ttl_ms : {10, 50, 100}) {
        SCOPED_TRACE(ttl_ms);
        auto renewed = metadata_store.PrepareRenewLease(
            RenewWeightRevisionLeaseRequest{
                .tenant_id = ready.identity.tenant_id,
                .lease_id = lease->lease_id,
                .ttl_ms = ttl_ms,
            },
            350);
        ASSERT_TRUE(renewed.has_value());
        auto published = metadata_store.Publish(*renewed);
        ASSERT_TRUE(published.has_value());
        EXPECT_EQ(ttl_ms == 100 ? 450u : 400u, published->expires_at_ms);
        EXPECT_EQ(lease->fenced_metadata_generation,
                  published->fenced_metadata_generation);
    }
    auto expired = metadata_store.PrepareRenewLease(
        RenewWeightRevisionLeaseRequest{
            .tenant_id = ready.identity.tenant_id,
            .lease_id = lease->lease_id,
            .ttl_ms = 100,
        },
        450);
    ASSERT_FALSE(expired.has_value());
    EXPECT_EQ(WeightManagementError::LEASE_EXPIRED, expired.error());
}

TEST(WeightMetadataStoreTest, RenewalSaturatesExpiryOnOverflow) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishReady(metadata_store);
    const auto maximum = std::numeric_limits<uint64_t>::max();
    auto candidate = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 50,
        },
        maximum - 100);
    ASSERT_TRUE(candidate.has_value());
    auto lease = metadata_store.Publish(*candidate);
    ASSERT_TRUE(lease.has_value());
    auto renewed = metadata_store.PrepareRenewLease(
        RenewWeightRevisionLeaseRequest{
            .tenant_id = ready.identity.tenant_id,
            .lease_id = lease->lease_id,
            .ttl_ms = 100,
        },
        maximum - 75);
    ASSERT_TRUE(renewed.has_value());
    auto published = metadata_store.Publish(*renewed);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(maximum, published->expires_at_ms);
}

TEST(WeightMetadataStoreTest, LeaseReplayAdvancesAllocatorWatermark) {
    WeightMetadataStore source;
    WeightMetadataStore replay_target;
    auto source_ready = PublishReady(source);
    auto target_ready = PublishReady(replay_target);
    ASSERT_EQ(source_ready, target_ready);

    auto replayed = source.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = source_ready.identity,
            .expected_metadata_generation = source_ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        300);
    ASSERT_TRUE(replayed.has_value());
    ASSERT_TRUE(replay_target.Publish(*replayed).has_value());

    const auto snapshot = replay_target.ExportSnapshot();
    EXPECT_EQ(replayed->lease_id + 1, snapshot.next_lease_id);
    WeightMetadataStore restored;
    EXPECT_TRUE(restored.RestoreSnapshot(snapshot).has_value());

    auto next = replay_target.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = target_ready.identity,
            .expected_metadata_generation = target_ready.metadata_generation,
            .holder = "worker-2",
            .ttl_ms = 100,
        },
        301);
    ASSERT_TRUE(next.has_value());
    EXPECT_NE(replayed->lease_id, next->lease_id);
}

TEST(WeightMetadataStoreTest, LeaseReplayRejectsExhaustedAllocatorId) {
    WeightMetadataStore source;
    WeightMetadataStore replay_target;
    auto ready = PublishReady(source);
    ASSERT_EQ(ready, PublishReady(replay_target));

    auto replayed = source.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        300);
    ASSERT_TRUE(replayed.has_value());
    replayed->lease_id = std::numeric_limits<uint64_t>::max();
    replayed->next->lease_id = replayed->lease_id;

    auto published = replay_target.Publish(*replayed);
    ASSERT_FALSE(published.has_value());
    EXPECT_EQ(WeightManagementError::GENERATION_EXHAUSTED, published.error());
}

TEST(WeightMetadataStoreTest, ExcludesConcurrentResidencyOperations) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto first = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(first.has_value());
    auto operation = metadata_store.Publish(*first);
    ASSERT_TRUE(operation.has_value());
    EXPECT_EQ(WeightOperationKind::MIGRATING, operation->kind);

    auto unrelated_generation = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = 99,
            .target_residency = WeightResidencyState::COLD,
        },
        301);
    ASSERT_FALSE(unrelated_generation.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION,
              unrelated_generation.error());

    auto conflicting = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation + 1,
            .target_residency = WeightResidencyState::HOT,
        },
        301);
    ASSERT_FALSE(conflicting.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, conflicting.error());
}

TEST(WeightMetadataStoreTest, UnchangedOperationProgressIsIdempotent) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto started = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(started.has_value());
    auto operation = metadata_store.Publish(*started);
    ASSERT_TRUE(operation.has_value());

    auto progress = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 1, operation->total_units, 1024,
        operation->total_bytes, "unit-1", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.75, 400);
    ASSERT_TRUE(progress.has_value());
    EXPECT_FALSE(progress->no_op);
    auto published = metadata_store.Publish(*progress);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(400, published->updated_at_ms);

    auto retry = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 1, operation->total_units, 1024,
        operation->total_bytes, "unit-1", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.75, 500);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);
    auto retried = metadata_store.Publish(*retry);
    ASSERT_TRUE(retried.has_value());
    EXPECT_EQ(400, retried->updated_at_ms);
}

TEST(WeightMetadataStoreTest, OperationObservationPreservesRecoveryFences) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto start = metadata_store.PrepareStartOperation(
        {.identity = ready.identity,
         .expected_metadata_generation = ready.metadata_generation,
         .target_residency = WeightResidencyState::COLD},
        300);
    ASSERT_TRUE(start);
    auto operation = metadata_store.Publish(*start);
    ASSERT_TRUE(operation);

    auto invalid = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 0, operation->total_units, 0, 4096, {}, {},
        WeightAvailabilityState::READY, WeightResidencyState::ABSENT, 0.0, 400);
    ASSERT_FALSE(invalid);
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, invalid.error());
    auto loss = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 0, operation->total_units, 0, 4096, {}, {},
        WeightAvailabilityState::DEGRADED, WeightResidencyState::ABSENT, 0.0,
        400);
    ASSERT_TRUE(loss);
    EXPECT_EQ(start->metadata.next->metadata_generation + 1,
              loss->metadata.next->metadata_generation);
    EXPECT_EQ(loss->metadata.next->metadata_generation,
              loss->next->fenced_metadata_generation);
    ASSERT_TRUE(metadata_store.Publish(*loss));
    WeightMetadataStore restored;
    ASSERT_TRUE(restored.RestoreSnapshot(metadata_store.ExportSnapshot()));
    auto retry = restored.PrepareUpdateOperationProgress(
        operation->operation_id, 0, operation->total_units, 0, 4096, {}, {},
        WeightAvailabilityState::DEGRADED, WeightResidencyState::ABSENT, 0.0,
        500);
    ASSERT_TRUE(retry);
    EXPECT_TRUE(retry->no_op);

    auto exhausted_snapshot = restored.ExportSnapshot();
    exhausted_snapshot.metadata.front().metadata_generation =
        std::numeric_limits<uint64_t>::max() - 1;
    exhausted_snapshot.operations.front().fenced_metadata_generation =
        std::numeric_limits<uint64_t>::max() - 1;
    WeightMetadataStore exhausted;
    ASSERT_TRUE(exhausted.RestoreSnapshot(exhausted_snapshot));
    auto rejected = exhausted.PrepareUpdateOperationProgress(
        operation->operation_id, 0, operation->total_units, 0, 4096, {}, {},
        WeightAvailabilityState::READY, WeightResidencyState::HOT, 1.0, 600);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(WeightManagementError::GENERATION_EXHAUSTED, rejected.error());
    EXPECT_EQ(exhausted_snapshot, exhausted.ExportSnapshot());

    auto finish = restored.PrepareFinishOperation(
        operation->operation_id, WeightResidencyState::COLD, 0.0, 600);
    ASSERT_TRUE(finish);
    EXPECT_EQ(WeightAvailabilityState::READY,
              finish->metadata.next->availability);
    ASSERT_TRUE(restored.Publish(*finish));
    WeightMetadataStore completed;
    EXPECT_TRUE(completed.RestoreSnapshot(restored.ExportSnapshot()));
}

TEST(WeightMetadataStoreTest, ActiveDegradedOperationRoundTripsAndRecovers) {
    for (const auto residency :
         {WeightResidencyState::HOT, WeightResidencyState::ABSENT}) {
        SCOPED_TRACE(static_cast<int>(residency));
        WeightMetadataStore metadata_store;
        const auto ready = PublishReady(metadata_store);
        const auto start = metadata_store.PrepareStartOperation(
            StartWeightResidencyOperationRequest{
                .identity = ready.identity,
                .expected_metadata_generation = ready.metadata_generation,
                .target_residency = WeightResidencyState::COLD,
            },
            300);
        ASSERT_TRUE(start.has_value());
        const auto operation = metadata_store.Publish(*start);
        ASSERT_TRUE(operation.has_value());
        const double ratio = residency == WeightResidencyState::HOT ? 1.0 : 0.0;
        const auto degraded = metadata_store.PrepareUpdateOperationProgress(
            operation->operation_id, 0, operation->total_units, 0,
            operation->total_bytes, {}, {}, WeightAvailabilityState::DEGRADED,
            residency, ratio, 400);
        ASSERT_TRUE(degraded.has_value());
        EXPECT_FALSE(degraded->no_op);
        const auto published = metadata_store.Publish(*degraded);
        ASSERT_TRUE(published.has_value());
        const auto view = metadata_store.Get(ready.identity, 400);
        ASSERT_TRUE(view.has_value());
        EXPECT_EQ(WeightAvailabilityState::DEGRADED,
                  view->metadata.availability);
        EXPECT_EQ(residency, view->metadata.residency);
        EXPECT_EQ(operation->operation_id, view->metadata.operation_id);
        EXPECT_EQ(ready.metadata_generation + 2,
                  view->metadata.metadata_generation);
        EXPECT_EQ(view->metadata.metadata_generation,
                  published->fenced_metadata_generation);
        EXPECT_NE("completed", published->message);

        WeightMetadataStore restored;
        ASSERT_TRUE(restored.RestoreSnapshot(metadata_store.ExportSnapshot()));
        ASSERT_TRUE(restored.Get(ready.identity, 400));
        EXPECT_EQ(view->metadata, restored.Get(ready.identity, 400)->metadata);
        ASSERT_TRUE(restored.QueryOperation(operation->operation_id));
        EXPECT_EQ(*published,
                  *restored.QueryOperation(operation->operation_id));
        const auto retry = restored.PrepareUpdateOperationProgress(
            operation->operation_id, 0, operation->total_units, 0,
            operation->total_bytes, {}, {}, WeightAvailabilityState::DEGRADED,
            residency, ratio, 500);
        ASSERT_TRUE(retry.has_value());
        EXPECT_TRUE(retry->no_op);
        ASSERT_TRUE(restored.Publish(*retry));
        EXPECT_EQ(view->metadata, restored.Get(ready.identity, 500)->metadata);

        const auto recovered = restored.PrepareUpdateOperationProgress(
            operation->operation_id, 0, operation->total_units, 0,
            operation->total_bytes, {}, {}, WeightAvailabilityState::READY,
            WeightResidencyState::HOT, 1.0, 600);
        ASSERT_TRUE(recovered.has_value());
        EXPECT_FALSE(recovered->no_op);
        const auto recovered_operation = restored.Publish(*recovered);
        ASSERT_TRUE(recovered_operation.has_value());
        const auto recovered_view = restored.Get(ready.identity, 600);
        ASSERT_TRUE(recovered_view.has_value());
        EXPECT_EQ(WeightAvailabilityState::READY,
                  recovered_view->metadata.availability);
        EXPECT_EQ(view->metadata.metadata_generation + 1,
                  recovered_view->metadata.metadata_generation);
        EXPECT_EQ(recovered_view->metadata.metadata_generation,
                  recovered_operation->fenced_metadata_generation);
        EXPECT_EQ(operation->operation_id,
                  recovered_view->metadata.operation_id);
    }
}

TEST(WeightMetadataStoreTest, OperationProgressRejectsInvalidObservedState) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishReady(metadata_store);
    const auto start = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(start.has_value());
    const auto operation = metadata_store.Publish(*start);
    ASSERT_TRUE(operation.has_value());
    const auto before = metadata_store.ExportSnapshot();
    for (const auto availability :
         {WeightAvailabilityState::READY, WeightAvailabilityState::IMPORTING,
          WeightAvailabilityState::DELETED}) {
        const auto invalid = metadata_store.PrepareUpdateOperationProgress(
            operation->operation_id, 0, operation->total_units, 0,
            operation->total_bytes, {}, {}, availability,
            WeightResidencyState::ABSENT, 0.0, 400);
        ASSERT_FALSE(invalid.has_value());
        EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, invalid.error());
    }
    const auto invalid_ratio = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 0, operation->total_units, 0,
        operation->total_bytes, {}, {}, WeightAvailabilityState::DEGRADED,
        WeightResidencyState::ABSENT, 0.5, 400);
    ASSERT_FALSE(invalid_ratio.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, invalid_ratio.error());
    const auto invalid_target = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation + 1,
            .target_residency = WeightResidencyState::ABSENT,
        },
        400);
    ASSERT_FALSE(invalid_target.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, invalid_target.error());
    EXPECT_EQ(before, metadata_store.ExportSnapshot());
}

TEST(WeightMetadataStoreTest, OperationTimestampsRemainMonotonic) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto start = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(start.has_value());
    auto operation = metadata_store.Publish(*start);
    ASSERT_TRUE(operation.has_value());

    auto progress = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 1, operation->total_units, 1024,
        operation->total_bytes, "member-1", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.5, 250);
    ASSERT_TRUE(progress.has_value());
    operation = metadata_store.Publish(*progress);
    ASSERT_TRUE(operation.has_value());
    EXPECT_EQ(300, operation->updated_at_ms);
    WeightMetadataStore restored;
    EXPECT_TRUE(
        restored.RestoreSnapshot(metadata_store.ExportSnapshot()).has_value());

    auto finish = metadata_store.PrepareFinishOperation(
        operation->operation_id, WeightResidencyState::COLD, 0.0, 200);
    ASSERT_TRUE(finish.has_value());
    operation = metadata_store.Publish(*finish);
    ASSERT_TRUE(operation.has_value());
    EXPECT_EQ(300, operation->updated_at_ms);
    EXPECT_TRUE(
        restored.RestoreSnapshot(metadata_store.ExportSnapshot()).has_value());
}

TEST(WeightMetadataStoreTest, OperationProgressRejectsRegression) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto started = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(started.has_value());
    auto operation = metadata_store.Publish(*started);
    ASSERT_TRUE(operation.has_value());

    auto progress = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 2, operation->total_units, 2048,
        operation->total_bytes, "unit-2", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.5, 400);
    ASSERT_TRUE(progress.has_value());
    ASSERT_TRUE(metadata_store.Publish(*progress).has_value());

    auto units_regressed = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 1, operation->total_units, 2048,
        operation->total_bytes, "unit-1", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.5, 500);
    ASSERT_FALSE(units_regressed.has_value());
    EXPECT_EQ(WeightManagementError::CONFLICT, units_regressed.error());

    auto bytes_regressed = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 2, operation->total_units, 1024,
        operation->total_bytes, "unit-2", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.5, 500);
    ASSERT_FALSE(bytes_regressed.has_value());
    EXPECT_EQ(WeightManagementError::CONFLICT, bytes_regressed.error());

    auto totals_changed = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 2, operation->total_units + 1, 2048,
        operation->total_bytes, "unit-2", {}, WeightAvailabilityState::READY,
        WeightResidencyState::MIXED, 0.5, 500);
    ASSERT_FALSE(totals_changed.has_value());
    EXPECT_EQ(WeightManagementError::CONFLICT, totals_changed.error());
}

TEST(WeightMetadataStoreTest,
     RecordsRetryableOperationErrorWithoutChangingAvailability) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto started = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(started.has_value());
    auto operation = metadata_store.Publish(*started);
    ASSERT_TRUE(operation.has_value());
    const auto before = metadata_store.Get(ready.identity, 400);
    ASSERT_TRUE(before.has_value());

    auto failure = metadata_store.PrepareRecordOperationError(
        operation->operation_id, "cold replica write failed", 400);
    ASSERT_TRUE(failure.has_value());
    auto published = metadata_store.Publish(*failure);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ("cold replica write failed", published->message);
    EXPECT_EQ(400, published->updated_at_ms);

    const auto after = metadata_store.Get(ready.identity, 400);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(before->metadata, after->metadata);
    EXPECT_EQ(WeightAvailabilityState::READY, after->metadata.availability);
    EXPECT_EQ(WeightResidencyState::HOT, after->metadata.residency);

    auto retry = metadata_store.PrepareRecordOperationError(
        operation->operation_id, "cold replica write failed", 500);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);
    auto retried = metadata_store.Publish(*retry);
    ASSERT_TRUE(retried.has_value());
    EXPECT_EQ(400, retried->updated_at_ms);
}

TEST(WeightMetadataStoreTest,
     ManagedGroupLookupPreservesTenantAndDeletingGroups) {
    WeightMetadataStore metadata_store;
    auto first_identity = Identity();
    auto second_identity = first_identity;
    second_identity.tenant_id = "tenant-b";
    const auto first =
        PublishBegin(metadata_store, BeginRequest(first_identity));
    const auto second =
        PublishBegin(metadata_store, BeginRequest(second_identity));
    auto abort = metadata_store.PrepareAbortImport(
        AbortWeightImportRequest{
            .identity = first_identity,
            .expected_metadata_generation = first.metadata_generation,
        },
        200);
    ASSERT_TRUE(abort.has_value());
    ASSERT_TRUE(metadata_store.Publish(*abort).has_value());
    EXPECT_NE(first.manifest.payload_group_id,
              second.manifest.payload_group_id);
    EXPECT_TRUE(metadata_store.IsManagedGroup(first.manifest.payload_group_id));
    EXPECT_TRUE(
        metadata_store.IsManagedGroup(second.manifest.payload_group_id));
    EXPECT_FALSE(metadata_store.AllowsGroupMemberMutation(
        first.manifest.payload_group_id));
    EXPECT_TRUE(metadata_store.AllowsGroupMemberMutation(
        second.manifest.payload_group_id));
}

TEST(WeightMetadataStoreTest, ExpiredLeaseSelectionIsRevisionScoped) {
    WeightMetadataStore metadata_store;
    const auto first = PublishReady(metadata_store);
    auto second_identity = Identity("step-101", 8);
    auto importing =
        PublishBegin(metadata_store, BeginRequest(second_identity));
    auto manifest = Manifest();
    manifest.manifest_key = MakeWeightManifestKey(second_identity);
    manifest.payload_group_id = MakeWeightPayloadGroupId(second_identity);
    auto commit = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = second_identity,
            .expected_metadata_generation = importing.metadata_generation,
            .manifest = manifest,
        },
        200);
    ASSERT_TRUE(commit.has_value());
    auto second = metadata_store.Publish(*commit);
    ASSERT_TRUE(second.has_value());
    for (const auto& revision : {first, *second}) {
        for (uint64_t ttl : {5, 100}) {
            auto lease = metadata_store.PrepareAcquireLease(
                AcquireWeightRevisionLeaseRequest{
                    .identity = revision.identity,
                    .expected_metadata_generation =
                        revision.metadata_generation,
                    .holder = "reader-" + std::to_string(ttl),
                    .ttl_ms = ttl,
                },
                300);
            ASSERT_TRUE(lease.has_value());
            ASSERT_TRUE(metadata_store.Publish(*lease).has_value());
        }
    }
    auto expired = metadata_store.PrepareExpireLeases(305, first.identity);
    ASSERT_EQ(1u, expired.size());
    EXPECT_EQ(first.identity, expired.front().previous->identity);
    ASSERT_TRUE(metadata_store.Publish(expired.front()).has_value());
    EXPECT_TRUE(
        metadata_store.PrepareExpireLeases(305, first.identity).empty());
    EXPECT_EQ(1u, metadata_store.PrepareExpireLeases(305).size());
    EXPECT_EQ(3u, metadata_store.ExportSnapshot().leases.size());
}

TEST(WeightMetadataStoreTest, ActiveLeaseAllowsMigrationButBlocksDelete) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto lease_mutation = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        300);
    ASSERT_TRUE(lease_mutation.has_value());
    ASSERT_TRUE(metadata_store.Publish(*lease_mutation).has_value());

    auto operation = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        301);
    ASSERT_TRUE(operation.has_value());
    ASSERT_TRUE(metadata_store.Publish(*operation).has_value());

    auto deletion = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation + 1,
        },
        301);
    ASSERT_FALSE(deletion.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, deletion.error());
}

TEST(WeightMetadataStoreTest, LeasePublicationFencesPreparedDeletion) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto lease = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        300);
    auto deletion = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
        },
        301);
    ASSERT_TRUE(lease.has_value());
    ASSERT_TRUE(deletion.has_value());
    ASSERT_TRUE(metadata_store.Publish(*lease).has_value());

    auto published = metadata_store.Publish(*deletion);
    ASSERT_FALSE(published.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, published.error());
    EXPECT_EQ(WeightAvailabilityState::READY,
              metadata_store.Get(ready.identity, 301)->metadata.availability);
}

TEST(WeightMetadataStoreTest,
     MetadataMutationFencesPreparedResidencyOperation) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto operation = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        301);
    ASSERT_TRUE(operation.has_value());
    auto changed = metadata_store.PrepareReconcile(
        ready.identity, ready.metadata_generation,
        WeightAvailabilityState::DEGRADED, WeightResidencyState::HOT, 1.0, 302);
    ASSERT_TRUE(changed.has_value());
    ASSERT_TRUE(metadata_store.Publish(*changed).has_value());

    auto published = metadata_store.Publish(*operation);
    ASSERT_FALSE(published.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, published.error());
    EXPECT_FALSE(metadata_store.Get(ready.identity, 302)
                     ->metadata.operation_id.has_value());
}

TEST(WeightMetadataStoreTest,
     LeaseWithoutMetadataChangeAllowsPreparedMigration) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    const auto now_ms = ready.updated_at_ms;
    auto lease = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "same-timestamp-reader",
            .ttl_ms = 100,
        },
        now_ms);
    auto operation = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        now_ms + 1);
    ASSERT_TRUE(lease.has_value());
    ASSERT_TRUE(operation.has_value());
    ASSERT_TRUE(metadata_store.Publish(*lease).has_value());
    auto leased = metadata_store.Get(ready.identity, now_ms + 1);
    ASSERT_TRUE(leased.has_value());
    ASSERT_EQ(ready, leased->metadata);
    ASSERT_EQ(1u, leased->active_lease_count);
    auto published = metadata_store.Publish(*operation);
    ASSERT_TRUE(published.has_value());
    auto migrating = metadata_store.Get(ready.identity, now_ms + 1);
    ASSERT_TRUE(migrating.has_value());
    EXPECT_EQ(1u, migrating->active_lease_count);
    EXPECT_EQ(WeightResidencyState::HOT, migrating->metadata.residency);
    EXPECT_EQ(published->operation_id, migrating->metadata.operation_id);
    EXPECT_EQ(WeightResidencyState::COLD, published->target_residency);
}

TEST(WeightMetadataStoreTest, RejectsReadyRevisionWithoutReadableResidency) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto reconcile = metadata_store.PrepareReconcile(
        ready.identity, ready.metadata_generation,
        WeightAvailabilityState::READY, WeightResidencyState::ABSENT, 0.0, 300);
    ASSERT_FALSE(reconcile.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, reconcile.error());
    EXPECT_EQ(WeightResidencyState::HOT,
              metadata_store.Get(ready.identity, 300)->metadata.residency);
}

TEST(WeightMetadataStoreTest, CompletesResidencyOperationAndRetainsRecord) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto start = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(start.has_value());
    auto operation = metadata_store.Publish(*start);
    ASSERT_TRUE(operation.has_value());

    auto finish = metadata_store.PrepareFinishOperation(
        operation->operation_id, WeightResidencyState::COLD, 0.0, 400);
    ASSERT_TRUE(finish.has_value());
    auto completed = metadata_store.Publish(*finish);
    ASSERT_TRUE(completed.has_value());
    EXPECT_EQ("completed", completed->message);

    auto view = metadata_store.Get(ready.identity, 400);
    ASSERT_TRUE(view.has_value());
    EXPECT_FALSE(view->metadata.operation_id.has_value());
    EXPECT_EQ(WeightResidencyState::COLD, view->metadata.residency);
    EXPECT_EQ(ready.metadata_generation + 2,
              view->metadata.metadata_generation);
    EXPECT_EQ(*completed,
              *metadata_store.QueryOperation(completed->operation_id));
}

TEST(WeightMetadataStoreTest, OperationReplayAdvancesAllocatorWatermark) {
    WeightMetadataStore source;
    WeightMetadataStore replay_target;
    auto source_ready = PublishReady(source);
    auto target_ready = PublishReady(replay_target);
    ASSERT_EQ(source_ready, target_ready);

    auto replayed = source.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = source_ready.identity,
            .expected_metadata_generation = source_ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(replayed.has_value());
    ASSERT_TRUE(replay_target.Publish(*replayed).has_value());

    const auto snapshot = replay_target.ExportSnapshot();
    EXPECT_EQ(replayed->next->operation_id + 1, snapshot.next_operation_id);
    WeightMetadataStore restored;
    EXPECT_TRUE(restored.RestoreSnapshot(snapshot).has_value());

    auto finished = replay_target.PrepareFinishOperation(
        replayed->next->operation_id, WeightResidencyState::COLD, 0.0, 400);
    ASSERT_TRUE(finished.has_value());
    ASSERT_TRUE(replay_target.Publish(*finished).has_value());
    auto current = replay_target.Get(target_ready.identity, 400);
    ASSERT_TRUE(current.has_value());
    auto next = replay_target.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = target_ready.identity,
            .expected_metadata_generation =
                current->metadata.metadata_generation,
            .target_residency = WeightResidencyState::HOT,
        },
        500);
    ASSERT_TRUE(next.has_value());
    EXPECT_NE(replayed->next->operation_id, next->next->operation_id);
}

TEST(WeightMetadataStoreTest, OperationReplayRejectsExhaustedAllocatorId) {
    WeightMetadataStore source;
    WeightMetadataStore replay_target;
    auto ready = PublishReady(source);
    ASSERT_EQ(ready, PublishReady(replay_target));

    auto replayed = source.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(replayed.has_value());
    const auto exhausted = std::numeric_limits<uint64_t>::max();
    replayed->metadata.next->operation_id = exhausted;
    replayed->next->operation_id = exhausted;

    auto published = replay_target.Publish(*replayed);
    ASSERT_FALSE(published.has_value());
    EXPECT_EQ(WeightManagementError::GENERATION_EXHAUSTED, published.error());
}

TEST(WeightMetadataStoreTest, RestoresMultipleCompletedOperations) {
    WeightMetadataStore metadata_store;
    auto metadata = PublishReady(metadata_store);
    for (const auto target :
         {WeightResidencyState::COLD, WeightResidencyState::HOT}) {
        auto start = metadata_store.PrepareStartOperation(
            StartWeightResidencyOperationRequest{
                .identity = metadata.identity,
                .expected_metadata_generation = metadata.metadata_generation,
                .target_residency = target,
            },
            300 + metadata.metadata_generation);
        ASSERT_TRUE(start.has_value());
        auto operation = metadata_store.Publish(*start);
        ASSERT_TRUE(operation.has_value());
        auto finish = metadata_store.PrepareFinishOperation(
            operation->operation_id, target,
            target == WeightResidencyState::HOT ? 1.0 : 0.0,
            400 + metadata.metadata_generation);
        ASSERT_TRUE(finish.has_value());
        ASSERT_TRUE(metadata_store.Publish(*finish).has_value());
        auto view = metadata_store.Get(metadata.identity, 500);
        ASSERT_TRUE(view.has_value());
        metadata = view->metadata;
    }

    WeightMetadataStore restored;
    ASSERT_TRUE(
        restored.RestoreSnapshot(metadata_store.ExportSnapshot()).has_value());
    EXPECT_EQ(metadata, restored.Get(metadata.identity, 500)->metadata);
    EXPECT_EQ("completed", restored.QueryOperation(1)->message);
    EXPECT_EQ("completed", restored.QueryOperation(2)->message);
}

TEST(WeightMetadataStoreTest, RejectsUnknownSnapshotEnums) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto snapshot = metadata_store.ExportSnapshot();

    snapshot.metadata[0].availability =
        static_cast<WeightAvailabilityState>(255);
    WeightMetadataStore restored;
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT,
              restored.RestoreSnapshot(snapshot).error());

    auto start = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(start.has_value());
    ASSERT_TRUE(metadata_store.Publish(*start).has_value());
    snapshot = metadata_store.ExportSnapshot();
    snapshot.operations[0].kind = static_cast<WeightOperationKind>(255);
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT,
              restored.RestoreSnapshot(snapshot).error());

    snapshot = metadata_store.ExportSnapshot();
    snapshot.operations[0].target_residency = WeightResidencyState::MIXED;
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT,
              restored.RestoreSnapshot(snapshot).error());
}

TEST(WeightMetadataStoreTest, ValidatesSnapshotsWithoutReplacingExistingState) {
    WeightMetadataStore metadata_store;
    PublishReady(metadata_store);
    const auto baseline = metadata_store.ExportSnapshot();
    EXPECT_TRUE(ValidateWeightMetadataSnapshot(baseline).has_value());

    auto invalid = baseline;
    invalid.metadata.push_back(invalid.metadata.front());
    EXPECT_FALSE(ValidateWeightMetadataSnapshot(invalid).has_value());
    EXPECT_FALSE(metadata_store.RestoreSnapshot(invalid).has_value());
    EXPECT_EQ(baseline, metadata_store.ExportSnapshot());

    invalid = baseline;
    invalid.next_lease_id = 0;
    EXPECT_FALSE(ValidateWeightMetadataSnapshot(invalid).has_value());
    EXPECT_FALSE(metadata_store.RestoreSnapshot(invalid).has_value());
    EXPECT_EQ(baseline, metadata_store.ExportSnapshot());
}

TEST(WeightMetadataStoreTest, RejectsSnapshotWithLeaseOnDeletedRevision) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto lease = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        300);
    ASSERT_TRUE(lease.has_value());
    ASSERT_TRUE(metadata_store.Publish(*lease).has_value());
    auto snapshot = metadata_store.ExportSnapshot();
    ASSERT_EQ(1, snapshot.metadata.size());
    snapshot.metadata[0].availability = WeightAvailabilityState::DELETED;
    snapshot.metadata[0].residency = WeightResidencyState::ABSENT;
    snapshot.metadata[0].observed_hot_ratio = 0.0;

    WeightMetadataStore restored;
    auto result = restored.RestoreSnapshot(snapshot);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, result.error());
}

TEST(WeightMetadataStoreTest, RejectsSnapshotWithMismatchedOperationTotals) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto started = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        },
        300);
    ASSERT_TRUE(started.has_value());
    ASSERT_TRUE(metadata_store.Publish(*started).has_value());
    auto snapshot = metadata_store.ExportSnapshot();
    ASSERT_EQ(1, snapshot.operations.size());
    ++snapshot.operations[0].total_units;

    WeightMetadataStore restored;
    auto result = restored.RestoreSnapshot(snapshot);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, result.error());
}

TEST(WeightMetadataStoreTest, DeleteRetainsAbsentTombstone) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto start = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
        },
        300);
    ASSERT_TRUE(start.has_value());
    auto deleting = metadata_store.Publish(*start);
    ASSERT_TRUE(deleting.has_value());
    EXPECT_EQ(WeightAvailabilityState::DELETING, deleting->availability);

    auto finish = metadata_store.PrepareFinishDelete(
        ready.identity, deleting->metadata_generation, 400);
    ASSERT_TRUE(finish.has_value());
    auto deleted = metadata_store.Publish(*finish);
    ASSERT_TRUE(deleted.has_value());
    EXPECT_EQ(WeightAvailabilityState::DELETED, deleted->availability);
    EXPECT_EQ(WeightResidencyState::ABSENT, deleted->residency);
    EXPECT_TRUE(
        metadata_store.IsManagedGroup(deleted->manifest.payload_group_id));
}

TEST(WeightMetadataStoreTest, DeletedTombstoneRetryRequiresGenerationFence) {
    WeightMetadataStore metadata_store;
    auto ready = PublishReady(metadata_store);
    auto start = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
        },
        300);
    ASSERT_TRUE(start.has_value());
    auto deleting = metadata_store.Publish(*start);
    ASSERT_TRUE(deleting.has_value());
    auto finish = metadata_store.PrepareFinishDelete(
        ready.identity, deleting->metadata_generation, 400);
    ASSERT_TRUE(finish.has_value());
    auto deleted = metadata_store.Publish(*finish);
    ASSERT_TRUE(deleted.has_value());

    auto current = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = deleted->metadata_generation,
        },
        500);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(current->no_op);

    auto adjacent = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = deleted->metadata_generation - 1,
        },
        500);
    ASSERT_TRUE(adjacent.has_value());
    EXPECT_TRUE(adjacent->no_op);

    auto stale = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = ready.identity,
            .expected_metadata_generation = deleted->metadata_generation - 2,
        },
        500);
    ASSERT_FALSE(stale.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale.error());
}

TEST(WeightPolicyStateTest, UpdatePolicyPreservesMonotonicTimeOnClockRollback) {
    for (const auto mode :
         {WeightMigrationMode::MANUAL, WeightMigrationMode::PINNED}) {
        WeightMetadataStore metadata_store;
        const auto ready = PublishReady(metadata_store);
        auto update = metadata_store.PrepareUpdatePolicy(
            UpdateWeightPolicyRequest{
                .identity = ready.identity,
                .expected_metadata_generation = ready.metadata_generation,
                .policy = {.preferred_residency = WeightResidencyState::COLD,
                           .migration_mode = mode},
            },
            50);
        ASSERT_TRUE(update.has_value());
        auto published = metadata_store.Publish(*update);
        ASSERT_TRUE(published.has_value());
        EXPECT_EQ(ready.updated_at_ms, published->updated_at_ms);
        if (update->operation.has_value()) {
            EXPECT_EQ(ready.updated_at_ms, update->operation->started_at_ms);
            EXPECT_EQ(ready.updated_at_ms, update->operation->updated_at_ms);
        }
        WeightMetadataStore restored;
        ASSERT_TRUE(restored.RestoreSnapshot(metadata_store.ExportSnapshot())
                        .has_value());
        EXPECT_EQ(metadata_store.ExportSnapshot(), restored.ExportSnapshot());
    }
}

TEST(WeightPolicyStateTest, UpdatePinnedPolicyRetryKeepsPendingConvergence) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishReady(metadata_store);
    const UpdateWeightPolicyRequest request{
        .identity = ready.identity,
        .expected_metadata_generation = ready.metadata_generation,
        .policy = {.preferred_residency = WeightResidencyState::MIXED,
                   .mixed_hot_ratio = 0.3,
                   .migration_mode = WeightMigrationMode::PINNED},
    };
    auto update = metadata_store.PrepareUpdatePolicy(request, 300);
    ASSERT_TRUE(update.has_value());
    auto published = metadata_store.Publish(*update);
    ASSERT_TRUE(published.has_value());
    const auto pending = metadata_store.ExportSnapshot();
    for (const auto generation :
         {ready.metadata_generation, published->metadata_generation}) {
        auto retry_request = request;
        retry_request.expected_metadata_generation = generation;
        auto retry = metadata_store.PrepareUpdatePolicy(retry_request, 301);
        ASSERT_TRUE(retry.has_value());
        EXPECT_TRUE(retry->no_op);
        ASSERT_TRUE(metadata_store.Publish(*retry).has_value());
        EXPECT_EQ(pending, metadata_store.ExportSnapshot());
    }
    auto stale = request;
    stale.expected_metadata_generation = 99;
    auto stale_retry = metadata_store.PrepareUpdatePolicy(stale, 302);
    ASSERT_FALSE(stale_retry.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale_retry.error());
    auto different = request;
    different.policy.mixed_hot_ratio = 0.4;
    auto blocked = metadata_store.PrepareUpdatePolicy(different, 302);
    ASSERT_FALSE(blocked.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, blocked.error());
}

TEST(WeightMetadataStoreTest, OnlyOneConcurrentCasCandidatePublishes) {
    WeightMetadataStore metadata_store;
    auto importing = PublishBegin(metadata_store, BeginRequest());
    auto request = CommitWeightImportRequest{
        .identity = importing.identity,
        .expected_metadata_generation = importing.metadata_generation,
        .manifest = Manifest(),
    };
    auto first = metadata_store.PrepareCommitImport(request, 200);
    auto second = metadata_store.PrepareCommitImport(request, 201);
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(second.has_value());

    std::atomic<int> successes{0};
    std::vector<std::thread> threads;
    threads.emplace_back([&] {
        if (metadata_store.Publish(*first).has_value()) {
            ++successes;
        }
    });
    threads.emplace_back([&] {
        if (metadata_store.Publish(*second).has_value()) {
            ++successes;
        }
    });
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(1, successes.load());
}

BeginWeightImportRequest PolicyBeginRequest(
    std::optional<WeightStoragePolicy> policy = std::nullopt) {
    auto request = BeginRequest();
    request.policy = policy;
    request.affinity_summary.affinity_count = 2;
    return request;
}

WeightRevisionMetadata PublishPolicyBegin(
    WeightMetadataStore& metadata_store,
    std::optional<WeightStoragePolicy> policy = std::nullopt) {
    return PublishBegin(metadata_store, PolicyBeginRequest(policy));
}

WeightRevisionMetadata PublishPolicyCommit(
    WeightMetadataStore& metadata_store,
    std::optional<WeightStoragePolicy> policy = std::nullopt) {
    const auto importing = PublishPolicyBegin(metadata_store, policy);
    auto mutation = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = importing.identity,
            .expected_metadata_generation = importing.metadata_generation,
            .manifest = Manifest(),
        },
        200);
    EXPECT_TRUE(mutation.has_value());
    auto published = metadata_store.Publish(*mutation);
    EXPECT_TRUE(published.has_value());
    return *published;
}

TEST(WeightPolicyStateTest, DefaultsPolicyAndPersistsAffinitySummary) {
    WeightMetadataStore metadata_store;
    const auto importing = PublishPolicyBegin(metadata_store);

    EXPECT_EQ(WeightResidencyState::MIXED,
              importing.policy.preferred_residency);
    EXPECT_DOUBLE_EQ(0.5, importing.policy.mixed_hot_ratio);
    EXPECT_EQ(WeightMigrationMode::MANUAL, importing.policy.migration_mode);
    EXPECT_EQ(WeightResidencyState::UNKNOWN, importing.residency);
    EXPECT_FALSE(importing.operation_id.has_value());
    EXPECT_EQ(2, importing.affinity_count);
    EXPECT_EQ(std::string(64, 'c'), importing.affinity_digest);
    EXPECT_DOUBLE_EQ(0.0, importing.observed_hot_ratio);
}

TEST(WeightPolicyStateTest, CommitPublishesReadyHotAndMigrationAtomically) {
    WeightMetadataStore metadata_store;
    const auto importing = PublishPolicyBegin(metadata_store);
    auto mutation = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = importing.identity,
            .expected_metadata_generation = importing.metadata_generation,
            .manifest = Manifest(),
        },
        200);
    ASSERT_TRUE(mutation.has_value());
    ASSERT_TRUE(mutation->operation.has_value());

    auto ready = metadata_store.Publish(*mutation);
    ASSERT_TRUE(ready.has_value());
    EXPECT_EQ(WeightAvailabilityState::READY, ready->availability);
    EXPECT_EQ(WeightResidencyState::HOT, ready->residency);
    EXPECT_DOUBLE_EQ(1.0, ready->observed_hot_ratio);
    ASSERT_TRUE(ready->operation_id.has_value());

    auto operation = metadata_store.QueryOperation(*ready->operation_id);
    ASSERT_TRUE(operation.has_value());
    EXPECT_EQ(WeightOperationKind::MIGRATING, operation->kind);
    EXPECT_EQ(WeightResidencyState::MIXED, operation->target_residency);
    ASSERT_TRUE(operation->target_hot_ratio.has_value());
    EXPECT_DOUBLE_EQ(0.5, *operation->target_hot_ratio);
    EXPECT_EQ(2, operation->total_units);
    EXPECT_EQ(4096, operation->total_bytes);
}

TEST(WeightPolicyStateTest, HotCommitDoesNotCreateMigration) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::PINNED,
                        });

    EXPECT_EQ(WeightResidencyState::HOT, ready.residency);
    EXPECT_FALSE(ready.operation_id.has_value());
}

TEST(WeightPolicyStateTest, PinnedPolicyRejectsExplicitMigration) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::PINNED,
                        });

    auto migration = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::COLD,
            .mixed_hot_ratio = std::nullopt,
        },
        300);

    ASSERT_FALSE(migration.has_value());
    EXPECT_EQ(WeightManagementError::POLICY_UNSATISFIABLE, migration.error());
    const auto unchanged = metadata_store.Get(ready.identity, 301);
    ASSERT_TRUE(unchanged.has_value());
    EXPECT_EQ(ready.metadata_generation,
              unchanged->metadata.metadata_generation);
    EXPECT_FALSE(unchanged->metadata.operation_id.has_value());
}

TEST(WeightPolicyStateTest, UpdatePinnedPolicyPublishesConvergenceAtomically) {
    for (const auto target :
         {WeightResidencyState::COLD, WeightResidencyState::MIXED}) {
        WeightMetadataStore metadata_store;
        const auto ready = PublishPolicyCommit(
            metadata_store,
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
            });
        auto update = metadata_store.PrepareUpdatePolicy(
            UpdateWeightPolicyRequest{
                .identity = ready.identity,
                .expected_metadata_generation = ready.metadata_generation,
                .policy =
                    WeightStoragePolicy{
                        .preferred_residency = target,
                        .migration_mode = WeightMigrationMode::PINNED,
                    },
            },
            300);
        ASSERT_TRUE(update.has_value());
        ASSERT_TRUE(update->operation.has_value());
        ASSERT_TRUE(update->next->operation_id.has_value());
        EXPECT_EQ(update->operation->operation_id, *update->next->operation_id);
        EXPECT_EQ(target, update->operation->target_residency);
        EXPECT_EQ(update->next->metadata_generation,
                  update->operation->fenced_metadata_generation);
        EXPECT_FALSE(
            metadata_store.QueryOperation(update->operation->operation_id)
                .has_value());
        const auto unchanged = metadata_store.Get(ready.identity, 301);
        ASSERT_TRUE(unchanged.has_value());
        EXPECT_EQ(ready, unchanged->metadata);
        auto published = metadata_store.Publish(*update);
        ASSERT_TRUE(published.has_value());
        ASSERT_TRUE(published->operation_id.has_value());
        EXPECT_TRUE(metadata_store.QueryOperation(*published->operation_id)
                        .has_value());
        auto finish = metadata_store.PrepareFinishOperation(
            *published->operation_id, target,
            target == WeightResidencyState::COLD ? 0.0 : 0.3, 400);
        ASSERT_TRUE(finish.has_value());
        ASSERT_TRUE(metadata_store.Publish(*finish).has_value());
        const auto converged = metadata_store.Get(ready.identity, 401);
        ASSERT_TRUE(converged.has_value());
        EXPECT_FALSE(converged->metadata.operation_id.has_value());
        EXPECT_EQ(target, converged->metadata.residency);
    }
}

TEST(WeightPolicyStateTest, UpdateAcceptsPinnedPolicyWithSatisfiedTarget) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                        });
    const UpdateWeightPolicyRequest request{
        .identity = ready.identity,
        .expected_metadata_generation = ready.metadata_generation,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::PINNED,
            },
    };
    auto update = metadata_store.PrepareUpdatePolicy(request, 300);
    ASSERT_TRUE(update.has_value());
    auto published = metadata_store.Publish(*update);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(request.policy, published->policy);
    auto retry = metadata_store.PrepareUpdatePolicy(request, 301);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);
}

TEST(WeightPolicyStateTest, UpdateRejectsMixedPolicyWithSingleAffinity) {
    WeightMetadataStore metadata_store;
    auto request = PolicyBeginRequest(WeightStoragePolicy{
        .preferred_residency = WeightResidencyState::HOT,
    });
    request.affinity_summary.affinity_count = 1;
    auto importing = metadata_store.PrepareBeginImport(request, 100);
    ASSERT_TRUE(importing.has_value());
    ASSERT_TRUE(metadata_store.Publish(*importing).has_value());
    auto commit = metadata_store.PrepareCommitImport(
        CommitWeightImportRequest{
            .identity = request.identity,
            .expected_metadata_generation =
                importing->next->metadata_generation,
            .manifest = Manifest(),
        },
        200);
    ASSERT_TRUE(commit.has_value());
    auto ready = metadata_store.Publish(*commit);
    ASSERT_TRUE(ready.has_value());
    auto update = metadata_store.PrepareUpdatePolicy(
        UpdateWeightPolicyRequest{
            .identity = ready->identity,
            .expected_metadata_generation = ready->metadata_generation,
            .policy = WeightStoragePolicy{},
        },
        300);
    ASSERT_FALSE(update.has_value());
    EXPECT_EQ(WeightManagementError::POLICY_UNSATISFIABLE, update.error());
    const auto unchanged = metadata_store.Get(ready->identity, 301);
    ASSERT_TRUE(unchanged.has_value());
    EXPECT_EQ(*ready, unchanged->metadata);
}

TEST(WeightPolicyStateTest, UpdatePinnedDegradedTargetCreatesConvergence) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                        });
    auto degraded = metadata_store.PrepareReconcile(
        ready.identity, ready.metadata_generation,
        WeightAvailabilityState::DEGRADED, WeightResidencyState::COLD, 0.0,
        250);
    ASSERT_TRUE(degraded.has_value());
    auto published = metadata_store.Publish(*degraded);
    ASSERT_TRUE(published.has_value());
    auto update = metadata_store.PrepareUpdatePolicy(
        UpdateWeightPolicyRequest{
            .identity = ready.identity,
            .expected_metadata_generation = published->metadata_generation,
            .policy =
                WeightStoragePolicy{
                    .preferred_residency = WeightResidencyState::COLD,
                    .migration_mode = WeightMigrationMode::PINNED,
                },
        },
        300);
    ASSERT_TRUE(update.has_value());
    ASSERT_TRUE(update->operation.has_value());
    EXPECT_EQ(WeightResidencyState::COLD, update->operation->target_residency);
    auto pinned = metadata_store.Publish(*update);
    ASSERT_TRUE(pinned.has_value());
    EXPECT_TRUE(pinned->operation_id.has_value());
}

TEST(WeightPolicyStateTest, UpdatePolicyIsCasFencedIdempotentAndExclusive) {
    WeightMetadataStore metadata_store;
    auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::MANUAL,
                        });
    const UpdateWeightPolicyRequest request{
        .identity = ready.identity,
        .expected_metadata_generation = ready.metadata_generation,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::COLD,
                .mixed_hot_ratio = 0.5,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
    };
    auto update = metadata_store.PrepareUpdatePolicy(request, 300);
    ASSERT_TRUE(update.has_value());
    auto updated = metadata_store.Publish(*update);
    ASSERT_TRUE(updated.has_value());
    EXPECT_EQ(WeightResidencyState::COLD, updated->policy.preferred_residency);

    auto retry = metadata_store.PrepareUpdatePolicy(request, 301);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);

    auto stale = request;
    stale.expected_metadata_generation = 99;
    auto stale_result = metadata_store.PrepareUpdatePolicy(stale, 302);
    ASSERT_FALSE(stale_result.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale_result.error());

    auto migration = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = updated->identity,
            .expected_metadata_generation = updated->metadata_generation,
            .target_residency = WeightResidencyState::MIXED,
            .mixed_hot_ratio = 0.25,
        },
        400);
    ASSERT_TRUE(migration.has_value());
    ASSERT_TRUE(metadata_store.Publish(*migration).has_value());

    auto update_while_migrating = request;
    update_while_migrating.expected_metadata_generation =
        updated->metadata_generation + 1;
    auto blocked_update =
        metadata_store.PrepareUpdatePolicy(update_while_migrating, 401);
    ASSERT_FALSE(blocked_update.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, blocked_update.error());

    auto second_migration = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = updated->identity,
            .expected_metadata_generation = updated->metadata_generation + 1,
            .target_residency = WeightResidencyState::COLD,
            .mixed_hot_ratio = std::nullopt,
        },
        401);
    ASSERT_FALSE(second_migration.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, second_migration.error());

    auto deletion = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = updated->identity,
            .expected_metadata_generation = updated->metadata_generation + 1,
        },
        401);
    ASSERT_FALSE(deletion.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, deletion.error());
}

TEST(WeightPolicyStateTest, LeaseRemainsAvailableDuringMigration) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::MANUAL,
                        });
    auto migration = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::MIXED,
            .mixed_hot_ratio = 0.5,
        },
        300);
    ASSERT_TRUE(migration.has_value());
    auto operation = metadata_store.Publish(*migration);
    ASSERT_TRUE(operation.has_value());

    auto lease = metadata_store.PrepareAcquireLease(
        AcquireWeightRevisionLeaseRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation + 1,
            .holder = "worker-1",
            .ttl_ms = 100,
        },
        301);
    ASSERT_TRUE(lease.has_value());
    EXPECT_TRUE(metadata_store.Publish(*lease).has_value());
}

TEST(WeightPolicyStateTest, TracksUnitAndByteProgress) {
    WeightMetadataStore metadata_store;
    const auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::MANUAL,
                        });
    auto migration = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .target_residency = WeightResidencyState::MIXED,
            .mixed_hot_ratio = 0.5,
        },
        300);
    ASSERT_TRUE(migration.has_value());
    auto operation = metadata_store.Publish(*migration);
    ASSERT_TRUE(operation.has_value());

    auto progress = metadata_store.PrepareUpdateOperationProgress(
        operation->operation_id, 1, 2, 1024, 4096, {}, {},
        WeightAvailabilityState::READY, WeightResidencyState::HOT, 1.0, 301);
    ASSERT_TRUE(progress.has_value());
    auto published = metadata_store.Publish(*progress);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(1, published->processed_units);
    EXPECT_EQ(2, published->total_units);
    EXPECT_EQ(1024, published->processed_bytes);
    EXPECT_EQ(4096, published->total_bytes);
}

TEST(WeightMetadataStoreTest, GroupProjectionPreservesTenantAndDeletingGroups) {
    WeightMetadataStore metadata_store;
    auto first_identity = Identity();
    auto second_identity = first_identity;
    second_identity.tenant_id = "tenant-b";
    const auto first =
        PublishBegin(metadata_store, BeginRequest(first_identity));
    const auto second =
        PublishBegin(metadata_store, BeginRequest(second_identity));
    auto abort = metadata_store.PrepareAbortImport(
        AbortWeightImportRequest{
            .identity = first_identity,
            .expected_metadata_generation = first.metadata_generation,
        },
        200);
    ASSERT_TRUE(abort.has_value());
    ASSERT_TRUE(metadata_store.Publish(*abort).has_value());
    EXPECT_NE(first.manifest.payload_group_id,
              second.manifest.payload_group_id);
    EXPECT_TRUE(metadata_store.IsManagedGroup(first.manifest.payload_group_id));
    EXPECT_TRUE(
        metadata_store.IsManagedGroup(second.manifest.payload_group_id));
    EXPECT_FALSE(metadata_store.AllowsGroupMemberMutation(
        first.manifest.payload_group_id));
    EXPECT_TRUE(metadata_store.AllowsGroupMemberMutation(
        second.manifest.payload_group_id));
}

TEST(WeightPolicyStateTest, UpdatePinnedMixedAcceptsClosestAffinityRatio) {
    const auto plan =
        PlanMixedWeightResidency({{.affinity_id = "a", .logical_bytes = 3},
                                  {.affinity_id = "b", .logical_bytes = 7}},
                                 0.5);
    ASSERT_TRUE(plan.has_value());
    const double observed_ratio = static_cast<double>(plan->hot_logical_bytes) /
                                  plan->total_logical_bytes;
    ASSERT_NE(0.5, observed_ratio);
    WeightMetadataStore metadata_store;
    const auto migrating = PublishPolicyCommit(metadata_store);
    ASSERT_TRUE(migrating.operation_id.has_value());
    auto finish = metadata_store.PrepareFinishOperation(
        *migrating.operation_id, WeightResidencyState::MIXED, 0.3, 250);
    ASSERT_TRUE(finish.has_value());
    ASSERT_TRUE(metadata_store.Publish(*finish).has_value());
    const auto ready = metadata_store.Get(migrating.identity, 251);
    ASSERT_TRUE(ready.has_value());
    UpdateWeightPolicyRequest request{
        .identity = migrating.identity,
        .expected_metadata_generation = ready->metadata.metadata_generation,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::MIXED,
                .mixed_hot_ratio = 0.5,
                .migration_mode = WeightMigrationMode::PINNED,
            },
    };
    auto accepted = metadata_store.PrepareUpdatePolicy(request, 301);
    ASSERT_TRUE(accepted.has_value());
    ASSERT_TRUE(accepted->operation.has_value());
    EXPECT_EQ(0.5, accepted->operation->target_hot_ratio);
    auto published = metadata_store.Publish(*accepted);
    ASSERT_TRUE(published.has_value());
    EXPECT_EQ(request.policy, published->policy);
    ASSERT_TRUE(published->operation_id.has_value());
    auto converged = metadata_store.PrepareFinishOperation(
        *published->operation_id, WeightResidencyState::MIXED, observed_ratio,
        400);
    ASSERT_TRUE(converged.has_value());
    ASSERT_TRUE(metadata_store.Publish(*converged).has_value());
    const auto current = metadata_store.Get(migrating.identity, 401);
    ASSERT_TRUE(current.has_value());
    EXPECT_FALSE(current->metadata.operation_id.has_value());
    EXPECT_DOUBLE_EQ(observed_ratio, current->metadata.observed_hot_ratio);
}

TEST(WeightPolicyStateTest, ManualPolicyUpdateDoesNotStartMigration) {
    WeightMetadataStore metadata_store;
    auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::MANUAL,
                        });
    auto update = metadata_store.PrepareUpdatePolicy(
        UpdateWeightPolicyRequest{
            .identity = ready.identity,
            .expected_metadata_generation = ready.metadata_generation,
            .policy =
                WeightStoragePolicy{
                    .preferred_residency = WeightResidencyState::COLD,
                    .mixed_hot_ratio = 0.5,
                    .migration_mode = WeightMigrationMode::MANUAL,
                },
        },
        300);

    ASSERT_TRUE(update.has_value());
    EXPECT_FALSE(update->operation.has_value());
    auto updated = metadata_store.Publish(*update);
    ASSERT_TRUE(updated.has_value());
    EXPECT_FALSE(updated->operation_id.has_value());
    EXPECT_EQ(WeightResidencyState::HOT, updated->residency);
}

TEST(WeightPolicyStateTest,
     AutoPolicyUpdateCreatesFencedMigrationAndIsIdempotent) {
    WeightMetadataStore metadata_store;
    auto ready = PublishPolicyCommit(
        metadata_store, WeightStoragePolicy{
                            .preferred_residency = WeightResidencyState::HOT,
                            .mixed_hot_ratio = 0.5,
                            .migration_mode = WeightMigrationMode::MANUAL,
                        });
    const UpdateWeightPolicyRequest request{
        .identity = ready.identity,
        .expected_metadata_generation = ready.metadata_generation,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::COLD,
                .mixed_hot_ratio = 0.5,
                .migration_mode = WeightMigrationMode::AUTO,
            },
    };
    auto update = metadata_store.PrepareUpdatePolicy(request, 300);
    ASSERT_TRUE(update.has_value());
    ASSERT_TRUE(update->operation.has_value());
    EXPECT_EQ(WeightResidencyState::COLD, update->operation->target_residency);
    auto updated = metadata_store.Publish(*update);
    ASSERT_TRUE(updated.has_value());
    EXPECT_EQ(WeightResidencyState::COLD, updated->policy.preferred_residency);
    ASSERT_TRUE(updated->operation_id.has_value());

    auto retry = metadata_store.PrepareUpdatePolicy(request, 301);
    ASSERT_TRUE(retry.has_value());
    EXPECT_TRUE(retry->no_op);

    auto stale = request;
    stale.expected_metadata_generation = 99;
    auto stale_result = metadata_store.PrepareUpdatePolicy(stale, 302);
    ASSERT_FALSE(stale_result.has_value());
    EXPECT_EQ(WeightManagementError::STALE_GENERATION, stale_result.error());

    auto update_while_migrating = request;
    update_while_migrating.policy.preferred_residency =
        WeightResidencyState::HOT;
    update_while_migrating.expected_metadata_generation =
        updated->metadata_generation;
    auto blocked_update =
        metadata_store.PrepareUpdatePolicy(update_while_migrating, 401);
    ASSERT_FALSE(blocked_update.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, blocked_update.error());

    auto second_migration = metadata_store.PrepareStartOperation(
        StartWeightResidencyOperationRequest{
            .identity = updated->identity,
            .expected_metadata_generation = updated->metadata_generation,
            .target_residency = WeightResidencyState::MIXED,
            .mixed_hot_ratio = 0.25,
        },
        401);
    ASSERT_FALSE(second_migration.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, second_migration.error());

    auto deletion = metadata_store.PrepareDelete(
        DeleteWeightRevisionRequest{
            .identity = updated->identity,
            .expected_metadata_generation = updated->metadata_generation,
        },
        401);
    ASSERT_FALSE(deletion.has_value());
    EXPECT_EQ(WeightManagementError::BUSY, deletion.error());
}

}  // namespace
}  // namespace mooncake
