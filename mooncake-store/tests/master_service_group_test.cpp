#include "master_service_test_fixture.h"
#include "metadata_store.h"
#include "rpc_service.h"

#include <glog/logging.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <vector>

namespace mooncake::test {

TEST_F(MasterServiceTest, ResidencyAffinitySurvivesPutAndUpsert) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    const std::string key = "affinity-upsert";
    ReplicateConfig config;
    config.residency_affinity_ids = std::vector<std::string>{"opaque-unit"};
    config.session_ids = std::vector<std::string>{"write-session"};
    ASSERT_TRUE(service.PutStart(context.client_id, key, tenant, 1024, config));
    ASSERT_TRUE(service.PutEnd(context.client_id, ObjectMeta{key, 0x1234},
                               tenant, ReplicaType::MEMORY));
    auto check = [&](uint64_t size) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant, key});
        ASSERT_TRUE(accessor.Exists());
        const auto& metadata = accessor.Get();
        EXPECT_EQ("opaque-unit", metadata.residency_affinity_id);
        EXPECT_EQ("write-session", metadata.session_id);
        for (const auto& encoded :
             {MasterServiceTestPeer::SerializeMetadataForOpLogForTesting(
                  service, metadata),
              MasterServiceTestPeer::
                  SerializeMetadataForOpLogFromReplicaDescriptorsForTesting(
                      service, metadata, {})}) {
            auto payload = struct_pack::deserialize<MetadataPayload>(encoded);
            ASSERT_TRUE(payload);
            EXPECT_EQ(size, payload->size);
            EXPECT_EQ("opaque-unit",
                      payload->residency_affinity_id.value_or(""));
            EXPECT_EQ("write-session", payload->session_id.value_or(""));
            EXPECT_EQ(std::optional<uint64_t>(0x1234),
                      payload->object_checksum);
        }
    };
    check(1024);
    for (uint64_t size : {1024, 2048}) {
        auto conflicting = config;
        conflicting.residency_affinity_ids =
            std::vector<std::string>{"different-unit"};
        auto rejected = service.UpsertStart(context.client_id, key, tenant,
                                            size, conflicting);
        ASSERT_FALSE(rejected);
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, rejected.error());
        config.residency_affinity_ids.reset();
        ASSERT_TRUE(
            service.UpsertStart(context.client_id, key, tenant, size, config));
        ASSERT_TRUE(service.UpsertEnd(context.client_id,
                                      ObjectMeta{key, 0x1234}, tenant,
                                      ReplicaType::MEMORY));
        check(size);
    }
}

TEST_F(MasterServiceTest, ResidencyAffinitySurvivesPreemptedUpsertRetry) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    const std::string key = "affinity-upsert-retry";
    ReplicateConfig config;
    config.residency_affinity_ids = std::vector<std::string>{"opaque-unit"};
    ASSERT_TRUE(service.PutStart(context.client_id, key, tenant, 1024, config));
    ASSERT_TRUE(
        service.PutEnd(context.client_id, key, tenant, ReplicaType::MEMORY));
    config.residency_affinity_ids.reset();
    ASSERT_TRUE(
        service.UpsertStart(context.client_id, key, tenant, 1024, config));
    ASSERT_TRUE(
        service.UpsertStart(context.client_id, key, tenant, 1024, config));
    ASSERT_TRUE(
        service.UpsertEnd(context.client_id, key, tenant, ReplicaType::MEMORY));
    MasterServiceTestPeer::MetadataAccessorRO accessor(
        &service, MasterServiceTestPeer::ObjectIdentity{tenant, key});
    ASSERT_TRUE(accessor.Exists());
    EXPECT_EQ("opaque-unit", accessor.Get().residency_affinity_id);
}

TEST_F(MasterServiceTest, ResidencyAffinityBatchOrderAndInvalidCounts) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    const std::vector<std::string> keys{"affinity-a", "affinity-b"};
    ReplicateConfig config;
    config.residency_affinity_ids = std::vector<std::string>{"unit-a", ""};
    auto starts = service.BatchUpsertStart(context.client_id, keys, tenant,
                                           {1024, 1024}, config);
    ASSERT_EQ(2u, starts.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(starts[i]);
        ASSERT_TRUE(service.PutEnd(context.client_id, keys[i], tenant,
                                   ReplicaType::MEMORY));
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant, keys[i]});
        ASSERT_TRUE(accessor.Exists());
        EXPECT_EQ(config.residency_affinity_ids->at(i),
                  accessor.Get().residency_affinity_id);
    }
    auto upserts = service.BatchUpsertStart(context.client_id, keys, tenant,
                                            {2048, 2048}, config);
    ASSERT_EQ(2u, upserts.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(upserts[i]);
        ASSERT_TRUE(service.UpsertEnd(context.client_id, keys[i], tenant,
                                      ReplicaType::MEMORY));
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant, keys[i]});
        ASSERT_TRUE(accessor.Exists());
        EXPECT_EQ(config.residency_affinity_ids->at(i),
                  accessor.Get().residency_affinity_id);
    }
    config.residency_affinity_ids = std::vector<std::string>{"one"};
    for (const auto& result : service.BatchUpsertStart(
             context.client_id, keys, tenant, {1024, 1024}, config)) {
        ASSERT_FALSE(result);
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }
    config.residency_affinity_ids = std::vector<std::string>{};
    auto put = service.PutStart(context.client_id, "invalid-affinity", tenant,
                                1024, config);
    ASSERT_FALSE(put);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, put.error());
    auto upsert =
        service.UpsertStart(context.client_id, keys[0], tenant, 1024, config);
    ASSERT_FALSE(upsert);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, upsert.error());
}

TEST_F(MasterServiceTest, RemoveAllPreservesManagedGroupImportedDuringScan) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const UUID client_id = context.client_id;
    WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "concurrent-scan",
        .revision = "step-1",
        .weight_generation = 1,
    };
    const std::string manifest_key = MakeWeightManifestKey(identity);
    const std::string payload_key = "concurrent-scan-payload";
    const std::string ordinary_key = "concurrent-scan-ordinary";
    ReplicateConfig ordinary;
    ordinary.replica_num = 1;
    PutCompletedObject(service, client_id, ordinary_key, ordinary, 1024);

    std::promise<void> paused;
    std::promise<void> resume;
    auto paused_future = paused.get_future();
    const auto resume_future = resume.get_future().share();
    std::atomic<bool> gate_timed_out{false};
    MasterServiceTestPeer(service).SetRemoveAllTenantHookForTesting(
        [&](const TenantId& tenant_id) {
            if (!tenant_id.IsDefault()) return;
            paused.set_value();
            gate_timed_out = resume_future.wait_for(std::chrono::seconds(10)) !=
                             std::future_status::ready;
        });
    auto sweep =
        std::async(std::launch::async, [&] { return service.RemoveAll(true); });
    const bool reached = paused_future.wait_for(std::chrono::seconds(3)) ==
                         std::future_status::ready;
    bool published = false;
    if (reached) {
        auto importing = service.BeginWeightImport(BeginWeightImportRequest{
            .identity = identity,
            .payload_group_id = {},
            .expected_payload_count = 1,
            .expected_logical_bytes = 1024,
            .policy =
                WeightStoragePolicy{
                    .preferred_residency = WeightResidencyState::HOT,
                    .migration_mode = WeightMigrationMode::MANUAL},
            .affinity_summary = {.affinity_count = 1,
                                 .affinity_digest =
                                     ComputeWeightAffinityMappingSha256(
                                         {{payload_key, 1024, "payload"}})},
        });
        if (importing) {
            ReplicateConfig config;
            config.replica_num = 1;
            config.group_ids =
                std::vector<std::string>{importing->manifest.payload_group_id};
            config.data_type = ObjectDataType::WEIGHT;
            config.residency_affinity_ids = std::vector<std::string>{"payload"};
            PutCompletedObject(service, client_id, payload_key, config, 1024);
            config.data_type = ObjectDataType::METADATA;
            config.residency_affinity_ids.reset();
            PutCompletedObject(service, client_id, manifest_key, config, 128);
            auto ready = service.CommitWeightImport(CommitWeightImportRequest{
                .identity = identity,
                .expected_metadata_generation = importing->metadata_generation,
                .manifest =
                    WeightManifestReference{
                        .manifest_key = manifest_key,
                        .manifest_sha256 = std::string(64, 'a'),
                        .payload_group_id =
                            importing->manifest.payload_group_id,
                        .payload_keys_sha256 =
                            ComputeWeightPayloadKeysSha256({payload_key}),
                        .payload_count = 1,
                        .logical_bytes = 1024,
                    },
            });
            published =
                ready && ready->availability == WeightAvailabilityState::READY;
        }
    }
    resume.set_value();
    const auto removed = sweep.get();
    MasterServiceTestPeer(service).SetRemoveAllTenantHookForTesting(nullptr);
    ASSERT_TRUE(reached);
    ASSERT_TRUE(published);
    ASSERT_FALSE(gate_timed_out);
    EXPECT_EQ(1, removed);
    EXPECT_FALSE(
        service.ExistKey(ordinary_key, TenantId::Default()).value_or(true));
    EXPECT_TRUE(
        service.ExistKey(payload_key, TenantId::Default()).value_or(false));
    EXPECT_TRUE(
        service.ExistKey(manifest_key, TenantId::Default()).value_or(false));
}

TEST_F(MasterServiceTest, GroupedLeaseRefreshNearExpiryProtectsCurrentMembers) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(200).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "lease_group_key_a";
    const std::string key_b = "lease_group_key_b";
    const std::string group_id = key_a + "_group";

    ReplicateConfig config_a;
    config_a.replica_num = 1;
    config_a.group_ids = std::vector<std::string>{group_id};
    ReplicateConfig config_b = config_a;

    PutCompletedObject(*service_, client_id, key_a, config_a);
    PutCompletedObject(*service_, client_id, key_b, config_b);

    auto exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto remove_group_peer = service_->Remove(key_b, TenantId::Default());
    ASSERT_FALSE(remove_group_peer.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_group_peer.error());

    EXPECT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
}

TEST_F(MasterServiceTest, GroupedEvictionSkipsUnsafeMembersAndEvictsSafePeers) {
    constexpr size_t kSegmentSize = 4 * 1024 * 1024;
    constexpr size_t kObjectSize = 2 * 1024 * 1024;
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "grouped_mixed_safety_segment",
                             kDefaultSegmentBase, kSegmentSize);
    const UUID client_id = generate_uuid();

    const std::string safe_key = "grouped_mixed_safe_key";
    const std::string hard_pinned_key = "grouped_mixed_hard_pinned_key";
    const std::string group_id = safe_key + "_group";

    ReplicateConfig safe_config;
    safe_config.replica_num = 1;
    safe_config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, safe_key, safe_config,
                       kObjectSize);

    ReplicateConfig hard_pinned_config = safe_config;
    hard_pinned_config.with_hard_pin = true;
    PutCompletedObject(*service_, client_id, hard_pinned_key,
                       hard_pinned_config, kObjectSize);

    ReplicateConfig trigger_config;
    trigger_config.replica_num = 1;
    auto trigger_result =
        service_->PutStart(client_id, "trigger_mixed_safety_group_eviction",
                           TenantId::Default(), kObjectSize, trigger_config);
    ASSERT_FALSE(trigger_result.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, trigger_result.error());

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    EXPECT_FALSE(
        service_->ExistKey(safe_key, TenantId::Default()).value_or(true));
    EXPECT_TRUE(service_->GetReplicaList(hard_pinned_key, TenantId::Default())
                    .has_value());
    EXPECT_TRUE(
        service_->Remove(hard_pinned_key, TenantId::Default(), /*force=*/true)
            .has_value());
}

TEST_F(MasterServiceTest,
       ManagedWeightGroupIsSkippedByEvictionAndGenericRemoval) {
    constexpr size_t kSegmentSize = 4 * 1024 * 1024;
    constexpr size_t kObjectSize = 1024 * 1024;
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(service_config);
    [[maybe_unused]] const auto context = PrepareSimpleSegment(
        service, "managed_weight_segment", kDefaultSegmentBase, kSegmentSize);
    const UUID client_id = generate_uuid();
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto importing = service.BeginWeightImport(BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = kObjectSize,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = ComputeWeightAffinityMappingSha256(
                    {{"managed-weight-payload", kObjectSize,
                      "managed-weight-payload"}}),
            },
    });
    ASSERT_TRUE(importing.has_value());
    const std::string payload_key = "managed-weight-payload";
    const std::string manifest_key =
        "weights/production/llama-70b/step-100/7/manifest";
    ReplicateConfig payload_config;
    payload_config.replica_num = 1;
    payload_config.data_type = ObjectDataType::WEIGHT;
    payload_config.group_ids =
        std::vector<std::string>{importing->manifest.payload_group_id};
    payload_config.residency_affinity_ids =
        std::vector<std::string>{payload_key};
    PutCompletedObject(service, client_id, payload_key, payload_config,
                       kObjectSize);
    auto manifest_config = payload_config;
    manifest_config.data_type = ObjectDataType::METADATA;
    manifest_config.residency_affinity_ids.reset();
    PutCompletedObject(service, client_id, manifest_key, manifest_config,
                       kObjectSize);
    auto ready = service.CommitWeightImport(CommitWeightImportRequest{
        .identity = identity,
        .expected_metadata_generation = importing->metadata_generation,
        .manifest =
            WeightManifestReference{
                .manifest_key = manifest_key,
                .manifest_sha256 = std::string(64, 'a'),
                .payload_group_id = importing->manifest.payload_group_id,
                .payload_keys_sha256 =
                    ComputeWeightPayloadKeysSha256({payload_key}),
                .payload_count = 1,
                .logical_bytes = kObjectSize,
            },
    });
    ASSERT_TRUE(ready.has_value());

    auto extra_config = payload_config;
    auto extra =
        service.PutStart(client_id, "managed-weight-extra", TenantId::Default(),
                         kObjectSize, extra_config);
    ASSERT_FALSE(extra.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, extra.error());

    ReplicateConfig trigger_config;
    trigger_config.replica_num = 1;
    auto trigger =
        service.PutStart(client_id, "managed-weight-pressure",
                         TenantId::Default(), 3 * kObjectSize, trigger_config);
    ASSERT_FALSE(trigger.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, trigger.error());
    // Stop the background eviction worker and drive an explicit eviction pass
    // synchronously so the managed-weight skip assertion is deterministic and
    // the allocation-failure wakeup from `trigger` cannot race against the
    // ordinary-object removal assertions below.
    MasterServiceTestPeer peer(service);
    peer.EvictionRunning(service).store(false, std::memory_order_relaxed);
    if (peer.EvictionThread(service).joinable()) {
        peer.EvictionThread(service).join();
    }
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(
        service.ExistKey(payload_key, TenantId::Default()).value_or(false));
    EXPECT_TRUE(
        service.ExistKey(manifest_key, TenantId::Default()).value_or(false));

    auto remove =
        service.Remove(payload_key, TenantId::Default(), /*force=*/true);
    ASSERT_FALSE(remove.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, remove.error());
    auto batch_remove = service.BatchRemove(
        {payload_key, manifest_key}, TenantId::Default(), /*force=*/true);
    ASSERT_EQ(2u, batch_remove.size());
    for (const auto& result : batch_remove) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, result.error());
    }

    const std::string ordinary_key = "managed-weight-ordinary";
    for (int mode = 0; mode < 3; ++mode) {
        PutCompletedObject(service, client_id, ordinary_key, trigger_config,
                           1024);
        if (mode == 0) {
            auto removed =
                service.RemoveByRegex(".*", TenantId::Default(), true);
            ASSERT_TRUE(removed.has_value());
            EXPECT_EQ(1, *removed);
        } else if (mode == 1) {
            EXPECT_EQ(1, service.RemoveAll(TenantId::Default(), true));
        } else {
            EXPECT_EQ(1, service.RemoveAll(true));
        }
        EXPECT_FALSE(
            service.ExistKey(ordinary_key, TenantId::Default()).value_or(true));
        EXPECT_TRUE(
            service.ExistKey(payload_key, TenantId::Default()).value_or(false));
        EXPECT_TRUE(service.ExistKey(manifest_key, TenantId::Default())
                        .value_or(false));
    }
}

TEST_F(MasterServiceTest, WrappedBatchPutStartMixedGroupIdsPreservesOrder) {
    WrappedMasterServiceConfig service_config;
    service_config.default_kv_lease_ttl = 100;
    service_config.enable_metric_reporting = false;
    WrappedMasterService service_(service_config);

    Segment segment = MakeSegment("wrapped_batch_group_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_.MountSegment(segment, client_id).has_value());

    const std::vector<std::string> keys = {
        "wrapped_batch_grouped_a",
        "wrapped_batch_ungrouped",
        "wrapped_batch_grouped_b",
    };
    const std::vector<uint64_t> sizes = {1024, 2048, 4096};

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids =
        std::vector<std::string>{keys[0] + "_group", "", keys[2] + "_group"};
    config.residency_affinity_ids =
        std::vector<std::string>{"unit-a", "", "unit-b"};

    auto results = service_.BatchPutStart(client_id, keys, sizes, config);
    ASSERT_EQ(results.size(), keys.size());
    for (const auto& result : results) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }

    auto end_results = service_.BatchPutEnd(client_id, MakeObjectMetas(keys));
    ASSERT_EQ(end_results.size(), keys.size());
    for (const auto& result : end_results) {
        ASSERT_TRUE(result.has_value());
    }

    for (const auto& key : keys) {
        EXPECT_TRUE(
            service_.GetReplicaList(key, std::string(TenantId::kDefaultValue))
                .has_value());
    }

    ReplicateConfig invalid_config = config;
    invalid_config.group_ids = std::vector<std::string>{"only_one"};
    auto invalid_group_results =
        service_.BatchPutStart(client_id, keys, sizes, invalid_config);
    ASSERT_EQ(invalid_group_results.size(), keys.size());
    for (const auto& result : invalid_group_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }

    auto invalid_size_results =
        service_.BatchPutStart(client_id, keys, {1024}, config);
    ASSERT_EQ(invalid_size_results.size(), keys.size());
    for (const auto& result : invalid_size_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }
    invalid_config = config;
    invalid_config.residency_affinity_ids = std::vector<std::string>{"one"};
    auto invalid_affinity_results =
        service_.BatchPutStart(client_id, keys, sizes, invalid_config);
    ASSERT_EQ(invalid_affinity_results.size(), keys.size());
    for (const auto& result : invalid_affinity_results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }
}

TEST_F(MasterServiceTest, BatchPutStartDelegatesManagedWeightGroupAndRelocks) {
    MasterService service;
    const UUID client_id = generate_uuid();
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service
                    .MountSegment(MakeSegment("managed_batch_seg_a",
                                              0x300000000ULL, 16 * 1024 * 1024),
                                  client_id)
                    .has_value());
    ASSERT_TRUE(service
                    .MountSegment(MakeSegment("managed_batch_seg_b",
                                              0x400000000ULL, 16 * 1024 * 1024),
                                  client_id)
                    .has_value());

    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "batch-managed-delegate",
        .revision = "step-1",
        .weight_generation = 1,
    };
    const std::string manifest_key = MakeWeightManifestKey(identity);
    const std::string managed_a = "batch-managed-payload-a";
    const std::string managed_b = "batch-managed-payload-b";
    auto importing = service.BeginWeightImport(BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 2,
        .expected_logical_bytes = 2048,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 2,
                .affinity_digest = ComputeWeightAffinityMappingSha256(
                    {{managed_a, 1024, "unit-a"}, {managed_b, 1024, "unit-b"}}),
            },
    });
    ASSERT_TRUE(importing.has_value());
    const std::string& managed_group = importing->manifest.payload_group_id;

    // Keep all four keys inside one batch chunk so the unlock/relock and
    // ns=nullptr refresh are driven specifically by managed-group delegation.
    const std::vector<std::string> keys = {
        "batch-ordinary-before",
        managed_a,
        managed_b,
        "batch-ordinary-after",
    };
    const std::vector<uint64_t> sizes(keys.size(), 1024);
    ReplicateConfig config;
    config.replica_num = 1;
    config.data_type = ObjectDataType::WEIGHT;
    config.prefer_alloc_in_same_node = true;
    config.group_ids =
        std::vector<std::string>{"", managed_group, managed_group, ""};
    config.residency_affinity_ids =
        std::vector<std::string>{"aff-before", "unit-a", "unit-b", "aff-after"};
    config.session_ids =
        std::vector<std::string>{"sess-0", "sess-1", "sess-2", "sess-3"};

    auto start_results =
        service.BatchPutStart(client_id, keys, tenant, sizes, config);
    ASSERT_EQ(start_results.size(), keys.size());
    std::string pinned_segment;
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(start_results[i].has_value())
            << keys[i] << ": " << toString(start_results[i].error());
        ASSERT_EQ(1u, start_results[i]->size());
        const auto& seg = start_results[i]
                              ->front()
                              .get_memory_descriptor()
                              .buffer_descriptor.transport_endpoint_;
        if (i == 0) {
            pinned_segment = seg;
            ASSERT_FALSE(pinned_segment.empty());
        } else {
            EXPECT_EQ(pinned_segment, seg) << keys[i];
        }
    }

    auto end_results =
        service.BatchPutEnd(client_id, MakeObjectMetas(keys), tenant);
    ASSERT_EQ(end_results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(end_results[i].has_value()) << keys[i];
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant, keys[i]});
        ASSERT_TRUE(accessor.Exists()) << keys[i];
        EXPECT_EQ((*config.group_ids)[i], accessor.Get().group_id) << keys[i];
        EXPECT_EQ((*config.residency_affinity_ids)[i],
                  accessor.Get().residency_affinity_id)
            << keys[i];
        EXPECT_EQ((*config.session_ids)[i], accessor.Get().session_id)
            << keys[i];
    }

    ReplicateConfig manifest_config;
    manifest_config.replica_num = 1;
    manifest_config.data_type = ObjectDataType::METADATA;
    manifest_config.group_ids = std::vector<std::string>{managed_group};
    PutCompletedObject(service, client_id, manifest_key, manifest_config, 128);
    auto committed = service.CommitWeightImport(CommitWeightImportRequest{
        .identity = identity,
        .expected_metadata_generation = importing->metadata_generation,
        .manifest =
            WeightManifestReference{
                .manifest_key = manifest_key,
                .manifest_sha256 = std::string(64, 'a'),
                .payload_group_id = managed_group,
                .payload_keys_sha256 =
                    ComputeWeightPayloadKeysSha256({managed_a, managed_b}),
                .payload_count = 2,
                .logical_bytes = 2048,
            },
    });
    ASSERT_TRUE(committed.has_value());
    EXPECT_EQ(WeightAvailabilityState::READY, committed->availability);

    // Once READY, managed-group keys must still hit PutStart's mutation guard
    // while an ordinary sibling key in the same batch succeeds after relock.
    const std::vector<std::string> post_commit_keys = {
        "batch-managed-rejected",
        "batch-ordinary-post-commit",
    };
    ReplicateConfig post_commit_config;
    post_commit_config.replica_num = 1;
    post_commit_config.data_type = ObjectDataType::WEIGHT;
    post_commit_config.group_ids = std::vector<std::string>{managed_group, ""};
    auto post_commit_results = service.BatchPutStart(
        client_id, post_commit_keys, tenant, {1024, 1024}, post_commit_config);
    ASSERT_EQ(post_commit_results.size(), post_commit_keys.size());
    ASSERT_FALSE(post_commit_results[0].has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              post_commit_results[0].error());
    ASSERT_TRUE(post_commit_results[1].has_value());
}

TEST_F(MasterServiceTest, TryEvictLeasedObject) {
    // set a large kv_lease_ttl so the granted lease will not quickly expire
    const uint64_t kv_lease_ttl = 500;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    // Verify leased object will not be evicted.
    int success_puts = 0;
    int failed_puts = 0;
    std::vector<std::string> leased_keys;
    for (int i = 0; i < 16 + 10; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = object_size;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        if (put_start_result.has_value()) {
            auto put_end_result = service_->PutEnd(
                client_id, key, TenantId::Default(), ReplicaType::MEMORY);
            ASSERT_TRUE(put_end_result.has_value());
            // the object is leased
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            ASSERT_TRUE(get_result.has_value());
            leased_keys.push_back(key);
            success_puts++;
        } else {
            failed_puts++;
        }
    }
    ASSERT_GT(success_puts, 0);
    ASSERT_GT(failed_puts, 0);
    // wait for eviction to do eviction
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    // All leased objects should be accessible
    for (const auto& key : leased_keys) {
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(get_result.has_value());
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    service_->RemoveAll();
}

TEST_F(MasterServiceTest, BatchReplicaClearWithLeaseActive) {
    const uint64_t kv_lease_ttl = 2000;  // Long lease
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    // Create an object
    std::string key = "lease_active_key";
    uint64_t value_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), value_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Grant a lease by calling GetReplicaList (similar to normal usage)
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());

    // Try to clear immediately (lease should still be active)
    std::vector<std::string> keys = {key};
    auto clear_result = service_->BatchReplicaClear(keys, client_id, "");
    ASSERT_TRUE(clear_result.has_value());

    // Should return empty list because lease is still active
    const auto& cleared_keys = clear_result.value();
    EXPECT_TRUE(cleared_keys.empty())
        << "No keys should be cleared when lease is active";

    // Verify object still exists
    auto exist_result = service_->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exist_result.has_value());
    ASSERT_TRUE(exist_result.value()) << "Key should still exist";
}

TEST_F(MasterServiceTest, GroupedReadRefreshesSharedGroupLease) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(200).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "lease_group_key_a";
    const std::string key_b = "lease_group_key_b";
    const std::string group_id = key_a + "_group";

    ReplicateConfig config_a;
    config_a.replica_num = 1;
    config_a.group_ids = std::vector<std::string>{group_id};
    ReplicateConfig config_b = config_a;

    PutCompletedObject(*service_, client_id, key_a, config_a);
    PutCompletedObject(*service_, client_id, key_b, config_b);

    // Read key_a (twice, near expiry). Group protection is keyed on ONE shared
    // group TTL, so reading a member refreshes the group TTL and protects the
    // WHOLE group (both key_a and key_b), not just the read member.
    auto exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    std::this_thread::sleep_for(std::chrono::milliseconds(120));
    exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    // The shared group TTL is active, so a non-force remove of key_a is
    // rejected.
    auto remove_read_member = service_->Remove(key_a, TenantId::Default());
    ASSERT_FALSE(remove_read_member.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_read_member.error());

    // key_b shares the same group TTL and is therefore ALSO protected.
    auto remove_peer = service_->Remove(key_b, TenantId::Default());
    ASSERT_FALSE(remove_peer.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_peer.error());

    // Force cleanup both members.
    EXPECT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
}

TEST_F(MasterServiceTest, GroupedMembershipChangeStillSharesGroupLeaseOnRead) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(500).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "lease_group_dirty_key_a";
    const std::string key_b = "lease_group_dirty_key_b";
    const std::string group_id = key_a + "_group";

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{group_id};

    PutCompletedObject(*service_, client_id, key_a, config);
    ASSERT_TRUE(service_->ExistKey(key_a, TenantId::Default()).value_or(false));

    // Add a new member to the group after key_a was already written. On put,
    // key_b is wired to the SAME shared Lease, so it participates in the
    // group's protection.
    PutCompletedObject(*service_, client_id, key_b, config);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    // Reading key_a refreshes the shared group TTL, which key_b also shares.
    auto exists = service_->ExistKey(key_a, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    // key_a is protected by the shared group lease...
    auto remove_read_member = service_->Remove(key_a, TenantId::Default());
    ASSERT_FALSE(remove_read_member.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_read_member.error());

    // ...and key_b (sharing the same group TTL) is protected too.
    auto remove_peer = service_->Remove(key_b, TenantId::Default());
    ASSERT_FALSE(remove_peer.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_HAS_LEASE, remove_peer.error());

    EXPECT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
}

TEST_F(MasterServiceTest, GroupStateRegistersAndCleansUpMembers) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "group_state_key_a";
    const std::string key_b = "group_state_key_b";
    const std::string group_id = "group_state_group";

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, key_a, config);
    PutCompletedObject(*service_, client_id, key_b, config);

    auto members = GetGroupMemberKeysForTest(*service_, group_id);
    EXPECT_EQ(2u, members.size());

    // Removing one member shrinks, but does not erase, the group.
    ASSERT_TRUE(service_->Remove(key_a, TenantId::Default(), /*force=*/true)
                    .has_value());
    members = GetGroupMemberKeysForTest(*service_, group_id);
    ASSERT_EQ(1u, members.size());
    EXPECT_EQ(key_b, members[0]);

    // Removing the last member erases the group.
    ASSERT_TRUE(service_->Remove(key_b, TenantId::Default(), /*force=*/true)
                    .has_value());
    EXPECT_TRUE(GetGroupMemberKeysForTest(*service_, group_id).empty());
}

TEST_F(MasterServiceTest, GroupLeaseIsSharedAndExtendsOnMemberRead) {
    const uint64_t kv_lease_ttl = 1000;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string key_a = "group_lease_member_a";
    const std::string key_b = "group_lease_member_b";
    const std::string group_id = key_a + "_group";

    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{group_id};
    PutCompletedObject(*service_, client_id, key_a, config);
    PutCompletedObject(*service_, client_id, key_b, config);

    // Both members resolve to the SAME shared Lease.
    const auto lease_a = GetGroupLeaseForTest(*service_, group_id);
    ASSERT_NE(nullptr, lease_a);
    const auto lease_b = GetGroupLeaseForTest(*service_, group_id);
    ASSERT_NE(nullptr, lease_b);
    EXPECT_EQ(lease_a.get(), lease_b.get());

    // A freshly-created group (no reads yet) is not protected -> evictable.
    EXPECT_TRUE(lease_a->IsExpired(std::chrono::system_clock::now()));

    // Reading one member extends the shared group lease -> the whole group is
    // now protected.
    EXPECT_TRUE(
        service_->GetReplicaList(key_a, TenantId::Default()).has_value());
    EXPECT_FALSE(lease_a->IsExpired(std::chrono::system_clock::now()));
    // The other member sees the same (shared) extended deadline.
    EXPECT_FALSE(lease_b->IsExpired(std::chrono::system_clock::now()));
}

TEST_F(MasterServiceTest, RemoveAllLeasedObject) {
    const uint64_t kv_lease_ttl = 50;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();
    for (int i = 0; i < 10; ++i) {
        std::string key = "test_key" + std::to_string(i);
        uint64_t slice_length = 1024;
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(put_start_result.has_value());
        auto put_end_result = service_->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        ASSERT_TRUE(put_end_result.has_value());
        if (i >= 5) {
            auto exist_result = service_->ExistKey(key, TenantId::Default());
            ASSERT_TRUE(exist_result.has_value());
        }
    }
    ASSERT_EQ(5, service_->RemoveAll());
    for (int i = 0; i < 5; ++i) {
        std::string key = "test_key" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_FALSE(exist_result.value());
    }
    // wait for all the lease to expire
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl));
    ASSERT_EQ(5, service_->RemoveAll());
    for (int i = 5; i < 10; ++i) {
        std::string key = "test_key" + std::to_string(i);
        auto exist_result = service_->ExistKey(key, TenantId::Default());
        ASSERT_FALSE(exist_result.value());
    }
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
