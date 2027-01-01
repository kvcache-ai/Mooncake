#include <gtest/gtest.h>

#include <string>
#include <chrono>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "master_client.h"
#include "rpc_service.h"
#include "rpc_worker_pool.h"
#include "test_server_helpers.h"

namespace mooncake::testing {
namespace {

WeightRevisionIdentity Identity() {
    return WeightRevisionIdentity{
        .tenant_id = "forged-tenant",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
}

template <typename T>
const tl::expected<T, WeightManagementError>& Domain(
    const WeightRpcResult<T>& result) {
    return result.value();
}

void CheckUpsertRpcs(MasterClient& client);

TEST(WeightManagementRpcTest,
     PooledHandlersPreserveWeightResultsAndTenantBinding) {
    const auto ports = getFreeTcpPorts(1);
    ASSERT_EQ(1u, ports.size());
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    config.enable_metric_reporting = false;
    // Reverse destruction stops the server before draining the pool and
    // service.
    WrappedMasterService service(config);
    RpcWorkerPool pool(2);
    coro_rpc::coro_rpc_server server(1, ports.front(), "127.0.0.1",
                                     std::chrono::seconds(0), true);
    RegisterRpcService(server, service, &pool);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    MasterClient client(generate_uuid(), nullptr, "default");
    ASSERT_EQ(ErrorCode::OK,
              client.Connect("127.0.0.1:" + std::to_string(ports.front())));

    CheckUpsertRpcs(client);
    const auto begin = client.BeginWeightImport({
        .identity = Identity(),
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = std::string(64, 'c'),
            },
    });
    ASSERT_TRUE(begin.has_value());
    ASSERT_TRUE(Domain(begin).has_value());
    EXPECT_EQ("default", Domain(begin)->identity.tenant_id);
    const auto get = client.GetWeightRevision({.identity = Identity()});
    ASSERT_TRUE(get.has_value());
    ASSERT_TRUE(Domain(get).has_value());
    EXPECT_EQ(*Domain(begin), Domain(get)->metadata);
    const auto aborted = client.AbortWeightImport({
        .identity = Identity(),
        .expected_metadata_generation = Domain(begin)->metadata_generation,
    });
    ASSERT_TRUE(aborted.has_value());
    ASSERT_TRUE(Domain(aborted).has_value());
    EXPECT_EQ("default", Domain(aborted)->identity.tenant_id);
    EXPECT_EQ(WeightAvailabilityState::DELETING, Domain(aborted)->availability);
    server.stop();
}

TEST(WeightManagementRpcTest, RegistersEveryApiAndBindsTenant) {
    InProcMaster server;
    ASSERT_TRUE(server.Start(InProcMasterConfigBuilder().build()));
    MasterClient client(generate_uuid(), nullptr, "default");
    ASSERT_EQ(ErrorCode::OK, client.Connect(server.master_address()));

    const auto begin_request = BeginWeightImportRequest{
        .identity = Identity(),
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = std::string(64, 'c'),
            },
    };
    auto begin = client.BeginWeightImport(begin_request);
    ASSERT_TRUE(Domain(begin).has_value());
    EXPECT_EQ("default", Domain(begin)->identity.tenant_id);

    auto retry = client.BeginWeightImport(begin_request);
    ASSERT_TRUE(Domain(retry).has_value());
    EXPECT_EQ(*Domain(begin), *Domain(retry));

    auto get = client.GetWeightRevision(
        GetWeightRevisionRequest{.identity = Identity()});
    ASSERT_TRUE(Domain(get).has_value());
    EXPECT_EQ(Domain(begin)->metadata_generation,
              Domain(get)->metadata.metadata_generation);

    auto list = client.ListWeightRevisions(ListWeightRevisionsRequest{
        .tenant_id = "forged-tenant",
        .name_space = "production",
        .resource_id = "llama-70b",
        .limit = 1,
    });
    ASSERT_TRUE(Domain(list).has_value());
    ASSERT_EQ(1, Domain(list)->revisions.size());

    auto commit = client.CommitWeightImport(CommitWeightImportRequest{
        .identity = Identity(),
        .expected_metadata_generation = Domain(begin)->metadata_generation,
        .manifest =
            WeightManifestReference{
                .manifest_key =
                    "weights/production/llama-70b/step-100/7/manifest",
                .manifest_sha256 = std::string(64, 'a'),
                .payload_group_id = Domain(begin)->manifest.payload_group_id,
                .payload_keys_sha256 = std::string(64, 'b'),
                .payload_count = 1,
                .logical_bytes = 1024,
            },
    });
    ASSERT_FALSE(Domain(commit).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(commit).error());

    auto acquire =
        client.AcquireWeightRevisionLease(AcquireWeightRevisionLeaseRequest{
            .identity = Identity(),
            .expected_metadata_generation = Domain(begin)->metadata_generation,
            .holder = "worker-0",
            .ttl_ms = 1000,
        });
    ASSERT_FALSE(Domain(acquire).has_value());
    EXPECT_EQ(WeightManagementError::NOT_READY, Domain(acquire).error());

    auto renew = client.RenewWeightRevisionLease(
        RenewWeightRevisionLeaseRequest{.lease_id = 999, .ttl_ms = 1000});
    ASSERT_FALSE(Domain(renew).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(renew).error());

    auto release = client.ReleaseWeightRevisionLease(
        ReleaseWeightRevisionLeaseRequest{.lease_id = 999});
    EXPECT_TRUE(Domain(release).has_value());

    auto start = client.StartWeightResidencyOperation(
        StartWeightResidencyOperationRequest{
            .identity = Identity(),
            .expected_metadata_generation = Domain(begin)->metadata_generation,
            .target_residency = WeightResidencyState::COLD,
        });
    ASSERT_FALSE(Domain(start).has_value());
    EXPECT_EQ(WeightManagementError::NOT_READY, Domain(start).error());

    auto query = client.QueryWeightOperation(
        QueryWeightOperationRequest{.operation_id = 999});
    ASSERT_FALSE(Domain(query).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(query).error());

    auto abort = client.AbortWeightImport(AbortWeightImportRequest{
        .identity = Identity(),
        .expected_metadata_generation = Domain(begin)->metadata_generation,
    });
    ASSERT_TRUE(Domain(abort).has_value());
    EXPECT_EQ(WeightAvailabilityState::DELETING, Domain(abort)->availability);

    auto deleted = client.DeleteWeightRevision(DeleteWeightRevisionRequest{
        .identity = Identity(),
        .expected_metadata_generation = Domain(abort)->metadata_generation,
    });
    ASSERT_TRUE(Domain(deleted).has_value());
    EXPECT_EQ(WeightAvailabilityState::DELETED, Domain(deleted)->availability);
}

TEST(WeightManagementRpcTest, RejectsUnboundedPaginationExactly) {
    InProcMaster server;
    ASSERT_TRUE(server.Start(InProcMasterConfigBuilder().build()));
    MasterClient client(generate_uuid());
    ASSERT_EQ(ErrorCode::OK, client.Connect(server.master_address()));

    auto list = client.ListWeightRevisions(ListWeightRevisionsRequest{
        .name_space = "production",
        .resource_id = "llama-70b",
        .limit = 1001,
    });
    ASSERT_FALSE(Domain(list).has_value());
    EXPECT_EQ(WeightManagementError::INVALID_ARGUMENT, Domain(list).error());
}

class WeightManagementTcpTest : public ::testing::Test {
   protected:
    static constexpr size_t kSegmentSize = 4 * 1024 * 1024;
    static constexpr size_t kPayloadSize = 1024 * 1024;

    void SetUp() override {
        ASSERT_TRUE(server_.Start(InProcMasterConfigBuilder()
                                      .set_default_kv_lease_ttl(1000)
                                      .build()));
        const auto ports = getFreeTcpPorts(2);
        ASSERT_EQ(2u, ports.size());
        auto storage = Client::Create("127.0.0.1:" + std::to_string(ports[0]),
                                      server_.metadata_url(), "tcp",
                                      std::nullopt, server_.master_address());
        ASSERT_TRUE(storage.has_value());
        storage_ = *storage;
        // The backing allocator requires 16 MiB, but only the mounted 4 MiB
        // contributes to the master's allocation-pressure capacity.
        segment_ = allocate_buffer_allocator_memory(16 * 1024 * 1024);
        ASSERT_NE(nullptr, segment_);
        ASSERT_TRUE(storage_->MountSegment(segment_, kSegmentSize, "tcp"));
        mounted_ = true;

        // Only the storage client owns a segment, so this client's transfers
        // cross distinct TCP endpoints instead of using its local segment.
        auto reader = Client::Create("127.0.0.1:" + std::to_string(ports[1]),
                                     server_.metadata_url(), "tcp",
                                     std::nullopt, server_.master_address());
        ASSERT_TRUE(reader.has_value());
        reader_ = *reader;
        io_.resize(kPayloadSize);
        ASSERT_TRUE(reader_->RegisterLocalMemory(io_.data(), io_.size(),
                                                 "cpu:0", false, false));
        registered_ = true;
    }

    void TearDown() override {
        if (registered_) {
            EXPECT_TRUE(reader_->unregisterLocalMemory(io_.data(), false));
        }
        reader_.reset();
        if (mounted_) {
            EXPECT_TRUE(storage_->UnmountSegment(segment_, kSegmentSize));
        }
        storage_.reset();
        if (segment_) free_memory("", segment_);
        server_.Stop();
    }

    void PutBytes(const std::string& key, const std::string& bytes,
                  const ReplicateConfig& config) {
        ASSERT_LE(bytes.size(), io_.size());
        std::memcpy(io_.data(), bytes.data(), bytes.size());
        std::vector<Slice> slices{{io_.data(), bytes.size()}};
        ASSERT_TRUE(reader_->Put(key, slices, config));
    }

    void ExpectBytes(const std::string& key, const std::string& bytes) {
        std::fill(io_.begin(), io_.end(), '\0');
        std::vector<Slice> slices{{io_.data(), bytes.size()}};
        ASSERT_TRUE(reader_->Get(key, slices));
        EXPECT_EQ(bytes, std::string(io_.data(), bytes.size()));
    }

    static BeginWeightImportRequest UpsertImportRequest(
        const WeightRevisionIdentity& identity,
        const std::string& payload_key) {
        return BeginWeightImportRequest{
            .identity = identity,
            .expected_payload_count = 1,
            .expected_logical_bytes = kPayloadSize,
            .policy =
                WeightStoragePolicy{
                    .preferred_residency = WeightResidencyState::HOT,
                    .migration_mode = WeightMigrationMode::MANUAL,
                },
            .affinity_summary = {.affinity_count = 1,
                                 .affinity_digest =
                                     ComputeWeightAffinityMappingSha256(
                                         {{payload_key, kPayloadSize,
                                           payload_key}})},
        };
    }

    void PublishUpsertRevision(const WeightRevisionMetadata& importing,
                               const std::string& payload_key,
                               WeightRevisionMetadata* ready) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.data_type = ObjectDataType::WEIGHT;
        config.group_ids =
            std::vector<std::string>{importing.manifest.payload_group_id};
        config.residency_affinity_ids = std::vector<std::string>{payload_key};
        ASSERT_NO_FATAL_FAILURE(
            PutBytes(payload_key, std::string(kPayloadSize, 'w'), config));
        config.data_type = ObjectDataType::METADATA;
        config.residency_affinity_ids.reset();
        const auto manifest_key = MakeWeightManifestKey(importing.identity);
        ASSERT_NO_FATAL_FAILURE(PutBytes(manifest_key, "{}", config));
        auto committed = reader_->CommitWeightImport({
            .identity = importing.identity,
            .expected_metadata_generation = importing.metadata_generation,
            .manifest =
                WeightManifestReference{
                    .manifest_key = manifest_key,
                    .manifest_sha256 =
                        "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe"
                        "77e8310c060f61caaff8a",
                    .payload_group_id = importing.manifest.payload_group_id,
                    .payload_keys_sha256 =
                        ComputeWeightPayloadKeysSha256({payload_key}),
                    .payload_count = 1,
                    .logical_bytes = kPayloadSize,
                },
        });
        ASSERT_TRUE(committed && *committed);
        *ready = **committed;
    }

    InProcMaster server_;
    std::shared_ptr<Client> storage_;
    std::shared_ptr<Client> reader_;
    void* segment_ = nullptr;
    std::vector<char> io_;
    bool mounted_ = false;
    bool registered_ = false;
};

TEST_F(WeightManagementTcpTest, LeaseProtectsPublishedBytesUntilManagedDelete) {
    const std::string payload_key = "managed-rpc-payload";
    const std::string manifest_key =
        "weights/production/llama-70b/step-100/7/manifest";
    const std::string payload(kPayloadSize, 'w');
    const std::string manifest = "{}";
    auto begin = reader_->BeginWeightImport(BeginWeightImportRequest{
        .identity = Identity(),
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = kPayloadSize,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = ComputeWeightAffinityMappingSha256(
                    {{payload_key, kPayloadSize, "payload"}}),
            },
    });
    ASSERT_TRUE(begin.has_value());
    ASSERT_TRUE(begin->has_value());
    EXPECT_EQ("default", (*begin)->identity.tenant_id);
    ReplicateConfig config;
    config.replica_num = 1;
    config.data_type = ObjectDataType::WEIGHT;
    config.group_ids =
        std::vector<std::string>{(*begin)->manifest.payload_group_id};
    // No hard pin: protection must come from managed group membership.
    ASSERT_FALSE(config.with_hard_pin);
    config.residency_affinity_ids = std::vector<std::string>{"payload"};
    ASSERT_NO_FATAL_FAILURE(PutBytes(payload_key, payload, config));
    config.data_type = ObjectDataType::METADATA;
    config.residency_affinity_ids.reset();
    ASSERT_NO_FATAL_FAILURE(PutBytes(manifest_key, manifest, config));
    auto ready = reader_->CommitWeightImport(CommitWeightImportRequest{
        .identity = Identity(),
        .expected_metadata_generation = (*begin)->metadata_generation,
        .manifest =
            WeightManifestReference{
                .manifest_key = manifest_key,
                .manifest_sha256 = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe"
                                   "77e8310c060f61caaff8a",
                .payload_group_id = (*begin)->manifest.payload_group_id,
                .payload_keys_sha256 =
                    ComputeWeightPayloadKeysSha256({payload_key}),
                .payload_count = 1,
                .logical_bytes = kPayloadSize,
            },
    });
    ASSERT_TRUE(ready.has_value());
    ASSERT_TRUE(ready->has_value());
    EXPECT_EQ(WeightAvailabilityState::READY, (*ready)->availability);
    EXPECT_EQ(WeightResidencyState::HOT, (*ready)->residency);
    auto view = reader_->GetWeightRevision({.identity = Identity()});
    ASSERT_TRUE(view.has_value());
    ASSERT_TRUE(view->has_value());
    EXPECT_EQ(**ready, (*view)->metadata);

    MasterClient policy_client(generate_uuid(), nullptr, "default");
    ASSERT_EQ(ErrorCode::OK, policy_client.Connect(server_.master_address()));
    const UpdateWeightPolicyRequest policy_request{
        .identity = Identity(),
        .expected_metadata_generation = (*ready)->metadata_generation,
        .policy = {.preferred_residency = WeightResidencyState::HOT,
                   .migration_mode = WeightMigrationMode::PINNED},
    };
    const auto updated = policy_client.UpdateWeightPolicy(policy_request);
    ASSERT_TRUE(updated && *updated);
    EXPECT_EQ("default", (*updated)->identity.tenant_id);
    EXPECT_EQ(policy_request.policy, (*updated)->policy);
    EXPECT_FALSE((*updated)->operation_id);
    const auto retried = policy_client.UpdateWeightPolicy(policy_request);
    ASSERT_TRUE(retried && *retried);
    EXPECT_EQ(**updated, **retried);
    const auto observed_policy =
        reader_->GetWeightRevision({.identity = Identity()});
    ASSERT_TRUE(observed_policy && *observed_policy);
    EXPECT_EQ(**updated, (*observed_policy)->metadata);
    ready = policy_client.UpdateWeightPolicy({
        .identity = Identity(),
        .expected_metadata_generation = (*updated)->metadata_generation,
        .policy = {.preferred_residency = WeightResidencyState::HOT,
                   .migration_mode = WeightMigrationMode::MANUAL},
    });
    ASSERT_TRUE(ready && *ready);

    auto lease = reader_->AcquireWeightRevisionLease({
        .identity = Identity(),
        .expected_metadata_generation = (*ready)->metadata_generation,
        .holder = "tcp-reader",
        .ttl_ms = 60'000,
    });
    ASSERT_TRUE(lease.has_value());
    ASSERT_TRUE(lease->has_value());
    auto remove = reader_->Remove(payload_key, true);
    ASSERT_FALSE(remove.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, remove.error());
    const auto batch = reader_->BatchRemove({payload_key, manifest_key}, true);
    ASSERT_EQ(2u, batch.size());
    for (const auto& result : batch) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, result.error());
    }

    // Trigger the production allocation-pressure path through RPC. The
    // requested allocation would fit only if the managed payload were evicted.
    // Let any ordinary KV lease from publication expire before applying
    // pressure.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    MasterClient pressure(generate_uuid());
    ASSERT_EQ(ErrorCode::OK, pressure.Connect(server_.master_address()));
    ReplicateConfig pressure_config;
    pressure_config.replica_num = 1;
    auto allocation = pressure.PutStart(
        "pressure", {kSegmentSize - kPayloadSize}, pressure_config);
    ASSERT_FALSE(allocation.has_value());
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, allocation.error());
    // Allocation failure wakes the asynchronous eviction worker.
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    auto blocked = reader_->DeleteWeightRevision({
        .identity = Identity(),
        .expected_metadata_generation = (*ready)->metadata_generation,
    });
    ASSERT_TRUE(blocked.has_value());
    ASSERT_FALSE(blocked->has_value());
    EXPECT_EQ(WeightManagementError::BUSY, blocked->error());
    ASSERT_NO_FATAL_FAILURE(ExpectBytes(payload_key, payload));
    ASSERT_NO_FATAL_FAILURE(ExpectBytes(manifest_key, manifest));

    auto release =
        reader_->ReleaseWeightRevisionLease({.lease_id = (*lease)->lease_id});
    ASSERT_TRUE(release.has_value());
    ASSERT_TRUE(release->has_value());
    auto deleted = reader_->DeleteWeightRevision({
        .identity = Identity(),
        .expected_metadata_generation = (*ready)->metadata_generation,
    });
    ASSERT_TRUE(deleted.has_value());
    ASSERT_TRUE(deleted->has_value());
    EXPECT_EQ(WeightAvailabilityState::DELETED, (*deleted)->availability);
    EXPECT_EQ(WeightResidencyState::ABSENT, (*deleted)->residency);
    for (const auto& key : {payload_key, manifest_key}) {
        std::vector<Slice> slices{{io_.data(), io_.size()}};
        auto get = reader_->Get(key, slices);
        ASSERT_FALSE(get.has_value());
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get.error());
    }
}

void CheckUpsertRpcs(MasterClient& client) {
    auto base = Identity();
    auto target = base;
    target.weight_generation = 8;
    target.tenant_id = "forged-target";
    auto begin = client.BeginWeightUpsert(BeginWeightUpsertRequest{
        .request_id = "request-1",
        .mode = WeightUpsertMode::PUT_FIRST,
        .base_identity = base,
        .expected_base_metadata_generation = 2,
        .target_identity = target,
        .import =
            BeginWeightImportRequest{
                .identity = target,
                .payload_group_id = {},
                .expected_payload_count = 1,
                .expected_logical_bytes = 1024,
                .policy =
                    WeightStoragePolicy{
                        .preferred_residency = WeightResidencyState::HOT,
                        .migration_mode = WeightMigrationMode::MANUAL,
                    },
                .affinity_summary =
                    WeightAffinitySummary{
                        .affinity_count = 1,
                        .affinity_digest = std::string(64, 'c'),
                    },
            },
    });
    ASSERT_FALSE(Domain(begin).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(begin).error());

    auto commit = client.CommitWeightUpsert({
        .request_id = "request-1",
        .base_identity = base,
        .target_identity = target,
    });
    ASSERT_FALSE(Domain(commit).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(commit).error());

    auto abort = client.AbortWeightUpsert({
        .request_id = "request-1",
        .base_identity = base,
        .target_identity = target,
    });
    ASSERT_FALSE(Domain(abort).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(abort).error());

    auto lineage = client.GetWeightLineage(GetWeightLineageRequest{
        .identity = ToWeightLineageIdentity(base),
    });
    ASSERT_FALSE(Domain(lineage).has_value());
    EXPECT_EQ(WeightManagementError::NOT_FOUND, Domain(lineage).error());
}

TEST(WeightManagementRpcTest, RegistersUpsertApisAndBindsLineageTenant) {
    InProcMaster server;
    ASSERT_TRUE(server.Start(InProcMasterConfigBuilder().build()));
    MasterClient client(generate_uuid(), nullptr, "default");
    ASSERT_EQ(ErrorCode::OK, client.Connect(server.master_address()));

    CheckUpsertRpcs(client);
}

TEST_F(WeightManagementTcpTest, AbortUpsertPreservesPublishedBaseBytes) {
    auto base = Identity();
    auto importing =
        reader_->BeginWeightImport(UpsertImportRequest(base, "base-rpc"));
    ASSERT_TRUE(importing && *importing);
    WeightRevisionMetadata ready;
    ASSERT_NO_FATAL_FAILURE(
        PublishUpsertRevision(**importing, "base-rpc", &ready));
    auto target = base;
    target.weight_generation = 8;
    target.tenant_id = "forged-target";
    auto import = UpsertImportRequest(target, "aborted-rpc");
    import.identity.tenant_id = "forged-import";
    auto started = reader_->BeginWeightUpsert({
        .request_id = "rpc-abort",
        .mode = WeightUpsertMode::PUT_FIRST,
        .base_identity = base,
        .expected_base_metadata_generation = ready.metadata_generation,
        .target_identity = target,
        .import = import,
    });
    ASSERT_TRUE(started && *started);
    EXPECT_EQ("default", (*started)->identity.tenant_id);
    auto aborted = reader_->AbortWeightUpsert({
        .request_id = "rpc-abort",
        .base_identity = base,
        .target_identity = target,
    });
    ASSERT_TRUE(aborted && *aborted);
    ASSERT_TRUE((*aborted)->latest_claim);
    EXPECT_EQ(WeightUpsertPhase::ABORTED, (*aborted)->latest_claim->phase);
    EXPECT_EQ("default", (*aborted)->identity.tenant_id);

    auto observed = reader_->GetWeightLineage({
        .identity = ToWeightLineageIdentity(base),
    });
    ASSERT_TRUE(observed && *observed);
    EXPECT_EQ(**aborted, **observed);
    auto base_view = reader_->GetWeightRevision({.identity = base});
    ASSERT_TRUE(base_view && *base_view);
    EXPECT_EQ(WeightAvailabilityState::READY,
              (*base_view)->metadata.availability);
    ASSERT_NO_FATAL_FAILURE(
        ExpectBytes("base-rpc", std::string(kPayloadSize, 'w')));
}

TEST_F(WeightManagementTcpTest, CommitUpsertPublishesTenantBoundLineage) {
    auto base = Identity();
    auto importing =
        reader_->BeginWeightImport(UpsertImportRequest(base, "base-rpc"));
    ASSERT_TRUE(importing && *importing);
    WeightRevisionMetadata ready;
    ASSERT_NO_FATAL_FAILURE(
        PublishUpsertRevision(**importing, "base-rpc", &ready));
    auto lease = reader_->AcquireWeightRevisionLease({
        .identity = base,
        .expected_metadata_generation = ready.metadata_generation,
        .holder = "rpc-upsert-reader",
        .ttl_ms = 60'000,
    });
    ASSERT_TRUE(lease && *lease);

    auto target = base;
    target.weight_generation = 9;
    target.tenant_id = "forged-target";
    auto import = UpsertImportRequest(target, "committed-rpc");
    import.identity.tenant_id = "forged-import";
    auto started = reader_->BeginWeightUpsert({
        .request_id = "rpc-commit",
        .mode = WeightUpsertMode::PUT_FIRST,
        .base_identity = base,
        .expected_base_metadata_generation = ready.metadata_generation,
        .target_identity = target,
        .import = import,
    });
    ASSERT_TRUE(started && *started);
    WeightRevisionMetadata target_ready;
    ASSERT_NO_FATAL_FAILURE(
        PublishUpsertRevision(**started, "committed-rpc", &target_ready));
    auto committed = reader_->CommitWeightUpsert({
        .request_id = "rpc-commit",
        .base_identity = base,
        .target_identity = target,
    });
    ASSERT_TRUE(committed && *committed);
    ASSERT_TRUE((*committed)->latest_claim);
    EXPECT_EQ(WeightUpsertPhase::RETIRING_BASE,
              (*committed)->latest_claim->phase);
    EXPECT_EQ(target.weight_generation,
              (*committed)->committed_weight_generation);
    EXPECT_EQ("default", (*committed)->latest_claim->base_identity.tenant_id);
    EXPECT_EQ("default", (*committed)->latest_claim->target_identity.tenant_id);
    auto observed = reader_->GetWeightLineage({
        .identity = ToWeightLineageIdentity(base),
    });
    ASSERT_TRUE(observed && *observed);
    EXPECT_EQ(**committed, **observed);
    auto base_view = reader_->GetWeightRevision({.identity = base});
    ASSERT_TRUE(base_view && *base_view);
    EXPECT_EQ(WeightAvailabilityState::READY,
              (*base_view)->metadata.availability);
    auto released = reader_->ReleaseWeightRevisionLease({
        .lease_id = (*lease)->lease_id,
    });
    ASSERT_TRUE(released && *released);
}

}  // namespace
}  // namespace mooncake::testing
