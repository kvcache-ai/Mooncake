#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include <unistd.h>

#include "master_service/dsl/scenario.h"
#include "master_service_test_fixture.h"

namespace mooncake::test {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* previous = ::getenv(name_.c_str());
        if (previous != nullptr) {
            previous_value_ = previous;
        }
        ::setenv(name_.c_str(), value, 1);
    }

    ~ScopedEnvVar() {
        if (previous_value_.has_value()) {
            ::setenv(name_.c_str(), previous_value_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> previous_value_;
};

// The DFS backend reads its configuration from the environment when the
// MasterService is constructed, which the scenario defers until its first
// action; setting the variables in the test body therefore configures the
// scenario's service exactly as it configured a directly constructed one.
class ScopedDfsEnvironment {
   public:
    ScopedDfsEnvironment(const std::string& tag, const char* shard_capacity)
        : root_((std::filesystem::temp_directory_path() /
                 (tag + "_" + std::to_string(::getpid())))
                    .string()),
          enable_dfs_("MOONCAKE_ENABLE_DFS", "1"),
          fs_adapter_("MOONCAKE_DFS_FS_ADAPTER", "posix"),
          root_dir_("MOONCAKE_DFS_ROOT_DIR", root_.c_str()),
          shard_count_("MOONCAKE_DFS_SHARD_COUNT", "1"),
          shard_capacity_("MOONCAKE_DFS_SHARD_CAPACITY", shard_capacity),
          alignment_("MOONCAKE_DFS_ALIGNMENT", "4096"),
          // Keep the background path disabled so tests drive one exact
          // transaction through the EvictDfs action.
          eviction_("MOONCAKE_DFS_EVICTION_ENABLED", "0"),
          high_watermark_("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9"),
          low_watermark_("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.7"),
          deferred_free_("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0"),
          single_tenant_("MOONCAKE_DFS_SINGLE_TENANT", "true") {
        std::filesystem::create_directories(root_);
    }

    ~ScopedDfsEnvironment() {
        std::error_code error;
        std::filesystem::remove_all(root_, error);
    }

   private:
    std::string root_;
    ScopedEnvVar enable_dfs_;
    ScopedEnvVar fs_adapter_;
    ScopedEnvVar root_dir_;
    ScopedEnvVar shard_count_;
    ScopedEnvVar shard_capacity_;
    ScopedEnvVar alignment_;
    ScopedEnvVar eviction_;
    ScopedEnvVar high_watermark_;
    ScopedEnvVar low_watermark_;
    ScopedEnvVar deferred_free_;
    ScopedEnvVar single_tenant_;
};

std::string DfsEvictionKey(size_t index) {
    return "dfs_evict_" + std::to_string(index);
}

// One prepared batch of four dual-replica objects, an optional set of leased
// keys, one eviction transaction, and the per-key survivor counts. A leased
// key is a rejected candidate; eviction must skip it without rolling back the
// accepted candidates that share its prepared batch.
void RunDfsEvictionCase(
    const std::string& case_name, const std::vector<size_t>& leased_indexes,
    const std::vector<std::optional<size_t>>& expected_replica_counts,
    bool evict_memory_first = false) {
    const ScopedDfsEnvironment dfs("master_dfs_scenario_evict_" + case_name,
                                   "32768");
    MasterScenario scenario("DFS eviction case " + case_name);
    scenario.Given(MemoryNode("memory"));
    for (size_t index = 0; index < 4; ++index) {
        // Four 8 KiB objects fill the 32 KiB shard past the high watermark.
        scenario.When(PutStart(DfsEvictionKey(index), 8 * 1024).DfsReplicas(1));
        scenario.When(PutEnd(DfsEvictionKey(index)).OfType(ReplicaType::ALL));
    }
    for (const size_t index : leased_indexes) {
        scenario.Then(Object(DfsEvictionKey(index)).IsReadable());
    }
    if (evict_memory_first) {
        scenario.When(EvictMemory(1.0));
    }
    scenario.When(EvictDfs());
    for (size_t index = 0; index < expected_replica_counts.size(); ++index) {
        const auto& expected = expected_replica_counts[index];
        if (expected.has_value()) {
            scenario.Then(Object(DfsEvictionKey(index)).HasReplicas(*expected));
        } else {
            scenario.Then(Object(DfsEvictionKey(index)).DoesNotExist());
        }
    }
    if (evict_memory_first) {
        scenario.When(PutStart("dfs_evict_reclaimed", 100).DfsReplicas(1));
        scenario.When(
            PutRevoke("dfs_evict_reclaimed").OfType(ReplicaType::ALL));
    }
}

}  // namespace

TEST(MasterServiceDfsScenarioTest, PutEndAllAndMismatchedUpsertAreAtomic) {
    const ScopedDfsEnvironment dfs("master_dfs_scenario_atomic", "1048576");
    MasterScenario(
        "PutEnd(ALL) commits both replicas together and a "
        "mismatched upsert changes neither")
        .Given(MemoryNode("memory"))
        .When(PutStart("dfs_atomic", 4_KB).DfsReplicas(1).ExpectReplicas(2))
        .When(PutEnd("dfs_atomic").OfType(ReplicaType::ALL))
        .Then(Object("dfs_atomic").HasReplicas(2).HasCompleteReplicas(2))
        .When(UpsertStart("dfs_atomic", 4_KB)
                  .ExpectError(ErrorCode::INVALID_PARAMS))
        .Then(Object("dfs_atomic").HasReplicas(2).HasCompleteReplicas(2))
        .When(PutStart("dfs_revoke", 4_KB).DfsReplicas(1))
        .When(PutRevoke("dfs_revoke").OfType(ReplicaType::ALL))
        .Then(Object("dfs_revoke").DoesNotExist());
}

TEST(MasterServiceDfsScenarioTest, FailedDfsPutStartDoesNotLeakTenantQuota) {
    const ScopedDfsEnvironment dfs("master_dfs_scenario_quota", "1048576");
    // The DFS shard holds 1 MB, so a 4 MB dual-replica put fails admission.
    // The follow-up memory-only put of the full 4 MB quota succeeds, which it
    // could not if the failed attempt had leaked a quota charge.
    MasterScenario("a DFS put that fails admission releases its quota charge")
        .Given(MemoryNode("memory"))
        .Given(Tenant(TenantId::Default().value()).Quota(4096_KB))
        .When(PutStart("dfs_quota_failure", 4096_KB)
                  .DfsReplicas(1)
                  .ExpectError(ErrorCode::NO_AVAILABLE_HANDLE))
        .When(PutStart("quota_after_dfs_failure", 4096_KB))
        .When(PutRevoke("quota_after_dfs_failure").OfType(ReplicaType::ALL));
}

TEST(MasterServiceDfsScenarioTest, EvictionCommitsUnleasedCandidates) {
    RunDfsEvictionCase("commit", {}, {1, 1, 2, 2});
}

TEST(MasterServiceDfsScenarioTest, EvictionRejectsAllLeasedCandidates) {
    RunDfsEvictionCase("reject", {0, 1, 2, 3}, {2, 2, 2, 2});
}

TEST(MasterServiceDfsScenarioTest, EvictionSplitsSharedPreparedBatch) {
    // Key 1 shares the first prepared batch with key 0. Rejecting key 1 must
    // not roll back key 0, and the same high-watermark trigger must continue
    // to key 2 so the shard reaches its low watermark.
    RunDfsEvictionCase("mixed", {1}, {1, 2, 1, 2});
}

TEST(MasterServiceDfsScenarioTest, EvictionReclaimsLastReplicas) {
    // Memory eviction may leave DFS as the only remaining replica. DFS
    // eviction must still reclaim those allocations and erase metadata for
    // objects whose final replica was removed.
    RunDfsEvictionCase("last_replica", {},
                       {std::nullopt, std::nullopt, size_t{1}, size_t{1}},
                       /*evict_memory_first=*/true);
}

class KVCacheKindDfsEvictionTest
    : public ::testing::TestWithParam<const char*> {};

TEST_P(KVCacheKindDfsEvictionTest, ReclaimsOrdinaryThenDeferredLastReplicas) {
    const ScopedDfsEnvironment dfs("kv_kind_dfs", "16384");
    const ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", GetParam());
    const ScopedEnvVar bucket_size("MOONCAKE_DFS_BUCKET_CAPACITY", "8192");
    const ScopedEnvVar bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "4");
    const ScopedEnvVar low("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.8");
    const ScopedEnvVar enabled("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    const ScopedEnvVar interval("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL", "60");
    MasterService service(
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(0)
            .set_kv_cache_kind_evict("MAMBA=PROTECT,SWA=DEFER")
            .build());
    MasterServiceTestPeer::StopEvictionForTesting(service);
    const auto tenant = TenantId::Default();
    const UUID client = generate_uuid();
    auto put_key = [&](const std::string& key, KVCacheKind kind) {
        ReplicateConfig config;
        config.replica_num = 0;
        config.dfs_replica_num = 1;
        config.data_type = ObjectDataType::KVCACHE;
        config.kv_cache_kinds = std::vector<KVCacheKind>{kind};
        ASSERT_TRUE(service.PutStart(client, key, tenant, 4096, config)) << key;
        ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::DFS))
            << key;
    };
    const bool bucket = std::string(GetParam()) == "bucket";
    auto put = [&](const std::string& key, KVCacheKind kind) {
        put_key(key, kind);
        if (bucket) put_key(key + "-peer", KVCacheKind::FULL);
    };
    auto exists = [&](const std::string& key, bool expected) {
        auto result = service.ProbeKey(key, tenant);
        ASSERT_TRUE(result) << key;
        EXPECT_EQ(*result, expected) << key;
    };
    // Give the protected and deferred objects the oldest storage extents.
    put("protected", KVCacheKind::MAMBA);
    put("deferred", KVCacheKind::SWA);
    put("ordinary", KVCacheKind::FULL);
    put("active", KVCacheKind::MAMBA);
    MasterServiceTestPeer(service).RunDfsEvictionForTesting();
    exists("ordinary", false);
    exists("deferred", true);
    exists("protected", true);
    put("refill", KVCacheKind::MAMBA);
    MasterServiceTestPeer(service).RunDfsEvictionForTesting();
    exists("deferred", false);
    exists("protected", true);
    exists("active", true);
    exists("refill", true);
    if (bucket) {
        exists("protected-peer", true);
        exists("deferred-peer", false);
        exists("ordinary-peer", false);
    }
}

INSTANTIATE_TEST_SUITE_P(DfsAllocators, KVCacheKindDfsEvictionTest,
                         ::testing::Values("shard", "bucket"));

TEST(KVCacheKindBucketEviction, KindHoldContinuesAndDefers) {
    // Low watermark 0 keeps the scan alive after the first ordinary bucket.
    // A protected or deferred member must not stop that scan, and the
    // deferred bucket must stay until a later pass has no ordinary bucket.
    const ScopedDfsEnvironment dfs("kv_kind_bucket_hold", "16384");
    const ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", "bucket");
    const ScopedEnvVar bucket_size("MOONCAKE_DFS_BUCKET_CAPACITY", "8192");
    const ScopedEnvVar bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "4");
    const ScopedEnvVar high("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.5");
    const ScopedEnvVar low("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0");
    const ScopedEnvVar enabled("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    const ScopedEnvVar interval("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL", "60");
    MasterService service(
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(0)
            .set_kv_cache_kind_evict("MAMBA=PROTECT,SWA=DEFER")
            .build());
    MasterServiceTestPeer::StopEvictionForTesting(service);
    const auto tenant = TenantId::Default();
    const UUID client = generate_uuid();
    auto put = [&](const std::string& key, KVCacheKind kind,
                   bool hard_pin = false) {
        ReplicateConfig config;
        config.replica_num = 0;
        config.dfs_replica_num = 1;
        config.with_hard_pin = hard_pin;
        config.data_type = ObjectDataType::KVCACHE;
        config.kv_cache_kinds = std::vector<KVCacheKind>{kind};
        ASSERT_TRUE(service.PutStart(client, key, tenant, 4096, config)) << key;
        ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::DFS))
            << key;
    };
    auto exists = [&](const std::string& key, bool expected) {
        auto result = service.ProbeKey(key, tenant);
        ASSERT_TRUE(result) << key;
        EXPECT_EQ(*result, expected) << key;
    };
    // Each pair fills one bucket. The last pair stays in the open bucket.
    put("protected", KVCacheKind::MAMBA);
    put("protected-peer", KVCacheKind::FULL);
    put("deferred", KVCacheKind::SWA);
    put("deferred-peer", KVCacheKind::FULL);
    put("ordinary", KVCacheKind::FULL);
    put("ordinary-peer", KVCacheKind::FULL);
    put("open", KVCacheKind::FULL, true);
    put("open-peer", KVCacheKind::FULL);

    MasterServiceTestPeer(service).RunDfsEvictionForTesting();
    exists("ordinary", false);
    exists("ordinary-peer", false);
    exists("deferred", true);
    exists("deferred-peer", true);
    exists("protected", true);
    exists("protected-peer", true);

    // Seal the hard-pinned ordinary bucket. It cannot relieve pressure and
    // must not prevent the next pass from reclaiming the deferred bucket.
    put("next-open", KVCacheKind::FULL);
    MasterServiceTestPeer(service).RunDfsEvictionForTesting();
    exists("deferred", false);
    exists("deferred-peer", false);
    exists("protected", true);
    exists("protected-peer", true);
    exists("open", true);
    exists("open-peer", true);
    exists("next-open", true);
}

class ManagedWeightDfsEvictionTest : public MasterServiceTest {};

TEST_F(ManagedWeightDfsEvictionTest,
       GenericDfsEvictionPreservesEveryManagedWeightMember) {
    const ScopedDfsEnvironment dfs("managed_weight_dfs_eviction", "16384");
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service);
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
        .expected_logical_bytes = 4096,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = ComputeWeightAffinityMappingSha256(
                    {{"managed-weight-dfs-payload", 4096,
                      "managed-weight-dfs-payload"}}),
            },
    });
    ASSERT_TRUE(importing.has_value());

    const std::string payload_key = "managed-weight-dfs-payload";
    const std::string manifest_key =
        "weights/production/llama-70b/step-100/7/manifest";
    ReplicateConfig payload_config;
    payload_config.replica_num = 1;
    payload_config.dfs_replica_num = 1;
    payload_config.data_type = ObjectDataType::WEIGHT;
    payload_config.group_ids =
        std::vector<std::string>{importing->manifest.payload_group_id};
    payload_config.residency_affinity_ids =
        std::vector<std::string>{payload_key};
    ASSERT_TRUE(service.PutStart(client_id, payload_key, TenantId::Default(),
                                 4096, payload_config));
    ASSERT_TRUE(service.PutEnd(client_id, payload_key, TenantId::Default(),
                               ReplicaType::ALL));

    auto manifest_config = payload_config;
    manifest_config.data_type = ObjectDataType::METADATA;
    manifest_config.residency_affinity_ids.reset();
    ASSERT_TRUE(service.PutStart(client_id, manifest_key, TenantId::Default(),
                                 4096, manifest_config));
    ASSERT_TRUE(service.PutEnd(client_id, manifest_key, TenantId::Default(),
                               ReplicaType::ALL));
    ASSERT_TRUE(service.CommitWeightImport(CommitWeightImportRequest{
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
                .logical_bytes = 4096,
            },
    }));

    MasterServiceTestPeer(service).RunDfsEvictionForTesting();
    auto payload = service.GetReplicaList(payload_key, TenantId::Default());
    auto manifest = service.GetReplicaList(manifest_key, TenantId::Default());
    ASSERT_TRUE(payload.has_value());
    ASSERT_TRUE(manifest.has_value());
    EXPECT_EQ(2u, payload->replicas.size());
    EXPECT_EQ(2u, manifest->replicas.size());
}

TEST(MasterServiceDfsScenarioTest,
     BatchPutStartRecoversDfsExhaustionAndRelocks) {
    // 3 buckets x 8 KiB = 24 KiB capacity (two 4 KiB objects per bucket).
    // Stop background eviction so only synchronous TryReclaimOnExhaustion via
    // BatchPutStart's delegate_to_put_start fallback can free space.
    const ScopedDfsEnvironment dfs("batch_put_dfs_exhaustion", "24576");
    const ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", "bucket");
    const ScopedEnvVar bucket_size("MOONCAKE_DFS_BUCKET_CAPACITY", "8192");
    const ScopedEnvVar bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "3");
    const ScopedEnvVar high("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9");
    const ScopedEnvVar low("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.5");
    const ScopedEnvVar enabled("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    const ScopedEnvVar interval("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL", "60");
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build());
    MasterServiceTestPeer::StopEvictionForTesting(service);
    const auto tenant = TenantId::Default();
    const UUID client = generate_uuid();

    // Seed 5 completed objects: buckets 0 and 1 are sealed & evictable, and
    // bucket 2 has one 4 KiB slot left.
    ReplicateConfig seed_config;
    seed_config.replica_num = 0;
    seed_config.dfs_replica_num = 1;
    seed_config.data_type = ObjectDataType::KVCACHE;
    for (size_t i = 0; i < 5; ++i) {
        const std::string key = "dfs_seed_" + std::to_string(i);
        ASSERT_TRUE(service.PutStart(client, key, tenant, 4096, seed_config))
            << key;
        ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::DFS))
            << key;
    }

    // All 4 keys fit in one batch chunk:
    // - k0 fills bucket 2 in-lock.
    // - k1 hits exhaustion -> delegates to PutStart (unlocks, creates lazy
    //   fallback config, evicts bucket 0).
    // - k2 sees ns == nullptr -> relocks and fills the reclaimed bucket.
    // - k3 hits exhaustion -> delegates again (reuses fallback config via
    //   SetKeyIds, evicts bucket 1).
    const std::vector<std::string> keys = {
        "dfs_batch_0_inlock",
        "dfs_batch_1_exhaust",
        "dfs_batch_2_relock",
        "dfs_batch_3_exhaust",
    };
    const std::vector<uint64_t> sizes(keys.size(), 4096);
    ReplicateConfig batch_config;
    batch_config.replica_num = 0;
    batch_config.dfs_replica_num = 1;
    batch_config.data_type = ObjectDataType::KVCACHE;
    batch_config.session_ids =
        std::vector<std::string>{"dfs-s0", "dfs-s1", "dfs-s2", "dfs-s3"};
    batch_config.residency_affinity_ids =
        std::vector<std::string>{"dfs-a0", "dfs-a1", "dfs-a2", "dfs-a3"};
    batch_config.kv_cache_kinds =
        std::vector<KVCacheKind>{KVCacheKind::FULL, KVCacheKind::SWA,
                                 KVCacheKind::MAMBA, KVCacheKind::FULL};

    auto start_results =
        service.BatchPutStart(client, keys, tenant, sizes, batch_config);
    ASSERT_EQ(start_results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(start_results[i].has_value())
            << keys[i] << ": " << toString(start_results[i].error());
        ASSERT_EQ(1u, start_results[i]->size()) << keys[i];
        EXPECT_TRUE(start_results[i]->front().is_dfs_replica()) << keys[i];
    }

    std::vector<ObjectMeta> metas;
    metas.reserve(keys.size());
    for (const auto& key : keys) {
        metas.push_back({key, std::nullopt});
    }
    auto end_results =
        service.BatchPutEnd(client, metas, tenant, ReplicaType::DFS);
    ASSERT_EQ(end_results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(end_results[i].has_value()) << keys[i];
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant, keys[i]});
        ASSERT_TRUE(accessor.Exists()) << keys[i];
        EXPECT_EQ((*batch_config.session_ids)[i], accessor.Get().session_id)
            << keys[i];
        EXPECT_EQ((*batch_config.residency_affinity_ids)[i],
                  accessor.Get().residency_affinity_id)
            << keys[i];
        EXPECT_EQ((*batch_config.kv_cache_kinds)[i],
                  accessor.Get().kv_cache_kind)
            << keys[i];
    }

    // Both sealed seed buckets (0..3) were reclaimed on exhaustion, while
    // dfs_seed_4 shared bucket 2 with dfs_batch_0_inlock and survives.
    for (size_t i = 0; i < 4; ++i) {
        auto exists = service.ProbeKey("dfs_seed_" + std::to_string(i), tenant);
        ASSERT_TRUE(exists.has_value());
        EXPECT_FALSE(*exists) << "dfs_seed_" << i;
    }
    auto survivor = service.ProbeKey("dfs_seed_4", tenant);
    ASSERT_TRUE(survivor.has_value());
    EXPECT_TRUE(*survivor);
}

}  // namespace mooncake::test
