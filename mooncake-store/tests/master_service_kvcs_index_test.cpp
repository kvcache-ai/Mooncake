#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <algorithm>
#include <condition_variable>
#include <future>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <memory>
#include <string>
#include <vector>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "client_session/client_session_registry_test_peer.h"
#include "common/network.h"
#include "kvcs_probe_rpc.h"
#include "master_metric_manager.h"
#include "master_client.h"
#include "master_service.h"
#include "pyclient.h"
#include "rpc_service.h"

namespace mooncake::test {

constexpr int64_t kClientActiveTtlSec = 3600;

class MasterServiceKvcsIndexTestPeer {
   public:
    static void SuppressWorkerStart(MasterService& service) {
        // A finished joinable thread suppresses lazy startup during manual
        // passes, including re-registration from inside the probe handler.
        if (!service.kvcs_probe_thread_.joinable()) {
            service.kvcs_probe_thread_ = std::thread([] {});
        }
    }
    static void Stop(MasterService& service) {
        {
            std::lock_guard lock(service.kvcs_probe_mutex_);
            service.kvcs_probe_stopping_ = true;
        }
        service.kvcs_probe_cv_.notify_all();
    }
    static void Join(MasterService& service) {
        if (service.kvcs_probe_thread_.joinable())
            service.kvcs_probe_thread_.join();
    }
    static void RetireLiveness(MasterService& service,
                               const ClientSessionSharedPtr& session) {
        ASSERT_NE(session, nullptr);
        // Stop monitoring to isolate probe admission from ordinary offboarding.
        service.client_sessions_.Stop();
        const auto suspected_at = ClientSessionRegistry::Clock::now() +
                                  std::chrono::seconds(kClientActiveTtlSec + 1);
        ClientSessionRegistryTestPeer::ExpireSessions(service.client_sessions_,
                                                      suspected_at);
        EXPECT_EQ(session->state(), ClientLivenessState::SUSPECTED);
        ClientSessionRegistryTestPeer::ExpireSessions(
            service.client_sessions_,
            suspected_at +
                std::chrono::seconds(DEFAULT_CLIENT_SUSPICION_TTL_SEC + 1));
        EXPECT_EQ(session->state(), ClientLivenessState::OFFLINE);
    }
    static void ReplaceLiveness(MasterService& service, const UUID& client) {
        const auto previous = Liveness(service, client);
        ASSERT_NE(previous, nullptr);
        // Retire the old incarnation without holding an admission guard.
        RetireLiveness(service, previous);
        ASSERT_TRUE(service.client_sessions_.Remove(client, previous));
        {
            auto registration =
                service.client_sessions_.BeginRegistration(client);
            ASSERT_TRUE(registration);
            EXPECT_NE(registration->Session(), previous);
            registration->Commit();
        }
        // The replaced fixture client had already mounted its ordinary segment.
        {
            auto remount = service.client_sessions_.BeginRemount(client);
            ASSERT_TRUE(remount);
            remount->Commit();
        }
    }
    static void PauseProbeWorker(MasterService& service) {
        {
            std::lock_guard lock(service.kvcs_probe_mutex_);
            service.kvcs_probe_stopping_ = true;
        }
        service.kvcs_probe_cv_.notify_all();
        if (service.kvcs_probe_thread_.joinable()) {
            service.kvcs_probe_thread_.join();
        }
        service.kvcs_probe_stopping_ = false;
        SuppressWorkerStart(service);
    }
    static void Probe(MasterService& service) { service.RunKvcsProbePass(); }
    static bool WorkerStarted(MasterService& service) {
        return service.kvcs_probe_thread_.joinable();
    }
    static ClientSessionSharedPtr Liveness(MasterService& service,
                                           const UUID& client) {
        const auto guard =
            service.client_sessions_.TryAcquireRetainingSession(client);
        return guard ? guard->Session() : nullptr;
    }
    static size_t NodeCount(MasterService& service) {
        std::lock_guard lock(service.kvcs_probe_mutex_);
        return service.kvcs_probe_nodes_.size();
    }
    static void Evict(MasterService& service) { service.BatchEvict(1.0, 1.0); }
    static auto Scan(MasterService& service, const TenantId& tenant,
                     const std::string& backend, KvcsIndex::Cursor& cursor) {
        return service.kvcs_index_.Scan(tenant, backend, cursor, 4096);
    }
};

namespace {

class MasterKvcsIndexTest : public ::testing::Test {
   protected:
    void SetUp() override {
        MasterServiceConfig config;
        config.offload_config.enable_offload = false;
        config.default_kv_lease_ttl = 0;
        config.client_active_ttl_sec = kClientActiveTtlSec;
        service = std::make_unique<MasterService>(config);
        client_id = generate_uuid();
        Segment segment;
        segment.id = generate_uuid();
        segment.name = "kvcs-index-test-segment";
        segment.base = 0x300000000;
        segment.size = 16 * 1024 * 1024;
        ASSERT_TRUE(service->MountSegment(segment, client_id));
    }
    void WriteOrdinary(const std::string& key, bool complete = true) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.soft_pin_action = SoftPinAction::DISABLE;
        ASSERT_TRUE(service->PutStart(client_id, key, tenant, 128, config));
        if (complete) {
            ASSERT_TRUE(
                service->PutEnd(client_id, key, tenant, ReplicaType::MEMORY));
        }
    }
    void RegisterProbe(int port) {
        MasterServiceKvcsIndexTestPeer::SuppressWorkerStart(*service);
        ASSERT_TRUE(service->RegisterKvcsProbeClient(
            client_id, tenant, {backend, "127.0.0.1:" + std::to_string(port)}));
        MasterServiceKvcsIndexTestPeer::PauseProbeWorker(*service);
    }
    void RetireClient() {
        const auto record =
            MasterServiceKvcsIndexTestPeer::Liveness(*service, client_id);
        ASSERT_NE(record, nullptr);
        MasterServiceKvcsIndexTestPeer::RetireLiveness(*service, record);
    }
    std::unique_ptr<MasterService> service;
    UUID client_id;
    const TenantId tenant = TenantId::Default();
    const std::string backend = "test-kvcs-backend";
};

TEST_F(MasterKvcsIndexTest, OrdinaryCompleteWinsAndOldRemoveLeavesIndex) {
    ASSERT_FALSE(MasterServiceKvcsIndexTestPeer::WorkerStarted(*service));
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"shared", 777}}));
    WriteOrdinary("shared");
    auto result =
        service->GetReplicaListWithKvcsIndex("shared", tenant, backend);
    ASSERT_TRUE(result);
    ASSERT_EQ(result->replicas.size(), 1u);
    EXPECT_TRUE(result->replicas.front().is_memory_replica());
    EXPECT_FALSE(result->kvcs_index.has_value());
    ASSERT_TRUE(service->Remove("shared", tenant, true));
    result = service->GetReplicaListWithKvcsIndex("shared", tenant, backend);
    ASSERT_TRUE(result);
    ASSERT_TRUE(result->kvcs_index.has_value());
    EXPECT_EQ(result->kvcs_index->object_size, 777u);
    EXPECT_EQ(service->GetKeyCount(), 0u);
}

TEST_F(MasterKvcsIndexTest, KvcsOnlyGrantsNoLeaseOrMemoryHit) {
    auto& metrics = MasterMetricManager::instance();
    const auto memory_bytes = metrics.get_mem_cache_hit_bytes();
    const auto memory_hits =
        metrics.calculate_cache_stats()
            [MasterMetricManager::CacheHitStat::MEMORY_HITS];
    const auto memory_objects = metrics.get_mem_cache_nums();
    const auto storage = service->GetStorageUsageSnapshot();
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"only", 987}}));
    auto result = service->GetReplicaListWithKvcsIndex("only", tenant, backend);
    ASSERT_TRUE(result);
    EXPECT_TRUE(result->replicas.empty());
    EXPECT_EQ(result->lease_ttl_ms, 0u);
    ASSERT_TRUE(result->kvcs_index.has_value());
    EXPECT_EQ(result->kvcs_index->object_size, 987u);
    EXPECT_EQ(metrics.get_mem_cache_hit_bytes(), memory_bytes);
    EXPECT_EQ(metrics.calculate_cache_stats()
                  [MasterMetricManager::CacheHitStat::MEMORY_HITS],
              memory_hits);
    EXPECT_EQ(metrics.get_mem_cache_nums(), memory_objects);
    EXPECT_EQ(service->GetKeyCount(), 0u);
    EXPECT_EQ(service->GetStorageUsageSnapshot().memory.used_bytes,
              storage.memory.used_bytes);
    EXPECT_FALSE(service->GetReplicaList("only", tenant));
}

TEST_F(MasterKvcsIndexTest, ProcessingOrdinaryFallsBackAndBatchKeepsPositions) {
    WriteOrdinary("ready");
    WriteOrdinary("pending", false);
    ASSERT_TRUE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {{"ready", 777}, {"pending", 456, 128}}));
    EXPECT_TRUE(
        service->BatchGetReplicaListWithKvcsIndex({}, tenant, backend).empty());
    const auto results = service->BatchGetReplicaListWithKvcsIndex(
        {"missing", "pending", "ready", "pending"}, tenant, backend);
    ASSERT_EQ(results.size(), 4u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(results[1]);
    EXPECT_TRUE(results[1]->replicas.empty());
    ASSERT_TRUE(results[1]->kvcs_index.has_value());
    EXPECT_EQ(results[1]->kvcs_index->object_size, 456u);
    EXPECT_EQ(results[1]->kvcs_index->chunk_size, 128u);
    ASSERT_TRUE(results[2]);
    EXPECT_FALSE(results[2]->kvcs_index.has_value());
    EXPECT_FALSE(results[2]->replicas.empty());
    ASSERT_TRUE(results[3]);
    EXPECT_EQ(results[3]->kvcs_index->token.registration_seq,
              results[1]->kvcs_index->token.registration_seq);
}

TEST_F(MasterKvcsIndexTest, RejectsInvalidBatchAndBackendWithoutPartialWrites) {
    auto result = service->RegisterKvcsObjects(client_id, tenant, backend,
                                               {{"good", 1}, {"bad", 0}});
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(service->GetReplicaListWithKvcsIndex("good", tenant, backend));
    EXPECT_FALSE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {{"good", 1}, {"bad-layout", 2, 3}}));
    EXPECT_FALSE(service->GetReplicaListWithKvcsIndex("good", tenant, backend));
    EXPECT_FALSE(service->RegisterKvcsObjects(client_id, TenantId("_reserved"),
                                              backend, {{"bad-tenant", 1}}));
    EXPECT_FALSE(service->RegisterKvcsObjects(
        client_id, tenant, backend,
        std::vector<KvcsIndexWrite>(4097, {"too-many", 1})));
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"bound", 1}}));
    EXPECT_FALSE(service->RegisterKvcsObjects(client_id, tenant, "other",
                                              {{"bound", 2}}));
    EXPECT_FALSE(service->ClearKvcsObjects(client_id, tenant, "other"));
    EXPECT_FALSE(
        service->RemoveKvcsObjects(client_id, tenant, "other", {"bound"}));
    EXPECT_FALSE(service->RegisterKvcsProbeClient(
        client_id, tenant, {"other", "127.0.0.1:12345"}));
    EXPECT_FALSE(
        service->GetReplicaListWithKvcsIndex("bound", tenant, "other"));
    EXPECT_TRUE(service->GetReplicaListWithKvcsIndex("bound", tenant, backend));
}

TEST_F(MasterKvcsIndexTest,
       PrefixRegistrationIsIdempotentAndPreservesFullKeys) {
    const std::string prefix = "model-rank-0-group-1@";
    const std::string late = prefix + "late";
    auto old =
        service->RegisterKvcsObjects(client_id, tenant, backend, {{late, 11}});
    ASSERT_TRUE(old);
    const auto storage = service->GetStorageUsageSnapshot();
    auto epoch =
        service->RegisterKvcsKeyPrefixes(client_id, tenant, backend, {prefix});
    ASSERT_TRUE(epoch);
    auto duplicate = service->RegisterKvcsKeyPrefixes(
        generate_uuid(), tenant, backend, {prefix, prefix});
    ASSERT_TRUE(duplicate);
    EXPECT_EQ(*epoch, *duplicate);
    auto ping = service->Ping(client_id);
    ASSERT_TRUE(ping);
    EXPECT_EQ(ping->kvcs_index_epoch, *epoch);
    EXPECT_FALSE(MasterServiceKvcsIndexTestPeer::WorkerStarted(*service));
    EXPECT_EQ(service->GetKeyCount(), 0u);
    EXPECT_EQ(service->GetStorageUsageSnapshot().memory.used_bytes,
              storage.memory.used_bytes);
    const std::string binary = prefix + std::string("hash\0tail", 9);
    auto current = service->RegisterKvcsObjects(
        client_id, tenant, backend,
        {{late, 22}, {binary, 33}, {"unmatched", 44}});
    ASSERT_TRUE(current);
    EXPECT_EQ(service->GetKvcsIndexSize(),
              3u);  // No late-registration duplicate.
    const auto results = service->BatchGetReplicaListWithKvcsIndex(
        {late, binary, "unmatched"}, tenant, backend);
    ASSERT_EQ(results.size(), 3u);
    for (size_t i = 0; i < results.size(); ++i) {
        ASSERT_TRUE(results[i]);
        ASSERT_TRUE(results[i]->kvcs_index);
        EXPECT_EQ(results[i]->kvcs_index->object_size, 22u + i * 11);
        EXPECT_EQ(results[i]->kvcs_index->token.master_epoch, *epoch);
    }
    KvcsIndex::Cursor cursor;
    const auto scanned =
        MasterServiceKvcsIndexTestPeer::Scan(*service, tenant, backend, cursor);
    std::vector<std::string> scanned_keys;
    for (const auto& item : scanned) scanned_keys.push_back(item.key);
    std::sort(scanned_keys.begin(), scanned_keys.end());
    std::vector<std::string> full_keys{late, binary, "unmatched"};
    std::sort(full_keys.begin(), full_keys.end());
    EXPECT_EQ(scanned_keys, full_keys);
    auto removed = service->UnregisterKvcsObjects(
        client_id, tenant, backend, *epoch,
        {{late, old->front().token.registration_seq}});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 0u);
    removed = service->UnregisterKvcsObjects(
        client_id, tenant, backend, *epoch,
        {{binary, (*current)[1].token.registration_seq}});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 1u);
    EXPECT_FALSE(service->GetReplicaListWithKvcsIndex(binary, tenant, backend));
    EXPECT_TRUE(service->GetReplicaListWithKvcsIndex(late, tenant, backend));
    EXPECT_TRUE(service->ClearKvcsObjects(client_id, tenant, backend));
    EXPECT_FALSE(service->RegisterKvcsKeyPrefixes(client_id, tenant, backend,
                                                  {prefix + "nested"}));
    EXPECT_TRUE(
        service->RegisterKvcsKeyPrefixes(client_id, tenant, backend, {prefix}));
}

TEST_F(MasterKvcsIndexTest, InvalidPrefixBatchesHaveNoPartialBinding) {
    for (const auto& prefixes : std::vector<std::vector<std::string>>{
             {},
             {""},
             {"1234"},
             {"valid@", "bad"},
             {"model@", "model@nested@"},
             std::vector<std::string>(4097, "prefix@"),
             {std::string(1024 * 1024 + 1, 'p')},
             {std::string(1024 * 1024, 'p'), "other@"}}) {
        const auto result = service->RegisterKvcsKeyPrefixes(client_id, tenant,
                                                             backend, prefixes);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_FALSE(
        service->RegisterKvcsKeyPrefixes(UUID{}, tenant, backend, {"valid@"}));
    EXPECT_FALSE(
        service->RegisterKvcsKeyPrefixes(client_id, tenant, "", {"valid@"}));
    EXPECT_FALSE(service->RegisterKvcsKeyPrefixes(
        client_id, TenantId("_reserved"), backend, {"valid@"}));
    // Invalid requests must not leave the original backend bound.
    ASSERT_TRUE(service->RegisterKvcsKeyPrefixes(client_id, tenant, "other",
                                                 {"valid@"}));
    EXPECT_FALSE(service->RegisterKvcsKeyPrefixes(client_id, tenant, backend,
                                                  {"new-prefix@"}));
    EXPECT_TRUE(service->RegisterKvcsObjects(client_id, tenant, "other",
                                             {{"valid@hash", 1}}));
}

TEST_F(MasterKvcsIndexTest, PrefixLimitsIncludePreviousBatches) {
    std::vector<std::string> prefixes;
    for (size_t i = 0; i < 4096; ++i)
        prefixes.push_back("prefix-" + std::to_string(i) + "@");
    auto epoch = service->RegisterKvcsKeyPrefixes(
        client_id, tenant, backend,
        {prefixes.begin(), prefixes.begin() + 2048});
    ASSERT_TRUE(epoch);
    ASSERT_TRUE(service->RegisterKvcsKeyPrefixes(
        client_id, tenant, backend, {prefixes.begin() + 2048, prefixes.end()}));
    EXPECT_FALSE(service->RegisterKvcsKeyPrefixes(client_id, tenant, backend,
                                                  {"overflow@"}));
    auto duplicate = service->RegisterKvcsKeyPrefixes(
        client_id, tenant, backend, {prefixes.front()});
    ASSERT_TRUE(duplicate);
    EXPECT_EQ(*duplicate, *epoch);
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    MasterService byte_limited(config);
    const std::string large(1024 * 1024, 'p');
    ASSERT_TRUE(byte_limited.RegisterKvcsKeyPrefixes(client_id, tenant, backend,
                                                     {large}));
    EXPECT_TRUE(byte_limited.RegisterKvcsKeyPrefixes(client_id, tenant, backend,
                                                     {large}));
    EXPECT_FALSE(byte_limited.RegisterKvcsKeyPrefixes(client_id, tenant,
                                                      backend, {"other@"}));
}

TEST_F(MasterKvcsIndexTest, PrefixBackendUsesNormalizedSingleTenant) {
    ASSERT_TRUE(service->RegisterKvcsKeyPrefixes(
        client_id, TenantId("tenant-a"), backend, {"model@"}));
    EXPECT_FALSE(service->RegisterKvcsKeyPrefixes(
        client_id, TenantId("tenant-b"), "other", {"model@"}));
    EXPECT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"model@hash", 7}}));
    EXPECT_TRUE(service->GetReplicaListWithKvcsIndex(
        "model@hash", TenantId("tenant-b"), backend));
}

TEST_F(MasterKvcsIndexTest,
       PrefixesRespectRegisteredTenantsAndBackendIsolation) {
    struct PolicyFile {
        std::filesystem::path path =
            std::filesystem::temp_directory_path() /
            ("kvcs-prefix-" + std::to_string(generate_uuid().first) + ".yaml");
        ~PolicyFile() {
            std::error_code ignored;
            std::filesystem::remove(path, ignored);
        }
    } policy_file;
    TenantQuotaPolicySnapshot policy;
    policy.tenant_quotas = {{"tenant-a", 64 * 1024 * 1024},
                            {"tenant-b", 64 * 1024 * 1024}};
    {
        std::ofstream output(policy_file.path);
        ASSERT_TRUE(output.is_open());
        output << FormatTenantQuotaPolicyYaml(policy);
        ASSERT_TRUE(output.good());
    }
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    config.enable_multi_tenants = true;
    config.tenant_quota_connector_type = "file";
    config.tenant_quota_connector_uri = policy_file.path.string();
    service = std::make_unique<MasterService>(config);
    const TenantId a("tenant-a"), b("tenant-b");
    auto unknown = service->RegisterKvcsKeyPrefixes(
        client_id, TenantId("unknown"), backend, {"model@"});
    ASSERT_FALSE(unknown);
    EXPECT_EQ(unknown.error(), ErrorCode::TENANT_NOT_REGISTERED);
    ASSERT_TRUE(
        service->RegisterKvcsKeyPrefixes(client_id, a, backend, {"model@"}));
    ASSERT_TRUE(
        service->RegisterKvcsKeyPrefixes(client_id, b, "other", {"model@"}));
    EXPECT_FALSE(
        service->RegisterKvcsKeyPrefixes(client_id, a, "other", {"another@"}));
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, a, backend,
                                             {{"model@hash", 10}}));
    EXPECT_FALSE(
        service->GetReplicaListWithKvcsIndex("model@hash", b, "other"));
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, b, "other",
                                             {{"model@hash", 20}}));
    auto result =
        service->GetReplicaListWithKvcsIndex("model@hash", a, backend);
    ASSERT_TRUE(result);
    ASSERT_TRUE(result->kvcs_index);
    EXPECT_EQ(result->kvcs_index->object_size, 10u);
}

TEST_F(MasterKvcsIndexTest, ProbeRegistrationRequiresExplicitRpcPort) {
    for (const auto* address :
         {"localhost", "127.0.0.1", "[::1]", ":12345", "localhost:0",
          "localhost:65536", "localhost:bad", "[::1]:0", "[::1]:bad"}) {
        SCOPED_TRACE(address);
        const auto result = service->RegisterKvcsProbeClient(
            client_id, tenant, {backend, address});
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    const auto ipv6 = service->RegisterKvcsProbeClient(
        client_id, tenant, {backend, "[::1]:12345"});
    ASSERT_TRUE(ipv6);
    const auto ping = service->Ping(client_id);
    ASSERT_TRUE(ping);
    ASSERT_TRUE(ping->kvcs_index_epoch.has_value());
    EXPECT_EQ(*ipv6, *ping->kvcs_index_epoch);
}

TEST_F(MasterKvcsIndexTest, OldSequenceAndForeignEpochCannotRevokeNewWrite) {
    auto old = service->RegisterKvcsObjects(client_id, tenant, backend,
                                            {{"key", 123}});
    ASSERT_TRUE(old);
    auto current = service->RegisterKvcsObjects(client_id, tenant, backend,
                                                {{"key", 456}});
    ASSERT_TRUE(current);
    EXPECT_NE(old->front().token.registration_seq,
              current->front().token.registration_seq);
    auto removed = service->UnregisterKvcsObjects(
        client_id, tenant, backend, old->front().token.master_epoch,
        {{"key", old->front().token.registration_seq}});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 0u);
    auto foreign_epoch = current->front().token.master_epoch;
    foreign_epoch.first ^= 1;
    removed = service->UnregisterKvcsObjects(
        client_id, tenant, backend, foreign_epoch,
        {{"key", current->front().token.registration_seq}});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 0u);
    removed = service->UnregisterKvcsObjects(
        client_id, tenant, backend, current->front().token.master_epoch,
        {{"key", current->front().token.registration_seq}});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 1u);
}

TEST_F(MasterKvcsIndexTest, CachedReadTokenCannotRevokeNewRegistration) {
    const auto old = service->RegisterKvcsObjects(client_id, tenant, backend,
                                                  {{"cached-token", 123}});
    ASSERT_TRUE(old);
    const auto current = service->RegisterKvcsObjects(
        client_id, tenant, backend, {{"cached-token", 456}});
    ASSERT_TRUE(current);
    auto foreign = current->front().token;
    foreign.master_epoch.first ^= 1;
    const std::array<KvcsIndexToken, 3> candidates{old->front().token, foreign,
                                                   current->front().token};
    const auto now =
        std::chrono::steady_clock::time_point(std::chrono::seconds(100));
    for (size_t i = 0; i < candidates.size(); ++i) {
        SCOPED_TRACE(i);
        const tl::expected<QueryResult, ErrorCode> query(
            tl::in_place, std::vector<Replica::Descriptor>{},
            now + std::chrono::milliseconds(1234), std::nullopt, tenant.value(),
            HotCachePutToken{},
            std::vector<ProviderReadContext>{
                {.logical_key = "cached-token",
                 .total_size = 123,
                 .layout_known = false,
                 .kvcs_index_token = candidates[i]}});
        const auto cached = to_cached_query_result_response(query, now);
        ASSERT_TRUE(cached.success);
        const auto wire = struct_pack::serialize(cached);
        const auto decoded =
            struct_pack::deserialize<CachedQueryResultResponse>(wire);
        ASSERT_TRUE(decoded);
        const auto restored = from_cached_query_result_response(*decoded, now);
        ASSERT_TRUE(restored);
        ASSERT_EQ(restored->provider_read_contexts.size(), 1u);
        const auto& token =
            restored->provider_read_contexts[0].kvcs_index_token;
        ASSERT_TRUE(token);
        EXPECT_EQ(token->master_epoch, candidates[i].master_epoch);
        EXPECT_EQ(token->registration_seq, candidates[i].registration_seq);
        const auto removed = service->UnregisterKvcsObjects(
            client_id, tenant, backend, token->master_epoch,
            {{"cached-token", token->registration_seq}});
        ASSERT_TRUE(removed);
        EXPECT_EQ(*removed, i == 2 ? 1u : 0u);
        const auto remaining = service->GetReplicaListWithKvcsIndex(
            "cached-token", tenant, backend);
        if (i < 2) {
            ASSERT_TRUE(remaining);
            ASSERT_TRUE(remaining->kvcs_index);
            EXPECT_EQ(remaining->kvcs_index->token.registration_seq,
                      current->front().token.registration_seq);
        } else {
            EXPECT_FALSE(remaining);
        }
    }
}

TEST_F(MasterKvcsIndexTest, OrdinaryEvictionDoesNotTouchIndependentIndex) {
    WriteOrdinary("evicted");
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"evicted", 128}}));
    MasterServiceKvcsIndexTestPeer::Evict(*service);
    EXPECT_FALSE(service->GetReplicaList("evicted", tenant));
    const auto result =
        service->GetReplicaListWithKvcsIndex("evicted", tenant, backend);
    ASSERT_TRUE(result);
    EXPECT_TRUE(result->kvcs_index.has_value());
}

TEST_F(MasterKvcsIndexTest, ClientLossDropsOnlyProbeNode) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 128}}));
    RegisterProbe(getFreeTcpPort());
    RetireClient();
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_EQ(MasterServiceKvcsIndexTestPeer::NodeCount(*service), 0u);
    const auto result =
        service->GetReplicaListWithKvcsIndex("warm", tenant, backend);
    ASSERT_TRUE(result);
    EXPECT_TRUE(result->kvcs_index.has_value());
}

TEST_F(MasterKvcsIndexTest, ProbeRemovesOnlyExplicitMissingNotErrors) {
    std::vector<KvcsIndexWrite> writes = {
        {"missing", 1}, {"present", 1}, {"error", 1}};
    for (size_t i = 0; i < 4093; ++i) {
        writes.push_back({"warm-" + std::to_string(i), 1});
    }
    ASSERT_TRUE(
        service->RegisterKvcsObjects(client_id, tenant, backend, writes));
    size_t largest_batch = 0;
    std::unordered_map<std::string, size_t> attempts;
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto keys, auto) {
            largest_batch = std::max(largest_batch, keys.size());
            std::vector<tl::expected<bool, ErrorCode>> results;
            for (const auto& key : keys) {
                ++attempts[key.key];
                if (key.key == "error") {
                    results.push_back(
                        tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
                } else {
                    results.emplace_back(key.key != "missing");
                }
            }
            return results;
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.scanned_keys, 4096u);
    EXPECT_EQ(metrics.verified_keys, 4095u);
    EXPECT_EQ(metrics.retry_keys, 2u);
    EXPECT_EQ(metrics.unresolved_keys, 1u);
    EXPECT_EQ(metrics.missing_removed, 1u);
    EXPECT_EQ(metrics.successful_rounds, 0u);
    EXPECT_LE(metrics.dispatch_keys_per_second, 10000.0);
    if (metrics.walk_completed_rounds == 0) {
        MasterServiceKvcsIndexTestPeer::Probe(*service);  // Finish cursor tail.
    }
    metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.walk_completed_rounds, 1u);
    EXPECT_EQ(metrics.successful_rounds, 0u);
    EXPECT_FALSE(metrics.last_round_success);
    EXPECT_EQ(largest_batch, 4096u);
    EXPECT_EQ(attempts["missing"], 1u);
    EXPECT_EQ(attempts["present"], 1u);
    EXPECT_EQ(attempts["error"], 3u);
    EXPECT_FALSE(
        service->GetReplicaListWithKvcsIndex("missing", tenant, backend));
    EXPECT_TRUE(
        service->GetReplicaListWithKvcsIndex("present", tenant, backend));
    EXPECT_TRUE(service->GetReplicaListWithKvcsIndex("error", tenant, backend));
    server.stop();
}

TEST_F(MasterKvcsIndexTest, RepeatedSweepsRevisitRegisteredKeys) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    std::atomic<bool> present{true};
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto keys, auto) {
            return std::vector<tl::expected<bool, ErrorCode>>(keys.size(),
                                                              present.load());
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
    present = false;
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_EQ(service->GetKvcsIndexSize(), 0u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, SingleClientRetriesAllErrorsInSameBatch) {
    ASSERT_TRUE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {{"a", 1024, 256}, {"b", 2048, 512}}));
    size_t calls = 0;
    std::vector<std::vector<std::string>> batches;
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            std::vector<std::string> keys;
            for (const auto& object : objects) {
                keys.push_back(object.key);
                EXPECT_EQ(object.chunk_size, object.object_size / 4);
            }
            batches.push_back(std::move(keys));
            ++calls;
            if (calls <= 2) {
                return std::vector<tl::expected<bool, ErrorCode>>(
                    objects.size(),
                    tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
            }
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              true);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    ASSERT_EQ(calls, 3u);
    EXPECT_EQ(batches[0], batches[1]);
    EXPECT_EQ(batches[1], batches[2]);
    const auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.scanned_keys, 2u);
    EXPECT_EQ(metrics.verified_keys, 2u);
    EXPECT_EQ(metrics.retry_keys, 4u);
    EXPECT_EQ(metrics.unresolved_keys, 0u);
    EXPECT_EQ(metrics.successful_rounds, 1u);
    EXPECT_TRUE(metrics.last_round_success);
    EXPECT_EQ(service->GetKvcsIndexSize(), 2u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, ConcurrentReregistrationSurvivesOldPhysicalMiss) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"rewrite", 1}}));
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto keys, auto) {
            EXPECT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                                     {{"rewrite", 2}}));
            return std::vector<tl::expected<bool, ErrorCode>>(keys.size(),
                                                              false);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    const auto result =
        service->GetReplicaListWithKvcsIndex("rewrite", tenant, backend);
    ASSERT_TRUE(result);
    ASSERT_TRUE(result->kvcs_index.has_value());
    EXPECT_EQ(result->kvcs_index->object_size, 2u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, BadProbeCardinalityPreservesAllEntries) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    KvcsProbeService probe(
        [&] { return backend; },
        [](auto, auto) {
            return std::vector<tl::expected<bool, ErrorCode>>{};
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_TRUE(service->GetReplicaListWithKvcsIndex("warm", tenant, backend));
    server.stop();
}

TEST_F(MasterKvcsIndexTest, ClientLostDuringPhysicalMissDoesNotRemoveIndex) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto keys, auto) {
            RetireClient();
            return std::vector<tl::expected<bool, ErrorCode>>(keys.size(),
                                                              false);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_TRUE(service->GetReplicaListWithKvcsIndex("warm", tenant, backend));
    server.stop();
}

class MasterKvcsTenantProbeTest : public MasterKvcsIndexTest,
                                  public ::testing::WithParamInterface<bool> {};

TEST_P(MasterKvcsTenantProbeTest, OfflinePendingTenantYieldsAndResumesCursor) {
    struct PolicyFile {
        std::filesystem::path path =
            std::filesystem::temp_directory_path() /
            ("kvcs-probe-" + std::to_string(generate_uuid().first) + ".yaml");
        ~PolicyFile() {
            std::error_code ignored;
            std::filesystem::remove(path, ignored);
        }
    } policy_file;
    TenantQuotaPolicySnapshot policy;
    policy.tenant_quotas = {{"tenant-a", 64 * 1024 * 1024},
                            {"tenant-b", 64 * 1024 * 1024}};
    {
        std::ofstream output(policy_file.path);
        ASSERT_TRUE(output.is_open());
        output << FormatTenantQuotaPolicyYaml(policy);
        ASSERT_TRUE(output.good());
    }
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    config.client_active_ttl_sec = kClientActiveTtlSec;
    config.enable_multi_tenants = true;
    config.tenant_quota_connector_type = "file";
    config.tenant_quota_connector_uri = policy_file.path.string();
    config.kvcs_probe_batch_size = 1;
    config.kvcs_probe_max_retries = 2;
    service = std::make_unique<MasterService>(config);
    MasterServiceKvcsIndexTestPeer::SuppressWorkerStart(*service);
    const TenantId a("tenant-a"), b("tenant-b");
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, a, backend,
                                             {{"a-one", 11}, {"a-two", 11}}));

    std::vector<std::string> a_keys;
    size_t b_calls = 0;
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            EXPECT_EQ(objects.size(), 1u);
            std::vector<tl::expected<bool, ErrorCode>> results;
            for (const auto& object : objects) {
                if (object.key == "b-only") {
                    ++b_calls;
                    results.emplace_back(false);
                    continue;
                }
                a_keys.push_back(object.key);
                EXPECT_EQ(object.object_size, 11u);
                if (a_keys.size() == 1) {
                    const auto session =
                        MasterServiceKvcsIndexTestPeer::Liveness(*service,
                                                                 client_id);
                    EXPECT_NE(session, nullptr);
                    MasterServiceKvcsIndexTestPeer::RetireLiveness(*service,
                                                                   session);
                }
                if (a_keys.size() == 2) {
                    results.push_back(
                        tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
                } else {
                    results.emplace_back(a_keys.size() >= 4);
                }
            }
            return results;
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    const KvcsProbeRegistration registration{
        backend, "127.0.0.1:" + std::to_string(port)};
    ASSERT_TRUE(service->RegisterKvcsProbeClient(client_id, a, registration));
    MasterServiceKvcsIndexTestPeer::PauseProbeWorker(*service);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    ASSERT_EQ(a_keys.size(), 1u);
    EXPECT_EQ(MasterServiceKvcsIndexTestPeer::NodeCount(*service), 0u);
    const auto original =
        service->GetReplicaListWithKvcsIndex(a_keys.front(), a, backend);
    ASSERT_TRUE(original);
    ASSERT_TRUE(original->kvcs_index);
    for (size_t pass = 0; pass < 3; ++pass)
        MasterServiceKvcsIndexTestPeer::Probe(*service);
    auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.scanned_keys, 1u);
    EXPECT_EQ(metrics.dispatched_keys, 1u);
    EXPECT_EQ(metrics.retry_keys, 0u);
    EXPECT_EQ(metrics.unresolved_keys, 0u);
    EXPECT_EQ(metrics.walk_completed_rounds, 0u);

    // B is first registered after A is OFFLINE, so expiry cannot retire B.
    const auto b_client = generate_uuid();
    ASSERT_TRUE(
        service->RegisterKvcsObjects(b_client, b, backend, {{"b-only", 7}}));
    ASSERT_TRUE(service->RegisterKvcsProbeClient(b_client, b, registration));
    for (size_t pass = 0;
         pass < 3 &&
         service->GetKvcsProbeMetricsSnapshot().walk_completed_rounds == 0;
         ++pass)
        MasterServiceKvcsIndexTestPeer::Probe(*service);
    metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(b_calls, 1u);
    EXPECT_EQ(a_keys.size(), 1u);
    EXPECT_EQ(metrics.scanned_keys, 2u);
    EXPECT_EQ(metrics.dispatched_keys, 2u);
    EXPECT_EQ(metrics.retry_keys, 0u);
    EXPECT_EQ(metrics.unresolved_keys, 0u);
    EXPECT_EQ(metrics.walk_completed_rounds, 1u);
    EXPECT_EQ(metrics.successful_rounds, 1u);
    EXPECT_TRUE(
        service->GetReplicaListWithKvcsIndex(a_keys.front(), a, backend));
    EXPECT_FALSE(service->GetReplicaListWithKvcsIndex("b-only", b, backend));

    const auto fresh_a = generate_uuid();
    ASSERT_NE(fresh_a, client_id);
    KvcsIndexToken rewritten_token;
    if (GetParam()) {
        const auto rewritten = service->RegisterKvcsObjects(
            fresh_a, a, backend, {{a_keys.front(), 22}});
        ASSERT_TRUE(rewritten);
        rewritten_token = rewritten->front().token;
    }
    ASSERT_TRUE(service->RegisterKvcsProbeClient(fresh_a, a, registration));
    // At most three A slots (retained batch, tail, completion), interleaved
    // with B even though B's now-empty index does not dispatch any more RPCs.
    for (size_t pass = 0;
         pass < 6 &&
         service->GetKvcsProbeMetricsSnapshot().walk_completed_rounds < 2;
         ++pass)
        MasterServiceKvcsIndexTestPeer::Probe(*service);
    ASSERT_EQ(a_keys.size(), 4u);
    EXPECT_EQ(a_keys[0], a_keys[1]);
    EXPECT_EQ(a_keys[1], a_keys[2]);
    EXPECT_NE(a_keys[2], a_keys[3]);
    metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(b_calls, 1u);
    EXPECT_EQ(metrics.scanned_keys, 3u);
    EXPECT_EQ(metrics.dispatched_keys, 5u);
    EXPECT_EQ(metrics.retry_keys, 2u);
    EXPECT_EQ(metrics.verified_keys, GetParam() ? 2u : 3u);
    EXPECT_EQ(metrics.unresolved_keys, GetParam() ? 1u : 0u);
    EXPECT_EQ(metrics.missing_removed, GetParam() ? 1u : 2u);
    EXPECT_EQ(metrics.walk_completed_rounds, 2u);
    EXPECT_EQ(metrics.successful_rounds, GetParam() ? 1u : 2u);
    EXPECT_EQ(metrics.last_round_success, !GetParam());
    EXPECT_LE(metrics.dispatch_keys_per_second,
              static_cast<double>(config.kvcs_probe_keys_per_second));
    const auto retained =
        service->GetReplicaListWithKvcsIndex(a_keys.front(), a, backend);
    if (GetParam()) {
        ASSERT_TRUE(retained);
        ASSERT_TRUE(retained->kvcs_index);
        EXPECT_EQ(retained->kvcs_index->object_size, 22u);
        EXPECT_EQ(retained->kvcs_index->token.master_epoch,
                  original->kvcs_index->token.master_epoch);
        EXPECT_NE(retained->kvcs_index->token.registration_seq,
                  original->kvcs_index->token.registration_seq);
        EXPECT_EQ(retained->kvcs_index->token.registration_seq,
                  rewritten_token.registration_seq);
    } else {
        EXPECT_FALSE(retained);
    }
    EXPECT_TRUE(
        service->GetReplicaListWithKvcsIndex(a_keys.back(), a, backend));
    server.stop();
}

INSTANTIATE_TEST_SUITE_P(RetainedBatch, MasterKvcsTenantProbeTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                             return info.param ? "RewrittenToken"
                                               : "OriginalToken";
                         });

TEST_F(MasterKvcsIndexTest, ConnectionReusedAcrossBoundedBatches) {
    std::vector<KvcsIndexWrite> writes;
    for (size_t i = 0; i < 5000; ++i)
        writes.push_back({"key-" + std::to_string(i), 1});
    ASSERT_TRUE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {writes.begin(), writes.begin() + 4096}));
    ASSERT_TRUE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {writes.begin() + 4096, writes.end()}));
    std::vector<size_t> sizes;
    std::atomic<int> inflight{0}, max_inflight{0};
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            max_inflight.store(std::max(max_inflight.load(), ++inflight));
            sizes.push_back(objects.size());
            --inflight;
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              true);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.verified_keys, 4096u);
    EXPECT_EQ(metrics.walk_completed_rounds, 0u);  // Cursor tail still pending.
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    metrics = service->GetKvcsProbeMetricsSnapshot();
    ASSERT_EQ(sizes, (std::vector<size_t>{4096, 904}));
    EXPECT_EQ(max_inflight, 1);
    EXPECT_EQ(metrics.connections, 1u);
    EXPECT_EQ(metrics.scanned_keys, 5000u);
    EXPECT_EQ(metrics.verified_keys, 5000u);
    EXPECT_EQ(metrics.successful_rounds, 1u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, OldRegistrationGenerationCannotRemoveMissingKey) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    const auto port = getFreeTcpPort();
    size_t calls = 0;
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            ++calls;
            if (calls == 1) {
                EXPECT_TRUE(service->RegisterKvcsProbeClient(
                    client_id, tenant,
                    {backend, "127.0.0.1:" + std::to_string(port)}));
            } else {
                EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
            }
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              calls != 1);
        });
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    const auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(calls, 2u);
    EXPECT_EQ(metrics.connections, 2u);
    EXPECT_EQ(metrics.verified_keys, 1u);
    EXPECT_EQ(metrics.retry_keys, 1u);
    EXPECT_EQ(metrics.missing_removed, 0u);
    EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, ReplacedLivenessRecordRejectsOldGeneration) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    size_t calls = 0;
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            if (++calls == 1) {
                MasterServiceKvcsIndexTestPeer::ReplaceLiveness(*service,
                                                                client_id);
            }
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              false);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
    EXPECT_EQ(service->GetKvcsProbeMetricsSnapshot().verified_keys, 0u);
    EXPECT_EQ(service->GetKvcsProbeMetricsSnapshot().walk_completed_rounds, 0u);
    // Resume the retained batch through the new record, not a cursor rollback.
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    EXPECT_EQ(calls, 2u);
    EXPECT_EQ(service->GetKvcsIndexSize(), 0u);
    const auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.scanned_keys, 1u);
    EXPECT_EQ(metrics.retry_keys, 1u);
    EXPECT_EQ(metrics.missing_removed, 1u);
    EXPECT_EQ(metrics.successful_rounds, 1u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, RetryExhaustionContinuesWithoutCursorRollback) {
    std::vector<KvcsIndexWrite> writes;
    for (size_t i = 0; i < 5000; ++i)
        writes.push_back({"key-" + std::to_string(i), 1});
    ASSERT_TRUE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {writes.begin(), writes.begin() + 4096}));
    ASSERT_TRUE(service->RegisterKvcsObjects(
        client_id, tenant, backend, {writes.begin() + 4096, writes.end()}));
    std::vector<size_t> sizes;
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            sizes.push_back(objects.size());
            if (sizes.size() <= 3) {
                return std::vector<tl::expected<bool, ErrorCode>>(
                    objects.size(),
                    tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
            }
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              true);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.scanned_keys, 4096u);
    EXPECT_EQ(metrics.retry_keys, 8192u);
    EXPECT_EQ(metrics.unresolved_keys, 4096u);
    EXPECT_EQ(metrics.walk_completed_rounds, 0u);
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(sizes, (std::vector<size_t>{4096, 4096, 4096, 904}));
    EXPECT_EQ(metrics.scanned_keys, 5000u);
    EXPECT_EQ(metrics.verified_keys, 904u);
    EXPECT_EQ(metrics.unresolved_keys, 4096u);
    EXPECT_EQ(metrics.walk_completed_rounds, 1u);
    EXPECT_EQ(metrics.successful_rounds, 0u);
    EXPECT_EQ(service->GetKvcsIndexSize(), 5000u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest,
       ConnectionFailureExhaustionDoesNotCompleteCoverage) {
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    RegisterProbe(getFreeTcpPort());
    MasterServiceKvcsIndexTestPeer::Probe(*service);
    const auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.scanned_keys, 1u);
    EXPECT_EQ(metrics.dispatched_keys, 3u);
    EXPECT_EQ(metrics.retry_keys, 2u);
    EXPECT_EQ(metrics.verified_keys, 0u);
    EXPECT_EQ(metrics.unresolved_keys, 1u);
    EXPECT_EQ(metrics.walk_completed_rounds, 1u);
    EXPECT_EQ(metrics.successful_rounds, 0u);
    EXPECT_FALSE(metrics.last_round_success);
    EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
}

TEST_F(MasterKvcsIndexTest, TimeoutNeverErasesAndStopDuringRpcIsBounded) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    config.kvcs_probe_timeout_ms = 100;
    config.kvcs_probe_max_retries = 0;
    service = std::make_unique<MasterService>(config);
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    std::promise<void> entered, release;
    auto entered_future = entered.get_future();
    auto gate = release.get_future().share();
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            entered.set_value();
            gate.wait_for(std::chrono::seconds(2));
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              false);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    auto pass = std::async(std::launch::async, [&] {
        MasterServiceKvcsIndexTestPeer::Probe(*service);
    });
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(pass.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    release.set_value();
    pass.get();
    const auto metrics = service->GetKvcsProbeMetricsSnapshot();
    EXPECT_EQ(metrics.verified_keys, 0u);
    EXPECT_EQ(metrics.unresolved_keys, 1u);
    EXPECT_EQ(metrics.successful_rounds, 0u);
    EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, StopInterruptsRateWaitAndRetainsCurrentBatch) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    config.kvcs_probe_keys_per_second = 1;
    service = std::make_unique<MasterService>(config);
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"a", 1}, {"b", 1}, {"c", 1}}));
    size_t calls = 0;
    std::promise<void> first;
    auto first_future = first.get_future();
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            if (++calls == 1) first.set_value();
            return std::vector<tl::expected<bool, ErrorCode>>(
                objects.size(), tl::make_unexpected(ErrorCode::RPC_TIMEOUT));
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    RegisterProbe(port);
    auto pass = std::async(std::launch::async, [&] {
        MasterServiceKvcsIndexTestPeer::Probe(*service);
    });
    EXPECT_EQ(first_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    MasterServiceKvcsIndexTestPeer::Stop(*service);
    EXPECT_EQ(pass.wait_for(std::chrono::seconds(1)),
              std::future_status::ready);
    pass.get();
    EXPECT_EQ(calls, 1u);
    EXPECT_EQ(service->GetKvcsIndexSize(), 3u);
    EXPECT_EQ(service->GetKvcsProbeMetricsSnapshot().walk_completed_rounds, 0u);
    server.stop();
}

TEST_F(MasterKvcsIndexTest, WorkerJoinDuringRpcDoesNotVerifyOldResponse) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    config.kvcs_probe_timeout_ms = 100;
    service = std::make_unique<MasterService>(config);
    ASSERT_TRUE(service->RegisterKvcsObjects(client_id, tenant, backend,
                                             {{"warm", 1}}));
    std::promise<void> entered, release;
    auto entered_future = entered.get_future();
    auto gate = release.get_future().share();
    KvcsProbeService probe(
        [&] { return backend; },
        [&](auto objects, auto) {
            entered.set_value();
            gate.wait_for(std::chrono::seconds(2));
            return std::vector<tl::expected<bool, ErrorCode>>(objects.size(),
                                                              false);
        });
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(1, port, "127.0.0.1");
    server.register_handler<&KvcsProbeService::Probe>(&probe);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    ASSERT_TRUE(service->RegisterKvcsProbeClient(
        client_id, tenant, {backend, "127.0.0.1:" + std::to_string(port)}));
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    MasterServiceKvcsIndexTestPeer::Stop(*service);
    auto joined = std::async(std::launch::async, [&] {
        MasterServiceKvcsIndexTestPeer::Join(*service);
    });
    EXPECT_EQ(joined.wait_for(std::chrono::seconds(1)),
              std::future_status::ready);
    release.set_value();
    joined.get();
    EXPECT_EQ(service->GetKvcsIndexSize(), 1u);
    EXPECT_EQ(service->GetKvcsProbeMetricsSnapshot().verified_keys, 0u);
    EXPECT_EQ(service->GetKvcsProbeMetricsSnapshot().walk_completed_rounds, 0u);
    server.stop();
}

TEST(MasterKvcsIndexRestartTest, EmptyRestartCanWarmAndRejectPriorEpoch) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = false;
    const UUID id = generate_uuid();
    const auto tenant = TenantId::Default();
    const std::string backend = "restart-kvcs";
    KvcsIndexToken previous;
    {
        MasterService service(config);
        auto epoch =
            service.RegisterKvcsKeyPrefixes(id, tenant, backend, {"restart@"});
        ASSERT_TRUE(epoch);
        auto write = service.RegisterKvcsObjects(id, tenant, backend,
                                                 {{"restart@warm", 1}});
        ASSERT_TRUE(write);
        EXPECT_EQ(*epoch, write->front().token.master_epoch);
        previous = write->front().token;
        auto ping = service.Ping(id);
        ASSERT_TRUE(ping);
        ASSERT_TRUE(ping->kvcs_index_epoch.has_value());
        EXPECT_EQ(*ping->kvcs_index_epoch, previous.master_epoch);
        EXPECT_FALSE(MasterServiceKvcsIndexTestPeer::WorkerStarted(service));
    }
    MasterService restarted(config);
    EXPECT_FALSE(
        restarted.GetReplicaListWithKvcsIndex("restart@warm", tenant, backend));
    auto epoch =
        restarted.RegisterKvcsKeyPrefixes(id, tenant, backend, {"restart@"});
    ASSERT_TRUE(epoch);
    EXPECT_NE(*epoch, previous.master_epoch);
    auto write = restarted.RegisterKvcsObjects(id, tenant, backend,
                                               {{"restart@warm", 2}});
    ASSERT_TRUE(write);
    EXPECT_NE(write->front().token.master_epoch, previous.master_epoch);
    auto ping = restarted.Ping(id);
    ASSERT_TRUE(ping);
    ASSERT_TRUE(ping->kvcs_index_epoch.has_value());
    EXPECT_EQ(*ping->kvcs_index_epoch, write->front().token.master_epoch);
    auto removed = restarted.UnregisterKvcsObjects(
        id, tenant, backend, previous.master_epoch,
        {{"restart@warm", write->front().token.registration_seq}});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 0u);
    EXPECT_TRUE(
        restarted.GetReplicaListWithKvcsIndex("restart@warm", tenant, backend));
}

TEST(MasterKvcsRpcTest, AllEightHandlersAreCallableWithoutOrdinaryMounts) {
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.enable_metric_reporting = false;
    config.enable_offload = false;
    WrappedMasterService service(config);
    const auto port = getFreeTcpPort();
    coro_rpc::coro_rpc_server server(2, port, "127.0.0.1");
    RegisterRpcService(server, service);
    auto started = server.async_start();
    ASSERT_FALSE(started.hasResult());
    coro_rpc::coro_rpc_client::config rpc_config;
    rpc_config.connect_timeout_duration = std::chrono::seconds(5);
    rpc_config.request_timeout_duration = std::chrono::seconds(5);
    coro_rpc::coro_rpc_client client(coro_io::get_global_executor(),
                                     rpc_config);
    ASSERT_FALSE(async_simple::coro::syncAwait(
        client.connect("127.0.0.1", std::to_string(port))));
    const UUID id = generate_uuid();
    const std::string tenant = "default", backend = "rpc-kvcs";
    auto prefixes = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::RegisterKvcsKeyPrefixes>(
            id, tenant, backend, std::vector<std::string>{"rpc-prefix@"}));
    ASSERT_TRUE(prefixes);
    ASSERT_TRUE(*prefixes);
    auto invalid_prefixes = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::RegisterKvcsKeyPrefixes>(
            id, std::string("_reserved"), backend,
            std::vector<std::string>{"rpc-prefix@"}));
    ASSERT_TRUE(invalid_prefixes);
    ASSERT_FALSE(*invalid_prefixes);
    EXPECT_EQ(invalid_prefixes->error(), ErrorCode::INVALID_PARAMS);
    auto epoch = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::RegisterKvcsProbeClient>(
            id, tenant, KvcsProbeRegistration{backend, "127.0.0.1:1"}));
    ASSERT_TRUE(epoch);
    ASSERT_TRUE(*epoch);
    EXPECT_EQ(prefixes->value(), epoch->value());
    auto writes = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::RegisterKvcsObjects>(
            id, tenant, backend,
            std::vector<KvcsIndexWrite>{{"rpc-prefix@a", 12},
                                        {"rpc-prefix@b", 34},
                                        {"rpc-prefix@c", 56}}));
    ASSERT_TRUE(writes);
    ASSERT_TRUE(*writes);
    ASSERT_EQ(writes->value().size(), 3u);
    auto get = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::GetReplicaListWithKvcsIndex>(
            std::string("rpc-prefix@a"), tenant, backend));
    ASSERT_TRUE(get);
    ASSERT_TRUE(*get);
    ASSERT_TRUE(get->value().kvcs_index.has_value());
    EXPECT_EQ(get->value().kvcs_index->token.master_epoch, epoch->value());
    auto batch = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::BatchGetReplicaListWithKvcsIndex>(
            std::vector<std::string>{"rpc-prefix@a", "absent"}, tenant,
            backend));
    ASSERT_TRUE(batch);
    ASSERT_EQ(batch->size(), 2u);
    EXPECT_TRUE((*batch)[0]);
    EXPECT_FALSE((*batch)[1]);
    auto unregister = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::UnregisterKvcsObjects>(
            id, tenant, backend, epoch->value(),
            std::vector<KvcsIndexRemoval>{
                {"rpc-prefix@a", writes->value()[0].token.registration_seq}}));
    ASSERT_TRUE(unregister);
    ASSERT_TRUE(*unregister);
    EXPECT_EQ(unregister->value(), 1u);
    auto remove = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::RemoveKvcsObjects>(
            id, tenant, backend, std::vector<std::string>{"rpc-prefix@b"}));
    ASSERT_TRUE(remove);
    ASSERT_TRUE(*remove);
    EXPECT_EQ(remove->value(), 1u);
    auto clear = async_simple::coro::syncAwait(
        client.call<&WrappedMasterService::ClearKvcsObjects>(id, tenant,
                                                             backend));
    ASSERT_TRUE(clear);
    ASSERT_TRUE(*clear);
    EXPECT_EQ(clear->value(), 1u);
    {
        MasterClient master_client(id, nullptr, tenant);
        ASSERT_EQ(master_client.Connect("127.0.0.1:" + std::to_string(port)),
                  ErrorCode::OK);
        auto registered =
            master_client.RegisterKvcsKeyPrefixes(backend, {"rpc-prefix@"});
        ASSERT_TRUE(registered);
        EXPECT_EQ(*registered, prefixes->value());
        MasterClient no_identity(UUID{}, nullptr, tenant);
        ASSERT_EQ(no_identity.Connect("127.0.0.1:" + std::to_string(port)),
                  ErrorCode::OK);
        const auto rejected =
            no_identity.RegisterKvcsKeyPrefixes(backend, {"rpc-prefix@"});
        ASSERT_FALSE(rejected);
        EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    }
    server.stop();
}

}  // namespace
}  // namespace mooncake::test
