// Unit tests for the master-side SSD prefetch entry point
// MasterService::RegisterPrefetchTask and the from_prefetch lease grant in
// NotifyPromotionSuccess. Exercises MasterService directly, no RPC layer.
//
// RegisterPrefetchTask records a promotion task without the promotion-on-hit
// admission gates (frequency sketch, DRAM watermark) and without pushing to
// the holder's heartbeat mailbox; the prefetch caller drives the execution
// chain itself.

#include "master_service.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include "types.h"

namespace mooncake::test {

class PrefetchTaskMasterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("PrefetchTaskMasterTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;
    static constexpr size_t kDefaultSegmentSize = 1024 * 1024 * 16;

    Segment MakeSegment(std::string name, size_t base, size_t size) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        return segment;
    }

    // Mount a DRAM segment plus the LOCAL_DISK segment that
    // NotifyOffloadSuccess requires for replica registration.
    UUID PrepareHolderClient(MasterService& service,
                             const std::string& segment_name) const {
        Segment segment =
            MakeSegment(segment_name, kDefaultSegmentBase, kDefaultSegmentSize);
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        auto mount_ld = service.MountLocalDiskSegment(client_id, true);
        EXPECT_TRUE(mount_ld.has_value());
        return client_id;
    }

    // Inject a synthetic LOCAL_DISK-only key, the same way
    // promotion_on_hit_test does, without running the offload pipeline.
    bool InjectLocalDiskOnlyKey(MasterService& service, const UUID& client_id,
                                const std::string& key, int64_t size,
                                const std::string& transport_endpoint) {
        std::vector<OffloadTaskItem> tasks{
            OffloadTaskItem{.tenant_id = std::string(TenantId::kDefaultValue),
                            .key = key,
                            .size = size}};
        StorageObjectMetadata sm;
        sm.bucket_id = 0;
        sm.offset = 0;
        sm.key_size = static_cast<int64_t>(key.size());
        sm.data_size = size;
        sm.transport_endpoint = transport_endpoint;
        std::vector<StorageObjectMetadata> metas{sm};
        auto res = service.NotifyOffloadSuccess(client_id, tasks, metas);
        return res.has_value();
    }

    void PutObject(MasterService& service, const UUID& client_id,
                   const std::string& key, size_t size = 1024) {
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start =
            service.PutStart(client_id, key, TenantId::Default(), size, config);
        ASSERT_TRUE(put_start.has_value()) << "PutStart failed for key=" << key;
        auto put_end = service.PutEnd(client_id, key, TenantId::Default(),
                                      ReplicaType::MEMORY);
        ASSERT_TRUE(put_end.has_value()) << "PutEnd failed for key=" << key;
    }

    // Friend funnels (PrefetchTaskMasterTest is friended on MasterService).
    // In-flight tasks live on the object's runtime state.
    static bool HasPromotionTaskForTesting(MasterService* service,
                                           const TenantId& tenant_id,
                                           const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        return accessor.Exists() && accessor.GetState().promotion_task();
    }

    static bool IsLeaseAliveForTesting(MasterService* service,
                                       const TenantId& tenant_id,
                                       const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        if (!accessor.Exists()) {
            return false;
        }
        return !accessor.Get().IsLeaseExpired();
    }

    // The candidate's execution-failure count if a candidate exists.
    static std::optional<uint32_t> CandidateFailuresForTesting(
        MasterService* service, const TenantId& tenant_id,
        const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        if (!accessor.Exists() || !accessor.GetState().promotion_candidate()) {
            return std::nullopt;
        }
        return accessor.GetState().promotion_candidate()->execution_failures;
    }

    // The in-flight task's execution-failure count if a task exists.
    static std::optional<uint32_t> TaskFailuresForTesting(
        MasterService* service, const TenantId& tenant_id,
        const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        if (!accessor.Exists() || !accessor.GetState().promotion_task()) {
            return std::nullopt;
        }
        return accessor.GetState().promotion_task()->execution_failures;
    }

    // Seed an on-hit candidate carrying a prior execution-failure history,
    // the way the retry pipeline leaves it after a failed chain.
    static void SeedCandidateForTesting(MasterService* service,
                                        const TenantId& tenant_id,
                                        const std::string& key,
                                        uint32_t failures) {
        MasterService::MetadataAccessorRW accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        if (!accessor.Exists()) {
            return;
        }
        service->promotion_candidates_.RecordLocked(
            tenant_id, key, accessor.GetState(), /*sketch_score=*/0,
            PromotionCandidateReason::kExecutionFailed, ErrorCode::OK,
            failures);
    }
};

// Mirror the previous wire layout, including the first compatible field.
struct LegacyReplicaListResponse {
    std::vector<Replica::Descriptor> replicas;
    uint64_t lease_ttl_ms = 0;
    std::optional<uint64_t> object_checksum;
    struct_pack::compatible<std::string, 1> resolved_tenant_id;
};
YLT_REFL(LegacyReplicaListResponse, replicas, lease_ttl_ms, object_checksum,
         resolved_tenant_id);

TEST(PrefetchStatusTest, BatchResponseIsWireCompatible) {
    using Legacy = std::vector<tl::expected<LegacyReplicaListResponse, ErrorCode>>;
    using Current = std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>;
    Legacy old(3);
    old[0]->resolved_tenant_id = std::string("tenant");
    old[1] = tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
    old[2]->lease_ttl_ms = 42;
    auto decoded = struct_pack::deserialize<Current>(struct_pack::serialize(old));
    ASSERT_TRUE(decoded);
    ASSERT_EQ(decoded->size(), 3u);
    ASSERT_TRUE((*decoded)[0]);
    ASSERT_TRUE((*decoded)[2]);
    EXPECT_FALSE((*decoded)[0]->promotion_in_progress.has_value());
    (*decoded)[0]->promotion_in_progress = true;
    (*decoded)[2]->promotion_in_progress = false;
    auto bytes = struct_pack::serialize(*decoded);
    auto legacy = struct_pack::deserialize<Legacy>(bytes);
    ASSERT_TRUE(legacy);
    ASSERT_EQ(legacy->size(), 3u);
    ASSERT_TRUE((*legacy)[0]);
    EXPECT_EQ((*legacy)[0]->resolved_tenant_id.value_or(""), "tenant");
    ASSERT_FALSE((*legacy)[1]);
    EXPECT_EQ((*legacy)[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE((*legacy)[2]);
    EXPECT_EQ((*legacy)[2]->lease_ttl_ms, 42u);
    auto current = struct_pack::deserialize<Current>(bytes);
    ASSERT_TRUE(current);
    ASSERT_EQ(current->size(), 3u);
    ASSERT_TRUE((*current)[0]);
    ASSERT_TRUE((*current)[2]);
    EXPECT_TRUE((*current)[0]->promotion_in_progress.value_or(false));
    EXPECT_FALSE((*current)[2]->promotion_in_progress.value_or(true));
}

TEST_F(PrefetchTaskMasterTest, RegisterSuccessThenDuplicateSkips) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_1");
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk1", 1024,
                                       "prefetch_seg_1"));

    auto check_status = [&](bool expected) {
        auto result = service->BatchGetReplicaListForAdmin(
            {"pk1", "missing"}, TenantId::Default());
        ASSERT_EQ(result.size(), 2u);
        ASSERT_TRUE(result[0]);
        EXPECT_EQ(result[0]->promotion_in_progress.value_or(!expected), expected);
        ASSERT_FALSE(result[1]);
        EXPECT_EQ(result[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    };
    check_status(false);

    auto res =
        service->RegisterPrefetchTask(holder, "pk1", TenantId::Default());
    ASSERT_TRUE(res.has_value());
    EXPECT_TRUE(
        HasPromotionTaskForTesting(service.get(), TenantId::Default(), "pk1"));

    check_status(true);

    // Duplicate registration is a normal best-effort outcome, reported
    // distinctly so the caller skips silently.
    auto dup =
        service->RegisterPrefetchTask(holder, "pk1", TenantId::Default());
    ASSERT_FALSE(dup.has_value());
    EXPECT_EQ(dup.error(), ErrorCode::PROMOTION_ALREADY_EXISTS);

    // Cleanup: holder aborts the task.
    auto release =
        service->NotifyPromotionFailure(holder, "pk1", TenantId::Default());
    ASSERT_TRUE(release.has_value());
    EXPECT_FALSE(
        HasPromotionTaskForTesting(service.get(), TenantId::Default(), "pk1"));

    check_status(false);
    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, MissingKeyNotFound) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_2");
    auto res = service->RegisterPrefetchTask(holder, "no_such_key",
                                             TenantId::Default());
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::OBJECT_NOT_FOUND);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, NonHolderRejected) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_3");
    UUID other = PrepareHolderClient(*service, "prefetch_seg_3b");
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk3", 1024,
                                       "prefetch_seg_3"));

    auto res = service->RegisterPrefetchTask(other, "pk3", TenantId::Default());
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(
        HasPromotionTaskForTesting(service.get(), TenantId::Default(), "pk3"));

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, MemoryReplicaPresentSkips) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_4");
    PutObject(*service, holder, "pk4", 1024);

    auto res =
        service->RegisterPrefetchTask(holder, "pk4", TenantId::Default());
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::PROMOTION_ALREADY_EXISTS);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, NotifyPromotionSuccessGrantsLeaseForPrefetch) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;  // ms
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_5");
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk5", 1024,
                                       "prefetch_seg_5"));

    // The prefetch execution chain, master side only (no data movement):
    // register -> alloc start -> commit.
    ASSERT_TRUE(
        service->RegisterPrefetchTask(holder, "pk5", TenantId::Default())
            .has_value());
    const std::vector<std::string> preferred_segments;
    auto alloc = service->PromotionAllocStart(
        holder, "pk5", TenantId::Default(), 1024, preferred_segments);
    ASSERT_TRUE(alloc.has_value());
    auto commit =
        service->NotifyPromotionSuccess(holder, "pk5", TenantId::Default());
    ASSERT_TRUE(commit.has_value());

    // A prefetch-committed replica carries a fresh read lease so the DRAM
    // copy survives until the follow-up get().
    EXPECT_TRUE(
        IsLeaseAliveForTesting(service.get(), TenantId::Default(), "pk5"));

    // The memory replica is now visible to readers.
    auto list = service->GetReplicaListForAdmin("pk5", TenantId::Default());
    ASSERT_TRUE(list.has_value());
    bool has_memory = false;
    for (const auto& replica : list->replicas) {
        if (replica.is_memory_replica() &&
            replica.status == ReplicaStatus::COMPLETE) {
            has_memory = true;
        }
    }
    EXPECT_TRUE(has_memory);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, PrefetchPinDefersEntireLocalDiskBucket) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    MasterService service(config);
    const auto holder = PrepareHolderClient(service, "prefetch_bucket");
    const auto tenant = TenantId::Default();
    const std::vector<std::string> keys{"cold", "source"};
    for (const auto& key : keys) {
        ASSERT_TRUE(InjectLocalDiskOnlyKey(service, holder, key, 1024,
                                           "prefetch_bucket"));
    }

    ASSERT_TRUE(service.RegisterPrefetchTask(holder, "source", tenant));
    ASSERT_FALSE(IsLeaseAliveForTesting(&service, tenant, "source"));
    const auto expect_deferred = [&] {
        auto result = service.BatchEvictLocalDiskBuckets(holder, keys, {2});
        ASSERT_EQ(result.size(), 1u);
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    };
    expect_deferred();
    // The PROCESSING allocation cannot replace the pinned SSD source.
    ASSERT_TRUE(
        service.PromotionAllocStart(holder, "source", tenant, 1024, {}));
    expect_deferred();

    ASSERT_TRUE(service.NotifyPromotionFailure(holder, "source", tenant));
    for (const auto& key : keys) {
        EXPECT_TRUE(service.ProbeKey(key, tenant).value_or(false)) << key;
    }
    ASSERT_TRUE(service.BatchEvictLocalDiskBuckets(holder, keys, {2})[0]);
    for (const auto& key : keys) {
        EXPECT_FALSE(service.ProbeKey(key, tenant).value_or(true)) << key;
    }
}

TEST_F(PrefetchTaskMasterTest, PrefetchFailureDoesNotRecordCandidate) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_leak");
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pkl", 1024,
                                       "prefetch_seg_leak"));
    ASSERT_TRUE(
        service->RegisterPrefetchTask(holder, "pkl", TenantId::Default())
            .has_value());
    ASSERT_TRUE(
        service->NotifyPromotionFailure(holder, "pkl", TenantId::Default())
            .has_value());

    // A from_prefetch failure must not re-record an on-hit candidate: with
    // promotion_on_hit off the retry sweeper never consumes it, so the
    // entry would leak and pin the tenant state permanently.
    EXPECT_FALSE(
        CandidateFailuresForTesting(service.get(), TenantId::Default(), "pkl")
            .has_value());

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, RegisterPropagatesCandidateFailureCount) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_prop");
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pkp", 1024,
                                       "prefetch_seg_prop"));
    // A previous chain (e.g. on-hit retries) already failed twice on this
    // key; the candidate carries that history.
    SeedCandidateForTesting(service.get(), TenantId::Default(), "pkp", 2);

    ASSERT_TRUE(
        service->RegisterPrefetchTask(holder, "pkp", TenantId::Default())
            .has_value());
    // The candidate is consumed and its failure count moves onto the task —
    // hardcoding zero here would re-arm a persistently failing key on every
    // probe, defeating kMaxPromotionExecutionFailures.
    EXPECT_EQ(TaskFailuresForTesting(service.get(), TenantId::Default(), "pkp"),
              std::optional<uint32_t>(2));
    EXPECT_FALSE(
        CandidateFailuresForTesting(service.get(), TenantId::Default(), "pkp")
            .has_value());

    // A prefetch failure then ends the chain instead of re-recording.
    ASSERT_TRUE(
        service->NotifyPromotionFailure(holder, "pkp", TenantId::Default())
            .has_value());
    EXPECT_FALSE(
        CandidateFailuresForTesting(service.get(), TenantId::Default(), "pkp")
            .has_value());

    service->RemoveAll();
}

namespace {

std::unique_ptr<MasterService> MakeOffloadService(double hwm, double evict) {
    MasterServiceConfig cfg;
    cfg.offload_config.enable_offload = true;
    cfg.default_kv_lease_ttl = 500;
    cfg.eviction_high_watermark_ratio = hwm;
    cfg.eviction_ratio = evict;
    cfg.memory_allocator = BufferAllocatorType::OFFSET;
    return std::make_unique<MasterService>(cfg);
}

bool HasCompleteMemory(MasterService& service, const std::string& key) {
    auto list = service.GetReplicaListForAdmin(key, TenantId::Default());
    if (!list) return false;
    for (const auto& r : list->replicas) {
        if (r.is_memory_replica() && r.status == ReplicaStatus::COMPLETE) {
            return true;
        }
    }
    return false;
}

tl::expected<void, ErrorCode> TryPromoteKey(MasterService& service,
                                            const UUID& holder,
                                            const std::string& key,
                                            size_t size) {
    auto alloc =
        service.PromotionAllocStart(holder, key, TenantId::Default(), size, {});
    if (!alloc) {
        EXPECT_TRUE(
            service.NotifyPromotionFailure(holder, key, TenantId::Default())
                .has_value());
        return tl::make_unexpected(alloc.error());
    }
    EXPECT_TRUE(service.NotifyPromotionSuccess(holder, key, TenantId::Default())
                    .has_value());
    return {};
}

}  // namespace

TEST_F(PrefetchTaskMasterTest,
       PromotionAllocFailureRequestsBelowWatermarkEviction) {
    constexpr size_t kWarm = kDefaultSegmentSize / 4;
    constexpr size_t kCold = kDefaultSegmentSize / 2;
    auto service = MakeOffloadService(/*hwm=*/0.90, /*evict=*/0.50);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    UUID holder = PrepareHolderClient(*service, "seg_af");

    for (int i = 0; i < 3; ++i) {
        const std::string k = "warm_" + std::to_string(i);
        PutObject(*service, holder, k, kWarm);
        ASSERT_TRUE(
            InjectLocalDiskOnlyKey(*service, holder, k, kWarm, "seg_af"));
        ASSERT_FALSE(
            IsLeaseAliveForTesting(service.get(), TenantId::Default(), k));
    }
    ASSERT_TRUE(
        InjectLocalDiskOnlyKey(*service, holder, "big_cold", kCold, "seg_af"));
    ASSERT_TRUE(
        service->RegisterPrefetchTask(holder, "big_cold", TenantId::Default())
            .has_value());
    auto first = TryPromoteKey(*service, holder, "big_cold", kCold);
    ASSERT_FALSE(first.has_value());
    EXPECT_EQ(first.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    bool promoted = false;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(
            service
                ->RegisterPrefetchTask(holder, "big_cold", TenantId::Default())
                .has_value());
        if (TryPromoteKey(*service, holder, "big_cold", kCold).has_value()) {
            promoted = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_TRUE(promoted);
    EXPECT_TRUE(
        IsLeaseAliveForTesting(service.get(), TenantId::Default(), "big_cold"));
    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest,
       PromotionCrossingHighWatermarkWakesEvictionAndKeepsLeasedKey) {
    constexpr size_t kUnit = kDefaultSegmentSize / 32;
    auto service = MakeOffloadService(/*hwm=*/0.75, /*evict=*/0.15);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    UUID holder = PrepareHolderClient(*service, "seg_hwm");

    std::vector<std::string> warm_keys, promoted_keys;
    size_t seq = 0;
    std::chrono::nanoseconds wakeup_ns{0};

    auto run_wave = [&](const std::string& prefix, bool timed) {
        while (promoted_keys.size() + warm_keys.size() < 24) {
            const std::string k = prefix + "_w_" + std::to_string(seq++);
            PutObject(*service, holder, k, kUnit);
            ASSERT_TRUE(
                InjectLocalDiskOnlyKey(*service, holder, k, kUnit, "seg_hwm"));
            ASSERT_FALSE(
                IsLeaseAliveForTesting(service.get(), TenantId::Default(), k));
            warm_keys.push_back(k);
        }
        const std::string pk = prefix + "_p";
        ASSERT_TRUE(
            InjectLocalDiskOnlyKey(*service, holder, pk, kUnit, "seg_hwm"));
        ASSERT_TRUE(
            service->RegisterPrefetchTask(holder, pk, TenantId::Default())
                .has_value());

        const auto t0 = std::chrono::steady_clock::now();
        ASSERT_TRUE(TryPromoteKey(*service, holder, pk, kUnit).has_value());
        promoted_keys.push_back(pk);

        bool settled = false;
        while (std::chrono::steady_clock::now() - t0 <
               std::chrono::milliseconds(500)) {
            std::erase_if(warm_keys, [&](const std::string& k) {
                return !HasCompleteMemory(*service, k);
            });
            if (promoted_keys.size() + warm_keys.size() <= 20) {
                settled = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        if (timed) wakeup_ns += std::chrono::steady_clock::now() - t0;
        ASSERT_TRUE(settled) << prefix;
    };

    run_wave("init", false);
    for (int w = 0; w < 8; ++w) run_wave("w" + std::to_string(w), true);
    EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(wakeup_ns)
                  .count(),
              50);
    for (const std::string& pk : promoted_keys) {
        EXPECT_TRUE(HasCompleteMemory(*service, pk)) << pk;
        EXPECT_TRUE(
            IsLeaseAliveForTesting(service.get(), TenantId::Default(), pk))
            << pk;
    }
    service->RemoveAll();
}
}  // namespace mooncake::test
