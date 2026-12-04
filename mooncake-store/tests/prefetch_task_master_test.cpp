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

#include <memory>
#include <optional>
#include <string>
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
    static void BatchEvictForTesting(MasterService* service, double target,
                                     double lower) {
        service->BatchEvict(target, lower);
    }

    // In-flight tasks live on the object's runtime state.
    static bool HasPromotionTaskForTesting(MasterService* service,
                                           const TenantId& tenant_id,
                                           const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        return accessor.Exists() &&
               accessor.GetState().promotion_task.has_value();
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
        if (!accessor.Exists() ||
            !accessor.GetState().promotion_candidate.has_value()) {
            return std::nullopt;
        }
        return accessor.GetState().promotion_candidate->execution_failures;
    }

    // The in-flight task's execution-failure count if a task exists.
    static std::optional<uint32_t> TaskFailuresForTesting(
        MasterService* service, const TenantId& tenant_id,
        const std::string& key) {
        MasterService::MetadataAccessorRO accessor(
            service, MasterService::ObjectIdentity{.tenant_id = tenant_id,
                                                   .user_key = key});
        if (!accessor.Exists() ||
            !accessor.GetState().promotion_task.has_value()) {
            return std::nullopt;
        }
        return accessor.GetState().promotion_task->execution_failures;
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

TEST_F(PrefetchTaskMasterTest, RegisterSuccessThenDuplicateSkips) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_seg_1");
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk1", 1024,
                                       "prefetch_seg_1"));

    auto res =
        service->RegisterPrefetchTask(holder, "pk1", TenantId::Default());
    ASSERT_TRUE(res.has_value());
    EXPECT_TRUE(
        HasPromotionTaskForTesting(service.get(), TenantId::Default(), "pk1"));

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

TEST_F(PrefetchTaskMasterTest,
       PrefetchUsefulnessCountsServedByGetOnceAndIgnoresAdminExist) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;
    config.prefetch_usefulness_window_ms = 60000;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_useful_seg_1");
    constexpr int64_t kSize = 4096;
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_useful_1", kSize,
                                       "prefetch_useful_seg_1"));

    auto& mm = MasterMetricManager::instance();
    const int64_t promoted_before = mm.get_prefetch_promoted();
    const int64_t promoted_bytes_before = mm.get_prefetch_promoted_bytes();
    const int64_t served_before = mm.get_prefetch_served_by_get();
    const int64_t served_bytes_before = mm.get_prefetch_served_by_get_bytes();

    ASSERT_TRUE(
        service
            ->RegisterPrefetchTask(holder, "pk_useful_1", TenantId::Default())
            .has_value());
    ASSERT_TRUE(service
                    ->PromotionAllocStart(holder, "pk_useful_1",
                                          TenantId::Default(), kSize, {})
                    .has_value());
    ASSERT_TRUE(
        service
            ->NotifyPromotionSuccess(holder, "pk_useful_1", TenantId::Default())
            .has_value());

    EXPECT_EQ(mm.get_prefetch_promoted() - promoted_before, 1);
    EXPECT_EQ(mm.get_prefetch_promoted_bytes() - promoted_bytes_before, kSize);

    // ExistKey and Admin read must NOT falsely credit served_by_get.
    auto exist = service->ExistKey("pk_useful_1", TenantId::Default());
    ASSERT_TRUE(exist.has_value() && *exist);
    auto admin =
        service->GetReplicaListForAdmin("pk_useful_1", TenantId::Default());
    ASSERT_TRUE(admin.has_value());
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 0);

    // First real GetReplicaList consumes attribution exactly once.
    auto get1 = service->GetReplicaList("pk_useful_1", TenantId::Default());
    ASSERT_TRUE(get1.has_value());
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 1);
    EXPECT_EQ(mm.get_prefetch_served_by_get_bytes() - served_bytes_before,
              kSize);

    // Subsequent Get does NOT double-count.
    auto get2 = service->GetReplicaList("pk_useful_1", TenantId::Default());
    ASSERT_TRUE(get2.has_value());
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 1);
    EXPECT_EQ(mm.get_prefetch_served_by_get_bytes() - served_bytes_before,
              kSize);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, PrefetchUsefulnessCountsEvictedBeforeUse) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 50;
    config.prefetch_usefulness_window_ms = 60000;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_useful_seg_2");
    constexpr int64_t kSize = 8192;
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_unused_evict",
                                       kSize, "prefetch_useful_seg_2"));

    auto& mm = MasterMetricManager::instance();
    const int64_t served_before = mm.get_prefetch_served_by_get();
    const int64_t evicted_before = mm.get_prefetch_evicted_before_use();
    const int64_t evicted_bytes_before =
        mm.get_prefetch_evicted_before_use_bytes();

    ASSERT_TRUE(service
                    ->RegisterPrefetchTask(holder, "pk_unused_evict",
                                           TenantId::Default())
                    .has_value());
    ASSERT_TRUE(service
                    ->PromotionAllocStart(holder, "pk_unused_evict",
                                          TenantId::Default(), kSize, {})
                    .has_value());
    ASSERT_TRUE(service
                    ->NotifyPromotionSuccess(holder, "pk_unused_evict",
                                             TenantId::Default())
                    .has_value());

    // Let the prefetch read lease expire, then force eviction with no prior
    // Get.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    BatchEvictForTesting(service.get(), 1.0, 1.0);

    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 0);
    EXPECT_EQ(mm.get_prefetch_evicted_before_use() - evicted_before, 1);
    EXPECT_EQ(mm.get_prefetch_evicted_before_use_bytes() - evicted_bytes_before,
              kSize);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest,
       PrefetchUsefulnessBoundedWindowExpiresUnconsumed) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;
    config.prefetch_usefulness_window_ms = 40;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_useful_seg_3");
    constexpr int64_t kSize = 2048;
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_window_expire",
                                       kSize, "prefetch_useful_seg_3"));

    auto& mm = MasterMetricManager::instance();
    const int64_t served_before = mm.get_prefetch_served_by_get();
    const int64_t expired_before = mm.get_prefetch_expired_unconsumed();
    const int64_t expired_bytes_before =
        mm.get_prefetch_expired_unconsumed_bytes();

    ASSERT_TRUE(service
                    ->RegisterPrefetchTask(holder, "pk_window_expire",
                                           TenantId::Default())
                    .has_value());
    ASSERT_TRUE(service
                    ->PromotionAllocStart(holder, "pk_window_expire",
                                          TenantId::Default(), kSize, {})
                    .has_value());
    ASSERT_TRUE(service
                    ->NotifyPromotionSuccess(holder, "pk_window_expire",
                                             TenantId::Default())
                    .has_value());

    // Background expiry must count the unused prefetch once the window elapses
    // even without any subsequent GetReplicaList or eviction.
    const auto wait_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < wait_deadline &&
           mm.get_prefetch_expired_unconsumed() - expired_before < 1) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 0);
    EXPECT_EQ(mm.get_prefetch_expired_unconsumed() - expired_before, 1);
    EXPECT_EQ(mm.get_prefetch_expired_unconsumed_bytes() - expired_bytes_before,
              kSize);

    // A later GetReplicaList must neither mark served_by_get nor double-count
    // expired_unconsumed.
    auto get_res =
        service->GetReplicaList("pk_window_expire", TenantId::Default());
    ASSERT_TRUE(get_res.has_value());
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 0);
    EXPECT_EQ(mm.get_prefetch_expired_unconsumed() - expired_before, 1);
    EXPECT_EQ(mm.get_prefetch_expired_unconsumed_bytes() - expired_bytes_before,
              kSize);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest,
       PrefetchUsefulnessReadOnlyAdminLookupDoesNotConsumeAttribution) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;
    config.prefetch_usefulness_window_ms = 60000;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_useful_seg_ro");
    constexpr int64_t kSize = 3072;
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_ro_probe", kSize,
                                       "prefetch_useful_seg_ro"));

    auto& mm = MasterMetricManager::instance();
    const int64_t served_before = mm.get_prefetch_served_by_get();
    const int64_t served_bytes_before = mm.get_prefetch_served_by_get_bytes();

    ASSERT_TRUE(
        service
            ->RegisterPrefetchTask(holder, "pk_ro_probe", TenantId::Default())
            .has_value());
    ASSERT_TRUE(service
                    ->PromotionAllocStart(holder, "pk_ro_probe",
                                          TenantId::Default(), kSize, {})
                    .has_value());
    ASSERT_TRUE(
        service
            ->NotifyPromotionSuccess(holder, "pk_ro_probe", TenantId::Default())
            .has_value());

    // Read-only admin lookups (used by write-side disk healing and prefetch
    // metadata routing) must leave prefetch attribution unconsumed.
    ASSERT_TRUE(
        service->GetReplicaListForAdmin("pk_ro_probe", TenantId::Default())
            .has_value());
    auto batch_ro = service->BatchGetReplicaListForAdmin({"pk_ro_probe"},
                                                         TenantId::Default());
    ASSERT_EQ(batch_ro.size(), 1u);
    ASSERT_TRUE(batch_ro[0].has_value());
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 0);

    // Only a real GetReplicaList consumes the attribution.
    ASSERT_TRUE(service->GetReplicaList("pk_ro_probe", TenantId::Default())
                    .has_value());
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 1);
    EXPECT_EQ(mm.get_prefetch_served_by_get_bytes() - served_bytes_before,
              kSize);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest, PrefetchUsefulnessDisabledWhenWindowZero) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 2000;
    config.prefetch_usefulness_window_ms = 0;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_useful_seg_zero");
    constexpr int64_t kSize = 1024;
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_win_zero", kSize,
                                       "prefetch_useful_seg_zero"));

    auto& mm = MasterMetricManager::instance();
    const int64_t promoted_before = mm.get_prefetch_promoted();
    const int64_t served_before = mm.get_prefetch_served_by_get();
    const int64_t expired_before = mm.get_prefetch_expired_unconsumed();

    ASSERT_TRUE(
        service
            ->RegisterPrefetchTask(holder, "pk_win_zero", TenantId::Default())
            .has_value());
    ASSERT_TRUE(service
                    ->PromotionAllocStart(holder, "pk_win_zero",
                                          TenantId::Default(), kSize, {})
                    .has_value());
    ASSERT_TRUE(
        service
            ->NotifyPromotionSuccess(holder, "pk_win_zero", TenantId::Default())
            .has_value());

    ASSERT_TRUE(service->GetReplicaList("pk_win_zero", TenantId::Default())
                    .has_value());
    EXPECT_EQ(mm.get_prefetch_promoted() - promoted_before, 1);
    EXPECT_EQ(mm.get_prefetch_served_by_get() - served_before, 0);
    EXPECT_EQ(mm.get_prefetch_expired_unconsumed() - expired_before, 0);

    service->RemoveAll();
}

TEST_F(PrefetchTaskMasterTest,
       PrefetchDroppedUnderPressureCountsQueueFullAndNoDram) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.promotion_queue_limit = 1;
    config.default_kv_lease_ttl = 2000;
    auto service = std::make_unique<MasterService>(config);

    UUID holder = PrepareHolderClient(*service, "prefetch_useful_seg_4");
    constexpr int64_t kSize = 1024;
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_cap_1", kSize,
                                       "prefetch_useful_seg_4"));
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_cap_2", kSize * 2,
                                       "prefetch_useful_seg_4"));

    auto& mm = MasterMetricManager::instance();
    const int64_t dropped_before = mm.get_prefetch_dropped_under_pressure();
    const int64_t dropped_bytes_before =
        mm.get_prefetch_dropped_under_pressure_bytes();

    ASSERT_TRUE(
        service->RegisterPrefetchTask(holder, "pk_cap_1", TenantId::Default())
            .has_value());
    auto cap_res =
        service->RegisterPrefetchTask(holder, "pk_cap_2", TenantId::Default());
    ASSERT_FALSE(cap_res.has_value());
    EXPECT_EQ(cap_res.error(), ErrorCode::KEYS_ULTRA_LIMIT);
    EXPECT_EQ(mm.get_prefetch_dropped_under_pressure() - dropped_before, 1);
    EXPECT_EQ(
        mm.get_prefetch_dropped_under_pressure_bytes() - dropped_bytes_before,
        kSize * 2);

    // Release first task, then verify oversized DRAM alloc failure counts too.
    ASSERT_TRUE(
        service->NotifyPromotionFailure(holder, "pk_cap_1", TenantId::Default())
            .has_value());
    constexpr int64_t kHugeSize = 32 * 1024 * 1024;  // > 16 MiB segment
    ASSERT_TRUE(InjectLocalDiskOnlyKey(*service, holder, "pk_nodram", kHugeSize,
                                       "prefetch_useful_seg_4"));
    ASSERT_TRUE(
        service->RegisterPrefetchTask(holder, "pk_nodram", TenantId::Default())
            .has_value());
    auto alloc_res = service->PromotionAllocStart(
        holder, "pk_nodram", TenantId::Default(), kHugeSize, {});
    ASSERT_FALSE(alloc_res.has_value());
    EXPECT_EQ(alloc_res.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(mm.get_prefetch_dropped_under_pressure() - dropped_before, 2);
    EXPECT_EQ(
        mm.get_prefetch_dropped_under_pressure_bytes() - dropped_bytes_before,
        kSize * 2 + kHugeSize);

    ASSERT_TRUE(
        service
            ->NotifyPromotionFailure(holder, "pk_nodram", TenantId::Default())
            .has_value());
    service->RemoveAll();
}

}  // namespace mooncake::test
