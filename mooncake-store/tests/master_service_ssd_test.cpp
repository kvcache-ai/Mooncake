#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "embedded_master.h"
#include "master_client.h"
#include "master_metric_manager.h"
#include "object_test_helpers.h"
#include "tenant/quota_policy_store.h"
#include "types.h"
#include "weight_management.h"

namespace mooncake::test {

std::unique_ptr<MasterService> CreateMasterServiceWithSSDFeat(
    const std::string& root_fs_dir) {
    return std::make_unique<MasterService>(
        MasterServiceConfig::builder().set_root_fs_dir(root_fs_dir).build());
}

class MasterServiceSSDTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("MasterServiceTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    // Reach PushOffloadingQueue and its private identity type through the
    // test peer to exercise replica states unavailable via PutStart (#2997).
    static tl::expected<void, ErrorCode> CallPushOffloadingQueue(
        MasterService& service, const TenantId& tenant, const std::string& key,
        Replica& replica) {
        const MasterServiceTestPeer::ObjectIdentity id{tenant, key};
        return MasterServiceTestPeer(service).PushOffloadingQueue(id, replica);
    }
};

std::unique_ptr<MasterService> CreateSsdAwareOffloadService(
    bool offload_ordered_buckets = false) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_ordered_buckets = offload_ordered_buckets;
    config.default_kv_lease_ttl = 0;
    config.allocation_strategy_type =
        AllocationStrategyType::SSD_FREE_RATIO_FIRST;
    return std::make_unique<MasterService>(config);
}

void MountMemoryAndLocalDisk(MasterService& service, const UUID& client_id,
                             const std::string& segment_name,
                             size_t base_addr) {
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = base_addr;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = segment.name;

    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());
    ASSERT_TRUE(service.ReportSsdCapacity(client_id, 1000).has_value());
}

void PutAndOffload(MasterService& service, const UUID& client_id,
                   const std::string& key, int64_t object_size,
                   const std::string& local_disk_endpoint) {
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(
        service
            .PutStart(client_id, key, TenantId::Default(), object_size, config)
            .has_value());
    ASSERT_TRUE(
        service.PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    StorageObjectMetadata metadata;
    metadata.data_size = object_size;
    metadata.transport_endpoint = local_disk_endpoint;
    OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                         .key = key,
                         .size = object_size};
    ASSERT_TRUE(service.NotifyOffloadSuccess(client_id, {task}, {metadata})
                    .has_value());
}

TEST_F(MasterServiceSSDTest, IdleRequestPathsLeaveTaskFieldsUnallocated) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    const UUID client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "idle-node";
    segment.te_endpoint = segment.name;
    segment.base = 0x310000000;
    segment.size = 16 * 1024 * 1024;
    ASSERT_TRUE(service.MountSegment(segment, client_id));
    ASSERT_TRUE(service.MountLocalDiskSegment(client_id, false));

    const auto tenant = TenantId::Default();
    const std::string key = "idle-key";
    auto expect_idle = [&] {
        auto object = MasterServiceTestPeer::ReadObject(service, {tenant, key});
        ASSERT_TRUE(object);
        EXPECT_FALSE(object->state().HasTaskFields());
    };

    ASSERT_TRUE(service.PutStart(client_id, key, tenant, 1024, {}));
    ASSERT_TRUE(service.PutEnd(client_id, key, tenant, ReplicaType::MEMORY));
    expect_idle();
    ASSERT_TRUE(service.UpsertStart(client_id, key, tenant, 1024, {}));
    expect_idle();
    ASSERT_TRUE(service.PutEnd(client_id, key, tenant, ReplicaType::MEMORY));
    for (int attempt = 0; attempt < 2; ++attempt) {
        ASSERT_TRUE(service.NotifyPromotionFailure(client_id, key, tenant));
        expect_idle();
    }
    ASSERT_TRUE(service.Remove(key, tenant, true));
    EXPECT_FALSE(MasterServiceTestPeer::ReadObject(service, {tenant, key}));
}

TEST_F(MasterServiceSSDTest,
       EraseMetadataKeepsIdleTaskFieldsAbsentUntilTearDown) {
    // Inspect after service cleanup, while the route still owns the record.
    struct Observer : metadata::NamespaceObserver {
        bool saw_teardown = false;
        void OnBeforeTearDown(const TenantId&,
                              const route::WriteGuard& guard) override {
            saw_teardown = true;
            EXPECT_FALSE(guard.state().HasTaskFields());
        }
        void OnWriteRelease(const TenantId&,
                            const route::WriteGuard&) override {}
    } observer;
    MasterService service(MasterServiceConfig{});
    metadata::Namespace ns(TenantId::Default(), nullptr, nullptr, nullptr,
                           &observer);
    auto guard = ns.objects.WriteKey("idle");
    PublishEnvelope(guard);
    MasterServiceTestPeer(service).EraseMetadata(ns, guard);
    EXPECT_TRUE(observer.saw_teardown);
}

TEST_F(MasterServiceSSDTest, PutRevokeProcessingDiskKeepsSsdTotal) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");
    auto& metrics = MasterMetricManager::instance();
    using CacheHitStat = MasterMetricManager::CacheHitStat;
    const auto base_stats = metrics.calculate_cache_stats();
    const double base_memory_total = base_stats.at(CacheHitStat::MEMORY_TOTAL);
    const double base_ssd_total = base_stats.at(CacheHitStat::SSD_TOTAL);

    constexpr size_t buffer = 0x310000000;
    constexpr size_t size = 1024 * 1024 * 64;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment_revoke_processing_disk";
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    std::string key = "revoke_processing_disk_metric_key";
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(), 1024,
                               {.replica_num = 1})
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());

    auto stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);

    EXPECT_TRUE(
        service_
            ->PutRevoke(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);

    ASSERT_TRUE(
        service_->Remove(key, TenantId::Default(), /*force=*/true).has_value());
    stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);
}

TEST_F(MasterServiceSSDTest, PutStartExpires) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    MasterServiceConfig master_config;
    master_config.root_fs_dir = "/mnt/ssd";
    master_config.put_start_discard_timeout_sec = 3;
    master_config.put_start_release_timeout_sec = 5;
    std::unique_ptr<MasterService> service_(new MasterService(master_config));

    constexpr size_t kReplicaCnt = 2;  // 1 memory replica + 1 disk replica
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB

    // Mount a segment.
    std::string segment_name = "test_segment";
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment_name;
    segment.base = kBaseAddr;
    segment.size = kSegmentSize;
    segment.te_endpoint = segment.name;
    auto client_id = generate_uuid();
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    std::string key = "test_key";
    uint64_t value_length = 16 * 1024 * 1024;  // 16MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;

    auto test_discard_replica = [&](ReplicaType discard_type) {
        const auto reserve_type = discard_type == ReplicaType::MEMORY
                                      ? ReplicaType::DISK
                                      : ReplicaType::MEMORY;

        // Put key, should success.
        auto put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        EXPECT_TRUE(put_start_result.has_value());
        auto replica_list = put_start_result.value();
        EXPECT_EQ(replica_list.size(), kReplicaCnt);
        for (size_t i = 0; i < kReplicaCnt; i++) {
            EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
        }

        // Complete the reserved replica.
        auto put_end_result =
            service_->PutEnd(client_id, key, TenantId::Default(), reserve_type);
        EXPECT_TRUE(put_end_result.has_value());

        // Wait for a while until the put-start expired.
        for (size_t i = 0; i <= master_config.put_start_discard_timeout_sec;
             i++) {
            // Keep mounted segments alive.
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            // Protect the key from eviction.
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            EXPECT_TRUE(get_result.has_value());
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        // Put key again, should fail because the object has had an completed
        // replica.
        put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        EXPECT_FALSE(put_start_result.has_value());
        EXPECT_EQ(put_start_result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);

        // Wait for a while until the discarded replicas are released.
        for (size_t i = 0; i <= master_config.put_start_release_timeout_sec;
             i++) {
            // Keep mounted segments alive.
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            // Protect the key from eviction.
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            EXPECT_TRUE(get_result.has_value());
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }

        // PutEnd must reject a replica discarded after the write expired.
        put_end_result =
            service_->PutEnd(client_id, key, TenantId::Default(), discard_type);
        ASSERT_FALSE(put_end_result.has_value());
        EXPECT_EQ(put_end_result.error(), ErrorCode::INVALID_WRITE);

        // Check that the key has only one replica.
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(get_result.has_value());
        EXPECT_EQ(get_result.value().replicas.size(), 1);
        if (reserve_type == ReplicaType::MEMORY) {
            EXPECT_TRUE(get_result.value().replicas[0].is_memory_replica());
        } else {
            EXPECT_TRUE(get_result.value().replicas[0].is_disk_replica());
        }

        // Wait for the key to expire.
        for (size_t i = 0; i <= DEFAULT_DEFAULT_KV_LEASE_TTL / 1000; i++) {
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        service_->RemoveAll();
    };

    test_discard_replica(ReplicaType::DISK);
    test_discard_replica(ReplicaType::MEMORY);
}

TEST_F(MasterServiceSSDTest, RemoveDecrementsCacheTotalMetrics) {
    auto service_ = CreateMasterServiceWithSSDFeat("/mnt/ssd");
    auto& metrics = MasterMetricManager::instance();
    using CacheHitStat = MasterMetricManager::CacheHitStat;
    const auto base_stats = metrics.calculate_cache_stats();
    const double base_memory_total = base_stats.at(CacheHitStat::MEMORY_TOTAL);
    const double base_ssd_total = base_stats.at(CacheHitStat::SSD_TOTAL);

    constexpr size_t buffer = 0x320000000;
    constexpr size_t size = 1024 * 1024 * 64;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment_remove_metrics";
    segment.base = buffer;
    segment.size = size;
    segment.te_endpoint = segment.name;
    UUID client_id = generate_uuid();

    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    std::string key = "remove_cache_total_metric_key";
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(), 1024,
                               {.replica_num = 1})
                    .has_value());
    EXPECT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_TRUE(
        service_->PutEnd(client_id, key, TenantId::Default(), ReplicaType::DISK)
            .has_value());

    auto stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total + 1);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total + 1);

    ASSERT_TRUE(
        service_->Remove(key, TenantId::Default(), /*force=*/true).has_value());

    stats = metrics.calculate_cache_stats();
    EXPECT_EQ(stats[CacheHitStat::MEMORY_TOTAL], base_memory_total);
    EXPECT_EQ(stats[CacheHitStat::SSD_TOTAL], base_ssd_total);
}

// Evicting a LOCAL_DISK replica via EvictDiskReplica must decrement
// file_cache_nums_ even when the object still has a MEMORY replica (so
// accessor.Erase() does not run). Without SyncCacheTotalAccounting in the
// LOCAL_DISK eviction branch, the gauge would stay over-counted.
TEST_F(MasterServiceSSDTest, EvictDiskReplicaDecrementsFileCacheNums) {
    auto& metrics = MasterMetricManager::instance();
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    const std::string segment = "ssd_evict_cache_total_segment";
    MountMemoryAndLocalDisk(*service, client_id, segment, 0xc00000000);

    const int64_t baseline = metrics.get_file_cache_nums();
    const int64_t baseline_mem = metrics.get_mem_cache_nums();

    PutAndOffload(*service, client_id, "ssd_evict_cache_total_key", 128,
                  segment);

    // After offload: file_cache_nums_ increments by 1 (LOCAL_DISK replica),
    // mem_cache_nums_ also increments by 1 (MEMORY replica from PutEnd).
    EXPECT_EQ(metrics.get_file_cache_nums(), baseline + 1);
    EXPECT_EQ(metrics.get_mem_cache_nums(), baseline_mem + 1);

    auto evict_result =
        service->EvictDiskReplica(client_id, "ssd_evict_cache_total_key",
                                  TenantId::Default(), ReplicaType::LOCAL_DISK);
    ASSERT_TRUE(evict_result.has_value());

    // After evicting LOCAL_DISK: file_cache_nums_ returns to baseline,
    // mem_cache_nums_ unchanged (MEMORY replica still present).
    EXPECT_EQ(metrics.get_file_cache_nums(), baseline);
    EXPECT_EQ(metrics.get_mem_cache_nums(), baseline_mem + 1);
}

TEST_F(MasterServiceSSDTest, LocalDiskLeaseVetoesOnlyItsPhysicalBucket) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 11000;
    MasterService service(config);
    const UUID owner = generate_uuid();
    const auto tenant = TenantId::Default();
    MountMemoryAndLocalDisk(service, owner, "bucket-node", 0x1800000000);
    const auto baseline = MasterMetricManager::instance().get_file_cache_nums();
    for (const auto* key : {"cold", "hot", "other"}) {
        // A rescan registers a disk-only object without a read lease.
        StorageObjectMetadata metadata;
        metadata.data_size = 128;
        metadata.transport_endpoint = "bucket-node";
        OffloadTaskItem task{
            .tenant_id = tenant.value(), .key = key, .size = 128};
        ASSERT_TRUE(service.NotifyOffloadSuccess(owner, {task}, {metadata}));
    }
    auto hits = service.BatchExistKey({"hot"}, tenant);
    ASSERT_EQ(hits.size(), 1u);
    ASSERT_TRUE(hits[0].value_or(false));

    auto results = service.BatchEvictLocalDiskBuckets(
        owner, {"cold", tenant.MakeScopedKey("hot"), "other", "absent"},
        {2, 2, 4});
    ASSERT_EQ(results.size(), 3u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_HAS_LEASE);
    EXPECT_TRUE(results[1]);
    EXPECT_TRUE(results[2]);
    EXPECT_TRUE(MasterServiceTestPeer::ReadObject(service, {tenant, "cold"}));
    EXPECT_TRUE(MasterServiceTestPeer::ReadObject(service, {tenant, "hot"}));
    EXPECT_FALSE(MasterServiceTestPeer::ReadObject(service, {tenant, "other"}));
    EXPECT_EQ(MasterMetricManager::instance().get_file_cache_nums(),
              baseline + 2);

    // The bucket is reclaimable again after expiry, without sleeping.
    {
        auto hot = MasterServiceTestPeer::WriteObject(service, {tenant, "hot"});
        ASSERT_TRUE(hot);
        hot->metadata().SetLeaseDeadline(
            std::chrono::system_clock::time_point{});
    }
    results = service.BatchEvictLocalDiskBuckets(owner, {"cold", "hot"}, {2});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(MasterMetricManager::instance().get_file_cache_nums(), baseline);
}

TEST_F(MasterServiceSSDTest, LocalDiskBucketChecksBoundsOwnerAndFallback) {
    auto service = CreateSsdAwareOffloadService();
    const UUID owner = generate_uuid();
    const auto tenant = TenantId::Default();
    MountMemoryAndLocalDisk(*service, owner, "bucket-node", 0x1800000000);
    PutAndOffload(*service, owner, "both", 128, "bucket-node");
    const auto baseline = MasterMetricManager::instance().get_file_cache_nums();
    const auto evict = [&](const UUID& client,
                           const std::vector<std::string>& keys,
                           const std::vector<uint32_t>& ends) {
        return service->BatchEvictLocalDiskBuckets(client, keys, ends);
    };
    for (const auto& ends :
         std::vector<std::vector<uint32_t>>{{1, 0, 1}, {1, 2}, {0}}) {
        auto results = evict(owner, {"both"}, ends);
        ASSERT_EQ(results.size(), ends.size());
        for (const auto& result : results) {
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        }
    }
    const auto invalid = TenantId("_reserved").MakeScopedKey("both");
    auto results = evict(owner, {invalid}, {1});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(evict(generate_uuid(), {"both"}, {1}).at(0));
    EXPECT_EQ(MasterMetricManager::instance().get_file_cache_nums(), baseline);

    // A live lease can lose the SSD copy if another replica is readable.
    {
        auto object =
            MasterServiceTestPeer::ReadObject(*service, {tenant, "both"});
        ASSERT_TRUE(object);
        object->metadata().GrantReadLease(std::chrono::seconds(60));
    }
    const auto alias = TenantId("alias").MakeScopedKey("both");
    ASSERT_TRUE(evict(owner, {alias, "both", alias}, {3}).at(0));
    EXPECT_EQ(MasterMetricManager::instance().get_file_cache_nums(),
              baseline - 1);
    auto replicas = service->GetReplicaList("both", tenant);
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_TRUE(replicas->replicas.front().is_memory_replica());
}

TEST_F(MasterServiceSSDTest, LocalDiskBucketNeverTreatsBusyKeyAsAbsent) {
    auto service = CreateSsdAwareOffloadService();
    const UUID owner = generate_uuid();
    MountMemoryAndLocalDisk(*service, owner, "bucket-node", 0x1800000000);
    PutAndOffload(*service, owner, "a", 128, "bucket-node");
    PutAndOffload(*service, owner, "b", 128, "bucket-node");
    auto hold =
        MasterServiceTestPeer::ReadObject(*service, {TenantId::Default(), "b"});
    ASSERT_TRUE(hold);
    auto pending = std::async(std::launch::async, [&] {
        return service->BatchEvictLocalDiskBuckets(owner, {"a", "b"}, {2});
    });
    const auto status = pending.wait_for(std::chrono::seconds(5));
    hold.reset();
    ASSERT_EQ(status, std::future_status::ready);
    auto results = pending.get();
    ASSERT_EQ(results.size(), 1u);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto replicas = service->GetReplicaList("a", TenantId::Default());
    ASSERT_TRUE(replicas);
    EXPECT_EQ(replicas->replicas.size(), 2u);
}

// Real-path performance comparison: MasterService PutStart throughput for
// three configurations:
//   (A) RANDOM, no offload        — baseline, original behavior
//   (B) RANDOM, with offload      — isolates disk-replica creation overhead
//   (C) SSD_FREE_RATIO_FIRST, with offload — adds SSD metrics lock + sorting
//
// Comparing A→B separates the cost of mounting LocalDisk segments.
// Comparing B→C isolates the pure SSD-ranking strategy overhead.
//
// Each round: PutStart → PutEnd(MEMORY) (timed) → Remove (not timed).
TEST_F(MasterServiceSSDTest,
       SsdFreeRatioFirstVsRandomMasterServicePerformance) {
    constexpr int kNumNodes = 32;
    constexpr size_t kSegmentSize = 8 * 1024 * 1024;  // 8 MiB each
    constexpr size_t kSliceSize = 512;  // 512 B – focus on strategy cost
    constexpr int kWarmupRounds = 50;
    constexpr int kBenchmarkRounds = 300;

    // Build a MasterService with kNumNodes segments. with_ssd=true also
    // mounts LocalDisk and reports varied SSD capacity per node.
    auto buildAndMount =
        [&](AllocationStrategyType strategy, bool with_ssd, size_t base_start,
            const std::string& tag) -> std::unique_ptr<MasterService> {
        MasterServiceConfig config;
        config.offload_config.enable_offload = with_ssd;
        config.default_kv_lease_ttl = 10000;
        config.allocation_strategy_type = strategy;
        auto svc = std::make_unique<MasterService>(config);

        for (int i = 0; i < kNumNodes; i++) {
            UUID cid = generate_uuid();
            Segment seg;
            seg.id = generate_uuid();
            seg.name = "ms_perf_" + std::to_string(i) + "_" + tag;
            seg.base = base_start + static_cast<size_t>(i) * kSegmentSize;
            seg.size = kSegmentSize;
            seg.te_endpoint = seg.name;
            (void)svc->MountSegment(seg, cid);
            if (with_ssd) {
                (void)svc->MountLocalDiskSegment(cid, true);
                // Vary total SSD capacity so nodes have distinct free ratios
                (void)svc->ReportSsdCapacity(
                    cid, static_cast<int64_t>(1024 * 1024) * (i + 1));
            }
        }
        return svc;
    };

    // Measure kRounds of PutStart + PutEnd(MEMORY). Remove is called after
    // timing to free allocator space without inflating the measurement.
    auto runBenchmark = [&](MasterService& svc, const std::string& key_pfx,
                            int rounds) -> std::chrono::microseconds {
        const UUID writer = generate_uuid();
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        std::chrono::microseconds total{0};

        for (int i = 0; i < rounds; i++) {
            const std::string key = key_pfx + std::to_string(i);
            auto t0 = std::chrono::steady_clock::now();
            (void)svc.PutStart(writer, key, TenantId::Default(), kSliceSize,
                               cfg);
            (void)svc.PutEnd(writer, key, TenantId::Default(),
                             ReplicaType::MEMORY);
            total += std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - t0);
            (void)svc.Remove(key, TenantId::Default(), /*force=*/true);
        }
        return total;
    };

    // (A) RANDOM, no offload – baseline
    auto svc_a = buildAndMount(AllocationStrategyType::RANDOM, false,
                               0xc00000000ULL, "A");
    (void)runBenchmark(*svc_a, "ms_A_wu_", kWarmupRounds);
    auto elapsed_a = runBenchmark(*svc_a, "ms_A_bm_", kBenchmarkRounds);

    // (B) RANDOM, with offload – quantify disk-replica overhead alone
    auto svc_b = buildAndMount(AllocationStrategyType::RANDOM, true,
                               0xd00000000ULL, "B");
    (void)runBenchmark(*svc_b, "ms_B_wu_", kWarmupRounds);
    auto elapsed_b = runBenchmark(*svc_b, "ms_B_bm_", kBenchmarkRounds);

    // (C) SSD_FREE_RATIO_FIRST, with offload – full new feature
    auto svc_c = buildAndMount(AllocationStrategyType::SSD_FREE_RATIO_FIRST,
                               true, 0xe00000000ULL, "C");
    (void)runBenchmark(*svc_c, "ms_C_wu_", kWarmupRounds);
    auto elapsed_c = runBenchmark(*svc_c, "ms_C_bm_", kBenchmarkRounds);

    auto us_per_op = [&](std::chrono::microseconds us) {
        return static_cast<double>(us.count()) / kBenchmarkRounds;
    };
    double ratio_b_a =
        static_cast<double>(elapsed_b.count()) / elapsed_a.count();
    double ratio_c_b =
        static_cast<double>(elapsed_c.count()) / elapsed_b.count();
    double ratio_c_a =
        static_cast<double>(elapsed_c.count()) / elapsed_a.count();

    std::cout
        << "\n=== MasterService Real-Path Performance (PutStart+PutEnd) ===\n"
        << "Nodes: " << kNumNodes << " | Slice: " << kSliceSize
        << " B | Rounds: " << kBenchmarkRounds << "\n\n"
        << "  (A) RANDOM, offload=OFF (baseline):         " << elapsed_a.count()
        << " us  |  " << std::fixed << std::setprecision(3)
        << us_per_op(elapsed_a) << " us/op\n"
        << "  (B) RANDOM, offload=ON  (disk replica cost):" << elapsed_b.count()
        << " us  |  " << us_per_op(elapsed_b) << " us/op  ["
        << std::setprecision(2) << ratio_b_a << "x vs A]\n"
        << "  (C) SSD_FREE_RATIO_FIRST, offload=ON:       " << elapsed_c.count()
        << " us  |  " << us_per_op(elapsed_c) << " us/op  [" << ratio_c_b
        << "x vs B]\n\n"
        << "  A→B  disk-replica overhead:   " << std::setprecision(1)
        << (ratio_b_a - 1.0) * 100.0 << "%\n"
        << "  B→C  SSD-ranking overhead:    " << (ratio_c_b - 1.0) * 100.0
        << "%\n"
        << "  A→C  total overhead vs origin:" << (ratio_c_a - 1.0) * 100.0
        << "%\n\n";
}

// Uses the test peer to run the two halves of UnmountLocalDiskSegment
// (deregistration, replica sweep) as separate steps, so a competing mount +
// register can be serialized between them -- the interleaving is pinned by
// construction instead of hoping a scheduler produces it.
class LocalDiskUnmountInterleavingTest : public MasterServiceSSDTest {
   protected:
    static void DeregisterHalf(MasterService& service, const UUID& client_id) {
        MasterServiceTestPeer(service).UnregisterLocalSsdClient(client_id);
    }

    static void SweepHalf(MasterService& service, const UUID& client_id) {
        MasterServiceTestPeer(service).ClearLocalDiskHandlesOwnedBy(client_id);
    }
};

TEST_F(LocalDiskUnmountInterleavingTest,
       MountAndRegisterBetweenRemovalAndSweepSurvives) {
    auto service = CreateSsdAwareOffloadService();
    UUID leaving = generate_uuid();
    UUID late = generate_uuid();
    const std::string leaving_segment = "ssd_interleave_leaving_segment";
    const std::string late_segment = "ssd_interleave_late_segment";
    MountMemoryAndLocalDisk(*service, leaving, leaving_segment, 0x1300000000);
    PutAndOffload(*service, leaving, "ssd_interleave_leaving_key", 1024,
                  leaving_segment);

    // First half of UnmountLocalDiskSegment(leaving): the client is
    // deregistered; the sweep has not run.
    DeregisterHalf(*service, leaving);

    // The interleaving under test: another store mounts and registers a
    // replica before the sweep reaches its key. Whether the client monitor
    // has admitted `late` to the alive set yet does not matter to an
    // owner-targeted sweep -- while a liveness-complement sweep taken before
    // this mount would classify the replica stale and erase it, and with it
    // the key, since this disk replica is the key's only one.
    MountMemoryAndLocalDisk(*service, late, late_segment, 0x1400000000);
    StorageObjectMetadata late_metadata;
    late_metadata.data_size = 1024;
    late_metadata.transport_endpoint = late_segment;
    OffloadTaskItem late_task{.tenant_id = TenantId::Default().value(),
                              .key = "ssd_interleave_late_key",
                              .size = 1024};
    ASSERT_TRUE(
        service->NotifyOffloadSuccess(late, {late_task}, {late_metadata})
            .has_value());

    // Second half: the sweep.
    SweepHalf(*service, leaving);

    // The leaving owner's disk replica is gone (the memory replica stays)...
    auto leaving_replicas = service->GetReplicaList(
        "ssd_interleave_leaving_key", TenantId::Default());
    ASSERT_TRUE(leaving_replicas.has_value());
    ASSERT_EQ(1u, leaving_replicas.value().replicas.size());
    EXPECT_TRUE(leaving_replicas.value().replicas[0].is_memory_replica());

    // ...while the late mounter's registration survived the sweep.
    auto late_replicas =
        service->GetReplicaList("ssd_interleave_late_key", TenantId::Default());
    ASSERT_TRUE(late_replicas.has_value());
    ASSERT_EQ(1u, late_replicas.value().replicas.size());
    EXPECT_TRUE(late_replicas.value().replicas[0].is_local_disk_replica());
}

// The replica-sweep half runs after UnmountLocalDiskSegment releases its
// exclusive deregistration lock. It must still take master_state_mutex_
// shared so it cannot erase or shift replicas while an exclusive state holder
// (ReMountSegment, snapshot export, or standby restore) walks and mutates
// object metadata.
TEST_F(LocalDiskUnmountInterleavingTest,
       SweepHalfWaitsForExclusiveMasterStateLock) {
    auto service = CreateSsdAwareOffloadService();
    UUID client_id = generate_uuid();
    const std::string segment = "ssd_interleave_state_lock_segment";
    const std::string key = "ssd_interleave_state_lock_key";
    MountMemoryAndLocalDisk(*service, client_id, segment, 0x1500000000);
    PutAndOffload(*service, client_id, key, 1024, segment);

    DeregisterHalf(*service, client_id);

    std::unique_lock<std::shared_mutex> state_lock(
        MasterServiceTestPeer::MasterStateMutex(*service));
    auto sweeping =
        std::async(std::launch::async, [&] { SweepHalf(*service, client_id); });
    EXPECT_EQ(std::future_status::timeout,
              sweeping.wait_for(std::chrono::milliseconds(250)));

    // Inspect the key directly under its shard read lock while
    // master_state_mutex_ is held exclusively: the sweep must not have
    // mutated or removed the LOCAL_DISK replica yet.
    {
        auto object = MasterServiceTestPeer::ReadObject(
            *service,
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
        ASSERT_TRUE(object.has_value());
        EXPECT_TRUE(
            object->metadata().HasReplica(&Replica::fn_is_local_disk_replica));
    }

    state_lock.unlock();
    sweeping.get();

    auto replicas = service->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(1u, replicas.value().replicas.size());
    EXPECT_TRUE(replicas.value().replicas[0].is_memory_replica());
}

// Regression test for issue #2997.
//
// PushOffloadingQueue has two no-op paths that used to return a silent success
// ({}) without enqueuing anything:
//
//   1. get_segment_names() is empty   — the replica carries no source segment
//      metadata (e.g. a DISK/LOCAL_DISK/DFS replica).
//   2. every segment name is nullopt  — a MEMORY/NOF replica whose backing
//      buffer is absent or has an invalid allocator, so get_segment_names()
//      yields a single nullopt entry.
//
// In both cases the caller's `if (result)` branch fired, pinned the source
// replica, and recorded an offloading task for work that was never submitted,
// leaking the source pin until the 600s TTL reaper cleared the phantom task.
// The fix returns UNABLE_OFFLOADING from both paths.
//
// These two states cannot arise from the public PutStart/PutEnd path — that
// path always produces a MEMORY replica with a valid buffer, whose
// segment_names is a single real name, so PushOffloadingQueue reaches
// EnqueueOffload and (pre-fix as well as post-fix) already returned
// UNABLE_OFFLOADING via SEGMENT_NOT_FOUND. To actually guard the two lines this
// PR changed, the test constructs the degenerate replicas directly and calls
// PushOffloadingQueue through the test peer, asserting the no-op is
// reported as a failure rather than a silent success.
TEST_F(MasterServiceSSDTest, PushOffloadingQueueReportsNoopAsFailure) {
    auto service = CreateSsdAwareOffloadService();
    // The helper constructs the peer-exposed identity from tenant/key args.
    const TenantId tenant = TenantId::Default();
    const std::string key = "noop_offload_key";

    // A memory replica with a null buffer yields one absent segment name.
    Replica all_nullopt_replica(/*buffer=*/nullptr, ReplicaStatus::COMPLETE);
    ASSERT_FALSE(all_nullopt_replica.get_segment_names().empty());
    auto r2 =
        CallPushOffloadingQueue(*service, tenant, key, all_nullopt_replica);
    ASSERT_FALSE(r2.has_value())
        << "all-nullopt segment names must not report a silent success "
           "(issue #2997)";
    EXPECT_EQ(ErrorCode::UNABLE_OFFLOADING, r2.error());

    // A disk replica has no source segment names.
    Replica empty_names_replica(/*file_path=*/"/tmp/nonexistent_offload_src",
                                /*object_size=*/1024, ReplicaStatus::COMPLETE);
    ASSERT_TRUE(empty_names_replica.get_segment_names().empty());
    auto r1 =
        CallPushOffloadingQueue(*service, tenant, key, empty_names_replica);
    ASSERT_FALSE(r1.has_value())
        << "empty segment names must not report a silent success (issue #2997)";
    EXPECT_EQ(ErrorCode::UNABLE_OFFLOADING, r1.error());
}

// offload_ordered_buckets on the master: the heartbeat hands the store its
// offload tasks in PutEnd order, so that keys put together can share a
// bucket. Off, the same tasks come out in unspecified order.
TEST_F(MasterServiceSSDTest, OrderedOffloadsReachTheStoreInPutOrder) {
    for (const bool ordered : {true, false}) {
        SCOPED_TRACE(ordered ? "ordered" : "unordered");
        auto service = CreateSsdAwareOffloadService(ordered);
        const UUID client_id = generate_uuid();
        MountMemoryAndLocalDisk(*service, client_id, "ordered_offload_segment",
                                0x330000000);

        std::vector<std::string> put_order;
        for (int i = 0; i < 64; ++i) {
            put_order.push_back("prefix_block_" + std::to_string(i * 23 % 64));
            ReplicateConfig config;
            config.replica_num = 1;
            ASSERT_TRUE(service
                            ->PutStart(client_id, put_order.back(),
                                       TenantId::Default(), 1024, config)
                            .has_value());
            ASSERT_TRUE(service
                            ->PutEnd(client_id, put_order.back(),
                                     TenantId::Default(), ReplicaType::MEMORY)
                            .has_value());
        }

        auto tasks = service->OffloadObjectHeartbeat(client_id, true);
        ASSERT_TRUE(tasks.has_value());
        std::vector<std::string> delivered;
        for (const auto& task : *tasks) delivered.push_back(task.key);
        if (!ordered) {
            std::sort(delivered.begin(), delivered.end());
            std::sort(put_order.begin(), put_order.end());
        }
        EXPECT_EQ(delivered, put_order);
    }
}

TEST_F(MasterServiceSSDTest,
       ConcurrentUnmountAndNotifyOffloadSuccessLeavesNoStaleReplicas) {
    auto service = CreateSsdAwareOffloadService();
    const UUID client_a = generate_uuid();
    const std::string segment_a = "concurrent_unmount_a";
    Segment mem_seg;
    mem_seg.id = generate_uuid();
    mem_seg.name = segment_a;
    mem_seg.base = 0x1600000000;
    mem_seg.size = 64 * 1024 * 1024;
    mem_seg.te_endpoint = segment_a;
    ASSERT_TRUE(service->MountSegment(mem_seg, client_a).has_value());

    constexpr int kRounds = 12;
    for (int round = 0; round < kRounds; ++round) {
        ASSERT_TRUE(service->MountLocalDiskSegment(client_a, true).has_value());
        ASSERT_TRUE(
            service->ReportSsdCapacity(client_a, 1024 * 1024).has_value());

        const std::string existing_key =
            "concurrent_existing_" + std::to_string(round);
        const std::string retained_key =
            "concurrent_retained_" + std::to_string(round);
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        ASSERT_TRUE(service
                        ->PutStart(client_a, existing_key, TenantId::Default(),
                                   512, cfg)
                        .has_value());
        ASSERT_TRUE(service
                        ->PutEnd(client_a, existing_key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());

        StorageObjectMetadata md_existing;
        md_existing.data_size = 512;
        md_existing.transport_endpoint = segment_a;
        OffloadTaskItem task_existing{.tenant_id = TenantId::Default().value(),
                                      .key = existing_key,
                                      .size = 512};

        StorageObjectMetadata md_retained;
        md_retained.data_size = 512;
        md_retained.transport_endpoint = segment_a;
        OffloadTaskItem task_retained{.tenant_id = TenantId::Default().value(),
                                      .key = retained_key,
                                      .size = 512};

        std::barrier sync(2);
        auto unmount_fut = std::async(std::launch::async, [&] {
            sync.arrive_and_wait();
            return service->UnmountLocalDiskSegment(client_a);
        });
        auto notify_fut = std::async(std::launch::async, [&] {
            sync.arrive_and_wait();
            return service->NotifyOffloadSuccess(client_a,
                                                 {task_existing, task_retained},
                                                 {md_existing, md_retained});
        });

        ASSERT_TRUE(unmount_fut.get().has_value());
        auto notify_res = notify_fut.get();
        if (!notify_res.has_value()) {
            EXPECT_EQ(notify_res.error(), ErrorCode::SEGMENT_NOT_FOUND);
        }

        // Neither key may retain a stale LOCAL_DISK replica after unmount.
        auto existing_replicas =
            service->GetReplicaList(existing_key, TenantId::Default());
        ASSERT_TRUE(existing_replicas.has_value());
        for (const auto& rep : existing_replicas->replicas) {
            if (rep.is_local_disk_replica()) {
                EXPECT_NE(rep.get_local_disk_descriptor().client_id, client_a);
            }
        }
        auto retained_replicas =
            service->GetReplicaList(retained_key, TenantId::Default());
        if (retained_replicas.has_value()) {
            for (const auto& rep : retained_replicas->replicas) {
                if (rep.is_local_disk_replica()) {
                    EXPECT_NE(rep.get_local_disk_descriptor().client_id,
                              client_a);
                }
            }
        }
    }
}

TEST_F(MasterServiceSSDTest, UnmountGateForOneClientDoesNotBlockOtherClients) {
    auto service = CreateSsdAwareOffloadService();
    const UUID client_a = generate_uuid();
    const UUID client_b = generate_uuid();
    const UUID client_c = generate_uuid();

    MountMemoryAndLocalDisk(*service, client_a, "gate_iso_a", 0x1700000000);
    MountMemoryAndLocalDisk(*service, client_b, "gate_iso_b", 0x1800000000);

    // Hold client A's mount lock exclusively (simulating an in-progress
    // mount/unmount deregistration of client A).
    auto mount_lock_a =
        MasterServiceTestPeer::LocalSsdMountLock(*service).LockExclusive(
            client_a);

    auto notify_b = std::async(std::launch::async, [&] {
        PutAndOffload(*service, client_b, "gate_iso_b_key", 512, "gate_iso_b");
    });
    auto mount_c = std::async(std::launch::async, [&] {
        return service->MountLocalDiskSegment(client_c, true, "cold-c:9000");
    });

    ASSERT_EQ(std::future_status::ready,
              notify_b.wait_for(std::chrono::seconds(5)));
    ASSERT_EQ(std::future_status::ready,
              mount_c.wait_for(std::chrono::seconds(5)));
    notify_b.get();
    EXPECT_TRUE(mount_c.get().has_value());

    // Client A's NotifyOffloadSuccess waits until client A's mount lock is
    // released.
    StorageObjectMetadata md_a;
    md_a.data_size = 512;
    md_a.transport_endpoint = "gate_iso_a";
    OffloadTaskItem task_a{.tenant_id = TenantId::Default().value(),
                           .key = "gate_iso_a_key",
                           .size = 512};
    std::promise<void> a_started;
    auto notify_a = std::async(std::launch::async, [&] {
        a_started.set_value();
        return service->NotifyOffloadSuccess(client_a, {task_a}, {md_a});
    });
    a_started.get_future().wait();
    EXPECT_EQ(std::future_status::timeout,
              notify_a.wait_for(std::chrono::milliseconds(50)));

    {
        auto drop = std::move(mount_lock_a);
    }
    ASSERT_EQ(std::future_status::ready,
              notify_a.wait_for(std::chrono::seconds(5)));
    EXPECT_TRUE(notify_a.get().has_value());
}

TEST_F(MasterServiceSSDTest, ColdPutRechecksEndpointAfterMountChange) {
    auto service = CreateSsdAwareOffloadService();
    const UUID blocker{1, 2}, owner{1, 3};
    for (const auto& client : {blocker, owner}) {
        ASSERT_TRUE(service->MountLocalDiskSegment(client, true, "old"));
    }
    ASSERT_TRUE(service->ReportSsdCapacity(owner, 400));
    const std::vector<WeightAffinityMappingEntry> layout{{"key", 400, "key"}};
    auto importing = service->BeginWeightImport({
        .identity = {"default", "test", "model", "rev", 1},
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = 400,
        .policy = WeightStoragePolicy{.preferred_residency =
                                          WeightResidencyState::COLD},
        .affinity_summary = {.affinity_count = 1,
                             .affinity_digest =
                                 ComputeWeightAffinityMappingSha256(layout)},
        .payload_layout = layout,
    });
    ASSERT_TRUE(importing.has_value());
    ReplicateConfig config;
    config.data_type = ObjectDataType::WEIGHT;
    config.group_ids =
        std::vector<std::string>{importing->manifest.payload_group_id};
    config.residency_affinity_ids = std::vector<std::string>{"key"};

    // Cold PutStart resolves mount state and endpoint atomically inside
    // LocalSsdManager::Reserve without taking unrelated clients' session locks.
    auto& sessions = MasterServiceTestPeer::ClientSessions(*service);
    const auto blocker_slot =
        ClientSessionRegistryTestPeer::FindSlot(sessions, blocker);
    ASSERT_TRUE(blocker_slot);
    auto gate = blocker_slot->AcquireExclusive();

    ASSERT_TRUE(service->UnmountLocalDiskSegment(owner));
    ASSERT_TRUE(service->MountLocalDiskSegment(owner, true, ""));
    ASSERT_TRUE(service->ReportSsdCapacity(owner, 400));
    auto revoked =
        service->PutStart(owner, "key", TenantId::Default(), 400, config);
    ASSERT_FALSE(revoked.has_value());
    EXPECT_EQ(revoked.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    auto usage =
        MasterServiceTestPeer::LocalSsdManager(*service).GetUsage(owner);
    ASSERT_TRUE(usage.has_value());
    EXPECT_EQ(usage->used_bytes, 0);

    ASSERT_TRUE(service->MountLocalDiskSegment(owner, true, "old"));
    ASSERT_TRUE(service->MountLocalDiskSegment(owner, true, "new"));
    auto updated =
        service->PutStart(owner, "key", TenantId::Default(), 400, config);
    ASSERT_TRUE(updated.has_value());
    ASSERT_EQ(updated->size(), 1u);
    ASSERT_TRUE(updated->front().is_local_disk_replica());
    EXPECT_EQ(updated->front().get_local_disk_descriptor().transport_endpoint,
              "new");
    gate.reset();
}

TEST_F(MasterServiceSSDTest,
       ConcurrentColdWriteEndpointSnapshotAndMountUnmountIsSafe) {
    auto service = CreateSsdAwareOffloadService();
    constexpr size_t kClients = 4;
    std::vector<UUID> clients(kClients);
    for (size_t i = 0; i < kClients; ++i) {
        clients[i] = generate_uuid();
    }

    std::atomic<bool> stop{false};
    auto mutator = std::async(std::launch::async, [&] {
        for (int round = 0; round < 50; ++round) {
            for (size_t i = 0; i < kClients; ++i) {
                ASSERT_TRUE(
                    service
                        ->MountLocalDiskSegment(clients[i], true,
                                                "cold-ep-" + std::to_string(i))
                        .has_value());
                ASSERT_TRUE(
                    service->UnmountLocalDiskSegment(clients[i]).has_value());
            }
        }
        stop.store(true, std::memory_order_release);
    });

    auto reader = std::async(std::launch::async, [&] {
        const auto& manager = MasterServiceTestPeer::LocalSsdManager(*service);
        while (!stop.load(std::memory_order_acquire)) {
            for (const auto& owner : manager.GetWriteEndpointClients()) {
                if (auto endpoint = manager.GetWriteEndpoint(owner)) {
                    EXPECT_FALSE(endpoint->empty());
                }
                (void)manager.HasClient(owner);
            }
        }
    });

    mutator.get();
    reader.get();
    EXPECT_TRUE(MasterServiceTestPeer::LocalSsdManager(*service)
                    .GetWriteEndpointClients()
                    .empty());
}

namespace {

std::unique_ptr<MasterService> MakeDirectSsdService(
    bool enable_oplog = false, bool promotion_on_hit = false) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.direct_ssd_mode = true;
    config.default_kv_lease_ttl = 0;
    config.promotion_on_hit = promotion_on_hit;
    config.promotion_admission_threshold = 1;
    if (enable_oplog) {
        config.enable_ha = true;
        config.ha_backend_type = "etcd";
        config.enable_oplog = true;
    }
    return std::make_unique<MasterService>(config);
}

ReplicateConfig KvConfig(bool same_node = false) {
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    cfg.prefer_alloc_in_same_node = same_node;
    cfg.data_type = ObjectDataType::KVCACHE;
    return cfg;
}

tl::expected<void, ErrorCode> FinishLocalPut(
    MasterService& svc, const UUID& writer, const std::string& key,
    ReplicaID id, bool commit, std::optional<uint64_t> cksum = std::nullopt) {
    auto res = svc.BatchFinishLocalDiskPut(writer,
                                           {LocalDiskObjectRef{key, id, cksum}},
                                           commit, TenantId::Default());
    EXPECT_EQ(res.size(), 1u);
    return res[0];
}

int64_t SsdUsedBytes(MasterService& svc, const UUID& writer) {
    return MasterServiceTestPeer::LocalSsdManager(svc)
        .GetUsage(writer)
        ->used_bytes;
}

void MountDirectSsd(MasterService& svc, const UUID& writer,
                    const std::string& ep = "w-ep:9000",
                    int64_t cap = 64 * 1024) {
    ASSERT_TRUE(svc.MountLocalDiskSegment(writer, true, ep));
    ASSERT_TRUE(svc.ReportSsdCapacity(writer, cap));
}

OffloadTaskItem MakeOffloadItem(const TenantId& tenant, std::string key,
                                int64_t size) {
    OffloadTaskItem item{};
    item.tenant_id = tenant.value();
    item.key = std::move(key);
    item.size = size;
    return item;
}

StorageObjectMetadata MakeOffloadMeta(int64_t size, std::string ep) {
    StorageObjectMetadata md{};
    md.data_size = size;
    md.transport_endpoint = std::move(ep);
    return md;
}

}  // namespace

TEST_F(MasterServiceSSDTest,
       DirectSsdRoutesKvWithoutDramAndHandlesDuplicateCommitRevoke) {
    auto svc = MakeDirectSsdService();
    const UUID writer = generate_uuid(), other = generate_uuid();
    MountDirectSsd(*svc, writer);
    const auto cfg = KvConfig(/*same_node=*/true);

    const auto t = TenantId::Default();
    auto s1 = svc->PutStart(writer, "kv_k1", t, 4096, cfg);
    ASSERT_TRUE(s1 && s1->size() == 1u && (*s1)[0].is_local_disk_replica());
    EXPECT_EQ((*s1)[0].get_local_disk_descriptor().client_id, writer);
    const ReplicaID id1 = (*s1)[0].id;

    EXPECT_EQ(svc->PutStart(other, "kv_k1", t, 4096, cfg).error(),
              ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(
        FinishLocalPut(*svc, writer, "kv_k1", id1 + 999, true, 0x12).error(),
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(FinishLocalPut(*svc, writer, "kv_k1", 0, true).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(FinishLocalPut(*svc, other, "kv_k1", id1, true).error(),
              ErrorCode::ILLEGAL_CLIENT);
    EXPECT_EQ(FinishLocalPut(*svc, writer, "kv_k1", id1 + 999, false).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_TRUE(svc->BatchFinishLocalDiskPut(writer, {}, true, t).empty());
    ASSERT_TRUE(FinishLocalPut(*svc, writer, "kv_k1", id1, true, 0xCAFEBABE));
    EXPECT_TRUE(FinishLocalPut(*svc, writer, "kv_k1", id1, true, 0xCAFEBABE));

    auto list = svc->GetReplicaList("kv_k1", t);
    ASSERT_TRUE(list && list->replicas.size() == 1u);
    EXPECT_EQ(list->object_checksum, 0xCAFEBABE);

    auto s2 = svc->PutStart(writer, "kv_k2", t, 8192, cfg);
    ASSERT_TRUE(s2);
    EXPECT_EQ(SsdUsedBytes(*svc, writer), 4096 + 8192);
    ASSERT_TRUE(FinishLocalPut(*svc, writer, "kv_k2", (*s2)[0].id, false));
    EXPECT_EQ(SsdUsedBytes(*svc, writer), 4096);

    // Soft locality hints (used by vLLM/vllm-ascend) must still route to
    // writer-local SSD under direct_ssd_mode.
    auto local_hint_cfg = cfg;
    local_hint_cfg.preferred_segment = "127.0.0.1:15000";
    local_hint_cfg.prefer_alloc_in_same_node = true;
    auto s_hint = svc->PutStart(writer, "kv_hint", t, 4096, local_hint_cfg);
    ASSERT_TRUE(s_hint && (*s_hint)[0].is_local_disk_replica());
    ASSERT_TRUE(
        FinishLocalPut(*svc, writer, "kv_hint", (*s_hint)[0].id, false));

    int idx = 0;
    for (auto bad : {cfg, cfg, cfg}) {
        if (idx == 0) bad.with_hard_pin = true;
        if (idx == 1) bad.replica_num = 2;
        if (idx == 2) bad.soft_pin_action = SoftPinAction::ENABLE;
        EXPECT_EQ(
            svc->PutStart(writer, "ex_" + std::to_string(idx++), t, 1024, bad)
                .error(),
            ErrorCode::NO_AVAILABLE_HANDLE);
    }

    // Duplicate PutStart on an in-flight PROCESSING COLD weight returns
    // REPLICA_IS_NOT_READY (unlike KV direct-SSD's OBJECT_ALREADY_EXISTS).
    const std::vector<WeightAffinityMappingEntry> layout{
        {"cold_dup_k", 4096, "a"}};
    auto imp = svc->BeginWeightImport({
        .identity = {"default", "t", "m", "r", 1},
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = 4096,
        .policy = WeightStoragePolicy{WeightResidencyState::COLD},
        .affinity_summary = {1, ComputeWeightAffinityMappingSha256(layout)},
        .payload_layout = layout,
    });
    ASSERT_TRUE(imp);
    ReplicateConfig wcfg;
    wcfg.data_type = ObjectDataType::WEIGHT;
    wcfg.group_ids = std::vector<std::string>{imp->manifest.payload_group_id};
    wcfg.residency_affinity_ids = std::vector<std::string>{"a"};
    auto c1 = svc->PutStart(writer, "cold_dup_k", t, 4096, wcfg);
    ASSERT_TRUE(c1 && (*c1)[0].is_local_disk_replica());
    auto c2 = svc->PutStart(writer, "cold_dup_k", t, 4096, wcfg);
    ASSERT_FALSE(c2);
    EXPECT_EQ(c2.error(), ErrorCode::REPLICA_IS_NOT_READY);
}

TEST_F(MasterServiceSSDTest,
       DirectSsdUnmountWindowBlocksReadsAndReclaimsStaleBeforeSweep) {
    auto svc = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    MountDirectSsd(*svc, writer);
    const auto cfg = KvConfig();

    const auto t = TenantId::Default();
    auto s_comp = svc->PutStart(writer, "k_comp", t, 4096, cfg);
    auto s_proc = svc->PutStart(writer, "k_proc", t, 4096, cfg);
    ASSERT_TRUE(s_comp && s_proc);
    const ReplicaID stale_id = (*s_proc)[0].id;
    ASSERT_TRUE(FinishLocalPut(*svc, writer, "k_comp", (*s_comp)[0].id, true));

    // Deregister WITHOUT sweep: reads see unavailable, PutEnd rejects, and
    // PutStart reclaims both COMPLETE and PROCESSING via CleanupStaleHandles.
    MasterServiceTestPeer(*svc).UnregisterLocalSsdClient(writer);
    EXPECT_FALSE(svc->GetReplicaList("k_comp", t));
    EXPECT_FALSE(svc->ExistKey("k_comp", t).value_or(true));
    EXPECT_EQ(svc->PutEnd(writer, "k_proc", t, ReplicaType::LOCAL_DISK).error(),
              ErrorCode::INVALID_WRITE);

    MountDirectSsd(*svc, writer, "w-ep:9001");
    EXPECT_EQ(SsdUsedBytes(*svc, writer), 0);
    auto r1 = svc->PutStart(writer, "k_comp", t, 4096, cfg);
    auto r2 = svc->PutStart(writer, "k_proc", t, 4096, cfg);
    ASSERT_TRUE(r1 && r2);
    EXPECT_NE((*r2)[0].id, stale_id);
    EXPECT_EQ(FinishLocalPut(*svc, writer, "k_proc", stale_id, true).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(SsdUsedBytes(*svc, writer), 8192);
}

TEST_F(MasterServiceSSDTest,
       DirectSsdLifecycleGuardsEvictionUpsertOffboardingRemountAndPromotion) {
    auto svc = MakeDirectSsdService(/*enable_oplog=*/false,
                                    /*promotion_on_hit=*/true);
    const UUID writer = generate_uuid();
    MountDirectSsd(*svc, writer);
    const auto cfg = KvConfig();
    const auto tenant = TenantId::Default();

    // 1. Bucket eviction and EvictDiskReplica must skip PROCESSING replicas.
    auto s_ev = svc->PutStart(writer, "k_ev", tenant, 4096, cfg);
    ASSERT_TRUE(s_ev);
    auto b_ev = svc->BatchEvictLocalDiskBuckets(
        writer, {tenant.MakeScopedKey("k_ev")}, {1});
    ASSERT_EQ(b_ev.size(), 1u);
    EXPECT_TRUE(b_ev[0]);
    EXPECT_TRUE(
        svc->EvictDiskReplica(writer, "k_ev", tenant, ReplicaType::LOCAL_DISK));
    ASSERT_TRUE(FinishLocalPut(*svc, writer, "k_ev", (*s_ev)[0].id, true));

    // 2. Zero-DRAM promotion skips pinning instead of queueing doomed tasks.
    EXPECT_EQ(MasterServiceTestPeer(*svc).TryPushPromotionQueue(
                  {tenant, "k_ev"}, /*record_candidate=*/false),
              PromotionQueueResult::kWatermarkRejected);
    EXPECT_EQ(MasterServiceTestPeer::PromotionInFlight(*svc).load(), 0u);

    // 3. UpsertStart excludes LOCAL_DISK from Case B and preserves key on
    //    0-DRAM failure (no stuck PROCESSING / data loss).
    EXPECT_EQ(svc->UpsertStart(writer, "k_ev", tenant, 4096, cfg).error(),
              ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(svc->GetReplicaList("k_ev", tenant));

    // 4. Offboarding immediately unregisters SSD and sweeps PROCESSING direct
    //    SSD replicas without stalling for put_start_release_timeout_sec.
    auto s_off = svc->PutStart(writer, "k_off", tenant, 4096, cfg);
    ASSERT_TRUE(s_off);
    auto retired =
        MasterServiceTestPeer::LocalSsdManager(*svc).GetMountState(writer);
    ASSERT_TRUE(retired && retired->owner_session);
    ClientOffboardingJob job{.client_id = writer,
                             .retired_session = retired->owner_session};
    EXPECT_TRUE(MasterServiceTestPeer(*svc).ProcessClientOffboardingJob(job));
    EXPECT_FALSE(
        MasterServiceTestPeer::LocalSsdManager(*svc).HasClient(writer));
    EXPECT_FALSE(svc->ExistKey("k_off", tenant).value_or(true));
}

TEST_F(MasterServiceSSDTest,
       DirectSsdFallbackWrongTypeGuardAndFastRemountOffloadRebind) {
    auto svc = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    MountMemoryAndLocalDisk(*svc, writer, "mixed-dram-node", 0x410000000);
    ASSERT_TRUE(svc->UnmountLocalDiskSegment(writer));
    ASSERT_TRUE(svc->MountLocalDiskSegment(writer, true, "w-ep:9000"));
    const auto cfg = KvConfig();
    const auto tenant = TenantId::Default();

    auto pre_cap = svc->PutStart(writer, "pre_cap", tenant, 4096, cfg);
    ASSERT_TRUE(pre_cap && (*pre_cap)[0].is_memory_replica());
    ASSERT_TRUE(svc->ReportSsdCapacity(writer, 64 * 1024));
    auto fits = svc->PutStart(writer, "fits", tenant, 4096, cfg);
    ASSERT_TRUE(fits && (*fits)[0].is_local_disk_replica());
    auto over = svc->PutStart(writer, "over", tenant, 128 * 1024, cfg);
    ASSERT_TRUE(over && (*over)[0].is_memory_replica());

    // Wrong-type PutEnd/PutRevoke and live-PROCESSING offload fail.
    EXPECT_EQ(svc->PutEnd(writer, "fits", tenant, ReplicaType::MEMORY).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(svc->PutEnd(writer, "fits", tenant, ReplicaType::ALL).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(
        svc->PutRevoke(writer, "fits", tenant, ReplicaType::MEMORY).error(),
        ErrorCode::INVALID_WRITE);
    auto md = MakeOffloadMeta(4096, "w-ep:9000");
    EXPECT_EQ(svc->NotifyOffloadSuccess(
                     writer, {MakeOffloadItem(tenant, "fits", 4096)}, {md})
                  .error(),
              ErrorCode::REPLICA_IS_NOT_READY);

    // Stage genuine committed DRAM+SSD key; verify pre-unmount GetReplicaList.
    auto dram_cfg = cfg;
    dram_cfg.with_hard_pin = true;
    auto d = svc->PutStart(writer, "rebind_k", tenant, 4096, dram_cfg);
    ASSERT_TRUE(d && (*d)[0].is_memory_replica());
    ASSERT_TRUE(svc->PutEnd(writer, "rebind_k", tenant, ReplicaType::MEMORY));
    ASSERT_TRUE(svc->NotifyOffloadSuccess(
        writer, {MakeOffloadItem(tenant, "rebind_k", 4096)}, {md}));
    auto pre = svc->GetReplicaList("rebind_k", tenant);
    ASSERT_TRUE(pre);
    EXPECT_TRUE(std::any_of(
        pre->replicas.begin(), pre->replicas.end(), [](const auto& r) {
            return r.is_local_disk_replica() &&
                   r.get_local_disk_descriptor().transport_endpoint ==
                       "w-ep:9000";
        }));

    // Fast unmount+remount before sweep: rebind both committed ("rebind_k")
    // and dead-PROCESSING ("fits"); delayed sweep keeps both and settles
    // is_processing == false.
    MasterServiceTestPeer(*svc).UnregisterLocalSsdClient(writer);
    MountDirectSsd(*svc, writer, "w-ep:9001");
    md.transport_endpoint = "w-ep:9001";
    ASSERT_TRUE(
        svc->NotifyOffloadSuccess(writer,
                                  {MakeOffloadItem(tenant, "rebind_k", 4096),
                                   MakeOffloadItem(tenant, "fits", 4096)},
                                  {md, md}));
    MasterServiceTestPeer(*svc).ClearLocalDiskHandlesOwnedBy(writer);
    for (const char* k : {"rebind_k", "fits"}) {
        auto list = svc->GetReplicaList(k, tenant);
        ASSERT_TRUE(list);
        EXPECT_TRUE(std::any_of(
            list->replicas.begin(), list->replicas.end(), [](const auto& r) {
                return r.is_local_disk_replica() &&
                       r.get_local_disk_descriptor().transport_endpoint ==
                           "w-ep:9001";
            }));
        auto rg = MasterServiceTestPeer::ReadObject(*svc, {tenant, k});
        ASSERT_TRUE(rg);
        EXPECT_FALSE(rg->state().is_processing);
    }
    EXPECT_EQ(SsdUsedBytes(*svc, writer), 8192);

    // OpLog-enabled Master disables direct_ssd_mode.
    auto oplog_svc = MakeDirectSsdService(/*enable_oplog=*/true);
    MountDirectSsd(*oplog_svc, writer);
    EXPECT_EQ(oplog_svc->PutStart(writer, "op_k", tenant, 4096, cfg).error(),
              ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST_F(MasterServiceSSDTest, DirectSsdBatchFinishLocalDiskPutLoopbackRpc) {
    InProcMasterConfig mcfg;
    mcfg.http_metadata_port = 0;
    mcfg.default_kv_lease_ttl = 0;
    mcfg.enable_offload = true;
    mcfg.direct_ssd_mode = true;
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(mcfg));

    const UUID writer = generate_uuid();
    MasterClient client(writer, nullptr, "default");
    ASSERT_EQ(client.Connect(master.master_address()), ErrorCode::OK);
    ASSERT_TRUE(client.MountLocalDiskSegment(writer, true, "rpc-ep:9000"));
    ASSERT_TRUE(client.ReportSsdCapacity(writer, 64 * 1024));

    const auto cfg = KvConfig();
    auto s_ok = client.PutStart("rpc_ok", {4096}, cfg);
    auto s_rev = client.PutStart("rpc_rev", {4096}, cfg);
    ASSERT_TRUE(s_ok && (*s_ok)[0].is_local_disk_replica());
    ASSERT_TRUE(s_rev && (*s_rev)[0].is_local_disk_replica());

    auto commit_res = client.BatchFinishLocalDiskPut(
        {LocalDiskObjectRef{"rpc_ok", (*s_ok)[0].id, 0xABCD},
         LocalDiskObjectRef{"rpc_ok", (*s_ok)[0].id + 99, std::nullopt}},
        /*commit=*/true);
    ASSERT_EQ(commit_res.size(), 2u);
    EXPECT_TRUE(commit_res[0].has_value());
    EXPECT_EQ(commit_res[1].error(), ErrorCode::INVALID_WRITE);
    auto got = client.GetReplicaList("rpc_ok");
    ASSERT_TRUE(got && got->replicas.size() == 1u);
    EXPECT_EQ(got->object_checksum, 0xABCD);

    auto revoke_res = client.BatchFinishLocalDiskPut(
        {LocalDiskObjectRef{"rpc_rev", (*s_rev)[0].id, std::nullopt}},
        /*commit=*/false);
    ASSERT_EQ(revoke_res.size(), 1u);
    EXPECT_TRUE(revoke_res[0].has_value());
    EXPECT_EQ(client.GetReplicaList("rpc_rev").error(),
              ErrorCode::OBJECT_NOT_FOUND);
    master.Stop();
}

TEST_F(MasterServiceSSDTest, DirectSsdConcurrentPutStartAndUnmountZeroDrift) {
    auto svc = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto cfg = KvConfig();
    const auto tenant = TenantId::Default();
    constexpr int kRounds = 64;
    constexpr int kKeysPerRound = 6;

    for (int round = 0; round < kRounds; ++round) {
        MountDirectSsd(*svc, writer, "race-ep:9000");
        auto mount =
            MasterServiceTestPeer::LocalSsdManager(*svc).GetMountState(writer);
        ASSERT_TRUE(mount);
        std::barrier sync(2);
        std::thread unmounter([&] {
            sync.arrive_and_wait();
            EXPECT_TRUE(svc->UnmountLocalDiskSegment(writer).has_value());
        });
        sync.arrive_and_wait();
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "race_" + std::to_string(round) + "_" + std::to_string(i);
            (void)svc->PutStart(writer, key, tenant, 4096, cfg);
        }
        unmounter.join();
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "race_" + std::to_string(round) + "_" + std::to_string(i);
            EXPECT_FALSE(MasterServiceTestPeer::ReadObject(*svc, {tenant, key})
                             .has_value());
        }
        EXPECT_EQ(mount->used_bytes.load(std::memory_order_relaxed), 0);
    }
}

TEST_F(MasterServiceSSDTest,
       DirectSsdMixedClusterFallsBackToDramOnShrinkSuspectedAndUnmount) {
    auto svc = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const UUID dram_peer = generate_uuid();
    MountMemoryAndLocalDisk(*svc, dram_peer, "mixed-fb-peer", 0x418000000);
    MountMemoryAndLocalDisk(*svc, writer, "mixed-fb-node", 0x420000000);
    ASSERT_TRUE(svc->UnmountLocalDiskSegment(writer));
    MountDirectSsd(*svc, writer, "fb-ep:9000", 64 * 1024);
    const auto cfg = KvConfig();
    const auto tenant = TenantId::Default();

    // 1. Capacity shrink below value_length falls back cleanly to DRAM.
    ASSERT_TRUE(svc->ReportSsdCapacity(writer, 2048));
    auto shrink_res = svc->PutStart(writer, "shrink_fb", tenant, 4096, cfg);
    ASSERT_TRUE(shrink_res && (*shrink_res)[0].is_memory_replica());

    // 2. SUSPECTED writer session falls back cleanly to DRAM.
    ASSERT_TRUE(svc->ReportSsdCapacity(writer, 64 * 1024));
    auto suspected_mount =
        MasterServiceTestPeer::LocalSsdManager(*svc).GetMountState(writer);
    auto writer_record = MasterServiceTestPeer(*svc).FindClientRecord(writer);
    ASSERT_TRUE(suspected_mount && writer_record);
    ASSERT_EQ(writer_record->Evaluate(
                  ClientLivenessRecord::Clock::now() + std::chrono::seconds(10),
                  std::chrono::seconds(1), std::chrono::hours(1)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto susp_res = svc->PutStart(writer, "suspected_fb", tenant, 4096, cfg);
    ASSERT_TRUE(susp_res && (*susp_res)[0].is_memory_replica());
    EXPECT_EQ(suspected_mount->used_bytes.load(std::memory_order_relaxed), 0);

    // 3. Concurrent unmount during PutStart never returns NO_AVAILABLE_HANDLE
    //    on a mixed DRAM+SSD cluster and leaves zero drift on raced mounts.
    const UUID racer = generate_uuid();
    MountMemoryAndLocalDisk(*svc, racer, "mixed-race-node", 0x430000000);
    ASSERT_TRUE(svc->UnmountLocalDiskSegment(racer));
    constexpr int kRounds = 64;
    constexpr int kKeysPerRound = 6;
    for (int round = 0; round < kRounds; ++round) {
        MountDirectSsd(*svc, racer, "race-fb-ep:9000", 64 * 1024);
        auto mount =
            MasterServiceTestPeer::LocalSsdManager(*svc).GetMountState(racer);
        ASSERT_TRUE(mount);
        std::barrier sync(2);
        std::thread unmounter([&] {
            sync.arrive_and_wait();
            EXPECT_TRUE(svc->UnmountLocalDiskSegment(racer).has_value());
        });
        sync.arrive_and_wait();
        std::vector<std::string> dram_keys;
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "mix_race_" + std::to_string(round) + "_" + std::to_string(i);
            auto put = svc->PutStart(racer, key, tenant, 4096, cfg);
            ASSERT_TRUE(put) << "unexpected error on mixed fallback: "
                             << toString(put.error());
            if ((*put)[0].is_memory_replica()) {
                dram_keys.push_back(key);
            }
        }
        unmounter.join();
        EXPECT_EQ(mount->used_bytes.load(std::memory_order_relaxed), 0);
        for (const auto& key : dram_keys) {
            auto rg = MasterServiceTestPeer::ReadObject(*svc, {tenant, key});
            ASSERT_TRUE(rg);
            EXPECT_TRUE(
                rg->metadata().HasReplica(&Replica::fn_is_memory_replica));
        }
    }

    // 4. Tenant DRAM quota is untouched by SSD writes and enforced on fallback.
    TenantQuotaPolicySnapshot snapshot;
    snapshot.tenant_quotas.emplace("ssd_fb_tenant", 4096);
    const auto policy_path =
        std::filesystem::temp_directory_path() /
        ("mooncake_direct_ssd_quota_" + std::to_string(::getpid()) + ".yaml");
    struct RemovePolicyFile {
        std::filesystem::path path;
        ~RemovePolicyFile() {
            std::error_code ec;
            std::filesystem::remove(path, ec);
        }
    } cleanup{policy_path};
    {
        std::ofstream out(policy_path);
        out << FormatTenantQuotaPolicyYaml(snapshot);
    }
    MasterServiceConfig qcfg;
    qcfg.offload_config.enable_offload = true;
    qcfg.direct_ssd_mode = true;
    qcfg.default_kv_lease_ttl = 0;
    qcfg.enable_multi_tenants = true;
    qcfg.tenant_quota_connector_type = "file";
    qcfg.tenant_quota_connector_uri = policy_path.string();
    MasterService qsvc(qcfg);
    const UUID qwriter = generate_uuid();
    MountMemoryAndLocalDisk(qsvc, qwriter, "quota-fb-node", 0x440000000);
    ASSERT_TRUE(qsvc.UnmountLocalDiskSegment(qwriter));
    MountDirectSsd(qsvc, qwriter, "quota-ep:9000", 64 * 1024);
    const TenantId qt("ssd_fb_tenant");

    auto q_ssd = qsvc.PutStart(qwriter, "q_ssd", qt, 4096, cfg);
    ASSERT_TRUE(q_ssd && (*q_ssd)[0].is_local_disk_replica());
    ASSERT_TRUE(qsvc.ReportSsdCapacity(qwriter, 2048));
    auto q_fb1 = qsvc.PutStart(qwriter, "q_fb1", qt, 4096, cfg);
    ASSERT_TRUE(q_fb1 && (*q_fb1)[0].is_memory_replica());
    auto q_fb2 = qsvc.PutStart(qwriter, "q_fb2", qt, 4096, cfg);
    ASSERT_FALSE(q_fb2);
    EXPECT_EQ(q_fb2.error(), ErrorCode::TENANT_QUOTA_EXCEEDED);
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
