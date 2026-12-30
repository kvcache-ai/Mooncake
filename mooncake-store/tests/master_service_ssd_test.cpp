#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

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
    master_config.put_start_discard_timeout_sec = 1;
    master_config.put_start_release_timeout_sec = 2;
    master_config.default_kv_lease_ttl = 500;
    std::unique_ptr<MasterService> service_(new MasterService(master_config));
    ASSERT_EQ(ErrorCode::OK, service_->Start());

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

    const auto wait_until_after = [&](std::chrono::milliseconds duration,
                                      bool protect_key) {
        const auto deadline = std::chrono::steady_clock::now() + duration;
        while (std::chrono::steady_clock::now() < deadline) {
            // Keep mounted segments alive.
            auto result = service_->Ping(client_id);
            EXPECT_TRUE(result.has_value());
            if (protect_key) {
                // Protect the key from eviction.
                auto get_result =
                    service_->GetReplicaList(key, TenantId::Default());
                EXPECT_TRUE(get_result.has_value());
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        auto result = service_->Ping(client_id);
        EXPECT_TRUE(result.has_value());
        if (protect_key) {
            auto get_result =
                service_->GetReplicaList(key, TenantId::Default());
            EXPECT_TRUE(get_result.has_value());
        }
    };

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

        // Wait until the put-start expired, with margin for the cleanup
        // check to observe the timeout.
        wait_until_after(
            std::chrono::seconds(master_config.put_start_discard_timeout_sec) +
                std::chrono::milliseconds(200),
            /*protect_key=*/true);

        // Put key again, should fail because the object has had an completed
        // replica.
        put_start_result = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        EXPECT_FALSE(put_start_result.has_value());
        EXPECT_EQ(put_start_result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);

        // Wait until the discarded replicas are released.
        wait_until_after(
            std::chrono::seconds(master_config.put_start_release_timeout_sec) +
                std::chrono::milliseconds(200),
            /*protect_key=*/true);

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

        // Wait for the key's lease to expire.
        wait_until_after(
            std::chrono::milliseconds(master_config.default_kv_lease_ttl) +
                std::chrono::milliseconds(200),
            /*protect_key=*/false);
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

// A master with a root file system appends a DISK replica to every allocation
// without being asked for one, so a parted write is refused for what the
// allocator produced rather than for what the request named. The refusal leaves
// no replica and no object behind.
TEST_F(MasterServiceSSDTest, PartedPutStartRefusesTheDiskReplicaASsdRootAdds) {
    auto service = CreateMasterServiceWithSSDFeat("/mnt/ssd");

    constexpr size_t kBaseAddr = 0x360000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "ssd_parted_refusal_segment";
    segment.base = kBaseAddr;
    segment.size = kSegmentSize;
    segment.te_endpoint = segment.name;
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());

    // The request asks for one memory replica and nothing else; the allocator
    // adds a DISK replica because root_fs_dir is set.
    ReplicateConfig config;
    config.replica_num = 1;

    const std::string parted_key = "parted_key_refused_on_ssd_root";
    auto refused = service->PutStart(client_id, parted_key, TenantId::Default(),
                                     1024, config, /*part_index=*/0,
                                     /*part_count=*/2);
    ASSERT_FALSE(refused.has_value()) << "a parted write must not hold a disk "
                                         "replica";
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, refused.error());

    // Neither the allocation nor the object survived the refusal.
    EXPECT_EQ(0u, MasterServiceTestPeer::GetPartCount(
                      *service, TenantId::Default(), parted_key));
    EXPECT_FALSE(MasterServiceTestPeer::GetReadable(
        *service, TenantId::Default(), parted_key));
    auto exists = service->ExistKey(parted_key, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(exists.value());
    auto listed =
        service->GetReplicaListForAdmin(parted_key, TenantId::Default());
    ASSERT_FALSE(listed.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, listed.error());

    // The same allocation backs an object of one part: what was refused is the
    // parted form, not the media the allocator chose.
    const std::string single_key = "single_part_key_on_ssd_root";
    auto started = service->PutStart(client_id, single_key, TenantId::Default(),
                                     1024, config);
    ASSERT_TRUE(started.has_value()) << toString(started.error());
    EXPECT_EQ(started->size(), 2u);  // the memory replica and the disk one
    ASSERT_TRUE(service
                    ->PutEnd(client_id, ObjectMeta{single_key, std::nullopt},
                             TenantId::Default(), ReplicaType::ALL)
                    .has_value());
    EXPECT_EQ(1u, MasterServiceTestPeer::GetPartCount(
                      *service, TenantId::Default(), single_key));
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

    // Reserve resolves mount state without taking unrelated session locks.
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
    MasterService& service, const UUID& writer, const std::string& key,
    ReplicaID reservation, bool commit,
    std::optional<uint64_t> checksum = std::nullopt) {
    auto results = service.BatchFinishLocalDiskPut(
        writer, {LocalDiskObjectRef{key, reservation, checksum}}, commit,
        TenantId::Default());
    EXPECT_EQ(results.size(), 1u);
    return results[0];
}

int64_t SsdUsedBytes(MasterService& service, const UUID& writer) {
    return MasterServiceTestPeer::LocalSsdManager(service)
        .GetUsage(writer)
        ->used_bytes;
}

void MountDirectSsd(MasterService& service, const UUID& writer,
                    const std::string& endpoint = "w-ep:9000",
                    int64_t capacity = 64 * 1024) {
    ASSERT_TRUE(service.MountLocalDiskSegment(writer, true, endpoint));
    ASSERT_TRUE(service.ReportSsdCapacity(writer, capacity));
}

tl::expected<void, ErrorCode> NotifyLocalDiskOffload(
    MasterService& service, const UUID& owner, const TenantId& tenant,
    const std::string& key, int64_t size, const std::string& endpoint) {
    OffloadTaskItem item{};
    item.tenant_id = tenant.value();
    item.key = key;
    item.size = size;
    StorageObjectMetadata metadata{};
    metadata.data_size = size;
    metadata.transport_endpoint = endpoint;
    return service.NotifyOffloadSuccess(owner, {item}, {metadata});
}

bool HasLocalDiskEndpoint(const std::vector<Replica::Descriptor>& replicas,
                          const std::string& endpoint) {
    return std::any_of(
        replicas.begin(), replicas.end(), [&](const Replica::Descriptor& rep) {
            return rep.is_local_disk_replica() &&
                   rep.get_local_disk_descriptor().transport_endpoint ==
                       endpoint;
        });
}

ReplicateConfig PrepareColdWeightConfig(MasterService& service,
                                        const std::string& key, uint64_t size) {
    const std::vector<WeightAffinityMappingEntry> layout{{key, size, "a"}};
    auto weight_import = service.BeginWeightImport({
        .identity = {"default", "t", "m", "r", 1},
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = size,
        .policy = WeightStoragePolicy{WeightResidencyState::COLD},
        .affinity_summary = {1, ComputeWeightAffinityMappingSha256(layout)},
        .payload_layout = layout,
    });
    EXPECT_TRUE(weight_import.has_value());
    ReplicateConfig cfg;
    cfg.data_type = ObjectDataType::WEIGHT;
    if (weight_import) {
        cfg.group_ids =
            std::vector<std::string>{weight_import->manifest.payload_group_id};
    }
    cfg.residency_affinity_ids = std::vector<std::string>{"a"};
    return cfg;
}

}  // namespace

TEST_F(MasterServiceSSDTest,
       DirectSsdRoutesKvWithoutDramAndHandlesDuplicateCommitRevoke) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const UUID other = generate_uuid();
    const auto tenant = TenantId::Default();
    MountDirectSsd(*service, writer);
    const auto kv_cfg = KvConfig(/*same_node=*/true);

    auto first_put = service->PutStart(writer, "kv_k1", tenant, 4096, kv_cfg);
    ASSERT_TRUE(first_put && first_put->size() == 1u &&
                (*first_put)[0].is_local_disk_replica());
    EXPECT_EQ((*first_put)[0].get_local_disk_descriptor().client_id, writer);
    const ReplicaID first_id = (*first_put)[0].id;

    EXPECT_EQ(service->PutStart(other, "kv_k1", tenant, 4096, kv_cfg).error(),
              ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(
        FinishLocalPut(*service, writer, "kv_k1", first_id + 999, true, 0x12)
            .error(),
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(FinishLocalPut(*service, writer, "kv_k1", 0, true).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(FinishLocalPut(*service, other, "kv_k1", first_id, true).error(),
              ErrorCode::ILLEGAL_CLIENT);
    EXPECT_EQ(FinishLocalPut(*service, writer, "kv_k1", first_id + 999, false)
                  .error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_TRUE(
        service->BatchFinishLocalDiskPut(writer, {}, true, tenant).empty());
    ASSERT_TRUE(
        FinishLocalPut(*service, writer, "kv_k1", first_id, true, 0xCAFEBABE));
    EXPECT_TRUE(
        FinishLocalPut(*service, writer, "kv_k1", first_id, true, 0xCAFEBABE));

    auto committed_list = service->GetReplicaList("kv_k1", tenant);
    ASSERT_TRUE(committed_list && committed_list->replicas.size() == 1u);
    EXPECT_EQ(committed_list->object_checksum, 0xCAFEBABE);

    auto revoked_put = service->PutStart(writer, "kv_k2", tenant, 8192, kv_cfg);
    ASSERT_TRUE(revoked_put);
    EXPECT_EQ(SsdUsedBytes(*service, writer), 4096 + 8192);
    ASSERT_TRUE(
        FinishLocalPut(*service, writer, "kv_k2", (*revoked_put)[0].id, false));
    EXPECT_EQ(SsdUsedBytes(*service, writer), 4096);

    auto locality_hint_cfg = kv_cfg;
    locality_hint_cfg.preferred_segment = "127.0.0.1:15000";
    locality_hint_cfg.prefer_alloc_in_same_node = true;
    auto hint_put =
        service->PutStart(writer, "kv_hint", tenant, 4096, locality_hint_cfg);
    ASSERT_TRUE(hint_put && (*hint_put)[0].is_local_disk_replica());
    ASSERT_TRUE(
        FinishLocalPut(*service, writer, "kv_hint", (*hint_put)[0].id, false));

    auto hard_pin_cfg = kv_cfg;
    hard_pin_cfg.with_hard_pin = true;
    EXPECT_EQ(
        service->PutStart(writer, "ex_hard_pin", tenant, 1024, hard_pin_cfg)
            .error(),
        ErrorCode::NO_AVAILABLE_HANDLE);

    auto multi_replica_cfg = kv_cfg;
    multi_replica_cfg.replica_num = 2;
    EXPECT_EQ(
        service->PutStart(writer, "ex_rep2", tenant, 1024, multi_replica_cfg)
            .error(),
        ErrorCode::NO_AVAILABLE_HANDLE);

    auto soft_pin_cfg = kv_cfg;
    soft_pin_cfg.soft_pin_action = SoftPinAction::ENABLE;
    EXPECT_EQ(
        service->PutStart(writer, "ex_soft_pin", tenant, 1024, soft_pin_cfg)
            .error(),
        ErrorCode::NO_AVAILABLE_HANDLE);

    const auto cold_weight_cfg =
        PrepareColdWeightConfig(*service, "cold_dup_k", 4096);
    auto cold_first =
        service->PutStart(writer, "cold_dup_k", tenant, 4096, cold_weight_cfg);
    ASSERT_TRUE(cold_first && (*cold_first)[0].is_local_disk_replica());
    auto cold_duplicate =
        service->PutStart(writer, "cold_dup_k", tenant, 4096, cold_weight_cfg);
    ASSERT_FALSE(cold_duplicate);
    EXPECT_EQ(cold_duplicate.error(), ErrorCode::REPLICA_IS_NOT_READY);
}

TEST_F(MasterServiceSSDTest,
       DirectSsdUnmountWindowBlocksReadsAndReclaimsStaleBeforeSweep) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto tenant = TenantId::Default();
    MountDirectSsd(*service, writer);
    const auto kv_cfg = KvConfig();

    auto complete_put =
        service->PutStart(writer, "k_comp", tenant, 4096, kv_cfg);
    auto processing_put =
        service->PutStart(writer, "k_proc", tenant, 4096, kv_cfg);
    ASSERT_TRUE(complete_put && processing_put);
    const ReplicaID stale_id = (*processing_put)[0].id;
    ASSERT_TRUE(FinishLocalPut(*service, writer, "k_comp",
                               (*complete_put)[0].id, true));

    MasterServiceTestPeer(*service).UnregisterLocalSsdClient(writer);
    EXPECT_FALSE(service->GetReplicaList("k_comp", tenant));
    EXPECT_FALSE(service->ExistKey("k_comp", tenant).value_or(true));
    EXPECT_EQ(service->PutEnd(writer, "k_proc", tenant, ReplicaType::LOCAL_DISK)
                  .error(),
              ErrorCode::INVALID_WRITE);

    MountDirectSsd(*service, writer, "w-ep:9001");
    EXPECT_EQ(SsdUsedBytes(*service, writer), 0);
    auto rebuilt_complete =
        service->PutStart(writer, "k_comp", tenant, 4096, kv_cfg);
    auto rebuilt_processing =
        service->PutStart(writer, "k_proc", tenant, 4096, kv_cfg);
    ASSERT_TRUE(rebuilt_complete && rebuilt_processing);
    EXPECT_NE((*rebuilt_processing)[0].id, stale_id);
    EXPECT_EQ(
        FinishLocalPut(*service, writer, "k_proc", stale_id, true).error(),
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(SsdUsedBytes(*service, writer), 8192);
}

TEST_F(MasterServiceSSDTest,
       DirectSsdLifecycleGuardsEvictionUpsertOffboardingRemountAndPromotion) {
    auto service = MakeDirectSsdService(/*enable_oplog=*/false,
                                        /*promotion_on_hit=*/true);
    const UUID writer = generate_uuid();
    const auto tenant = TenantId::Default();
    MountDirectSsd(*service, writer);
    const auto kv_cfg = KvConfig();

    auto pending_put = service->PutStart(writer, "k_ev", tenant, 4096, kv_cfg);
    ASSERT_TRUE(pending_put);
    auto bucket_evict = service->BatchEvictLocalDiskBuckets(
        writer, {tenant.MakeScopedKey("k_ev")}, {1});
    ASSERT_EQ(bucket_evict.size(), 1u);
    EXPECT_TRUE(bucket_evict[0]);
    EXPECT_TRUE(service->EvictDiskReplica(writer, "k_ev", tenant,
                                          ReplicaType::LOCAL_DISK));
    ASSERT_TRUE(
        FinishLocalPut(*service, writer, "k_ev", (*pending_put)[0].id, true));

    EXPECT_EQ(MasterServiceTestPeer(*service).TryPushPromotionQueue(
                  {tenant, "k_ev"}, /*record_candidate=*/false),
              PromotionQueueResult::kWatermarkRejected);
    EXPECT_EQ(MasterServiceTestPeer::PromotionInFlight(*service).load(), 0u);

    EXPECT_EQ(
        service->UpsertStart(writer, "k_ev", tenant, 4096, kv_cfg).error(),
        ErrorCode::NO_AVAILABLE_HANDLE);
    ASSERT_TRUE(service->GetReplicaList("k_ev", tenant));

    auto offboard_put =
        service->PutStart(writer, "k_off", tenant, 4096, kv_cfg);
    ASSERT_TRUE(offboard_put);
    auto mount_state =
        MasterServiceTestPeer::LocalSsdManager(*service).GetMountState(writer);
    ASSERT_TRUE(mount_state && mount_state->owner_session);
    ClientOffboardingJob job{.client_id = writer,
                             .retired_session = mount_state->owner_session};
    EXPECT_TRUE(
        MasterServiceTestPeer(*service).ProcessClientOffboardingJob(job));
    EXPECT_FALSE(
        MasterServiceTestPeer::LocalSsdManager(*service).HasClient(writer));
    EXPECT_FALSE(service->ExistKey("k_off", tenant).value_or(true));
}

TEST_F(MasterServiceSSDTest,
       DirectSsdFallbackWrongTypeGuardAndFastRemountOffloadRebind) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto tenant = TenantId::Default();
    MountMemoryAndLocalDisk(*service, writer, "mixed-dram-node", 0x410000000);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(writer));
    ASSERT_TRUE(service->MountLocalDiskSegment(writer, true, "w-ep:9000"));
    const auto kv_cfg = KvConfig();

    auto pre_cap_put =
        service->PutStart(writer, "pre_cap", tenant, 4096, kv_cfg);
    ASSERT_TRUE(pre_cap_put && (*pre_cap_put)[0].is_memory_replica());
    ASSERT_TRUE(service->ReportSsdCapacity(writer, 64 * 1024));
    auto fits_put = service->PutStart(writer, "fits", tenant, 4096, kv_cfg);
    ASSERT_TRUE(fits_put && (*fits_put)[0].is_local_disk_replica());
    auto oversize_put =
        service->PutStart(writer, "over", tenant, 128 * 1024, kv_cfg);
    ASSERT_TRUE(oversize_put && (*oversize_put)[0].is_memory_replica());

    EXPECT_EQ(
        service->PutEnd(writer, "fits", tenant, ReplicaType::MEMORY).error(),
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(service->PutEnd(writer, "fits", tenant, ReplicaType::ALL).error(),
              ErrorCode::INVALID_WRITE);
    EXPECT_EQ(
        service->PutRevoke(writer, "fits", tenant, ReplicaType::MEMORY).error(),
        ErrorCode::INVALID_WRITE);
    EXPECT_EQ(NotifyLocalDiskOffload(*service, writer, tenant, "fits", 4096,
                                     "w-ep:9000")
                  .error(),
              ErrorCode::REPLICA_IS_NOT_READY);

    auto dram_cfg = kv_cfg;
    dram_cfg.with_hard_pin = true;
    auto dram_put =
        service->PutStart(writer, "rebind_k", tenant, 4096, dram_cfg);
    ASSERT_TRUE(dram_put && (*dram_put)[0].is_memory_replica());
    ASSERT_TRUE(
        service->PutEnd(writer, "rebind_k", tenant, ReplicaType::MEMORY));
    ASSERT_TRUE(NotifyLocalDiskOffload(*service, writer, tenant, "rebind_k",
                                       4096, "w-ep:9000"));
    auto pre_remount = service->GetReplicaList("rebind_k", tenant);
    ASSERT_TRUE(pre_remount);
    EXPECT_TRUE(HasLocalDiskEndpoint(pre_remount->replicas, "w-ep:9000"));

    MasterServiceTestPeer(*service).UnregisterLocalSsdClient(writer);
    MountDirectSsd(*service, writer, "w-ep:9001");
    ASSERT_TRUE(NotifyLocalDiskOffload(*service, writer, tenant, "rebind_k",
                                       4096, "w-ep:9001"));
    ASSERT_TRUE(NotifyLocalDiskOffload(*service, writer, tenant, "fits", 4096,
                                       "w-ep:9001"));
    MasterServiceTestPeer(*service).ClearLocalDiskHandlesOwnedBy(writer);
    for (const char* key : {"rebind_k", "fits"}) {
        auto list = service->GetReplicaList(key, tenant);
        ASSERT_TRUE(list);
        EXPECT_TRUE(HasLocalDiskEndpoint(list->replicas, "w-ep:9001"));
        auto object_guard =
            MasterServiceTestPeer::ReadObject(*service, {tenant, key});
        ASSERT_TRUE(object_guard);
        EXPECT_FALSE(object_guard->metadata().HasWriteInFlight());
    }
    EXPECT_EQ(SsdUsedBytes(*service, writer), 8192);

    auto oplog_service = MakeDirectSsdService(/*enable_oplog=*/true);
    MountDirectSsd(*oplog_service, writer);
    EXPECT_EQ(
        oplog_service->PutStart(writer, "op_k", tenant, 4096, kv_cfg).error(),
        ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST_F(MasterServiceSSDTest, DirectSsdBatchFinishLocalDiskPutLoopbackRpc) {
    InProcMasterConfig master_cfg;
    master_cfg.http_metadata_port = 0;
    master_cfg.default_kv_lease_ttl = 0;
    master_cfg.enable_offload = true;
    master_cfg.direct_ssd_mode = true;
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(master_cfg));

    const UUID writer = generate_uuid();
    MasterClient client(writer, nullptr, "default");
    ASSERT_EQ(client.Connect(master.master_address()), ErrorCode::OK);
    ASSERT_TRUE(client.MountLocalDiskSegment(writer, true, "rpc-ep:9000"));
    ASSERT_TRUE(client.ReportSsdCapacity(writer, 64 * 1024));

    const auto kv_cfg = KvConfig();
    auto commit_put = client.PutStart("rpc_ok", {4096}, kv_cfg);
    auto revoke_put = client.PutStart("rpc_rev", {4096}, kv_cfg);
    ASSERT_TRUE(commit_put && (*commit_put)[0].is_local_disk_replica());
    ASSERT_TRUE(revoke_put && (*revoke_put)[0].is_local_disk_replica());

    auto commit_res = client.BatchFinishLocalDiskPut(
        {LocalDiskObjectRef{"rpc_ok", (*commit_put)[0].id, 0xABCD},
         LocalDiskObjectRef{"rpc_ok", (*commit_put)[0].id + 99, std::nullopt}},
        /*commit=*/true);
    ASSERT_EQ(commit_res.size(), 2u);
    EXPECT_TRUE(commit_res[0].has_value());
    EXPECT_EQ(commit_res[1].error(), ErrorCode::INVALID_WRITE);
    auto committed = client.GetReplicaList("rpc_ok");
    ASSERT_TRUE(committed && committed->replicas.size() == 1u);
    EXPECT_EQ(committed->object_checksum, 0xABCD);

    auto revoke_res = client.BatchFinishLocalDiskPut(
        {LocalDiskObjectRef{"rpc_rev", (*revoke_put)[0].id, std::nullopt}},
        /*commit=*/false);
    ASSERT_EQ(revoke_res.size(), 1u);
    EXPECT_TRUE(revoke_res[0].has_value());
    EXPECT_EQ(client.GetReplicaList("rpc_rev").error(),
              ErrorCode::OBJECT_NOT_FOUND);
    master.Stop();
}

TEST_F(MasterServiceSSDTest, DirectSsdConcurrentPutStartAndUnmountZeroDrift) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto kv_cfg = KvConfig();
    const auto tenant = TenantId::Default();
    constexpr int kRounds = 64;
    constexpr int kKeysPerRound = 6;

    for (int round = 0; round < kRounds; ++round) {
        MountDirectSsd(*service, writer, "race-ep:9000");
        auto mount =
            MasterServiceTestPeer::LocalSsdManager(*service).GetMountState(
                writer);
        ASSERT_TRUE(mount);
        std::barrier sync(2);
        std::thread unmounter([&] {
            sync.arrive_and_wait();
            EXPECT_TRUE(service->UnmountLocalDiskSegment(writer).has_value());
        });
        sync.arrive_and_wait();
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "race_" + std::to_string(round) + "_" + std::to_string(i);
            (void)service->PutStart(writer, key, tenant, 4096, kv_cfg);
        }
        unmounter.join();
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "race_" + std::to_string(round) + "_" + std::to_string(i);
            EXPECT_FALSE(
                MasterServiceTestPeer::ReadObject(*service, {tenant, key})
                    .has_value());
        }
        EXPECT_EQ(mount->used_bytes.load(std::memory_order_relaxed), 0);
    }
}

TEST_F(MasterServiceSSDTest,
       DirectSsdMixedClusterFallsBackToDramOnShrinkSuspectedAndUnmount) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const UUID dram_peer = generate_uuid();
    const auto kv_cfg = KvConfig();
    const auto tenant = TenantId::Default();
    MountMemoryAndLocalDisk(*service, dram_peer, "mixed-fb-peer", 0x418000000);
    MountMemoryAndLocalDisk(*service, writer, "mixed-fb-node", 0x420000000);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(writer));
    MountDirectSsd(*service, writer, "fb-ep:9000", 64 * 1024);

    ASSERT_TRUE(service->ReportSsdCapacity(writer, 2048));
    auto shrink_put =
        service->PutStart(writer, "shrink_fb", tenant, 4096, kv_cfg);
    ASSERT_TRUE(shrink_put && (*shrink_put)[0].is_memory_replica());

    ASSERT_TRUE(service->ReportSsdCapacity(writer, 64 * 1024));
    auto suspected_mount =
        MasterServiceTestPeer::LocalSsdManager(*service).GetMountState(writer);
    auto writer_record =
        MasterServiceTestPeer(*service).FindClientRecord(writer);
    ASSERT_TRUE(suspected_mount && writer_record);
    ASSERT_EQ(writer_record->Evaluate(
                  ClientLivenessRecord::Clock::now() + std::chrono::seconds(10),
                  std::chrono::seconds(1), std::chrono::hours(1)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto suspected_put =
        service->PutStart(writer, "suspected_fb", tenant, 4096, kv_cfg);
    ASSERT_TRUE(suspected_put && (*suspected_put)[0].is_memory_replica());
    EXPECT_EQ(suspected_mount->used_bytes.load(std::memory_order_relaxed), 0);

    const UUID racer = generate_uuid();
    MountMemoryAndLocalDisk(*service, racer, "mixed-race-node", 0x430000000);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(racer));
    constexpr int kRounds = 64;
    constexpr int kKeysPerRound = 6;
    for (int round = 0; round < kRounds; ++round) {
        MountDirectSsd(*service, racer, "race-fb-ep:9000", 64 * 1024);
        auto mount =
            MasterServiceTestPeer::LocalSsdManager(*service).GetMountState(
                racer);
        ASSERT_TRUE(mount);
        std::barrier sync(2);
        std::thread unmounter([&] {
            sync.arrive_and_wait();
            EXPECT_TRUE(service->UnmountLocalDiskSegment(racer).has_value());
        });
        sync.arrive_and_wait();
        std::vector<std::string> dram_keys;
        for (int i = 0; i < kKeysPerRound; ++i) {
            const std::string key =
                "mix_race_" + std::to_string(round) + "_" + std::to_string(i);
            auto put = service->PutStart(racer, key, tenant, 4096, kv_cfg);
            ASSERT_TRUE(put) << "unexpected error on mixed fallback: "
                             << toString(put.error());
            if ((*put)[0].is_memory_replica()) {
                dram_keys.push_back(key);
            }
        }
        unmounter.join();
        EXPECT_EQ(mount->used_bytes.load(std::memory_order_relaxed), 0);
        for (const auto& key : dram_keys) {
            auto object_guard =
                MasterServiceTestPeer::ReadObject(*service, {tenant, key});
            ASSERT_TRUE(object_guard);
            EXPECT_TRUE(object_guard->metadata().HasReplica(
                &Replica::fn_is_memory_replica));
        }
    }
}

TEST_F(MasterServiceSSDTest,
       DirectSsdLeavesTenantDramQuotaUntouchedUntilFallback) {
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

    MasterServiceConfig quota_cfg;
    quota_cfg.offload_config.enable_offload = true;
    quota_cfg.direct_ssd_mode = true;
    quota_cfg.default_kv_lease_ttl = 0;
    quota_cfg.enable_multi_tenants = true;
    quota_cfg.tenant_quota_connector_type = "file";
    quota_cfg.tenant_quota_connector_uri = policy_path.string();
    MasterService service(quota_cfg);

    const UUID writer = generate_uuid();
    const TenantId tenant("ssd_fb_tenant");
    const auto kv_cfg = KvConfig();
    MountMemoryAndLocalDisk(service, writer, "quota-fb-node", 0x440000000);
    ASSERT_TRUE(service.UnmountLocalDiskSegment(writer));
    MountDirectSsd(service, writer, "quota-ep:9000", 64 * 1024);

    auto ssd_put = service.PutStart(writer, "q_ssd", tenant, 4096, kv_cfg);
    ASSERT_TRUE(ssd_put && (*ssd_put)[0].is_local_disk_replica());
    ASSERT_TRUE(service.ReportSsdCapacity(writer, 2048));
    auto first_fallback =
        service.PutStart(writer, "q_fb1", tenant, 4096, kv_cfg);
    ASSERT_TRUE(first_fallback && (*first_fallback)[0].is_memory_replica());
    auto second_fallback =
        service.PutStart(writer, "q_fb2", tenant, 4096, kv_cfg);
    ASSERT_FALSE(second_fallback);
    EXPECT_EQ(second_fallback.error(), ErrorCode::TENANT_QUOTA_EXCEEDED);
}

TEST_F(MasterServiceSSDTest,
       EqualLengthUpsertMixedMemoryLocalDiskPreservesObjectOnFullDram) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.direct_ssd_mode = false;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);

    const UUID owner = generate_uuid();
    const auto tenant = TenantId::Default();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "small_dram_upsert";
    segment.base = 0x450000000;
    segment.size = 16 * 1024 * 1024;
    segment.te_endpoint = segment.name;
    ASSERT_TRUE(service.MountSegment(segment, owner).has_value());
    MountDirectSsd(service, owner, "mix-upsert-ep:9000", 64 * 1024 * 1024);

    constexpr uint64_t kObjectSize = 4 * 1024 * 1024;
    ReplicateConfig pinned_cfg;
    pinned_cfg.replica_num = 1;
    pinned_cfg.with_hard_pin = true;
    ASSERT_TRUE(
        service.PutStart(owner, "k_mix", tenant, kObjectSize, pinned_cfg));
    ASSERT_TRUE(service.PutEnd(owner, "k_mix", tenant, ReplicaType::MEMORY));
    ASSERT_TRUE(NotifyLocalDiskOffload(service, owner, tenant, "k_mix",
                                       kObjectSize, "mix-upsert-ep:9000"));

    ReplicateConfig plain_cfg;
    plain_cfg.replica_num = 1;
    for (int i = 0; i < 16; ++i) {
        const std::string filler = "filler_" + std::to_string(i);
        auto res =
            service.PutStart(owner, filler, tenant, kObjectSize, plain_cfg);
        if (!res) {
            ASSERT_EQ(res.error(), ErrorCode::NO_AVAILABLE_HANDLE);
            break;
        }
        ASSERT_TRUE(service.PutEnd(owner, filler, tenant, ReplicaType::MEMORY));
    }
    ASSERT_EQ(
        service.PutStart(owner, "probe_full", tenant, kObjectSize, plain_cfg)
            .error(),
        ErrorCode::NO_AVAILABLE_HANDLE);

    auto upsert =
        service.UpsertStart(owner, "k_mix", tenant, kObjectSize, plain_cfg);
    ASSERT_FALSE(upsert.has_value());
    EXPECT_EQ(upsert.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    auto list = service.GetReplicaList("k_mix", tenant);
    ASSERT_TRUE(list.has_value());
    EXPECT_TRUE(
        std::any_of(list->replicas.begin(), list->replicas.end(),
                    [](const auto& r) { return r.is_memory_replica(); }));
    EXPECT_TRUE(
        std::any_of(list->replicas.begin(), list->replicas.end(),
                    [](const auto& r) { return r.is_local_disk_replica(); }));
    auto object_guard =
        MasterServiceTestPeer::ReadObject(service, {tenant, "k_mix"});
    ASSERT_TRUE(object_guard);
    EXPECT_TRUE(object_guard->metadata().IsHardPinned());
    EXPECT_EQ(object_guard->metadata().TotalLength(), kObjectSize);
}

TEST_F(MasterServiceSSDTest,
       FastRemountLocalDiskHandlesChangedSizeAndRejectsLiveMismatch) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto tenant = TenantId::Default();
    MountMemoryAndLocalDisk(*service, writer, "remount-size-dram", 0x460000000);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(writer));
    MountDirectSsd(*service, writer, "rs-ep:9000", 64 * 1024);

    auto disk_only_put =
        service->PutStart(writer, "remount_grow", tenant, 4096, KvConfig());
    ASSERT_TRUE(disk_only_put && (*disk_only_put)[0].is_local_disk_replica());
    ASSERT_TRUE(FinishLocalPut(*service, writer, "remount_grow",
                               (*disk_only_put)[0].id, true));

    ReplicateConfig dram_cfg = KvConfig();
    dram_cfg.with_hard_pin = true;
    auto mixed_put =
        service->PutStart(writer, "live_mem_key", tenant, 4096, dram_cfg);
    ASSERT_TRUE(mixed_put && (*mixed_put)[0].is_memory_replica());
    ASSERT_TRUE(
        service->PutEnd(writer, "live_mem_key", tenant, ReplicaType::MEMORY));
    ASSERT_TRUE(NotifyLocalDiskOffload(*service, writer, tenant, "live_mem_key",
                                       4096, "rs-ep:9000"));

    MasterServiceTestPeer(*service).UnregisterLocalSsdClient(writer);
    MountDirectSsd(*service, writer, "rs-ep:9001", 64 * 1024);

    ASSERT_TRUE(NotifyLocalDiskOffload(*service, writer, tenant, "remount_grow",
                                       8192, "rs-ep:9001"));
    {
        auto object_guard = MasterServiceTestPeer::ReadObject(
            *service, {tenant, "remount_grow"});
        ASSERT_TRUE(object_guard);
        EXPECT_EQ(object_guard->metadata().TotalLength(), 8192u);
        EXPECT_FALSE(object_guard->metadata().HasWriteInFlight());
    }
    auto grown_list = service->GetReplicaList("remount_grow", tenant);
    ASSERT_TRUE(grown_list && grown_list->replicas.size() == 1u);
    EXPECT_EQ(grown_list->replicas[0].get_local_disk_descriptor().object_size,
              8192u);
    EXPECT_EQ(SsdUsedBytes(*service, writer), 8192);

    auto mixed_mismatch = NotifyLocalDiskOffload(
        *service, writer, tenant, "live_mem_key", 8192, "rs-ep:9001");
    ASSERT_FALSE(mixed_mismatch.has_value());
    EXPECT_EQ(mixed_mismatch.error(), ErrorCode::INVALID_PARAMS);
    {
        auto object_guard = MasterServiceTestPeer::ReadObject(
            *service, {tenant, "live_mem_key"});
        ASSERT_TRUE(object_guard);
        EXPECT_EQ(object_guard->metadata().TotalLength(), 4096u);
        EXPECT_TRUE(object_guard->metadata().HasReplica(
            &Replica::fn_is_memory_replica));
    }
    EXPECT_EQ(SsdUsedBytes(*service, writer), 8192);

    auto live_disk_mismatch = NotifyLocalDiskOffload(
        *service, writer, tenant, "remount_grow", 12288, "rs-ep:9001");
    ASSERT_FALSE(live_disk_mismatch.has_value());
    EXPECT_EQ(live_disk_mismatch.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(SsdUsedBytes(*service, writer), 8192);
}

TEST_F(MasterServiceSSDTest,
       DirectSsdValidatesPlacementParamsBeforeLocalDiskReserve) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto tenant = TenantId::Default();
    MountDirectSsd(*service, writer, "place-ep:9000", 64 * 1024);

    ReplicateConfig empty_domain = KvConfig();
    empty_domain.fabric_domain = "";
    auto empty_domain_put =
        service->PutStart(writer, "bad_dom", tenant, 4096, empty_domain);
    ASSERT_FALSE(empty_domain_put.has_value());
    EXPECT_EQ(empty_domain_put.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(SsdUsedBytes(*service, writer), 0);
    EXPECT_FALSE(service->ExistKey("bad_dom", tenant).value_or(true));

    ReplicateConfig conflict = KvConfig();
    conflict.fabric_domain = "dom-1";
    conflict.requester_placement = PhysicalPlacement{"dom-2", "r1", "t1", 1};
    auto conflict_put =
        service->PutStart(writer, "bad_conflict", tenant, 4096, conflict);
    ASSERT_FALSE(conflict_put.has_value());
    EXPECT_EQ(conflict_put.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(SsdUsedBytes(*service, writer), 0);
    EXPECT_FALSE(service->ExistKey("bad_conflict", tenant).value_or(true));

    auto ok_put =
        service->PutStart(writer, "good_ssd", tenant, 4096, KvConfig());
    ASSERT_TRUE(ok_put && (*ok_put)[0].is_local_disk_replica());
    EXPECT_EQ(SsdUsedBytes(*service, writer), 4096);
}

TEST_F(MasterServiceSSDTest, DirectSsdSkipsMultiPartPutAndUsesMemory) {
    auto service = MakeDirectSsdService();
    const UUID writer = generate_uuid();
    const auto tenant = TenantId::Default();
    MountDirectSsd(*service, writer, "mp-ssd-ep:9000", 64 * 1024);

    // Mount a DRAM segment so multi-part puts allocate on memory instead of
    // Direct SSD.
    Segment seg;
    seg.id = generate_uuid();
    seg.name = "mp_dram_seg";
    seg.base = 0x50000000;
    seg.size = 16 * 1024 * 1024;
    ASSERT_TRUE(service->MountSegment(seg, writer).has_value());

    const auto kv_cfg = KvConfig();
    auto p0 = service->PutStart(writer, "mp_key", tenant, 4096, kv_cfg,
                                /*part_index=*/0, /*part_count=*/2);
    ASSERT_TRUE(p0.has_value());
    ASSERT_EQ(p0->size(), 1u);
    EXPECT_TRUE((*p0)[0].is_memory_replica());
    EXPECT_EQ(SsdUsedBytes(*service, writer), 0);

    auto p1 = service->PutStart(writer, "mp_key", tenant, 4096, kv_cfg,
                                /*part_index=*/1, /*part_count=*/2);
    ASSERT_TRUE(p1.has_value());
    ASSERT_EQ(p1->size(), 1u);
    EXPECT_TRUE((*p1)[0].is_memory_replica());
    EXPECT_EQ(SsdUsedBytes(*service, writer), 0);
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
