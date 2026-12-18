#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "types.h"

namespace mooncake::test {

class OffloadOnEvictTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OffloadOnEvictTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;

    Segment MakeSegment(std::string name, size_t base, size_t size) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        return segment;
    }

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    MountedSegmentContext PrepareSegment(MasterService& service,
                                         std::string name, size_t base,
                                         size_t size) const {
        Segment segment = MakeSegment(std::move(name), base, size);
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    // Put an object and complete it.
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

    // Drain the offload queue via OffloadObjectHeartbeat.
    std::unordered_map<std::string, int64_t> DrainOffloadQueue(
        MasterService& service, const UUID& client_id) {
        auto res = service.OffloadObjectHeartbeat(client_id, true);
        if (!res) {
            ADD_FAILURE() << "OffloadObjectHeartbeat failed: "
                          << toString(res.error());
            return {};
        }
        std::unordered_map<std::string, int64_t> queued;
        for (const auto& task : res.value()) {
            queued[task.key] = task.size;
        }
        return queued;
    }
};

TEST_F(OffloadOnEvictTest, DefaultAdmitsFirstWriteOrEviction) {
    for (const bool on_evict : {false, true}) {
        SCOPED_TRACE(on_evict);
        MasterServiceConfig config;
        config.offload_config.enable_offload = true;
        config.offload_config.offload_on_evict = on_evict;
        config.default_kv_lease_ttl = 0;
        MasterService service(config);
        MasterServiceTestPeer peer(service);
        peer.StopEvictionThreadForTesting();
        const auto client =
            PrepareSegment(service, "default", kDefaultSegmentBase, 16 << 20)
                .client_id;
        ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
        PutObject(service, client, "first");
        if (on_evict) {
            EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
            peer.RunBatchEvictForTesting(1.0, 1.0);
        }
        EXPECT_TRUE(DrainOffloadQueue(service, client).contains("first"));
    }
}

TEST_F(OffloadOnEvictTest, DirectConfigClampsToSketchRange) {
    for (const auto threshold : {0u, 256u}) {
        SCOPED_TRACE(threshold);
        MasterServiceConfig config;
        config.offload_config.enable_offload = true;
        config.offload_config.offload_admission_threshold = threshold;
        MasterService service(config);
        const auto client =
            PrepareSegment(service, "clamp", kDefaultSegmentBase, 16 << 20)
                .client_id;
        ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
        PutObject(service, client, "key");
        if (threshold > 255) {
            for (int count = 2; count < 255; ++count) {
                ASSERT_TRUE(service.GetReplicaList("key", TenantId::Default()));
            }
            EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
            ASSERT_TRUE(service.GetReplicaList("key", TenantId::Default()));
        }
        EXPECT_TRUE(DrainOffloadQueue(service, client).contains("key"));
    }
}

TEST_F(OffloadOnEvictTest, EagerAdmissionCountsOnlyClientGets) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_admission_threshold = 2;
    MasterService service(config);
    const auto client =
        PrepareSegment(service, "eager", kDefaultSegmentBase, 16 << 20)
            .client_id;
    ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
    const auto tenant = TenantId::Default();
    const std::vector<std::string> keys{"c1", "c2"};
    for (const auto& exists : service.BatchExistKey(keys, tenant)) {
        ASSERT_TRUE(exists);
        EXPECT_FALSE(*exists);
    }
    for (const auto& key : keys) {
        PutObject(service, client, key);
        ASSERT_TRUE(service.PutEnd(client, key, tenant, ReplicaType::MEMORY));
        ASSERT_TRUE(service.ExistKey(key, tenant));
        ASSERT_TRUE(service.ProbeKey(key, tenant));
        ASSERT_TRUE(service.GetReplicaListForAdmin(key, tenant));
    }
    for (const auto& exists : service.BatchExistKey(keys, tenant)) {
        ASSERT_TRUE(exists);
        EXPECT_TRUE(*exists);
    }
    for (const auto& result :
         service.BatchGetReplicaListForAdmin(keys, tenant)) {
        ASSERT_TRUE(result);
    }
    for (const auto& result : service.BatchProbeKey({}, keys, tenant)) {
        ASSERT_TRUE(result);
        EXPECT_TRUE(*result);
    }
    EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
    ASSERT_TRUE(service.GetReplicaList("c1", tenant));
    const auto queued = DrainOffloadQueue(service, client);
    ASSERT_EQ(queued.size(), 1u);
    EXPECT_TRUE(queued.contains("c1"));
    ASSERT_TRUE(service.GetReplicaList("c1", tenant));
    EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
}

TEST_F(OffloadOnEvictTest, BatchCountsOnceAndFullQueueRetriesOnNextHit) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_admission_threshold = 3;
    config.offload_config.offloading_queue_limit = 1;
    MasterService service(config);
    const auto client =
        PrepareSegment(service, "batch", kDefaultSegmentBase, 16 << 20)
            .client_id;
    ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
    const auto tenant = TenantId::Default();
    PutObject(service, client, "c1");
    PutObject(service, client, "c2");
    const auto batch = service.BatchGetReplicaList({"c1", "c2", "c2"}, tenant);
    ASSERT_EQ(batch.size(), 3u);
    for (const auto& result : batch) {
        ASSERT_TRUE(result);
    }
    EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
    ASSERT_TRUE(service.GetReplicaList("c2", tenant));
    ASSERT_TRUE(service.GetReplicaList("c1", tenant));
    {
        const auto object =
            MasterServiceTestPeer::ReadObject(service, {tenant, "c1"});
        ASSERT_TRUE(object);
        EXPECT_TRUE(object->state().offload_admitted);
        EXPECT_EQ(object->state().offloading_task(), nullptr);
    }
    const auto queued = DrainOffloadQueue(service, client);
    ASSERT_EQ(queued.size(), 1u);
    EXPECT_TRUE(queued.contains("c2"));
    ASSERT_TRUE(service.GetReplicaList("c1", tenant));
    EXPECT_TRUE(DrainOffloadQueue(service, client).contains("c1"));
}

TEST_F(OffloadOnEvictTest,
       OnlyPublishedWritesSurviveEvictionInAdmissionHistory) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_admission_threshold = 2;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    peer.StopEvictionThreadForTesting();
    const auto client =
        PrepareSegment(service, "ghost", kDefaultSegmentBase, 16 << 20)
            .client_id;
    ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.PutStart(client, "g1", tenant, 1024, {}));
    ASSERT_TRUE(service.PutRevoke(client, "g1", tenant, ReplicaType::MEMORY));
    PutObject(service, client, "g1");
    EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_FALSE(peer.ReadObject(service, {tenant, "g1"}));
    PutObject(service, client, "g1");
    EXPECT_TRUE(DrainOffloadQueue(service, client).contains("g1"));
}

TEST_F(OffloadOnEvictTest, UpsertResetsAdmissionUntilPublication) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_on_evict = true;
    config.offload_config.offload_admission_threshold = 2;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    const auto client =
        PrepareSegment(service, "overwrite", kDefaultSegmentBase, 16 << 20)
            .client_id;
    const auto tenant = TenantId::Default();
    PutObject(service, client, "key");
    ASSERT_TRUE(service.GetReplicaList("key", tenant));
    for (const auto size : {1024, 2048}) {
        ASSERT_TRUE(service.UpsertStart(client, "key", tenant, size, {}));
        {
            const auto object =
                MasterServiceTestPeer::ReadObject(service, {tenant, "key"});
            ASSERT_TRUE(object);
            EXPECT_FALSE(object->state().offload_admitted);
        }
        ASSERT_TRUE(
            service.UpsertEnd(client, "key", tenant, ReplicaType::MEMORY));
        const auto object =
            MasterServiceTestPeer::ReadObject(service, {tenant, "key"});
        ASSERT_TRUE(object);
        EXPECT_TRUE(object->state().offload_admitted);
    }
}

TEST_F(OffloadOnEvictTest, EvictionQueuesOnlyAdmittedKeysAndDropsScans) {
    for (const bool async : {false, true}) {
        SCOPED_TRACE(async);
        MasterServiceConfig config;
        config.offload_config.enable_offload = true;
        config.offload_config.offload_on_evict = true;
        config.offload_config.offload_on_evict_async = async;
        config.offload_config.offload_admission_threshold = 2;
        config.default_kv_lease_ttl = 0;
        MasterService service(config);
        MasterServiceTestPeer peer(service);
        peer.StopEvictionThreadForTesting();
        ASSERT_EQ(peer.OffloadAsync(), async);
        const auto client =
            PrepareSegment(service, "evict", kDefaultSegmentBase, 16 << 20)
                .client_id;
        ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
        const auto tenant = TenantId::Default();
        const std::vector<std::string> hot{"h1", "h2"};
        const std::vector<std::string> scan{"s1", "s2", "s3", "s4",
                                            "s5", "s6", "s7", "s8"};
        for (const auto& key : hot) PutObject(service, client, key);
        for (const auto& key : scan) PutObject(service, client, key);
        for (const auto& read : service.BatchGetReplicaList(hot, tenant)) {
            ASSERT_TRUE(read);
        }
        EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
        peer.RunBatchEvictForTesting(1.0, 1.0);
        const auto queued = DrainOffloadQueue(service, client);
        ASSERT_EQ(queued.size(), hot.size());
        for (const auto& key : hot) {
            EXPECT_TRUE(queued.contains(key));
            EXPECT_TRUE(peer.ReadObject(service, {tenant, key}));
        }
        for (const auto& key : scan) {
            EXPECT_FALSE(peer.ReadObject(service, {tenant, key})) << key;
        }
        if (async) {
            EXPECT_EQ(peer.OffloadsInFlight().objects(), hot.size());
        }
    }
}

TEST_F(OffloadOnEvictTest,
       RetainedLocalDiskObjectRemainsAdmittedAfterDiskEviction) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_on_evict = true;
    config.offload_config.offload_admission_threshold = 2;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    peer.StopEvictionThreadForTesting();

    const auto client =
        PrepareSegment(service, "retain_evict", kDefaultSegmentBase, 16 << 20)
            .client_id;
    ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
    const auto tenant = TenantId::Default();

    // Cold write (count=1, offload_admitted=false), then attach an existing
    // LOCAL_DISK replica via AddReplica (as on client SSD scan / recovery).
    PutObject(service, client, "persisted", 1024);
    {
        const auto obj = peer.ReadObject(service, {tenant, "persisted"});
        ASSERT_TRUE(obj);
        EXPECT_FALSE(obj->state().offload_admitted);
    }
    Replica disk_replica(client, 1024, "127.0.0.1:19999",
                         ReplicaStatus::COMPLETE);
    auto added = service.AddReplica(client, "persisted", tenant, disk_replica);
    ASSERT_TRUE(added.has_value()) << added.error();
    {
        const auto obj = peer.ReadObject(service, {tenant, "persisted"});
        ASSERT_TRUE(obj);
        EXPECT_TRUE(obj->state().offload_admitted);
    }

    // Evict the LOCAL_DISK replica while the MEMORY replica remains readable,
    // then evict MEMORY: the object must be re-queued for SSD offload, not
    // dropped as unadmitted.
    ASSERT_TRUE(service
                    .EvictDiskReplica(client, "persisted", tenant,
                                      ReplicaType::LOCAL_DISK)
                    .has_value());
    peer.RunBatchEvictForTesting(1.0, 1.0);
    const auto queued = DrainOffloadQueue(service, client);
    EXPECT_TRUE(queued.contains("persisted"));
    EXPECT_TRUE(peer.ReadObject(service, {tenant, "persisted"}));
}

TEST_F(OffloadOnEvictTest,
       SameSizeUpsertProcessingLocalDiskDoesNotBypassHighAdmissionThreshold) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_on_evict = false;
    config.offload_config.offload_admission_threshold = 5;
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    peer.StopEvictionThreadForTesting();

    const auto client = PrepareSegment(service, "upsert_proc_disk",
                                       kDefaultSegmentBase, 16 << 20)
                            .client_id;
    ASSERT_TRUE(service.MountLocalDiskSegment(client, true));
    const auto tenant = TenantId::Default();

    // Publish initial object and attach a COMPLETE LOCAL_DISK replica.
    PutObject(service, client, "overwritten", 1024);
    Replica disk_replica(client, 1024, "127.0.0.1:19999",
                         ReplicaStatus::COMPLETE);
    ASSERT_TRUE(
        service.AddReplica(client, "overwritten", tenant, disk_replica));

    // Same-size Upsert invalidates old content (offload_admitted=false) while
    // transitioning the existing LOCAL_DISK replica to PROCESSING.
    ASSERT_TRUE(service.UpsertStart(client, "overwritten", tenant, 1024, {}));
    ASSERT_TRUE(
        service.UpsertEnd(client, "overwritten", tenant, ReplicaType::MEMORY));
    {
        const auto obj = peer.ReadObject(service, {tenant, "overwritten"});
        ASSERT_TRUE(obj);
        EXPECT_FALSE(obj->state().offload_admitted);
    }

    // One read hit reaches sketch count ~3 (< threshold=5); the PROCESSING
    // LOCAL_DISK replica must NOT prematurely mark offload_admitted=true.
    ASSERT_TRUE(service.GetReplicaList("overwritten", tenant));
    {
        const auto obj = peer.ReadObject(service, {tenant, "overwritten"});
        ASSERT_TRUE(obj);
        EXPECT_FALSE(obj->state().offload_admitted);
    }
    EXPECT_TRUE(DrainOffloadQueue(service, client).empty());
}

// An offload in flight holds its key's one memory replica, which leaves
// memory eviction nothing to release: the key's eviction index leaves it out
// from the write that queues the offload until the write that ends it (the
// copy lands, fails or expires), so eviction rounds do not lock and skip it
// meanwhile. A write that leaves the offload in flight, such as the expiry
// sweep every round opens with, leaves the key out too.
TEST_F(OffloadOnEvictTest, AnInFlightOffloadLeavesItsKeyOutOfTheIndex) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;  // PutEnd queues it.
    config.default_kv_lease_ttl = 0;
    config.put_start_release_timeout_sec = 60;
    auto service = std::make_unique<MasterService>(config);
    MasterServiceTestPeer peer(*service);
    // The test drives every round.
    peer.EvictionRunning(*service).store(false, std::memory_order_relaxed);
    if (peer.EvictionThread(*service).joinable()) {
        peer.EvictionThread(*service).join();
    }
    auto ctx = PrepareSegment(*service, "test_segment", kDefaultSegmentBase,
                              16 * 1024 * 1024);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));
    std::vector<std::string> keys;
    for (int i = 0; i < 4; ++i) {
        keys.push_back("in_flight_" + std::to_string(i));
        PutObject(*service, ctx.client_id, keys.back());
    }
    // Every look at the index is as of one time, by which every lease ran
    // out.
    const auto at = std::chrono::system_clock::now();
    const auto due = [&] {
        auto due = peer.DueEvictionKeysForTesting(TenantId::Default(), at);
        std::sort(due.begin(), due.end());
        return due;
    };
    const auto memory_replicas = [&] {
        size_t count = 0;
        for (const auto& listed :
             service->BatchGetReplicaListForAdmin(keys, TenantId::Default())) {
            if (listed) {
                for (const auto& replica : listed->replicas) {
                    count += replica.is_memory_replica();
                }
            }
        }
        return count;
    };
    EXPECT_TRUE(due().empty());

    // A round, which opens with the sweep, finds nothing to take.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(due().empty());
    EXPECT_EQ(memory_replicas(), keys.size());

    // A sweep that ends nothing leaves them out.
    peer.DiscardExpiredForTesting(at);
    EXPECT_TRUE(due().empty());

    // A sweep that ends the expired offloads lets go of the replicas, under
    // each key's write lock, which files the keys by their leases again.
    peer.DiscardExpiredForTesting(at + std::chrono::minutes(2));
    EXPECT_EQ(due(), keys);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(memory_replicas(), 0u);
}

// =============================================================================
// UpsertStart interaction with an outstanding offload task.
//
// The object's offloading task passes through two observable states:
//   QUEUED    - mirror entry still present in offloading_objects; the store
//               worker has not observed the task. UpsertStart cancels the
//               task in place and allocates a fresh replica.
//   IN-FLIGHT - mirror already drained by OffloadObjectHeartbeat; the worker
//               is reading the source buffer for SSD write. UpsertStart
//               returns OBJECT_HAS_REPLICATION_TASK; the caller retries
//               after NotifyOffloadSuccess clears the marker.
// =============================================================================

TEST_F(OffloadOnEvictTest, UpsertPreemptsQueuedOffloadWithOffloadOnEvict) {
    // With offload_on_evict the task is queued by eviction rather than by
    // PutEnd.
    const uint64_t kv_lease_ttl = 500;
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_on_evict = true;
    config.default_kv_lease_ttl = kv_lease_ttl;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    std::vector<std::string> keys;
    for (int i = 0; i < 8; ++i) {
        keys.push_back("evict_upsert_" + std::to_string(i));
        PutObject(*service, ctx.client_id, keys.back(), object_size);
    }

    // PutEnd does not queue offloads in this mode; eviction does.
    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    ASSERT_TRUE(queued.empty())
        << "offload_on_evict: PutEnd must not queue offloads";

    // Let leases expire so the keys are evictable, then run one eviction
    // cycle to queue their offloads without draining the mirrors.
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl * 2));
    MasterServiceTestPeer(*service).RunBatchEvictForTesting(1.0, 1.0);

    std::string offloading_key;
    for (const auto& k : keys) {
        auto upsert =
            service->UpsertStart(ctx.client_id, k, TenantId::Default(),
                                 object_size, ReplicateConfig{});
        if (upsert.has_value()) {
            offloading_key = k;
            EXPECT_EQ(upsert->size(), 1u);
            EXPECT_EQ(upsert->at(0).status, ReplicaStatus::PROCESSING);
            ASSERT_TRUE(service
                            ->PutEnd(ctx.client_id, k, TenantId::Default(),
                                     ReplicaType::MEMORY)
                            .has_value());
            break;
        }
    }
    ASSERT_FALSE(offloading_key.empty())
        << "expected UpsertStart to preempt an offload queued by eviction";

    // Preempt cleared the marker and the mirror, so no stale entry is handed
    // to the store worker for the preempted key.
    auto stale = DrainOffloadQueue(*service, ctx.client_id);
    EXPECT_EQ(stale.count(offloading_key), 0u)
        << "preempted key must not remain queued";

    service->RemoveAll();
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
