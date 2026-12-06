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

TEST(SlotWritebackQueueTest, OnlyLaterWritesSealTheGlobalSlot) {
    using namespace std::chrono_literals;
    SlotWritebackQueue queue;
    const auto start = SlotWritebackQueue::Clock::time_point{} + 1s;
    const auto first = TenantId("tenant-a").MakeScopedKey("prefix");
    const auto second = TenantId("tenant-b").MakeScopedKey("prefix");
    EXPECT_FALSE(queue.Track(first, 1s, start + 1ms));
    EXPECT_FALSE(queue.Track(second, 1s, start + 999ms));
    EXPECT_TRUE(queue.TakeSealed().empty());

    ASSERT_TRUE(queue.Track("next", 1s, start + 1s));
    auto sealed = queue.TakeSealed();
    ASSERT_EQ(sealed.size(), 2u);
    EXPECT_EQ(sealed[0].key, first);
    EXPECT_EQ(sealed[1].key, second);
    EXPECT_TRUE(queue.IsCurrent(sealed[0]));
    EXPECT_TRUE(queue.IsCurrent(sealed[1]));
    EXPECT_TRUE(queue.TakeSealed().empty());
}

TEST(SlotWritebackQueueTest, RewrittenKeysInvalidateTheSealedEntry) {
    using namespace std::chrono_literals;
    SlotWritebackQueue queue;
    const auto start = SlotWritebackQueue::Clock::time_point{} + 1s;
    EXPECT_FALSE(queue.Track("key", 1s, start));
    queue.Forget("key");
    ASSERT_TRUE(queue.Track("key", 1s, start + 1s));
    auto old = queue.TakeSealed();
    ASSERT_EQ(old.size(), 1u);
    EXPECT_FALSE(queue.IsCurrent(old[0]));

    ASSERT_TRUE(queue.Track("next", 1s, start + 2s));
    auto updated = queue.TakeSealed();
    ASSERT_EQ(updated.size(), 1u);
    EXPECT_EQ(updated[0].key, "key");
    EXPECT_TRUE(queue.IsCurrent(updated[0]));

    queue.RetryOnRollover(std::move(updated[0]));
    EXPECT_TRUE(queue.TakeSealed().empty());
    ASSERT_TRUE(queue.Track("later", 1s, start + 3s));
    auto retry = queue.TakeSealed();
    ASSERT_EQ(retry.size(), 2u);
    EXPECT_EQ(retry[1].key, "key");
    EXPECT_TRUE(queue.IsCurrent(retry[1]));
}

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
            return {};
        }
        std::unordered_map<std::string, int64_t> queued;
        for (const auto& task : res.value()) {
            queued[task.key] = task.size;
        }
        return queued;
    }
};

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

TEST_F(OffloadOnEvictTest, PutEndSealsSlotsAndEvictionCanOffloadAnOpenSlot) {
    using namespace std::chrono_literals;
    using Clock = SlotWritebackQueue::Clock;
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_on_evict = true;
    config.offload_config.writeback_slot_duration_ms = 1000;
    MasterService service(config);
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    const auto ctx = PrepareSegment(service, "slot_writeback",
                                    kDefaultSegmentBase, 16 * 1024 * 1024);
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));

    PutObject(service, ctx.client_id, "first");
    {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, TenantId::Default(), "first");
        ASSERT_TRUE(accessor.IsPublished());
        EXPECT_EQ(accessor.GetState().announced_kv_media,
                  KvEventPublisher::kMediumCpu);
    }
    const auto boundary =
        std::chrono::ceil<std::chrono::seconds>(Clock::now() + 1ms);
    std::this_thread::sleep_until(boundary);
    EXPECT_TRUE(DrainOffloadQueue(service, ctx.client_id).empty());

    PutObject(service, ctx.client_id, "next");
    const auto timeout = Clock::now() + 5s;
    std::unordered_map<std::string, int64_t> queued;
    do {
        queued = DrainOffloadQueue(service, ctx.client_id);
        if (queued.empty()) {
            std::this_thread::sleep_for(10ms);
        }
    } while (queued.empty() && Clock::now() < timeout);
    ASSERT_EQ(queued.size(), 1u);
    ASSERT_EQ(queued.count("first"), 1u);

    const OffloadTaskItem task{.tenant_id = TenantId::Default().value(),
                               .key = "first",
                               .size = queued.at("first")};
    StorageObjectMetadata metadata;
    metadata.data_size = task.size;
    metadata.transport_endpoint = "slot_writeback";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(ctx.client_id, {task}, {metadata}));
    const auto before = service.GetReplicaList("first", TenantId::Default());
    ASSERT_TRUE(before);
    ASSERT_EQ(before->replicas.size(), 2u);
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    const auto after = service.GetReplicaList("first", TenantId::Default());
    ASSERT_TRUE(after);
    ASSERT_EQ(after->replicas.size(), 1u);
    EXPECT_TRUE(after->replicas.front().is_local_disk_replica());
    const auto evicted = DrainOffloadQueue(service, ctx.client_id);
    ASSERT_EQ(evicted.size(), 1u);
    EXPECT_EQ(evicted.count("next"), 1u);
}

TEST_F(OffloadOnEvictTest, SlotWritebackReplacesEagerOffload) {
    for (bool use_slots : {false, true}) {
        SCOPED_TRACE(use_slots);
        MasterServiceConfig config;
        config.offload_config.enable_offload = true;
        config.offload_config.writeback_slot_duration_ms = use_slots ? 1000 : 0;
        MasterService service(config);
        const auto ctx = PrepareSegment(service, "eager_or_slot_writeback",
                                        kDefaultSegmentBase, 16 * 1024 * 1024);
        ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
        PutObject(service, ctx.client_id, "key");
        const auto queued = DrainOffloadQueue(service, ctx.client_id);
        EXPECT_EQ(queued.count("key"), use_slots ? 0u : 1u);
    }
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
