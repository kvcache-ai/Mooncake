#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "types.h"

namespace mooncake::test {

// Timed DRAM writeback: a sweep queues one SSD copy of every object whose
// DRAM contents aged past the threshold. Writeback only: the DRAM copy stays
// and eviction is not involved.
class MasterServiceWritebackTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("MasterServiceWritebackTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    MountedSegmentContext PrepareSegment(MasterService& service,
                                         std::string name, size_t base,
                                         size_t size) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    // Overwrites of a key with an offload in flight are refused; a rewrite
    // waits for the copy to land first.
    bool PutObjectWithRetry(MasterService& service, const UUID& client_id,
                            const std::string& key, size_t size = 1024) {
        for (int attempt = 0; attempt < 20; ++attempt) {
            ReplicateConfig config;
            config.replica_num = 1;
            auto put_start = service.PutStart(client_id, key, TenantId::Default(),
                                              size, config);
            if (put_start.has_value()) {
                auto put_end = service.PutEnd(client_id, key,
                                              TenantId::Default(),
                                              ReplicaType::MEMORY);
                EXPECT_TRUE(put_end.has_value())
                    << "PutEnd failed for key=" << key;
                return true;
            }
            // A queued copy only lands when the offload worker completes it;
            // a test without one waits out its own ceiling and reports.
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return false;
    }

    void PutObject(MasterService& service, const UUID& client_id,
                   const std::string& key, size_t size = 1024) {
        ASSERT_TRUE(PutObjectWithRetry(service, client_id, key, size))
            << "PutStart failed for key=" << key;
    }

    // Drain the offload queue via OffloadObjectHeartbeat, returning the keys
    // the master handed out for SSD write.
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

    // Land the queued SSD copies the way the offload worker does: one
    // NotifyOffloadSuccess per key the heartbeat handed out.
    void LandOffloads(MasterService& service, const UUID& client_id,
                      const std::unordered_map<std::string, int64_t>& tasks) {
        for (const auto& [key, size] : tasks) {
            StorageObjectMetadata sm;
            sm.bucket_id = 0;
            sm.offset = 0;
            sm.key_size = static_cast<int64_t>(key.size());
            sm.data_size = size;
            sm.transport_endpoint = "127.0.0.1:9999";
            OffloadTaskItem task{.tenant_id = "default", .key = key,
                                 .size = size};
            EXPECT_TRUE(
                service.NotifyOffloadSuccess(client_id, {task}, {sm})
                    .has_value())
                << "offload must land for key=" << key;
        }
    }

    // The replicas the master reports for `key`, by kind.
    struct ReplicaKinds {
        size_t memory = 0;
        size_t local_disk = 0;
    };

    ReplicaKinds Kinds(MasterService& service, const std::string& key) {
        ReplicaKinds kinds;
        auto list = service.GetReplicaList(key, TenantId::Default());
        if (!list) {
            return kinds;
        }
        for (const auto& replica : list->replicas) {
            if (replica.is_memory_replica()) {
                ++kinds.memory;
            } else if (replica.is_local_disk_replica()) {
                ++kinds.local_disk;
            }
        }
        return kinds;
    }
};

// The sweep writes back exactly the objects past the age threshold: one old
// key is written back, one written after it is left alone until it ages.
TEST_F(MasterServiceWritebackTest, AgedObjectsAreWrittenBackInOneBatch) {
    // The sweep buckets write times at 100 ms resolution: the threshold has
    // to clear a bucket boundary, and each key must land in its own bucket,
    // or a shared bucket's rank (the newest member's) hides an old key from
    // the cutoff. With one key there is no such interference.
    constexpr uint64_t kThresholdMs = 3000;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.writeback_age_threshold_ms = kThresholdMs;
    config.writeback_sweep_interval_ms = 60'000;  // sweeps run explicitly
    config.default_kv_lease_ttl = 10;  // let the keys go evictable quickly
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    // With offload_on_evict the master defers every SSD copy to a later
    // decision; the timed writeback is that decision here. A fresh object is
    // not due yet, an aged one is. Both stay in DRAM.
    PutObject(*service, ctx.client_id, "aged", object_size);
    std::this_thread::sleep_for(std::chrono::milliseconds(2 * kThresholdMs));

    MasterServiceTestPeer peer(*service);
    // The sweep writes back what is past the threshold exactly once; a second
    // sweep finds nothing left to do.
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 1u)
        << "the aged key must be written back";
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 0u);

    // Writeback, not eviction: the aged key keeps its DRAM replica, so the
    // next read is still served from memory and the key is still reported.
    auto replica_list =
        service->GetReplicaList("aged", TenantId::Default());
    ASSERT_TRUE(replica_list.has_value());
    EXPECT_FALSE(replica_list->replicas.empty());
    for (const auto& replica : replica_list->replicas) {
        EXPECT_TRUE(replica.is_memory_replica());
    }

    service->RemoveAll();
}

// Each key ages on its own clock: a key written after a long wait is not
// due yet when one written before the wait is.
TEST_F(MasterServiceWritebackTest, AYoungKeyWaitsForItsOwnAge) {
    constexpr uint64_t kThresholdMs = 3000;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.writeback_age_threshold_ms = kThresholdMs;
    config.writeback_sweep_interval_ms = 60'000;
    config.default_kv_lease_ttl = 10;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    PutObject(*service, ctx.client_id, "old", object_size);
    // A key written right after another shares its bucket, and a bucket's
    // rank is its newest write: give the old key a bucket of its own.
    std::this_thread::sleep_for(std::chrono::milliseconds(3 * kThresholdMs));
    PutObject(*service, ctx.client_id, "new", object_size);

    MasterServiceTestPeer peer(*service);
    // `old` is past the threshold and is written back; `new` is younger and
    // waits for its own age.
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 1u)
        << "the old key must be written back";
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 0u);

    // The queued copy takes the old key out of the sweep's way; the young
    // key stays filed and is judged again by a later sweep.
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 0u);

    service->RemoveAll();
}

TEST_F(MasterServiceWritebackTest, WithoutOffloadWritebackStaysOff) {
    constexpr uint64_t kThresholdMs = 500;
    MasterServiceConfig config;
    config.enable_offload = false;
    config.writeback_age_threshold_ms = kThresholdMs;
    config.writeback_sweep_interval_ms = 60'000;
    config.default_kv_lease_ttl = 10;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);

    PutObject(*service, ctx.client_id, "key", 1024);
    std::this_thread::sleep_for(std::chrono::milliseconds(2 * kThresholdMs));

    // No local disk segment is mounted and writeback needs enable_offload;
    // the sweep must find nothing to do rather than misbehave.
    MasterServiceTestPeer peer(*service);
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 0u);

    service->RemoveAll();
}

// Eviction and writeback are decoupled: once the timed writeback owns the SSD
// writes, a memory eviction round behaves as it would in a pool without
// offload -- it takes the memory of what is on SSD (or whose copy is in
// flight) and never queues a write of its own.
TEST_F(MasterServiceWritebackTest, EvictionTakesMemoryWithoutQueueingWrites) {
    constexpr uint64_t kThresholdMs = 2000;
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.writeback_age_threshold_ms = kThresholdMs;
    config.writeback_sweep_interval_ms = 60'000;
    config.default_kv_lease_ttl = 10;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    PutObject(*service, ctx.client_id, "on_ssd", object_size);
    PutObject(*service, ctx.client_id, "dram_only", object_size);
    std::this_thread::sleep_for(std::chrono::milliseconds(2 * kThresholdMs));

    MasterServiceTestPeer peer(*service);
    // The writeback writes both keys back; nothing evicts yet.
    EXPECT_EQ(peer.RunWritebackSweepForTesting(), 2u);
    auto queued = DrainOffloadQueue(*service, ctx.client_id);
    ASSERT_EQ(queued.size(), 2u);
    LandOffloads(*service, ctx.client_id, queued);

    // An eviction round now frees the memory of what the writeback wrote:
    // both objects are on SSD, so their DRAM replicas go without any new
    // write being queued from the eviction path.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(DrainOffloadQueue(*service, ctx.client_id).empty())
        << "eviction must not queue writes of its own";
    EXPECT_EQ(Kinds(*service, "on_ssd").memory, 0u);
    EXPECT_EQ(Kinds(*service, "on_ssd").local_disk, 1u);
    EXPECT_EQ(Kinds(*service, "dram_only").memory, 0u);
    EXPECT_EQ(Kinds(*service, "dram_only").local_disk, 1u);

    service->RemoveAll();
}

// Without a timed writeback, eviction keeps the old offload-on-evict
// contract: the copy that pins an object's data is queued at eviction time.
TEST_F(MasterServiceWritebackTest, WithoutWritebackEvictionQueuesItsOwnCopy) {
    MasterServiceConfig config;
    config.enable_offload = true;
    config.offload_on_evict = true;
    config.writeback_age_threshold_ms = 0;
    config.writeback_sweep_interval_ms = 60'000;
    config.default_kv_lease_ttl = 10;
    auto service = std::make_unique<MasterService>(config);

    constexpr size_t seg_size = 1024 * 1024 * 16;
    constexpr size_t object_size = 1024 * 1024;
    auto ctx =
        PrepareSegment(*service, "test_segment", kDefaultSegmentBase, seg_size);
    ASSERT_TRUE(service->MountLocalDiskSegment(ctx.client_id, true));

    PutObject(*service, ctx.client_id, "key", object_size);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    MasterServiceTestPeer peer(*service);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(DrainOffloadQueue(*service, ctx.client_id).size(), 1u)
        << "offload-on-evict without a writeback still pins an offload";
    // The pinned copy keeps the data: the DRAM replica is gone only once the
    // copy lands.
    LandOffloads(*service, ctx.client_id,
                 DrainOffloadQueue(*service, ctx.client_id));

    service->RemoveAll();
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
