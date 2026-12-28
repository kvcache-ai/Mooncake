// Async offload-on-evict (--offload_on_evict_async): eviction queues each
// victim's memory for a copy to its owner's SSD, counts it toward the round's
// goal, bounds the copies in flight per owner, and frees the memory as the
// copy lands. The eviction thread is stopped; each test drives the rounds,
// the store heartbeats and the landings by hand.

#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "master_metric_manager.h"
#include "metadata/lease_eviction_index.h"
#include "random.h"
#include "types.h"

namespace mooncake::test {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;
using Tick = MasterServiceTestPeer::AsyncEvictionTick;

constexpr size_t kObject = 1 << 20;
constexpr size_t kSegment = 32 << 20;

struct Owner {
    UUID client_id;
    std::string segment;
    UUID segment_id;
};

struct Held {
    bool exists = false;
    size_t memory = 0;
    size_t disk = 0;
    bool offloading = false;
};

class OffloadOnEvictAsyncTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OffloadOnEvictAsyncTest");
        FLAGS_logtostderr = true;
    }

    void TearDown() override { google::ShutdownGoogleLogging(); }

    static MasterServiceConfig AsyncConfig() {
        MasterServiceConfig config;
        config.offload_config.enable_offload = true;
        config.offload_config.offload_on_evict = true;
        config.offload_config.offload_on_evict_async = true;
        // Room for 32 copies in flight per owner.
        config.offload_config.offloading_queue_limit = 64;
        config.offload_config.offload_cap_ratio = 0.5;
        // A read holds the key for a minute.
        config.default_kv_lease_ttl = 60'000;
        config.eviction_high_watermark_ratio = 0.5;
        config.eviction_ratio = 0.1;
        return config;
    }

    // A service whose eviction thread is stopped.
    static std::unique_ptr<MasterService> Start(
        const MasterServiceConfig& config = AsyncConfig()) {
        auto service = std::make_unique<MasterService>(config);
        MasterServiceTestPeer(*service).StopEvictionThreadForTesting();
        return service;
    }

    // A client with a memory segment and a local disk.
    static Owner MountOwner(MasterService& service, const std::string& name,
                            size_t base) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = base;
        segment.size = kSegment;
        segment.te_endpoint = name;
        const UUID client_id = generate_uuid();
        EXPECT_TRUE(service.MountSegment(segment, client_id).has_value());
        EXPECT_TRUE(service.MountLocalDiskSegment(client_id, true).has_value());
        return {client_id, name, segment.id};
    }

    // Puts `key` in `owner`'s memory, its lease run out `age` ago (PutEnd
    // leaves none), so keys put together still have an order.
    static void Put(MasterService& service, const Owner& owner,
                    const std::string& key, seconds age) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {owner.segment};
        auto start = service.PutStart(owner.client_id, key, TenantId::Default(),
                                      kObject, config);
        ASSERT_TRUE(start.has_value())
            << key << ": " << toString(start.error());
        ASSERT_TRUE(service
                        .PutEnd(owner.client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
        ASSERT_TRUE(accessor.Exists());
        accessor.Get().SetLeaseDeadline(std::chrono::system_clock::now() - age);
    }

    // The reader's lease on `key` runs out now, as it would once the lease
    // TTL passed; the release refiles the key by it.
    static void ExpireLease(MasterService& service, const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
        ASSERT_TRUE(accessor.Exists());
        accessor.Get().SetLeaseDeadline(std::chrono::system_clock::now() -
                                        milliseconds(1));
    }

    // Puts `key` in `owner`'s memory as a writer would: its lease runs out at
    // once. False when there was no room.
    static bool TryPut(MasterService& service, const Owner& owner,
                       const std::string& key) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {owner.segment};
        return service
                   .PutStart(owner.client_id, key, TenantId::Default(), kObject,
                             config)
                   .has_value() &&
               service
                   .PutEnd(owner.client_id, key, TenantId::Default(),
                           ReplicaType::MEMORY)
                   .has_value();
    }

    // Puts `key` in `owner`'s memory as a member of the weight payload group
    // `group`, its lease run out `age` ago.
    static void PutWeight(MasterService& service, const Owner& owner,
                          const std::string& key, const std::string& group,
                          seconds age) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {owner.segment};
        config.group_ids = std::vector<std::string>{group};
        config.data_type = ObjectDataType::WEIGHT;
        auto start = service.PutStart(owner.client_id, key, TenantId::Default(),
                                      kObject, config);
        ASSERT_TRUE(start.has_value())
            << key << ": " << toString(start.error());
        ASSERT_TRUE(service
                        .PutEnd(owner.client_id, key, TenantId::Default(),
                                ReplicaType::MEMORY)
                        .has_value());
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
        ASSERT_TRUE(accessor.Exists());
        accessor.Get().SetLeaseDeadline(std::chrono::system_clock::now() - age);
    }

    // The keys the eviction index has due `ahead` from now, sorted.
    static std::vector<std::string> Due(
        MasterService& service,
        std::chrono::minutes ahead = std::chrono::minutes(0)) {
        return Sorted(MasterServiceTestPeer(service).DueEvictionKeysForTesting(
            TenantId::Default(), std::chrono::system_clock::now() + ahead));
    }

    // Puts `count` keys named prefix0.., the first the oldest.
    static std::vector<std::string> PutAll(MasterService& service,
                                           const Owner& owner,
                                           const std::string& prefix,
                                           int count) {
        std::vector<std::string> keys;
        for (int i = 0; i < count; ++i) {
            keys.push_back(prefix + std::to_string(i));
            Put(service, owner, keys.back(), seconds(10 * (count - i)));
        }
        return keys;
    }

    // The keys the owner's next heartbeat hands its store, in that order.
    // Remembers each copy's token, which Land reports back as a store does.
    std::vector<std::string> Take(MasterService& service, const Owner& owner) {
        auto tasks = service.OffloadObjectHeartbeat(owner.client_id, true);
        EXPECT_TRUE(tasks.has_value());
        std::vector<std::string> keys;
        if (tasks) {
            for (const auto& task : *tasks) {
                keys.push_back(task.key);
                tokens_[task.key] = task.token.value_or(0);
            }
        }
        return keys;
    }

    static std::vector<std::string> Sorted(std::vector<std::string> keys) {
        std::sort(keys.begin(), keys.end());
        return keys;
    }

    // The store reports `keys` written to its disk, or failed, each with the
    // token it was last handed with.
    void Land(MasterService& service, const Owner& owner,
              const std::vector<std::string>& keys, bool ok = true) {
        for (const auto& key : keys) {
            LandAs(service, owner, key, tokens_[key], ok);
        }
    }

    // The store reports `key` as the copy queued with `token` (0: none).
    static void LandAs(MasterService& service, const Owner& owner,
                       const std::string& key, uint64_t token, bool ok = true) {
        OffloadTaskItem task{
            .tenant_id = "default", .key = key, .size = kObject, .token = {}};
        if (token != 0) {
            task.token = token;
        }
        const StorageObjectMetadata metadata{
            .bucket_id = 1,
            .offset = 0,
            .key_size = static_cast<int64_t>(key.size()),
            .data_size = ok ? static_cast<int64_t>(kObject) : -1,
            .transport_endpoint = owner.segment + ":rpc"};
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(owner.client_id, {task}, {metadata}));
    }

    std::unordered_map<std::string, uint64_t> tokens_;

    static Held Inspect(MasterService& service, const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, TenantId::Default(), key);
        Held held;
        if (!accessor.Exists()) {
            return held;
        }
        held.exists = true;
        held.memory =
            accessor.Get().CountReplicas(&Replica::fn_is_memory_replica);
        held.disk =
            accessor.Get().CountReplicas(&Replica::fn_is_local_disk_replica);
        held.offloading = accessor.GetState().offloading_task() != nullptr;
        return held;
    }

    // Where `key`'s memory replica lives.
    static uint64_t SourceAddress(MasterService& service,
                                  const std::string& key) {
        auto listed =
            service.BatchGetReplicaListForAdmin({key}, TenantId::Default());
        EXPECT_TRUE(listed[0].has_value());
        if (!listed[0]) {
            return 0;
        }
        for (const auto& replica : listed[0]->replicas) {
            if (replica.is_memory_replica()) {
                return replica.get_memory_descriptor()
                    .buffer_descriptor.buffer_address_;
            }
        }
        return 0;
    }

    static MasterMetricManager& Metrics() {
        return MasterMetricManager::instance();
    }

    // Polls `done` until it holds or `limit` passes.
    static bool WaitFor(const std::function<bool()>& done,
                        std::chrono::milliseconds limit = seconds(30)) {
        const auto deadline = std::chrono::steady_clock::now() + limit;
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(milliseconds(1));
        }
        return true;
    }

    // Until an owner with copies in flight has reported none of them for
    // the stall window.
    static bool WaitForAStall(MasterServiceTestPeer& peer) {
        return WaitFor([&peer] {
            peer.PublishOffloadGaugesForTesting();
            return Metrics().get_offload_evict_stalled_bytes() > 0;
        });
    }
};

TEST_F(OffloadOnEvictAsyncTest, ARoundQueuesItsShareOldestFirst) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    ASSERT_TRUE(peer.OffloadAsync());
    EXPECT_EQ(peer.OffloadOwnerRoom(), 32u);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 8);

    peer.RunBatchEvictForTesting(0.25, 0.25);

    EXPECT_EQ(Sorted(Take(*service, owner)),
              (std::vector<std::string>{"k0", "k1"}));
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 2u);
    EXPECT_EQ(peer.OffloadsInFlight().bytes(), 2 * kObject);
    EXPECT_EQ(peer.OffloadsInFlight().bytes(TenantId::Default()), 2 * kObject);
    // Queued, not freed: the source is pinned until the copy lands.
    EXPECT_EQ(Inspect(*service, "k0").memory, 1u);
    EXPECT_TRUE(Inspect(*service, "k0").offloading);
    EXPECT_FALSE(Inspect(*service, "k2").offloading);
}

// --eviction_worker_threads does not reach offload-on-evict: its reclaimer
// keeps every memory eviction run serial, pool rounds and tenant runs alike,
// so a round still queues its share oldest first. Without offload-on-evict
// the same setting lets the runs use several workers.
TEST_F(OffloadOnEvictAsyncTest, EvictionWorkersLeaveOffloadRunsSerial) {
    auto config = AsyncConfig();
    config.eviction_worker_threads = 4;
    {
        auto service = Start(config);
        MasterServiceTestPeer peer(*service);
        ASSERT_TRUE(peer.OffloadAsync());
        const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
        PutAll(*service, owner, "k", 8);
        EXPECT_EQ(peer.MemoryEvictionWorkersForTesting(TenantId::Default()),
                  1u);

        peer.RunBatchEvictForTesting(0.25, 0.25);
        EXPECT_EQ(Sorted(Take(*service, owner)),
                  (std::vector<std::string>{"k0", "k1"}));

        peer.EvictNamespaceMemory(TenantId::Default(), 4 * kObject);
        EXPECT_EQ(Sorted(Take(*service, owner)),
                  (std::vector<std::string>{"k2", "k3"}));
    }
    // Plain offload-on-evict stays serial too; without it, 4 workers.
    config.offload_config.offload_on_evict_async = false;
    for (const bool offload_on_evict : {true, false}) {
        config.offload_config.offload_on_evict = offload_on_evict;
        auto service = Start(config);
        MasterServiceTestPeer peer(*service);
        EXPECT_FALSE(peer.OffloadAsync());
        const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
        PutAll(*service, owner, "k", 1);
        EXPECT_EQ(peer.MemoryEvictionWorkersForTesting(TenantId::Default()),
                  offload_on_evict ? 1u : 4u)
            << offload_on_evict;
    }
}

// The legacy mode queues every expired key it meets for the same goal.
TEST_F(OffloadOnEvictAsyncTest, WithoutTheKnobARoundQueuesEveryExpiredKey) {
    auto config = AsyncConfig();
    config.offload_config.offload_on_evict_async = false;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    ASSERT_FALSE(peer.OffloadAsync());
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 8);

    peer.RunBatchEvictForTesting(0.25, 0.25);

    EXPECT_EQ(Take(*service, owner).size(), 8u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
}

TEST_F(OffloadOnEvictAsyncTest, NoRoundWhileTheCopiesInFlightCoverTheExcess) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 20);  // 20 of 32 MiB, watermark 0.5

    // Target max(0.1, 0.625 - 0.5 + 0.1) of 20 keys: 5 queued.
    ASSERT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 5u);
    // 15 of 32 MiB once they land: under the watermark, nothing to do.
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kIdle);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 5u);

    const auto taken = Take(*service, owner);
    ASSERT_EQ(taken.size(), 5u);
    Land(*service, owner, taken);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kIdle);
}

TEST_F(OffloadOnEvictAsyncTest, ALandedCopyFreesTheMemory) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    const int64_t freed = Metrics().get_offload_evict_freed();
    const int64_t freed_bytes = Metrics().get_offload_evict_freed_bytes();
    const int64_t writes = Metrics().get_offload_evict_write_latency_count();
    const int64_t frees = Metrics().get_offload_evict_free_latency_count();
    const int64_t lease_waits = Metrics().get_offload_evict_lease_wait();

    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    Land(*service, owner, {"k"});

    const Held held = Inspect(*service, "k");
    EXPECT_TRUE(held.exists);
    EXPECT_EQ(held.memory, 0u);
    EXPECT_EQ(held.disk, 1u);
    EXPECT_FALSE(held.offloading);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().bytes(), 0u);
    EXPECT_EQ(Metrics().get_offload_evict_freed(), freed + 1);
    EXPECT_EQ(Metrics().get_offload_evict_freed_bytes(),
              freed_bytes + static_cast<int64_t>(kObject));
    // One write and one free timed from the queueing; no lease to wait for.
    EXPECT_EQ(Metrics().get_offload_evict_write_latency_count(), writes + 1);
    EXPECT_EQ(Metrics().get_offload_evict_free_latency_count(), frees + 1);
    EXPECT_EQ(Metrics().get_offload_evict_lease_wait(), lease_waits);
    // Written once: a later round has nothing left to queue.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(Take(*service, owner).empty());
    // And the key reads from disk.
    auto read = service->GetReplicaList("k", TenantId::Default());
    ASSERT_TRUE(read.has_value());
    ASSERT_EQ(read->replicas.size(), 1u);
    EXPECT_TRUE(read->replicas[0].is_local_disk_replica());
}

// A reader that took a lease while the copy was in flight keeps the memory
// until its lease runs out; eviction then frees it without another copy.
TEST_F(OffloadOnEvictAsyncTest, AReaderDuringTheCopyKeepsTheMemoryForItsLease) {
    // The read's lease (a minute) outlasts the landing however slow the
    // machine; the test ends it by hand.
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    const int64_t kept = Metrics().get_offload_evict_kept("read_again");
    const int64_t writes = Metrics().get_offload_evict_write_latency_count();
    const int64_t frees = Metrics().get_offload_evict_free_latency_count();
    const int64_t lease_waits = Metrics().get_offload_evict_lease_wait();

    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    // The copy holds the key's only memory: it is out of the eviction index.
    EXPECT_TRUE(Due(*service, std::chrono::minutes(2)).empty());
    ASSERT_TRUE(service->GetReplicaList("k", TenantId::Default()));
    Land(*service, owner, {"k"});

    Held held = Inspect(*service, "k");
    EXPECT_EQ(held.memory, 1u);
    EXPECT_EQ(held.disk, 1u);
    EXPECT_FALSE(held.offloading);
    // Its memory stays and is free again: filed by the reader's lease.
    EXPECT_TRUE(Due(*service).empty());
    EXPECT_EQ(Due(*service, std::chrono::minutes(2)),
              std::vector<std::string>{"k"});
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(Metrics().get_offload_evict_kept("read_again"), kept + 1);
    // The copy was written, but its memory waits for the reader's lease.
    EXPECT_EQ(Metrics().get_offload_evict_write_latency_count(), writes + 1);
    EXPECT_EQ(Metrics().get_offload_evict_free_latency_count(), frees);
    EXPECT_EQ(Metrics().get_offload_evict_lease_wait(), lease_waits + 1);

    ExpireLease(*service, "k");
    peer.RunBatchEvictForTesting(1.0, 1.0);
    held = Inspect(*service, "k");
    EXPECT_EQ(held.memory, 0u);
    EXPECT_EQ(held.disk, 1u);
    EXPECT_TRUE(Take(*service, owner).empty());
}

// A failed copy ends: its owner has room again, and its source stays in
// memory, not queued again at once.
TEST_F(OffloadOnEvictAsyncTest, AFailedCopyEndsAndWaits) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));

    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    EXPECT_TRUE(Due(*service).empty());
    Land(*service, owner, {"k"}, /*ok=*/false);

    const Held held = Inspect(*service, "k");
    EXPECT_EQ(held.memory, 1u);
    EXPECT_EQ(held.disk, 0u);
    EXPECT_FALSE(held.offloading);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    // Filed again by its lease, which ran out: due at once.
    EXPECT_EQ(Due(*service), std::vector<std::string>{"k"});
    // It waits: the next round does not hand it straight back.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(Take(*service, owner).empty());
    EXPECT_FALSE(Inspect(*service, "k").offloading);
}

// The wait after a failed copy keeps the key's rank and does not hide it from
// a round that may drop.
TEST_F(OffloadOnEvictAsyncTest, AFailedCopyCanStillBeDroppedUnderPressure) {
    auto config = AsyncConfig();
    config.offload_config.offload_force_evict = true;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    Land(*service, owner, {"k"}, /*ok=*/false);

    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_FALSE(Inspect(*service, "k").exists);
    EXPECT_TRUE(Take(*service, owner).empty());
}

TEST_F(OffloadOnEvictAsyncTest, AFullOwnerHoldsBackOnlyItsOwnObjects) {
    auto config = AsyncConfig();
    config.offload_config.offloading_queue_limit = 4;  // room 2
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner a = MountOwner(*service, "seg_a", 0x300000000);
    const Owner b = MountOwner(*service, "seg_b", 0x400000000);
    // a's keys are the oldest, so its room fills first.
    for (int i = 0; i < 4; ++i) {
        Put(*service, a, "a" + std::to_string(i), seconds(100 - i));
    }
    Put(*service, b, "b0", seconds(10));
    const int64_t no_room = Metrics().get_offload_evict_no_room();

    peer.RunBatchEvictForTesting(1.0, 1.0);

    EXPECT_EQ(Sorted(Take(*service, a)),
              (std::vector<std::string>{"a0", "a1"}));
    EXPECT_EQ(Take(*service, b), std::vector<std::string>{"b0"});
    EXPECT_EQ(peer.OffloadsInFlight().objects(a.client_id), 2u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(b.client_id), 1u);
    EXPECT_EQ(Metrics().get_offload_evict_no_room(), no_room + 2);
    // Kept, not dropped.
    EXPECT_EQ(Inspect(*service, "a3").memory, 1u);
    EXPECT_FALSE(Inspect(*service, "a3").offloading);
}

// The trigger holds a round back while no owner has room, and after a round
// that got nothing done until the backoff passes or an offload ends. A round
// over which an offload ended does not back off: what it found shut may have
// opened meanwhile.
TEST_F(OffloadOnEvictAsyncTest, TheTriggerWaitsForRoomAndBacksOff) {
    auto config = AsyncConfig();
    config.offload_config.offload_on_evict_backoff_ms = 600'000;
    config.offload_config.offloading_queue_limit = 4;  // room 2
    config.eviction_high_watermark_ratio = 0.0;
    config.eviction_ratio = 1.0;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 3);
    // Memory no round may take, so usage stays over the watermark.
    Put(*service, owner, "held", seconds(-600));

    ASSERT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_FALSE(peer.InEvictionBackoffForTesting());
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 2u);
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kNoRoom);
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kBackoff);
    ASSERT_EQ(Sorted(Take(*service, owner)),
              (std::vector<std::string>{"k0", "k1"}));

    // Room again, which ends the backoff: the key kept for want of it goes
    // next.
    Land(*service, owner, {"k0"});
    EXPECT_FALSE(peer.InEvictionBackoffForTesting());
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_EQ(Take(*service, owner), std::vector<std::string>{"k2"});
    // A round that finds nothing it may take (k2 is pinned by its copy), but
    // over which a copy ended, does not back off ...
    Land(*service, owner, {"k1"});
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_FALSE(peer.InEvictionBackoffForTesting());
    // ... the next one, with nothing ended meanwhile, does, and holds the
    // next back; a new put does not lift that ...
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_TRUE(peer.InEvictionBackoffForTesting());
    Put(*service, owner, "k3", seconds(1));
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kBackoff);
    // ... but an offload that ends does.
    Land(*service, owner, {"k2"});
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_EQ(Take(*service, owner), std::vector<std::string>{"k3"});
}

// Memory goes as copies land, so usage stays over the watermark while they
// are in flight, and every put that allocates there notifies the eviction
// coordinator. A tick that finds no room backs off until a copy ends or the
// backoff passes, and those puts do not end it, so the running thread does
// not run a tick for each. (That they do not end the pacing after a round
// that did something either is the coordinator's
// CoalescedHighWatermarkWakesOnlyWhenIdle.)
TEST_F(OffloadOnEvictAsyncTest, PutsOverTheWatermarkDoNotEndTheBackoff) {
    constexpr int64_t kBackoffMs = 100;
    auto config = AsyncConfig();
    config.offload_config.offloading_queue_limit = 2;  // room 1
    config.offload_config.offload_on_evict_backoff_ms = kBackoffMs;
    // The eviction thread runs.
    auto service = std::make_unique<MasterService>(config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 20);  // 20 of 32 MiB, watermark 0.5
    // The thread queues one copy, and its owner is full: every tick after it
    // finds no room.
    const auto deadline = std::chrono::steady_clock::now() + seconds(10);
    while (peer.OffloadsInFlight().objects(owner.client_id) == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(milliseconds(1));
    }
    ASSERT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 1u);

    const int64_t ticks_before =
        Metrics().get_offload_evict_round_skipped("no_room");
    const auto start = std::chrono::steady_clock::now();
    constexpr int kPuts = 300;
    for (int i = 0; i < kPuts; ++i) {
        ASSERT_TRUE(TryPut(*service, owner, "p"));
        ASSERT_TRUE(service->Remove("p", TenantId::Default(), true));
    }
    const auto elapsed_ms = std::chrono::duration_cast<milliseconds>(
                                std::chrono::steady_clock::now() - start)
                                .count();
    const int64_t ticks =
        Metrics().get_offload_evict_round_skipped("no_room") - ticks_before;
    // At most one tick per backoff, and one at each edge: not one per put,
    // nor one per idle_sleep (10 ms).
    EXPECT_LE(ticks, elapsed_ms / kBackoffMs + 2)
        << "elapsed_ms=" << elapsed_ms;
}

// A failed allocation with enough copies in flight to cover a round waits for
// them to land instead of queueing more.
TEST_F(OffloadOnEvictAsyncTest, AFailedAllocationWaitsForTheLandingsInFlight) {
    auto config = AsyncConfig();
    config.eviction_ratio = 0.05;  // a round's worth: 1.6 MiB
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 4);
    peer.RunBatchEvictForTesting(0.5, 0.5);
    ASSERT_EQ(peer.OffloadsInFlight().objects(), 2u);  // 2 MiB in flight

    const int64_t waits = Metrics().get_offload_evict_waited_for_frees();
    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(),
              Tick::kWaitForLandings);
    EXPECT_FALSE(MasterServiceTestPeer::NeedMemEviction(*service).load());
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 2u);
    EXPECT_EQ(Metrics().get_offload_evict_waited_for_frees(), waits + 1);

    // With less in flight than a round frees, the failed allocation runs one.
    Land(*service, owner, Take(*service, owner));
    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    EXPECT_GT(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(Metrics().get_offload_evict_waited_for_frees(), waits + 1);
}

// One owner's store took its copies and hangs. Once it has made no progress
// for --offload_on_evict_stall_ms its copies stop counting as memory about
// to be freed and it gets no more, so eviction goes on with the healthy owner
// and its puts keep succeeding.
TEST_F(OffloadOnEvictAsyncTest, AStuckOwnerDoesNotStallThePool) {
    auto config = AsyncConfig();
    // Long enough that the healthy owner, which lands every iteration, never
    // looks stalled however slow the machine.
    config.offload_config.offload_on_evict_stall_ms = 2000;
    config.offload_config.offload_on_evict_backoff_ms = 20;
    config.eviction_high_watermark_ratio = 0.9;
    config.eviction_ratio = 0.05;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner a = MountOwner(*service, "seg_a", 0x300000000);
    const Owner b = MountOwner(*service, "seg_b", 0x400000000);
    for (int i = 0; i < 30; ++i) {
        Put(*service, b, "b" + std::to_string(i), seconds(1000 - i));
    }
    for (int i = 0; i < 26; ++i) {
        Put(*service, a, "a" + std::to_string(i), seconds(100 - i));
    }
    // A's writer fills it; the rounds queue B's oldest keys, and B's store
    // takes them and never reports.
    int fresh = 0;
    auto drive = [&](int puts) {
        int ok = 0;
        for (int i = 0; i < puts; ++i) {
            ok += TryPut(*service, a, "x" + std::to_string(fresh++));
            // As the eviction thread would.
            EXPECT_TRUE(peer.WaitOutEvictionBackoffForTesting());
            peer.RunAsyncOffloadEvictionTickForTesting();
            const auto landed = Take(*service, a);
            if (!landed.empty()) {
                Land(*service, a, landed);
            }
            Take(*service, b);
        }
        return ok;
    };
    drive(20);
    const uint64_t stuck = peer.OffloadsInFlight().objects(b.client_id);
    ASSERT_GT(stuck, 0u);

    ASSERT_TRUE(WaitForAStall(peer));
    EXPECT_GE(drive(100), 95);
    EXPECT_EQ(peer.OffloadsInFlight().objects(b.client_id), stuck);
    EXPECT_GT(Metrics().get_offload_evict_freed(), 0);
    // A tenant run does not count B's stuck copies either.
    const uint64_t before = peer.OffloadsInFlight().objects(a.client_id);
    peer.EvictNamespaceMemory(TenantId::Default(), kObject);
    EXPECT_EQ(peer.OffloadsInFlight().objects(a.client_id), before + 1);
}

// An owner that keeps landing, however slowly, stays live: its copies in
// flight keep counting, and they stop counting once it stalls.
TEST_F(OffloadOnEvictAsyncTest, ASlowOwnerCountsUntilItStalls) {
    auto config = AsyncConfig();
    config.offload_config.offload_on_evict_stall_ms = 2000;
    config.offload_config.offloading_queue_limit = 8;  // room 4
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 20);  // 20 of 32 MiB, watermark 0.5

    ASSERT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
    auto taken = Take(*service, owner);
    ASSERT_EQ(taken.size(), 4u);
    // 16 of 32 MiB once the 4 copies land.
    for (int i = 0; i < 2; ++i) {
        Land(*service, owner, {taken[i]});
        EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kIdle)
            << i;
    }
    // Quiet past the window: 18 MiB used, nothing counted as on its way out,
    // and no room on a stalled owner.
    ASSERT_TRUE(WaitForAStall(peer));
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kNoRoom);
    peer.PublishOffloadGaugesForTesting();
    EXPECT_EQ(Metrics().get_offload_evict_stalled_bytes(),
              static_cast<int64_t>(2 * kObject));
    // A landing is progress again.
    Land(*service, owner, {taken[2]});
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kIdle);
}

// While waiting for the copies in flight, a round still frees the memory of
// objects that are already on disk.
TEST_F(OffloadOnEvictAsyncTest, WaitingForLandingsStillFreesWhatIsOnDisk) {
    auto config = AsyncConfig();
    config.eviction_ratio = 0.05;  // a round's worth: 1.6 MiB
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    // On disk and in memory: read while its copy was in flight.
    Put(*service, owner, "on_disk", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"on_disk"});
    ASSERT_TRUE(service->GetReplicaList("on_disk", TenantId::Default()));
    Land(*service, owner, {"on_disk"});
    ASSERT_EQ(Inspect(*service, "on_disk").memory, 1u);
    // 2 MiB in flight.
    Put(*service, owner, "k0", seconds(100));
    Put(*service, owner, "k1", seconds(99));
    peer.RunBatchEvictForTesting(0.6, 0.6);
    ASSERT_EQ(peer.OffloadsInFlight().objects(), 2u);
    ExpireLease(*service, "on_disk");  // the read's lease ends

    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(),
              Tick::kWaitForLandings);
    EXPECT_EQ(Inspect(*service, "on_disk").memory, 0u);
    EXPECT_EQ(Inspect(*service, "on_disk").disk, 1u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 2u);
}

// A failed allocation waits only on stores that are landing now: one that
// has ended no copy for max(5 x backoff, 1 s) is not waited on.
TEST_F(OffloadOnEvictAsyncTest, AWaitWithNoLandingsGivesUp) {
    auto config = AsyncConfig();
    config.offload_config.offload_on_evict_backoff_ms = 20;  // wait at most 1 s
    config.eviction_ratio = 0.05;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 4);
    peer.RunBatchEvictForTesting(0.5, 0.5);
    ASSERT_EQ(peer.OffloadsInFlight().objects(), 2u);

    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(),
              Tick::kWaitForLandings);
    // The failed allocations go on; once the store has been quiet for the
    // wait, a round runs.
    Tick tick = Tick::kWaitForLandings;
    EXPECT_TRUE(WaitFor([&] {
        EXPECT_TRUE(peer.WaitOutEvictionBackoffForTesting());
        MasterServiceTestPeer::NeedMemEviction(*service) = true;
        tick = peer.RunAsyncOffloadEvictionTickForTesting();
        return tick != Tick::kWaitForLandings;
    }));
    EXPECT_EQ(tick, Tick::kRan);
    EXPECT_GT(peer.OffloadsInFlight().objects(), 2u);
}

// A copy whose task ended (here it expired) is reported late: its source may
// have been freed and reused meanwhile, so its bytes are not registered.
TEST_F(OffloadOnEvictAsyncTest, ALateReportOfAnEndedCopyIsNotRegistered) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    ASSERT_NE(tokens_["k"], 0u);
    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::hours(1));
    const int64_t stale = Metrics().get_offload_evict_stale_landing();

    Land(*service, owner, {"k"});

    EXPECT_EQ(Metrics().get_offload_evict_stale_landing(), stale + 1);
    const Held held = Inspect(*service, "k");
    EXPECT_EQ(held.memory, 1u);
    EXPECT_EQ(held.disk, 0u);
}

// Only the copy the task waits for counts: the report of an earlier copy of
// the same key neither registers nor ends the current one.
TEST_F(OffloadOnEvictAsyncTest, AReportOfAnotherCopyLeavesTheCurrentOneAlone) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    const uint64_t first = tokens_["k"];
    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::hours(1));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    ASSERT_NE(tokens_["k"], first);

    LandAs(*service, owner, "k", first);
    EXPECT_TRUE(Inspect(*service, "k").offloading);
    EXPECT_EQ(Inspect(*service, "k").disk, 0u);
    LandAs(*service, owner, "k", first, /*ok=*/false);
    EXPECT_TRUE(Inspect(*service, "k").offloading);

    Land(*service, owner, {"k"});
    EXPECT_FALSE(Inspect(*service, "k").offloading);
    EXPECT_EQ(Inspect(*service, "k").disk, 1u);
    EXPECT_EQ(Inspect(*service, "k").memory, 0u);
}

// force_evict drops an object it cannot queue only under pressure; a
// watermark round keeps it for a later copy.
TEST_F(OffloadOnEvictAsyncTest, ForceEvictDropsOnlyUnderPressure) {
    auto config = AsyncConfig();
    config.offload_config.offloading_queue_limit = 2;  // room 1
    config.offload_config.offload_force_evict = true;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 3);

    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(Inspect(*service, "k0").offloading);
    EXPECT_EQ(Inspect(*service, "k1").memory, 1u);
    EXPECT_EQ(Inspect(*service, "k2").memory, 1u);

    // The kept keys kept their rank: the next round under pressure meets
    // them at once.
    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(Inspect(*service, "k0").offloading);
    EXPECT_FALSE(Inspect(*service, "k1").exists);
    EXPECT_FALSE(Inspect(*service, "k2").exists);
}

TEST_F(OffloadOnEvictAsyncTest, WithoutForceEvictPressureNeverDrops) {
    auto config = AsyncConfig();
    config.offload_config.offloading_queue_limit = 2;  // room 1
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 2);

    MasterServiceTestPeer::NeedMemEviction(*service) = true;
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(Inspect(*service, "k0").offloading);
    EXPECT_EQ(Inspect(*service, "k1").memory, 1u);
}

// A remove cancels a copy still queued. Once a store took it, the remove
// (forced or not, one key or all) still goes through at once, but the
// source's memory is detached and held for the copy until it is reported, so
// it is not reused while the store reads it, and the report brings nothing
// back.
TEST_F(OffloadOnEvictAsyncTest, ARemoveCancelsAQueuedCopyAndDetachesATakenOne) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 3);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(peer.OffloadsInFlight().objects(), 3u);

    EXPECT_TRUE(service->Remove("k0", TenantId::Default(), false));
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 2u);
    EXPECT_EQ(Sorted(Take(*service, owner)),
              (std::vector<std::string>{"k1", "k2"}));
    const uint64_t source = SourceAddress(*service, "k1");
    const int64_t detached = Metrics().get_offload_evict_detached();

    EXPECT_TRUE(service->Remove("k1", TenantId::Default(), true));
    EXPECT_FALSE(Inspect(*service, "k1").exists);
    EXPECT_FALSE(service->GetReplicaList("k1", TenantId::Default()));
    // Still charged to the owner: its store is still copying.
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 2u);
    // An upsert of a key whose copy is taken waits, as before.
    auto upsert = service->UpsertStart(owner.client_id, "k2",
                                       TenantId::Default(), kObject, {});
    ASSERT_FALSE(upsert.has_value());
    EXPECT_EQ(upsert.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    EXPECT_EQ(service->RemoveAll(true), 1);
    EXPECT_FALSE(Inspect(*service, "k2").exists);
    EXPECT_EQ(Metrics().get_offload_evict_detached(), detached + 2);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 2u);

    // The detached memory is not handed to the next write ...
    Put(*service, owner, "k1", seconds(1));
    EXPECT_NE(SourceAddress(*service, "k1"), source);
    // ... and the copies' reports neither register nor resurrect anything.
    Land(*service, owner, {"k1"});
    Land(*service, owner, {"k2"}, /*ok=*/false);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
    const Held k1 = Inspect(*service, "k1");
    EXPECT_EQ(k1.memory, 1u);
    EXPECT_EQ(k1.disk, 0u);
    EXPECT_FALSE(Inspect(*service, "k2").exists);
    auto batch = service->BatchRemove({"k1"}, TenantId::Default(), false);
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_TRUE(batch[0].has_value());
}

// A managed weight member's move to cold storage, which the weight manager
// queues itself, is tracked too, but takes no eviction room. When such
// objects are removed after their store took the copies, each source is held
// for its own copy, so none is freed while its store may still read it; each
// goes with its copy's report, its disk, or once its copy would have expired.
TEST_F(OffloadOnEvictAsyncTest, AWeightMoveKeepsItsSourceButTakesNoRoom) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    WeightRevisionMetadata revision;
    revision.manifest.payload_group_id = "weights";
    for (const std::string key : {"w0", "w1", "w2"}) {
        PutWeight(*service, owner, key, "weights", seconds(10));
        ASSERT_TRUE(
            peer.QueueManagedWeightMemberOffloadForTesting(revision, key));
    }
    ASSERT_EQ(Sorted(Take(*service, owner)),
              (std::vector<std::string>{"w0", "w1", "w2"}));
    EXPECT_NE(tokens_["w0"], 0u);
    EXPECT_NE(tokens_["w1"], tokens_["w0"]);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    const int64_t detached = Metrics().get_offload_evict_detached();

    for (const std::string key : {"w0", "w1", "w2"}) {
        EXPECT_TRUE(service->Remove(key, TenantId::Default(), true));
        EXPECT_FALSE(Inspect(*service, key).exists);
    }
    EXPECT_EQ(Metrics().get_offload_evict_detached(), detached + 3);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 3u);

    // A report frees its own copy's source only.
    Land(*service, owner, {"w2"});
    EXPECT_FALSE(Inspect(*service, "w2").exists);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 2u);
    // Before their copies would have expired the rest stay; their disk takes
    // them.
    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::minutes(1));
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 2u);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(owner.client_id));
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
}

// BatchReplicaClear takes no lease into account but the object's own, which
// a lease-free copy does not hold: it detaches the source of a taken copy
// too, whether it clears the whole object or the copy's segment.
TEST_F(OffloadOnEvictAsyncTest,
       ABatchReplicaClearDetachesTheSourceOfATakenCopy) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 2);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner).size(), 2u);
    const uint64_t source = SourceAddress(*service, "k0");

    auto cleared = service->BatchReplicaClear({"k0"}, owner.client_id, "");
    ASSERT_TRUE(cleared.has_value());
    EXPECT_EQ(*cleared, std::vector<std::string>{"k0"});
    cleared =
        service->BatchReplicaClear({"k1"}, owner.client_id, owner.segment);
    ASSERT_TRUE(cleared.has_value());
    EXPECT_EQ(*cleared, std::vector<std::string>{"k1"});
    EXPECT_FALSE(Inspect(*service, "k0").exists);
    EXPECT_FALSE(Inspect(*service, "k1").exists);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 2u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 2u);

    Put(*service, owner, "other", seconds(1));
    EXPECT_NE(SourceAddress(*service, "other"), source);
    Land(*service, owner, {"k0", "k1"});
    EXPECT_FALSE(Inspect(*service, "k0").exists);
    EXPECT_FALSE(Inspect(*service, "k1").exists);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
}

// Clearing only the segment of a taken copy's source keeps the rest of the
// object. The source is detached as above and leaves the object as any
// removed replica does: a dynamic replica it was is forgotten.
TEST_F(OffloadOnEvictAsyncTest, ASourceDetachedFromAKeptObjectIsForgotten) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner a = MountOwner(*service, "seg_a", 0x300000000);
    const Owner b = MountOwner(*service, "seg_b", 0x400000000);
    ReplicateConfig config;
    config.replica_num = 2;
    config.preferred_segments = {a.segment, b.segment};
    ASSERT_TRUE(
        service
            ->PutStart(a.client_id, "k", TenantId::Default(), kObject, config)
            .has_value());
    ASSERT_TRUE(
        service
            ->PutEnd(a.client_id, "k", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    // The replica on seg_b is held, so eviction copies the one on seg_a, a
    // dynamic replica.
    ReplicaPin held;
    ReplicaID source_id = 0;
    {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            service.get(),
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), "k"});
        ASSERT_TRUE(accessor.Exists());
        ObjectMetadata& metadata = accessor.Get();
        ASSERT_EQ(metadata.GetAllReplicas().size(), 2u);
        for (size_t i = 0; i < 2; ++i) {
            Replica* replica =
                metadata.GetReplicaByID(metadata.GetAllReplicas()[i].id());
            ASSERT_NE(replica, nullptr);
            if (replica->get_segment_names().at(0) == b.segment) {
                held = replica->Pin();
            } else {
                source_id = replica->id();
            }
        }
        ASSERT_TRUE(held);
        ASSERT_NE(source_id, 0u);
        metadata.MarkDynamicReplica(source_id, {});
    }
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, a), std::vector<std::string>{"k"});

    auto cleared = service->BatchReplicaClear({"k"}, a.client_id, a.segment);
    ASSERT_TRUE(cleared.has_value());
    EXPECT_EQ(*cleared, std::vector<std::string>{"k"});
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 1u);
    {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            service.get(), TenantId::Default(), "k");
        ASSERT_TRUE(accessor.Exists());
        EXPECT_EQ(accessor.Get().CountReplicas(&Replica::fn_is_memory_replica),
                  1u);
        EXPECT_EQ(accessor.GetState().offloading_task(), nullptr);
        EXPECT_EQ(accessor.Get().DynamicReplicas().count(source_id), 0u);
    }

    // The copy's report frees the detached source and registers nothing.
    Land(*service, a, {"k"});
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    const Held k = Inspect(*service, "k");
    EXPECT_EQ(k.memory, 1u);
    EXPECT_EQ(k.disk, 0u);
    {
        // Let go under the key's lock, as a task does.
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            service.get(),
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), "k"});
        held.Reset();
    }
}

// A detached source whose copy is never reported goes when the copy would
// have expired, or when its owner's disk goes.
TEST_F(OffloadOnEvictAsyncTest, ADetachedSourceGoesWithTheReaperOrTheDisk) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 2);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner).size(), 2u);
    ASSERT_TRUE(service->Remove("k0", TenantId::Default(), false));
    ASSERT_EQ(peer.OffloadsInFlight().detached_sources(), 1u);
    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::hours(1));
    // k1's copy expired too; k0's detached source went with its own.
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);

    Put(*service, owner, "k2", seconds(5));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner).size(), 2u);  // k1 again, and k2
    ASSERT_TRUE(service->Remove("k2", TenantId::Default(), false));
    ASSERT_EQ(peer.OffloadsInFlight().detached_sources(), 1u);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(owner.client_id));
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
}

TEST_F(OffloadOnEvictAsyncTest, UnmountingTheDiskEndsTheCopiesQueuedToIt) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 2);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner).size(), 2u);

    ASSERT_TRUE(service->UnmountLocalDiskSegment(owner.client_id));

    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 0u);
    for (const char* key : {"k0", "k1"}) {
        const Held held = Inspect(*service, key);
        EXPECT_EQ(held.memory, 1u) << key;
        EXPECT_FALSE(held.offloading) << key;
    }
    // Unpinned: a remove no longer waits for a copy.
    EXPECT_TRUE(service->Remove("k0", TenantId::Default(), false));
}

TEST_F(OffloadOnEvictAsyncTest, TheReaperReleasesACopyThatNeverReports) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner).size(), 1u);

    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::hours(1));

    EXPECT_FALSE(Inspect(*service, "k").offloading);
    EXPECT_EQ(Inspect(*service, "k").memory, 1u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
}

// A copy its store never takes ends with the reaper, and its mailbox entry
// with it: the next round queues the key again and the store gets only that
// copy. Left behind, the entry would refuse every push of the key
// (OBJECT_ALREADY_EXISTS) and hand the store a copy no task waits for.
TEST_F(OffloadOnEvictAsyncTest, ACopyNeverTakenCanBeQueuedAgainAfterItExpires) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_TRUE(Inspect(*service, "k").offloading);

    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::hours(1));
    ASSERT_FALSE(Inspect(*service, "k").offloading);
    ASSERT_EQ(peer.OffloadsInFlight().objects(), 0u);

    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_TRUE(Inspect(*service, "k").offloading);
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 1u);
    ASSERT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
    Land(*service, owner, {"k"});
    const Held held = Inspect(*service, "k");
    EXPECT_EQ(held.memory, 0u);
    EXPECT_EQ(held.disk, 1u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
}

// A tracked copy ends by its entry's deadline, with the entry
// (EndExpiredOffloads); the namespace reaper leaves its task alone. A task it
// ended first would leave the entry holding the owner's room and refusing
// the key's next copy.
TEST_F(OffloadOnEvictAsyncTest, OnlyItsEntryEndsATrackedCopy) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    Put(*service, owner, "k", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, owner).size(), 1u);

    const auto later = std::chrono::system_clock::now() + std::chrono::hours(1);
    peer.DiscardExpiredProcessingReplicas(TenantId::Default(), later);
    EXPECT_TRUE(Inspect(*service, "k").offloading);
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 1u);

    peer.DiscardExpiredForTesting(later);
    EXPECT_FALSE(Inspect(*service, "k").offloading);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
}

// A store whose heartbeat reply was lost never reports the copies it took.
// They fill its room and it stalls, so every tick finds no room (then backs
// off) and runs no round, which would sweep them. The eviction thread still
// ends them by their deadline, not up to a whole timeout after its last
// sweep, and the store has room again.
TEST_F(OffloadOnEvictAsyncTest, CopiesThatNeverReportEndByTheirDeadline) {
    auto config = AsyncConfig();
    config.offload_config.offload_on_evict_backoff_ms = 600'000;
    config.offload_config.offload_on_evict_stall_ms = 100;
    config.offload_config.offloading_queue_limit = 4;  // room 2
    config.eviction_high_watermark_ratio = 0.0;
    config.eviction_ratio = 1.0;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 3);
    // Memory no round may take, so usage stays over the watermark.
    Put(*service, owner, "held", seconds(-600));
    const auto timeout = seconds(config.put_start_release_timeout_sec);

    // The ticks run on a test clock. The round that queues the copies is
    // the thread's last sweep, and it runs 300 s on: as a later round that
    // queued others would.
    MasterServiceTestPeer::AsyncSweeps swept;
    const auto queued_after = std::chrono::system_clock::now();
    ASSERT_EQ(
        peer.RunAsyncEvictionTickForTesting(queued_after + seconds(300), swept),
        Tick::kRan);
    const auto queued_before = std::chrono::system_clock::now();
    ASSERT_EQ(Sorted(Take(*service, owner)),
              (std::vector<std::string>{"k0", "k1"}));
    ASSERT_TRUE(WaitForAStall(peer));

    // Short of their deadline the copies hold the room ...
    EXPECT_EQ(peer.RunAsyncEvictionTickForTesting(
                  queued_after + timeout - seconds(1), swept),
              Tick::kNoRoom);
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 2u);
    EXPECT_TRUE(Inspect(*service, "k0").offloading);
    // ... and by it they end, which ends the backoff.
    EXPECT_EQ(
        peer.RunAsyncEvictionTickForTesting(queued_before + timeout, swept),
        Tick::kBackoff);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_FALSE(Inspect(*service, "k0").offloading);
    EXPECT_FALSE(Inspect(*service, "k1").offloading);
    EXPECT_FALSE(peer.InEvictionBackoffForTesting());
    EXPECT_EQ(peer.RunAsyncEvictionTickForTesting(
                  queued_before + timeout + seconds(1), swept),
              Tick::kRan);
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 2u);
}

// A tenant's own eviction counts what the tenant already has in flight.
TEST_F(OffloadOnEvictAsyncTest, ATenantRunCountsWhatItHasInFlight) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 6);
    peer.RunBatchEvictForTesting(0.3, 0.3);
    ASSERT_EQ(peer.OffloadsInFlight().bytes(TenantId::Default()), 2 * kObject);

    peer.EvictNamespaceMemory(TenantId::Default(), 2 * kObject);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 2u);

    peer.EvictNamespaceMemory(TenantId::Default(), 3 * kObject);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 3u);
    EXPECT_EQ(Sorted(Take(*service, owner)),
              (std::vector<std::string>{"k0", "k1", "k2"}));
}

// A round ends once every owner is full: the keys it did not reach keep
// their rank, and the walk does not go on through keys it cannot queue.
TEST_F(OffloadOnEvictAsyncTest, ARoundEndsOnceEveryOwnerIsFull) {
    auto config = AsyncConfig();
    config.offload_config.offloading_queue_limit = 2;  // room 1
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    PutAll(*service, owner, "k", 24);
    const int64_t no_room = Metrics().get_offload_evict_no_room();

    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(Metrics().get_offload_evict_no_room(), no_room + 1);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(Metrics().get_offload_evict_no_room(), no_room + 2);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 1u);
    // The room that frees goes to the oldest key left.
    Land(*service, owner, Take(*service, owner));
    Put(*service, owner, "newer", seconds(1));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(Take(*service, owner), std::vector<std::string>{"k1"});
}

// A writer that outruns the store: whatever room frees goes to the oldest
// keys still in memory, never to the newer ones written meanwhile.
TEST_F(OffloadOnEvictAsyncTest, UnderSustainedOverloadTheOldestKeysLeaveFirst) {
    auto config = AsyncConfig();
    config.offload_config.offloading_queue_limit = 16;  // room 8
    config.offload_config.offload_on_evict_backoff_ms = 20;
    config.eviction_ratio = 0.05;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    constexpr int kOld = 20;
    PutAll(*service, owner, "old", kOld);  // 20 of 32 MiB, watermark 0.5

    std::deque<std::string> store;
    std::vector<std::string> landed;
    // The tick each key was handed to the store at. A store gets a
    // heartbeat's keys in no particular order, so the order is told by tick.
    std::unordered_map<std::string, int> taken_at;
    int fresh = 0;
    for (int tick = 0; tick < 60; ++tick) {
        // Two writes per tick ...
        for (int i = 0; i < 2; ++i) {
            if (TryPut(*service, owner, "fresh" + std::to_string(fresh))) {
                ++fresh;
            }
        }
        EXPECT_TRUE(peer.WaitOutEvictionBackoffForTesting());
        peer.RunAsyncOffloadEvictionTickForTesting();
        for (auto& key : Take(*service, owner)) {
            taken_at.emplace(key, tick);
            store.push_back(std::move(key));
        }
        // ... one landing.
        if (!store.empty()) {
            Land(*service, owner, {store.front()});
            landed.push_back(store.front());
            store.pop_front();
        }
    }

    ASSERT_GE(landed.size(), static_cast<size_t>(kOld));
    // Every old key was handed to the store no later than the first fresh
    // one, and its memory went as its copy landed.
    int last_old = -1;
    for (int i = 0; i < kOld; ++i) {
        const auto it = taken_at.find("old" + std::to_string(i));
        ASSERT_NE(it, taken_at.end()) << i;
        last_old = std::max(last_old, it->second);
        EXPECT_EQ(Inspect(*service, "old" + std::to_string(i)).memory, 0u) << i;
    }
    for (const auto& [key, tick] : taken_at) {
        if (key.rfind("fresh", 0) == 0) {
            EXPECT_GE(tick, last_old) << key;
        }
    }
    EXPECT_GT(fresh, 0);
}

// With force_evict, usage above (1 + watermark) / 2 is pressure too: the
// tick drops what it cannot queue. Between the watermark and that line it
// only queues, and keeps the rest.
TEST_F(OffloadOnEvictAsyncTest, ForceEvictDropsOnlyAboveThePressureLine) {
    for (const int keys : {26, 22}) {  // 0.81 and 0.69 of the pool
        auto config = AsyncConfig();
        config.offload_config.offload_force_evict = true;
        config.offload_config.offloading_queue_limit = 2;  // room 1
        auto service = Start(config);
        MasterServiceTestPeer peer(*service);
        const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
        PutAll(*service, owner, "k", keys);

        EXPECT_EQ(peer.RunAsyncOffloadEvictionTickForTesting(), Tick::kRan);
        int alive = 0;
        int queued = 0;
        for (int i = 0; i < keys; ++i) {
            const Held held = Inspect(*service, "k" + std::to_string(i));
            alive += held.exists;
            queued += held.offloading;
        }
        EXPECT_EQ(queued, 1) << keys;
        if (keys == 26) {
            // A target of 0.1 + 0.81 - 0.5 of the keys, all released.
            EXPECT_EQ(alive, 26 - 11);
        } else {
            EXPECT_EQ(alive, 22);
        }
    }
}

// Offboarding an owner ends the copies queued to it, here by freeing the
// detached source of the object its offboarding erased.
TEST_F(OffloadOnEvictAsyncTest, OffboardingAnOwnerEndsItsCopies) {
    auto service = Start();
    MasterServiceTestPeer peer(*service);
    const Owner a = MountOwner(*service, "seg_a", 0x300000000);
    const Owner b = MountOwner(*service, "seg_b", 0x400000000);
    Put(*service, a, "a0", seconds(20));
    Put(*service, b, "b0", seconds(10));
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(Take(*service, a), std::vector<std::string>{"a0"});
    ASSERT_EQ(Take(*service, b), std::vector<std::string>{"b0"});

    ClientOffboardingJob job;
    job.client_id = a.client_id;
    job.retired_session = peer.FindClientRecord(a.client_id);
    ASSERT_TRUE(job.retired_session);
    bool done = false;
    for (int i = 0; i < 20 && !done; ++i) {
        done = peer.ProcessClientOffboardingJob(job);
    }
    ASSERT_TRUE(done);

    EXPECT_EQ(peer.OffloadsInFlight().objects(a.client_id), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().objects(b.client_id), 1u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
    EXPECT_FALSE(Inspect(*service, "a0").exists);
    EXPECT_TRUE(Inspect(*service, "b0").offloading);
}

// With --offload_ordered_buckets a store takes its copies in the order
// eviction queued them: round after round, and oldest first inside a round.
// A copy cancelled before the heartbeat leaves no gap, and the copies count
// toward the owner's room as they do without the flag.
TEST_F(OffloadOnEvictAsyncTest, OrderedBucketsHandCopiesOverInQueueOrder) {
    auto config = AsyncConfig();
    config.offload_config.offload_ordered_buckets = true;
    auto service = Start(config);
    MasterServiceTestPeer peer(*service);
    ASSERT_TRUE(peer.OffloadAsync());
    const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
    // Oldest first; the names follow neither age nor hash order.
    std::vector<std::string> keys;
    for (int i = 0; i < 12; ++i) {
        keys.push_back("blk_" + std::to_string(i * 7 % 12));
        Put(*service, owner, keys.back(), seconds(10 * (12 - i)));
    }

    // Three rounds before the first heartbeat: 3, 3 and 6 copies.
    peer.RunBatchEvictForTesting(0.25, 0.25);
    peer.RunBatchEvictForTesting(0.25, 0.25);
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ASSERT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 12u);
    ASSERT_TRUE(service->Remove(keys[4], TenantId::Default(), false));

    auto expected = keys;
    expected.erase(expected.begin() + 4);
    const auto taken = Take(*service, owner);
    EXPECT_EQ(taken, expected);
    EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 11u);
    Land(*service, owner, taken);
    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(Inspect(*service, keys[0]).disk, 1u);
}

TEST_F(OffloadOnEvictAsyncTest, TheKnobNeedsOffloadOnEvict) {
    {
        auto config = AsyncConfig();
        config.offload_config.offload_on_evict = false;
        auto service = Start(config);
        MasterServiceTestPeer peer(*service);
        EXPECT_FALSE(peer.OffloadAsync());
        // Write-through, as configured.
        const Owner owner = MountOwner(*service, "seg_a", 0x300000000);
        Put(*service, owner, "k", seconds(10));
        EXPECT_EQ(Take(*service, owner), std::vector<std::string>{"k"});
        EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    }
    {
        auto config = AsyncConfig();
        config.offload_config.enable_offload = false;
        auto service = Start(config);
        EXPECT_FALSE(MasterServiceTestPeer(*service).OffloadAsync());
    }
    // Settings it cannot run with leave offload-on-evict synchronous (an
    // offload_cap_ratio outside [0, 1] is refused before, as always).
    for (const double ratio : {0.0, 0.001}) {
        auto config = AsyncConfig();
        config.offload_config.offload_cap_ratio = ratio;
        auto service = Start(config);
        EXPECT_FALSE(MasterServiceTestPeer(*service).OffloadAsync()) << ratio;
    }
    {
        auto config = AsyncConfig();
        config.offload_config.offload_on_evict_stall_ms = 0;
        auto service = Start(config);
        EXPECT_FALSE(MasterServiceTestPeer(*service).OffloadAsync());
    }
    {
        // HA with leader election and no OpLog keeps the mode.
        auto config = AsyncConfig();
        config.enable_ha = true;
        auto service = Start(config);
        EXPECT_TRUE(MasterServiceTestPeer(*service).OffloadAsync());
    }
}

// Every path at once, with the eviction thread running: writers that also
// remove, readers whose leases race the landings, stores that land, fail or
// drop their copies, and disks that come and go. Nothing may crash or hang,
// and once the reaper has run no copy is left in flight, no task or detached
// source or invalid object is left, and the eviction index files exactly the
// objects eviction can take memory from. The load runs until it has made
// enough progress, however long that takes on the machine.
class OffloadOnEvictAsyncStressTest
    : public OffloadOnEvictAsyncTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(OffloadOnEvictAsyncStressTest, ConcurrentPutsLandingsRemovesUnmounts) {
    constexpr size_t kSmall = 256 << 10;
    constexpr int kOwners = 3;
    constexpr int kWriters = 6;
    constexpr int kKeysPerWriter = 4000;
    constexpr uint64_t kPuts = 5000;
    constexpr uint64_t kLandings = 500;
    constexpr uint64_t kUnmounts = 5;
    auto config = AsyncConfig();
    config.offload_config.offload_on_evict_backoff_ms = 20;
    config.offload_config.offload_force_evict = GetParam();
    config.default_kv_lease_ttl = 20;
    config.eviction_high_watermark_ratio = 0.7;
    config.put_start_discard_timeout_sec = 1;
    config.put_start_release_timeout_sec = 2;
    config.offload_config.offloading_queue_limit = 32;  // room 16
    auto service = std::make_unique<MasterService>(config);
    ASSERT_EQ(ErrorCode::OK, service->Start());
    MasterServiceTestPeer peer(*service);
    ASSERT_TRUE(peer.OffloadAsync());
    std::vector<Owner> owners;
    for (int i = 0; i < kOwners; ++i) {
        owners.push_back(MountOwner(*service, "seg_" + std::to_string(i),
                                    0x300000000ull + (uint64_t(i) << 32)));
    }
    auto key_of = [](int w, size_t i) {
        return "w" + std::to_string(w) + "_" + std::to_string(i);
    };
    auto put = [&](const Owner& owner, const std::string& key) {
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        replicate.preferred_segments = {owner.segment};
        return service
                   ->PutStart(owner.client_id, key, TenantId::Default(), kSmall,
                              replicate)
                   .has_value() &&
               service
                   ->PutEnd(owner.client_id, key, TenantId::Default(),
                            ReplicaType::MEMORY)
                   .has_value();
    };
    auto report = [&](const Owner& owner, std::vector<OffloadTaskItem> items,
                      bool ok) {
        std::vector<StorageObjectMetadata> metadatas;
        for (const auto& item : items) {
            metadatas.push_back(StorageObjectMetadata{
                .bucket_id = 1,
                .offset = 0,
                .key_size = static_cast<int64_t>(item.key.size()),
                .data_size = ok ? item.size : -1,
                .transport_endpoint = owner.segment + ":rpc"});
        }
        return service->NotifyOffloadSuccess(owner.client_id, items, metadatas);
    };

    std::atomic<bool> stop_load{false};
    std::atomic<bool> stop_stores{false};
    std::atomic<uint64_t> puts_ok{0};
    std::atomic<uint64_t> landed{0};
    std::atomic<uint64_t> unmounts{0};
    std::vector<std::atomic<size_t>> written(kWriters);
    std::vector<std::thread> load;
    std::vector<std::thread> stores;
    for (int w = 0; w < kWriters; ++w) {
        load.emplace_back([&, w] {
            std::mt19937 rng(1234 + w);
            size_t i = 0;
            while (!stop_load && i < kKeysPerWriter) {
                if (put(owners[randomIndex(kOwners, rng)], key_of(w, i))) {
                    ++puts_ok;
                    written[w] = ++i;
                } else {
                    std::this_thread::sleep_for(milliseconds(1));
                }
                if (i > 8 && randomIndex(8, rng) == 0) {
                    service->Remove(key_of(w, randomIndex(i, rng)),
                                    TenantId::Default(),
                                    randomIndex(2, rng) == 0);
                }
                if (i > 8 && randomIndex(64, rng) == 0) {
                    service->BatchRemove({key_of(w, randomIndex(i, rng)),
                                          key_of(w, randomIndex(i, rng))},
                                         TenantId::Default(), false);
                }
                if (i > 8 && randomIndex(256, rng) == 0) {
                    service->BatchReplicaClear({key_of(w, randomIndex(i, rng))},
                                               owners[0].client_id, "");
                }
            }
        });
    }
    for (int r = 0; r < 2; ++r) {
        load.emplace_back([&, r] {
            std::mt19937 rng(99 + r);
            while (!stop_load) {
                const size_t w = randomIndex(kWriters, rng);
                const size_t n = written[w].load();
                if (n > 0) {
                    service->GetReplicaList(key_of(w, randomIndex(n, rng)),
                                            TenantId::Default());
                }
                std::this_thread::sleep_for(std::chrono::microseconds(200));
            }
        });
    }
    load.emplace_back([&] {
        std::mt19937 rng(5);
        while (!stop_load) {
            std::this_thread::sleep_for(
                milliseconds(randomUniform<int>(50, 200, rng)));
            const Owner& owner = owners[randomIndex(kOwners, rng)];
            service->UnmountLocalDiskSegment(owner.client_id);
            std::this_thread::sleep_for(milliseconds(30));
            service->MountLocalDiskSegment(owner.client_id, true);
            ++unmounts;
        }
    });
    stores.emplace_back([&] {
        while (!stop_stores) {
            for (const auto& owner : owners) {
                service->Ping(owner.client_id);
            }
            std::this_thread::sleep_for(milliseconds(200));
        }
    });
    for (int o = 0; o < kOwners; ++o) {
        stores.emplace_back([&, o] {
            std::mt19937 rng(7 + o);
            const Owner& owner = owners[o];
            while (!stop_stores) {
                auto tasks =
                    service->OffloadObjectHeartbeat(owner.client_id, true);
                if (!tasks || tasks->empty()) {
                    std::this_thread::sleep_for(milliseconds(2));
                    continue;
                }
                std::vector<OffloadTaskItem> ok, failed;
                for (auto& task : *tasks) {
                    const size_t dice = randomIndex(100, rng);
                    if (dice < 3) {
                        continue;  // never reported: the reaper's
                    }
                    (dice < 12 ? failed : ok).push_back(std::move(task));
                }
                std::this_thread::sleep_for(
                    milliseconds(randomUniform<int>(0, 5, rng)));
                const size_t count = ok.size();
                if (!ok.empty() && report(owner, std::move(ok), true)) {
                    landed += count;
                }
                if (!failed.empty()) {
                    report(owner, std::move(failed), false);
                }
            }
        });
    }

    const bool progressed = WaitFor(
        [&] {
            return puts_ok.load() >= kPuts && landed.load() >= kLandings &&
                   unmounts.load() >= kUnmounts;
        },
        std::chrono::minutes(5));
    stop_load = true;
    for (auto& thread : load) {
        thread.join();
    }
    stop_stores = true;
    for (auto& thread : stores) {
        thread.join();
    }
    EXPECT_TRUE(progressed)
        << "puts=" << puts_ok.load() << " landed=" << landed.load()
        << " unmounts=" << unmounts.load();
    // What the stores dropped is the reaper's; what is still queued is
    // taken and failed.
    peer.StopEvictionThreadForTesting();
    peer.DiscardExpiredForTesting(std::chrono::system_clock::now() +
                                  std::chrono::hours(1));
    for (const auto& owner : owners) {
        auto rest = service->OffloadObjectHeartbeat(owner.client_id, true);
        if (rest && !rest->empty()) {
            report(owner, std::move(*rest), false);
        }
    }

    EXPECT_EQ(peer.OffloadsInFlight().objects(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().bytes(), 0u);
    EXPECT_EQ(peer.OffloadsInFlight().detached_sources(), 0u);
    for (const auto& owner : owners) {
        EXPECT_EQ(peer.OffloadsInFlight().objects(owner.client_id), 0u);
    }
    const auto due = peer.DueEvictionKeysForTesting(
        TenantId::Default(),
        std::chrono::system_clock::now() + std::chrono::hours(24));
    const std::set<std::string> filed(due.begin(), due.end());
    size_t tasks_left = 0;
    size_t invalid = 0;
    size_t left_out = 0;  // eviction could take its memory, but never meets it
    size_t misfiled = 0;  // filed with no memory eviction could take
    for (int w = 0; w < kWriters; ++w) {
        for (size_t i = 0; i < written[w]; ++i) {
            const std::string key = key_of(w, i);
            const Held held = Inspect(*service, key);
            if (held.exists) {
                tasks_left += held.offloading;
                invalid += held.memory + held.disk == 0;
            }
            MasterServiceTestPeer::MetadataAccessorRO accessor(
                service.get(), TenantId::Default(), key);
            const bool qualifies =
                accessor.Exists() &&
                metadata::LeaseEvictionIndex::Qualifies(accessor.Get());
            left_out += qualifies && !filed.contains(key);
            misfiled += !qualifies && filed.contains(key);
        }
    }
    EXPECT_EQ(tasks_left, 0u);
    EXPECT_EQ(invalid, 0u);
    EXPECT_EQ(left_out, 0u);
    EXPECT_EQ(misfiled, 0u);
}

TEST_F(OffloadOnEvictAsyncTest,
       OffloadQueueBacklogTracksAsyncEvictionLifecycle) {
    auto service = Start();
    const Owner owner = MountOwner(*service, "seg0", 0x10000000);
    // Exceed 50% high watermark (32 MiB segment -> 20 MiB puts us above 50%).
    PutAll(*service, owner, "k", 20);
    EXPECT_EQ(service->GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(service->GetOffloadQueueBacklog().queued_bytes, 0u);

    MasterServiceTestPeer(*service).RunBatchEvictForTesting(0.25, 0.25);
    const auto queued = service->GetOffloadQueueBacklog();
    ASSERT_GE(queued.queued_objects, 2u);
    EXPECT_EQ(queued.queued_bytes, queued.queued_objects * kObject);
    ASSERT_TRUE(queued.oldest_enqueued_at.has_value());

    // Early completion report (while k0 is still pending before heartbeat) and
    // a duplicate completion report must decrement once and never underflow.
    LandAs(*service, owner, "k0", /*token=*/0, /*ok=*/true);
    LandAs(*service, owner, "k0", /*token=*/0, /*ok=*/true);
    const auto after_early = service->GetOffloadQueueBacklog();
    EXPECT_EQ(after_early.queued_objects, queued.queued_objects - 1);
    EXPECT_EQ(after_early.queued_bytes, (queued.queued_objects - 1) * kObject);

    // Heartbeat drain moves remaining pending tasks in flight -> pending
    // backlog returns cleanly to zero, and duplicate post-drain completions do
    // not underflow.
    const auto taken = Take(*service, owner);
    ASSERT_EQ(taken.size(), queued.queued_objects - 1);
    const auto after_drain = service->GetOffloadQueueBacklog();
    EXPECT_EQ(after_drain.queued_objects, 0u);
    EXPECT_EQ(after_drain.queued_bytes, 0u);
    EXPECT_FALSE(after_drain.oldest_enqueued_at.has_value());

    Land(*service, owner, taken, /*ok=*/true);
    Land(*service, owner, taken, /*ok=*/true);
    EXPECT_EQ(service->GetOffloadQueueBacklog().queued_objects, 0u);
    EXPECT_EQ(service->GetOffloadQueueBacklog().queued_bytes, 0u);

    // Queue another async round and verify client unmount clears pending
    // backlog to zero.
    PutAll(*service, owner, "m", 10);
    MasterServiceTestPeer(*service).RunBatchEvictForTesting(0.25, 0.25);
    ASSERT_GT(service->GetOffloadQueueBacklog().queued_objects, 0u);
    ASSERT_TRUE(service->UnmountLocalDiskSegment(owner.client_id).has_value());
    const auto after_unmount = service->GetOffloadQueueBacklog();
    EXPECT_EQ(after_unmount.queued_objects, 0u);
    EXPECT_EQ(after_unmount.queued_bytes, 0u);
    EXPECT_FALSE(after_unmount.oldest_enqueued_at.has_value());
}

INSTANTIATE_TEST_SUITE_P(ForceEvict, OffloadOnEvictAsyncStressTest,
                         ::testing::Bool());

}  // namespace
}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
