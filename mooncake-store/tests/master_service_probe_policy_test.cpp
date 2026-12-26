#include "master_service_test_fixture.h"
#include "rpc_service.h"

#include <barrier>
#include <limits>
#include <thread>

namespace mooncake::test {

class BatchProbePolicyTest : public MasterServiceTest {
   protected:
    static constexpr GrantLeasePolicy kLastPair{ProbeLeaseMode::LastHitOnly, 2};
    static constexpr GrantLeasePolicy kTouch{ProbeLeaseMode::Touch, 0};

    void SetDeadline(MasterService& service, const std::string& key,
                     std::chrono::system_clock::time_point deadline) {
        auto hold = MasterServiceTestPeer::WriteObject(
            service, {TenantId::Default(), key});
        ASSERT_TRUE(hold);
        auto& metadata = hold->metadata();
        SpinLocker locker(&metadata.lock);
        metadata.lease_->SetDeadline(deadline);
    }

    std::chrono::system_clock::time_point Deadline(MasterService& service,
                                                   const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer(service).MakeObjectIdentityForRequest(
                key, TenantId::Default()));
        EXPECT_TRUE(accessor.Exists());
        return accessor.Exists() ? accessor.Get().EvictionDeadline()
                                 : std::chrono::system_clock::time_point{};
    }

    void ExpectResults(const std::vector<tl::expected<bool, ErrorCode>>& result,
                       const std::vector<bool>& expected) {
        ASSERT_EQ(result.size(), expected.size());
        for (size_t i = 0; i < result.size(); ++i) {
            ASSERT_TRUE(result[i].has_value()) << i;
            EXPECT_EQ(result[i].value(), expected[i]) << i;
        }
    }
};

TEST_F(BatchProbePolicyTest, NonePreservesReadAndSoftPinDeadlines) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(service, context.client_id, "key", config);
    const auto before = Deadline(service, "key");
    const auto soft_pin = GetSoftPinDeadline(service, "key");
    ASSERT_TRUE(soft_pin.has_value());

    // candidate_size is deliberately ignored in None mode.
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::None, 0},
                              {"key", "missing", "key"}, TenantId::Default()),
        {true, false, true});
    EXPECT_EQ(Deadline(service, "key"), before);
    EXPECT_EQ(GetSoftPinDeadline(service, "key"), soft_pin);

    ExpectResults(service.BatchExistKey({"key"}, TenantId::Default()), {true});
    EXPECT_GT(Deadline(service, "key"), before);
    const auto leased = Deadline(service, "key");
    ExpectResults(service.BatchProbeKey({}, {"key"}, TenantId::Default()),
                  {true});
    EXPECT_EQ(Deadline(service, "key"), leased);
}

TEST_F(BatchProbePolicyTest, TouchRefreshesOnlyReadableHitsAndPreservesLeases) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto ctx = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(service, ctx.client_id, "hit", config);
    PutCompletedObject(service, ctx.client_id, "leased", config);
    ASSERT_TRUE(
        service.PutStart(ctx.client_id, "writing", tenant, 1024, config));
    const auto writing = Deadline(service, "writing");
    const auto soft_pin = GetSoftPinDeadline(service, "hit");
    ASSERT_TRUE(soft_pin);
    ExpectResults(service.BatchExistKey({"leased"}, tenant), {true});
    const auto leased = Deadline(service, "leased");

    const auto before = std::chrono::system_clock::now();
    SetDeadline(service, "hit", before - std::chrono::seconds(2));
    ExpectResults(
        service.BatchProbeKey(
            kTouch, {"hit", "missing", "writing", "leased", "hit"}, tenant),
        {true, false, false, true, true});
    const auto after = std::chrono::system_clock::now();
    EXPECT_GE(Deadline(service, "hit"), before);
    EXPECT_LE(Deadline(service, "hit"), after);
    EXPECT_EQ(GetSoftPinDeadline(service, "hit"), soft_pin);
    EXPECT_EQ(Deadline(service, "writing"), writing);
    EXPECT_EQ(Deadline(service, "leased"), leased);
    EXPECT_GT(leased, after);
    auto removed = service.Remove("leased", tenant);
    ASSERT_FALSE(removed);
    EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
    EXPECT_TRUE(service.BatchProbeKey(kTouch, {}, tenant).empty());
}

// A local prefix hit should survive a one-key eviction, but only a real
// read lease should prevent reclaiming the last key under further pressure.
TEST_F(BatchProbePolicyTest, LocalPrefixHitChangesEvictionOrderWithoutPinning) {
    const auto tenant = TenantId::Default();
    for (const auto policy :
         {GrantLeasePolicy{}, kTouch,
          GrantLeasePolicy{ProbeLeaseMode::LastHitOnly, 1}}) {
        SCOPED_TRACE(static_cast<int>(policy.lease_mode));
        MasterService service(MasterServiceConfig::builder()
                                  .set_default_kv_lease_ttl(60000)
                                  .build());
        MasterServiceTestPeer peer(service);
        peer.StopEvictionThreadForTesting();
        const auto ctx = PrepareSimpleSegment(service);
        const auto now = std::chrono::system_clock::now();
        for (const auto& key : {"k_old", "k_newer"}) {
            PutCompletedObject(service, ctx.client_id, key, {.replica_num = 1});
        }
        // File the keys in distinct expired buckets without waiting.
        SetDeadline(service, "k_old", now - std::chrono::seconds(2));
        SetDeadline(service, "k_newer", now - std::chrono::seconds(1));
        ExpectResults(service.BatchProbeKey(policy, {"k_old"}, tenant), {true});
        peer.RunBatchEvictForTesting(0.5, 0.5);
        const bool refreshed = policy.lease_mode != ProbeLeaseMode::None;
        ExpectResults(service.BatchProbeKey({}, {"k_old", "k_newer"}, tenant),
                      {refreshed, !refreshed});
        peer.RunBatchEvictForTesting(1.0, 1.0);
        ExpectResults(
            service.BatchProbeKey({}, {"k_old", "k_newer"}, tenant),
            {policy.lease_mode == ProbeLeaseMode::LastHitOnly, false});
    }
}

TEST_F(BatchProbePolicyTest, FullyTouchedPoolCanImmediatelyReclaimMemory) {
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .set_default_kv_lease_ttl(60000)
                              .build());
    MasterServiceTestPeer peer(service);
    peer.StopEvictionThreadForTesting();
    constexpr size_t size = 1024 * 1024;
    const auto tenant = TenantId::Default();
    const auto ctx =
        PrepareSimpleSegment(service, "pool", kDefaultSegmentBase, 4 * size);
    const std::vector<std::string> keys = {"a", "b", "c", "d"};
    const auto expired =
        std::chrono::system_clock::now() - std::chrono::seconds(1);
    for (const auto& key : keys) {
        PutCompletedObject(service, ctx.client_id, key, {.replica_num = 1},
                           size);
        SetDeadline(service, key, expired);
    }
    // PutStart signals pressure to the eviction worker. Drive its round
    // synchronously so no lease expiry or worker scheduling is required.
    auto full = service.PutStart(ctx.client_id, "new", tenant, size,
                                 {.replica_num = 1});
    ASSERT_FALSE(full);
    ASSERT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    ExpectResults(service.BatchProbeKey(kTouch, keys, tenant),
                  {true, true, true, true});
    const auto touched = Deadline(service, keys.front());
    EXPECT_GT(touched, expired);
    EXPECT_LE(touched, std::chrono::system_clock::now());
    for (const auto& key : keys) {
        EXPECT_EQ(Deadline(service, key), touched);
    }
    peer.RunBatchEvictForTesting(0.25, 0.25);
    PutCompletedObject(service, ctx.client_id, "new", {.replica_num = 1}, size);

    auto remaining = service.GetAllKeys(tenant);
    ASSERT_TRUE(remaining);
    ASSERT_EQ(remaining->size(), 4u);
    ExpectResults(service.BatchProbeKey(kTouch, *remaining, tenant),
                  {true, true, true, true});
    ASSERT_TRUE(service.Remove(remaining->back(), tenant));
    remaining->pop_back();
    auto cleared = service.BatchReplicaClear(*remaining, ctx.client_id, "");
    ASSERT_TRUE(cleared);
    EXPECT_EQ(*cleared, *remaining);
}

TEST_F(BatchProbePolicyTest,
       TouchRefreshesSharedLeaseAndGroupRemainsEvictable) {
    MasterService service;
    MasterServiceTestPeer peer(service);
    peer.StopEvictionThreadForTesting();
    const auto ctx = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{"prefix"};
    for (const auto& key : {"rank0", "rank1"}) {
        PutCompletedObject(service, ctx.client_id, key, config);
    }
    PutCompletedObject(service, ctx.client_id, "cold", {.replica_num = 1});
    const auto before = std::chrono::system_clock::now();
    SetDeadline(service, "rank0", before - std::chrono::seconds(2));
    SetDeadline(service, "cold", before - std::chrono::seconds(1));
    ExpectResults(service.BatchProbeKey(kTouch, {"rank0"}, tenant), {true});
    const auto touched = Deadline(service, "rank0");
    EXPECT_GE(touched, before);
    EXPECT_EQ(Deadline(service, "rank1"), touched);
    auto lease = GetGroupLeaseForTest(service, "prefix");
    ASSERT_TRUE(lease);
    EXPECT_TRUE(lease->IsExpired(touched));
    peer.RunBatchEvictForTesting(0.25, 0.25);
    ExpectResults(service.BatchProbeKey({}, {"rank0", "rank1", "cold"}, tenant),
                  {true, true, false});
    peer.RunBatchEvictForTesting(1.0, 1.0);
    ExpectResults(service.BatchProbeKey({}, {"rank0", "rank1"}, tenant),
                  {false, false});
}

TEST_F(BatchProbePolicyTest, TouchDoesNotBlockOffloadOnEvict) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.offload_config.offload_on_evict = true;
    config.memory_allocator = BufferAllocatorType::OFFSET;
    config.default_kv_lease_ttl = 60000;
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    peer.StopEvictionThreadForTesting();
    constexpr size_t size = 1024 * 1024;
    const auto ctx =
        PrepareSimpleSegment(service, "pool", kDefaultSegmentBase, size);
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    PutCompletedObject(service, ctx.client_id, "hot", {.replica_num = 1}, size);
    ExpectResults(service.BatchProbeKey(kTouch, {"hot"}, TenantId::Default()),
                  {true});
    peer.RunBatchEvictForTesting(1.0, 1.0);
    auto tasks = service.OffloadObjectHeartbeat(ctx.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    EXPECT_EQ(tasks->front().key, "hot");
}

TEST_F(BatchProbePolicyTest, TouchDoesNotPromoteDiskOnlyHit) {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.promotion_on_hit = true;
    config.promotion_admission_threshold = 1;
    MasterService service(config);
    const auto ctx = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.MountLocalDiskSegment(ctx.client_id, true));
    OffloadTaskItem task{
        .tenant_id = tenant.value(), .key = "cold", .size = 1024};
    StorageObjectMetadata disk;
    disk.data_size = task.size;
    disk.transport_endpoint = "test_segment";
    ASSERT_TRUE(service.NotifyOffloadSuccess(ctx.client_id, {task}, {disk}));

    ExpectResults(service.BatchProbeKey(kTouch, {"cold"}, tenant), {true});
    auto pending = service.PromotionObjectHeartbeat(ctx.client_id);
    ASSERT_TRUE(pending);
    EXPECT_TRUE(pending->empty());

    // A normal read of the same disk-only object should trigger promotion.
    auto read = service.GetReplicaList("cold", tenant);
    ASSERT_TRUE(read);
    ASSERT_EQ(read->replicas.size(), 1u);
    EXPECT_TRUE(read->replicas.front().is_local_disk_replica());
    pending = service.PromotionObjectHeartbeat(ctx.client_id);
    ASSERT_TRUE(pending);
    EXPECT_EQ(pending->size(), 1u);
}

TEST_F(BatchProbePolicyTest, SelectsLastCompleteSparseCandidate) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    const std::vector<std::string> keys = {"p0-state", "p0-conv",  "p1-state",
                                           "p1-conv",  "p2-state", "p2-conv",
                                           "p3-state", "p3-conv"};
    for (size_t i : {0u, 1u, 4u, 5u, 6u}) {
        PutCompletedObject(service, context.client_id, keys[i], config);
    }
    const auto old = Deadline(service, keys[0]);
    const auto partial = Deadline(service, keys[6]);
    const auto chosen = Deadline(service, keys[4]);
    const auto soft_pin = GetSoftPinDeadline(service, keys[4]);
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, true, false, false, true, true, true, false});
    EXPECT_EQ(Deadline(service, keys[0]), old);
    EXPECT_EQ(Deadline(service, keys[6]), partial);
    EXPECT_GT(Deadline(service, keys[4]), chosen);
    EXPECT_EQ(GetSoftPinDeadline(service, keys[4]), soft_pin);
    for (size_t i : {4u, 5u}) {
        auto removed = service.Remove(keys[i], TenantId::Default());
        ASSERT_FALSE(removed.has_value());
        EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
    }
}

TEST_F(BatchProbePolicyTest, OnlySelectedCandidateSurvivesNormalEviction) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    const std::vector<std::string> keys = {"z", "y", "b", "a"};
    for (const auto& key : keys) {
        PutCompletedObject(service, context.client_id, key, config);
    }
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, true, true, true});
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    ExpectResults(service.BatchProbeKey({}, keys, TenantId::Default()),
                  {false, false, true, true});
}

TEST_F(BatchProbePolicyTest, IncompleteAndUnreadableCandidatesAreNotLeased) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    PutCompletedObject(service, context.client_id, "complete", config);
    ASSERT_TRUE(service
                    .PutStart(context.client_id, "writing", TenantId::Default(),
                              1024, config)
                    .has_value());
    const auto before = Deadline(service, "complete");
    const std::vector<std::string> keys = {"complete", "writing"};
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, false});
    EXPECT_EQ(Deadline(service, "complete"), before);
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, "writing", TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service.UnmountSegment(context.segment_id, context.client_id)
                    .has_value());
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {false, false});
    ExpectResults(service.BatchProbeKey(kTouch, keys, TenantId::Default()),
                  {false, false});
}

TEST_F(BatchProbePolicyTest, ValidationDoesNotLeaseAndEmptyInputIsEmpty) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    PutCompletedObject(service, context.client_id, "key", {.replica_num = 1});
    const auto before = Deadline(service, "key");
    for (const auto& policy :
         std::vector<GrantLeasePolicy>{{ProbeLeaseMode::LastHitOnly, 0},
                                       {ProbeLeaseMode::LastHitOnly, 3},
                                       {ProbeLeaseMode::LastHitOnly,
                                        std::numeric_limits<uint64_t>::max()},
                                       {static_cast<ProbeLeaseMode>(3), 1},
                                       {static_cast<ProbeLeaseMode>(99), 1},
                                       {static_cast<ProbeLeaseMode>(255), 1}}) {
        auto result =
            service.BatchProbeKey(policy, {"key", "key"}, TenantId::Default());
        ASSERT_EQ(result.size(), 2u);
        for (const auto& item : result) {
            ASSERT_FALSE(item.has_value());
            EXPECT_EQ(item.error(), ErrorCode::INVALID_PARAMS);
        }
        EXPECT_EQ(Deadline(service, "key"), before);
    }
    EXPECT_TRUE(
        service.BatchProbeKey(kLastPair, {}, TenantId::Default()).empty());
    EXPECT_TRUE(service.BatchProbeKey({}, {}, TenantId::Default()).empty());
}

TEST_F(BatchProbePolicyTest, DuplicateKeysAndSameStripePreserveExistence) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const std::string first = "same-stripe-first";
    std::string second;
    for (int i = 0; i < 100000; ++i) {
        const std::string candidate = "same-stripe-" + std::to_string(i);
        if (RouteStripeIndex(candidate) == RouteStripeIndex(first)) {
            second = candidate;
            break;
        }
    }
    ASSERT_FALSE(second.empty());
    for (const auto& key : {first, second}) {
        PutCompletedObject(service, context.client_id, key, {.replica_num = 1});
    }
    ExpectResults(
        service.BatchProbeKey(kLastPair, {first, first, first, second},
                              TenantId::Default()),
        {true, true, true, true});
    ExpectResults(
        service.BatchProbeKey(kLastPair, {"missing", first, first, first},
                              TenantId::Default()),
        {false, true, true, true});
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 1},
                              {first, "missing", second}, TenantId::Default()),
        {true, false, true});
}

TEST_F(BatchProbePolicyTest, PreservesExistingSharedGroupLease) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{"shared-group"};
    for (const auto& key : {"old", "selected"}) {
        PutCompletedObject(service, context.client_id, key, config);
    }
    const auto before = Deadline(service, "old");
    ExpectResults(
        service.BatchProbeKey({}, {"old", "selected"}, TenantId::Default()),
        {true, true});
    EXPECT_EQ(Deadline(service, "old"), before);
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 1},
                              {"old", "selected"}, TenantId::Default()),
        {true, true});
    const auto leased = Deadline(service, "selected");
    ASSERT_GT(leased, std::chrono::system_clock::now());
    EXPECT_EQ(Deadline(service, "old"), leased);

    ExpectResults(service.BatchProbeKey(kTouch, {"old"}, TenantId::Default()),
                  {true});
    EXPECT_EQ(Deadline(service, "old"), leased);
    EXPECT_EQ(Deadline(service, "selected"), leased);
}

TEST_F(BatchProbePolicyTest, TenantIsolationAndErrorsThroughWrapper) {
    WrappedMasterService service(MakeStrictWrappedConfig({"left", "right"}));
    const auto segment = MakeSegment("tenant-probe-segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    const std::vector<std::string> keys = {"a", "b", "c", "d"};
    for (const auto& tenant : {std::string("left"), std::string("right")}) {
        const size_t offset = tenant == "left" ? 0 : 2;
        const std::vector<std::string> present = {keys[offset],
                                                  keys[offset + 1]};
        auto started = service.BatchPutStart(client_id, present, {1024, 1024},
                                             {.replica_num = 1}, tenant);
        for (const auto& item : started) ASSERT_TRUE(item.has_value());
        auto ended = service.BatchPutEnd(client_id, MakeObjectMetas(present),
                                         ReplicaType::MEMORY, tenant);
        for (const auto& item : ended) ASSERT_TRUE(item.has_value());
    }
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "left"),
                  {true, true, false, false});
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "right"),
                  {false, false, true, true});
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "unregistered"),
                  {false, false, false, false});
    auto invalid = service.BatchProbeKey(kLastPair, keys, "_invalid-tenant");
    ASSERT_EQ(invalid.size(), keys.size());
    for (const auto& item : invalid) {
        ASSERT_FALSE(item.has_value());
        EXPECT_EQ(item.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(BatchProbePolicyTest,
       ConcurrentRemovalPreservesLeasedSelectionOrFallback) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    for (int iteration = 0; iteration < 64; ++iteration) {
        std::vector<std::string> keys;
        for (int part = 0; part < 8; ++part) {
            keys.push_back("race-" + std::to_string(iteration) + "-" +
                           std::to_string(part));
            PutCompletedObject(service, context.client_id, keys.back(),
                               {.replica_num = 1});
        }
        std::barrier start(2);
        std::thread remover([&] {
            start.arrive_and_wait();
            for (size_t i = 4; i < keys.size(); ++i)
                service.Remove(keys[i], TenantId::Default());
        });
        start.arrive_and_wait();
        auto result = service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 4},
                                            keys, TenantId::Default());
        remover.join();
        ASSERT_EQ(result.size(), keys.size());
        for (const auto& item : result) ASSERT_TRUE(item.has_value());
        for (size_t i = 0; i < 4; ++i) EXPECT_TRUE(result[i].value());
        const bool last_complete =
            std::all_of(result.begin() + 4, result.end(),
                        [](const auto& item) { return item.value(); });
        const size_t selected = last_complete ? 4 : 0;
        // Partial results and partial leases on the failed candidate are
        // allowed. The last all-true candidate must nevertheless be protected.
        for (size_t i = selected; i < selected + 4; ++i) {
            auto removed = service.Remove(keys[i], TenantId::Default());
            ASSERT_FALSE(removed.has_value());
            EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
        }
    }
}

}  // namespace mooncake::test
