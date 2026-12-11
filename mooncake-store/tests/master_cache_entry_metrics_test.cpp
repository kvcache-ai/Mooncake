#include "master_service_test_fixture.h"

#include <limits>

namespace mooncake::test {
namespace {

class MasterCacheEntryMetricsTest : public MasterServiceTest {
   protected:
    static double LifetimeCount() {
        const auto text = MasterMetricManager::instance().serialize_metrics();
        const std::string prefix =
            "master_cache_entry_lifetime_seconds_count{tier=\"store\"} ";
        const auto position = text.find(prefix);
        return position == std::string::npos
                   ? 0.0
                   : std::stod(text.substr(position + prefix.size()));
    }

    static MasterServiceConfig Config(double sample_rate = 1) {
        MasterServiceConfig config;
        config.kv_cache_metrics_sample = sample_rate;
        config.default_kv_lease_ttl = 0;
        config.eviction_high_watermark_ratio = 1.0;
        return config;
    }
};

TEST_F(MasterCacheEntryMetricsTest, OnlyLastReplicaEvictionEndsStoreLifetime) {
    MasterService service(Config());
    const auto segment = PrepareSimpleSegment(service);
    PutCompletedObject(service, segment.client_id, "key", {.replica_num = 1});
    {
        auto hold = MasterServiceTestPeer::WriteObject(
            service, {TenantId::Default(), "key"});
        ASSERT_TRUE(hold);
        std::vector<Replica> disk;
        disk.emplace_back("/cache/key", 1024, ReplicaStatus::COMPLETE);
        hold->metadata().AddReplicas(std::move(disk));
    }
    const auto store_before = LifetimeCount();
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1, 1);
    EXPECT_EQ(LifetimeCount(), store_before);
    ASSERT_TRUE(service.GetReplicaListForAdmin("key", TenantId::Default()));
    ASSERT_TRUE(service.EvictDiskReplica(
        segment.client_id, "key", TenantId::Default(), ReplicaType::DISK));
    EXPECT_EQ(LifetimeCount() - store_before, 1);
    EXPECT_FALSE(service.EvictDiskReplica(
        segment.client_id, "key", TenantId::Default(), ReplicaType::DISK));
    EXPECT_EQ(LifetimeCount() - store_before, 1);
}

TEST_F(MasterCacheEntryMetricsTest,
       PartialRemovalAndDeletesAreNotEvictionSamples) {
    MasterService service(Config());
    const auto segment = PrepareSimpleSegment(service);
    PrepareSimpleSegment(service, "second_segment",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    PutCompletedObject(service, segment.client_id, "key", {.replica_num = 2});
    const auto before = LifetimeCount();
    {
        auto hold = MasterServiceTestPeer::WriteObject(
            service, {TenantId::Default(), "key"});
        ASSERT_TRUE(hold);
        const auto first_id = hold->metadata().GetAllReplicas().front().id();
        ASSERT_EQ(
            hold->metadata().EraseReplicas([first_id](const Replica& replica) {
                return replica.id() == first_id;
            }),
            1u);
        // A second memory replica remains. Repeated eviction notifications
        // must not end its store residency.
        hold->metadata().RecordCacheEntryEviction();
        hold->metadata().RecordCacheEntryEviction();
    }
    EXPECT_EQ(LifetimeCount(), before);
    ASSERT_TRUE(service.Remove("key", TenantId::Default()));
    EXPECT_EQ(LifetimeCount(), before);
}

TEST_F(MasterCacheEntryMetricsTest, SamplingConfigurationIsPerService) {
    MasterService enabled(Config(1));
    MasterService disabled(Config(0));
    const auto enabled_segment =
        PrepareSimpleSegment(enabled, "enabled_segment");
    const auto disabled_segment =
        PrepareSimpleSegment(disabled, "disabled_segment");
    PutCompletedObject(enabled, enabled_segment.client_id, "enabled",
                       {.replica_num = 1});
    PutCompletedObject(disabled, disabled_segment.client_id, "disabled",
                       {.replica_num = 1});
    const auto before = LifetimeCount();
    MasterServiceTestPeer(disabled).RunBatchEvictForTesting(1, 1);
    EXPECT_EQ(LifetimeCount(), before);
    MasterServiceTestPeer(enabled).RunBatchEvictForTesting(1, 1);
    EXPECT_EQ(LifetimeCount() - before, 1);
}

TEST_F(MasterCacheEntryMetricsTest, ConstructorValidatesSamplingRate) {
    EXPECT_NO_THROW({ MasterService service(Config(0.01)); });
    for (double rate : {-0.01, 1.01, std::numeric_limits<double>::infinity(),
                        std::numeric_limits<double>::quiet_NaN()})
        EXPECT_THROW(
            { MasterService service(Config(rate)); }, std::invalid_argument);
}
}  // namespace
}  // namespace mooncake::test
