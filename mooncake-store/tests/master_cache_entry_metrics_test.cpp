#include "master_service_test_fixture.h"

#include <chrono>
#include <limits>
#include <string>

namespace mooncake::test {
namespace {

class MasterCacheEntryMetricsTest : public MasterServiceTest {
   protected:
    static double EvictionAgeMetric(const std::string& suffix) {
        const auto text = MasterMetricManager::instance().serialize_metrics();
        const std::string prefix = "master_cache_entry_eviction_age_seconds_" +
                                   suffix + "{tier=\"store\"} ";
        const auto position = text.find(prefix);
        return position == std::string::npos
                   ? 0.0
                   : std::stod(text.substr(position + prefix.size()));
    }

    static double EvictionCount() { return EvictionAgeMetric("count"); }

    static MasterServiceConfig Config(double sample_rate = 1) {
        MasterServiceConfig config;
        config.kv_cache_metrics_sample = sample_rate;
        config.default_kv_lease_ttl = 0;
        config.eviction_high_watermark_ratio = 1.0;
        return config;
    }
};

TEST_F(MasterCacheEntryMetricsTest, OnlyLastReplicaEvictionSamplesAge) {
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
    const auto store_before = EvictionCount();
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1, 1);
    EXPECT_EQ(EvictionCount(), store_before);
    ASSERT_TRUE(service.GetReplicaListForAdmin("key", TenantId::Default()));
    ASSERT_TRUE(service.EvictDiskReplica(
        segment.client_id, "key", TenantId::Default(), ReplicaType::DISK));
    EXPECT_EQ(EvictionCount() - store_before, 1);
    EXPECT_FALSE(service.EvictDiskReplica(
        segment.client_id, "key", TenantId::Default(), ReplicaType::DISK));
    EXPECT_EQ(EvictionCount() - store_before, 1);
}

TEST_F(MasterCacheEntryMetricsTest, AdministrativeDeleteDoesNotSampleAge) {
    MasterService service(Config());
    const auto segment = PrepareSimpleSegment(service);
    PutCompletedObject(service, segment.client_id, "key", {.replica_num = 1});
    const auto before = EvictionCount();
    ASSERT_TRUE(service.Remove("key", TenantId::Default()));
    EXPECT_EQ(EvictionCount(), before);
}

TEST_F(MasterCacheEntryMetricsTest, UpsertAgeStartsAtLatestWriteStart) {
    using Clock = std::chrono::system_clock;
    using namespace std::chrono_literals;

    auto config = Config();
    config.put_start_discard_timeout_sec = 600;
    MasterService service(config);
    const auto segment = PrepareSimpleSegment(service);
    const auto tenant = TenantId::Default();
    MasterServiceTestPeer peer(service);
    const ReplicateConfig placement{.replica_num = 1};

    for (const size_t new_size : {1024u, 2048u}) {
        SCOPED_TRACE(new_size);
        const std::string key = "upsert-" + std::to_string(new_size);
        PutCompletedObject(service, segment.client_id, key, placement, 1024);
        ASSERT_TRUE(
            peer.SetPutStartTimeForTesting(tenant, key, Clock::now() - 24h));
        const auto before = EvictionCount();
        const auto sum_before = EvictionAgeMetric("sum");

        const auto upsert_begin = Clock::now();
        ASSERT_TRUE(service.UpsertStart(segment.client_id, key, tenant,
                                        new_size, placement));
        // Simulate transfer time without sleeping or waiting for a timer.
        {
            const auto hold =
                MasterServiceTestPeer::WriteObject(service, {tenant, key});
            ASSERT_TRUE(hold);
            EXPECT_GE(hold->metadata().put_start_time, upsert_begin);
            hold->metadata().put_start_time -= 30s;
        }
        ASSERT_TRUE(service.UpsertEnd(segment.client_id, key, tenant,
                                      ReplicaType::MEMORY));
        EXPECT_EQ(EvictionCount(), before);

        peer.RunBatchEvictForTesting(1, 1);
        EXPECT_EQ(EvictionCount() - before, 1);
        const double age = EvictionAgeMetric("sum") - sum_before;
        EXPECT_GE(age, 30);
        EXPECT_LE(
            age,
            std::chrono::duration<double>(Clock::now() - upsert_begin + 30s)
                    .count() +
                0.01);  // Allow for Prometheus text rounding.
    }
}

TEST_F(MasterCacheEntryMetricsTest, RestoredEntryDoesNotSampleSyntheticAge) {
    MasterService service(Config());
    const auto tenant = TenantId::Default();
    const std::string key = "restored";
    Replica disk("/cache/restored", 1024, ReplicaStatus::COMPLETE);
    StandbyObjectMetadata metadata;
    metadata.client_id = generate_uuid();
    metadata.size = 1024;
    metadata.replicas = {disk.get_descriptor()};
    ASSERT_TRUE(service.RestoreFromStandbySnapshot(
        {{tenant.value(), key, metadata}}, 0, {}));
    ASSERT_TRUE(service.GetReplicaListForAdmin(key, tenant));

    const auto before = EvictionCount();
    ASSERT_TRUE(service.EvictDiskReplica(metadata.client_id, key, tenant,
                                         ReplicaType::DISK));
    EXPECT_FALSE(service.GetReplicaListForAdmin(key, tenant));
    EXPECT_EQ(EvictionCount(), before);
}

TEST_F(MasterCacheEntryMetricsTest, FutureWriteTimestampDoesNotSampleAge) {
    MasterService service(Config());
    const auto tenant = TenantId::Default();
    const auto segment = PrepareSimpleSegment(service);
    PutCompletedObject(service, segment.client_id, "key", {.replica_num = 1});
    MasterServiceTestPeer peer(service);
    ASSERT_TRUE(peer.SetPutStartTimeForTesting(
        tenant, "key",
        std::chrono::system_clock::now() + std::chrono::hours(1)));

    const auto before = EvictionCount();
    peer.RunBatchEvictForTesting(1, 1);
    EXPECT_FALSE(service.GetReplicaListForAdmin("key", tenant));
    EXPECT_EQ(EvictionCount(), before);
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
    const auto before = EvictionCount();
    MasterServiceTestPeer(disabled).RunBatchEvictForTesting(1, 1);
    EXPECT_EQ(EvictionCount(), before);
    MasterServiceTestPeer(enabled).RunBatchEvictForTesting(1, 1);
    EXPECT_EQ(EvictionCount() - before, 1);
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
